"""The durable backfill queue, in the source's mirror database (`_cdc`): one request per table
asked for, claimed by a backfill run before it starts or resumes a generation
(queue_spec has the states).

Every write to a request is in a mirror transaction that first UPDATEs the queue's one guard
row, so writers serialize: a plain UPDATE that always changes `guard`, never RETURNING, retried
on a write-write conflict. That is what holds the per-source slot limit, one live request per
relation, and one row set per batch.

A **store** is anything with `execute` ({m}: the mirror's `_cdc.`, {s}: the source's log
schema), `transaction()` and `mirror`: an Apply or Backfill, or QueueStore for a caller that
builds neither. The log database is only read here.

Generations are driven by the caller. Where the queue needs one ended it calls
`end(generation_id, state, failure_code, detail)` outside its own transaction (`ender` builds
it for an Apply); False means another run holds the generation's lease."""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Callable, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass

import duckdb

from cdc_flight.core.adapter import TEXT_TYPES
from cdc_flight.core.backfill import generation_commands as commands
from cdc_flight.core.backfill import generations, queue_spec
from cdc_flight.core.backfill.generation_spec import ACTIVE, InvariantViolation, states_sql
from cdc_flight.core.log.retention_common import generation_owner, initializing
from cdc_flight.core.ops.releases import QUEUE
from cdc_flight.core.runtime.config import LeaseBusy, quoted, table_name

logger = logging.getLogger("cdc_flight.queue")

# A single table's action goes before a batch.
SINGLE, BATCH = 0, 1

TABLES = {
    "backfill_requests": "CREATE TABLE IF NOT EXISTS {m}backfill_requests ("
    "request_id VARCHAR PRIMARY KEY, batch_id VARCHAR, epoch BIGINT, relation_id UINTEGER, "
    "schema_name VARCHAR, table_name VARCHAR, capture_mode VARCHAR, kind VARCHAR, types VARCHAR, "
    "mirror_generation VARCHAR, priority INTEGER, size_estimate BIGINT, state VARCHAR, "
    "reason_code VARCHAR, reason VARCHAR, not_before TIMESTAMPTZ, attempts INTEGER, "
    "stalls INTEGER, failures INTEGER, progress VARCHAR, progressed_at TIMESTAMPTZ, "
    "asked_at TIMESTAMPTZ, generation_id VARCHAR, last_generation_id VARCHAR, run_id VARCHAR, "
    "claim_token BIGINT, claim_expires_at TIMESTAMPTZ, created_at TIMESTAMPTZ, "
    "created_by VARCHAR, updated_at TIMESTAMPTZ)",
    "backfill_queue": "CREATE TABLE IF NOT EXISTS {m}backfill_queue ("
    "id INTEGER PRIMARY KEY, guard VARCHAR)",
    # One row, apply's: when it last woke a worker, and how often since one claimed (record_wake).
    "backfill_wake": "CREATE TABLE IF NOT EXISTS {m}backfill_wake ("
    "id INTEGER PRIMARY KEY, woke_at TIMESTAMPTZ, unclaimed_wakes INTEGER)",
    "backfill_batches": "CREATE TABLE IF NOT EXISTS {m}backfill_batches ("
    "batch_id VARCHAR PRIMARY KEY, action VARCHAR, tables VARCHAR, created_at TIMESTAMPTZ, "
    "created_by VARCHAR)",
}
_LIVE_SQL = states_sql(queue_spec.LIVE)
_EXPIRY = "current_timestamp+?*INTERVAL '1 second'"


class QueueStore:
    """A store for a caller with no Apply (Setup): the mirror attached and writable, the
    source's log database attached and readable."""

    def __init__(self, con, database, source_id, mirror_database):
        self.con = con
        self.mirror = quoted(mirror_database)
        self.prefixes = {
            "{m}": f"{self.mirror}._cdc.",
            "{s}": f"{quoted(database)}.{quoted(source_id)}.",
        }

    def execute(self, statement, parameters=None):
        for key, value in self.prefixes.items():
            statement = statement.replace(key, value)
        return self.con.execute(statement, parameters or [])

    @contextmanager
    def transaction(self):
        self.con.execute("BEGIN")
        try:
            yield
            self.con.execute("COMMIT")
        except BaseException:
            try:
                self.con.execute("ROLLBACK")
            except Exception:
                pass
            raise


def _rows(store, statement, parameters=None):
    cursor = store.execute(statement, parameters)
    names = [d[0] for d in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def _catalog(store):
    found = {}
    for table, column in store.execute(
        "SELECT table_name,column_name FROM duckdb_columns() "
        "WHERE database_name=? AND schema_name='_cdc'",
        [store.mirror.strip('"')],
    ).fetchall():
        found.setdefault(table, set()).add(column)
    return found


def initialize(store, deadline=None):
    """Create whatever of the queue is missing, and the guard row. The mirror database exists
    and is attached. Writes nothing once everything is there."""

    def step():
        catalog = _catalog(store)
        statements = [] if catalog else [f"CREATE SCHEMA IF NOT EXISTS {store.mirror}._cdc"]
        statements += [sql for table, sql in TABLES.items() if table not in catalog]
        if "generations" in catalog:
            statements += [
                f"ALTER TABLE {{m}}generations ADD COLUMN IF NOT EXISTS {column} {dtype}"
                for column, dtype in queue_spec.GENERATION_ADDED
                if column not in catalog["generations"]
            ]
        if statements:
            with store.transaction():
                for statement in statements:
                    store.execute(statement)
        if not store.execute("SELECT count(*) FROM {m}backfill_queue").fetchone()[0]:
            try:
                store.execute(
                    "INSERT INTO {m}backfill_queue (id,guard) VALUES (1,'') ON CONFLICT DO NOTHING"
                )
            except (duckdb.ConstraintException, duckdb.TransactionException) as exc:
                if "duplicate key" not in str(exc).lower():
                    raise
                # Another initializer's row, not committed yet: a conflict, so retried.
                raise duckdb.TransactionException("write-write conflict on the guard row") from exc

    initializing(step, deadline=deadline)


def enabled(store):
    """Whether this source uses the queue: its backfill and apply Flights both run a release
    that has it. `store` needs only the {s} prefix."""
    try:
        levels = dict(store.execute("SELECT command,keyless_guard FROM {s}releases").fetchall())
    except duckdb.CatalogException:  # no release has stamped this store: today's path
        return False
    return all((levels.get(command) or 0) >= QUEUE for command in ("backfill", "apply"))


def take_guard(store):
    """The write fence, first in every transaction that writes a request."""
    count = commands.count_of(
        store.execute("UPDATE {m}backfill_queue SET guard=uuid()::VARCHAR WHERE id=1")
    )
    if count != 1:
        raise InvariantViolation(f"the backfill queue's guard row: {count} rows")


def _guarded(store, work, deadline=None):
    """`work` in one mirror transaction behind the guard, retried on a write-write conflict."""

    def step():
        with store.transaction():
            take_guard(store)
            return work()

    return initializing(step, deadline=deadline)


def _update(store, request_id, assignments, parameters=(), where="", where_parameters=()):
    return commands.count_of(
        store.execute(
            f"UPDATE {{m}}backfill_requests SET {assignments},updated_at=current_timestamp "
            f"WHERE request_id=? {where}",
            [*parameters, request_id, *where_parameters],
        )
    )


# The source and the mirror ------------------------------------------------------------------


def _source(store):
    """(epoch, {relation_id: registry row}) from the log store; read outside the queue's
    transactions (advisory: a generation checks the epoch and holds itself)."""
    row = store.execute("SELECT epoch FROM {s}source WHERE id=1").fetchone()
    if row is None:
        raise InvariantViolation("the source isn't registered")
    registry = {
        r["relation_id"]: r
        for r in _rows(
            store,
            "SELECT relation_id,schema_name,table_name,capture_mode,held_reason FROM {s}tables",
        )
    }
    return row[0], registry


def _named(registry, table):
    """The registry row a configured name resolves to (apply.BY_NAME's rule), or None."""
    schema, name = table_name(table)
    found = sorted(
        (
            r
            for r in registry.values()
            if (r["schema_name"], r["table_name"]) == (schema, name)
            and r["held_reason"] != "unmanaged"
        ),
        key=lambda r: r["held_reason"] == "removed",
    )
    return found[0] if found else None


def _mirrors(store, catalog):
    """{relation_id: apply_state row} of the tables that have a mirror."""
    columns = catalog.get("apply_state")
    if not columns:
        return {}
    types = "type_mapping" if "type_mapping" in columns else "NULL AS type_mapping"
    return {
        r["relation_id"]: r
        for r in _rows(
            store, f"SELECT relation_id,generation_id,state,{types} FROM {{m}}apply_state"
        )
    }


def _types_met(asked, type_mapping):
    return asked != "text" or (type_mapping or TEXT_TYPES) == TEXT_TYPES


# Enqueue ------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Ask:
    table: str  # schema.table
    types: str | None = None  # None (no preference) or "text"
    size_estimate: int = 0


@dataclass(frozen=True)
class Enqueued:
    table: str
    relation_id: int | None
    request_id: str | None
    # queued | requeued | already_queued | already_running | running_native (text asked of a
    # running rebuild that keeps native types) | cancelling | refused
    outcome: str
    detail: str = ""


def enqueue(
    store,
    asks: Sequence[Ask],
    *,
    batch_id: str,
    action: str,
    actor: str,
    priority: int = BATCH,
    before: Callable[[], None] | None = None,
    deadline: float | None = None,
    keep_refused: bool = True,
) -> list[Enqueued]:
    """enqueue_in in its own transaction, retried on a write-write conflict. `before` runs first
    in it; raising rolls everything back."""

    def step():
        with store.transaction():
            if before:
                before()
            return enqueue_in(
                store,
                asks,
                batch_id=batch_id,
                action=action,
                actor=actor,
                priority=priority,
                keep_refused=keep_refused,
            )

    return initializing(step, deadline=deadline)


def enqueue_in(
    store,
    asks: Sequence[Ask],
    *,
    batch_id: str,
    action: str,
    actor: str,
    priority: int = BATCH,
    keep_refused: bool = True,
) -> list[Enqueued]:
    """Inside the caller's open mirror transaction: take the guard and store every ask, so all of
    it is recorded before anything is dispatched. A `batch_id` seen before returns what it
    returned then and writes nothing else. A conflict raises duckdb.TransactionException: the
    caller retries its whole transaction. `initialize` comes first. With `keep_refused` False, a call
    in which no ask was accepted stores no batch, so the same id can ask again (first-copy
    intents)."""
    for ask in asks:
        if ask.types not in (None, "text"):
            raise ValueError("types must be None or 'text'")
    take_guard(store)
    stored = store.execute(
        "SELECT tables FROM {m}backfill_batches WHERE batch_id=?", [batch_id]
    ).fetchone()
    if stored:
        return [Enqueued(**item) for item in json.loads(stored[0])]
    epoch, registry = _source(store)
    _prune(store)
    mirrors = _mirrors(store, _catalog(store))
    live_rows = {
        r["relation_id"]: r
        for r in _rows(
            store,
            "SELECT request_id,relation_id,state,epoch,types,claim_token "
            "FROM {m}backfill_requests "
            f"WHERE state IN {_LIVE_SQL}",
        )
    }
    out, seen = [], set()
    for ask in asks:
        if ask.table in seen:
            continue
        seen.add(ask.table)
        out.append(_ask(store, ask, epoch, registry, mirrors, live_rows, batch_id, actor, priority))
    if not keep_refused and all(e.outcome in ("refused", "cancelling") for e in out):
        return out
    store.execute(
        "INSERT INTO {m}backfill_batches (batch_id,action,tables,created_at,created_by) "
        "VALUES (?,?,?,current_timestamp,?)",
        [batch_id, action, json.dumps([asdict(e) for e in out]), actor],
    )
    return out


@dataclass(frozen=True)
class Live:
    table: str
    state: str
    lease_live: bool  # a run holds its active generation now
    asked: int  # microseconds since the epoch: the last ask
    stale: bool = False  # from an earlier source epoch: the next ask replaces it


def live(store) -> dict[int, Live]:
    """{relation_id: the live request}, for checks and previews. Read only."""
    catalog = _catalog(store)
    if "backfill_requests" not in catalog:
        return {}
    held: set = set()
    if "expires_at" in catalog.get("generations", ()) and "backfills" in catalog:
        held = {
            r[0]
            for r in store.execute(
                "SELECT g.relation_id FROM {m}generations g JOIN {m}backfills b "
                "USING (generation_id) WHERE g.expires_at>current_timestamp"
            ).fetchall()
        }
    source = store.execute("SELECT epoch FROM {s}source WHERE id=1").fetchone()
    return {
        r["relation_id"]: Live(
            f"{r['schema_name']}.{r['table_name']}",
            r["state"],
            r["relation_id"] in held,
            r["asked"],
            source is not None and r["epoch"] < source[0],
        )
        for r in _requests(store)
    }


def _ask(store, ask, epoch, registry, mirrors, live, batch_id, actor, priority):
    found = _named(registry, ask.table)
    if found is None or found["held_reason"] == "removed":
        return Enqueued(ask.table, None, None, "refused", "the table isn't registered")
    if found["held_reason"]:
        detail = f"the source table is held ({found['held_reason']})"
        return Enqueued(ask.table, found["relation_id"], None, "refused", detail)
    relation_id = found["relation_id"]
    mirror = mirrors.get(relation_id)
    mirror_generation = mirror["generation_id"] if mirror else None
    kind = "resync" if mirror else "first_copy"
    current = live.get(relation_id)
    if current and current["epoch"] < epoch:
        _move(store, current, "obsolete", "reason_code=?", [queue_spec.EPOCH_CHANGED])
        current = None
    if current is None:
        request_id = uuid.uuid4().hex
        store.execute(
            "INSERT INTO {m}backfill_requests (request_id,batch_id,epoch,relation_id,"
            "schema_name,table_name,capture_mode,kind,types,mirror_generation,priority,"
            "size_estimate,state,attempts,stalls,failures,claim_token,created_at,asked_at,"
            "created_by,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,'queued',0,0,0,0,"
            "current_timestamp,current_timestamp,?,current_timestamp)",
            [request_id, batch_id, epoch, relation_id, found["schema_name"], found["table_name"],
             found["capture_mode"], kind, ask.types, mirror_generation, priority,
             ask.size_estimate, actor],
        )  # fmt: skip
        live[relation_id] = dict(
            request_id=request_id, state="queued", epoch=epoch, types=ask.types, claim_token=0
        )
        return Enqueued(ask.table, relation_id, request_id, "queued")
    request_id, state = current["request_id"], current["state"]
    types = "text" if "text" in (ask.types, current["types"]) else None
    # Every ask refreshes these, so a later ask is never answered by an earlier rebuild.
    asked = "asked_at=current_timestamp,mirror_generation=?,kind=?"
    values = [mirror_generation, kind]
    if state == "cancelling":
        return Enqueued(ask.table, relation_id, request_id, "cancelling")
    if state == "running":
        _update(store, request_id, asked, values)
        native = ask.types == "text" and current["types"] != "text"
        outcome = "running_native" if native else "already_running"
        return Enqueued(ask.table, relation_id, request_id, outcome)
    if state == "blocked":
        _move(
            store,
            current,
            "requeue",
            f"{asked},types=?,priority=?,attempts=0,stalls=0,failures=0,"
            "progress=NULL,progressed_at=NULL,reason_code=NULL,reason=NULL,not_before=NULL,"
            "last_generation_id=coalesce(generation_id,last_generation_id),generation_id=NULL",
            [*values, ask.types, priority],
        )
        return Enqueued(ask.table, relation_id, request_id, "requeued")
    # queued or retry_wait: a person asked, so it doesn't wait out its back-off.
    _move(
        store,
        current,
        "requeue",
        f"{asked},types=?,priority=least(priority,?),not_before=NULL,reason_code=NULL,reason=NULL",
        [*values, types, priority],
    )
    return Enqueued(ask.table, relation_id, request_id, "already_queued")


def _prune(store):
    age = f"current_timestamp-INTERVAL {queue_spec.KEEP_DAYS} DAY"
    store.execute(
        "DELETE FROM {m}backfill_requests WHERE state IN "
        f"{states_sql(queue_spec.CLOSED)} AND updated_at<{age}"
    )
    store.execute(f"DELETE FROM {{m}}backfill_batches WHERE created_at<{age}")


# What a claim reads ---------------------------------------------------------------------------


def _requests(store, extra="", now=None):
    """Live requests, each with whether its claim is unexpired and it is due."""
    query = (
        "SELECT request_id,epoch,relation_id,schema_name,table_name,capture_mode,kind,types,"
        "mirror_generation,priority,size_estimate,state,attempts,stalls,failures,progress,"
        "generation_id,claim_token,"
        # A claim counts only while it can hold a slot: a waiting request's old one doesn't.
        f"coalesce(state IN {states_sql(queue_spec.HOLDS_SLOT)} "
        "AND claim_expires_at>current_timestamp,false) AS claim_live,"
        "coalesce(not_before<=current_timestamp,true) AS due,"
        "not_before,updated_at,"
        "epoch_us(asked_at) AS asked,progressed_at IS NULL AS never_claimed "
        f"FROM {{m}}backfill_requests WHERE state IN {_LIVE_SQL} {extra}"
    )
    return _rows(store, query if now is None else _with_tables(query, now))


def _with_tables(query, catalog):
    """`query`'s rows, each with what its table is now (`_over`), in the same statement: apply
    reads this after every run."""
    mirror, join = "NULL,NULL,NULL", ""
    if columns := catalog.get("apply_state"):
        types = "a.type_mapping" if "type_mapping" in columns else "NULL"
        mirror = f"a.generation_id,a.state,{types}"
        join = " LEFT JOIN {m}apply_state a ON a.relation_id=q.relation_id"
    names = ("live_epoch", "found", "held_reason", "mirror_now", "mirror_state", "mirror_types")
    values = ("s.epoch", "t.relation_id IS NOT NULL", "t.held_reason", *mirror.split(","))
    columns = ",".join(f"{value} AS {name}" for name, value in zip(names, values))
    return (
        f"SELECT q.*,{columns} FROM ({query}) q LEFT JOIN {{s}}source s ON s.id=1 "
        "LEFT JOIN {s}tables t ON t.relation_id=q.relation_id" + join
    )


# What the queue reads of a generation beyond the columns apply's own table has always had. A
# mirror no backfill has initialized lacks the rest: they read as NULL (no lease, no progress).
_READ = (
    "generation_id", "relation_id", "mode", "state", "epoch", "type_mapping", "key_version",
    "excluded_columns", "deletes", "chunks", "rows", "catchup_lsn", "staging", "token",
    "failure_code", "expires_at", "updated_at", "created_at",
)  # fmt: skip


def _column(catalog, name):
    return name if name in catalog["generations"] else f"NULL AS {name}"


def _generations(store, catalog, ids_from):
    """{generation_id: row} for the generations `ids_from` (a subquery) names."""
    present = ",".join(_column(catalog, name) for name in _READ)
    return {
        r["generation_id"]: r
        for r in _rows(
            store,
            "SELECT *,coalesce(expires_at>current_timestamp,false) AS lease_live,"
            f"updated_at<current_timestamp-INTERVAL {queue_spec.ORPHAN_SECONDS} SECOND AS old,"
            "epoch_us(created_at) AS created "
            f"FROM (SELECT {present} FROM {{m}}generations "
            f"WHERE generation_id IN ({ids_from}))",
        )
    }


@dataclass
class _View:
    requests: list
    gens: dict
    active: dict  # relation_id -> its active generation's row


def _view(store, with_tables=False):
    """A mirror that has never run a backfill has no `backfills` claims yet, and one Setup has
    just made no `generations` either."""
    catalog = _catalog(store)
    gens, ids = {}, []
    if "generations" in catalog:
        owned = (
            "SELECT generation_id FROM {m}backfill_requests "
            f"WHERE state IN {_LIVE_SQL} AND generation_id IS NOT NULL"
        )
        claims = "SELECT generation_id FROM {m}backfills"
        if "backfills" in catalog:
            ids = [r[0] for r in store.execute(claims).fetchall()]
            owned = f"{claims} UNION {owned}"
        gens = _generations(store, catalog, owned)
    active = {
        gens[i]["relation_id"]: gens[i] for i in ids if i in gens and gens[i]["state"] in ACTIVE
    }
    return _View(_requests(store, now=catalog if with_tables else None), gens, active)


def _progress(gen):
    if gen is None:
        return ""
    return f"{gen['generation_id']}:{gen['chunks']}:{gen['rows']}:{gen['catchup_lsn']}"


def _rows_landed(store):
    """A backfill moved: apply's next wake needn't wait (record_wake). A claim alone isn't
    this: it reads only the mirror, so a run that can't reach the source claims all the same."""
    store.execute("UPDATE {m}backfill_wake SET unclaimed_wakes=0 WHERE id=1")


def _lease_live(view, relation_id):
    gen = view.active.get(relation_id)
    return bool(gen and gen["lease_live"])


def _slots(view, exclude=""):
    """(slots in use, whether an append holds one): running or cancelling requests with an
    unexpired claim or a live generation lease."""
    holding = [
        r
        for r in view.requests
        if r["request_id"] != exclude
        and r["state"] in queue_spec.HOLDS_SLOT
        and (r["claim_live"] or _lease_live(view, r["relation_id"]))
    ]
    return len(holding), any(r["capture_mode"] == "append" for r in holding)


def _claimable(view, request, append_busy=False):
    """A claim could take it: waiting and due, or its worker's claim and lease are dead."""
    return (
        (
            request["state"] == "queued"
            or (request["state"] == "retry_wait" and request["due"])
            or (request["state"] == "running" and not request["claim_live"])
        )
        and not _lease_live(view, request["relation_id"])
        and not (append_busy and request["capture_mode"] == "append")
    )


def _unfinished_cancel(view, request):
    """A cancel whose worker is gone: only a claim finishes it."""
    return (
        request["state"] == "cancelling"
        and not request["claim_live"]
        and not _lease_live(view, request["relation_id"])
    )


def _orphan(owned, relation_id, gen):
    """An active generation with no live request, untouched for a while and unheld."""
    return relation_id not in owned and not gen["lease_live"] and gen["old"]


def _live_relations(view):
    return {r["relation_id"] for r in view.requests if r["state"] in queue_spec.LIVE}


def _move(store, request, event, assignments="", parameters=()):
    """Apply `event` to a request read in this transaction, and keep the row current. Every
    change of a stored state comes through here."""
    state = queue_spec.check(event, request["state"])
    if state not in queue_spec.HOLDS_SLOT:
        # A claim left behind would hold a slot again if the request were cancelled.
        assignments += ("," if assignments else "") + "claim_expires_at=NULL"
    extra = f",{assignments}" if assignments else ""
    count = _update(
        store,
        request["request_id"],
        f"state='{state}'{extra}",
        parameters,
        "AND state=? AND claim_token=?",
        [request["state"], request["claim_token"]],
    )
    if count != 1:
        raise InvariantViolation(f"request {request['request_id']}: {event} moved {count} rows")
    request["state"] = state
    if event == "complete":
        _rows_landed(store)


_CLEAR_GENERATION = (
    "last_generation_id=coalesce(generation_id,last_generation_id),generation_id=NULL"
)


def _settle_row(store, request, gen):
    """Move a request whose own generation has ended (None or active: nothing to do)."""
    if gen is None or gen["state"] in ACTIVE:
        return
    if gen["state"] in ("published", "replaced"):
        _move(store, request, "complete", "reason_code=NULL,reason=NULL")
        return
    cancelled = "cancelled", request["failures"]
    code = gen["failure_code"]
    if request["state"] == "cancelling":
        event, failures = cancelled
    elif gen["state"] == "abandoned":
        event = "requeue" if code == queue_spec.SUPERSEDED else "cancelled"
        failures = request["failures"]
    else:
        event, failures = queue_spec.after_failure(code, request["failures"])
    if event == "wait":
        _wait_once(store, request, failures, code)
        return
    if event == "requeue":
        _move(
            store,
            request,
            event,
            f"failures=?,progress=NULL,progressed_at=NULL,not_before=NULL,{_CLEAR_GENERATION}",
            [failures],
        )
        request.update(failures=failures, generation_id=None, never_claimed=True)
        return
    _move(store, request, event, "failures=?,reason_code=?", [failures, code])


def _wait_once(store, request, failures, code, reason=None):
    """`retry_wait` for one more try, its generation (if any) let go."""
    wait = queue_spec.NO_SLOT_WAIT_SECONDS
    _move(
        store,
        request,
        "wait",
        "failures=?,reason_code=?,reason=?,progress=NULL,progressed_at=NULL,"
        f"not_before=current_timestamp+INTERVAL {wait} SECOND,{_CLEAR_GENERATION}",
        [failures, code, reason],
    )
    request.update(failures=failures, generation_id=None)


# Claim ----------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Claim:
    request_id: str
    relation_id: int
    table: str
    capture_mode: str | None
    kind: str
    types: str | None
    token: int
    generation_id: str | None  # the active generation to resume; None: start one


@dataclass(frozen=True)
class _End:
    """A generation the queue needs ended before it can go on."""

    relation_id: int
    generation_id: str
    state: str
    code: str


End = Callable[[str, str, str, str], bool]
Compatible = Callable[[dict], bool]

_END_DETAIL = {
    queue_spec.SUPERSEDED: "replaced by a newer backfill request",
    queue_spec.CANCELLED: "cancelled",
    queue_spec.NO_PROGRESS: "no progress in repeated backfill runs",
    queue_spec.SOURCE_HELD: "the source table is held",
    queue_spec.EPOCH_CHANGED: "from an earlier source epoch",
    queue_spec.TABLE_REMOVED: "the table is no longer replicated",
}


def claim(
    store,
    *,
    run_id: str,
    limit: int,
    compatible: Compatible,
    end: End,
    request_id: str | None = None,
    ttl: int = queue_spec.CLAIM_SECONDS,
    deadline: float | None = None,
) -> Claim | None:
    """Take one eligible request (`request_id`: that one only) and a slot, or None. On the way,
    close the requests whose generations ended or that are no longer needed, adopt orphaned
    generations, and end the generations that stand in the way (`end`). `compatible(row)`:
    whether an unheld active generation's keys, exclusions and delete mode still hold."""
    skip: set = set()
    failed = None
    while True:
        epoch, registry = _source(store)
        catalog = _catalog(store)
        step = _guarded(
            store,
            lambda: _claim_step(
                store, epoch, registry, catalog, run_id, limit, compatible, request_id, ttl, skip
            ),
            deadline,
        )
        if not isinstance(step, _End):
            if step is None and failed:
                raise failed  # nothing else to do: the run fails and says why
            return step
        try:
            ended = end(step.generation_id, step.state, step.code, _END_DETAIL[step.code])
        except Exception as exc:  # one table's generation must not stop every claim
            ended, failed = False, failed or exc
            _record_end_failure(store, step.relation_id, exc, deadline)
        if not ended:
            skip.add(step.relation_id)


def _record_end_failure(store, relation_id, exc, deadline):
    reason = f"its old copy couldn't be removed: {exc}"[:500]
    # An orphan has no request to carry it.
    logger.error("relation %s: a generation couldn't be ended: %s", relation_id, type(exc).__name__)
    _guarded(
        store,
        lambda: store.execute(
            f"UPDATE {{m}}backfill_requests SET reason=?,updated_at=current_timestamp "
            f"WHERE relation_id=? AND state IN {_LIVE_SQL}",
            [reason, relation_id],
        ),
        deadline,
    )


def _obsolete(request, epoch, found):
    """The code that ends a request whose table or epoch is gone, or None."""
    if found is None or found["held_reason"] == "removed":
        return queue_spec.TABLE_REMOVED
    return queue_spec.EPOCH_CHANGED if request["epoch"] < epoch else None


def _copied_since(request, mirror):
    """Whether the table has a mirror generation newer than the one it was asked over."""
    return bool(
        mirror
        and mirror["generation_id"] != request["mirror_generation"]
        and mirror["state"] in ("live", "paused")
    )


def _over(request, epoch, found, mirror):
    """(event, reason_code) that closes a blocked request, or None. Its table is gone, its
    epoch is, or another action has copied the table since: `complete` when that copy gives
    what was asked, else `cancelled` as superseded."""
    if code := _obsolete(request, epoch, found):
        return "cancelled", code
    if found["held_reason"] or not _copied_since(request, mirror):
        return None
    if _types_met(request["types"], mirror["type_mapping"]):
        return "complete", None
    return "cancelled", queue_spec.SUPERSEDED


# What the owner reads (backfill_requests.reason) when a newer copy didn't give what they asked.
REPLACED_REASON = (
    "a newer copy replaced the one you asked to rebuild, and it doesn't keep values as text: "
    "for a text copy, ask again with CDC_TYPES=text"
)


def _close(store, request, over):
    event, code = over
    reason = REPLACED_REASON if code == queue_spec.SUPERSEDED else None
    _move(store, request, event, "reason_code=?,reason=?", [code, reason])


def _claim_step(store, epoch, registry, catalog, run_id, limit, compatible, request_id, ttl, skip):
    view = _view(store)
    mirrors = _mirrors(store, catalog)
    # 1. Requests whose own generation has ended.
    for request in view.requests:
        if request["state"] == "blocked" or request["claim_live"]:
            continue
        if _lease_live(view, request["relation_id"]):
            continue
        _settle_row(store, request, view.gens.get(request["generation_id"]))
    obsolete = _adopt_orphans(store, view, epoch, registry, mirrors, skip)
    if obsolete:
        return obsolete
    live = [r for r in view.requests if r["state"] in queue_spec.LIVE]
    # 2. Requests no longer needed, and cancels no worker will finish. A blocked request only
    # turns obsolete here.
    abandoned = _abandoned(store, catalog)
    for request in live:
        relation_id = request["relation_id"]
        if request["claim_live"] or relation_id in skip or _lease_live(view, relation_id):
            continue
        active = view.active.get(relation_id)
        if request["state"] == "cancelling":
            if active:
                return _end_own(store, request, active, "abandoned", queue_spec.CANCELLED)
            _move(store, request, "cancelled")
            continue
        found = registry.get(relation_id)
        if code := _obsolete(request, epoch, found):
            removed = code == queue_spec.TABLE_REMOVED
            # A stale request never ends a current generation: that one is left for adoption.
            if active and (removed or active["epoch"] < epoch):
                return _end_own(store, request, active, "failed", code)
            _move(store, request, "cancelled", "reason_code=?", [code])
            continue
        mirror = mirrors.get(relation_id)
        if request["state"] == "blocked":
            if not active and (over := _over(request, epoch, found, mirror)):
                _close(store, request, over)
            continue
        if found["held_reason"]:
            if active:
                return _end_own(store, request, active, "failed", queue_spec.SOURCE_HELD)
            _move(store, request, "block", "reason_code=?", [queue_spec.SOURCE_HELD])
        elif (
            _copied_since(request, mirror)
            and _types_met(request["types"], mirror["type_mapping"])
            and not active
        ):
            _move(store, request, "complete")
        elif not active and abandoned.get(relation_id, 0) > request["asked"]:
            _move(store, request, "cancelled", "reason_code=?", [queue_spec.CANCELLED])
    # 3. One request for a slot.
    used, append_busy = _slots(view)
    if used >= limit:
        return None
    candidates = [
        r
        for r in view.requests
        if _claimable(view, r, append_busy)
        and r["relation_id"] not in skip
        and request_id in (None, r["request_id"])
    ]
    candidates.sort(
        key=lambda r: (
            r["state"] != "running",
            r["priority"],
            r["attempts"],
            r["size_estimate"],
            r["asked"],
            r["request_id"],
        )
    )
    for request in candidates:
        active = view.active.get(request["relation_id"])
        if active and not (
            active["epoch"] == request["epoch"]
            and _types_met(request["types"], active["type_mapping"])
            and compatible(active)
        ):
            return _End(
                request["relation_id"], active["generation_id"], "abandoned",
                queue_spec.SUPERSEDED,
            )  # fmt: skip
        progress = _progress(active)
        moved = request["never_claimed"] or progress != request["progress"]
        attempts = 0 if moved else request["attempts"] + (request["state"] == "running")
        if attempts >= queue_spec.MAX_ATTEMPTS:
            if active:
                return _end_own(store, request, active, "failed", queue_spec.NO_PROGRESS)
            _move(store, request, "block", "reason_code=?", [queue_spec.NO_PROGRESS])
            continue
        return _take(store, request, active, progress, moved, attempts, run_id, ttl)
    return None


def _end_own(store, request, active, state, code):
    """Record the active generation as the request's (so its end settles it), then end it."""
    _update(store, request["request_id"], "generation_id=?", [active["generation_id"]])
    return _End(request["relation_id"], active["generation_id"], state, code)


def _abandoned(store, catalog):
    """{relation_id: when an operator last started a generation they abandoned}: a request asked
    for before that is cancelled."""
    if "generations" not in catalog:
        return {}
    return dict(
        store.execute(
            "SELECT relation_id,max(epoch_us(created_at)) FROM "
            f"(SELECT relation_id,state,created_at,{_column(catalog, 'failure_code')} "
            "FROM {m}generations) "
            "WHERE state='abandoned' AND (failure_code IS NULL OR failure_code=?) "
            "GROUP BY relation_id",
            [queue_spec.CANCELLED],
        ).fetchall()
    )


def _adopt_orphans(store, view, epoch, registry, mirrors, skip):
    """An active generation with no live request, untouched for a while and unheld (a run
    that died before there was a queue, or between two releases), gets one. A blocked request
    owns its table too: a generation a release without the queue started over it is resumed by
    asking again, or ended by cancelling. One from an earlier epoch, or of a table no longer
    replicated, needs no request: it is returned to be ended."""
    owned = _live_relations(view)
    added = False
    for relation_id, gen in view.active.items():
        found = registry.get(relation_id)
        if not _orphan(owned, relation_id, gen) or relation_id in skip:
            continue
        removed = found is None or found["held_reason"] == "removed"
        if removed or gen["epoch"] < epoch:
            code = queue_spec.TABLE_REMOVED if removed else queue_spec.EPOCH_CHANGED
            return _End(relation_id, gen["generation_id"], "failed", code)
        mirror = mirrors.get(relation_id)
        store.execute(
            "INSERT INTO {m}backfill_requests (request_id,epoch,relation_id,schema_name,"
            "table_name,capture_mode,kind,mirror_generation,priority,size_estimate,state,"
            "attempts,stalls,failures,claim_token,generation_id,created_at,asked_at,created_by,"
            "updated_at) VALUES (?,?,?,?,?,?,?,?,?,0,'queued',0,0,0,0,?,current_timestamp,"
            "current_timestamp,'queue',current_timestamp)",
            [uuid.uuid4().hex, gen["epoch"], relation_id, found["schema_name"],
             found["table_name"], found["capture_mode"], "resync" if mirror else "first_copy",
             mirror["generation_id"] if mirror else None, BATCH, gen["generation_id"]],
        )  # fmt: skip
        added = True
    if added:
        view.requests = _requests(store)


def _take(store, request, active, progress, moved, attempts, run_id, ttl):
    generation_id = active["generation_id"] if active else None
    stalls = 0 if moved else request["stalls"]
    progressed = "current_timestamp" if moved else "progressed_at"
    _move(
        store,
        request,
        "claim",
        f"run_id=?,claim_token=claim_token+1,claim_expires_at={_EXPIRY},attempts=?,stalls=?,"
        f"progress=?,progressed_at={progressed},generation_id=coalesce(?,generation_id),"
        "reason_code=NULL,reason=NULL,not_before=NULL",
        [run_id, ttl, attempts, stalls, progress, generation_id],
    )
    if active:
        store.execute(
            "UPDATE {m}generations SET request_id=? WHERE generation_id=?",
            [request["request_id"], generation_id],
        )
    return Claim(
        request["request_id"],
        request["relation_id"],
        f"{request['schema_name']}.{request['table_name']}",
        request["capture_mode"],
        request["kind"],
        request["types"],
        request["claim_token"] + 1,
        generation_id,
    )


# The claim's owner ----------------------------------------------------------------------------


def link(store, claim: Claim, generation_id: str) -> bool:
    """Call inside the transaction that creates the claim's generation: False (roll back) when
    the request is no longer this run's to start, as after a cancel."""
    take_guard(store)
    if not _update(
        store,
        claim.request_id,
        "generation_id=?",
        [generation_id],
        "AND claim_token=? AND state='running'",
        [claim.token],
    ):
        return False
    store.execute(
        "UPDATE {m}generations SET request_id=? WHERE generation_id=?",
        [claim.request_id, generation_id],
    )
    return True


def _owned(view, claim_):
    """This run's request, or None when another owns it or it left `running`/`cancelling`."""
    return next(
        (
            r
            for r in view.requests
            if r["request_id"] == claim_.request_id
            and r["claim_token"] == claim_.token
            and r["state"] in queue_spec.HOLDS_SLOT
        ),
        None,
    )


def _revive(store, view, request, limit):
    """Before a claim is renewed: one that expired, with its lease dead, was counted by
    nobody, so it needs a slot again, under the same rules as a new claim. False: none free,
    and the request waits."""
    if request["claim_live"] or _lease_live(view, request["relation_id"]):
        return True
    used, append_busy = _slots(view, exclude=request["request_id"])
    if used < limit and not (append_busy and request["capture_mode"] == "append"):
        return True
    _move(store, request, "wait", "not_before=current_timestamp")
    return False


def _extend(store, view, request, ttl, assignments="", parameters=()):
    """Renew the claim, and record the generation's progress since the last look."""
    gen = view.active.get(request["relation_id"]) or view.gens.get(request["generation_id"])
    progress = _progress(gen)
    if progress != request["progress"]:
        assignments += ",attempts=0,stalls=0,progressed_at=current_timestamp"
        if gen and gen["chunks"]:
            _rows_landed(store)
    _move(
        store,
        request,
        "renew",
        f"claim_expires_at={_EXPIRY},progress=?{assignments}",
        [ttl, progress, *parameters],
    )


def continue_claim(
    store,
    request_id: str,
    token: int,
    *,
    run_id: str,
    limit: int,
    ttl: int = queue_spec.CLAIM_SECONDS,
    deadline: float | None = None,
) -> Claim | None:
    """The next run of a chain, handed `token`: it becomes the owner under a new one. None:
    the token is spent (a duplicate trigger), the request moved on, or no slot is free."""

    def work():
        view = _view(store)
        request = next(
            (
                r
                for r in view.requests
                if r["request_id"] == request_id
                and r["claim_token"] == token
                and r["state"] == "running"
            ),
            None,
        )
        if request is None:
            return None
        own = view.gens.get(request["generation_id"])
        if own is not None and own["state"] not in ACTIVE:
            # Its generation ended: nothing to continue, and never a second one.
            _settle_row(store, request, own)
            return None
        if not _revive(store, view, request, limit):
            return None
        _extend(store, view, request, ttl, ",run_id=?,claim_token=claim_token+1", [run_id])
        active = view.active.get(request["relation_id"])
        return Claim(
            request_id,
            request["relation_id"],
            f"{request['schema_name']}.{request['table_name']}",
            request["capture_mode"],
            request["kind"],
            request["types"],
            token + 1,
            active["generation_id"] if active else None,
        )

    return _guarded(store, work, deadline)


def renew(
    store,
    claim: Claim,
    *,
    limit: int,
    ttl: int = queue_spec.CLAIM_SECONDS,
    deadline: float | None = None,
) -> bool:
    """At the end of a run that chains on. False: don't chain (cancelled, taken over, or no
    slot left)."""

    def work():
        view = _view(store)
        request = _owned(view, claim)
        if request is None or request["state"] != "running":
            return False
        if not _revive(store, view, request, limit):
            return False
        _extend(store, view, request, ttl)
        return True

    return _guarded(store, work, deadline)


def settle(store, claim: Claim, *, deadline: float | None = None) -> str | None:
    """After the run ended its generation (published, failed or abandoned): the request's new
    state, or None when it is no longer this run's."""

    def work():
        view = _view(store)
        request = _owned(view, claim)
        if request is None:
            return None
        gen = view.gens.get(request["generation_id"])
        if gen is None and request["state"] == "cancelling":
            _move(store, request, "cancelled")
        _settle_row(store, request, gen)
        return request["state"]

    return _guarded(store, work, deadline)


def retry(
    store,
    claim: Claim,
    *,
    reason_code: str,
    reason: str = "",
    unexplained: bool = False,
    deadline: float | None = None,
) -> str | None:
    """The run stopped and a later one may succeed: retry_wait with back-off. `unexplained`
    (an unknown error) counts towards giving up unless the generation moved."""

    def work():
        view = _view(store)
        request = _owned(view, claim)
        if request is None:
            return None
        if request["state"] == "cancelling":
            # The cancel stands: expire the claim, so the next claim finishes it.
            _update(store, claim.request_id, "claim_expires_at=current_timestamp")
            return request["state"]
        gen = view.active.get(request["relation_id"]) or view.gens.get(request["generation_id"])
        progress = _progress(gen)
        moved = progress != request["progress"]
        stalls = 0 if moved else request["stalls"]
        attempts = 0 if moved else request["attempts"] + unexplained
        assignments = f"not_before={_EXPIRY},stalls=?,attempts=?,progress=?,reason_code=?,reason=?"
        if moved:
            assignments += ",progressed_at=current_timestamp"
            if gen and gen["chunks"]:
                _rows_landed(store)
        _move(
            store,
            request,
            "wait",
            assignments,
            [queue_spec.backoff(stalls), stalls + 1, attempts, progress, reason_code, reason],
        )
        return request["state"]

    return _guarded(store, work, deadline)


def block(
    store, claim: Claim, *, reason_code: str, reason: str, deadline: float | None = None
) -> str | None:
    """A refusal to start, which asking again may clear: blocked at once. Only for a run that
    holds no active generation."""

    def work():
        view = _view(store)
        request = _owned(view, claim)
        if request is None:
            return None
        if view.active.get(request["relation_id"]):
            raise InvariantViolation(f"request {claim.request_id}: blocked over a generation")
        event = "cancelled" if request["state"] == "cancelling" else "block"
        if event == "block" and reason_code == queue_spec.NO_FREE_SLOT and not request["failures"]:
            _wait_once(store, request, 1, reason_code, reason)
        else:
            _move(store, request, event, "reason_code=?,reason=?", [reason_code, reason])
        return request["state"]

    return _guarded(store, work, deadline)


# The worker's reads ---------------------------------------------------------------------------


def request_of(store, relation_id) -> tuple[str, str] | None:
    """The relation's live request: (request_id, state)."""
    row = store.execute(
        "SELECT request_id,state FROM {m}backfill_requests WHERE relation_id=? "
        f"AND state IN {_LIVE_SQL}",
        [relation_id],
    ).fetchone()
    return (row[0], row[1]) if row else None


def wanted(store, limit: int) -> bool:
    """A slot is free and a request could take it: worth starting another worker. Advisory
    (no guard): the worker that starts claims under it, or finds nothing."""
    view = _view(store)
    used, append_busy = _slots(view)
    return used < limit and any(_claimable(view, r, append_busy) for r in view.requests)


def unasked(store, tables, *, published_only: bool = False) -> list[str]:
    """Of `tables` (schema.table), those the queue has never held a request for and that have
    no generation: an older release's queue names what it hasn't started. `published_only`
    counts only a published or replaced generation, so one that failed is asked for again."""
    seen = {
        (r[0], r[1])
        for r in store.execute("SELECT schema_name,table_name FROM {m}backfill_requests").fetchall()
    }
    registry = _source(store)[1]
    started = set()
    if "generations" in _catalog(store):
        started = {
            r[0]
            for r in store.execute(
                "SELECT DISTINCT relation_id FROM {m}generations"
                + (" WHERE state IN ('published','replaced')" if published_only else "")
            ).fetchall()
        }
    names = {
        f"{row['schema_name']}.{row['table_name']}": relation_id
        for relation_id, row in registry.items()
        if row.get("held_reason") != "removed"
    }
    out = []
    for table in tables:
        if (
            tuple(table.split(".", 1)) not in seen
            and table in names
            and names[table] not in started
        ):
            out.append(table)
    return out


def recorded(store, generation_id: str) -> str | None:
    """The request a generation is recorded on: its creator's (link) or its adopter's."""
    row = store.execute(
        "SELECT request_id FROM {m}generations WHERE generation_id=?", [generation_id]
    ).fetchone()
    return row[0] if row else None


def attach(store, claim: Claim, generation_id: str, *, deadline: float | None = None) -> bool:
    """Record on the claim's request a generation this run resumed but didn't create. False
    when the request is no longer this run's."""
    return _guarded(store, lambda: link(store, claim, generation_id), deadline)


def cancelling(store, request_id: str, token: int) -> Claim | None:
    """The claim of a request this token still owns and a cancel is waiting on, so its owner
    can end the generation instead of leaving the claim to expire."""
    view = _view(store)
    request = next(
        (
            r
            for r in view.requests
            if r["request_id"] == request_id
            and r["claim_token"] == token
            and r["state"] == "cancelling"
        ),
        None,
    )
    if request is None:
        return None
    active = view.active.get(request["relation_id"])
    return Claim(
        request_id,
        request["relation_id"],
        f"{request['schema_name']}.{request['table_name']}",
        request["capture_mode"],
        request["kind"],
        request["types"],
        token,
        active["generation_id"] if active else None,
    )


def types_met(asked, type_mapping) -> bool:
    """Whether a generation of `type_mapping` gives what `asked` (None or "text") wants."""
    return _types_met(asked, type_mapping)


# Cancel ---------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Cancelled:
    table: str
    request_id: str
    outcome: str  # cancelled | cancelling


def cancel(
    store,
    tables: Sequence[str] | None = None,
    *,
    end: End,
    asked_through: int | None = None,
    before: Callable[[], None] | None = None,
    deadline: float | None = None,
    operations: Sequence[str] = (),
    by_time: bool = True,
) -> list[Cancelled]:
    """Cancel the live requests of `tables` (schema.table; None: all). A request no run is
    working on is cancelled now, its generation ended first. One with a live claim or lease
    reads `cancelling` until its worker stops. `asked_through` (Live.asked): leave requests asked
    for after it, so a preview's scope holds. `before` runs in the first transaction.

    `operations`: first-copy intent ids (core.backfill.intents). Each is consumed as a batch id,
    so no later ask with it stores a request, and what it already asked for is cancelled
    whenever it was asked. `by_time` False: nothing else is."""
    wanted = None if tables is None else set(tables)

    def mark():
        if before:
            before()
        named = _consume(store, operations)
        view = _view(store)
        out, to_end = [], []
        for request in view.requests:
            table = f"{request['schema_name']}.{request['table_name']}"
            if request["request_id"] not in named:
                if not by_time or (wanted is not None and table not in wanted):
                    continue
                if asked_through is not None and request["asked"] > asked_through:
                    continue
            relation_id = request["relation_id"]
            active = view.active.get(relation_id)
            held = request["claim_live"] or _lease_live(view, relation_id)
            if active:
                store.execute(
                    "UPDATE {m}generations SET cancel_requested=true WHERE generation_id=?",
                    [active["generation_id"]],
                )
                _update(store, request["request_id"], "generation_id=?", [active["generation_id"]])
            if not (active or held):
                _move(store, request, "cancelled")
                out.append(Cancelled(table, request["request_id"], "cancelled"))
                continue
            if request["state"] != "cancelling":
                _move(store, request, "cancel")
            out.append(Cancelled(table, request["request_id"], "cancelling"))
            if not held:
                to_end.append((request["request_id"], active["generation_id"]))
        return out, to_end

    out, to_end = _guarded(store, mark, deadline)
    done = set()
    for request_id, generation_id in to_end:
        if not end(generation_id, "abandoned", queue_spec.CANCELLED, "cancelled"):
            continue
        _guarded(store, lambda request_id=request_id: _finish_cancel(store, request_id), deadline)
        done.add(request_id)
    return [
        Cancelled(c.table, c.request_id, "cancelled") if c.request_id in done else c for c in out
    ]


def _consume(store, operations) -> set:
    """Store each operation id as an empty batch unless it has one (inside the caller's guarded
    transaction): the ids of the requests it asked for."""
    named: set = set()
    for operation in operations:
        row = store.execute(
            "SELECT tables FROM {m}backfill_batches WHERE batch_id=?", [operation]
        ).fetchone()
        if row is None:
            store.execute(
                "INSERT INTO {m}backfill_batches (batch_id,action,tables,created_at,created_by) "
                "VALUES (?,'cancelled','[]',current_timestamp,'cancel')",
                [operation],
            )
        named |= asked_by(store, operation)
    return named


def asked_by(store, operation) -> set:
    """The ids of the requests a batch id asked for: those its stored batch names (an ask that
    joined another's request) and those it made. Read only."""
    row = store.execute(
        "SELECT tables FROM {m}backfill_batches WHERE batch_id=?", [operation]
    ).fetchone()
    named = (
        {item["request_id"] for item in json.loads(row[0]) if item["request_id"]} if row else set()
    )
    return named | {
        r[0]
        for r in store.execute(
            "SELECT request_id FROM {m}backfill_requests WHERE batch_id=?", [operation]
        ).fetchall()
    }


def _finish_cancel(store, request_id):
    for request in _requests(store):
        if request["request_id"] == request_id and request["state"] == "cancelling":
            _move(store, request, "cancelled")


# Ending a generation --------------------------------------------------------------------------


def ender(apply, run_id: str) -> End:
    """`end` over an Apply or Backfill: the generation to `failed` or `abandoned` under its
    lease, with its failure code, its claim and staging table gone and then its pin."""
    from cdc_flight.core.apply.apply import FenceLost

    def end(generation_id, state, code, detail):
        rows = _rows(
            apply,
            "SELECT relation_id,state,chunks,catchup_lsn,staging,token FROM {m}generations "
            "WHERE generation_id=?",
            [generation_id],
        )
        if not rows or rows[0]["state"] not in ACTIVE:
            return True
        gen = rows[0]
        schema = apply.execute(
            "SELECT schema_name FROM {s}tables WHERE relation_id=?", [gen["relation_id"]]
        ).fetchone()
        try:
            token = generations.acquire_generation(apply, generation_id, run_id, token=gen["token"])
        except LeaseBusy:
            return False
        except duckdb.TransactionException as exc:
            if "conflict" not in str(exc).lower():
                raise
            return False
        name = {"failed": "fail", "abandoned": "abandon"}[state]
        try:
            with commands.held(
                apply, generation_id, token, apply.config.lease_seconds, FenceLost
            ) as lease:
                lease.end(name, gen, detail)
                generations.record_failure(apply, generation_id, code)
                if gen["staging"] and schema:
                    apply.execute(
                        f"DROP TABLE IF EXISTS {apply.mirror}.{quoted(schema[0])}."
                        f"{quoted(gen['staging'])}"
                    )
        finally:
            try:
                generations.release_generation(apply, generation_id, token)
            except Exception:
                pass
        try:
            apply.retention.release(generation_owner(generation_id), generation_id)
        except Exception:
            logger.error("retention pin release failed; it is swept or kept as extra history")
        return True

    return end


# Apply's wakeup -----------------------------------------------------------------------------

# A wake no claim followed doubles the wait before the next one.
WAKE_FIRST_SECONDS, WAKE_MOST_SECONDS = 180, 3600


@dataclass(frozen=True)
class QueueRead:
    requests: tuple  # the live requests' rows (_requests), empty when none
    due: bool  # a worker is wanted: something to claim or finish, and no slot in use
    tables: frozenset  # the queue tables the mirror has
    over: bool = False  # a blocked request is over and no worker is needed to close it


def close_over(store, deadline=None) -> None:
    """Close the blocked requests that are over (`_over`): apply's, after a run, so it needs no
    worker. One with a generation still to end is a claim's."""

    def step():
        view = _view(store, with_tables=True)
        for request in view.requests:
            if request["state"] == "blocked" and request["relation_id"] not in view.active:
                if over := _over_read(request):
                    _close(store, request, over)

    _guarded(store, step, deadline)


def _over_read(request):
    """`_over` on a request read with its table (`_with_tables`)."""
    found = {"held_reason": request["held_reason"]} if request["found"] else None
    mirror = request["mirror_state"] and {
        "generation_id": request["mirror_now"],
        "state": request["mirror_state"],
        "type_mapping": request["mirror_types"],
    }
    return _over(request, request["live_epoch"], found, mirror)


def read_for_wake(store) -> QueueRead:
    """What apply reads after a run. No guard: the worker it starts claims under it."""
    catalog = _catalog(store)
    tables = frozenset(TABLES) & catalog.keys()
    if "backfill_requests" not in tables:
        return QueueRead((), False, tables)
    view = _view(store, with_tables=True)
    owned = _live_relations(view)
    closable, ending = False, False
    for request in view.requests:
        if request["state"] != "blocked" or not (over := _over_read(request)):
            continue
        active = view.active.get(request["relation_id"])
        if not active:
            closable = True
        elif not active["lease_live"]:  # a claim ends a removed table's or an old epoch's
            ending |= over[1] == queue_spec.TABLE_REMOVED or active["epoch"] < request["live_epoch"]
    due = not _slots(view)[0] and (
        ending
        or any(_claimable(view, r) or _unfinished_cancel(view, r) for r in view.requests)
        or any(_orphan(owned, relation_id, gen) for relation_id, gen in view.active.items())
    )
    return QueueRead(tuple(view.requests), due, tables, closable)


def record_wake(store, read: QueueRead) -> bool:
    """Record a wake and return True, unless the last one is too recent: 3 minutes doubling to
    an hour while no backfill moves (_rows_landed). Written before the Flight starts, so a
    failure after it costs one wait and never loops. Its own row: a worker's reset conflicts
    with it only when both write at once."""
    if "backfill_wake" not in read.tables:
        store.execute(TABLES["backfill_wake"])
    row = store.execute(
        "SELECT unclaimed_wakes,epoch_us(current_timestamp)-epoch_us(woke_at) "
        "FROM {m}backfill_wake WHERE id=1"
    ).fetchone()
    if row and row[0]:
        wait = min(WAKE_FIRST_SECONDS * 2 ** min(row[0] - 1, 10), WAKE_MOST_SECONDS)
        if row[1] < wait * 1_000_000:
            return False
    store.execute(
        "INSERT INTO {m}backfill_wake (id,woke_at,unclaimed_wakes) VALUES (1,current_timestamp,1) "
        "ON CONFLICT (id) DO UPDATE SET woke_at=excluded.woke_at,"
        "unclaimed_wakes=coalesce(backfill_wake.unclaimed_wakes,0)+1"
    )
    return True

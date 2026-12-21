"""Per-table apply: change-log transactions into typed mirror tables. The MERGE, any
additive ALTER, the checkpoint and the fencing guard commit together in the mirror;
the change log is only read. Retention pins (internal database, own transactions)
hold the log from the checkpoint before a read, and advance after it (retention.py).
"""

import json
import logging
import tempfile
import uuid
from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from cdc_flight.core.adapter import mapping
from cdc_flight.core.apply import deletes_mode, drop_mode, schema_policy
from cdc_flight.core.apply.mirror import (
    COLUMN_RETIRE,
    NATIVE,
    NATIVE_TYPES,
    SCHEMA_CHANGED,
    TEXT_TYPES,
    Blocked,
    Column,
    ColumnMap,
    ExclusionState,
    MirrorColumns,
    RetiredColumn,
    exclusion_step,
    fold,
    reconcile,
    with_exclusion,
)
from cdc_flight.core.log.ingest_common import append_refusal, store_mismatch
from cdc_flight.core.log.retention import (
    PinMissing,
    Retention,
    TableHeld,
    generation_owner,
    refuse_lifecycle,
    table_owner,
)
from cdc_flight.core.log.retention_common import initializing
from cdc_flight.core.ops.releases import deletes_ready, schema_follow_ready
from cdc_flight.core.runtime.config import LeaseBusy, quoted, table_name  # noqa: F401 (re-exported)

# The pre-0.4.0 name: run_logs persists the logger name (cdc_ops).
logger = logging.getLogger("cdc_flight.apply")

# Type widening in place (schema_policy.py; dev-docs/apply.md, type widening). The owner texts
# (approved by the user, 2026-12-17): the hold when the mirror refuses the change, and the
# History row of one it made. The error is shown by its class only: DuckDB's cast messages
# quote the failing value.
RETYPE_FAILED = (
    "Column {column!r} changed type in the source table from {old} to {new}, but the replica "
    "table couldn't change it in place ({error}). Remove what depends on the column, or change "
    'the table\'s type widening to hold (ask the agent), then use the "Retry" action; or use '
    'the "Resync" action.'
)
RETYPED_DETAIL = "type changed from {old} to {new} in the source table"
RETYPED_EFFECT = (
    "the replica table's column changed from {old} to {new} in place; its values are kept. "
    "No resync needed."
)
# A column dropped at the source (column_readded's and column_removed's detail), and
# column_removed's effect: they reach the History, so they name no commit or mirror.
DROPPED_DETAIL = "dropped at the source"
REMOVED_EFFECT = "removed from the replica table"
# The audit rows that are also schema changes the table followed (cdc_ops.schema_changes).
SCHEMA_CHANGE_CODES = frozenset(
    {"column_retyped", "column_renamed", "column_readded", "column_removed"}
)


def retyped_columns(stored, columns, readded=(), renamed=()):
    """[(stored column, new column)] for each live column whose mirror type changes in this
    batch: a type widening reconcile accepted. A column re-added or a rename target is new,
    never a retype."""
    before = {c.name: c for c in stored or ()}
    return [
        (before[c.name], c)
        for c in columns or ()
        if c.name in before
        and c.name not in readded
        and c.name not in renamed
        and before[c.name].dtype != c.dtype
    ]


# isolate_poison's detail (apply_run); table_actions recognises a poison hold by it (only
# those can be quarantined). Here, not in apply_run, so the action Flights don't import
# the apply loop.
POISON = "{} applying transaction {}"
PG_EPOCH_US = 946_684_800_000_000  # 2000-01-01 in Unix microseconds
# Data errors raised by casts or constraints inside the MERGE. They block the
# table; connection and fencing errors propagate instead.
DATA_ERRORS = (
    duckdb.ConversionException,
    duckdb.InvalidInputException,
    duckdb.ConstraintException,
    duckdb.OutOfRangeException,
)


class FenceLost(RuntimeError):
    pass


# A configured name resolves to its active row: never an unmanaged member (logged, not
# applied), and a removed row only if nothing newer has the name (a drop/recreate whose
# new OID add-table adopted).
BY_NAME = (
    "AND held_reason IS DISTINCT FROM 'unmanaged' "
    "ORDER BY held_reason IS NOT DISTINCT FROM 'removed' LIMIT 1"
)


class ApplyError(RuntimeError):
    pass


class _DryRun(Exception):
    """Rolls back a probe write that succeeded."""


@dataclass(frozen=True)
class TableResult:
    table: str
    status: str
    boundary: int | None  # None for not_configured: the run didn't read the table
    events: int = 0
    transactions: int = 0
    detail: str = ""
    units: int | None = None  # format 2 only: complete units applied (apply2)


def column_json(columns):
    return None if columns is None else json.dumps([list(asdict(c).values()) for c in columns])


_PG_EPOCH = datetime(2000, 1, 1, tzinfo=timezone.utc)  # exact: no float seconds


def _retired_entry(r):
    """[name, mirror type, type oid, typmod, the dropping commit's LSN, its time (ISO, UTC;
    only when known)]."""
    entry = [*asdict(r.column).values(), r.at]
    if r.ts is not None:
        entry.append((_PG_EPOCH + timedelta(microseconds=r.ts)).isoformat())
    return entry


def _retired_column(entry):
    ts = None
    if len(entry) > 5 and entry[5]:
        ts = (datetime.fromisoformat(entry[5]) - _PG_EPOCH) // timedelta(microseconds=1)
    return RetiredColumn(Column(*entry[:4]), entry[4], ts)


def retired_json(generation, retired, removed=()):
    """apply_state.retired_columns: the retired columns of one generation (a resync's new
    generation starts with none, so no publish path has to clear it), and, as a record,
    the ones remove mode dropped from the mirror table."""
    out = {"generation_id": generation, "columns": [_retired_entry(r) for r in retired]}
    if removed:
        out["removed"] = [_retired_entry(r) for r in removed]
    return json.dumps(out)


def removed_from(value, generation):
    """The current generation's record of columns remove mode dropped."""
    if not value:
        return ()
    stored = json.loads(value)
    if stored.get("generation_id") != generation:
        return ()
    return tuple(_retired_column(e) for e in stored.get("removed", ()))


def retired_from(value, generation, columns=None):
    """The current generation's retired columns from apply_state.retired_columns (an
    older generation's, or a name live again in `columns`, are not retired)."""
    if not value:
        return ()
    stored = json.loads(value)
    if stored.get("generation_id") != generation:
        return ()
    live = {c.name for c in columns or ()}
    return tuple(_retired_column(entry) for entry in stored["columns"] if entry[0] not in live)


def _back_below_the_level(columns, current):
    """A retired column back at the source while dropped-column handling isn't active
    (a stamp fell back below the level): hold, never fold into the frozen column."""
    retired = {r.column.name for r in current.get("retired", ())}
    back = [c.name for c in columns or () if c.name in retired]
    if back:
        raise Blocked(
            "needs_action",
            f"column {back[0]!r} was dropped and is back; it can't be handled automatically "
            'until this source\'s Flights are redeployed: redeploy, then use the "Retry" '
            'action, or use the "Resync" action',
            code=SCHEMA_CHANGED,
        )


def _retired_in_batch(columns):
    """The columns this batch retired whose pre-drop cells it still writes (none for a
    plain list)."""
    return columns.retired_in_batch() if isinstance(columns, MirrorColumns) else []


def column_maps(rows):
    """{(schema_version, commit_lsn): ColumnMap} from head's column_maps list. A map
    answers one step: the one whose first event is that commit. Schema versions are
    content-addressed, so a later, different change can land on the same version; it
    is never answered by an old map."""
    maps = {}
    for row in rows or ():
        renames, drops = maps.setdefault((row["v"], row["c"]), ([], []))
        if row["k"] == "rename":
            renames.append((row["o"], row["n"]))
        else:
            drops.append((row["o"], row["m"]))
    return {v: ColumnMap(tuple(sorted(r)), tuple(sorted(d))) for v, (r, d) in maps.items()}


def translate_renamed(events, columns, steps):
    """An owner's rename (map-columns) at step k: the events of earlier steps carry the
    old name, read as the new one (the same column, renamed at the source)."""
    renamed = getattr(columns, "renamed", ())
    if not renamed:
        return events
    out = []
    for event, step in zip(events, steps, strict=True):
        names = {old: new for old, new, k, _ in renamed if step < k}
        if names and event["payload"]:
            payload = {
                side: None
                if image is None
                else {names.get(name, name): image[name] for name in image}
                for side, image in event["payload"].items()
            }
            event = dict(event, payload=payload)
        out.append(event)
    return out


def strip_readded(events, columns, steps):
    """A retired column re-added by step k is a fresh column: the events of earlier
    steps (`steps`: each event's step) lose its cells (they belong to the dropped
    column), so it folds as absent there (NULL), as for any ADD COLUMN."""
    readded = getattr(columns, "readded", None)
    if not readded:
        return events
    out = []
    for event, step in zip(events, steps, strict=True):
        strip = {n for n, k in readded.items() if step < k}
        if strip:
            payload = {
                side: None
                if image is None
                else {name: image[name] for name in image if name not in strip}
                for side, image in event["payload"].items()
            }
            event = dict(event, payload=payload)
        out.append(event)
    return out


# Dropped-column handling (dev-docs/apply.md, dropped columns) activates only when every
# Flight command that folds or rewrites mirror columns runs a release that has it
# (releases.COLUMN_RETIRE), or is declared not deployed; below it a lost column holds.
# Every stamped command (releases.RELEASE_STAMPED; tests/test_column_retire.py checks they
# are equal), not only those that fold or ALTER mirror columns, so the exclusion never
# needs proving again; one with no Flight is declared not deployed.
RETIRE_COMMANDS = ("apply", "backfill", "table-action", "table-membership", "quarantine")


def level_active(rows, level):
    """Whether every stamped command (RETIRE_COMMANDS) records `level` or later, or is
    declared not deployed. From head's releases list ({'c': command, 'g': level, 'n':
    not_deployed_by})."""
    by_command = {r["c"]: r for r in rows or ()}
    for command in RETIRE_COMMANDS:
        row = by_command.get(command)
        if row is None:
            return False
        if row["g"] is None and row["n"] is None:
            return False
        if row["g"] is not None and row["g"] < level:
            return False
    return True


def soft_deletes(current, present, ready):
    """Soft deletes for one table (head, under the lease): `current["soft"]` (the writes'
    mode: the MERGE's soft clauses, the live-row precheck) and `current["soft_ddl"]` ("add":
    the flag columns, "drop": the tombstones and the columns, or None), in the write's
    transaction. `present`: the mirror table has the flag columns. `ready`: the release
    level (releases.deletes_ready); below it the table keeps what it has, never changed.
    An append table is never soft (its deletes hold or are skipped)."""
    wanted = present
    if ready and current.get("capture_mode") != "append":
        wanted = current["deletes_mode"] == "soft"
    current["soft"] = wanted
    current["soft_ddl"] = None if wanted == present else ("add" if wanted else "drop")


def retire_active(rows):
    """Dropped-column handling's gate (COLUMN_RETIRE)."""
    return level_active(rows, COLUMN_RETIRE)


def types_for(rows, requested=None):
    """The type mapping revision a NEW generation gets: native (revision 2) once every
    stamped command runs NATIVE_TYPES, unless the owner asked for text types
    (`requested` "text": the "Resync" action's way out for values revision 2 can't hold);
    otherwise text (revision 1). An existing generation never changes revision."""
    if requested == "text" or not level_active(rows, NATIVE_TYPES):
        return TEXT_TYPES
    return NATIVE


RELEASES_SQL = "SELECT command AS c,keyless_guard AS g,not_deployed_by AS n FROM {s}releases"


# Decisions over rows already read. Both the loop head (under the lease) and the
# idle check (before it) call these, so the two cannot drift apart.


def source_from(row, configured_epoch, source_id="this source"):
    """(epoch, checkpoint) of the registered source. The epoch comes from the
    registration; a configured epoch is only an expectation of it."""
    if not row:
        raise ApplyError("source is not registered; run preflight first")
    refuse_lifecycle(source_id, row.get("lifecycle"))  # deleting or deleted
    if configured_epoch is not None and row["epoch"] != configured_epoch:
        raise ApplyError("configured epoch differs from the registered source epoch")
    return row["epoch"], row["confirmed"]


def key_limit_from(key, cut, version, epoch):
    """(changed, limit) from ingest's key versions. Same version as the mirror: up to
    the last boundary ingest confirmed for that key (nothing while unconfirmed). A later
    version: up to the next version's `cut`, the mirror key's last confirmed boundary.
    """
    if version == key["version"]:
        # key_checked_lsn is a position in key_epoch; a version spans one epoch.
        return False, (key["checked"] or 0) if key["key_epoch"] == epoch else 0
    if cut is None:
        raise ApplyError("key version history is missing; resync required")
    return True, cut


def next_step(current, source_epoch, confirmed, changed, limit):
    """What one loop iteration does: ("hold", Blocked), ("done", None) or
    ("apply", high), the bound of the next batch."""
    if source_epoch != current["epoch"]:
        return "hold", Blocked(
            "needs_resync",
            'the source\'s position was reset (a new epoch); use the "Resync" action',
            code="epoch_changed",
        )
    if changed and current["applied"] >= limit:
        return "hold", Blocked(
            "needs_resync",
            'the source table\'s key (replica identity) changed; use the "Resync" action',
            code="key_changed",
        )
    high = min(confirmed, limit)
    if high <= current["applied"]:
        return "done", None
    return "apply", high


def pin_holds(pin, current):
    """The table pin belongs to the mirror's generation and holds the log from
    its checkpoint on (Retention.require's precondition)."""
    return (
        pin is not None
        and pin["generation"] == current["generation"]
        and (pin["epoch"], pin["lsn"]) <= (current["epoch"], current["applied"])
    )


def create_mirror_table(con, mirror, current, columns):
    """Typed mirror (or staging) table. No secondary indexes: DuckDB refuses to
    RENAME a table other catalog entries depend on, and publication renames.

    Append (keyless insert-only) capture: no PRIMARY KEY (duplicate rows stay), and
    `_cdc_event_ordinal` beside the commit lsn, so (lsn, ordinal) names every row. The
    lsn and time are nullable: a snapshot row has neither (keyless design D6)."""
    definitions = ",".join(f"{quoted(c.name)} {c.dtype}" for c in columns)
    keys = ",".join(quoted(k) for k in current["keys"])
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {mirror}.{quoted(current['schema'])}")
    if current.get("capture_mode") == "append":
        con.execute(
            f"CREATE TABLE {current['target']} ({definitions},"
            "_cdc_commit_lsn UBIGINT,_cdc_event_ordinal UBIGINT NOT NULL,"
            "_cdc_updated_at TIMESTAMPTZ)"
        )
        return
    con.execute(
        f"CREATE TABLE {current['target']} ({definitions},"
        "_cdc_commit_lsn UBIGINT NOT NULL,_cdc_updated_at TIMESTAMPTZ NOT NULL,"
        f"PRIMARY KEY({keys}))"
    )


def take_lease(owner, update, read, parameters, key, token, busy):
    """Shared by the apply table lease and the backfill generation lease: see
    Apply.acquire. `update` takes `parameters`; `read` takes `key`."""
    if token is not None:
        count = owner.execute(update + " AND token=?", [*parameters, token]).fetchone()[0]
        if count != 1:
            raise LeaseBusy(busy)
        return token + 1
    with owner.transaction():
        if owner.execute(update, parameters).fetchone()[0] != 1:
            raise LeaseBusy(busy)
        return owner.execute(read, key).fetchone()[0]


# When a table first left `live`: kept across held-to-held transitions, cleared by
# `live`. Takes the new state as its parameter.
HELD_SINCE = (
    "held_since=CASE WHEN ?='live' THEN NULL ELSE coalesce(held_since,current_timestamp) END"
)


# Mirror metadata columns added by format 2 (created with new mirrors, ALTERed into old).
V2_COLUMNS = {
    "apply_state": (("blocked_unit_start_lsn", "UBIGINT"),),
    "quarantine": (
        ("unit_start_lsn", "UBIGINT"),
        ("unit_end_lsn", "UBIGINT"),
        ("unit_digest", "VARCHAR"),
    ),
}


def with_v2_columns(added):
    return {
        **added,
        **{table: tuple(added.get(table, ())) + columns for table, columns in V2_COLUMNS.items()},
    }


OPTIONAL_STATE = (
    "capture_mode",
    "ignore_deletes",
    "hold_code",
    "retired_columns",
    "dropped_columns",
    "type_mapping",
    "excluded_columns",
    "deletes",
    "type_widening",
    "table_renames",
)


class Apply:
    # The change-log format this consumer reads; apply2.Apply2 sets 2. Action wrappers
    # dispatch on it without a read (a v1 action issues no extra statement).
    format_version = 2
    # The mirror's _cdc metadata tables. Columns added after a table first shipped
    # go in ADDED_COLUMNS: ALTERed into existing stores, created with new ones.
    MIRROR_TABLES = {
        "apply_state": "CREATE TABLE IF NOT EXISTS {m}apply_state (relation_id UINTEGER PRIMARY KEY, "
        "schema_name VARCHAR, table_name VARCHAR, key_columns VARCHAR, generation_id VARCHAR, "
        "epoch INTEGER, applied_through_lsn UBIGINT, columns VARCHAR, state VARCHAR, "
        "detail VARCHAR, blocked_commit_lsn UBIGINT, token BIGINT, holder VARCHAR, "
        "expires_at TIMESTAMPTZ, guard VARCHAR, updated_at TIMESTAMPTZ)",
        "generations": "CREATE TABLE IF NOT EXISTS {m}generations (generation_id VARCHAR PRIMARY KEY, "
        "relation_id UINTEGER, mode VARCHAR, epoch INTEGER, pin_lsn UBIGINT, "
        "marker_lsn UBIGINT, state VARCHAR, created_at TIMESTAMPTZ)",
        "runs": "CREATE TABLE IF NOT EXISTS {m}runs (run_id VARCHAR, relation_id UINTEGER, "
        "status VARCHAR, boundary UBIGINT, detail VARCHAR, updated_at TIMESTAMPTZ, "
        "PRIMARY KEY(run_id, relation_id))",
        # Transactions an operator skips for one generation of a table (table_actions).
        "quarantine": "CREATE TABLE IF NOT EXISTS {m}quarantine (relation_id UINTEGER, "
        "generation_id VARCHAR, epoch INTEGER, commit_lsn UBIGINT, reason VARCHAR, "
        "actor VARCHAR, run_id VARCHAR, created_at TIMESTAMPTZ, "
        "PRIMARY KEY(relation_id, generation_id, epoch, commit_lsn))",
        # Action-Flight dry runs (action_flight): spent once by the real run.
        "previews": "CREATE TABLE IF NOT EXISTS {m}previews (id VARCHAR PRIMARY KEY, "
        "action VARCHAR, inputs_hash VARCHAR, created_at TIMESTAMPTZ, used_at TIMESTAMPTZ, "
        "used_by VARCHAR, actor VARCHAR)",
        # An owner's answer to an ambiguous schema change (the table-action map-columns),
        # per generation, schema version and the step's first commit: what each missing
        # column became. Apply reads it for exactly that step (dev-docs/apply.md, dropped
        # columns).
        "column_maps": "CREATE TABLE IF NOT EXISTS {m}column_maps (relation_id UINTEGER, "
        "generation_id VARCHAR, schema_version VARCHAR, commit_lsn UBIGINT, old_name VARCHAR, "
        "new_name VARCHAR, kind VARCHAR, mode VARCHAR, run_id VARCHAR, actor VARCHAR, "
        "created_at TIMESTAMPTZ, "
        "PRIMARY KEY(relation_id, generation_id, schema_version, commit_lsn, old_name))",
    }
    # The source key version the mirror was built under (see key_limit).
    # held_since: when the table first left `live` (kept across held-to-held
    # transitions, cleared by `live`), for the operations Dive.
    ADDED_COLUMNS = with_v2_columns(
        {
            # What a preview promised, for the refusal text (action_base.stale_reason).
            "previews": (("decided", "VARCHAR"),),
            # A log-only generation's type mapping revision (start-from-log writes it;
            # Backfill.ADDED_COLUMNS replaces this entry with all of GENERATION_COLUMNS).
            "generations": (("type_mapping", "INTEGER"), ("excluded_columns", "VARCHAR")),
            "apply_state": (
                ("key_version", "INTEGER"),
                ("held_since", "TIMESTAMPTZ"),
                # NULL: keyed. Unused until the release that adds append capture.
                ("capture_mode", "VARCHAR"),
                # Append capture's skipped DELETE events (ignore_deletes), written with
                # the checkpoint. Unused until the release that adds append capture.
                ("deletes_ignored", "UBIGINT"),
                # Append capture: the DELETE option fixed for this generation (copied from
                # the registry at start), and the last TRUNCATE applied in place (D10).
                ("ignore_deletes", "BOOLEAN"),
                ("last_truncate_lsn", "UBIGINT"),
                # apply_status.hold_code (hold_codes.HOLD_CODES; NULL when live), written by
                # every state change together with hold_code_at = that statement's
                # updated_at. A later statement by an older build bumps updated_at but not
                # hold_code_at, so the snapshot reports the code only while they're equal.
                ("hold_code", "VARCHAR"),
                ("hold_code_at", "TIMESTAMPTZ"),
                # Columns dropped at the source and kept with frozen values (retired_json:
                # generation-scoped). Written only by a build with dropped-column handling.
                ("retired_columns", "VARCHAR"),
                # The table's own dropped-columns mode (retire | remove; NULL: the source's
                # default, drop_mode.py), set by the table-action set-dropped-columns.
                ("dropped_columns", "VARCHAR"),
                # A schema hold's columns (missing and added, the version), for the
                # operations Dive's map-columns form: written with every state change, so
                # NULL unless the current hold is one (reconcile's Blocked.diff).
                ("schema_diff", "VARCHAR"),
                # The generation's type mapping revision (mirror.TYPE_MAPPINGS; NULL: 1,
                # text), copied from its generations row: a mirror keeps its types until a
                # resync builds a new generation (dev-docs/design.md, type mapping).
                ("type_mapping", "INTEGER"),
                # Column exclusion: the generation's set and the names its frames have shown
                # excluded (mirror.ExclusionState, generation-scoped JSON; NULL: none), its
                # start copied from its generations row.
                ("excluded_columns", "VARCHAR"),
                # The table's own delete handling (hard | soft; NULL: the source's default,
                # deletes_mode.py), set by the table-action set-deletes.
                ("deletes", "VARCHAR"),
                # The table's own schema policy (schema_policy.py; NULL: the source's
                # default), set by the table-action set-schema-policy.
                ("type_widening", "VARCHAR"),
                ("table_renames", "VARCHAR"),
            ),
        }
    )

    def __init__(self, con, config, *, retention=None):
        self.con, self.config = con, config
        self._state_columns = None
        # Tables this run moved into a held state (needs_action, needs_resync): a transition
        # the run made itself, so it starts the notifier at once (chain.kick_notifier).
        self.new_holds = []
        # The schema changes this run followed (cdc_ops.schema_changes rows), each added once
        # its batch committed; ops_apply.report_apply writes them with the run's rows.
        self.schema_changes = []
        # Tables held `renamed` whose rename this run asks the table-membership Flight to
        # follow (ApplyRun._follows_rename): (relation_id, the hold's detail), started by cli.
        self.follow_renames = []
        self.mirror = quoted(config.mirror_database)
        self.prefixes = {
            "{m}": f"{self.mirror}._cdc.",
            "{s}": f"{quoted(config.database)}.{quoted(config.source_id)}.",
        }
        # The default is the active whole-unit retention; the apply2 aliases' factory can inject one.
        if retention is None:
            retention = Retention(con, config.database, config.source_id, config.lease_seconds)
        self.retention = retention
        from cdc_flight.core.log.unit_store import UnitReader

        self.reader = UnitReader(con, config)
        # schema_version -> Relation JSON, served to fold_batch. It accumulates safely:
        # a version names one relation layout (it hashes the oid and the identity), so
        # one version never maps to two descriptors (_present also refuses that).
        self._v1_descriptors = {}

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

    def mirror_catalog(self):
        """{table: {column, ...}} in the mirror's _cdc schema, from the client's catalog
        (no MotherDuck round trip)."""
        tables = {}
        for table, column in self.con.execute(
            "SELECT table_name,column_name FROM duckdb_columns() "
            "WHERE database_name=? AND schema_name='_cdc'",
            [self.config.mirror_database],
        ).fetchall():
            tables.setdefault(table, set()).add(column)
        return tables

    def mirror_statements(self, catalog):
        """The DDL still missing from `catalog`: nothing on an existing store. A new
        table is created with its added columns, in the order ALTER would add them."""
        statements = [] if catalog else [f"CREATE SCHEMA IF NOT EXISTS {self.mirror}._cdc"]
        for table, statement in self.MIRROR_TABLES.items():
            added = self.ADDED_COLUMNS.get(table, ())
            if table not in catalog:
                assert statement.endswith(")")
                statements.append(statement[:-1] + "".join(f", {c} {t}" for c, t in added) + ")")
                continue
            statements += [
                f"ALTER TABLE {{m}}{table} ADD COLUMN IF NOT EXISTS {column} {dtype}"
                for column, dtype in added
                if column not in catalog[table]
            ]
        return statements

    def check_format(self):
        """Read-only: the stored source is format 2 (protocol, binding, reader capability),
        or SourceMismatch. Writes nothing; initialize() runs it before any DDL, and action
        wrappers call it to refuse a legacy store before touching the mirror."""
        try:
            return self.reader.head()
        except duckdb.CatalogException as exc:
            # No source registry or no protocol_v2 at all: not a format-2 store.
            raise store_mismatch(
                self.con, self.config.database, self.config.source_id,
                "unsupported source protocol; recreate and re-backfill",
            ) from exc  # fmt: skip

    def initialize(self, deadline=None):
        """Create whatever is missing in one mirror transaction (nothing on an existing
        store), then retention's tables in their own: a write transaction touches one
        database. Another run initializing the same mirror at once (setup's two lanes start a
        new source's first backfills together; an upgrade adds columns) is retried
        (retention_common.initializing; `deadline`: the run's end, time.monotonic())."""
        self.check_format()  # a legacy or unknown store refuses before any mirror DDL

        def step():
            statements = self.mirror_statements(self.mirror_catalog())
            if statements:
                with self.transaction():
                    for statement in statements:
                        self.execute(statement)

        initializing(step, deadline=deadline)
        self.retention.initialize(deadline)
        self._state_columns = {c: c for c in OPTIONAL_STATE}

    def _optional_state(self):
        # NULL on a mirror no new apply initialized (compact)
        if self._state_columns is None:
            sql = (
                "SELECT column_name FROM duckdb_columns() WHERE database_name=? "
                "AND schema_name='_cdc' AND table_name='apply_state'"
            )
            have = {c for (c,) in self.con.execute(sql, [self.config.mirror_database]).fetchall()}
            self._state_columns = {c: c if c in have else "NULL" for c in OPTIONAL_STATE}
        return self._state_columns

    # Registration ---------------------------------------------------------

    def registered(self, table, *, with_empty=False, append_ok=False):
        schema, name = table_name(table)
        row = self.execute(
            "SELECT relation_id,key_columns,empty_after_slot,capture_mode,catalog_key,"
            "held_reason FROM {s}tables "
            "WHERE schema_name=? AND table_name=? " + BY_NAME,
            [schema, name],
        ).fetchone()
        if not row:
            raise ApplyError(f"{table} is not registered; run preflight and ingest first")
        refusal = append_refusal(table, row[3], row[1], row[4], row[5], append_ok=append_ok)
        if refusal:
            raise ApplyError(refusal)
        if append_ok:
            return row[0], row[3]
        result = (row[0], tuple(json.loads(row[1])))
        return (*result, row[2]) if with_empty else result

    def source_position(self):
        """(epoch, checkpoint) of the registered source. The epoch comes from the
        registration; a configured epoch is only an expectation of it."""
        row = self.execute(
            "SELECT epoch,confirmed_lsn,lifecycle FROM {s}source WHERE id=1"
        ).fetchone()
        return source_from(
            row and dict(epoch=row[0], confirmed=row[1], lifecycle=row[2]),
            self.config.epoch,
            self.config.source_id,
        )

    def key_limit(self, relation_id, version, epoch):
        """(changed, limit) from ingest's key versions (IngestLog.record_keys).

        Same version as the mirror: apply goes no further than the last boundary at
        which ingest confirmed that key, and not at all while it is unconfirmed.
        Later version: the key changed after the mirror's version, so apply stops at
        the next version's cut, the last boundary confirmed for the mirror's key.
        """
        current, checked, key_epoch = self.execute(
            "SELECT coalesce(key_version,0),key_checked_lsn,key_epoch FROM {s}tables "
            "WHERE relation_id=?",
            [relation_id],
        ).fetchone()
        key = dict(version=current, checked=checked, key_epoch=key_epoch)
        cut = None
        if version != current:
            row = self.execute(
                "SELECT cut_lsn FROM {s}key_changes WHERE relation_id=? AND version=?",
                [relation_id, version + 1],
            ).fetchone()
            cut = row and row[0]
        return key_limit_from(key, cut, version, epoch)

    def start_from_log(self, table, *, accept_incomplete=False):
        """Publish a log-only generation: the mirror starts empty at the log's start.

        It is exact only when preflight observed the table empty after its slot
        existed: every earlier row's delete is then in the log. Otherwise it
        refuses, unless accept_incomplete records that the mirror may be missing
        rows that existed before capture (mode log_incomplete). Tables with existing
        rows need a backfill generation instead. Never replaces a generation.
        """
        if self.registered(table, append_ok=True)[1] == "append":
            return self.start_append(table, accept_incomplete=accept_incomplete)[0]
        relation_id, keys, empty = self.registered(table, with_empty=True)
        if empty is not True and not accept_incomplete:
            raise ApplyError(
                f"{table} was not observed empty after its slot was created; "
                "use a backfill generation, or accept_incomplete to mirror only later changes"
            )
        mode = "log" if empty is True else "log_incomplete"
        # The log starts under key version 0 (the registered key). After a key
        # change, part of the log is under another key: only a backfill can start.
        if self.execute(
            "SELECT coalesce(key_version,0) FROM {s}tables WHERE relation_id=?", [relation_id]
        ).fetchone()[0]:
            raise ApplyError(f"{table}: source key changed since capture began; use backfill")
        epoch, _ = self.source_position()
        if epoch != 1:
            # The empty-after-slot evidence is about epoch 1's slot; a later epoch's
            # history starts mid-stream, so only a backfill is exact.
            raise ApplyError(f"{table}: the source epoch changed; use a backfill generation")
        schema, name = table_name(table)
        generation = uuid.uuid4().hex
        start = self._initial_position(epoch)
        # The pin comes first: a crash before the mirror commit leaves extra history.
        try:
            self.retention.register_generation(relation_id, generation, epoch, start)
        except TableHeld as exc:
            raise ApplyError(f"{table}: {exc}") from exc
        try:
            self._start_from_log(relation_id, generation, mode, epoch, schema, name, keys, table)
        except ApplyError:
            # A refusal inside the transaction: it rolled back, so the pin protects
            # nothing. Any other error may follow a commit whose response was lost;
            # the pin then stays (apply completes the transfer, or the sweep removes
            # it once it is older than the lease TTL).
            self._release_quietly(generation_owner(generation), generation)
            raise
        # After the commit; if this fails, ensure_pin completes it before apply reads.
        self.transfer_quietly(relation_id, generation, epoch, start)
        return generation

    def start_append(self, table, **options):
        """An append table's log-only generation at S (append_apply.start_append)."""
        from cdc_flight.core.apply.append_apply import start_append

        return start_append(self, table, **options)

    def _initial_position(self, epoch):
        # The recorded epoch start; missing evidence fails closed (Retention2).
        return self.retention.initial_cut(epoch)

    def _start_from_log(self, relation_id, generation, mode, epoch, schema, name, keys, table):
        """v1's statements with the recorded epoch start in place of 0: the state row
        and the pin hold the same cut, so the first page starts on the chain."""
        start = self._initial_position(epoch)
        # The new generation's type mapping (types_for: native once gated).
        types = types_for([dict(zip("cgn", r)) for r in self.execute(RELEASES_SQL).fetchall()])
        # Column exclusion: the registry's list, never written even where older frames
        # still carry values (before ingest activated it).
        self.refuse_widened(relation_id, table)
        excluded = self.registry_exclusion(relation_id)
        excluded = ExclusionState(excluded).to_json(generation) if excluded else None
        with self.transaction():
            if self.execute(
                "SELECT 1 FROM {m}apply_state WHERE relation_id=?", [relation_id]
            ).fetchone():
                raise ApplyError(f"{table} already has a generation; resync replaces it")
            # The spec: create_log_only, NULL -> published, both counts checked.
            from cdc_flight.core.backfill.generation_commands import inserted

            inserted(
                self,
                "create_log_only",
                "generation_insert",
                "INSERT INTO {m}generations (generation_id,relation_id,mode,epoch,pin_lsn,"
                "marker_lsn,state,created_at,type_mapping,excluded_columns) VALUES "
                "(?,?,?,?,?,?,'published',current_timestamp,?,?)",
                [generation, relation_id, mode, epoch, start, start, types, excluded],
            )
            inserted(
                self,
                "create_log_only",
                "apply_insert",
                "INSERT INTO {m}apply_state (relation_id,schema_name,table_name,key_columns,"
                "generation_id,epoch,applied_through_lsn,columns,state,token,guard,updated_at,"
                "hold_code_at,key_version,type_mapping,excluded_columns) VALUES "
                "(?,?,?,?,?,?,?,NULL,'live',0,uuid()::VARCHAR,current_timestamp,"
                "current_timestamp,0,?,?)",
                [relation_id, schema, name, json.dumps(list(keys)), generation, epoch, start]
                + [types, excluded],
            )

    def refuse_widened(self, relation_id, table):
        """While an unverified widening stands (exclusion.py; the registry's flag), no new
        generation starts: every non-key column would be excluded from it (every column of
        an insert-only table). The hold's own text says the way out."""
        from cdc_flight.core.apply.exclusion import UNVERIFIED_DETAIL

        row = self.execute(
            "SELECT to_json(t)->>'exclusion_widened' FROM {s}tables t WHERE relation_id=?",
            [relation_id],
        ).fetchone()
        if row and row[0] == "true":
            raise ApplyError(f"{table}: {UNVERIFIED_DETAIL}")

    def registry_exclusion(self, relation_id):
        """The table's configured excluded names (cdc_internal's registry; exclusion.py),
        read whether or not this store has the exclusion columns yet."""
        row = self.execute(
            "SELECT to_json(t) FROM {s}tables t WHERE relation_id=?", [relation_id]
        ).fetchone()
        listed = json.loads(row[0]).get("excluded_columns") if row else None
        return frozenset(json.loads(listed)["names"]) if listed else frozenset()

    def transfer_quietly(self, relation_id, generation, epoch, lsn, keep=None):
        try:
            self.retention.transfer(relation_id, generation, epoch, lsn, keep)
        except Exception:
            logger.error("retention pin transfer failed; apply completes it before reading")

    def _release_quietly(self, owner, generation):
        try:
            self.retention.release(owner, generation)
        except Exception:
            logger.error("retention pin release failed; it is swept or kept as extra history")

    # Retention --------------------------------------------------------------

    def ensure_pin(self, relation_id, current, *, pin=None):
        """Read precondition: the table's pin belongs to the mirror's generation and
        holds the log from its checkpoint on. Completes a publication transfer that
        a crash interrupted. Raises PinMissing (fail closed) otherwise. `pin`: the
        table pin as read with `current` under this lease (head), if already read."""
        owner = table_owner(relation_id)
        args = (current["generation"], current["epoch"], current["applied"])
        if pin_holds(pin, current):
            return pin
        try:
            return self.retention.require(owner, *args)
        except PinMissing:
            if self.retention.pin(generation_owner(current["generation"])) is None:
                raise
        self.retention.transfer(relation_id, *args, keep=self.active_generation(relation_id))
        return self.retention.require(owner, *args)

    def active_generation(self, relation_id):
        """The relation's active backfill generation, whose pin must survive."""
        try:
            row = self.execute(
                "SELECT generation_id FROM {m}backfills WHERE relation_id=?", [relation_id]
            ).fetchone()
        except duckdb.CatalogException:
            return None  # backfill never initialized this mirror
        return row[0] if row else None

    def advance_pin(self, relation_id, generation, epoch, committed):
        """After a mirror commit: raise the table pin to `committed`, a checkpoint
        this run committed under its lease (or read under it). Never a value that
        was only attempted: a pin above the committed checkpoint is never lowered
        and would let compaction drop history apply still needs. A failure only
        leaves the pin lower (extra history). Returns whether the pin was raised."""
        try:
            return self.retention.advance(table_owner(relation_id), generation, epoch, committed)
        except Exception:
            logger.error("retention pin advance failed; the log is retained longer")
            return False

    # Fencing --------------------------------------------------------------

    def acquire(self, relation_id, run_id, *, token=None):
        """Take the table's apply lease and return its token.

        With `token`, the value a read just before returned: one UPDATE that also
        requires the token to be unchanged, so the new token is `token + 1`. A run
        that acquired since that read makes this one busy (retried by the next run).
        Without it: the UPDATE, then a read of the new token. Never UPDATE ...
        RETURNING on a fenced row: DuckDB (1.5.6 and 2.0.1) skips write-write conflict
        detection for it."""
        return take_lease(
            self,
            "UPDATE {m}apply_state SET token=token+1,holder=?,guard=uuid()::VARCHAR,"
            "expires_at=current_timestamp+?*INTERVAL '1 second' WHERE relation_id=? "
            "AND (expires_at IS NULL OR expires_at<=current_timestamp)",
            "SELECT token FROM {m}apply_state WHERE relation_id=?",
            [run_id, self.config.lease_seconds, relation_id],
            [relation_id],
            token,
            "another apply run holds this table",
        )

    def guard(self, relation_id, token):
        # Same guard column as acquisition, so a takeover conflicts with this write.
        count = self.execute(
            "UPDATE {m}apply_state SET guard=uuid()::VARCHAR,"
            "expires_at=current_timestamp+?*INTERVAL '1 second' "
            "WHERE relation_id=? AND token=? AND expires_at>current_timestamp",
            [self.config.lease_seconds, relation_id, token],
        ).fetchone()[0]
        if count != 1:
            raise FenceLost("apply lease expired or was replaced")

    def release(self, relation_id, token):
        # One statement: autocommit is its own transaction.
        self.execute(
            "UPDATE {m}apply_state SET guard=uuid()::VARCHAR,holder=NULL,expires_at=NULL "
            "WHERE relation_id=? AND token=?",
            [relation_id, token],
        )

    # State ----------------------------------------------------------------

    def head(self, table):
        """Everything one apply step decides from, in one read (one MotherDuck round
        trip across both databases): the registration, the mirror state, the
        source position, the table's key version and the next version's cut, the
        table pin, and whether another run holds the lease."""
        schema, name = table_name(table)
        optional = self._optional_state()
        row = self.execute(
            "WITH r AS (SELECT relation_id FROM {s}tables WHERE schema_name=? AND table_name=? "
            + BY_NAME
            + ") "
            "SELECT (SELECT relation_id FROM r),"
            "(SELECT {'epoch':epoch,'confirmed':confirmed_lsn,'lifecycle':lifecycle} "
            "FROM {s}source WHERE id=1),"
            "(SELECT {'version':coalesce(key_version,0),'checked':key_checked_lsn,"
            "'key_epoch':key_epoch,'held_reason':held_reason,'held_detail':held_detail,"
            "'capture_mode':capture_mode,'key_columns':key_columns,'catalog_key':catalog_key} "
            "FROM {s}tables WHERE relation_id=(SELECT relation_id FROM r)),"
            "(SELECT {'generation_id':generation_id,'epoch':epoch,"
            "'applied':applied_through_lsn,'columns':columns,'state':state,"
            "'key_columns':key_columns,'schema_name':schema_name,'table_name':table_name,"
            "'key_version':coalesce(key_version,0),'token':token,"
            f"'capture_mode':{optional['capture_mode']},"
            f"'ignore_deletes':{optional['ignore_deletes']},"
            f"'retired_columns':{optional['retired_columns']},"
            f"'dropped_columns':{optional['dropped_columns']},"
            f"'type_mapping':{optional['type_mapping']},"
            f"'excluded_columns':{optional['excluded_columns']},"
            f"'deletes':{optional['deletes']},"
            f"'type_widening':{optional['type_widening']},"
            f"'table_renames':{optional['table_renames']},'detail':detail,"
            "'held':coalesce(expires_at>current_timestamp,false),"
            # A resync in progress (a hold's text says so).
            "'resyncing':(SELECT count(*)>0 FROM {m}generations g WHERE "
            "g.relation_id=apply_state.relation_id AND g.state IN ('snapshotting',"
            "'catching_up')),"
            # Soft deletes: whether the mirror table has the flag columns (deletes_mode).
            "'flags':(SELECT count(*)>0 FROM duckdb_columns() c WHERE c.database_name=? "
            "AND c.schema_name=apply_state.schema_name AND c.table_name=apply_state.table_name "
            f"AND c.column_name='{deletes_mode.DELETED}')}} "
            "FROM {m}apply_state WHERE relation_id=(SELECT relation_id FROM r)),"
            "(SELECT {'cut':cut_lsn,'reason':reason,'detail':detail} FROM {s}key_changes "
            "WHERE relation_id=(SELECT relation_id FROM r) "
            "AND version=(SELECT coalesce(key_version,0)+1 FROM {m}apply_state "
            "WHERE relation_id=(SELECT relation_id FROM r))),"
            "(SELECT {'generation':generation_id,'epoch':source_epoch,'lsn':pinned_lsn} "
            "FROM {s}retention_pins WHERE owner='table:'||(SELECT relation_id FROM r)),"
            # An append table's catalog hold (catalog_checks): the first key change with a
            # reason past its generation's version (epoch transitions' rows have none).
            "(SELECT {'cut':cut_lsn,'reason':reason,'detail':detail} FROM {s}key_changes "
            "WHERE relation_id=(SELECT relation_id FROM r) AND reason IS NOT NULL "
            "AND version>(SELECT coalesce(key_version,0) FROM {m}apply_state "
            "WHERE relation_id=(SELECT relation_id FROM r)) ORDER BY version LIMIT 1),"
            + self.SKIP_QUERY
            + ",(SELECT list({'c':command,'g':keyless_guard,'n':not_deployed_by}) "
            "FROM {s}releases)"
            ",(SELECT list({'v':c.schema_version,'o':c.old_name,'n':c.new_name,'k':c.kind,"
            "'m':c.mode,'c':c.commit_lsn}) FROM {m}column_maps c JOIN {m}apply_state a "
            "USING (relation_id,generation_id) WHERE c.relation_id=(SELECT relation_id FROM r))",
            [schema, name, self.config.mirror_database],
        ).fetchone()
        relation_id, source, key, state, change, pin, append_hold, skip, releases, maps = row
        # The next key change's cut, and its catalog reason (catalog_checks; None: a key).
        cut, cut_reason, cut_detail = (
            (change["cut"], change["reason"], change["detail"]) if change else (None, None, None)
        )
        if relation_id is None:
            raise ApplyError(f"{table} is not registered; run preflight and ingest first")
        current = held = None
        if state is not None:
            values = list(state.values())
            current = self._state_dict(values[:19])
            current["detail"], held = values[19], values[20]
            current["exclusion"] = replace(current["exclusion"], resyncing=bool(values[21]))
            soft_deletes(current, bool(values[22]), deletes_ready(releases))
            # Schema changes followed (schema_policy.py): only at SCHEMA_FOLLOW.
            current["schema_follow"] = schema_follow_ready(releases)
            current["retire"] = retire_active(releases)
            current["gate_closed"] = not current["retire"]  # only apply's own head says so
            current["maps"] = column_maps(maps)
        return dict(
            relation_id=relation_id,
            source=source,
            key=key,
            current=current,
            held=held,
            cut=cut,
            cut_reason=cut_reason,
            cut_detail=cut_detail,
            append_hold=append_hold,
            pin=pin,
            skip=self._skip_set(skip),
        )

    # head's last column: the whole units the current generation quarantined.
    SKIP_QUERY = (
        "(SELECT list({'s':q.unit_start_lsn,'e':q.unit_end_lsn,'d':q.unit_digest}) "
        "FROM {m}quarantine q JOIN {m}apply_state a USING (relation_id,generation_id,epoch) "
        "WHERE relation_id=(SELECT relation_id FROM r) AND q.unit_start_lsn IS NOT NULL)"
    )

    @staticmethod
    def _skip_set(rows):
        return {(r["s"], r["e"], r["d"]) for r in rows or ()}

    def state(self, relation_id):
        optional = self._optional_state()
        row = self.execute(
            "SELECT generation_id,epoch,applied_through_lsn,columns,state,key_columns,"
            "schema_name,table_name,coalesce(key_version,0),token,"
            f"{optional['capture_mode']},{optional['ignore_deletes']},"
            f"{optional['retired_columns']},{optional['dropped_columns']},"
            f"{optional['type_mapping']},{optional['excluded_columns']},{optional['deletes']},"
            f"{optional['type_widening']},{optional['table_renames']} "
            "FROM {m}apply_state WHERE relation_id=?",
            [relation_id],
        ).fetchone()
        return None if not row else self._state_dict(row)

    def _state_dict(self, row):
        generation, epoch, applied, columns, state, keys, schema, name, key_version, token = row[
            :10
        ]
        mode, ignore_deletes = row[10:12] if len(row) > 10 else (None, None)
        retired = row[12] if len(row) > 12 else None
        dropped = row[13] if len(row) > 13 else None
        types = (row[14] if len(row) > 14 else None) or TEXT_TYPES
        exclusion = ExclusionState.from_json(row[15] if len(row) > 15 else None, generation)
        deletes = row[16] if len(row) > 16 else None
        widening = row[17] if len(row) > 17 else None
        renames = row[18] if len(row) > 18 else None
        columns = None if columns is None else [Column(*c) for c in json.loads(columns)]
        return dict(
            capture_mode=mode,  # None: keyed; "append": keyless insert-only
            ignore_deletes=bool(ignore_deletes),
            generation=generation,
            epoch=epoch,
            applied=applied,
            columns=columns,
            retired=retired_from(retired, generation, columns),
            removed=removed_from(retired, generation),
            dropped_columns=dropped,  # the table's own setting (NULL: the source's)
            types=types,  # the generation's type mapping revision (mirror.TYPE_MAPPINGS)
            exclusion=exclusion,  # the generation's excluded columns (mirror.ExclusionState)
            drop_mode=drop_mode.effective(dropped, self.config.dropped_columns),
            deletes=deletes,  # the table's own delete handling (NULL: the source's)
            deletes_mode=deletes_mode.effective(deletes, self.config.deletes),
            # The table's own schema policy (NULL: the source's) and the effective modes.
            type_widening=widening,
            table_renames=renames,
            widening_mode=schema_policy.effective(
                schema_policy.TYPE_WIDENING, widening, self.config.type_widening
            ),
            renames_mode=schema_policy.effective(
                schema_policy.TABLE_RENAMES, renames, self.config.table_renames
            ),
            schema_follow=False,  # head() sets it from the release level (SCHEMA_FOLLOW)
            soft=False,  # soft deletes: head() sets it (soft_deletes)
            retire=False,  # dropped-column handling; head() sets it from the release level
            state=state,
            keys=tuple(json.loads(keys)),
            target=f"{self.mirror}.{quoted(schema)}.{quoted(name)}",
            schema=schema,
            table=name,
            key_version=key_version,
            token=token,  # for acquire(token=...) right after this read
        )

    def set_state(
        self,
        relation_id,
        token,
        expected,
        *,
        state,
        detail=None,
        blocked_commit_lsn=None,
        code=None,
    ):
        """A state-only transition (expiry, pause, resume, retry), inside the caller's
        mirror transaction after `guard`: a compare-and-set on the token and `expected`
        (state, generation, epoch, checkpoint, as state() returns). Returns whether the
        row matched. Clearing the blocked commit clears the blocked unit too. `code`: the
        hold's code (None for live). A mirror no new apply initialized yet (compact's
        expiry, before apply's first run of this build) has no hold columns: left out."""
        hold = self._optional_state()["hold_code"] == "hold_code"
        count = self.execute(
            "UPDATE {m}apply_state SET state=?,detail=?,blocked_commit_lsn=?,"
            "blocked_unit_start_lsn=CASE WHEN ?::UBIGINT IS NULL THEN NULL "
            "ELSE blocked_unit_start_lsn END,"
            + HELD_SINCE
            + ","
            + ("hold_code=?,hold_code_at=current_timestamp," if hold else "")
            + "updated_at=current_timestamp WHERE relation_id=? AND token=? AND state=? "
            "AND generation_id=? AND epoch=? AND applied_through_lsn=?",
            [
                state,
                detail,
                blocked_commit_lsn,
                blocked_commit_lsn,
                state,
                *([code] if hold else []),
                relation_id,
                token,
                expected["state"],
                expected["generation"],
                expected["epoch"],
                expected["applied"],
            ],
        ).fetchone()[0]
        return count == 1

    def _set_state(
        self,
        relation_id,
        token,
        expected,
        *,
        boundary,
        columns,
        state,
        detail,
        commit,
        code,
        diff=None,
    ):
        """The guarded checkpoint update. While held on a commit, the checkpoint is that
        commit's unit start, recorded as blocked_unit_start_lsn (never inferred later).
        `code`: the hold's code (Blocked.code), None when live."""
        count = self.execute(
            "UPDATE {m}apply_state SET applied_through_lsn=?,columns=?,state=?,detail=?,"
            "blocked_commit_lsn=?,blocked_unit_start_lsn=?," + HELD_SINCE + ","
            "hold_code=?,hold_code_at=current_timestamp,schema_diff=?,"
            "updated_at=current_timestamp WHERE relation_id=? AND token=? "
            "AND generation_id=? AND epoch=? AND applied_through_lsn=?",
            [
                boundary,
                column_json(columns),
                state,
                detail,
                commit,
                boundary if commit is not None else None,
                state,
                code,
                None if diff is None else json.dumps(diff, sort_keys=True),
                relation_id,
                token,
                expected["generation"],
                expected["epoch"],
                expected["applied"],
            ],
        ).fetchone()[0]
        if count != 1:
            raise FenceLost("apply checkpoint changed underneath this run")
        if state in ("needs_action", "needs_resync") and expected.get("state") != state:
            self.new_holds.append(relation_id)

    def _set_retired(self, relation_id, token, current, columns, boundary):
        """The batch's retired columns, in the checkpoint's transaction (after it: the
        fence has passed). Only when they changed, so a steady run writes nothing more.
        Each irreversible step gets a runs row too: a retired column's frozen values
        discarded by its re-add, and a column remove mode dropped from the mirror."""
        if columns.exclusion is not None:  # column exclusion's state (exclusion_step)
            self.execute(
                "UPDATE {m}apply_state SET excluded_columns=? WHERE relation_id=? AND token=?",
                [columns.exclusion.to_json(current["generation"]), relation_id, token],
            )
        unchanged = tuple(columns.retired) == tuple(current.get("retired", ()))
        retyped = retyped_columns(
            current["columns"],
            columns,
            columns.readded,
            {new for _, new, _, _ in columns.renamed},
        )
        if (
            unchanged
            and not columns.removed
            and not columns.readded
            and not columns.renamed
            and not columns.excluded
            and not retyped
        ):
            return
        removed = (*current.get("removed", ()), *columns.removed)
        if not unchanged or columns.removed:
            self.execute(
                "UPDATE {m}apply_state SET retired_columns=? WHERE relation_id=? AND token=?",
                [
                    retired_json(current["generation"], columns.retired, removed),
                    relation_id,
                    token,
                ],
            )
        live = {c.name for c in columns}
        types = mapping(self.reader.kind)
        audit = (
            [
                (
                    "column_readded",
                    name,
                    DROPPED_DETAIL,
                    "back at the source: its old values were discarded; existing rows read NULL",
                )
                for name in columns.readded
            ]
            + [
                (
                    "column_renamed",
                    old,
                    f"renamed to {new!r} by the owner's mapping",
                    "its values are kept under the new name"
                    + ("; the retired column of that name was discarded" if discards else ""),
                )
                for old, new, _, discards in columns.renamed
            ]
            + [
                (
                    "column_removed",
                    r.column.name,
                    DROPPED_DETAIL,
                    REMOVED_EFFECT,
                )
                for r in columns.removed
                if r.column.name not in live
            ]
            + [
                (
                    "column_excluded",
                    name,
                    f"excluded at commit {at}",
                    "its retired copy was removed from the mirror"
                    if retired_copy
                    else "removed from the mirror; its values are no longer kept",
                )
                for name, at, retired_copy in columns.excluded
            ]
            + [
                (
                    "column_retyped",
                    new.name,
                    RETYPED_DETAIL.format(
                        old=types.source_type_text(old.type_oid, old.typmod),
                        new=types.source_type_text(new.type_oid, new.typmod),
                    ),
                    RETYPED_EFFECT.format(old=old.dtype, new=new.dtype),
                )
                for old, new in retyped
            ]
        )
        run = current.get("run_id") or uuid.uuid4().hex
        # The followed schema changes (cdc_ops.schema_changes, the Dive's History): the
        # column changes apply made on its own or by the owner's mapping.
        current.setdefault("pending_changes", []).extend(
            dict(
                relation_id=relation_id,
                table_name=f"{current['schema']}.{current['table']}",
                run_id=run,
                code=status,
                column_name=name,
                detail=when,
                effect=what,
            )
            for status, name, when, what in audit
            if status in SCHEMA_CHANGE_CODES
        )
        for status, name, when, what in audit:
            self.execute(
                "INSERT INTO {m}runs (run_id,relation_id,status,boundary,detail,updated_at) "
                "VALUES (?,?,?,?,?,current_timestamp) ON CONFLICT DO UPDATE SET "
                "status=excluded.status,boundary=excluded.boundary,detail=excluded.detail,"
                "updated_at=excluded.updated_at",
                [
                    f"{run}:{status}:{name}",
                    relation_id,
                    status,
                    boundary,
                    f"column {name!r} ({when}): {what}",
                ],
            )

    def hold(self, relation_id, token, current, blocked):
        """Record a held state without applying anything further."""
        with self.transaction():
            self.guard(relation_id, token)
            self._set_state(
                relation_id,
                token,
                current,
                boundary=current["applied"],
                columns=current["columns"],
                state=blocked.state,
                detail=blocked.reason,
                commit=blocked.commit_lsn,
                code=blocked.code,
                diff=getattr(blocked, "diff", None),
            )

    # Reading the log (format 2: UnitReader pages complete units) -----------------

    def descriptors(self, relation_id, versions, epoch):
        """fold_batch's descriptor lookup (also from _probe and isolate_poison): the
        current batch's own descriptors, never v1's schema_versions table."""
        return {v: self._v1_descriptors[v] for v in versions if v in self._v1_descriptors}

    def _present(self, events, descriptors_by_key, relation_id):
        """Events as v1's fold reads them (lazy cells), plus v1-shaped descriptors."""
        # Imported once per call, outside the per-event loop, and not at module level,
        # so table-membership never loads mirror2.
        from cdc_flight.core.apply.mirror2 import to_v1

        by_version, presented, indices = {}, [], {}
        sets = getattr(descriptors_by_key, "excluded", None)
        for event in events:
            if event["op"] == "truncate":
                presented.append(dict(event, full_old=False, payload={"old": None, "new": None}))
                continue
            desc = descriptors_by_key[
                (relation_id, event["schema_version"], event["key_layout_hash"])
            ]
            known = by_version.setdefault(event["schema_version"], desc)
            if known.json != desc.json:
                raise ValueError("one schema version with two relation descriptors")
            # Format 3: the names the event's frame excludes (its exclusion_hash's set),
            # EXCLUDED exactly at their indices (to_v1 checks), and the step's set.
            excluded = sets(event) if sets is not None else frozenset()
            if not excluded:
                presented.append(to_v1(event, desc.names))
                continue
            at = indices.get((desc.names, excluded))
            if at is None:
                at = indices[(desc.names, excluded)] = tuple(
                    i for i, name in enumerate(desc.names) if name in excluded
                )
            presented.append(dict(to_v1(event, desc.names, None, at), excluded=excluded))
        descriptors = {v: d.json for v, d in by_version.items()}
        self._v1_descriptors.update(descriptors)
        return presented, descriptors

    @staticmethod
    def _key_mismatch(keys, events, descriptors_by_key, relation_id, skipped=()):
        """The first event (outside `skipped` units) whose descriptor's key layout is
        not `keys`, or None. Key changes activate only at unit boundaries."""
        keys = tuple(keys)
        for event in events:
            if event["op"] == "truncate" or event["unit_start_lsn"] in skipped:
                continue
            desc = descriptors_by_key.get(
                (relation_id, event["schema_version"], event["key_layout_hash"])
            )
            if desc is None:
                raise ValueError("format-2 event references an unknown descriptor")
            if tuple(desc.keys) != keys:
                return event
        return None

    # Planning -------------------------------------------------------------

    def fold_batch(self, relation_id, current, events, *, descriptors=None):
        """Reconcile schema and fold; cut before the first transaction that blocks.

        Returns (usable events, mirror columns, images, blocked or None).
        `descriptors`: already read (checked_descriptors); read here otherwise.
        An append table never folds (append_batch).
        """
        versions = {e["schema_version"] for e in events if e["op"] != "truncate"}
        if descriptors is None:
            descriptors = self.descriptors(relation_id, versions, current["epoch"])
        if versions - set(descriptors):
            raise ApplyError("change-log event references an unknown schema version")
        if current.get("capture_mode") == "append":
            from cdc_flight.core.apply.append_apply import append_batch

            return append_batch(self, relation_id, current, events, descriptors)
        # Per version, parsed once; this call only (descriptors are per relation, epoch).
        full_identity = {}
        blocked = None
        usable = events
        retire = current.get("retire", False)
        start = current.get("exclusion") or ExclusionState()
        while True:
            columns = current["columns"]
            if retire and columns is not None:
                columns = MirrorColumns(columns, current.get("retired", ()))
            exclusion, dropped = start, []
            # Each step once: a version and its frames' exclusion set (an exclusion change
            # re-describes a relation under the same version). With dropped-column
            # handling, each change of step in event order instead (a drop and a re-add
            # return to an earlier layout, and so to its version), with every event's step
            # for strip_readded.
            seen, steps, previous = [], [], None
            try:
                for event in usable:
                    version = event["schema_version"]
                    step_key = (version, event.get("excluded", frozenset()))
                    if event["op"] == "truncate" or step_key == previous:
                        steps.append(len(seen) - 1)
                        continue
                    if not retire and step_key in seen:
                        continue
                    seen.append(step_key)
                    steps.append(len(seen) - 1)
                    previous = step_key
                    try:
                        if exclusion or step_key[1]:
                            # Before reconcile: a newly excluded live column leaves the
                            # mirror; one seen excluded back with values holds.
                            columns, exclusion, gone = exclusion_step(
                                columns,
                                exclusion,
                                step_key[1],
                                descriptors[version],
                                event["commit_lsn"],
                            )
                            dropped.extend(gone)
                        columns = reconcile(
                            columns,
                            descriptors[version],
                            current["keys"],
                            retire=event["commit_lsn"] if retire else None,
                            step=len(seen) - 1,
                            remove=current.get("drop_mode") == "remove",
                            retire_ts=event.get("commit_ts_us"),
                            closed=current.get("gate_closed", False),
                            types=current.get("types", TEXT_TYPES),
                            mapping=current.get("maps", {}).get((version, event["commit_lsn"]))
                            if retire
                            else None,
                            hidden=exclusion.names,
                            kind=self.reader.kind,
                            widen=bool(current.get("schema_follow"))
                            and current.get("widening_mode") == "in_place",
                        )
                        if not retire:
                            _back_below_the_level(columns, current)
                    except Blocked as exc:
                        exc.commit_lsn = event["commit_lsn"]
                        if getattr(exc, "diff", None) is not None:
                            exc.diff["schema_version"] = version
                        raise
                if retire:
                    usable = strip_readded(
                        translate_renamed(usable, columns, steps), columns, steps
                    )
                for event in usable:
                    version = event["schema_version"]
                    if event["op"] == "truncate":
                        event["full_old"] = False
                        continue
                    if version not in full_identity:
                        full_identity[version] = json.loads(descriptors[version])["identity"] == "f"
                    event["full_old"] = full_identity[version]
                columns = with_exclusion(columns, dropped, start, exclusion)
                names = [c.name for c in columns] if columns else []
                images = fold(
                    {},
                    usable,
                    current["keys"],
                    names,
                    float_keys=mapping(self.reader.kind).float_keys(columns, current["keys"]),
                    soft=current.get("soft", False),
                    kind=self.reader.kind,
                )
                return usable, columns, images, blocked
            except Blocked as exc:
                blocked = exc
                usable = [e for e in usable if e["commit_lsn"] < exc.commit_lsn]

    # Writing --------------------------------------------------------------

    def stage(self, directory, keys, columns, images, soft=False):
        """One Parquet over `columns` (and, after them, any column retired in this batch:
        its cells known only where a pre-drop event set them). A delete stages its key, or
        in soft mode every cell its image knows (the tombstone's values)."""
        columns = list(columns) + _retired_in_batch(columns)
        index = {c.name: i for i, c in enumerate(columns)}
        data = {f"c{i}": [] for i in range(len(columns))}
        meta = dict(_s_op=[], _s_known=[], _s_complete=[], _s_lsn=[], _s_ts=[])
        for key, image in images.items():
            values = dict(image.values)
            if image.op == "delete" and not soft:
                values = dict(zip(keys, key))
            for column in columns:
                data[f"c{index[column.name]}"].append(values.get(column.name))
            meta["_s_op"].append(image.op)
            meta["_s_known"].append(sorted(index[name] for name in values if name in index))
            meta["_s_complete"].append(image.complete)
            meta["_s_lsn"].append(image.commit_lsn)
            meta["_s_ts"].append(image.commit_ts_us + PG_EPOCH_US)
        table = pa.table(
            {
                **{name: pa.array(values, pa.string()) for name, values in data.items()},
                "_s_op": pa.array(meta["_s_op"], pa.string()),
                "_s_known": pa.array(meta["_s_known"], pa.list_(pa.int32())),
                "_s_complete": pa.array(meta["_s_complete"], pa.bool_()),
                "_s_lsn": pa.array(meta["_s_lsn"], pa.uint64()),
                "_s_ts": pa.array(meta["_s_ts"], pa.timestamp("us", tz="UTC")),
            }
        )
        path = str(Path(directory) / f"stage_{uuid.uuid4().hex}.parquet")
        pq.write_table(table, path)
        return path

    def write(
        self,
        relation_id,
        token,
        current,
        columns,
        images,
        boundary,
        blocked,
        *,
        fault=None,
        dry_run=False,
    ):
        def commit_state():
            current["pending_changes"] = []  # _set_retired's, for this transaction only
            self._set_state(
                relation_id,
                token,
                current,
                boundary=boundary,
                columns=columns,
                state=blocked.state if blocked else "live",
                detail=blocked.reason if blocked else None,
                commit=blocked.commit_lsn if blocked else None,
                code=blocked.code if blocked else None,
                diff=getattr(blocked, "diff", None),
            )
            if isinstance(columns, MirrorColumns):
                self._set_retired(relation_id, token, current, columns, boundary)

        if current.get("soft_ddl") == "add" and not dry_run:
            deletes_mode.raise_reader(self.execute)
        if current.get("soft_ddl") == "drop" and not dry_run:
            with self.transaction():
                self.guard(relation_id, token)
                deletes_mode.purge(self.execute, current["target"])
        self._write(
            current,
            columns,
            images,
            guard=lambda: self.guard(relation_id, token),
            commit_state=commit_state,
            fault=fault,
            dry_run=dry_run,
        )
        self.schema_changes.extend(current.pop("pending_changes", ()))  # committed

    def _write(self, current, columns, images, *, guard, commit_state, fault=None, dry_run=False):
        """One destination transaction: guard, create or ALTER ADD COLUMN, baseline
        precheck, MERGE, then the caller's checkpoint. Shared by apply (mirror
        table) and backfill catch-up (staging table)."""
        if getattr(images, "append", False):
            from cdc_flight.core.apply.append_apply import write_append

            return write_append(
                self,
                current,
                columns,
                images,
                guard=guard,
                commit_state=commit_state,
                fault=fault,
                dry_run=dry_run,
            )
        target = current["target"]
        keys = current["keys"]
        with tempfile.TemporaryDirectory(prefix="cdc_apply_") as directory:
            soft = current.get("soft", False)
            path = self.stage(directory, keys, columns, images, soft) if images else None
            with self.transaction():
                guard()
                self._columns_ddl(current, columns)
                self._deletes_ddl(current, columns)
                if path:
                    # The baseline precheck can only find a row when some upsert
                    # lacks a full image; otherwise it is 0 by construction.
                    partial = any(
                        image.op == "upsert" and not image.complete for image in images.values()
                    )
                    self._merge(
                        target,
                        keys,
                        columns,
                        path,
                        precheck=partial,
                        defer=current.get("defer"),
                        soft=soft,
                    )
                if dry_run:
                    raise _DryRun()
                if fault:
                    fault("after_merge")
                commit_state()
            current["soft_ddl"] = None  # committed: the next page's write has nothing to do
            if fault:
                fault("after_commit")

    def _deletes_ddl(self, current, columns):
        """Soft deletes' flag columns (soft_deletes' `soft_ddl`), after the table exists."""
        op = current.get("soft_ddl")
        if op and (current["columns"] is not None or columns):
            deletes_mode.ddl(self.execute, current["target"], op)

    def _create(self, current, columns):
        create_mirror_table(self.con, self.mirror, current, columns)

    def _columns_ddl(self, current, columns):
        """Create the mirror table, or ADD the columns not in the stored list, by name (a
        retired column leaves the list, so a position says nothing). A name still present
        physically (a retired column back at the source) is dropped first: a fresh ADD
        COLUMN, existing rows NULL, as for any new column. Inside the write's transaction."""
        if not columns:
            return
        if current["columns"] is None:
            # A first batch that also retires a column creates it too: its pre-drop
            # cells are written (and frozen) like any batch's.
            self._create(current, list(columns) + _retired_in_batch(columns))
            return
        stored = {c.name for c in current["columns"]}
        # Re-added in this batch: fresh even when it was live when the batch began (a
        # drop and a re-add in one page).
        readded = getattr(columns, "readded", {})
        renamed = [
            (old, new, discards) for old, new, _, discards in getattr(columns, "renamed", ())
        ]
        targets = {new for _, new, _ in renamed}
        added = [
            c
            for c in columns
            if (c.name not in stored or c.name in readded) and c.name not in targets
        ]
        final = {c.name for c in columns}
        removed = [
            r.column.name for r in getattr(columns, "removed", ()) if r.column.name not in final
        ]
        target = current["target"]
        self._drop_excluded(target, columns)
        for name in removed:  # remove mode: before any write to the table
            try:
                self.execute(f"ALTER TABLE {target} DROP COLUMN IF EXISTS {quoted(name)}")
            except duckdb.Error as exc:
                raise Blocked(
                    "needs_action",
                    f"column {name!r} was dropped at the source but can't be removed from the "
                    f"mirror ({str(exc).splitlines()[0]}); drop what depends on it, or change "
                    'the table\'s dropped-columns setting to retire, then use the "Retry" '
                    "action",
                    code="drop_failed",
                ) from None
        for old, new, discards in renamed:  # an owner's mapping: before any ADD or write
            if discards:  # the target was a retired column: its frozen values go
                self.execute(f"ALTER TABLE {target} DROP COLUMN IF EXISTS {quoted(new)}")
            self.execute(f"ALTER TABLE {target} RENAME COLUMN {quoted(old)} TO {quoted(new)}")
        for old, new in retyped_columns(current["columns"], columns, readded, targets):
            # A type widening reconcile accepted (TypeMapping.widen): before any write, so
            # the MERGE casts every cell into the new type; one transaction with it.
            try:
                self.execute(
                    f"ALTER TABLE {target} ALTER COLUMN {quoted(new.name)} SET DATA TYPE {new.dtype}"
                )
            except duckdb.Error as exc:
                types = mapping(self.reader.kind)
                raise Blocked(
                    "needs_action",
                    RETYPE_FAILED.format(
                        column=new.name,
                        old=types.source_type_text(old.type_oid, old.typmod),
                        new=types.source_type_text(new.type_oid, new.typmod),
                        error=type(exc).__name__,  # never the message: it quotes values
                    ),
                    code="retype_failed",
                ) from None
        if not added:
            return
        physical = {row[0] for row in self.con.execute(f"DESCRIBE {target}").fetchall()}
        retired = {r.column.name for r in current.get("retired", ())}
        for column in added:
            if column.name in physical and not (column.name in retired or column.name in readded):
                # A mirror column apply doesn't track (added by hand?): never adopt it.
                raise Blocked(
                    "needs_action",
                    f"mirror column {column.name!r} exists but apply doesn't track it; "
                    'drop it from the replica, then use the "Retry" action, or use the '
                    '"Resync" action',
                    code=SCHEMA_CHANGED,
                )
        for column in added:
            if column.name in physical:
                self.execute(f"ALTER TABLE {target} DROP COLUMN {quoted(column.name)}")
            self.execute(f"ALTER TABLE {target} ADD COLUMN {quoted(column.name)} {column.dtype}")

    def _drop_excluded(self, target, columns):
        """Column exclusion: a column ingest now excludes (or a retired copy of its name)
        leaves the mirror whatever the dropped-columns setting, before any write."""
        for name in dict.fromkeys(n for n, _, _ in getattr(columns, "excluded", ())):
            try:
                self.execute(f"ALTER TABLE {target} DROP COLUMN IF EXISTS {quoted(name)}")
            except duckdb.Error as exc:
                raise Blocked(
                    "needs_action",
                    f"column {name!r} is now excluded but can't be removed from the mirror "
                    f"({str(exc).splitlines()[0]}); drop what depends on it, then use the "
                    '"Retry" action',
                    code="drop_failed",
                ) from None

    def _merge(self, target, keys, columns, path, *, precheck=True, defer=None, soft=False):
        """`defer` (backfill catch-up only, past releases.IDENTITY_DEFAULT; None for apply):
        the generation's deferred keys. A partial upsert of a key staging lacks is then not
        written but added to it, since a later DELETE of the key must follow in [L, H)
        (dev-docs/backfill.md, catch-up); apply holds missing_baseline as always.

        `soft` (soft-delete mode, the table has deletes_mode's flag columns): a row marked
        deleted counts as absent for a partial upsert (the one live-row predicate,
        deletes_mode.LIVE), and deletes leave tombstones (deletes_mode.merge_clauses)."""
        retired = _retired_in_batch(columns)
        columns = list(columns) + retired
        position = {c.name: i for i, c in enumerate(columns)}
        cast_sql = mapping(self.reader.kind).cast_sql
        source = (
            "(SELECT "
            + ",".join(f"{cast_sql(f'c{i}', c.dtype)} AS c{i}" for i, c in enumerate(columns))
            + ",_s_op,_s_known,_s_complete,_s_lsn,_s_ts FROM read_parquet(?))"
        )
        on = " AND ".join(f"m.{quoted(k)}=s.c{position[k]}" for k in keys)
        live = f" AND {deletes_mode.LIVE}" if soft else ""
        if precheck and defer is not None:
            raw_on = " AND ".join(
                f"m.{quoted(k)}={cast_sql(f'r.c{position[k]}', columns[position[k]].dtype)}"
                for k in keys
            )
            # The staged key cells are the fold's canonical text, as the images' keys.
            defer.update(
                tuple(row)
                for row in self.con.execute(
                    f"SELECT {','.join(f'r.c{position[k]}' for k in keys)} FROM read_parquet(?) r "
                    "WHERE r._s_op='upsert' AND NOT r._s_complete "
                    f"AND NOT EXISTS (SELECT 1 FROM {target} m WHERE {raw_on}{live})",
                    [path],
                ).fetchall()
            )
            precheck = False  # the deferred ones aren't written (the INSERT below)
        missing = (
            precheck
            and (
                self.con.execute(
                    f"SELECT count(*) FROM {source} s WHERE s._s_op='upsert' AND NOT s._s_complete "
                    f"AND NOT EXISTS (SELECT 1 FROM {target} m WHERE {on}{live})",
                    [path],
                ).fetchone()[0]
            )
        )
        if missing:
            raise Blocked(
                "needs_action",
                "update of a row absent from the mirror lacks a full image",
                code="missing_baseline",
            )
        # A retired cell is written only where known (a complete image's completeness is
        # over the live columns, and says nothing about a retired one).
        width = len(columns) - len(retired)
        updates = [
            f"{quoted(c.name)}=CASE WHEN "
            + ("s._s_complete OR " if i < width else "")
            + f"list_contains(s._s_known,{i}) THEN s.c{i} ELSE m.{quoted(c.name)} END"
            for i, c in enumerate(columns)
            if c.name not in keys
        ] + ["_cdc_commit_lsn=s._s_lsn", "_cdc_updated_at=s._s_ts"]
        names = ",".join(quoted(c.name) for c in columns)
        values = ",".join(f"s.c{i}" for i in range(len(columns)))
        deletes, tombstones = (
            deletes_mode.merge_clauses(updates, names, values, defer=defer is not None)
            if soft
            else ("WHEN MATCHED AND s._s_op='delete' THEN DELETE ", "")
        )
        self.con.execute(
            f"MERGE INTO {target} m USING {source} s ON {on} "
            + deletes
            + f"WHEN MATCHED THEN UPDATE SET {','.join(updates)}"
            + (deletes_mode.REVIVE if soft else "")
            + " WHEN NOT MATCHED AND s._s_op='upsert' "
            + ("AND s._s_complete " if defer is not None else "")
            + f"THEN INSERT ({names},_cdc_commit_lsn,_cdc_updated_at) VALUES ({values},s._s_lsn,s._s_ts)"
            + (" " + tombstones if tombstones else ""),
            [path],
        )

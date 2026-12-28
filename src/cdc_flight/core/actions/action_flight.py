"""Action Flights: the framework, and the table-action Flight.

Only the Flights' owner runs an action Flight (no RUN grants; deploy refuses grantees),
and a run may override any key the Flight declares. So an action Flight declares only its action's inputs (KEYS). The
owner's settings (the source, its databases, the Flights it may start) are baked into
the Flight's stub as OWNER at build time and read from nothing else: no runner key can name
a database, a table list, a threshold or a target Flight (M3 by construction).

A run:
1. validate: every key's format, before any connection. A key the action doesn't use
   must be blank. A refusal names the key, never the value.
2. a dry run reads and validates, then records a preview (its only write; no lease).
   A real run names that preview (CDC_PREVIEW_ID, the dry run's run id). It is spent
   once, within 15 minutes, and only while the inputs and the action's decision
   fields (DECISION_FIELDS) hash the same as what the real run observes.
3. the action: table_actions (pause, resume, retry; the preview is spent in the
   action's own transaction), or a trigger with config built here (resync and
   resync-all start the backfill Flight, compact-now the compaction Flight; the
   preview and an audit row are committed first).
4. audit: the mirror's own rows (runs, previews), then a best-effort cdc_ops copy.
5. after the audit copy is written, one best-effort CREATE SNAPSHOT of the operations
   database, whatever the status, so the Dive sees a dry run's preview or a refusal at once.

The guards stop mis-clicks and stale screens, not an owner who means it.
"""

import json
import logging
import os
import re
import uuid
from dataclasses import asdict, dataclass, fields

import duckdb

from cdc_flight.core.actions import action_base as base
from cdc_flight.core.actions import action_types
from cdc_flight.core.actions.action_base import (  # noqa: F401 (re-exported)
    EXIT,
    FRAMEWORK,
    INT_KEYS,
    LSN_KEYS,
    MATCHING,
    MIRROR_PREVIEWS,
    NO_PREVIEW,
    PREVIEW_MINUTES,
    PREVIEWS_DDL,
    WHOIS_SECONDS,
    WHOIS_SQL,
    InputError,
    Inputs,
    Spec,
    actor_of,
    backfill_config,
    ensure_previews,
    merged,
    preview_hash,
    record_preview,
    run_id_from,
    whois,
)
from cdc_flight.core.apply import deletes_mode, drop_mode
from cdc_flight.core.apply.apply import Apply, ApplyError
from cdc_flight.core.backfill import intents, queue, queue_spec, table_actions, wake
from cdc_flight.core.backfill.table_actions import ActionResult, Refused, lsn_text, parse_lsn
from cdc_flight.core.log.ingest_common import SourceMismatch
from cdc_flight.core.log.retention import SourceDeleted, check_lifecycle
from cdc_flight.core.log.retention_common import initializing
from cdc_flight.core.ops import ops, ops_apply
from cdc_flight.core.ops.releases import record_release
from cdc_flight.core.runtime import explain
from cdc_flight.core.runtime.chain import FLIGHT_CONFIG, emit, run_flight
from cdc_flight.core.runtime.config import (
    ApplyConfig,
    heartbeat_writer,
    identifier,
    quoted,
)
from cdc_flight.core.runtime.flightlog import Run

logger = logging.getLogger(
    "cdc_flight.action_flight"
)  # the pre-move name: run_logs persists fields.logger

# The table-action Flight's declared keys.
KEYS = FLIGHT_CONFIG["table-action"]
# The inputs each action uses; every other input key must be blank.
USES = {
    "pause": ("CDC_TABLE", "CDC_EXPECTED_STATE"),
    "resume": ("CDC_TABLE", "CDC_EXPECTED_STATE"),
    "retry": ("CDC_TABLE", "CDC_EXPECTED_BLOCKED_LSN"),
    "resync": ("CDC_TABLE", "CDC_EXPECTED_STATE"),
    # An append (insert-only) table's first mirror generation, from the log.
    "start-from-log": ("CDC_TABLE",),
    # A registered table's first snapshot (no generation yet): the backfill Flight, start.
    "start-snapshot": ("CDC_TABLE",),
    # A held source retype's stored type, accepted (CDC_CONFIRM: the real run's literal).
    "accept-types": ("CDC_TABLE",),
    # What apply does with this table's columns dropped at the source (CDC_CONFIRM: the
    # real run's literal).
    "set-dropped-columns": ("CDC_TABLE", "CDC_DROPPED_COLUMNS"),
    # What a source delete does to this table's mirror row (CDC_CONFIRM: the real run's
    # literal).
    "set-deletes": ("CDC_TABLE", "CDC_DELETES"),
    # One of this table's schema policies (schema_policy.py), as setting=mode (CDC_CONFIRM:
    # the real run's literal).
    "set-schema-policy": ("CDC_TABLE", "CDC_SCHEMA_POLICY"),
    # The owner's answer to a hold on a dropped or renamed column: what each missing
    # column became (CDC_RENAMES, CDC_DROPS, CDC_DROP_MODE optional; CDC_CONFIRM: the
    # real run's literal). Retry applies it.
    "map-columns": ("CDC_TABLE",),
    "resync-all": (),
    # Cancel the source's queued rebuilds (CDC_TABLE: one table's; blank: all).
    "cancel-rebuilds": (),
    "compact-now": (),
}
# What a preview promises: the real run is refused if any of these moved since the
# dry run. The token and checkpoint are shown but not hashed, so an apply run between
# the dry run and the click doesn't spend the preview. A blocked table is
# held before one whole unit, so quarantine and retry promise that exact unit: its
# bounds, member count and terminal digest.
UNIT_FIELDS = (
    "format_version",
    "source_epoch",
    "generation_id",
    "unit_start_lsn",
    "unit_end_lsn",
    "unit_commit_count",
    "unit_digest",
    "config_revision",
)
DECISION_FIELDS = {
    "pause": ("state", "generation", "epoch", "format_version", "generation_id"),
    "resume": ("state", "generation", "epoch", "format_version", "generation_id"),
    "retry": ("state", "generation", "epoch", "blocked", *UNIT_FIELDS),
    "resync": (
        "state",
        "generation",
        "active_generation",
        "format_version",
        "generation_id",
        # An append table's resync is an exact re-snapshot; under ignore_deletes it loses
        # the purged rows from the live mirror, so the preview binds both (Q3a).
        "capture_mode",
        "ignore_deletes",
    ),
    # `queued`: one table now or a batch of all of them, so a preview made before the source
    # switched to the rebuild queue doesn't confirm a batch.
    "resync-all": ("needs_resync", "queued"),
    "start-from-log": ("capture_mode", "generation", "format_version"),
    "start-snapshot": ("generation", "active_generation", "capture_mode", "source_held"),
    "accept-types": ("state", "generation", "epoch", "blocked", *UNIT_FIELDS, "type_digest"),
    "set-dropped-columns": ("generation", "format_version", "generation_id", "dropped_columns"),
    "set-deletes": ("generation", "format_version", "generation_id", "deletes"),
    "set-schema-policy": (
        "generation",
        "format_version",
        "generation_id",
        "type_widening",
        "table_renames",
    ),
    "map-columns": (
        "state",
        "generation",
        "epoch",
        "blocked",
        *UNIT_FIELDS,
        "column_digest",
        "dropped_columns",
    ),
    "compact-now": (),
    # The scope and the newest ask: a rebuild asked for after the preview isn't cancelled.
    "cancel-rebuilds": ("scope", "asked_through", "intents"),
    # The quarantine Flight: observe() fields that decide it. The poison match on the
    # detail is re-checked by the library under the lease.
    "quarantine": ("state", "generation", "epoch", "blocked", *UNIT_FIELDS),
}


STATES = ("live", "paused", "needs_action", "needs_resync")
# What a resync costs, by the state it starts from.
# A soft table's resync (deletes_mode): the new mirror has no tombstones.
RESYNC_SOFT = (
    "; rows marked deleted (_cdc_deleted) are removed, because the replica is rebuilt "
    "from the source"
)
RESYNC_COST = {
    "needs_resync": "a full reload of the table from the source",
    "needs_action": "replaces the held mirror table with a full reload from the source",
    "paused": "ends the pause; a full reload of the table from the source",
    "live": "a full reload of a current table from the source",
}


@dataclass(frozen=True)
class Owner:
    """The owner's settings, baked into the stub (OWNER) by build_flight.py."""

    source_id: str
    backfill_flight: str
    compact_flight: str
    database: str = "cdc_internal"
    heartbeat_writer: str = "self"  # replica capture: the source's mode (trusted)
    mirror_database: str = ""
    ops_database: str = ops.DATABASE

    def __post_init__(self):
        heartbeat_writer(self.heartbeat_writer)
        for name in ("source_id", "database", "ops_database"):
            identifier(getattr(self, name))
        object.__setattr__(
            self, "mirror_database", identifier(self.mirror_database or f"{self.source_id}_mirror")
        )
        for name in ("backfill_flight", "compact_flight"):
            object.__setattr__(self, name, str(uuid.UUID(getattr(self, name))))
        self.config()  # the mirror and change-log databases must differ
        if self.ops_database in (self.database, self.mirror_database):
            raise ValueError("the operations database must differ from the stores")

    @classmethod
    def from_dict(cls, values):
        unknown = set(values) - {f.name for f in fields(cls)}
        if unknown:
            raise ValueError(f"unknown owner settings: {sorted(unknown)}")
        return cls(**values)

    def config(self):
        """Built from values: never ApplyConfig.from_env."""
        return ApplyConfig(
            self.source_id, (), database=self.database, mirror_database=self.mirror_database
        )


def _state(text):
    if text not in STATES:
        raise InputError(f"CDC_EXPECTED_STATE must be one of {', '.join(STATES)}")
    return "expected_state", text


def _blocked(text):
    try:
        return "expected_blocked_lsn", None if text == "none" else parse_lsn(text)
    except ValueError:
        raise InputError('CDC_EXPECTED_BLOCKED_LSN must be "X/Y" in hex, or none') from None


def _confirm(text):
    return "confirm", text


# A column name in CDC_RENAMES / CDC_DROPS: anything PostgreSQL allows but the two
# separators (a name with a comma or colon can't be mapped: resync instead).
_COLUMN = re.compile(r"[^,:\s][^,:]{0,62}")


def _column(text, key):
    name = text.strip()
    if not _COLUMN.fullmatch(name) or name != text:
        raise InputError(f"{key}: {text!r} isn't a column name (no comma, colon or edge space)")
    return name


def _renames(text):
    pairs = []
    for item in text.split(","):
        old, sep, new = item.partition(":")
        if not sep:
            raise InputError("CDC_RENAMES must be old:new[,old:new]")
        pairs.append((_column(old, "CDC_RENAMES"), _column(new, "CDC_RENAMES")))
    if len({o for o, _ in pairs}) != len(pairs):
        raise InputError("CDC_RENAMES names a column twice")
    return "renames", tuple(pairs)


def _drops(text):
    """name[:retire|remove][,...]: each dropped column, with its own mode or none (then
    CDC_DROP_MODE, else the table's setting)."""
    drops = []
    for item in text.split(","):
        name, sep, mode = item.partition(":")
        if sep and mode not in ("retire", "remove"):
            raise InputError("CDC_DROPS: a column's mode must be retire or remove (name:retire)")
        drops.append((_column(name, "CDC_DROPS"), mode or None))
    if len({name for name, _ in drops}) != len(drops):
        raise InputError("CDC_DROPS names a column twice")
    return "drops", tuple(drops)


def _drop_mode(text):
    if text not in ("retire", "remove"):
        raise InputError("CDC_DROP_MODE must be retire or remove")
    return "drop_mode", text


def _types(text):
    if text not in ("native", "text"):
        raise InputError("CDC_TYPES must be native or text")
    return "types", text


def _dropped(text):
    if text not in table_actions.DROPPED_VALUES:
        values = ", ".join(table_actions.DROPPED_VALUES)
        raise InputError(f"CDC_DROPPED_COLUMNS must be one of {values}")
    return "dropped_columns", text


def _schema_policy(text):
    values = table_actions.schema_policy_values()
    if text not in values:
        raise InputError(f"CDC_SCHEMA_POLICY must be one of {', '.join(values)}")
    return "schema_policy", text


def _deletes(text):
    if text not in table_actions.DELETES_VALUES:
        raise InputError(f"CDC_DELETES must be one of {', '.join(table_actions.DELETES_VALUES)}")
    return "deletes", text


TABLE_ACTION = Spec(
    KEYS,
    USES,
    {
        "CDC_EXPECTED_STATE": _state,
        "CDC_EXPECTED_BLOCKED_LSN": _blocked,
        "CDC_CONFIRM": _confirm,
        "CDC_DROPPED_COLUMNS": _dropped,
        "CDC_DELETES": _deletes,
        "CDC_SCHEMA_POLICY": _schema_policy,
        "CDC_RENAMES": _renames,
        "CDC_DROPS": _drops,
        "CDC_DROP_MODE": _drop_mode,
        "CDC_TYPES": _types,
    },
    optional={
        # The new generation's mirror types: "text" keeps PostgreSQL's text form for
        # uuid, interval and arrays (the way out for values native types can't hold).
        "resync": ("CDC_TYPES",),
        "start-snapshot": ("CDC_TYPES",),
        "accept-types": ("CDC_CONFIRM",),
        "set-dropped-columns": ("CDC_CONFIRM",),
        "set-deletes": ("CDC_CONFIRM",),
        "set-schema-policy": ("CDC_CONFIRM",),
        "map-columns": ("CDC_RENAMES", "CDC_DROPS", "CDC_DROP_MODE", "CDC_CONFIRM"),
        "cancel-rebuilds": ("CDC_TABLE",),
    },
)


# Previews -----------------------------------------------------------------------


def unit_literal(table, epoch, start, end):
    """The format-2 quarantine confirmation, built from the observed blocked unit and
    compared exactly, never parsed."""
    return f"QUARANTINE {table} UNIT {epoch} {lsn_text(start)}..{lsn_text(end)}"


def _quarantined(apply, relation_id, observed, table, inputs):
    """(epoch, start, end) of this generation's quarantined unit whose exact literal was
    typed, or None. The literal is built from the stored row, its own epoch included,
    as the original run's was."""
    rows = apply.execute(
        "SELECT epoch,unit_start_lsn,unit_end_lsn FROM {m}quarantine WHERE relation_id=? "
        "AND generation_id=? AND unit_start_lsn IS NOT NULL",
        [relation_id, observed["generation"]],
    ).fetchall()
    for epoch, start, end in rows:
        if inputs.values.get("confirm") == unit_literal(table, epoch, start, end):
            return epoch, start, end
    return None


def unit_arguments(apply, inputs):
    """(extra library arguments, refusal or None) for quarantine and retry: they act on
    the observed blocked unit, which the library re-checks under its lease."""
    if inputs.action not in ("quarantine", "retry"):
        return {}, None
    table = inputs.table
    try:
        relation_id, observed = table_actions.observe(apply, table)
    except ApplyError:
        return {}, None  # the library reports it
    if observed is None:
        return {}, None
    shown = _shown(observed)
    if observed.get("format_version") not in (2, 3):
        return {}, ActionResult(
            "refused", table, "the store did not report format_version 2 or 3", [], shown
        )
    needed = ("source_epoch", "unit_start_lsn", "unit_end_lsn")
    missing = [name for name in needed if name not in observed]
    if missing:
        detail = f"the format-2 observation lacks {', '.join(missing)}"
        return {}, ActionResult("refused", table, detail, [], shown)
    start, end = observed["unit_start_lsn"], observed["unit_end_lsn"]
    if start is not None and end is None:
        # A blocked start with no complete unit in the table's current epoch: the state
        # moved since the dry run (an epoch change). Refused before any read or write.
        detail = (
            f"state changed: no complete unit starts at {lsn_text(start)} in epoch "
            f"{observed.get('source_epoch')}; run a new dry run"
        )
        return {}, ActionResult("refused", table, detail, [], _shown(observed))
    if start is None or end is None:
        # No blocked unit. A repeat of a done quarantine (a lost response) names a unit
        # already quarantined for this generation: its literal is built from the stored
        # row and compared exactly (never parsed), and the library reports already.
        if inputs.action == "quarantine":
            done = _quarantined(apply, relation_id, observed, table, inputs)
            if done is not None:
                epoch, done_start, done_end = done
                if inputs.values.get("expected_epoch") != epoch:
                    detail = (
                        f"state changed: expected epoch {inputs.values.get('expected_epoch')}, "
                        f"found {epoch}"
                    )
                    return {}, ActionResult("refused", table, detail, [], _shown(observed))
                return dict(unit_start_lsn=done_start, unit_end_lsn=done_end), None
        return {}, None  # the library refuses
    if inputs.action == "retry":
        return dict(expected_unit=(start, end)), None
    epoch = observed.get("source_epoch")
    if inputs.values.get("expected_epoch") != epoch:
        detail = (
            f"state changed: expected epoch {inputs.values.get('expected_epoch')}, found {epoch}"
        )
        return {}, ActionResult("refused", table, detail, [], shown)
    expected = unit_literal(table, epoch, start, end)
    if not inputs.dry_run and inputs.values.get("confirm") != expected:
        return {}, ActionResult("refused", table, f"type exactly: {expected}", [], shown)
    return dict(unit_start_lsn=start, unit_end_lsn=end), None


# The table-action Flight's defaults over the framework: its own decision fields, its
# mirror's previews table, and the apply_status refresh after a done table action.
def parse(environ, spec=TABLE_ACTION):
    return base.parse(environ, spec)


def decision(action, observed, fields=None, store=None):
    return base.decision(action, observed, DECISION_FIELDS if fields is None else fields, store)


def spender(store, inputs, run_id, actor, table=MIRROR_PREVIEWS, fields=None):
    return base.spender(
        store, inputs, run_id, actor, table, DECISION_FIELDS if fields is None else fields
    )


def checker(store, inputs, table=MIRROR_PREVIEWS, fields=None):
    return base.checker(store, inputs, table, DECISION_FIELDS if fields is None else fields)


# Actions whose done changes a table's apply_status row, refreshed in cdc_ops by finish
# (quarantine runs through finish too).
REFRESHES = (
    "pause",
    "resume",
    "retry",
    "quarantine",
    "start-from-log",
    "set-dropped-columns",
    "set-deletes",
)


def finish(con, owner, inputs, out, run, *, audit=ops.write_audit, started_by=None, tls=None):
    """base.finish, first refreshing a done pause, resume, retry, quarantine or
    start-from-log's apply_status row, so the Dive shows the new state before the next
    apply run."""
    refresh = None
    if out.get("status") == "done" and inputs.action in REFRESHES and inputs.table:

        def refresh():
            # The table-action stub carries the source's dropped-columns default (the deploy
            # file's key, as apply's); the quarantine stub doesn't, so it leaves it as is.
            stub = inputs.action != "quarantine"
            default = drop_mode.effective(None, "") if stub else None
            ops_apply.report_table(
                con,
                owner,
                out["run_id"],
                inputs.table,
                database=owner.ops_database,
                drop_default=default,
                deletes_default=deletes_mode.effective(None, "") if stub else None,
            )

    base.finish(
        con, owner, inputs, out, run, audit=audit, started_by=started_by, tls=tls, refresh=refresh
    )


# Triggers -------------------------------------------------------------------------


COMPACT_CONFIG = {}  # compact-now passes nothing: thresholds are the owner's


def _active(apply):
    """Relation ids with an active backfill generation."""
    try:
        return {r[0] for r in apply.execute("SELECT relation_id FROM {m}backfills").fetchall()}
    except duckdb.CatalogException:
        return set()  # backfill never initialized this mirror


def _shown(observed):
    return {k: v for k, v in observed.items() if k != "detail"}


# The durable queue (core.backfill.queue), for a source whose backfill and apply Flights
# run a release that has it. A rebuild is stored as a request; one backfill run is then
# started to claim it.

ALREADY_RUNNING = "a backfill is already running for this table"
CANCELLING = "this table's rebuild is being cancelled: run the action again when it has stopped"


def _lease_live(apply, relation_id):
    """A run holds the relation's active generation now, with or without a request (a manual
    run or an older release's chain has none)."""
    try:
        return bool(
            apply.execute(
                "SELECT count(*) FROM {m}generations g JOIN {m}backfills b USING (generation_id) "
                "WHERE g.relation_id=? AND g.expires_at>current_timestamp",
                [relation_id],
            ).fetchone()[0]
        )
    except (duckdb.CatalogException, duckdb.BinderException):
        return False  # no backfill has initialized this mirror: no generation lease


def _rebuild_refusal(apply, relation_id, observed):
    """Why a rebuild can't be asked for now, or None. With the queue, a generation no run
    holds is taken over by the request that claims it; without it, any active one refuses."""
    if not queue.enabled(apply):
        return ALREADY_RUNNING if observed["active_generation"] else None
    live = queue.live(apply).get(relation_id)
    state = None if live is None or live.stale else live.state
    if state == "cancelling":
        return CANCELLING
    if state == "running" or (live and live.lease_live) or _lease_live(apply, relation_id):
        return ALREADY_RUNNING
    return None


def _size(apply, table):
    """The mirror table's estimated rows (0 without one): the queue takes smaller first."""
    schema, _, name = table.partition(".")
    row = apply.execute(
        "SELECT estimated_size FROM duckdb_tables() WHERE database_name=? AND schema_name=? "
        "AND table_name=?",
        [apply.config.mirror_database, schema, name],
    ).fetchone()
    return int(row[0] or 0) if row else 0


def enqueue_one(apply, ask, *, inputs, run_id, actor):
    """One table's ask, inside the claim transaction. A refusal or a cancel still stopping
    raises Refused, so the preview isn't spent."""
    (item,) = queue.enqueue_in(
        apply,
        [ask],
        batch_id=inputs.preview_id,
        action=inputs.action,
        actor=actor,
        priority=queue.SINGLE,
    )
    if item.outcome == "cancelling":
        raise Refused(CANCELLING)
    if item.outcome == "refused":
        raise Refused(item.detail)
    return item


QUEUED = {
    "queued": "queued: {what}",
    "requeued": "queued again: {what}",
    "already_queued": "already queued: {what}",
}
NOT_STARTED = (
    "; the backfill Flight didn't start, so the table waits in the rebuild queue until an apply "
    "Flight run starts the backfill Flight"
)
RUNNING_NATIVE = (
    "a rebuild of table {table} with native types is already running: cancel it with the "
    '"Cancel queued rebuilds" action, then, when it has stopped, run this action again with '
    "CDC_TYPES=text"
)
BUSY_QUEUE = "the rebuild queue is busy; nothing changed, so run the action again"


def queued_resync(
    apply,
    inputs,
    owner,
    ask,
    *,
    relation_id,
    observed,
    what,
    run_id,
    actor,
    trigger,
    run,
):
    """The real run of resync or start-snapshot with the queue: spend the preview and store
    the request in one mirror transaction, then start one backfill run to claim it."""
    table, shown = inputs.table, _shown(observed)
    previews = f"table:{apply.config.mirror_database}._cdc.previews"
    queue.initialize(apply)  # before the transaction
    stored = {}

    def step():
        claim(
            apply,
            inputs,
            observed,
            run_id=run_id,
            actor=actor,
            relation_id=relation_id,
            audit_detail=f"{inputs.action} by {actor}",
            then=lambda: stored.update(
                item=enqueue_one(apply, ask, inputs=inputs, run_id=run_id, actor=actor)
            ),
        )

    try:
        explain.step(run, "claim", lambda: initializing(step), effect=previews)
    except Refused as exc:
        run.step("outcome", "ok", branch="refused")
        run.step("moved", "ok")
        return _out(inputs, ActionResult("refused", table, str(exc), [], shown), run_id)
    except duckdb.TransactionException:
        run.step("outcome", "ok", branch="busy")
        run.step("busy", "ok")
        return _out(inputs, ActionResult("busy", table, BUSY_QUEUE, [], shown), run_id)
    item = stored["item"]
    if item.outcome == "running_native":
        run.step("outcome", "ok", branch="already")
        run.step("already", "ok")
        detail = RUNNING_NATIVE.format(table=table)
        return _out(inputs, ActionResult("already", table, detail, [], shown), run_id)
    if item.outcome == "already_running":
        run.step("outcome", "ok", branch="already")
        run.step("already", "ok")
        return _out(inputs, ActionResult("already", table, ALREADY_RUNNING, [], shown), run_id)
    run.step("outcome", "ok", branch="trigger")
    run.step("trigger", "running", flight="backfill")
    detail = QUEUED[item.outcome].format(what=what)
    extra = {}
    try:
        started, number = trigger(owner.backfill_flight, dict(queue_spec.WORKER_CONFIG))
    except Exception as exc:
        run.step("trigger", "failed", flight="backfill", error=type(exc).__name__)
        detail += NOT_STARTED
    else:
        run.step("trigger", "ok", flight="backfill", run=number if number is not None else 0)
        extra["triggered"] = dict(flight="backfill", run_id=started, run_number=number)
    run.step("done", "ok")
    return _out(inputs, ActionResult("done", table, detail, [], shown), run_id, **extra)


def _held_refusal(held):
    """Why a rebuild of a held table is refused. A key added at the source is seen by ingest,
    so the refusal says to wait for it."""
    if held == "no_key":
        return (
            "the source table is held (no_key). Once it has a primary key or replica identity "
            "index, wait for the next ingest run to see it, then run this again"
        )
    return f"the source table is held ({held}); see cdc-flight-tables"


def resync_check(apply, inputs):
    """(relation_id, observed, None) for a table resync may start, else a refusal."""
    table = inputs.table
    try:
        relation_id, observed = table_actions.observe(apply, table)
    except ApplyError as exc:
        return None, None, ActionResult("refused", table, str(exc))
    if observed is None:
        return None, None, ActionResult("refused", table, "the table has no mirror yet")
    observed["ignore_deletes"] = False  # keyed; an append table's is read below
    if observed["capture_mode"] == "append":
        # An insert-only mirror is rebuilt by an exact re-snapshot (keyless phase 2), once
        # the backfill Flight's release can take one; at most one replaced mirror is kept
        # aside.
        refused = _append_resync_refusal(apply, table, relation_id, observed)
        if refused:
            return None, None, refused
    observed["active_generation"] = apply.active_generation(relation_id)
    # A soft table's tombstones don't survive the rebuild (the preview says so).
    observed["soft_deletes"] = table_actions.flags_present(apply, table)
    shown = _shown(observed)
    if observed["source_held"]:
        detail = _held_refusal(observed["source_held"])
        return None, None, ActionResult("refused", table, detail, [], shown)
    expected = inputs.values["expected_state"]
    if expected != observed["state"]:
        detail = f"state changed: expected {expected}, found {observed['state']}"
        return None, None, ActionResult("refused", table, detail, [], shown)
    if observed["state"] not in RESYNC_COST:
        detail = f"a {observed['state']} table cannot be resynced"
        return None, None, ActionResult("refused", table, detail, [], shown)
    detail = _rebuild_refusal(apply, relation_id, observed)
    if detail:
        return None, None, ActionResult("refused", table, detail, [], shown)
    return relation_id, observed, None


def _append_resync_refusal(apply, table, relation_id, observed):
    """An append table's resync (a re-snapshot): refused while the backfill Flight's
    release predates append snapshots, or while a replaced mirror is still kept aside (Q3b).
    Records ignore_deletes in `observed` for the preview."""
    from cdc_flight.core.apply.append_apply import kept_refusal
    from cdc_flight.core.ops.releases import APPEND_SNAPSHOT, release_level
    from cdc_flight.core.runtime.config import table_name

    (ignore,) = apply.execute(
        "SELECT coalesce(ignore_deletes,false) FROM {s}tables WHERE relation_id=?", [relation_id]
    ).fetchone()
    observed["ignore_deletes"] = bool(ignore)
    if observed["state"] == "paused":
        detail = "the table is paused: resume it, then resync"
        return ActionResult("refused", table, detail, [], _shown(observed))
    level = release_level(apply.execute, "backfill")
    if level is None or level < APPEND_SNAPSHOT:
        detail = (
            "the backfill Flight predates append snapshots: start the table again from the "
            "log (start-from-log), or deploy the backfill Flight first"
        )
        return ActionResult("refused", table, detail, [], _shown(observed))
    kept = kept_refusal(apply, *table_name(table))
    if kept:
        return ActionResult("refused", table, kept, [], _shown(observed))
    return None


def append_resync_cost(table, observed):
    """The resync preview's text for an append table: what a re-snapshot costs."""
    name = table.split(".")[-1]
    kept = f"{name}__gen_{(observed['generation'] or '')[:8]}"
    text = (
        "an exact snapshot of the source table replaces the mirror; the current mirror is "
        f"kept aside as {kept}"
    )
    if observed.get("ignore_deletes"):
        text += (
            ". DELETEs are skipped for this table, so rows the source has purged are in the "
            f"current mirror but not in the new one: they remain only in {kept}"
        )
    return text


def snapshot_check(apply, inputs):
    """(relation_id, observed, None) for a registered table with no generation yet whose
    first snapshot may start, else (None, None, already or a refusal)."""
    table = inputs.table
    try:
        relation_id, observed = table_actions.observe(apply, table)
    except ApplyError as exc:
        return None, None, ActionResult("refused", table, str(exc))
    if observed is not None:
        detail = "the table already has a mirror generation; use resync"
        return None, None, ActionResult("already", table, detail, [], _shown(observed))
    mode, held = apply.execute(
        "SELECT capture_mode,held_reason FROM {s}tables WHERE relation_id=?", [relation_id]
    ).fetchone()
    observed = dict(
        generation=None,
        capture_mode=mode,
        source_held=held,
        active_generation=apply.active_generation(relation_id),
    )
    shown = _shown(observed)
    if held:
        detail = _held_refusal(held)
        return None, None, ActionResult("refused", table, detail, [], shown)
    detail = _rebuild_refusal(apply, relation_id, observed)
    if detail:
        return None, None, ActionResult("refused", table, detail, [], shown)
    if mode == "append":
        from cdc_flight.core.ops.releases import APPEND_SNAPSHOT, release_level

        level = release_level(apply.execute, "backfill")
        if level is None or level < APPEND_SNAPSHOT:
            detail = (
                "the backfill Flight predates append snapshots: deploy it first, or start the "
                "table from the log (start-from-log)"
            )
            return None, None, ActionResult("refused", table, detail, [], shown)
    return relation_id, observed, None


CANCEL_OFF = (
    "this source doesn't use the rebuild queue yet, so there is nothing to cancel: deploy its "
    "backfill and apply Flights on a release that has the queue"
)
CANCEL_COST = (
    "cancels {n} ({states}). Rows a cancelled rebuild has copied are thrown away. Replica tables "
    "that already exist keep their data, a table in its first copy is left with no replica table, "
    "and a table that needs a resync still needs one"
)
CANCEL_DONE_ONE = "cancelled 1 table rebuild"
CANCEL_DONE = "cancelled {cancelled} table rebuilds"
CANCEL_STOPPING_ONE = "1 table rebuild is being cancelled; a running one stops within a chunk"
CANCEL_STOPPING = "{n} table rebuilds are being cancelled; running ones stop within a chunk"
STATE_WORDS = {
    "queued": "queued",
    "running": "running",
    "retry_wait": "waiting to retry",
    "cancelling": "being cancelled",
    "blocked": "blocked",
    "not_queued": "not yet queued",
}


def _preview_row(apply, preview_id):
    """(what the preview promised, whether it is spent), ({}, None) if it can't be read."""
    try:
        row = apply.execute(
            "SELECT decided,used_at IS NOT NULL FROM {m}previews WHERE id=?", [preview_id]
        ).fetchone()
        return (json.loads(row[0])["decision"], row[1]) if row else ({}, False)
    except Exception:
        return {}, None


def _outside(apply, approved):
    """Of intents whose request isn't in the cancel's scope by time: (those a cancel still
    stops, those of them with no request at all). One whose copy already ran is neither."""
    if not approved:
        return [], []
    stops, waiting = [], []
    for item in approved:
        current = queue.request_of(apply, item["relation_id"])
        if current is not None:
            if current[0] in queue.asked_by(apply, item["operation_id"]):
                stops.append(item)
        elif item["state"] == intents.PENDING and not wake.asked_since(
            apply, item["relation_id"], item["created_at"]
        ):
            stops.append(item)
            waiting.append(item)
    return stops, waiting


def cancel_rebuilds(apply, inputs, *, run_id, actor, run, decided, preview):
    """cancel-rebuilds: the source's live requests, or one table's. The real run cancels
    what the preview listed: requests asked for up to the preview's newest ask
    (`asked_through`), so one asked for later is left and one that finished doesn't matter."""
    table, mirror = inputs.table, apply.config.mirror_database
    if not queue.enabled(apply):
        return decided("refused", ActionResult("refused", table, CANCEL_OFF))
    database, source_id = apply.config.database, apply.config.source_id
    found = {r: v for r, v in queue.live(apply).items() if table is None or v.table == table}
    cutoff, listed, by_time = None, None, True
    if not inputs.dry_run:
        promised = _preview_row(apply, inputs.preview_id)[0]
        cutoff, listed = promised.get("asked_through"), promised.get("intents")
        # A preview with approved copies and no request: "no request by time", not "no cutoff".
        by_time = not (cutoff is None and listed)
    if cutoff is not None:
        found = {r: v for r, v in found.items() if v.asked <= cutoff}
    if not by_time:
        found = {}
    # Approved first copies (backfill.intents): those not queued yet, and those whose request
    # is in scope. The real run takes exactly the ones the preview listed.
    approved = intents.cancellable(apply.execute, database, source_id, table)
    if listed is None:
        approved = [
            i for i in approved if i["state"] == intents.PENDING or i["relation_id"] in found
        ]
    else:
        approved = [i for i in approved if i["operation_id"] in listed]
    live = list(found.values())
    states = {}
    for item in live:
        states[item.state] = states.get(item.state, 0) + 1
    unqueued, waiting = _outside(apply, [i for i in approved if i["relation_id"] not in found])
    if unqueued:
        states["not_queued"] = len(unqueued)
    observed = dict(
        scope=table,
        asked_through=cutoff
        if cutoff is not None or not by_time
        else max((v.asked for v in live), default=None),
        intents=listed if listed is not None else [i["operation_id"] for i in approved],
        states=states,
        tables=sorted({*(v.table for v in live), *(i["table"] for i in unqueued)}),
    )
    shown = _shown(observed)
    count = len(live) + len(unqueued)
    if not count:
        detail = (
            "no table rebuild is queued"
            if cutoff is None and not listed
            else "none of the table rebuilds the dry run listed is still queued"
        )
        return decided("already", ActionResult("already", table, detail, [], shown))
    what = CANCEL_COST.format(
        n="1 table rebuild" if count == 1 else f"{count} table rebuilds",
        states=", ".join(f"{n} {STATE_WORDS[state]}" for state, n in sorted(states.items())),
    )
    if inputs.dry_run:
        run.step("decide", "ok", branch="would")
        return preview(ActionResult("would", table, what, [], shown), observed)
    run.step("decide", "ok", branch="act")
    run.step("act", "running", effect=f"table:{mirror}._cdc.backfill_requests")

    def spend():
        spender(apply, inputs, run_id, actor)(observed)
        for relation_id in {*found, *(i["relation_id"] for i in unqueued)}:
            apply.execute(
                "INSERT INTO {m}runs (run_id,relation_id,status,boundary,detail,updated_at) "
                "VALUES (?,?,?,NULL,?,current_timestamp)",
                [run_id, relation_id, inputs.action, f"{inputs.action} by {actor}"],
            )

    queue.initialize(apply)
    try:
        cancelled = queue.cancel(
            apply,
            None if table is None else [table],
            end=queue.ender(apply, run_id),
            asked_through=observed["asked_through"],
            before=spend,
            operations=observed["intents"],
            by_time=by_time,
        )
    except Refused as exc:
        run.step("outcome", "ok", branch="refused")
        run.step("moved", "ok")
        return _out(inputs, ActionResult("refused", table, str(exc), [], shown), run_id)
    except Exception as exc:
        # A spent preview means the first transaction committed: the cancel is under way.
        spent = _preview_row(apply, inputs.preview_id)[1]
        if spent is False and isinstance(exc, duckdb.TransactionException):
            run.step("act", "ok")
            run.step("outcome", "ok", branch="busy")
            run.step("busy", "ok")
            return _out(inputs, ActionResult("busy", table, BUSY_QUEUE, [], shown), run_id)
        run.step("act", "failed", error=type(exc).__name__)
        detail = f"cancelling failed ({type(exc).__name__}); " + (
            "some table rebuilds may be cancelled: run a new dry run"
            if spent is not False
            else "nothing changed: run the action again"
        )
        return _out(inputs, ActionResult("failed", table, detail, [], shown), run_id)
    run.step("act", "ok", effect=f"table:{mirror}._cdc.backfill_requests")
    run.step("outcome", "ok", branch="done")
    run.step("done", "ok")
    # After the queue's fence: a failure here leaves them for apply, which gets the empty batch.
    # Only what this run stopped: a copy that already ran keeps its intent.
    stopped = {c.table for c in cancelled}
    for item in approved:
        if item["table"] not in stopped and item not in waiting:
            continue
        try:
            intents.settle(
                apply.execute,
                item["operation_id"],
                intents.CANCELLED,
                "cancelled",
                "table-action",
                was=(intents.PENDING, intents.QUEUED),
            )
        except Exception as exc:
            emit(event="first_copy_settle_failed", error=type(exc).__name__)
    now = sum(c.outcome == "cancelled" for c in cancelled)
    stopping = len(cancelled) - now
    now += sum(i["table"] not in stopped for i in waiting)
    parts = []
    if now or not stopping:
        parts.append(CANCEL_DONE_ONE if now == 1 else CANCEL_DONE.format(cancelled=now))
    if stopping:
        parts.append(CANCEL_STOPPING_ONE if stopping == 1 else CANCEL_STOPPING.format(n=stopping))
    text = "; ".join(parts)
    return _out(inputs, ActionResult("done", table, text, [], shown), run_id)


def _resyncable(apply, passed_over):
    """[(relation_id, table)]: every needs_resync table with no source hold that isn't in
    `passed_over`, longest held first. Insert-only tables are resynced one at a time."""
    held = {
        r[0]
        for r in apply.execute(
            "SELECT relation_id FROM {s}tables WHERE held_reason IS NOT NULL"
        ).fetchall()
    }
    rows = apply.execute(
        "SELECT relation_id,schema_name,table_name FROM {m}apply_state "
        "WHERE state='needs_resync' AND capture_mode IS DISTINCT FROM 'append' "
        "ORDER BY held_since NULLS LAST,schema_name,table_name"
    ).fetchall()
    return [(r[0], f"{r[1]}.{r[2]}") for r in rows if r[0] not in passed_over | held]


def resync_pick(apply):
    """(observed, pick) for resync-all without the queue: every resyncable table with no
    active generation, longest held first; pick is (relation_id, table)."""
    eligible = _resyncable(apply, _active(apply))
    observed = dict(
        needs_resync=sorted(r for r, _ in eligible), remaining=len(eligible), queued=False
    )
    return observed, eligible[0] if eligible else None


# resync-all with the queue: every table that can be queued, as one batch.

ALL_QUEUED = (
    "every table that needs a resync, except insert-only ones, has a rebuild running or being "
    "cancelled, or is held at the source"
)
BATCH_NOT_STARTED = (
    "; the backfill Flight didn't start, so the tables wait in the rebuild queue until an apply "
    "Flight run starts the backfill Flight"
)
COUNTED = (  # outcome -> what the result line says, {t} "1 table" or "2 tables"
    ("queued", "queued {t}"),
    ("requeued", "queued {t} again"),
    ("already_queued", "{t} already queued"),
    ("already_running", "{t} already running"),
)
NAMED = 10  # tables named in the preview


def _rebuilding(apply):
    """The relation ids the batch passes over: a running or cancelling request of this source
    epoch, or a generation a run holds now. Every other request is asked for again."""
    busy = {
        r
        for r, v in queue.live(apply).items()
        if v.state in ("running", "cancelling") and not v.stale
    }
    return busy | {r for r in _active(apply) if _lease_live(apply, r)}


def _tables(n):
    return f"{n} table" + ("" if n == 1 else "s")


def resync_batch(apply, inputs, owner, *, run_id, actor, trigger, run, decided, preview):
    """resync-all with the queue: spend the preview and store every eligible table's request
    in one mirror transaction, then start one backfill run to claim the first."""
    eligible = _resyncable(apply, _rebuilding(apply))
    observed = dict(needs_resync=sorted(r for r, _ in eligible), queued=True)
    if not eligible:
        why = ALL_QUEUED if _resyncable(apply, set()) else "no table needs a resync"
        return decided("already", ActionResult("already", None, why, [], observed))
    names = [table for _, table in eligible]
    shown_names = ", ".join(names[:NAMED])
    if len(names) > NAMED:
        shown_names += f" and {len(names) - NAMED} more"
    what = (
        f"queue a resync of {_tables(len(names))}, a few running at a time ({shown_names}): "
        "a full reload of each table from the source"
    )
    if any(table_actions.flags_present(apply, table) for table in names):
        what += RESYNC_SOFT
    shown = _shown(observed)
    if inputs.dry_run:
        run.step("decide", "ok", branch="would")
        return preview(ActionResult("would", None, what, [], shown), observed)
    run.step("decide", "ok", branch="trigger")
    previews = f"table:{apply.config.mirror_database}._cdc.previews"
    queue.initialize(apply)  # before the transaction
    asks = [queue.Ask(table, None, _size(apply, table)) for table in names]
    stored = {}

    def enqueue():
        items = queue.enqueue_in(
            apply,
            asks,
            batch_id=inputs.preview_id,
            action=inputs.action,
            actor=actor,
            priority=queue.BATCH,
        )
        refused = [
            f"{i.table}: {CANCELLING if i.outcome == 'cancelling' else i.detail}"
            for i in items
            if i.outcome in ("refused", "cancelling")
        ]
        if len(refused) == len(items):  # nothing to record: the preview isn't spent
            raise Refused("no table was queued: " + "; ".join(refused))
        recorded = [i.relation_id for i in items if i.outcome not in ("refused", "cancelling")]
        apply.execute(  # one statement: the queue's guard is held until the commit
            "INSERT INTO {m}runs (run_id,relation_id,status,boundary,detail,updated_at) "
            "SELECT ?,unnest(?),?,NULL,?,current_timestamp",
            [run_id, recorded, inputs.action, f"{inputs.action} by {actor}"],
        )
        stored.update(items=items, refused=refused)

    def step():
        claim(
            apply,
            inputs,
            observed,
            run_id=run_id,
            actor=actor,
            relation_id=None,
            audit_detail=None,
            then=enqueue,
        )

    def done(status, detail, **extra):
        return _out(inputs, ActionResult(status, None, detail, [], shown), run_id, **extra)

    try:
        explain.step(run, "claim", lambda: initializing(step), effect=previews)
    except Refused as exc:
        run.step("outcome", "ok", branch="refused")
        run.step("moved", "ok")
        return done("refused", str(exc))
    except duckdb.TransactionException:
        run.step("outcome", "ok", branch="busy")
        run.step("busy", "ok")
        return done("busy", BUSY_QUEUE)
    outcomes = [i.outcome for i in stored["items"]]
    parts = [
        text.format(t=_tables(outcomes.count(name))) for name, text in COUNTED if name in outcomes
    ]
    if stored["refused"]:
        parts.append("not queued: " + "; ".join(stored["refused"]))
    detail = "rebuild queue: " + ", ".join(parts)
    if not {"queued", "requeued", "already_queued"} & set(outcomes):
        run.step("outcome", "ok", branch="already")
        run.step("already", "ok")
        return done("already", detail)
    run.step("outcome", "ok", branch="trigger")
    run.step("trigger", "running", flight="backfill")
    extra = {}
    try:
        started, number = trigger(owner.backfill_flight, dict(queue_spec.WORKER_CONFIG))
    except Exception as exc:
        run.step("trigger", "failed", flight="backfill", error=type(exc).__name__)
        detail += BATCH_NOT_STARTED
    else:
        run.step("trigger", "ok", flight="backfill", run=number if number is not None else 0)
        extra["triggered"] = dict(flight="backfill", run_id=started, run_number=number)
    run.step("done", "ok")
    return done("done", detail, **extra)


def claim(apply, inputs, observed, *, run_id, actor, relation_id, audit_detail, then=None):
    """Spend the preview and write the audit row in one mirror transaction, before
    the trigger. Refused when no preview matches."""
    with apply.transaction():
        spender(apply, inputs, run_id, actor)(observed)
        if then is not None:  # in the same transaction: raising rolls the spend back
            then()
        if relation_id is not None:
            apply.execute(
                "INSERT INTO {m}runs (run_id,relation_id,status,boundary,detail,updated_at) "
                "VALUES (?,?,?,?,?,current_timestamp)",
                [run_id, relation_id, inputs.action, observed.get("applied"), audit_detail],
            )


# The run ---------------------------------------------------------------------------


def _out(inputs, result, run_id, **extra):
    return dict(
        status=result.status,
        action=inputs.action,
        table=result.table,
        detail=result.detail,
        next_steps=result.next_steps,
        observed=result.observed,
        run_id=run_id,
        **extra,
    )


def perform(apply, inputs, *, run_id, actor, owner, trigger, run=None, fault=None):
    """One action on an attached Apply; returns the result line (a dict). `fault(stage)`
    (tests only; no-op default) reaches the table action's own stages
    (before_action_commit, after_action_commit) on its real run."""
    run = run or Run()
    action, table = inputs.action, inputs.table
    mirror = apply.config.mirror_database
    previews = f"table:{mirror}._cdc.previews"

    def decided(branch, result, **extra):
        run.step("decide", "ok", branch=branch)
        if branch in ("refused", "already"):
            run.step(branch, "ok")
        return _out(inputs, result, run_id, **extra)

    def preview(result, observed, **extra):
        try:
            promised = decision(action, observed, store=apply)
        except Refused as exc:  # an observation that can't be promised: no write
            refused = ActionResult("refused", result.table, str(exc), [], result.observed)
            return _out(inputs, refused, run_id, **extra)
        explain.step(
            run,
            "preview",
            lambda: record_preview(apply, run_id, inputs, promised),
            effect=previews,
        )
        # The literal the real run needs: accept-types' comes from this dry run; a
        # typed-first one (quarantine) is the one this run checked.
        confirm = (
            result.observed.get("confirm")
            if action
            in (
                "accept-types",
                "set-dropped-columns",
                "set-deletes",
                "set-schema-policy",
                "map-columns",
            )
            else inputs.values.get("confirm")
        )
        return _out(inputs, result, run_id, preview_id=run_id, confirm=confirm, **extra)

    if action in table_actions.ACTIONS:
        library = table_actions.ACTIONS[action]
        common = dict(run_id=run_id, actor=actor, **inputs.values)
        unit, refused = unit_arguments(apply, inputs)
        if refused:
            return decided("refused", refused)
        common.update(unit)
        if inputs.dry_run:
            result = library(apply, table, dry_run=True, **common)
            if result.status != "would":
                return decided(result.status, result)
            run.step("decide", "ok", branch="would")
            return preview(result, result.observed)
        # The library refuses or reports `already` before any lease; otherwise it
        # spends the preview inside its own transaction.
        run.step("decide", "ok", branch="act")
        run.step("act", "running", effect=f"table:{mirror}._cdc.apply_state")
        result = library(
            apply, table, consume=spender(apply, inputs, run_id, actor), fault=fault, **common
        )
        run.step("act", "ok", effect=f"table:{mirror}._cdc.apply_state")
        run.step("outcome", "ok", branch=result.status)
        run.step(
            {"done": "done", "busy": "busy", "already": "already"}.get(result.status, "moved"), "ok"
        )
        return _out(inputs, result, run_id)

    # Triggers: resync, resync-all, compact-now.
    relation_id, extra = None, {}

    if action == "resync":
        relation_id, observed, refused = resync_check(apply, inputs)
        if refused:
            return decided("refused", refused)
        types = "text" if inputs.values.get("types") == "text" else ""
        target, overrides = owner.backfill_flight, backfill_config(table, types)
        cost = (
            append_resync_cost(table, observed)
            if observed["capture_mode"] == "append"
            else RESYNC_COST[observed["state"]]
        )
        what = f"resync {table}: {cost}" + (" (text types)" if types else "")
        if observed.get("soft_deletes"):
            what += RESYNC_SOFT
        steps = []
    elif action == "start-snapshot":
        relation_id, observed, refused = snapshot_check(apply, inputs)
        if refused:
            return decided(refused.status, refused)
        types = "text" if inputs.values.get("types") == "text" else ""
        target, overrides = owner.backfill_flight, backfill_config(table, types)
        what = f"start the first snapshot of {table} (a backfill from the source)" + (
            " (text types)" if types else ""
        )
        steps = []
    elif action == "cancel-rebuilds":
        return cancel_rebuilds(
            apply, inputs, run_id=run_id, actor=actor, run=run, decided=decided, preview=preview
        )
    elif action == "resync-all" and queue.enabled(apply):
        return resync_batch(
            apply, inputs, owner, run_id=run_id, actor=actor, trigger=trigger, run=run,
            decided=decided, preview=preview,
        )  # fmt: skip
    elif action == "resync-all":
        observed, pick = resync_pick(apply)
        if pick is None:
            nothing = ActionResult("already", None, "no table needs a resync", [], observed)
            return decided("already", nothing)
        relation_id, table = pick
        extra = dict(remaining=observed["remaining"] - 1)
        target, overrides = owner.backfill_flight, backfill_config(table)
        what = f"resync {table} (longest held): {RESYNC_COST['needs_resync']}"
        if table_actions.flags_present(apply, table):
            what += RESYNC_SOFT
        steps = ["resync-all again"] if extra["remaining"] else []
    else:
        observed = {}
        target, overrides = owner.compact_flight, COMPACT_CONFIG
        what, steps = "compact now with the owner's settings", []
    shown = _shown(observed)
    if inputs.dry_run:
        run.step("decide", "ok", branch="would")
        return preview(ActionResult("would", table, what, steps, shown), observed, **extra)
    run.step("decide", "ok", branch="trigger")
    if action in ("resync", "start-snapshot") and queue.enabled(apply):
        size = _size(apply, table) if action == "resync" else 0
        ask = queue.Ask(table, "text" if types else None, size)
        return queued_resync(
            apply, inputs, owner, ask, relation_id=relation_id, observed=observed, what=what,
            run_id=run_id, actor=actor, trigger=trigger, run=run,
        )  # fmt: skip
    try:
        explain.step(
            run,
            "claim",
            lambda: claim(
                apply,
                inputs,
                observed,
                run_id=run_id,
                actor=actor,
                relation_id=relation_id,
                audit_detail=f"{action} by {actor}",
            ),
            effect=previews,
        )
    except Refused as exc:
        run.step("outcome", "ok", branch="refused")
        run.step("moved", "ok")
        return _out(inputs, ActionResult("refused", table, str(exc), [], shown), run_id, **extra)
    run.step("outcome", "ok", branch="trigger")
    kind = "backfill" if target == owner.backfill_flight else "compact"
    run.step("trigger", "running", flight=kind)
    try:
        started, number = trigger(target, overrides)
    except Exception as exc:
        run.step("trigger", "failed", flight=kind, error=type(exc).__name__)
        detail = f"trigger failed ({type(exc).__name__}); the preview is spent; run a new dry run"
        return _out(inputs, ActionResult("failed", table, detail, [], shown), run_id, **extra)
    run.step("trigger", "ok", flight=kind, run=number if number is not None else 0)
    run.step("done", "ok")
    triggered = dict(flight=kind, run_id=started, run_number=number)
    result = ActionResult("done", table, f"started: {what}", steps, shown)
    return _out(inputs, result, run_id, triggered=triggered, **extra)


def main(owner, environ=None, spec=None, *, fault=None, command="table-action"):
    """The table-action Flight, or another action Flight on the mirror (quarantine,
    with its own spec). Returns the exit code: 0 done, already or would; 2 refused;
    3 busy; 1 failed."""
    environ = os.environ if environ is None else environ
    run = Run()  # Flight Explainer lines; see src/cdc_flight/deploy/charts/<command>.mmd
    try:
        inputs = parse(environ, spec or TABLE_ACTION)
        if inputs.action == "accept-types":
            action_types.require("type_identity", "accept-types")
    except (InputError, action_types.Refused) as exc:
        run.step("validate", "ok", branch="refused")
        run.step("invalid", "ok")
        print(json.dumps(base.refusal(environ, spec or TABLE_ACTION, str(exc))))
        return EXIT["refused"]
    run.step("validate", "ok", branch="ok")
    run_id, config = run_id_from(environ), owner.config()
    con = duckdb.connect(f"md:{config.mirror_database}?attach_mode=single")
    out = None
    try:

        def attach():
            con.execute(f"ATTACH IF NOT EXISTS 'md:{config.database}' AS {quoted(config.database)}")
            con.execute("SET TimeZone='UTC'")
            apply = Apply(con, config)  # no I/O
            # The stored format is checked read-only first; anything but a
            # format-2 store refuses here, before initialize() writes any mirror table.
            try:
                apply.check_format()
            except SourceMismatch as exc:
                return apply, f"the source is not a format-2 store ({exc}); run preflight first"
            apply.initialize()  # the mirror's _cdc tables, previews included
            record_release(apply.execute, command, environ)  # D5: inside a Flight only
            return apply, None

        apply, refusal = explain.step(run, "attach", attach)
        # A run's current_user is the Flight's owner; who started it comes from its row.
        started_by = whois(con, environ, run)
        actor = actor_of(con, started_by)
        try:
            if refusal is None:
                check_lifecycle(apply.retention)  # one statement per click
        except SourceDeleted as exc:
            refusal = str(exc)
        if refusal is not None:
            # Through the normal path, so the audit copy records the reason.
            run.step("decide", "ok", branch="refused")
            run.step("refused", "ok")
            out = base.envelope(
                dict(
                    status="refused",
                    action=inputs.action,
                    table=inputs.table,
                    detail=refusal,
                    run_id=run_id,
                )
            )
        else:
            out = None
        try:
            out = out or perform(
                apply,
                inputs,
                run_id=run_id,
                actor=actor,
                owner=owner,
                trigger=lambda target, overrides: run_flight(con, target, overrides),
                run=run,
                fault=fault,
            )
        except Exception as exc:
            explain.failed(run, exc)
            raise
        # Every result line has the envelope, whichever path built it.
        out = base.envelope(out)
        if not inputs.dry_run and apply is not None:
            # before finish(), so its snapshot of cdc_ops has the queue's change
            wake.project_now(con, apply, config, owner.ops_database)
        finish(con, owner, inputs, out, run, started_by=started_by)
    finally:
        base.flush_logs(con, owner, command, out, inputs, mirror=config.mirror_database)
        con.close()
    print(json.dumps(out, default=str))
    return EXIT.get(out["status"], 1)


def owner_json(owner):
    return json.dumps(asdict(owner), sort_keys=True)

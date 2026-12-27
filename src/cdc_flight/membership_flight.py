"""The table-membership Flight: add or remove a table, from the Dive.

It's its own Flight because it holds the source's PostgreSQL secret, which add uses to
check the table against the publication (read only). The table-action Flight never
holds it. Everything else follows action_flight's framework:

- the owner's settings (source, slot, publication, heartbeat, the secret's variable
  name, databases, the backfill Flight) are baked into the stub as OWNER;
- the Flight declares only CDC_ACTION, CDC_TABLE, CDC_FORCE, CDC_CONFIRM, CDC_MODE,
  CDC_IGNORE_DELETES, CDC_DRY_RUN, CDC_PREVIEW_ID and CDC_REQUEST_ID, checked before any connection
  (CDC_MODE=append, with CDC_IGNORE_DELETES=1 optional: insert-only capture of a keyless
  table, which starts no backfill);
- a dry run reads (PostgreSQL included, for add) and records a preview in
  cdc_internal's `<source>.previews`, with no lease;
- a real run waits up to WAIT seconds for the ingest lease, checks its preview
  read-only before any write (a relabel's mirror rename, remove's apply fence), then
  spends it inside membership's guarded registry transaction;
- after an add that needs a backfill, it starts the backfill Flight with built config.

A forced remove (a table that still exists) needs CDC_CONFIRM = `REMOVE <table>`: it
stops capturing a live table, which only a re-add and a backfill undo.
"""

import dataclasses
import json
import logging
import os
import re
import uuid
from dataclasses import asdict, dataclass, fields

import duckdb

from cdc_flight.core.actions import membership
from cdc_flight.core.actions.action_base import (
    EXIT,
    InputError,
    Refused,
    Spec,
    actor_of,
    backfill_config,
    checker,
    decision,
    ensure_previews,
    envelope,
    finish,
    flush_logs,
    merged,
    parse,
    record_preview,
    run_id_from,
    spender,
    whois,
)
from cdc_flight.core.actions.action_base import refusal as refusal_line
from cdc_flight.core.apply.apply import Apply
from cdc_flight.core.backfill import intents, queue, queue_spec, wake
from cdc_flight.core.log.ingest_common import SourceMismatch
from cdc_flight.core.log.retention import SourceDeleted
from cdc_flight.core.ops import ops
from cdc_flight.core.ops.releases import APPEND_SNAPSHOT, record_release, release_level
from cdc_flight.core.runtime import explain
from cdc_flight.core.runtime.chain import FLIGHT_CONFIG, emit, run_flight
from cdc_flight.core.runtime.config import (
    ApplyConfig,
    IngestConfig,
    heartbeat_writer,
    identifier,
    quoted,
)
from cdc_flight.core.runtime.config import table_name as split_table
from cdc_flight.core.runtime.flightlog import Run
from cdc_flight.core.runtime.runtime import open_log
from cdc_flight.sources.postgres import ca as pg_ca

logger = logging.getLogger(__name__)

KEYS = FLIGHT_CONFIG["table-membership"]
WAIT = 120  # seconds to wait for the ingest lease; below max_runtime_sec
PREVIEWS = "{s}previews"
# What a preview promises (hashed): add's branch depends on both registry rows it
# reads, by OID and by name, and on what PostgreSQL says now.
# A change activates only at a complete-unit boundary. The real run enforces that itself:
# under the ingest lease it refuses a partial unit (drain_required) and re-checks the
# boundary inside its guarded transaction, where a re-key records that read's position.
# So the preview promises the format and epoch, and that no unit was open, but not the
# checkpoint: on a syncing source every ingest run moves it, and a promise on it made add
# and remove fail whenever ingest ran between the dry run and the real run. (A preview's
# open_unit_anchor is always NULL: `would` needs partial false.)
POSITION = ("format_version", "source_epoch", "partial")
DECISION_FIELDS = {
    "add": ("oid", "published", "by_oid", "holder", *POSITION, "config_revision"),
    "remove": ("row", "active_generation", *POSITION, "config_revision"),
    # The registry's list and flag, the source's live columns (the baseline) and whether
    # it resyncs.
    "exclude-columns": (
        "oid",
        "excluded",
        "widened",
        "columns",
        "resync",
        *POSITION,
        "config_revision",
    ),
}
FIELDS = DECISION_FIELDS


def promised(observed):
    """The observation a preview promises. The core reports the source's unit position
    nested (observed["unit_position"]); its fields are promised beside the others. An
    observation without one lacks promised fields, so decision() refuses it."""
    position = observed.get("unit_position") or {}
    return merged(observed, position) if position else observed


QUEUED_NOTE = {
    "queued": "the table's backfill is queued",
    "already_running": "the table's backfill is already running",
}
NOT_STARTED = (
    "; the backfill Flight didn't start, so the table waits in the rebuild queue until an apply "
    "Flight run starts the backfill Flight"
)
CANCEL_FIRST = (
    'a rebuild of table {table} is active: cancel it with the "Cancel queued rebuilds" action, '
    'then, when it has stopped, run the "Remove" action again'
)
BACKFILL_CANCELLED = "its backfill was cancelled"
RETRIED = (
    f"apply runs retry it for {intents.EXPIRE_DAYS} days; after that, do the next step yourself"
)
STILL_CANCELLING = "an earlier backfill of the table is still being cancelled: do the next step when it has stopped"
# A membership result that registered a table whose mirror a backfill must build.
NEEDS_BACKFILL = ("added", "adopted", "reactivated", "excluded_resync")
DONE = (*NEEDS_BACKFILL, "relabelled", "removed", "excluded")


def confirmation(table):
    return f"REMOVE {table}"


def _force(text):
    if text not in ("0", "1"):
        raise InputError("CDC_FORCE must be 0 or 1")
    return "force", text == "1"


def _confirm(text):
    if len(text) > 200:
        raise InputError("CDC_CONFIRM is too long")
    return "confirm", text


def _mode(text):
    if text not in membership.MODES:
        raise InputError(f"CDC_MODE must be one of {', '.join(membership.MODES)}")
    return "mode", text


def _ignore_deletes(text):
    if text not in ("0", "1"):
        raise InputError("CDC_IGNORE_DELETES must be 0 or 1")
    return "ignore_deletes", text == "1"


def _names(key, name):
    def parse(text):
        from cdc_flight.core.apply.exclusion import parse_names

        try:
            return name, parse_names(text)
        except ValueError as exc:
            raise InputError(f"{key}: {exc}") from None

    return parse


def _check(action, table, values):
    """A forced remove needs the typed confirmation, exactly; nothing else takes one.
    CDC_IGNORE_DELETES=1 needs CDC_MODE=append. Defaults (keyed, 0) hash as unset."""
    if values.get("ignore_deletes") and values.get("mode") != "append":
        raise InputError("CDC_IGNORE_DELETES=1 is only for CDC_MODE=append")
    if values.get("mode") == "keyed":
        values.pop("mode")
    if values.get("ignore_deletes") is False:
        values.pop("ignore_deletes")
    if action == "exclude-columns":
        return  # its literal comes from the dry run; the library checks it exactly
    force, confirm = values.get("force", False), values.get("confirm")
    if not force:
        if confirm is not None:
            raise InputError("CDC_CONFIRM is only for a forced remove (CDC_FORCE=1)")
        values.pop("force", None)  # 0 and blank hash alike
        return
    if confirm != confirmation(table):
        raise InputError(f'a forced remove needs CDC_CONFIRM exactly "{confirmation(table)}"')


def _relation_id(text):
    try:
        value = int(text)
    except ValueError:
        raise InputError(
            "CDC_RELATION_ID must be a table's relation id (a positive integer)"
        ) from None
    if not 0 < value < 2**32:
        raise InputError("CDC_RELATION_ID must be a table's relation id (a positive integer)")
    return "relation_id", value


MEMBERSHIP = Spec(
    KEYS,
    {
        "add": ("CDC_TABLE",),
        "remove": ("CDC_TABLE",),
        "exclude-columns": ("CDC_TABLE",),
        # Started by apply for a table held `renamed` (schema_policy's table_renames), never
        # by the owner: no dry run or preview, every precondition re-read in the run.
        "follow-rename": ("CDC_RELATION_ID",),
    },
    {
        "CDC_RELATION_ID": _relation_id,
        "CDC_FORCE": _force,
        "CDC_CONFIRM": _confirm,
        "CDC_MODE": _mode,
        "CDC_IGNORE_DELETES": _ignore_deletes,
        "CDC_EXCLUDE": _names("CDC_EXCLUDE", "exclude"),
        "CDC_EXCLUDED_COLUMNS": _names("CDC_EXCLUDED_COLUMNS", "excluded_columns"),
    },
    optional={
        "add": ("CDC_MODE", "CDC_IGNORE_DELETES", "CDC_EXCLUDE"),
        "remove": ("CDC_FORCE", "CDC_CONFIRM"),
        # Blank CDC_EXCLUDED_COLUMNS: none excluded.
        "exclude-columns": ("CDC_EXCLUDED_COLUMNS", "CDC_CONFIRM"),
    },
    check=_check,
    unpreviewed=("follow-rename",),
)


@dataclass(frozen=True)
class Owner:
    """The owner's settings, baked into the stub (OWNER) by build_flight.py."""

    source_id: str
    backfill_flight: str
    slot: str = ""
    publication: str = ""
    heartbeat: str = "public.md_cdc_heartbeat"
    heartbeat_writer: str = "self"  # replica capture: the source's mode (trusted)
    dsn_env: str = "CDC_PG_DSN"
    database: str = "cdc_internal"
    mirror_database: str = ""
    ops_database: str = ops.DATABASE

    def __post_init__(self):
        heartbeat_writer(self.heartbeat_writer)
        source = identifier(self.source_id)
        defaults = dict(
            slot=f"md_cdc_{source}",
            publication=f"md_cdc_{source}_pub",
            mirror_database=f"{source}_mirror",
        )
        for name, default in defaults.items():
            object.__setattr__(self, name, identifier(getattr(self, name) or default))
        for name in ("database", "ops_database"):
            identifier(getattr(self, name))
        split_table(self.heartbeat)
        object.__setattr__(self, "backfill_flight", str(uuid.UUID(self.backfill_flight)))
        # The same rule as cli.required: only ever a *_DSN variable, never a runtime one.
        if not re.fullmatch(
            r"[A-Za-z][A-Za-z0-9_]{0,126}_DSN", self.dsn_env
        ) or self.dsn_env.upper().startswith("MOTHERDUCK_"):
            raise ValueError("dsn_env must name a variable ending in _DSN")
        self.apply_config()  # the mirror and change-log databases must differ
        if self.ops_database in (self.database, self.mirror_database):
            raise ValueError("the operations database must differ from the stores")

    @classmethod
    def from_dict(cls, values):
        unknown = set(values) - {f.name for f in fields(cls)}
        if unknown:
            raise ValueError(f"unknown owner settings: {sorted(unknown)}")
        return cls(**values)

    def ingest_config(self, dsn=""):
        """Built from values: never IngestConfig.from_env."""
        return IngestConfig(
            self.source_id,
            self.slot,
            self.publication,
            (),
            heartbeat=self.heartbeat,
            database=self.database,
            heartbeat_writer=self.heartbeat_writer,
            dsn=dsn,
        )

    def apply_config(self):
        return ApplyConfig(
            self.source_id, (), database=self.database, mirror_database=self.mirror_database
        )


def _flat(hook):
    return lambda observed: hook(promised(observed))


def _out(inputs, result, run_id, **extra):
    # drain_required (format 2): nothing changed; an open unit must drain under its
    # recorded configuration first, so retry later, as for busy. `result` keeps it.
    status = "done" if result.status in DONE else result.status
    status = "busy" if status == "drain_required" else status
    return dict(
        status=status,
        action=inputs.action,
        table=result.table,
        result=result.status,
        detail=result.detail,
        next_steps=result.next_steps,
        observed=result.observed,
        run_id=run_id,
        **extra,
    )


def followed(con, owner, inputs, out, run_id):
    """A followed rename's History row (cdc_ops.schema_changes, table_relabelled), written
    with the audit copy: finish's refresh hook, so best effort like it. None otherwise."""
    if inputs.action != "follow-rename" or out.get("result") != "relabelled":
        return None
    from cdc_flight.core.ops.ops import Ops
    from cdc_flight.core.ops.ops_apply import SCHEMA_CHANGES, write_schema_changes

    old, new = out["observed"]["old"], out["observed"]["new"]
    row = dict(
        relation_id=inputs.values["relation_id"],
        table_name=new,
        run_id=run_id,
        code="table_relabelled",
        column_name=None,
        detail=membership.RELABELLED_DETAIL.format(old=old, new=new),
        effect=membership.RELABELLED_EFFECT,
        old_name=old,
    )

    def refresh():
        ops = Ops(con, owner.database, owner.source_id, owner.ops_database)
        ops.report(SCHEMA_CHANGES, lambda: write_schema_changes(ops, owner.source_id, [row]))

    return refresh


def _snapshot_ready(log):
    """Whether the backfill Flight takes append snapshots."""
    try:
        level = release_level(log.execute, "backfill")
    except Exception:
        return False
    return level is not None and level >= APPEND_SNAPSHOT


def perform(log, apply, pg, inputs, *, adapter, run_id, actor, owner, trigger, run=None, wait=WAIT):
    """One add or remove; returns the result line (a dict). `pg()` opens the
    PostgreSQL connection, for add only."""
    run = run or Run()
    table = inputs.table
    previews = f"table:{owner.database}.{owner.source_id}.previews"
    try:  # dry runs too: no preview for a deleting source
        log.refuse_lifecycle()
    except SourceDeleted as exc:
        run.step("decide", "ok", branch="refused")
        run.step("refused", "ok")
        return envelope(
            dict(
                status="refused", action=inputs.action, table=table, detail=str(exc), run_id=run_id
            )
        )
    if inputs.action == "follow-rename":
        result = membership.follow_rename(
            log, apply, pg(), inputs.values["relation_id"], adapter=adapter, wait=wait
        )
        wrote = result.status in DONE
        run.step("decide", "ok", branch="act")
        run.step(
            "act",
            "ok",
            **({"effect": f"table:{owner.database}.{owner.source_id}.tables"} if wrote else {}),
        )
        outcome = "done" if wrote else result.status
        run.step(
            "outcome", "ok", branch=outcome if outcome in ("done", "busy", "already") else "refused"
        )
        run.step({"done": "done", "busy": "busy", "already": "already"}.get(outcome, "moved"), "ok")
        return _out(inputs, result, run_id)
    hooks = {}
    if not inputs.dry_run:
        hooks = dict(
            check=_flat(checker(log, inputs, PREVIEWS, FIELDS)),
            consume=_flat(spender(log, inputs, run_id, actor, PREVIEWS, FIELDS)),
            wait=wait,
        )
    # Read before anything is committed: the registry change must not depend on it afterwards.
    queued = False
    if apply is not None and inputs.action != "remove" and not inputs.dry_run:
        queued = queue.enabled(apply)
    if inputs.action == "add":
        result = membership.add_table(
            log,
            apply,
            pg(),
            owner.publication,
            table,
            # Only when set (the defaults are unset): a keyed add calls exactly as before.
            **{
                k: inputs.values[k]
                for k in ("mode", "ignore_deletes", "exclude")
                if k in inputs.values
            },
            dry_run=inputs.dry_run,
            adapter=adapter,
            # Only with the queue: without it nothing could replay one.
            **({"intent": (inputs.preview_id or run_id, actor)} if queued else {}),
            **hooks,
        )
    elif inputs.action == "exclude-columns":
        result = membership.exclude_columns(
            log,
            apply,
            pg(),
            table,
            inputs.values.get("excluded_columns", ()),
            confirm=inputs.values.get("confirm"),
            dry_run=inputs.dry_run,
            adapter=adapter,
            **hooks,
        )
    else:
        result = membership.remove_table(
            log,
            apply,
            table,
            force=inputs.values.get("force", False),
            dry_run=inputs.dry_run,
            **hooks,
        )
        if result.detail == membership.ACTIVE_GENERATION:
            result = _cancel_first(apply, result)
    if inputs.dry_run:
        branch = "drain" if result.status == "drain_required" else result.status
        run.step("decide", "ok", branch=branch)
        if result.status != "would":  # drain_required included: nothing to confirm yet
            run.step(branch, "ok")
            return _out(inputs, result, run_id)
        try:
            decided = decision(inputs.action, promised(result.observed), FIELDS, log)
        except Refused as exc:  # a format-2 observation that can't be promised: no write
            refused = membership.MembershipResult("refused", table, str(exc), [], result.observed)
            return _out(inputs, refused, run_id)
        explain.step(
            run,
            "preview",
            lambda: record_preview(log, run_id, inputs, decided, PREVIEWS),
            effect=previews,
        )
        # A forced remove's literal (checked at parse); the "Change excluded columns"
        # action's from this dry run; none for anything else.
        confirm = (
            result.observed.get("confirm")
            if inputs.action == "exclude-columns"
            else inputs.values.get("confirm")
        )
        return _out(inputs, result, run_id, preview_id=run_id, confirm=confirm)
    run.step("decide", "ok", branch="act")
    # The registry is named as the effect only when the run changed it: a refusal (a stale
    # preview), busy, drain_required or already wrote nothing.
    wrote = result.status in DONE
    run.step(
        "act",
        "ok",
        **({"effect": f"table:{owner.database}.{owner.source_id}.tables"} if wrote else {}),
    )
    outcome = "done" if result.status in DONE else result.status
    # An append add's snapshot needs a backfill release stamped APPEND_SNAPSHOT.
    append = inputs.values.get("mode") == "append"
    if append and result.status in NEEDS_BACKFILL and not _snapshot_ready(log):
        detail = f"{result.detail}; no exact snapshot: the backfill Flight predates them"
        result = dataclasses.replace(result, detail=detail)
        append = "no_snapshot"
    if result.status not in NEEDS_BACKFILL or append == "no_snapshot":
        if result.status == "drain_required":
            run.step("outcome", "ok", branch="drain")
            run.step("drain", "ok")
            return _out(inputs, result, run_id)
        run.step(
            "outcome", "ok", branch=outcome if outcome in ("done", "busy", "already") else "refused"
        )
        run.step({"done": "done", "busy": "busy", "already": "already"}.get(outcome, "moved"), "ok")
        return _out(inputs, result, run_id)
    run.step("outcome", "ok", branch="trigger")
    if queued:
        return _queue_backfill(
            apply, inputs, result, run_id, owner, trigger, run, actor=actor, append=append
        )
    run.step("trigger", "running", flight="backfill")
    try:
        started, number = trigger(owner.backfill_flight, backfill_config(table))
    except Exception as exc:
        # The table *is* added: the way on is its backfill, not another add.
        run.step("trigger", "failed", flight="backfill", error=type(exc).__name__)
        out = _out(inputs, result, run_id)
        detail = (
            f"{table}: the excluded columns changed, but starting its resync failed "
            f"({type(exc).__name__})"
            if result.status == "excluded_resync"
            else f"{table} was {result.status}, but starting its backfill failed "
            f"({type(exc).__name__})"
        )
        out.update(
            status="failed",
            detail=detail,
            next_steps=[_next_step(apply, table, result.status)],
        )
        return out
    run.step("trigger", "ok", flight="backfill", run=number if number is not None else 0)
    run.step("done", "ok")
    triggered = dict(flight="backfill", run_id=started, run_number=number)
    out = _out(inputs, result, run_id, triggered=triggered)
    out["next_steps"] = started_steps(out["next_steps"], table, append)
    return out


def _queue_backfill(apply, inputs, result, run_id, owner, trigger, run, *, actor, append):
    """With the durable queue: the rebuild is stored as a request, then one backfill run is
    started to claim it. The registry change is already committed, so a failure here says what
    did happen and what to run."""
    table = inputs.table
    run.step("trigger", "running", flight="backfill")
    operation = inputs.preview_id or run_id
    database, source_id = apply.config.database, apply.config.source_id
    recorded = False
    try:
        recorded = intents.state(apply.execute, database, source_id, operation) == intents.PENDING
        queue.initialize(apply)
        items = queue.enqueue(
            apply,
            [queue.Ask(table)],
            batch_id=operation,
            action=inputs.action,
            actor=actor,
            priority=queue.SINGLE,
            keep_refused=not recorded,
        )
    except Exception as exc:
        return _not_queued(apply, result, inputs, run_id, run, type(exc).__name__, recorded)
    if not items:  # a cancel consumed the operation id before this ask
        _settle(apply, operation, intents.CANCELLED, "cancelled")
        run.step("trigger", "failed", flight="backfill", error="cancelled")
        out = _out(inputs, result, run_id)
        out["detail"] = f"{out['detail']}; {BACKFILL_CANCELLED}"
        out["next_steps"] = [_next_step(apply, table, result.status)]
        return out
    (item,) = items
    if item.outcome in ("refused", "cancelling"):
        why = STILL_CANCELLING if item.outcome == "cancelling" else item.detail
        return _not_queued(apply, result, inputs, run_id, run, why, recorded)
    if recorded:
        _settle(apply, operation, intents.QUEUED, "")
    note = QUEUED_NOTE["already_running" if item.outcome == "already_running" else "queued"]
    extra = {}
    try:
        started, number = trigger(owner.backfill_flight, dict(queue_spec.WORKER_CONFIG))
    except Exception as exc:
        run.step("trigger", "failed", flight="backfill", error=type(exc).__name__)
        # A running backfill needs no start, so its failure is nothing to report.
        if item.outcome != "already_running":
            note += NOT_STARTED
    else:
        run.step("trigger", "ok", flight="backfill", run=number if number is not None else 0)
        extra["triggered"] = dict(flight="backfill", run_id=started, run_number=number)
    run.step("done", "ok")
    out = _out(inputs, result, run_id, **extra)
    out["detail"] = f"{out['detail']}; {note}" if out["detail"] else note
    out["next_steps"] = started_steps(out["next_steps"], table, append)
    return out


def _settle(apply, operation, state, reason):
    """Best effort: a pending intent left behind is settled by apply, which asks again with
    the same id and gets the stored answer."""
    try:
        intents.settle(apply.execute, operation, state, reason, "membership")
    except Exception as exc:
        emit(event="first_copy_settle_failed", operation=operation, error=type(exc).__name__)


def _not_queued(apply, result, inputs, run_id, run, why, recorded=False):
    """The table changed but no rebuild was stored: the next step depends on whether it has a
    replica table ("Start first copy" refuses one that does)."""
    table = inputs.table
    run.step("trigger", "failed", flight="backfill", error=why)
    out = _out(inputs, result, run_id)
    changed = (
        f"table {table}: the excluded columns changed"
        if result.status == "excluded_resync"
        else f"table {table} was {result.status}"
    )
    retried = f"; {RETRIED}" if recorded else ""
    out.update(
        status="failed",
        detail=f"{changed}, but queuing its backfill failed ({why}){retried}",
        next_steps=[_next_step(apply, table, result.status)],
    )
    return out


def _next_step(apply, table, status):
    """ "Resync" for a table with a replica table, "Start first copy" for one without; both
    named when that can't be read (the mirror may be what failed)."""
    resync = 'use the "Resync" action on the table'
    first = 'use the "Start first copy" action on the table'
    if status == "excluded_resync":
        return resync
    try:
        mirrored = apply.execute(
            "SELECT count(*) FROM {m}apply_state WHERE schema_name||'.'||table_name=?", [table]
        ).fetchone()[0]
    except Exception:
        return f'{resync}, or the "Start first copy" action if it has no replica table'
    return resync if mirrored else first


def _cancel_first(apply, result):
    """With a queued rebuild behind the active generation, the refusal names the action that
    cancels it. A generation with no request keeps the refusal as it is."""
    try:
        asked = queue.enabled(apply) and any(
            live.table == result.table for live in queue.live(apply).values()
        )
    except Exception:
        asked = False
    if not asked:
        return result
    return dataclasses.replace(result, detail=CANCEL_FIRST.format(table=result.table))


def started_steps(steps, table, append):
    """An add's next steps once its backfill has started: neither "run backfill" nor, for
    an append add, the start-from-log step (the snapshot starts its first generation)."""
    return [
        s
        for s in steps
        if not s.startswith("run backfill") and not (append and s == membership._start_step(table))
    ]


def main(owner, environ=None, *, adapter):
    """The table-membership Flight. Returns the exit code: 0 done, already or would;
    2 refused; 3 busy; 1 failed. `adapter` is the source kind's adapter, built by cli's
    table-membership entry (D2 step 4e)."""
    environ = os.environ if environ is None else environ
    run = Run()  # Flight Explainer lines; see src/cdc_flight/deploy/charts/table-membership.mmd
    try:
        inputs = parse(environ, MEMBERSHIP)
    except InputError as exc:
        run.step("validate", "ok", branch="refused")
        run.step("invalid", "ok")
        print(json.dumps(refusal_line(environ, MEMBERSHIP, str(exc))))
        return EXIT["refused"]
    run.step("validate", "ok", branch="ok")
    run_id = run_id_from(environ)
    # The secret is read only inside pg(), which only add calls: remove never holds it.
    config, pg_con = owner.ingest_config(), None

    def pg():
        nonlocal pg_con
        from cdc_flight.core.runtime import source_connect
        from cdc_flight.sources.postgres.preflight import connect

        dsn = source_connect.dsn(environ, owner.dsn_env)
        if not dsn:
            needed = source_connect.describe() or owner.dsn_env
            raise SystemExit(f"the Flight's PostgreSQL secret ({needed}) is not set")
        pg_con = connect(owner.ingest_config(dsn))
        return pg_con

    con = duckdb.connect(f"md:{owner.mirror_database}?attach_mode=single")
    out = None
    try:

        def attach():
            con.execute(f"ATTACH IF NOT EXISTS 'md:{owner.database}' AS {quoted(owner.database)}")
            con.execute("SET TimeZone='UTC'")
            # The stored format-2 store only, opened read-only with its recorded binding
            # and unit config; anything else (empty, legacy, unknown) refuses here, before
            # any previews table, lease or PostgreSQL I/O. The store is never migrated.
            try:
                log = open_log(con, config)
            except SourceMismatch as exc:
                return (
                    None,
                    None,
                    f"the source is not a format-2 store ({exc}); run preflight first",
                )
            if not ensure_previews(log):
                return log, None, "the source is not initialized; run preflight first"
            apply = Apply(con, owner.apply_config())
            apply.initialize()  # remove's fence and relabel's rename need the mirror's _cdc
            record_release(apply.execute, "table-membership", environ)  # D5: Flight only
            return log, apply, None

        log, apply, refusal = explain.step(run, "attach", attach)
        started_by = None
        if refusal:
            run.step("decide", "ok", branch="refused")
            run.step("refused", "ok")
            out = envelope(
                dict(
                    status="refused",
                    action=inputs.action,
                    table=inputs.table,
                    detail=refusal,
                    run_id=run_id,
                )
            )
        else:
            started_by = whois(con, environ, run)
            actor = actor_of(con, started_by)
            try:
                out = perform(
                    log,
                    apply,
                    pg,
                    inputs,
                    adapter=adapter,
                    run_id=run_id,
                    actor=actor,
                    owner=owner,
                    trigger=lambda target, overrides: run_flight(con, target, overrides),
                    run=run,
                )
            except Exception as exc:
                explain.failed(run, exc)
                raise
        # Every result line has the envelope, whichever path built it.
        out = envelope(out)
        hook = followed(con, owner, inputs, out, run_id)  # a followed rename's History row
        if not inputs.dry_run and apply is not None:
            # before finish(), so its snapshot of cdc_ops has the queue's change
            wake.project_now(con, apply, owner, owner.ops_database)
        args = (con, owner, inputs, out, run)
        finish(*args, refresh=hook, started_by=started_by, tls=pg_ca.fields())
    finally:
        flush_logs(con, owner, "table-membership", out, inputs, mirror=owner.mirror_database)
        if pg_con is not None:
            pg_con.close()
        con.close()
    print(json.dumps(out, default=str))
    return EXIT.get(out["status"], 1)


def owner_json(owner):
    return json.dumps(asdict(owner), sort_keys=True)

"""Operator commands that change which tables a source captures: add-table and
remove-table.

The registry (cdc_internal `tables`) is the truth and the table set; CDC_TABLES is
optional, a declaration checked against it (preflight.classify) that also restricts
apply and backfill when set. Both commands run under the ingest lease
and touch PostgreSQL only to read: they never alter the publication. Each is
idempotent: a retry after a lost response reports `already` (or finishes the rest).

- remove-table: a held table (dropped, renamed, replaced, unpublished), or with
  `force` one that still exists. The table's apply lease is taken first and its
  guard bumped, so no apply run of it writes again; then one guarded cdc_internal
  transaction marks the row `removed` and releases its retention pins. The row
  stays, so changes still in the WAL decode (logged, never applied). The mirror
  table is kept; dropping it is the operator's call.
- add-table: a table in the publication that passes preflight's checks.
  - a new OID: registered (a backfill builds its mirror);
  - an `unmanaged` OID (already published, its changes already logged): adopted;
  - a `removed` OID: re-activated with a new key version (backfill again);
  - a `renamed` hold whose OID now has this name: relabelled in place. The OID's log
    never broke, so the mirror stays exact: its apply_state and table are renamed
    (mirror transaction first, under its apply lease), then the registry.
  - another OID holding the name (`dropped`/`replaced`, the drop/recreate case) is
    retired in the same transaction (`removed`, `retired_by`, pins released); the
    new generation then replaces that mirror under the same name.
"""

import json
from dataclasses import dataclass, field, replace

from cdc_flight.core.actions.action_types import Refused
from cdc_flight.core.backfill import intents
from cdc_flight.core.backfill import lifecycle_commands as lc
from cdc_flight.core.errors import PreflightError
from cdc_flight.core.log.ingest_common import append_refusal
from cdc_flight.core.log.ingest_log import LeaseBusy
from cdc_flight.core.log.ingest_log import leased as _leased
from cdc_flight.core.ops.releases import release_status
from cdc_flight.core.runtime.config import quoted, table_name

# remove_table's refusal while the table's backfill generation is active.
ACTIVE_GENERATION = "a backfill generation is active; abandon it first"


@dataclass(frozen=True)
class MembershipResult:
    status: str  # added, adopted, reactivated, relabelled, removed, already, busy, refused,
    # would (a dry run)
    table: str
    detail: str = ""
    next_steps: list = field(default_factory=list)
    observed: dict = field(default_factory=dict)  # the decision's reads: for previews


def _row(log, relation_id=None, name=None):
    for row in log.registry():
        if relation_id is not None and row["relation_id"] == relation_id:
            return row
    if name is None:
        return None
    rows = [
        r
        for r in log.registry()
        if f"{r['schema_name']}.{r['table_name']}" == name and r["held_reason"] != "unmanaged"
    ]
    rows.sort(key=lambda r: r["held_reason"] == "removed")
    return rows[0] if rows else None


def _fence_apply(apply, relation_id, run_id, detail):
    """Take the table's apply lease (if it has a mirror) and bump its guard, so a
    running apply of it can't write again. Returns the token, or None."""
    current = apply.state(relation_id)
    if current is None:
        return None
    token = apply.acquire(relation_id, run_id, token=current["token"])
    with apply.transaction():
        apply.guard(relation_id, token)
        apply.execute(
            "UPDATE {m}apply_state SET detail=? WHERE relation_id=? AND token=?",
            [detail, relation_id, token],
        )
    return token


def _release_pins(log, relation_ids):
    """Inside the caller's cdc_internal transaction: the retention guard (which a
    generation's pin registration also takes), then every pin of these relations."""
    log.execute("UPDATE {s}retention SET guard=uuid()::VARCHAR WHERE id=1")
    lc.statement(
        log,
        "pin_release",
        "pin_delete",
        "DELETE FROM {s}retention_pins WHERE relation_id IN (SELECT unnest(?::UINTEGER[]))",
        [relation_ids],
    )


def _brief(row):
    return None if row is None else dict(relation_id=row["relation_id"], held=row["held_reason"])


def _refusal(table, observed):
    def refused(exc):
        return MembershipResult("refused", table, str(exc), [], observed)

    return refused


def _unit_observation(log, table):
    if getattr(log, "format_version", None) != 2:
        raise Refused("membership requires a format-2 store")
    position = log.unit_position()
    spool = getattr(log, "_spool", None)
    if position["partial"] or (spool is not None and (spool.active or spool.frame_count)):
        return position, MembershipResult(
            "drain_required",
            table,
            "drain the open unit before changing membership",
            observed=dict(unit_position=position),
        )
    return position, None


def _require_boundary(log):
    from cdc_flight.core.log.ingest_log import SourceMismatch

    try:
        log.require_unit_boundary()
    except SourceMismatch as exc:
        raise Refused(str(exc)) from exc


def remove_table(
    log, apply, table, *, force=False, dry_run=False, check=None, consume=None, wait=0
):
    """`check(observed)` (read-only) runs before the apply fence and `consume(observed)`
    inside the registry transaction, right after its guard; either may raise Refused.
    A dry run reads only: no lease, no write."""

    def action(run_id):
        position, drain = _unit_observation(log, table)
        if drain is not None:
            return drain
        row = _row(log, name=table)
        if row is None:
            return MembershipResult("refused", table, "not registered for this source")
        relation_id = row["relation_id"]
        if row["held_reason"] == "removed":
            return MembershipResult("already", table, "removed")
        if row["held_reason"] is None and not force:
            return MembershipResult(
                "refused",
                table,
                "the table still exists and is captured; use --force to remove it anyway",
            )
        if apply.active_generation(relation_id):
            return MembershipResult("refused", table, ACTIVE_GENERATION)
        observed = dict(row=_brief(row), active_generation=None)
        if position is not None:
            observed["unit_position"] = position
        if dry_run:
            what = "stop capturing it and release its pins; the mirror table is kept"
            return MembershipResult("would", table, f"remove {table}: {what}", [], observed)
        try:
            if check is not None:
                check(observed)  # before the fence: a stale click writes nothing
        except Refused as exc:
            return _refusal(table, observed)(exc)
        try:
            token = _fence_apply(apply, relation_id, run_id, "source table removed")
        except LeaseBusy:
            return MembershipResult("busy", table, "an apply run holds this table; retry")
        try:
            with log.transaction():
                log.guard()
                _require_boundary(log)
                if consume is not None:
                    consume(observed)
                _release_pins(log, [relation_id])
                _drop_intents(log, [relation_id], "removed")
                log.execute(
                    "UPDATE {s}tables SET held_reason='removed',held_detail=?,"
                    "held_since=coalesce(held_since,current_timestamp),"
                    "held_checked_at=current_timestamp WHERE relation_id=?",
                    [f"removed by remove-table ({row['held_reason'] or 'present'})", relation_id],
                )
        except Refused as exc:
            return _refusal(table, observed)(exc)
        finally:
            if token is not None:
                apply.release(relation_id, token)
        return MembershipResult(
            "removed",
            table,
            "its retention pins are released; the mirror table is kept",
            (
                [
                    f"remove {table} from CDC_TABLES on every Flight that sets it (a stale "
                    "entry is ignored and reported)"
                ]
                if log.config.tables
                else []
            )
            + ["drop the mirror table when no one needs it"]
            + (
                [
                    f"ask the DBA to remove {table} from the publication{on_primary(log)} (it stays logged)"
                ]
                if force
                else []
            ),
            observed,
        )

    if dry_run:
        return action(None)
    return _leased(log, action, wait) or MembershipResult("busy", table, "ingest holds the lease")


MODES = ("keyed", "append")


def _start_step(table):
    return f'use the "Start from log" action for {table} (rows already in the table aren\'t copied)'


def add_table(
    log,
    apply,
    pg,
    publication,
    table,
    *,
    mode="keyed",
    ignore_deletes=False,
    dry_run=False,
    check=None,
    consume=None,
    wait=0,
    exclude=(),
    intent=None,
    adapter,
):
    """As remove_table: `check` before any write (the relabel's mirror rename included),
    `consume` inside the registry transaction. PostgreSQL is only read.

    `exclude`: column names excluded from the start (the "Enable" action's CDC_EXCLUDE):
    set with the registration, so no value of them is ever captured (exclusion.py).

    `mode="append"`: insert-only capture of a keyless table (`ignore_deletes` only
    there): registered with no key, never backfilled; its mirror starts from the log
    (table-action start-from-log).

    `intent`: (operation_id, actor) of an approval that promised a keyed table its first
    copy; recorded with the registration once the source's Flights know intents
    (backfill.intents). Checked in the order the owner fixes things
    (_append_refusal), the version stamps last."""
    schema, name = table_name(table)
    if mode not in MODES:
        return MembershipResult("refused", table, f"mode must be one of {', '.join(MODES)}")
    if ignore_deletes and mode != "append":
        return MembershipResult("refused", table, "ignore_deletes is only for append mode")
    if table == log.config.heartbeat:
        # Published, but managed separately: never a captured or applied table.
        return MembershipResult("refused", table, "the heartbeat table is not a captured table")

    def action(run_id):
        position, drain = _unit_observation(log, table)
        if drain is not None:
            return drain
        found = adapter.resolve(pg, schema, name)
        if found is None:
            return MembershipResult("refused", table, "no such table in PostgreSQL")
        if mode == "append":
            return _add_append(
                log,
                run_id,
                position,
                pg,
                publication,
                table,
                found,
                ignore_deletes,
                dry_run=dry_run,
                check=check,
                consume=consume,
                adapter=adapter,
            )
        try:
            from cdc_flight.core.ops.releases import identity_default_from

            info = adapter.validate_table(
                pg, table, found, identity_default=identity_default_from(log.execute)
            )
        except PreflightError as exc:
            return MembershipResult("refused", table, str(exc))
        relation_id = info["oid"]
        exclusion = None
        if exclude:
            from cdc_flight.core.apply import exclusion as ex

            live, relnatts = exclusion_catalog(pg, relation_id, adapter=adapter)
            why = ex.refusal(table, exclude, live, info["keys"], log.config.heartbeat)
            if why:
                return MembershipResult("refused", table, why)
            exclusion = ex.configured(frozenset(exclude), live, relnatts)
        published = adapter.captured(pg, publication, relation_id)
        if not published:
            return MembershipResult(
                "refused",
                table,
                adapter.capture_add_remedy(publication, table, where=on_primary(log)),
            )
        row = _row(log, relation_id=relation_id)
        current = row["held_reason"] if row else None
        # Another OID holding this name (a drop/recreate): retire it for this one.
        holder = _row(log, name=table)
        # Both registry rows decide the branch, so a preview covers both.
        by_oid = _brief(row)
        if row is not None:
            by_oid["key_version"], row_mode, registered = log.execute(
                "SELECT key_version,capture_mode,key_columns FROM {s}tables WHERE relation_id=?",
                [relation_id],
            ).fetchone()
            # A row a later release registered for keyless (append) capture: re-adding,
            # relabelling or re-keying it here would treat it as keyed. Removing it stays
            # possible (remove_table is key-agnostic). An unmanaged row may have no key
            # (a keyless publication member) and is added once it has one, as before.
            if row_mode is not None:
                return MembershipResult(
                    "refused", table, append_refusal(table, row_mode, registered)
                )
        observed = dict(oid=relation_id, published=True, by_oid=by_oid, holder=_brief(holder))
        if position is not None:
            observed["unit_position"] = position
        refused = _refusal(table, observed)
        if row and current is None and (row["schema_name"], row["table_name"]) == (schema, name):
            return MembershipResult("already", table, "captured", [], observed)
        if row and current == "renamed":
            if dry_run:
                return MembershipResult(
                    "would",
                    table,
                    f"relabel {row['schema_name']}.{row['table_name']} as {table}",
                    [],
                    observed,
                )
            try:
                if check is not None:
                    check(observed)  # before the mirror rename
                claim = consume and (lambda: consume(observed))
                result = _relabel(log, apply, run_id, row, schema, name, claim)
                return replace(result, observed=observed)
            except Refused as exc:
                return refused(exc)
        keys = json.dumps(info["keys"])
        retire = (
            holder["relation_id"]
            if holder
            and holder["relation_id"] != relation_id
            and holder["held_reason"] in ("dropped", "replaced", "unpublished", "removed")
            else None
        )
        if holder and holder["relation_id"] != relation_id and retire is None:
            return MembershipResult(
                "refused",
                table,
                "another registered table is captured under this name",
                [],
                observed,
            )
        if dry_run:
            kind = (
                "register" if row is None else "adopt" if current == "unmanaged" else "re-activate"
            )
            also = "; retire the dropped table that has this name" if retire else ""
            if exclusion is not None:
                from cdc_flight.core.apply.exclusion import enable_text, levels

                # Below the release level with nothing active, ingest still captures them.
                active, ready = levels(log.execute)
                also += "; " + enable_text(exclusion.names, waiting=not active and not ready)
            return MembershipResult(
                "would", table, f"{kind} {table}{also}, then start its backfill", [], observed
            )
        try:
            if check is not None:
                check(observed)
            if exclusion is not None:
                from cdc_flight.core.apply.exclusion import ensure_objects

                with log.transaction():
                    ensure_objects(log.execute)  # add-only DDL, before the guarded write
            record = intent is not None and intents.ready(log.execute)
            if record:
                with log.transaction():
                    intents.ensure(log.execute)
            with log.transaction():
                log.guard()
                _require_boundary(log)
                if consume is not None:
                    consume(observed)
                _add(log, relation_id, schema, name, keys, row, current, retire)
                if record:
                    intents.record(log.execute, intent[0], relation_id, intent[1])
                if exclusion is not None:  # with the registration: before any capture
                    log.execute(
                        "UPDATE {s}tables SET excluded_columns=?,exclusion_baseline=?,"
                        "exclusion_widened=false WHERE relation_id=?",
                        [exclusion.to_json(), exclusion.baseline.to_json(), relation_id],
                    )
        except Refused as exc:
            return refused(exc)
        status = "added" if row is None else "adopted" if current == "unmanaged" else "reactivated"
        return MembershipResult(
            status,
            table,
            "registered" + ("; retired the dropped table that had this name" if retire else ""),
            [f"run backfill for {table} (its mirror is built by a generation)"]
            + (
                [f"add {table} to CDC_TABLES on every Flight that sets it"]
                if log.config.tables
                else []
            ),
            observed,
        )

    if dry_run:
        return action(None)
    return _leased(log, action, wait) or MembershipResult("busy", table, "ingest holds the lease")


def on_primary(log):
    """Replica capture: on a standby source the publication is the primary's."""
    return " on the primary" if log.config.heartbeat_writer == "external" else ""


def _append_refusal(log, pg, publication, table, found, *, adapter):
    """add-table in append mode: the first check that fails, in the order the owner fixes
    them. The source's checks are the adapter's (append_add_refusal: the key, read live, since
    the registry's catalog_key is '[]' for an unmanaged row and stale for a removed one), then
    the registry's here. Every check passing still refuses here."""
    oid = found[0]
    refusal = adapter.append_add_refusal(pg, publication, table, found, where=on_primary(log))
    if refusal:
        return refusal
    row = _row(log, relation_id=oid)
    if row is not None and row["held_reason"] not in ("unmanaged", "removed"):
        reason = row["held_reason"]
        return (
            f"{table} is registered ({'captured keyed' if reason is None else 'held: ' + reason}): "
            "remove it, then add it in append mode"
        )
    holder = _row(log, name=table)
    if holder and holder["relation_id"] != oid and holder["held_reason"] != "removed":
        return (
            "another registered table is captured under this name: use the "
            f'"Remove" action on {table}, then add this one in append mode (ask the agent)'
        )
    status = release_status(log.execute)
    waiting = [c for c, s in status.items() if s == "missing"]
    if waiting:
        listed = ", ".join(f"{c}: {s}" for c, s in status.items())
        return (
            "append mode needs every Flight that runs a keyed path on this release or later "
            f"({listed}). Run each missing one once in its Flight, or, if this source has "
            "no such Flight, declare it: cdc-flight-tables releases --not-deployed <command>"
        )
    return None


def _add_append(
    log,
    run_id,
    position,
    pg,
    publication,
    table,
    found,
    ignore_deletes,
    *,
    dry_run,
    check,
    consume,
    adapter,
):
    """add-table in append mode, after the drain check: refusals (_append_refusal), then
    one guarded registry write. Nothing is backfilled: the next step is start-from-log."""
    schema, name = table_name(table)
    oid = found[0]
    row = _row(log, relation_id=oid)
    if row is not None and row["held_reason"] is None and row.get("capture_mode") == "append":
        return MembershipResult("already", table, "captured insert-only", [_start_step(table)])
    observed = dict(
        oid=oid, published=True, by_oid=_brief(row), holder=_brief(_row(log, name=table))
    )
    if position is not None:
        observed["unit_position"] = position
    refusal = _append_refusal(log, pg, publication, table, found, adapter=adapter)
    if refusal:
        return MembershipResult("refused", table, refusal, [], observed)
    current = row["held_reason"] if row else None
    kind = "register" if row is None else "adopt" if current == "unmanaged" else "re-activate"
    if dry_run:
        return MembershipResult(
            "would",
            table,
            f"{kind} {table} for insert-only capture"
            + (", skipping DELETEs" if ignore_deletes else "")
            + ", then start it from the log",
            [],
            observed,
        )
    try:
        if check is not None:
            check(observed)
        with log.transaction():
            log.guard()
            _require_boundary(log)
            if consume is not None:
                consume(observed)
            log.activate_member(
                oid, schema, name, "[]", current, append=True, ignore_deletes=ignore_deletes
            )
            _drop_intents(log, [oid], "added again")
            # A removed same-name table: retired for this one, as a keyed add does.
            log.execute(
                "UPDATE {s}tables SET retired_by=? WHERE schema_name=? AND table_name=? "
                "AND relation_id<>? AND held_reason='removed' AND retired_by IS NULL",
                [oid, schema, name, oid],
            )
    except Refused as exc:
        return MembershipResult("refused", table, str(exc), [], observed)
    status = "added" if row is None else "adopted" if current == "unmanaged" else "reactivated"
    return MembershipResult(
        status,
        table,
        "registered for insert-only capture" + (" (DELETEs skipped)" if ignore_deletes else ""),
        [_start_step(table)]
        + (
            [f"add {table} to CDC_TABLES on every Flight that sets it"] if log.config.tables else []
        ),
        observed,
    )


def _drop_intents(log, relation_ids, reason):
    """A remove or an add ends what was approved for the relation before it (backfill.intents)."""
    if not intents.exists(log.execute, log.config.database, log.config.source_id):
        return
    for relation_id in relation_ids:
        if relation_id is not None:
            intents.obsolete(log.execute, relation_id, reason, "membership")


def _add(log, relation_id, schema, name, keys, row, current, retire):
    """add-table's registry writes, inside its guarded transaction."""
    _drop_intents(log, [relation_id, retire], "added again")
    if retire is not None:
        _release_pins(log, [retire])
        log.execute(
            "UPDATE {s}tables SET held_reason='removed',retired_by=?,"
            "held_detail='retired by add-table for a new table of the same name',"
            "held_checked_at=current_timestamp WHERE relation_id=?",
            [relation_id, retire],
        )
    log.activate_member(relation_id, schema, name, keys, current)


# follow-rename (schema_policy's table_renames): apply, finding a table held `renamed`, starts
# this Flight with the table's relation id; each precondition is re-read here, live, and any
# mismatch refuses and leaves the hold. Its audit row's actor is the run that started it (the
# apply Flight's, action_base.whois), as for any Flight another starts.
FOLLOW_NOT_RENAMED = "{table} isn't held as renamed: there's no rename to follow"
FOLLOW_MOVED_ON = (
    "{table}'s source table no longer has the name its hold gives (renamed again, or a hold "
    "from an older release): it stays held as renamed"
)
FOLLOW_APPEND = "{table} is insert-only: its renames aren't followed, so it stays held as renamed"
FOLLOW_GATE = (
    "{table} stays held as renamed: renames are followed once every Flight runs a release that "
    "follows schema changes"
)
FOLLOW_HOLD = "{table}'s table renames are hold: it stays held as renamed"
# The History row of a followed rename (cdc_ops.schema_changes; approved by the user).
RELABELLED_DETAIL = "source table renamed from {old!r} to {new!r}"
RELABELLED_EFFECT = "the replica table was renamed to match. No resync needed."


def follow_rename(log, apply, pg, relation_id, *, adapter, wait=0):
    """Follow a same-schema rename onto a free name: the existing relabel (_relabel: the mirror
    under the apply lease, then the registry under the ingest lease at a unit boundary), once
    every precondition holds. Each is re-read here, never taken from the caller:
    - the registry row is held `renamed`, keyed, with exactly preflight's hold text for the
      OID's live name (adapter.relation_name), so a second rename or an older preflight's
      text refuses;
    - every log reader runs SCHEMA_FOLLOW (releases.schema_follow_ready);
    - the table's effective table_renames is follow (its own setting, else the baked default).
    _relabel itself refuses another schema and a name the mirror already holds. A refusal
    changes nothing: the table stays held, and the next apply run decides again."""
    from cdc_flight.core.adapter import renamed_detail
    from cdc_flight.core.apply import schema_policy
    from cdc_flight.core.ops.releases import schema_follow_ready

    row = _row(log, relation_id=relation_id)
    if row is None or row["held_reason"] != "renamed":
        table = f"{row['schema_name']}.{row['table_name']}" if row else str(relation_id)
        return MembershipResult("refused", table, FOLLOW_NOT_RENAMED.format(table=table))
    table = f"{row['schema_name']}.{row['table_name']}"
    if row["capture_mode"] is not None:
        return MembershipResult("refused", table, FOLLOW_APPEND.format(table=table))
    (detail,) = log.execute(
        "SELECT held_detail FROM {s}tables WHERE relation_id=?", [relation_id]
    ).fetchone()
    found = adapter.relation_name(pg, relation_id)  # [(schema, name)], or [] once it's gone
    live = tuple(found[0]) if found else None
    if live is None or detail != renamed_detail(*live):
        return MembershipResult("refused", table, FOLLOW_MOVED_ON.format(table=table))
    rows = log.execute("SELECT command,keyless_guard,not_deployed_by FROM {s}releases").fetchall()
    if not schema_follow_ready([{"c": c, "g": g, "n": n} for c, g, n in rows]):
        return MembershipResult("refused", table, FOLLOW_GATE.format(table=table))
    current = apply.state(relation_id)
    own = current.get(schema_policy.TABLE_RENAMES) if current else None
    if schema_policy.effective(schema_policy.TABLE_RENAMES, own) != "follow":
        return MembershipResult("refused", table, FOLLOW_HOLD.format(table=table))

    def action(run_id):
        result = _relabel(log, apply, run_id, row, live[0], live[1])
        return replace(result, observed=dict(old=table, new=f"{live[0]}.{live[1]}"))

    return _leased(log, action, wait) or MembershipResult("busy", table, "ingest holds the lease")


def _relabel(log, apply, run_id, row, schema, name, consume=None):
    """A renamed table, same OID: rename its mirror state and table, then the registry.
    Each step is idempotent, so a retry after a crash between them finishes the rest."""
    relation_id = row["relation_id"]
    old = f"{row['schema_name']}.{row['table_name']}"
    new = f"{schema}.{name}"
    if schema != row["schema_name"]:
        return MembershipResult(
            "refused",
            new,
            f"{old} moved to another schema; a mirror can't follow that: use the "
            f'"Remove" action on {old}, then the "Enable" action on {new} (a backfill '
            "rebuilds it)",
        )
    current = apply.state(relation_id)
    if current is not None:
        target = f"{apply.mirror}.{quoted(schema)}.{quoted(name)}"
        if current["target"] != target:
            taken = apply.con.execute(
                "SELECT count(*) FROM duckdb_tables() WHERE database_name=? AND schema_name=? "
                "AND table_name=?",
                [apply.config.mirror_database, schema, name],
            ).fetchone()[0]
            if taken:
                return MembershipResult(
                    "refused", new, f"{target} already exists in the mirror database"
                )
            try:
                token = apply.acquire(relation_id, run_id, token=current["token"])
            except LeaseBusy:
                return MembershipResult("busy", new, "an apply run holds this table; retry")
            try:
                with apply.transaction():
                    apply.guard(relation_id, token)
                    apply.con.execute(f"ALTER TABLE {current['target']} RENAME TO {quoted(name)}")
                    apply.execute(
                        "UPDATE {m}apply_state SET schema_name=?,table_name=?,detail=NULL "
                        "WHERE relation_id=? AND token=?",
                        [schema, name, relation_id, token],
                    )
            finally:
                apply.release(relation_id, token)
    with log.transaction():
        log.guard()
        _require_boundary(log)
        if consume is not None:
            consume()  # the caller's preview claim, bound to its observation
        log.execute(
            "UPDATE {s}tables SET schema_name=?,table_name=?,former_name=?,held_reason=NULL,"
            "held_detail=NULL,held_since=NULL,held_checked_at=NULL WHERE relation_id=?",
            [schema, name, old, relation_id],
        )
    return MembershipResult(
        "relabelled",
        new,
        f"renamed from {old}: the mirror keeps its data and resumes from its checkpoint",
        (
            [f"replace {old} with {new} in CDC_TABLES on every Flight that sets it"]
            if log.config.tables
            else []
        ),
    )


def exclusion_catalog(pg, relation_id, *, adapter):
    """The source table's live columns (pgoutput's set), [(attnum, name, type OID)] in
    attnum order, and relnatts: what a configured list's baseline records."""
    rows = adapter.live_columns(pg, relation_id)
    live = [(int(a), n, int(t)) for a, n, t, _ in rows if a is not None]
    return live, int(rows[0][3]) if rows else 0


# The "Change excluded columns" action (exclusion.py; dev-docs/apply.md, excluded columns) --


def exclude_columns(
    log,
    apply,
    pg,
    table,
    names,
    *,
    confirm=None,
    dry_run=False,
    check=None,
    consume=None,
    wait=0,
    adapter,
):
    """Set a table's excluded columns in the registry, under the ingest lease at a unit
    boundary (ingest activates a list only at a unit start). The baseline is the source's
    live columns now, so ingest's strict check starts from them. A dry run previews it with
    the confirmation the real run needs. Removing a name, or confirming the list after an
    unverified widening (which this clears), needs a resync: the result says so, and the
    Flight starts it (status excluded_resync)."""
    from cdc_flight.core.apply import exclusion as ex

    after = frozenset(names)

    def action(run_id):
        position, drain = _unit_observation(log, table)
        if drain is not None:
            return drain
        rows = [
            r
            for r in log.registry()
            if f"{r['schema_name']}.{r['table_name']}" == table and r["held_reason"] != "removed"
        ]
        rows.sort(key=lambda r: r["held_reason"] == "unmanaged")
        if not rows:
            return MembershipResult(
                "refused", table, f"{table} is not registered; run preflight and ingest first"
            )
        row = rows[0]
        relation_id = row["relation_id"]
        if adapter.resolve(pg, *table_name(table)) is None:
            return MembershipResult("refused", table, "no such table in PostgreSQL")
        live, relnatts = exclusion_catalog(pg, relation_id, adapter=adapter)
        (catalog,) = log.execute(
            "SELECT coalesce(catalog_key,key_columns) FROM {s}tables WHERE relation_id=?",
            [relation_id],
        ).fetchone()
        keys = tuple(json.loads(catalog or "[]"))
        listed = row.get("excluded_columns")
        before = frozenset(json.loads(listed)["names"]) if listed else frozenset()
        widened = bool(row.get("exclusion_widened"))
        current = apply.state(relation_id)
        resync = current is not None and bool(before - after or widened)
        observed = dict(
            oid=relation_id,
            excluded=sorted(before),
            widened=widened,
            columns=[list(c) for c in live],
            unit_position=position,
            confirm=ex.confirmation(table, after),
            resync=resync,
        )
        why = ex.refusal(table, after, live, keys, log.config.heartbeat)
        if why:
            return MembershipResult("refused", table, why, [], observed)
        if after == before and not widened:
            return MembershipResult("already", table, ex.already(table, after), [], observed)
        if resync and apply.active_generation(relation_id):
            detail = "a backfill is already running for this table"
            return MembershipResult("refused", table, detail, [], observed)
        literal = observed["confirm"]
        if dry_run:
            active, ready = ex.levels(log.execute)
            (captured,) = log.execute(
                "SELECT count(*)>0 FROM {s}descriptors_v2 WHERE relation_id=?", [relation_id]
            ).fetchone()
            text = ex.preview(
                table,
                before,
                after,
                widened=widened,
                captured=bool(captured),
                one_way=not active,
                waiting=not active and not ready,
                unmanaged=row["held_reason"] == "unmanaged",
            )
            return MembershipResult("would", table, text, [f"type exactly: {literal}"], observed)
        if confirm != literal:
            return MembershipResult("refused", table, f"type exactly: {literal}", [], observed)
        state = ex.configured(after, live, relnatts)
        try:
            if check is not None:
                check(observed)
            with log.transaction():
                ex.ensure_objects(log.execute)  # add-only DDL, before the guarded write
            with log.transaction():
                log.guard()
                _require_boundary(log)
                if consume is not None:
                    consume(observed)
                # The compare-and-set compares the stored JSON text, which is stable
                # (Exclusion.to_json sorts its keys and names).
                (count,) = log.execute(
                    "UPDATE {s}tables SET excluded_columns=?,exclusion_baseline=?,"
                    "exclusion_widened=false WHERE relation_id=? AND "
                    "coalesce(excluded_columns,'')=coalesce(?,'') AND "
                    "coalesce(exclusion_widened,false)=?",
                    [state.to_json(), state.baseline.to_json(), relation_id, listed, widened],
                ).fetchone()
                if count != 1:
                    raise Refused(
                        "the table's excluded columns changed since they were read; run a new "
                        "dry run"
                    )
        except Refused as exc:
            return MembershipResult("refused", table, str(exc), [], observed)
        log.forget()
        status = "excluded_resync" if resync else "excluded"
        return MembershipResult(status, table, ex.done(table, after, resync), [], observed)

    if dry_run:
        return action(None)
    return _leased(log, action, wait) or MembershipResult("busy", table, "ingest holds the lease")

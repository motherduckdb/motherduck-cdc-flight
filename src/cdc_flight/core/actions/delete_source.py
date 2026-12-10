"""Delete a source: stop capturing it, for good.

The source moves `deleting` -> `deleted` (`{s}source.lifecycle`). From the first step on,
every Flight refuses it: new code reads `lifecycle`, and builds from before `lifecycle`
are fenced by `slot_name = 'deleted:<source_id>'`, which their identifier check rejects
before any PostgreSQL I/O. The real slot name moves to `deleted_slot_name`.

Only what this code created is dropped: the slot, publication and heartbeat whose
`created_*` flag is set (preflight with create_objects, or a recover's new slot), plus any
pending `<slot>_e<n>` slot an interrupted recover left. A source registered before these flags
(flags NULL) drops nothing: the result prints the DDL for the DBA. Objects this role can't
drop (no REPLICATION for a slot, not the owner of the publication or the heartbeat) also
go to the DBA list, found by the dry run. A slot an earlier recover replaced
and couldn't drop is this source's too: a recover's `<slot>_e<n>` slot is
dropped like a pending one; any other (the first slot, whose ownership the recover's flag
overwrote, or one with a reader attached) goes to the DBA list. The mirrors, the change
log and the registry are kept. A deleted source id is final.

Order: lease (waited), read-only observe, then one guarded transaction: the caller's
claim (an action Flight's preview), `deleting` and the tombstone. Then the drops, each
idempotent; a reader still attached to the slot is `waiting` (the state stays
`deleting`, and every Flight is already refused, so it stops). Then `deleted`. A re-run of
a `deleting` source continues from the drops.
"""

import re
from dataclasses import dataclass, field

from cdc_flight.core.backfill import lifecycle_commands as lc
from cdc_flight.core.backfill.lifecycle_spec import check as check_lifecycle
from cdc_flight.core.backfill.lifecycle_spec import command as spec_command
from cdc_flight.core.backfill.lifecycle_spec import lifecycle as lifecycle_of
from cdc_flight.core.backfill.lifecycle_spec import lifecycle_sql
from cdc_flight.core.log.ingest_log import leased
from cdc_flight.core.runtime.config import table_name

# v0.4.0's name here (tests/test_v040_names.py): a literal copy of capture_objects' statement,
# pinned equal by tests/test_delete_source.py, so core imports no PostgreSQL module (D2 step 4d).
CAN_REPLICATE = (
    "SELECT r.rolreplication OR r.rolsuper OR EXISTS (SELECT 1 FROM pg_roles g "
    "WHERE g.rolname='rds_replication' AND pg_has_role(r.oid,g.oid,'USAGE')) "
    "FROM pg_roles r WHERE r.rolname=current_user"
)

TOMBSTONE = "deleted:{}"
# The heartbeat's drop (one rule for delete-source's own drop, its DBA line and setup's
# discard): one DO block, so one transaction. Under a short lock_timeout it takes the table's
# ACCESS EXCLUSIVE lock (a timeout keeps it: busy), deletes this source's marker rows, and drops
# the table only if no publication other than this source's includes it (pg_publication_tables,
# so FOR ALL TABLES and TABLES IN SCHEMA count) and no rows remain but backfill's
# (`backfill:<relation oid>`, which carry no source). A missing table is no error. It reports
# its outcome as a NOTICE: HEARTBEAT_NOTICE + dropped | kept: in use | kept: busy.
HEARTBEAT_NOTICE = "md_cdc heartbeat "
HEARTBEAT_LOCK_TIMEOUT = "5s"
HEARTBEAT_DBA = (
    "DO $$ BEGIN IF to_regclass('{table}') IS NOT NULL THEN "
    "PERFORM set_config('lock_timeout', '{timeout}', true); "
    "BEGIN LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE; "
    "EXCEPTION WHEN lock_not_available THEN RAISE NOTICE '{notice}kept: busy'; RETURN; END; "
    "DELETE FROM {table} WHERE id IN ({mine}); "
    "IF NOT EXISTS (SELECT 1 FROM pg_publication_tables WHERE schemaname = '{schema}' "
    "AND tablename = '{name}'{other}) AND NOT EXISTS (SELECT 1 FROM {table} "
    "WHERE id NOT LIKE 'backfill:%') THEN DROP TABLE {table}; RAISE NOTICE '{notice}dropped'; "
    "ELSE RAISE NOTICE '{notice}kept: in use'; END IF; END IF; END $$;"
)


def _marker_list(source_id):
    return ", ".join(f"'{i}'" for i in (source_id, f"external:{source_id}"))


def heartbeat_dba_line(heartbeat, source_id, publication=None):
    """The DBA's statement for a source's heartbeat table (one shared rule, used by delete-source
    and setup's discard): delete this source's marker rows, then drop the table only if no
    publication (other than `publication`, when given) includes it and no rows remain other than
    backfill's. One DO block, under the table's lock; a missing table is no error. `heartbeat`
    is `schema.table` (identifiers checked by the caller's config)."""
    schema, name = table_name(heartbeat)
    other = f" AND pubname <> '{publication}'" if publication else ""
    return HEARTBEAT_DBA.format(
        table=f'"{schema}"."{name}"', schema=schema, name=name, mine=_marker_list(source_id),
        other=other, timeout=HEARTBEAT_LOCK_TIMEOUT, notice=HEARTBEAT_NOTICE,
    )  # fmt: skip


@dataclass(frozen=True)
class DeleteResult:
    status: str  # deleted, already, waiting
    lifecycle: str | None
    dropped: list = field(default_factory=list)
    dba: list = field(default_factory=list)  # DDL for objects this code may not drop
    detail: str = ""
    retained_bytes: int | None = None


def source_row(log):
    """(epoch, real slot, lifecycle, created flags, previous slots) of the registered
    source. The previous slots are those the recovers replaced."""
    row = log.execute(
        "SELECT epoch,coalesce(deleted_slot_name,slot_name,json_extract_string(binding,'$.slot')),"
        "lifecycle,created_slot,created_publication,created_heartbeat,"
        "(SELECT list(DISTINCT e.previous_slot_name) FROM {s}source_epochs e "
        "WHERE e.reason='slot_lost' AND e.previous_slot_name IS NOT NULL) "
        "FROM {s}source WHERE id=1"
    ).fetchone()
    if row is None:
        raise RuntimeError("source is not registered")
    epoch, slot, lifecycle, *flags, previous = row
    created = dict(zip(("slot", "publication", "heartbeat"), (bool(f) for f in flags)))
    return epoch, slot, lifecycle, created, sorted(previous or ())


# Whether this role may drop a replication slot: the REPLICATION attribute, a superuser,
# or (Amazon RDS) holding rds_replication's privileges (USAGE: membership that inherits;
# a NOINHERIT member doesn't count), where every login role's rolreplication is false. The
# role is matched by oid, so a server without rds_replication reads false. Under-claiming
# only leaves the slot to the DBA; over-claiming would fail the drop.
def _recover_slot(name, base):
    """A recover's `<base>_e<n>` name, exactly (never `<base>2` or `<base>_e7x`)."""
    return re.fullmatch(re.escape(base) + r"_e[0-9]+", name) is not None


def observe(pg, config, epoch, slot, lifecycle, created, previous=(), *, adapter):
    """Read only: what a delete would drop and what it would leave for the DBA. The
    decision fields an action Flight's preview hashes (no retained-WAL bytes: they move).
    `retained_bytes` sums this source's present slots."""
    found = adapter.capture_objects(pg, config)
    database, replication, slots = found["database"], found["can_replicate"], found["slots"]
    publication, heartbeat = found["publication"], found["heartbeat"]
    current = slots.get(slot)

    def droppable(name):  # pgoutput, this database, no reader attached
        plugin, db, active, _ = slots[name]
        return plugin == "pgoutput" and db == database and not active

    pending = sorted(
        name
        for name in slots
        if name != slot and _recover_slot(name, config.slot) and droppable(name)
    )
    # Recovers' previous slots still present and not already pending go to the DBA.
    leftovers = sorted(n for n in set(previous) if n in slots and n != slot and n not in pending)
    drop, dba = [], []

    def decide(kind, name, present, ours, can, ddl):
        if not present:
            return
        (drop if ours and can else dba).append(dict(kind=kind, name=name) if ours and can else ddl)

    decide(
        "slot",
        slot,
        current is not None,
        created["slot"]
        and current is not None
        and current[0] == "pgoutput"
        and current[1] == database,
        replication,
        f"SELECT pg_drop_replication_slot('{slot}');",
    )
    for name in pending:  # only an interrupted recover makes these: ours
        decide("slot", name, True, True, replication, f"SELECT pg_drop_replication_slot('{name}');")
    for name in leftovers:
        decide("slot", name, True, False, False, f"SELECT pg_drop_replication_slot('{name}');")
    decide(
        "publication",
        config.publication,
        bool(publication),
        created["publication"],
        bool(publication and publication[0][0]),
        f'DROP PUBLICATION "{config.publication}";',
    )
    schema, name = table_name(config.heartbeat)
    shared = found.get("heartbeat_shared") or {}
    heartbeat_outcome = None
    if heartbeat:
        # The dry run states the outcome (the drop repeats these checks under the lock).
        others, rows = shared.get("publications") or [], shared.get("rows")
        if others:
            heartbeat_outcome = "would keep: in publication " + ", ".join(others)
        elif rows != 0:
            heartbeat_outcome = "would keep: " + (
                "other sources' rows" if rows else "rows unreadable"
            )
        else:
            heartbeat_outcome = "would drop"
        item = dict(kind="heartbeat", name=config.heartbeat, source_id=config.source_id,
                    publication=config.publication)  # fmt: skip
        if created["heartbeat"] and bool(heartbeat[0][0]):
            # Preflight created it and this role owns it: the shared rule runs here.
            drop.append(item)
        else:
            # The DBA gets the same guarded block: it drops only if nothing else uses the table.
            dba.append(heartbeat_dba_line(config.heartbeat, config.source_id, config.publication))
    if config.heartbeat_writer == "external":
        # A standby source: it owns only its slot on the standby. The heartbeat
        # job, publication and table are the DBA's, on the primary; never assumed ours.
        job = f"md_cdc_heartbeat_{config.source_id}"
        primary = [d for d in dba if not d.startswith("SELECT pg_drop_replication_slot")]
        dba = [d for d in dba if d not in primary] + [
            f"on the primary: SELECT cron.unschedule('{job}'); (or stop the heartbeat job)",
            *(f"on the primary: {d}" for d in primary),
        ]
    return dict(
        epoch=epoch,
        lifecycle=lifecycle,
        slot=slot,
        slot_active=bool(current and current[2]),
        retained_bytes=_retained(slots, [slot, *pending, *leftovers]),
        drop=drop,
        dba=dba,
        heartbeat=heartbeat_outcome,  # None: no heartbeat table
    )


def _retained(slots, names):
    retained = [int(slots[n][3]) for n in names if n in slots and slots[n][3] is not None]
    return sum(retained) if retained else None


def preview_delete(config, log, *, adapter):
    """A dry run: read only, no lease."""
    epoch, slot, lifecycle, created, previous = source_row(log)
    pg = adapter.connect(config, purpose="plain")
    try:
        return observe(pg, config, epoch, slot, lifecycle, created, previous, adapter=adapter)
    finally:
        pg.close()


def delete_source(config, log, *, adapter, run_id, claim=None, wait=0, started_by=None):
    """Delete the source; see the module docstring. Returns a DeleteResult."""
    log.allow_lifecycle = True  # this Flight finishes its own `deleting`

    def action(_run):
        epoch, slot, lifecycle, created, previous = source_row(log)
        if lifecycle == "deleted":
            return DeleteResult("already", "deleted", detail="the source was deleted")
        pg = adapter.connect(config, purpose="plain")
        try:
            observed = observe(
                pg, config, epoch, slot, lifecycle, created, previous, adapter=adapter
            )
            if lifecycle is None:
                check_lifecycle("delete_start", lifecycle_of(lifecycle))
                with log.transaction():
                    log.guard()
                    if claim is not None:
                        claim(observed)
                    # The spec: registered -> deleting, under the lease (count 1).
                    lc.statement(
                        log,
                        "delete_start",
                        "lifecycle_update",
                        "UPDATE {s}source SET lifecycle='deleting',deleted_slot_name=?,"
                        "slot_name=?,deleted_run_id=?,deleted_started_by=? WHERE id=1 AND "
                        + lifecycle_sql(spec_command("delete_start").from_states),
                        [slot, TOMBSTONE.format(config.source_id), run_id, started_by],
                    )
                # The lease's guard compares the slot name it read: now the tombstone.
                log.slot_name = TOMBSTONE.format(config.source_id)
            if observed["slot_active"]:
                return DeleteResult(
                    "waiting",
                    "deleting",
                    dba=observed["dba"],
                    detail=f"an ingest reader is still attached to {slot}; it is refused from "
                    "now on, so run delete-source again to finish",
                    retained_bytes=observed["retained_bytes"],
                )
            dropped, dba = [], list(observed["dba"])
            for item in observed["drop"]:
                try:
                    outcome = adapter.drop_capture_object(pg, item)
                except Exception as exc:
                    if not adapter.faults.in_use(exc):
                        raise
                    return DeleteResult(
                        "waiting",
                        "deleting",
                        dropped,
                        observed["dba"],
                        f"{item['name']} is in use; run delete-source again to finish",
                        observed["retained_bytes"],
                    )
                dropped.append(item if outcome is None else dict(item, outcome=outcome))
                if item["kind"] == "heartbeat" and outcome == "kept: busy":
                    # The source is deleted below, so a re-run is `already`: the DBA gets the
                    # same guarded statement to run once the table is free.
                    dba.append(
                        heartbeat_dba_line(item["name"], item["source_id"], item["publication"])
                    )
            # The lifecycle now: deleting, written above or read at the start (a re-run).
            check_lifecycle("delete_finish", lifecycle_of(lifecycle or "deleting"))
            with log.transaction():
                log.guard()
                # The spec: deleting -> deleted, under the lease (count 1).
                lc.statement(
                    log,
                    "delete_finish",
                    "lifecycle_update",
                    "UPDATE {s}source SET lifecycle='deleted',deleted_at=current_timestamp "
                    "WHERE id=1 AND " + lifecycle_sql(spec_command("delete_finish").from_states),
                )
            return DeleteResult("deleted", "deleted", dropped, dba)
        finally:
            pg.close()

    result = leased(log, action, wait)
    if result is None:
        lifecycle = source_row(log)[2]
        return DeleteResult("waiting", lifecycle, detail="ingest holds the lease; retry")
    return result

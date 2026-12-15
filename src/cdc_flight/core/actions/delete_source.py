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
# The heartbeat users' marker for a partition or partitioned heartbeat (PostgreSQL's
# capture_objects.USERS emits it in place of a publication name; a test holds them equal).
PARTITIONED = "(partitioned)"
# The default role's line: its guarded drop is printed, last, when the
# source connects as cdc_<source>, whether setup or a person made it. Another role prints nothing:
# it may serve other sources.
ROLE_COMMENT = (
    "-- The database role {role} this source connected as (drop it once nothing else uses it)."
)
# A read replica source: the heartbeat job, the publication, the table and the role are on the
# primary. pg_cron jobs are per user, so the unschedule acts for the admin that scheduled it.
ON_PRIMARY = "on the primary: "
ON_PRIMARY_JOB = "on the primary, as the admin that scheduled the heartbeat job: "


def heartbeat_dba_line(heartbeat, source_id, publication=None, *, adapter):
    """The one shared rule for a source's heartbeat table, as the DBA's statement (used by
    delete-source and setup's discard; the source kind's adapter writes its SQL: PostgreSQL's
    capture_objects.heartbeat_statement)."""
    return adapter.heartbeat_statement(heartbeat, source_id, publication)


@dataclass(frozen=True)
class DeleteResult:
    status: str  # deleted, already, waiting
    lifecycle: str | None
    dropped: list = field(default_factory=list)
    dba: list = field(default_factory=list)  # DDL for objects this code may not drop
    detail: str = ""
    retained_bytes: int | None = None


# A source is registered when its store's `source` row exists: delete-source's boundary, and the
# Setup Flight's (discard is refused from then on, and "Delete source" is the exit).
REGISTERED = "SELECT count(*) FROM {s}source WHERE id=1"


def registered(execute):
    """Whether the store `execute` runs against ({s} its prefix) has its source row."""
    return bool(execute(REGISTERED).fetchone()[0])


def source_row(log):
    """(epoch, real slot, lifecycle, created flags, previous slots) of the registered
    source. The previous slots are those the recovers replaced."""
    if not registered(log.execute):
        raise RuntimeError("source is not registered")
    row = log.execute(
        "SELECT epoch,coalesce(deleted_slot_name,slot_name,json_extract_string(binding,'$.slot')),"
        "lifecycle,created_slot,created_publication,created_heartbeat,"
        "(SELECT list(DISTINCT e.previous_slot_name) FROM {s}source_epochs e "
        "WHERE e.reason='slot_lost' AND e.previous_slot_name IS NOT NULL) "
        "FROM {s}source WHERE id=1"
    ).fetchone()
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
        if PARTITIONED in others:  # a publication of an ancestor would include it
            heartbeat_outcome = "would keep: partitioned"
        elif others:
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
            dba.append(
                heartbeat_dba_line(
                    config.heartbeat, config.source_id, config.publication, adapter=adapter
                )
            )
    role = found.get("role")
    if role is not None and role == f"cdc_{config.source_id}":
        dba.append(ROLE_COMMENT.format(role=role) + "\n" + adapter.role_drop_statement(role))
    if config.heartbeat_writer == "external":
        # A standby source: it owns only its slot on the standby. The heartbeat
        # job, publication, table and role are the DBA's, on the primary; never assumed ours.
        primary = [d for d in dba if not d.startswith("SELECT pg_drop_replication_slot")]
        dba = [d for d in dba if d not in primary] + [
            ON_PRIMARY_JOB + adapter.heartbeat_job_unschedule(config.source_id),
            *(ON_PRIMARY + d for d in primary),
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
                if item["kind"] == "heartbeat" and outcome in ("kept: busy", "unknown"):
                    # The source is deleted below, so a re-run is `already`: the DBA gets the
                    # same guarded statement to run once the table is free.
                    dba.append(
                        heartbeat_dba_line(
                            item["name"], item["source_id"], item["publication"], adapter=adapter
                        )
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

"""Delete-source's reads and drops of the capture objects: the slots, the publication and the
heartbeat table (dev-docs/sources.md, capability modules; D2's `capture_objects`). Moved verbatim
from delete_source in the 0.5.0 module cleanup (G2d). What to drop, and what to leave for the DBA,
is decided in core (core/actions/delete_source.py), the only caller of drop_object
(tests/test_capture_paths.py). A module of its own, not part of capture: the commands that import
capture (preflight, ingest, epoch, table-membership) never reach these drops.
"""

from psycopg2 import sql

from cdc_flight.core.runtime.config import table_name
from cdc_flight.sources.postgres.connect import query
from cdc_flight.sources.postgres.faults import in_use  # noqa: F401 (moved to faults in D2 step 4d)
from cdc_flight.sources.postgres.positions import current_lsn, role_of

CAN_REPLICATE = (
    "SELECT r.rolreplication OR r.rolsuper OR EXISTS (SELECT 1 FROM pg_roles g "
    "WHERE g.rolname='rds_replication' AND pg_has_role(r.oid,g.oid,'USAGE')) "
    "FROM pg_roles r WHERE r.rolname=current_user"
)


# Who else uses a heartbeat table: every publication other than this source's that includes
# it (pg_publication_tables expands FOR ALL TABLES and schema publications), and its rows
# other than this source's markers. Backfill's rows (`backfill:<relation oid>`) carry no
# source id; another source's backfill rows come with its publication, which already counts.
OTHER_PUBLICATIONS = (
    "SELECT DISTINCT pubname FROM pg_publication_tables WHERE schemaname=%s AND tablename=%s "
    "AND pubname<>%s ORDER BY 1"
)
OTHER_ROWS = "SELECT count(*) FROM {} WHERE id <> ALL(%s) AND id NOT LIKE 'backfill:%%'"


def marker_ids(source_id):
    """This source's marker rows in the heartbeat table: its own and an external writer's."""
    return [source_id, f"external:{source_id}"]


def heartbeat_users(pg, heartbeat, publication, source_id):
    """(other publications, other rows) of the heartbeat table; rows None when they can't be
    counted (then it counts as shared: never dropped)."""
    schema, name = table_name(heartbeat)
    others = [r[0] for r in query(pg, OTHER_PUBLICATIONS, [schema, name, publication])]
    try:
        rows = query(
            pg,
            sql.SQL(OTHER_ROWS).format(sql.Identifier(schema, name)),
            [marker_ids(source_id)],
        )[0][0]
    except Exception:  # noqa: BLE001 (no SELECT, or not the heartbeat's shape: assume shared)
        rows = None
    return others, rows


def observe_objects(pg, config):
    """Read only: the database, whether this role can replicate, every slot as
    {name: (plugin, database, active, retained bytes)}, and this role's USAGE on the
    publication's and the heartbeat table's owners ([] when the object is absent)."""
    database = query(pg, "SELECT current_database()")[0][0]
    replication = query(pg, CAN_REPLICATE)[0][0]
    slots = {
        name: (plugin, db, active, retained)
        for name, plugin, db, active, retained in query(
            pg,
            "SELECT slot_name,plugin,database,active,"
            f"{current_lsn(role_of(config.heartbeat_writer))}-restart_lsn FROM pg_replication_slots",
        )
    }
    publication = query(
        pg,
        "SELECT pg_has_role(current_user,pubowner,'USAGE') FROM pg_publication WHERE pubname=%s",
        [config.publication],
    )
    heartbeat = query(
        pg,
        "SELECT pg_has_role(current_user,c.relowner,'USAGE') FROM pg_class c "
        "WHERE c.oid=to_regclass(%s)",
        [config.heartbeat],
    )
    shared = None
    if heartbeat:
        others, rows = heartbeat_users(pg, config.heartbeat, config.publication, config.source_id)
        shared = dict(publications=others, rows=rows)
    return dict(
        database=database,
        can_replicate=replication,
        slots=slots,
        publication=publication,
        heartbeat=heartbeat,
        heartbeat_shared=shared,
    )


def drop_object(pg, item):
    """Drop one capture object delete-source decided is ours: {kind: slot, publication or
    heartbeat, name}. Only core delete_source calls it, after its guard
    (tests/test_capture_paths.py)."""
    if item["kind"] == "slot":
        query(
            pg,
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
            "WHERE slot_name=%s",
            [item["name"]],
        )
    elif item["kind"] == "publication":
        query(pg, sql.SQL("DROP PUBLICATION IF EXISTS {}").format(sql.Identifier(item["name"])))
    else:
        return drop_heartbeat(pg, item)


def drop_heartbeat(pg, item):
    """This source's heartbeat, in one transaction: lock the table, delete this source's
    marker rows, then drop the table only if no other publication includes it and no other
    rows remain ('dropped'); otherwise keep it ('kept'). A concurrent preflight or
    ALTER PUBLICATION waits on the lock. Absent: 'absent'."""
    table = sql.Identifier(*table_name(item["name"]))
    query(pg, "BEGIN")
    try:
        if query(pg, "SELECT to_regclass(%s)", [item["name"]])[0][0] is None:
            query(pg, "COMMIT")
            return "absent"
        query(pg, sql.SQL("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE").format(table))
        query(
            pg,
            sql.SQL("DELETE FROM {} WHERE id = ANY(%s)").format(table),
            [marker_ids(item["source_id"])],
        )
        others, rows = heartbeat_users(pg, item["name"], item["publication"], item["source_id"])
        outcome = "kept" if others or rows != 0 else "dropped"
        if outcome == "dropped":
            query(pg, sql.SQL("DROP TABLE {}").format(table))
        query(pg, "COMMIT")
        return outcome
    except BaseException:
        try:
            query(pg, "ROLLBACK")
        except Exception:  # noqa: BLE001 (the original error is what matters)
            pass
        raise

"""Delete-source's reads and drops of the capture objects: the slots, the publication and the
heartbeat table (dev-docs/sources.md, capability modules; D2's `capture_objects`). Moved verbatim
from delete_source in the 0.5.0 module cleanup (G2d). What to drop, and what to leave for the DBA,
is decided in core (core/actions/delete_source.py), the only caller of drop_object
(tests/test_capture_paths.py). A module of its own, not part of capture: the commands that import
capture (preflight, ingest, epoch, table-membership) never reach these drops.
"""

import psycopg2.errors
from psycopg2 import sql

from cdc_flight.core.runtime.config import table_name
from cdc_flight.sources.postgres.connect import query
from cdc_flight.sources.postgres.positions import current_lsn, role_of

CAN_REPLICATE = (
    "SELECT r.rolreplication OR r.rolsuper OR EXISTS (SELECT 1 FROM pg_roles g "
    "WHERE g.rolname='rds_replication' AND pg_has_role(r.oid,g.oid,'USAGE')) "
    "FROM pg_roles r WHERE r.rolname=current_user"
)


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
    return dict(
        database=database,
        can_replicate=replication,
        slots=slots,
        publication=publication,
        heartbeat=heartbeat,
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
        query(
            pg,
            sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(*table_name(item["name"]))),
        )


def in_use(exc):
    """Whether a drop failed because the object is in use (a reader attached): retry later."""
    return isinstance(exc, psycopg2.errors.ObjectInUse)

"""Delete-source's reads and drops of the capture objects: the slots, the publication and the
heartbeat table (dev-docs/sources.md, capability modules; D2's `capture_objects`). Moved verbatim
from delete_source in the 0.5.0 module cleanup (G2d). What to drop, and what to leave for the DBA,
is decided in core (core/actions/delete_source.py), the only caller of drop_object
(tests/test_capture_paths.py). A module of its own, not part of capture: the commands that import
capture (preflight, ingest, epoch, table-membership) never reach these drops.
"""

import re

from psycopg2 import sql

from cdc_flight.core.runtime.config import identifier, table_name
from cdc_flight.sources.postgres.connect import query
from cdc_flight.sources.postgres.faults import in_use  # noqa: F401 (moved to faults in D2 step 4d)
from cdc_flight.sources.postgres.positions import current_lsn, role_of

CAN_REPLICATE = (
    "SELECT r.rolreplication OR r.rolsuper OR EXISTS (SELECT 1 FROM pg_roles g "
    "WHERE g.rolname='rds_replication' AND pg_has_role(r.oid,g.oid,'USAGE')) "
    "FROM pg_roles r WHERE r.rolname=current_user"
)


# Who else uses a heartbeat table: every publication other than this source's that includes it,
# read straight from the catalogs, never through pg_publication_tables (on PostgreSQL 16 it calls
# pg_get_publication_tables per publication, which raises if another session drops one
# mid-scan). One predicate, written once, used by heartbeat_users and inside HEARTBEAT_DBA:
# - USERS: FOR ALL TABLES, FOR TABLE (pg_publication_rel), and a partition or partitioned table
#   (kept: a publication of an ancestor would include it);
# - SCHEMA_USERS: TABLES IN SCHEMA (pg_publication_namespace, PostgreSQL 15+, used only when that
#   catalog exists).
# The table is resolved with to_regclass, never a raising cast, so a table dropped elsewhere
# mid-check reads as absent. {table} is a SQL literal of '"schema"."table"', {ours} of this
# source's publication ('' when none: every publication counts).
USERS = (
    "SELECT p.pubname FROM pg_publication p, pg_class c WHERE c.oid = to_regclass({table}) "
    "AND p.pubname <> {ours} AND (p.puballtables OR EXISTS (SELECT 1 FROM pg_publication_rel r "
    "WHERE r.prpubid = p.oid AND r.prrelid = c.oid)) "
    "UNION ALL SELECT '(partitioned)' FROM pg_class c WHERE c.oid = to_regclass({table}) "
    "AND (c.relispartition OR c.relkind = 'p')"
)
SCHEMA_USERS = (
    "SELECT p.pubname FROM pg_publication p JOIN pg_publication_namespace n ON n.pnpubid = p.oid "
    "JOIN pg_class c ON c.relnamespace = n.pnnspid WHERE c.oid = to_regclass({table}) "
    "AND p.pubname <> {ours}"
)
NAMESPACE_CATALOG = "SELECT to_regclass('pg_catalog.pg_publication_namespace') IS NOT NULL"
# Backfill's rows (`backfill:<relation oid>`) carry no source id; another source's backfill rows
# come with its publication, which already counts.
OTHER_ROWS = "SELECT count(*) FROM {} WHERE id <> ALL(%s) AND id NOT LIKE 'backfill:%%'"


def _literals(heartbeat, publication):
    """The predicate's {table} and {ours} literals. Both names are checked here, where they're
    written into SQL text, whatever the caller checked."""
    schema, name = table_name(heartbeat)
    if publication:
        identifier(publication)
    return f"""'"{schema}"."{name}"'""", f"'{publication or ''}'"


def users_predicates(heartbeat, publication):
    """(USERS, SCHEMA_USERS) for this heartbeat and this source's publication."""
    table, ours = _literals(heartbeat, publication)
    return USERS.format(table=table, ours=ours), SCHEMA_USERS.format(table=table, ours=ours)


def marker_ids(source_id):
    """This source's marker rows in the heartbeat table: its own and an external writer's."""
    return [source_id, f"external:{source_id}"]


def heartbeat_users(pg, heartbeat, publication, source_id):
    """(other publications, other rows) of the heartbeat table; rows None when they can't be
    counted (then it counts as shared: never dropped)."""
    schema, name = table_name(heartbeat)
    users, schema_users = users_predicates(heartbeat, publication)
    found = {r[0] for r in query(pg, users)}
    if query(pg, NAMESPACE_CATALOG)[0][0]:
        found |= {r[0] for r in query(pg, schema_users)}
    others = sorted(found)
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
    """Read only: the database, the role this source connects as, whether it can replicate,
    every slot as {name: (plugin, database, active, retained bytes)}, and this role's USAGE on
    the publication's and the heartbeat table's owners ([] when the object is absent)."""
    database, role = query(pg, "SELECT current_database(), current_user")[0]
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
        role=role,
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


# The heartbeat's drop (one rule for delete-source's own drop, its DBA line and setup's
# discard): one DO block, so one transaction. Under a short lock_timeout it takes the table's
# ACCESS EXCLUSIVE lock (a timeout keeps it: busy), deletes this source's marker rows, and drops
# the table only if no publication other than this source's includes it (USERS and
# SCHEMA_USERS: FOR ALL TABLES, FOR TABLE, TABLES IN SCHEMA, and a partition or partitioned
# table counts as in use) and no rows remain but backfill's
# (`backfill:<relation oid>`, which carry no source). A missing table is no error.
# Every path reports its outcome twice: a NOTICE (HEARTBEAT_NOTICE + the outcome) for a DBA's
# psql, with client_min_messages forced to notice inside the block, and the session setting
# HEARTBEAT_OUTCOME, which the Flight reads back on the same connection: immune to a hardened
# client_min_messages and to psycopg2's 50-notice cap. Outcomes: dropped | kept: in use |
# kept: busy | absent.
HEARTBEAT_NOTICE = "md_cdc heartbeat "
HEARTBEAT_OUTCOME = "md_cdc.heartbeat_outcome"
HEARTBEAT_LOCK_TIMEOUT = "5s"
HEARTBEAT_DBA = (
    "DECLARE used boolean := false; "
    "BEGIN PERFORM set_config('client_min_messages', 'notice', true); "
    "PERFORM set_config('{outcome}', '', false); "
    "IF to_regclass('{table}') IS NOT NULL THEN "
    "PERFORM set_config('lock_timeout', '{timeout}', true); "
    "BEGIN LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE; "
    "EXCEPTION WHEN lock_not_available THEN {busy} RETURN; END; "
    "DELETE FROM {table} WHERE id IN ({mine}); "
    "used := EXISTS ({users}); "
    "IF NOT used AND {namespace_catalog} THEN "
    "EXECUTE $q$SELECT EXISTS ({schema_users})$q$ INTO used; END IF; "
    "IF NOT used AND NOT EXISTS (SELECT 1 FROM {table} "
    "WHERE id NOT LIKE 'backfill:%') THEN DROP TABLE {table}; {dropped} "
    "ELSE {in_use} END IF; "
    "ELSE {absent} END IF; END"
)


def _report(outcome):
    """A branch's report: the session setting, then the NOTICE."""
    return (
        f"PERFORM set_config('{HEARTBEAT_OUTCOME}', '{outcome}', false); "
        f"RAISE NOTICE '{HEARTBEAT_NOTICE}{outcome}';"
    )


def _marker_list(source_id):
    return ", ".join(f"'{i}'" for i in (source_id, f"external:{source_id}"))


def heartbeat_statement(heartbeat, source_id, publication=None):
    """The DBA's statement for a source's heartbeat table (one shared rule, used by delete-source
    and setup's discard): delete this source's marker rows, then drop the table only if no
    publication (other than `publication`, when given) includes it and no rows remain other than
    backfill's. One DO block, under the table's lock; a missing table is no error. `heartbeat`
    is `schema.table`. Every name is checked here, the one place that writes this SQL, whichever
    caller asks (delete-source, setup's discard). core.actions.delete_source.heartbeat_dba_line
    reaches it through the adapter."""
    schema, name = table_name(heartbeat)
    identifier(source_id)
    if publication:
        identifier(publication)
    users, schema_users = users_predicates(heartbeat, publication)
    body = HEARTBEAT_DBA.format(
        table=f'"{schema}"."{name}"', mine=_marker_list(source_id), users=users,
        schema_users=schema_users,
        namespace_catalog="to_regclass('pg_catalog.pg_publication_namespace') IS NOT NULL",
        timeout=HEARTBEAT_LOCK_TIMEOUT, outcome=HEARTBEAT_OUTCOME,
        busy=_report("kept: busy"), dropped=_report("dropped"), in_use=_report("kept: in use"),
        absent=_report("absent"),
    )  # fmt: skip
    return f"DO {dollar_quote(' ' + body + ' ')};"


def drop_heartbeat(pg, item):
    """This source's heartbeat, by the one shared rule: the same guarded DO block the DBA is
    given (heartbeat_statement), run here. Its outcome is read back from the session setting the
    block wrote: 'dropped', 'kept: in use', 'kept: busy' (the lock timed out) or 'absent';
    'unknown' if the setting is empty (never assumed absent)."""
    statement = heartbeat_statement(item["name"], item["source_id"], item["publication"])
    query(pg, statement)
    found = query(pg, "SELECT current_setting(%s, true)", [HEARTBEAT_OUTCOME])
    outcome = found[0][0] if found else None
    return outcome or "unknown"


# discard's DBA lines (the Setup Flight, before the source is registered). Printed for the DBA,
# never executed: the Setup Flight has no PostgreSQL credentials.


_SLOT = re.compile(r"[a-z0-9_]{1,63}")


def slot_drop_statement(slot):
    """The Setup Flight's discard after a failed start: the DBA's guarded drop of a slot setup's
    preflight may have created (printed, never run). It drops only an unused pgoutput slot of that
    exact name in the database it runs in; a missing one drops nothing. Slot names are lowercase identifiers by construction
    (md_cdc_<source>), refused otherwise."""
    if not _SLOT.fullmatch(slot):
        raise ValueError("a slot name is a lowercase identifier")
    # Slot names are cluster-wide: only this database's logical slot of that name, unused.
    return (
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
        f"WHERE slot_name = '{slot}' AND database = current_database() "
        "AND plugin = 'pgoutput' AND NOT active;"
    )


def publication_drop_statement(publication):
    """The source's own publication."""
    quoted = '"' + publication.replace('"', '""') + '"'
    return f"DROP PUBLICATION IF EXISTS {quoted};"


_ROLE = re.compile(r"[a-z][a-z0-9_]{0,62}")


def dollar_quote(body):
    """`body` in dollar quotes whose tag it can't end: two dollar signs when their first
    occurrence in body + "$$" is the closing one (every body here, nested $q$ quotes included),
    else a $md_cdc_<hex>$ tag with the same property. The rule for every generated DO block
    (setup's DBA lines, delete-source's heartbeat): text a person typed never ends the quoted
    body early."""
    plain = "$" + "$"
    if (body + plain).find(plain) == len(body):
        return f"{plain}{body}{plain}"
    import hashlib

    seed = hashlib.sha256(body.encode()).hexdigest()
    for size in range(8, len(seed) + 1):
        tag = f"$md_cdc_{seed[:size]}$"
        if (body + tag).find(tag) == len(body):
            return f"{tag}{body}{tag}"
    raise ValueError("no dollar-quote tag fits")  # unreachable: 64 hex digits


def role_drop_statement(role):
    """The default role's drop, behind an ownership guard that raises, so the script stops under
    psql's ON_ERROR_STOP if the role owns anything. DROP OWNED then revokes its grants and drops
    the policies that name only it; a privilege left in another database makes DROP ROLE refuse.
    DROP OWNED needs the privileges of the role, which an admin that isn't a superuser (CREATEROLE,
    or RDS's master user) doesn't have, even for a role it created: so unless the admin already
    has them, the block first grants the role to the admin. PostgreSQL 16 and later allow that
    grant only with ADMIN OPTION on the role, which the role's creator has; DROP ROLE needs the
    same. Any failure rolls the whole block back, the grant included. Only a plain identifier is
    accepted (the same rule as the heartbeat's names), and the body is dollar-quoted by
    dollar_quote."""
    if not _ROLE.fullmatch(role or ""):
        raise ValueError("the role to drop must be a plain identifier: [a-z][a-z0-9_]{0,62}")
    name = "'" + role.replace("'", "''") + "'"
    quoted = ('"' + role.replace('"', '""') + '"').replace("'", "''")
    body = (
        " BEGIN\n"
        f"  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = {name}) THEN\n"
        "    IF EXISTS (SELECT 1 FROM pg_shdepend d JOIN pg_roles r ON r.oid = d.refobjid\n"
        f"               WHERE r.rolname = {name} AND d.refclassid = 'pg_authid'::regclass"
        " AND d.deptype = 'o') THEN\n"
        f"      RAISE EXCEPTION 'the role % owns objects: not dropping it', {name};\n"
        "    END IF;\n"
        f"    IF NOT pg_has_role(current_user, {name}, 'USAGE') THEN\n"
        f"      EXECUTE format('GRANT %I TO %I', {name}, current_user);\n"
        "    END IF;\n"
        f"    EXECUTE 'DROP OWNED BY {quoted}';\n"
        f"    EXECUTE 'DROP ROLE {quoted}';\n"
        "  END IF;\n"
        "END "
    )
    return f"DO {dollar_quote(body)};"

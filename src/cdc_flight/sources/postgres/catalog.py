"""PostgreSQL catalog and position reads (dev-docs/sources.md: `catalog_facts`, `current_position`).
A capability module: commands import it directly, so the authority scan sees exactly what they reach
(the composite PostgresAdapter delegates here). Moved from the adapter in R5 of the 0.4.0 refactor;
the statements are unchanged.
"""

from cdc_flight.core.adapter import Position
from cdc_flight.sources.postgres import preflight
from cdc_flight.sources.postgres.connect import query
from cdc_flight.sources.postgres.positions import current_sql, role_of


def catalog_facts(session, relation_ids, *, keys_only=False):
    """{relation id: facts} for each id that still exists (a dropped table is absent), in one
    statement; `keys_only` reads just the keys (ingest's start read)."""
    return preflight.catalog_facts(session, relation_ids, keys_only=keys_only)


def current_position(session, config):
    """The source's current position for the run's role (a standby's replay position)."""
    # A pg_lsn difference is numeric: psycopg2 returns a Decimal, as today's callers int().
    return Position(int(query(session, current_sql(role_of(config.heartbeat_writer)))[0][0]))


def live_columns(session, relation_id):
    """A table's live columns (pgoutput's filter) and relnatts, in one statement:
    [(attnum, name, type OID, relnatts)] in attnum order; one row of NULL columns when the
    table has none, and no row when the OID is gone. Moved verbatim from ingest_backend
    (the 0.5.0 module cleanup, G2a); the column exclusion's verify reads it."""
    return query(
        session,
        "SELECT a.attnum,a.attname,a.atttypid,c.relnatts FROM pg_class c "
        "LEFT JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT "
        "a.attisdropped AND a.attgenerated='' WHERE c.oid=%s ORDER BY a.attnum",
        [relation_id],
    )


# Table resolution and validation (membership's add-table and column exclusion). preflight owns
# the bodies, which its own check also runs; these are the capability's names for them (the 0.5.0
# module cleanup, G2c).
def resolve(session, schema, table):
    """The table's (oid, relkind, replica identity, ...) or None (preflight.resolve)."""
    return preflight.resolve(session, schema, table)


def validate_table(session, name, found, **options):
    """A keyed or keyless table's capture checks (preflight.validate_table); raises
    PreflightError with the owner's remedy."""
    return preflight.validate_table(session, name, found, **options)


def validate_append(session, name, found, **options):
    """An append-mode table's capture checks (preflight.validate_append)."""
    return preflight.validate_append(session, name, found, **options)


def qualifying_unique_indexes(session, oid):
    """The unique indexes a keyless table could use as its replica identity."""
    return preflight.qualifying_unique_indexes(session, oid)


def identity_statements(name, indexes):
    """The owner's REPLICA IDENTITY USING INDEX statements (preflight.identity_statements)."""
    return preflight.identity_statements(name, indexes)


def full_statement(name):
    """The owner's REPLICA IDENTITY FULL statement (preflight.full_statement)."""
    return preflight.full_statement(name)


def source_types(pg, relation_ids):
    """Each table's live columns' (type OID, typmod), {relation_id: {name: (oid, typmod)}}: the
    type identity report's source side. Moved verbatim from type_identity (the 0.5.0 module
    cleanup, G2e)."""
    rows = query(
        pg,
        "SELECT attrelid::bigint,attname::text,atttypid::bigint,atttypmod FROM pg_attribute "
        "WHERE attrelid=ANY(%s::oid[]) AND attnum>0 AND NOT attisdropped",
        [sorted(relation_ids)],
    )
    found = {}
    for relation_id, name, type_oid, typmod in rows:
        found.setdefault(int(relation_id), {})[name] = (int(type_oid), int(typmod))
    return found

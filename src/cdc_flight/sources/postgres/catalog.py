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

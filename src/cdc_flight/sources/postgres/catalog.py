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

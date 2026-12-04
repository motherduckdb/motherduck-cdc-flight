"""The PostgreSQL change marker (dev-docs/sources.md, `write_marker`): a row upserted in the heartbeat
table, so the stream delivers it after every change committed before it. Backfill waits for its own
generation's marker. A capability module: a command imports it directly, so the authority scan sees
exactly this write (R5b of the 0.4.0 refactor; the statement is Backfill.write_marker's, unchanged).
"""

from psycopg2 import sql

from cdc_flight.core.runtime.config import table_name
from cdc_flight.sources.postgres.connect import query


def write_marker(session, heartbeat, key, token):
    """Upsert `token` as row `key`'s marker in the `heartbeat` table, in session's transaction."""
    query(
        session,
        sql.SQL(
            "INSERT INTO {} (id,marker) VALUES (%s,%s) "
            "ON CONFLICT(id) DO UPDATE SET marker=excluded.marker"
        ).format(sql.Identifier(*table_name(heartbeat))),
        [key, token],
    )

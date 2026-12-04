"""The PostgreSQL adapter (dev-docs/sources.md), R1: it wraps the existing functions where they
are, and changes no behaviour. Nothing calls it yet. The methods without a standalone function
today raise NotImplementedError naming the refactor PR that routes them through the adapter.
"""

from cdc_flight import format3
from cdc_flight.core.adapter import LogFormat, Position
from cdc_flight.sources.postgres.types import PostgresTypes


class PostgresAdapter:
    kind = "postgres"
    log_format = LogFormat("postgres", format3.READABLE, format3.Binding, format3.READER)
    types = PostgresTypes()

    def connect(self, config, *, purpose):
        from cdc_flight.pg_connect import connect

        return connect(config)

    def identity(self, config):
        """(system_id, database_id, extra), as the core's identity check compares the source
        row: the system id (IDENTIFY_SYSTEM), the database's OID, and the timeline."""
        from cdc_flight.epoch import identify
        from cdc_flight.pg_connect import connect, query

        system_id, timeline = identify(config)
        con = connect(config)
        try:
            (database_oid,) = query(
                con, "SELECT oid FROM pg_database WHERE datname=current_database()"
            )[0]
        finally:
            con.close()
        return system_id, int(database_oid), timeline

    def current_position(self, session, config):
        from cdc_flight.pg_connect import query
        from cdc_flight.positions import current_sql, role_of

        # A pg_lsn difference is numeric: psycopg2 returns a Decimal, as today's callers int().
        return Position(int(query(session, current_sql(role_of(config.heartbeat_writer)))[0][0]))

    def preflight(self, config, **options):
        from cdc_flight.preflight import check

        return check(config, **options)

    def ensure_capture(self, session, config, *, create):
        raise NotImplementedError("routed through the adapter in R5")

    def drop_capture(self, session, config):
        raise NotImplementedError("routed through the adapter in R5")

    def open_stream(self, config, *, fence):
        """A connected replication stream, not yet started (ingest checks, then starts it).
        `fence(lsn)` runs before every new status value, as ReplicationStream's."""
        from cdc_flight.pg_connect import connection_options
        from cdc_flight.replication import ReplicationStream
        from cdc_flight.sources.postgres.stream import PostgresStream

        replication = ReplicationStream(connection_options(config), fence=fence)
        return PostgresStream(replication, config.max_event_bytes)

    def retention(self, session, config, capture, confirmed):
        """The capture's health against the durable checkpoint `confirmed`: the slot's
        positions and WAL status, or SourceMismatch (lost, gone, invalidated, ahead of the
        checkpoint) or LeaseBusy (another reader is active)."""
        from cdc_flight.positions import role_of
        from cdc_flight.sources.postgres.retention import slot_health

        return slot_health(session, capture, confirmed.lsn, role_of(config.heartbeat_writer))

    def write_marker(self, session, config, token):
        raise NotImplementedError("routed through the adapter in R5")

    def chunk_reader(self, session, table, columns, keys, types):
        raise NotImplementedError("routed through the adapter in R5")

    def describe(self, session, tables):
        raise NotImplementedError("routed through the adapter in R5")

    def catalog_facts(self, session, relation_ids, *, keys_only=False):
        """{relation id: facts} for each id that still exists (a dropped table is absent), in
        one statement; `keys_only` reads just the keys (ingest's start read)."""
        from cdc_flight.preflight import catalog_facts

        return catalog_facts(session, relation_ids, keys_only=keys_only)

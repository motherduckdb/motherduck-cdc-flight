"""The PostgreSQL adapter (dev-docs/sources.md): the composite that satisfies the SourceAdapter
protocol, delegating to the capability modules (stream, retention, catalog, ...). Commands import
the capability modules they use, never this class, so the authority scan sees each command's real
reach (a test pins that no command reaches this module). The methods not yet routed raise
NotImplementedError naming the refactor PR that routes them.
"""

from cdc_flight.core.adapter import LogFormat
from cdc_flight.core.log import format3
from cdc_flight.sources.postgres.types import PostgresTypes


class PostgresAdapter:
    kind = "postgres"
    log_format = LogFormat("postgres", format3.READABLE, format3.Binding, format3.READER)
    types = PostgresTypes()

    def connect(self, config, *, purpose):
        from cdc_flight.sources.postgres.connect import connect

        return connect(config)

    def identity(self, config):
        """(system_id, database_id, extra), as the core's identity check compares the source
        row: the system id (IDENTIFY_SYSTEM), the database's OID, and the timeline."""
        from cdc_flight.sources.postgres.connect import connect, query
        from cdc_flight.sources.postgres.epoch import identify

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
        from cdc_flight.sources.postgres.catalog import current_position

        return current_position(session, config)

    def preflight(self, config, **options):
        from cdc_flight.sources.postgres.preflight import check

        return check(config, **options)

    def ensure_capture(self, session, config, *, create):
        raise NotImplementedError("routed through the adapter in R5")

    def drop_capture(self, session, config):
        raise NotImplementedError("routed through the adapter in R5")

    def open_stream(self, config, *, fence):
        from cdc_flight.sources.postgres.stream import open_stream

        return open_stream(config, fence=fence)

    def retention(self, session, config, capture, confirmed):
        """The capture's health against the durable checkpoint `confirmed`: the slot's
        positions and WAL status, or SourceMismatch (lost, gone, invalidated, ahead of the
        checkpoint) or LeaseBusy (another reader is active)."""
        from cdc_flight.sources.postgres.retention import check

        return check(session, config, capture, confirmed)

    def write_marker(self, session, config, key, token):
        from cdc_flight.sources.postgres.marker import write_marker

        write_marker(session, config.heartbeat, key, token)

    def chunk_reader(self, session, table, columns, keys, types, **options):
        """The keyed chunk reader (chunks.KeyedChunks): `table` is (oid, schema, name);
        `options` its timeout_seconds and max_bytes, and a standby's replay bounds."""
        from cdc_flight.sources.postgres.chunks import KeyedChunks

        return KeyedChunks(session, table, columns, keys, types, **options)

    def describe(self, session, tables):
        raise NotImplementedError("routed through the adapter in R5")

    def catalog_facts(self, session, relation_ids, *, keys_only=False):
        from cdc_flight.sources.postgres.catalog import catalog_facts

        return catalog_facts(session, relation_ids, keys_only=keys_only)

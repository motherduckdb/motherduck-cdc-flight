"""The PostgreSQL adapter (dev-docs/sources.md), R1: it wraps the existing functions where they
are, and changes no behaviour. Nothing calls it yet. The methods without a standalone function
today raise NotImplementedError naming the refactor PR that routes them through the adapter.
"""

from cdc_flight import format3, mirror
from cdc_flight.core.adapter import LogFormat, Position


class PostgresTypes:
    """PostgreSQL's type mapping: mirror's OID tables and casts, unchanged."""

    revisions = mirror.TYPE_MAPPINGS

    def duck_type(self, type_id, typmod, revision, key=False):
        return mirror.duck_type(type_id, typmod, types=revision, key=key)

    def source_type_text(self, type_id, typmod):
        return mirror.source_type_text(type_id, typmod)

    def cast_sql(self, expression, dtype, revision):
        return mirror.cast_sql(expression, dtype)  # one cast for both revisions today

    def kept(self, old, new):
        return mirror.type_kept(old, new)

    def float_keys(self, columns, keys):
        return mirror.float_keys(columns, keys)

    def canonical_key(self, name, value, float_names):
        return mirror.canonical_key(name, value, float_names)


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

    def open_stream(self, config, start, binding):
        raise NotImplementedError("routed through the adapter in R4")

    def retention(self, session, config, confirmed):
        raise NotImplementedError("routed through the adapter in R4")

    def write_marker(self, session, config, token):
        raise NotImplementedError("routed through the adapter in R5")

    def chunk_reader(self, session, table, columns, keys, types):
        raise NotImplementedError("routed through the adapter in R5")

    def describe(self, session, tables):
        raise NotImplementedError("routed through the adapter in R5")

    def catalog_facts(self, session, relation_ids):
        raise NotImplementedError("routed through the adapter in R5")

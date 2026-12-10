"""The PostgreSQL session capability (dev-docs/sources.md, capability modules): the regular
connection a run uses, the source's preflight, the source label's guard read from a connection, and
the run's role (primary, or a standby when another job writes the heartbeat). Moved behind this
module in R5d of the 0.4.0 refactor so ingest imports no PostgreSQL module but capabilities; each is
the function it was, called the same way.
"""

from cdc_flight.sources.postgres import connect as pg_connect
from cdc_flight.sources.postgres import positions, preflight, source_label


def connect(config):
    """A regular (non-replication) connection to the source, as pg_connect.connect makes it."""
    return pg_connect.connect(config)


def check(config, **options):
    """The source's preflight (preflight.check): what a run reads and registers."""
    return preflight.check(config, **options)


def label_guard(con):
    """The source label's withhold check, from this connection's effective values."""
    return source_label.guard_from_connection(con)


def role(config):
    """PRIMARY, or STANDBY when an external job writes the heartbeat."""
    return positions.role_of(config.heartbeat_writer)


def extensions(con):
    """The database's extension inventory, [(name, version)] by name: database metadata,
    not session state, read on a regular connection (the binding's verify). Moved
    verbatim from ingest_backend (the 0.5.0 module cleanup, G2a)."""
    return pg_connect.query(con, "SELECT extname,extversion FROM pg_extension ORDER BY extname")


class PgOutput:
    """adapter.pgoutput (PostgreSQL only, outside the protocol): what the format-2 binding's
    verify reads besides the stream session's own settings."""

    @staticmethod
    def extensions(session):
        return extensions(session)

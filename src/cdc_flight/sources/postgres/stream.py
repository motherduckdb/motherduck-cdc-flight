"""The PostgreSQL change stream (dev-docs/sources.md, ChangeStream): replication.ReplicationStream,
as ingest drives it, behind the adapter interface. R4a of the 0.4.0 refactor: the same calls in
the same order; read() hands the spool a decoded pgoutput message with its wire, which formats 2
and 3 digest (Spool.feed_decoded).
"""

from cdc_flight.core.adapter import StreamItem
from cdc_flight.sources.postgres import replication
from cdc_flight.sources.postgres.connect import connection_options
from cdc_flight.sources.postgres.pgoutput import decode


def open_stream(config, *, fence):
    """A connected replication stream, not yet started (ingest checks, then starts it).
    `fence(lsn)` runs before every new status value, as ReplicationStream's."""
    stream = replication.ReplicationStream(connection_options(config), fence=fence)
    return PostgresStream(stream, config.max_event_bytes)


def source_binding(config):
    """Observe the actual replication session, before streaming or provisioning: the output
    settings on a walsender session, the extension inventory and the server's major version.
    Moved verbatim from bootstrap (the 0.5.0 module cleanup, G2b); the extension read is
    session.extensions."""
    from cdc_flight.core.log.format2 import OUTPUT_SETTINGS
    from cdc_flight.core.log.format3 import Binding
    from cdc_flight.sources.postgres import session
    from cdc_flight.sources.postgres.preflight import connect
    from cdc_flight.sources.postgres.replication import ReplicationStream

    regular = connect(config)
    replication = None
    try:
        replication = ReplicationStream(connection_options(config))
        settings = tuple((name, replication.show(name)) for name in OUTPUT_SETTINGS)
        extensions = tuple(session.extensions(regular))
        major = int(replication.show("server_version_num")) // 10000
        return Binding(config.source_id, settings, extensions), major
    finally:
        if replication is not None:
            replication.close()
        regular.close()


class PostgresStream:
    def __init__(self, replication, max_event_bytes):
        self.replication = replication
        self.max_event_bytes = max_event_bytes

    def check(self, verify, regular):
        """Session checks before the stream starts: the TLS state actually negotiated, the
        binding's settings on this walsender session (`verify`, the core's check), and the
        value formats pgoutput renders with."""
        from cdc_flight.sources.postgres import ca as pg_ca
        from cdc_flight.sources.postgres.connect import check_formats

        pg_ca.note_in_use(self.replication.conn.ssl_in_use)  # the negotiated state (cdc_ops)
        # pgoutput renders values in this session: check its formats on every run,
        # not only in preflight (a different driver could set them differently).
        verify(self.replication.show, regular)
        check_formats(self.replication.show)

    def start(self, config, capture, position):
        """Stream from `position` on the capture object (`capture`: the slot's name)."""
        self.replication.start(capture, position.lsn, config.publication)

    def read(self, timeout):
        """The next message with its wire, or None if none arrived within `timeout`."""
        message = self.replication.read(timeout)
        if message is None:
            return None
        wire = message.payload
        # Checked before decoding, as Spool.feed(wire) did; feed_decoded checks the spool's
        # copy again. Both are the run's IngestConfig.max_event_bytes.
        if len(wire) > self.max_event_bytes:
            raise ValueError("pgoutput message exceeds max_event_bytes")
        return StreamItem(decode(wire), wire)

    def acknowledge(self, position):
        self.replication.acknowledge(position.lsn)

    def close(self):
        self.replication.close()

    def resume_token(self):
        """PostgreSQL resumes from the slot at an LSN: no token."""
        return None

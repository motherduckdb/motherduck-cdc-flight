"""The PostgreSQL capture's health (dev-docs/sources.md, `retention`): the replication slot ingest
streams from, read under the lease before the stream starts. Moved from ingest unchanged in R4b of
the 0.4.0 refactor; ingest calls it through PostgresAdapter.retention.
"""

from cdc_flight.core.errors import SourceMismatch
from cdc_flight.core.runtime.config import LeaseBusy
from cdc_flight.sources.postgres.connect import query
from cdc_flight.sources.postgres.positions import PRIMARY, STANDBY, role_of


def check(session, config, capture, confirmed):
    """The capture's health against the durable checkpoint `confirmed` (a Position), for the
    run's role: the slot's positions and WAL status, or SourceMismatch (lost, gone,
    invalidated, ahead of the checkpoint) or LeaseBusy (another reader is active)."""
    return slot_health(session, capture, confirmed.lsn, role_of(config.heartbeat_writer))


def slot_health(con, slot, checkpoint, role=PRIMARY):
    if role == STANDBY:
        # F3: a recovery conflict invalidates a standby's slot. Its columns (conflicting
        # 16+, invalidation_reason 17+) through to_jsonb: no version gate, no error text.
        rows = query(
            con,
            "SELECT plugin,database,active,confirmed_flush_lsn-'0/0'::pg_lsn,"
            "restart_lsn-'0/0'::pg_lsn,wal_status,safe_wal_size,"
            "to_jsonb(s)->>'conflicting',to_jsonb(s)->>'invalidation_reason' "
            "FROM pg_replication_slots s WHERE slot_name=%s",
            [slot],
        )
        if rows and rows[0][7] == "true":
            reason = rows[0][8] or rows[0][5]
            raise SourceMismatch(
                f"replication slot was invalidated by a recovery conflict ({reason}); "
                "resync required"
            )
        rows = [row[:7] for row in rows]
    else:
        rows = query(
            con,
            "SELECT plugin,database,active,confirmed_flush_lsn-'0/0'::pg_lsn,"
            "restart_lsn-'0/0'::pg_lsn,wal_status,safe_wal_size FROM pg_replication_slots "
            "WHERE slot_name=%s",
            [slot],
        )
    if not rows:
        raise SourceMismatch("replication slot disappeared; explicit resync is required")
    plugin, database, active, confirmed, restart, status, safe = rows[0]
    if status == "lost" or confirmed is None or int(confirmed) > checkpoint:
        raise SourceMismatch(
            "slot history is unavailable or ahead of the durable checkpoint; resync required"
        )
    if active:
        raise LeaseBusy("Postgres replication slot already has an active reader")
    return dict(
        confirmed=int(confirmed), restart=int(restart or 0), wal_status=status, safe_wal_size=safe
    )

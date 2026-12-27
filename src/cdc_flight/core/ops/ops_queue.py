"""The backfill queue's requests in cdc_ops (ops_schema.QUEUE_REQUESTS), where the alerts view
and the Dive read them: a best-effort copy of the mirror's table, which stays the truth."""

from cdc_flight.core.ops.ops import Ops
from cdc_flight.core.runtime.config import quoted
from cdc_flight.ops_schema import QUEUE_REQUESTS

# (cdc_ops column, its expression over the mirror's backfill_requests); source_id is bound.
COLUMNS = (
    ("request_id", "request_id"),
    ("batch_id", "batch_id"),
    ("table_name", "schema_name || '.' || table_name"),
    ("kind", "kind"),
    ("state", "state"),
    ("reason_code", "reason_code"),
    ("reason", "reason"),
    ("priority", "priority"),
    ("attempts", "attempts"),
    ("size_estimate", "size_estimate"),
    ("queued_at", "created_at"),
    ("asked_at", "asked_at"),
    ("not_before", "not_before"),
    ("progressed_at", "progressed_at"),
    ("updated_at", "updated_at"),
    ("generation_id", "generation_id"),
)


def project(con, database, source_id, mirror_database, ops_database, remaining=None):
    """Make cdc_ops show the source's requests as the mirror has them now, in one transaction
    that writes only cdc_ops; never raises (Ops.report, whose outcome it returns).

    Several writers may run at once. A row never goes back to an older read (`updated_at`),
    a concurrent write fails one of the transactions whole, and whichever writes next
    repairs what was missed."""
    ops = Ops(con, database, source_id, ops_database)
    mirror = quoted(mirror_database)

    def write():
        if not con.execute(
            "SELECT count(*) FROM duckdb_tables() WHERE database_name = ? "
            "AND schema_name = '_cdc' AND table_name = 'backfill_requests'",
            [mirror_database],
        ).fetchone()[0]:
            return  # no queue here yet
        names = [name for name, _ in COLUMNS]
        selected = ", ".join(expression for _, expression in COLUMNS)
        updated = ", ".join(f"{n}=excluded.{n}" for n in names if n != "request_id")
        source = f"{mirror}._cdc.backfill_requests"
        ops.execute("BEGIN TRANSACTION")
        try:
            # Requests the mirror has pruned.
            ops.execute(
                "DELETE FROM {o}backfill_requests WHERE source_id = ? "
                f"AND request_id NOT IN (SELECT request_id FROM {source})",
                [source_id],
            )
            ops.execute(
                f"INSERT INTO {{o}}backfill_requests AS p (source_id, {', '.join(names)}) "
                f"SELECT ?, {selected} FROM {source} "
                f"ON CONFLICT (source_id, request_id) DO UPDATE SET {updated} "
                "WHERE p.updated_at IS NULL OR excluded.updated_at >= p.updated_at",
                [source_id],
            )
            ops.execute("COMMIT")
        except BaseException:
            try:
                ops.execute("ROLLBACK")
            except Exception:
                pass
            raise

    return ops.report(QUEUE_REQUESTS, write, remaining)

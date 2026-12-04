"""A deleted source's rows in `cdc_ops`: counted by delete-source's dry run, removed by its
real run once the source reads `deleted` (delete_source_flight.py).

- **The tombstone first** (ops_schema.DELETED_SOURCES): from then on every writer skips the
  source (Ops.report checks it just before writing; the notifier uses NOT_DELETED), so a run
  that started before the deletion can't bring rows back. Never removed here.
- **Then one autocommit DELETE per table**, in ops_schema.PER_SOURCE's order. Each is
  idempotent, so progress survives a cut, and a later `already` run continues. The small
  tables run under the usual five-second watchdog; run_logs (last, the largest) under its
  own budget.
- **Best effort:** never raises. The source is deleted whatever happens here; the result
  says `done`, `partial:<Type>` (with what was removed so far) or `skipped:<why>`.
- `audit` and the tombstone are kept (ops_schema.KEPT). A table that doesn't exist (the
  notifier's, before the notifier ran) is skipped.
"""

import logging
import threading

from cdc_flight.core.apply.attach import LocalStore, attach_motherduck
from cdc_flight.core.runtime.config import quoted
from cdc_flight.ops_schema import DELETED_SOURCES, PER_SOURCE

# The pre-0.4.0 name: run_logs persists the logger name (cdc_ops).
logger = logging.getLogger("cdc_flight.ops_cleanup")

WATCHDOG = 5  # seconds, per statement
LARGE = {"run_logs"}  # run on their own budget
LARGE_SECONDS = 60


class _Cut(Exception):
    """A statement interrupted by its watchdog."""


def _timed(con, seconds, statement, params):
    timer = threading.Timer(seconds, con.interrupt)
    timer.daemon = True
    timer.start()
    try:
        return con.execute(statement, params)
    finally:
        timer.cancel()


def _tables(con, database):
    return {
        row[0]
        for row in con.execute(
            "SELECT table_name FROM duckdb_tables() WHERE database_name=? AND schema_name='main'",
            [database],
        ).fetchall()
    }


def _attach(con, store, database):
    """None when attached, else why the cleanup is skipped."""
    try:
        return None if attach_motherduck(con, store, database) else "skipped:no_database"
    except LocalStore:
        return "skipped:local"


def counts(con, store, source_id, database):
    """{table: rows} the source has in each PER_SOURCE table that exists: read only, for
    the dry run. Shown, never promised (every ingest run moves them). None when cdc_ops
    can't be read."""
    try:
        if _attach(con, store, database) is not None:
            return None
        have = _tables(con, database)
        prefix = f"{quoted(database)}.main."
        out = {}
        for table, where in PER_SOURCE.items():
            if table in have:
                statement = f"SELECT count(*) FROM {prefix}{table} WHERE {where}"
                out[table] = _timed(con, WATCHDOG, statement, [source_id]).fetchone()[0]
        return out
    except Exception as exc:
        logger.warning("cdc_ops row count failed (%s)", type(exc).__name__)
        return None


def remove(con, store, source_id, database, run_id, *, keep=(), large_seconds=LARGE_SECONDS):
    """(outcome, {table: rows removed}): the tombstone, then each table's rows, except the
    tables in `keep` (delete-source keeps `flights` while a Flight's schedule couldn't be
    turned off, so a re-run still has its id: flight_schedules.py). Never raises; `outcome`
    is `done`, `partial:<Type>` or `skipped:<why>`."""
    removed = {}
    try:
        skipped = _attach(con, store, database)
        if skipped is not None:
            return skipped, removed
        prefix = f"{quoted(database)}.main."
        ddl = DELETED_SOURCES["deleted_sources"]
        _timed(con, WATCHDOG, f"CREATE TABLE IF NOT EXISTS {prefix}deleted_sources ({ddl})", [])
        # An `already` re-run inserts it again: a no-op, so the cleanup can move on.
        _timed(
            con,
            WATCHDOG,
            f"INSERT INTO {prefix}deleted_sources (source_id,deleted_at,run_id) "
            "VALUES (?,current_timestamp,?) ON CONFLICT DO NOTHING",
            [source_id, run_id],
        )
        have = _tables(con, database)
        for table, where in PER_SOURCE.items():
            if table not in have or table in keep:
                continue
            seconds = large_seconds if table in LARGE else WATCHDOG
            row = _timed(
                con, seconds, f"DELETE FROM {prefix}{table} WHERE {where}", [source_id]
            ).fetchone()
            removed[table] = row[0] if row else 0
        return "done", removed
    except Exception as exc:
        logger.warning("cdc_ops cleanup stopped (%s)", type(exc).__name__)
        return f"partial:{type(exc).__name__}", removed

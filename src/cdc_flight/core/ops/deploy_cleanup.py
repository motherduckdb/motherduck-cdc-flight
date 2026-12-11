"""A deleted source's rows in the owner-only MotherDuck database `cdc_deploy`: counted by
delete-source's dry run, removed by its real run once the source reads `deleted`
(delete_source_flight.py), after its cdc_ops rows (ops_cleanup.py).

- `deploy_files` holds every saved revision of the source's deploy file (the deploy tool's
  deploy_store); `setup`, `setup_runs`, `setup_previews` and `setup_leases` are the Setup Flight's owner records
  (core/setup/store.py). A table that doesn't
  exist is skipped, and so is a missing database. An owner who wants to keep the deploy file exports it first
  (`cdc-flight-deploy file <source>`).
- One autocommit DELETE per table, each idempotent: a cut keeps what was removed, and a later
  `already` run continues. Each runs under the usual five-second watchdog.
- **Best effort:** never raises. The result says `done`, `partial:<Type>` (with what was
  removed so far) or `skipped:<why>`.
"""

import logging

from cdc_flight.core.ops.ops_cleanup import WATCHDOG, _attach, _tables, _timed
from cdc_flight.core.runtime.config import quoted

logger = logging.getLogger(__name__)

DATABASE = "cdc_deploy"  # deploy_store.DATABASE (the deploy tool's side; a test holds them equal)
# What delete-source removes for a deleted source, in this order: {table: condition}, the
# source id bound once.
PER_SOURCE = {
    "deploy_files": "source_id = ?",
    "setup": "source_id = ?",
    "setup_runs": "source_id = ?",
    "setup_previews": "source_id = ?",
    "setup_leases": "source_id = ?",
}


def counts(con, store, source_id, database=DATABASE):
    """{table: rows} the source has in each PER_SOURCE table that exists: read only, for the
    dry run. None when cdc_deploy doesn't exist or can't be read."""
    try:
        if _attach(con, store, database) is not None:
            return None
        have = _tables(con, database)
        prefix = f"{quoted(database)}.main."
        return {
            table: _timed(
                con, WATCHDOG, f"SELECT count(*) FROM {prefix}{table} WHERE {where}", [source_id]
            ).fetchone()[0]
            for table, where in PER_SOURCE.items()
            if table in have
        }
    except Exception as exc:
        logger.warning("cdc_deploy row count failed (%s)", type(exc).__name__)
        return None


def remove(con, store, source_id, database=DATABASE):
    """(outcome, {table: rows removed}). Never raises; `outcome` is `done`, `partial:<Type>`
    or `skipped:<why>` (`skipped:no_database` when cdc_deploy doesn't exist)."""
    removed = {}
    try:
        skipped = _attach(con, store, database)
        if skipped is not None:
            return skipped, removed
        have = _tables(con, database)
        prefix = f"{quoted(database)}.main."
        for table, where in PER_SOURCE.items():
            if table not in have:
                continue
            row = _timed(
                con, WATCHDOG, f"DELETE FROM {prefix}{table} WHERE {where}", [source_id]
            ).fetchone()
            removed[table] = row[0] if row else 0
        return "done", removed
    except Exception as exc:
        logger.warning("cdc_deploy cleanup stopped (%s)", type(exc).__name__)
        return f"partial:{type(exc).__name__}", removed

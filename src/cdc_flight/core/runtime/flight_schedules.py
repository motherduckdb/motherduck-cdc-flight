"""delete-source turns off the schedules of its source's Flights (it deletes none).

After the source reads `deleted` and before ops_cleanup removes the source's `cdc_ops.flights`
rows, the delete-source Flight reads those rows and, for each Flight:

- skips its own id (`MOTHERDUCK_FLIGHT_ID`): updating the running Flight gains nothing;
- reads MD_GET_FLIGHT by the row's id. The name must be the row's, and the owner the
  identity of this Flight's own `md:` token (`current_user`, never the person who clicked);
- turns an ACTIVE schedule off with `MD_UPDATE_FLIGHT(schedule_cron := '')`. A turned-off
  schedule reads DISABLED and keeps its cron. Sending '' to a Flight with no schedule is an
  error, hence the status check first.

Each Flight ends `unscheduled`, `was_unscheduled`, `skipped:<why>` (`self`, `missing`: MD_GET_FLIGHT's clean
"not found", `renamed`, `owner`) or `failed:<Type>` (any other error, a timeout included;
the exception type only, never its message; `failed:Deadline` once the step's DEADLINE is
spent, so a slow MotherDuck can't take the time the cleanup needs). Best effort and never raises: the deletion's
status and exit code are unchanged, and a `failed` Flight keeps the `flights` rows
(ops_cleanup.remove(keep=...)) so an `already` re-run retries it. The notifier's row
(source `*`) and other sources' rows are never read.
"""

import logging
import re
import time

import duckdb

from cdc_flight.core.ops.ops_cleanup import WATCHDOG, _attach, _tables, _timed
from cdc_flight.core.runtime.config import quoted

# The pre-0.4.0 name: run_logs persists the logger name (cdc_ops).
logger = logging.getLogger("cdc_flight.flight_schedules")

SKIP_SELF, SKIP_MISSING, SKIP_RENAMED, SKIP_OWNER = (
    "skipped:self",
    "skipped:missing",
    "skipped:renamed",
    "skipped:owner",
)
DONE_STATUSES = ("unscheduled", "was_unscheduled", SKIP_SELF, SKIP_MISSING)
# The whole step's budget. With the lease wait before it (120 s) and the cleanup after it
# (about 70 s, plus 60 s for run_logs), it fits delete-source's 300 s floor (deploy_flights.py).
DEADLINE = 40  # seconds, a hard cap: no Flight starts unless its lookup and update fit
DEADLINE_STATUS = "failed:Deadline"


def source_flights(con, store, source_id, database):
    """[{command, name, id}] from the source's `cdc_ops.flights` rows, or None when they
    can't be read (no cdc_ops, a local store, an error). An empty list: no rows."""
    try:
        if _attach(con, store, database) is not None:
            return None
        if "flights" not in _tables(con, database):
            return []
        rows = _timed(
            con,
            WATCHDOG,
            f"SELECT command, flight_id, flight_name FROM {quoted(database)}.main.flights "
            "WHERE source_id = ? AND flight_id IS NOT NULL ORDER BY command",
            [source_id],
        ).fetchall()
        return [dict(command=c, id=str(i), name=n) for c, i, n in rows]
    except Exception as exc:
        logger.warning("reading the source's Flights failed (%s)", type(exc).__name__)
        return None


# MD_GET_FLIGHT's answer for an id with no Flight, exactly as MotherDuck words it (live,
# 2026-12-02). Anything else, a CatalogException included, is failed:<Type>, never "missing":
# a missing Flight counts as done, so its rows would go with its schedule possibly still on.
MISSING = re.compile(r'Catalog Error: Flight "[^"]+" not found')


def _missing(exc):
    return isinstance(exc, duckdb.CatalogException) and MISSING.fullmatch(str(exc)) is not None


def _get(con, flight_id):
    return _timed(
        con,
        WATCHDOG,
        "SELECT flight_name, owner_name, schedule_status::VARCHAR "
        "FROM MD_GET_FLIGHT(flight_id := ?::UUID)",
        [flight_id],
    ).fetchone()


def _check(con, flight, user, self_id):
    """(status or None to go on, schedule_status): the checks before any update."""
    if flight["id"] == self_id:
        return SKIP_SELF, None
    try:
        name, owner, schedule = _get(con, flight["id"])
    except Exception as exc:
        return (SKIP_MISSING if _missing(exc) else f"failed:{type(exc).__name__}"), None
    if name != flight["name"]:
        return SKIP_RENAMED, None
    if owner != user:
        return SKIP_OWNER, None
    return None, schedule


def _user(con):
    return _timed(con, WATCHDOG, "SELECT current_user", []).fetchone()[0]


def preview(con, store, source_id, database, self_id):
    """The dry run's `would_unschedule`: [{command, name, id}] whose schedule is ACTIVE and
    passes the checks. Read only; shown, never promised. None when it can't be read."""
    flights = source_flights(con, store, source_id, database)
    if flights is None:
        return None
    try:
        user = _user(con)
    except Exception as exc:
        logger.warning("current_user failed (%s)", type(exc).__name__)
        return None
    out = []
    for f in flights:
        status, schedule = _check(con, f, user, self_id)
        if status is None and schedule == "ACTIVE":
            out.append(f)
    return out


def unschedule(
    con, store, source_id, database, self_id, *, deadline=DEADLINE, clock=time.monotonic
):
    """[{command, name, id, status}] for the source's Flights, or None when their rows can't
    be read. Never raises."""
    end = clock() + deadline
    flights = source_flights(con, store, source_id, database)
    if flights is None:
        return None
    try:
        user = _user(con)
    except Exception as exc:
        failed = f"failed:{type(exc).__name__}"
        return [dict(f, status=SKIP_SELF if f["id"] == self_id else failed) for f in flights]
    out = []
    for f in flights:
        # each Flight can take a lookup and an update: start one only if both fit
        if f["id"] != self_id and clock() + 2 * WATCHDOG > end:
            out.append(dict(f, status=DEADLINE_STATUS))
            continue
        status, schedule = _check(con, f, user, self_id)
        if status is None:
            if schedule != "ACTIVE":
                status = "was_unscheduled"
            else:
                try:
                    _timed(
                        con,
                        WATCHDOG,
                        "SELECT flight_id FROM MD_UPDATE_FLIGHT(flight_id := ?::UUID, "
                        "schedule_cron := '')",
                        [f["id"]],
                    ).fetchall()
                    status = "unscheduled"
                except Exception as exc:
                    status = f"failed:{type(exc).__name__}"
        out.append(dict(f, status=status))
    return out


def any_failed(flights):
    return any(str(f.get("status", "")).startswith("failed:") for f in flights or ())

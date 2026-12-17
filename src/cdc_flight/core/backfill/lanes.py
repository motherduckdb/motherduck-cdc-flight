"""resync-all's rebuild lanes: the plan, the cdc_ops.backfill_lanes record, and the release check.

resync-all splits the tables that need a resync into CDC_LANES lanes (default 2, 1..4). It
balances them largest first (each table goes to the lane with the least total size so far),
then runs each lane smallest first: the total time is the same, and most tables come back
sooner. A table's size is its mirror table's estimated row count.

Each lane is one backfill chain: its first table with the rest as CDC_BACKFILL_QUEUE, plus
CDC_BACKFILL_LANE_SINCE (when the lane began) and CDC_BACKFILL_LANE_ID (its row here). The
backfill's hand-off skips a queued table only when it was rebuilt since the lane began
(cli.has_generation), since every table that needs a resync has its old generation.

The record (cdc_ops.backfill_lanes, one row per lane): resync-all inserts it; the backfill
moves `running` at each hand-off and ends it (`done`, `handoff_failed`). A lane whose run was
killed, or that sat unstarted, ends no row: the idle-lane rule (IDLE_MINUTES, setup's) makes it
stopped, and a repeat of resync-all marks it so and starts its remaining tables. Every write is
best effort, and a row once ended is never reopened.

A backfill Flight on a release before LANES_RELEASE ignores the lane keys (and would skip every
queued table, which has its old generation), so resync-all then starts one table with no queue
and says so (S22, S22b).
"""

import json
import logging

from cdc_flight.core.ops.ops import Ops
from cdc_flight.core.release_version import release_key
from cdc_flight.ops_schema import BACKFILL_LANES

logger = logging.getLogger("cdc_flight.lanes")

LANES_DEFAULT = 2
LANES_MAX = 4
# The first release whose backfill Flight reads CDC_BACKFILL_LANE_SINCE and CDC_BACKFILL_LANE_ID.
# PLACEHOLDER until the release number is decided (the release that carries this change).
LANES_RELEASE = "0.6.0"
# setup's idle-lane rule: an open lane whose running table has no active backfill and no
# progress for this long is stopped.
IDLE_MINUTES = 30

# S15: the dry run and the result (approved texts, verbatim).
DRY_RUN = (
    "Rebuilds {n} tables, {lanes} read at a time, the smallest first in each. Each replica table "
    "keeps its data as of its Last updated time until its rebuild finishes."
)
# One table (singular forms, pending the user's approval).
DRY_RUN_ONE = (
    "Rebuilds 1 table. Its replica table keeps its data as of its Last updated time until its "
    "rebuild finishes."
)
STARTED_QUEUED = "Started {lanes} rebuilds; {queued} queued behind them."
STARTED_ALL = "Started {n} rebuilds."
STARTED_ONE = "Started 1 rebuild."
STARTED_ONE_QUEUED = "Started 1 rebuild; {queued} queued behind it."
# S22: a backfill Flight on a release before LANES_RELEASE.
OLD_RELEASE = (
    "This source's backfill Flight is on {version}, which can't run rebuilds side by side, so "
    'this started one rebuild ({still} still queued). Use the "Resync all queued tables" '
    "action again for the next one, or update the source's Flights to rebuild them side by side."
)
OLD_RELEASE_NONE = (
    "This source's backfill Flight is on {version}, which can't run rebuilds side by side, so "
    "this started one rebuild."
)
# S22b: no release could be read (a dev build, an unparsable value, no row or no read).
NO_RELEASE = (
    "This source's backfill Flight doesn't report a release that runs rebuilds side by side, so "
    'this started one rebuild ({still} still queued). Use the "Resync all queued tables" '
    "action again for the next one, or update the source's Flights to a release to rebuild them "
    "side by side."
)
NO_RELEASE_NONE = (
    "This source's backfill Flight doesn't report a release that runs rebuilds side by side, so "
    "this started one rebuild."
)


def plan(sized, lanes):
    """[(table, size)] in `lanes` lanes: largest first (ties by name) into the lightest lane
    (ties: the one with fewer tables, then the lower lane, so tables of unknown size, 0, still
    spread), then each lane smallest first. Empty lanes are left out."""
    bins = [[] for _ in range(max(1, min(lanes, len(sized))))]
    totals = [0] * len(bins)
    for table, size in sorted(sized, key=lambda t: (-(t[1] or 0), t[0])):
        i = min(range(len(bins)), key=lambda n: (totals[n], len(bins[n]), n))
        bins[i].append((table, size or 0))
        totals[i] += size or 0
    return [[t for t, _ in sorted(b, key=lambda t: (t[1], t[0]))] for b in bins if b]


def dry_run_text(n, lanes):
    """S15's dry run for `n` tables in `lanes` lanes."""
    return DRY_RUN_ONE if n == 1 else DRY_RUN.format(n=n, lanes=lanes)


def started_text(plan_):
    """S15's result for a started plan."""
    n = sum(len(lane) for lane in plan_)
    if n == 1:
        return STARTED_ONE
    if len(plan_) == 1:
        return STARTED_ONE_QUEUED.format(queued=n - 1)
    if n <= len(plan_):
        return STARTED_ALL.format(n=n)
    return STARTED_QUEUED.format(lanes=len(plan_), queued=n - len(plan_))


def fallback_text(version, queued):
    """S22 (a parsable release before LANES_RELEASE) or S22b (none), with `queued` tables left."""
    if version:
        text = OLD_RELEASE if queued else OLD_RELEASE_NONE
    else:
        text = NO_RELEASE if queued else NO_RELEASE_NONE
    return text.format(version=version, still="1 table" if queued == 1 else f"{queued} tables")


def release_ok(version):
    """(runs lanes, the version to name): a parsable release at or past LANES_RELEASE runs
    lanes; a parsable older one is named (S22); anything else (None, unparsable, a dev build)
    names nothing (S22b)."""
    ours = release_key(version)
    if ours is None:
        return False, None
    if ours >= release_key(LANES_RELEASE):
        return True, None
    return False, version


def sizes(execute, mirror_database, tables):
    """{table: estimated rows} for the mirror tables of `tables` (schema.table). A table with no
    matching mirror table gets 0, so tables of unknown size spread across the lanes by count
    (plan's tie-break)."""
    rows = execute(
        "SELECT schema_name||'.'||table_name,estimated_size FROM duckdb_tables() "
        "WHERE database_name=?",
        [mirror_database],
    ).fetchall()
    found = dict(rows)
    return {t: int(found.get(t) or 0) for t in tables}


# The record ---------------------------------------------------------------------------------


def _ops(con, store, source_id, database):
    return Ops(con, store, source_id, database)


def observe(con, store, source_id, database, active_tables):
    """(backfill version or None, queued tables of live lanes, stopped lane ids), best effort:
    an unreadable record reads as no lanes and no version (one rebuild, S22b). A lane is live
    while its running table has an active backfill (`active_tables`), or its last progress (else
    its start) is within IDLE_MINUTES."""
    ops = _ops(con, store, source_id, database)
    version, queued, stopped = None, set(), []
    try:
        if ops._attach() != "attached":
            return version, queued, stopped
        row = ops.execute(
            "SELECT package_version FROM {o}flights WHERE source_id=? AND command='backfill' "
            "ORDER BY written_at DESC NULLS LAST LIMIT 1",
            [source_id],
        ).fetchone()
        version = row[0] if row else None
    except Exception as exc:
        logger.warning("lanes: release read failed (%s)", type(exc).__name__)
        version = None
    try:
        rows = ops.execute(
            "SELECT lane_id,tables,running,coalesce(last_progress_at,started_at) "
            f">= current_timestamp - INTERVAL {IDLE_MINUTES} MINUTE "
            "FROM {o}backfill_lanes WHERE source_id=? AND ended_at IS NULL",
            [source_id],
        ).fetchall()
    except Exception as exc:
        logger.warning("lanes: record read failed (%s)", type(exc).__name__)
        return version, queued, stopped
    for lane_id, tables, running, recent in rows:
        try:
            order = json.loads(tables)
        except (TypeError, ValueError):
            continue
        if running in active_tables or recent:
            # The running table too: right after a hand-off or the trigger, its run may still be
            # PENDING, with no active backfill yet, and a repeat must not start it again.
            rest = order[order.index(running) :] if running in order else order
            queued.update(rest)
        else:
            stopped.append(lane_id)
    return version, queued, sorted(stopped)


def record_start(con, store, source_id, database, *, since, lanes):
    """The started lanes' rows ({lane_id: [tables]}), one statement per lane. Best effort."""

    def write():
        for lane_id, tables in lanes.items():
            ops.execute(
                "INSERT INTO {o}backfill_lanes (source_id,lane_id,started_at,tables,running) "
                "VALUES (?,?,?::TIMESTAMPTZ,?,?) ON CONFLICT DO NOTHING",
                [source_id, lane_id, since, json.dumps(tables), tables[0]],
            )

    ops = _ops(con, store, source_id, database)
    return ops.report(BACKFILL_LANES, write)


def record_stopped(con, store, source_id, database, lane_ids):
    """Mark idle lanes stopped (only while still open). Best effort."""

    def write():
        ops.execute(
            "UPDATE {o}backfill_lanes SET ended_at=current_timestamp,end_reason='stopped' "
            "WHERE source_id=? AND lane_id IN (SELECT unnest(?::VARCHAR[])) AND ended_at IS NULL",
            [source_id, list(lane_ids)],
        )

    ops = _ops(con, store, source_id, database)
    return ops.report(BACKFILL_LANES, write)


def lane_ended(con, store, source_id, database, lane_id):
    """Whether the lane's row is ended (marked stopped while this run sat unstarted): the run
    then hands nothing off. False when it can't tell (the hand-off goes ahead, as without a
    record)."""
    ops = _ops(con, store, source_id, database)
    try:
        if ops._attach() != "attached":
            return False
        row = ops.execute(
            "SELECT ended_at IS NOT NULL FROM {o}backfill_lanes WHERE source_id=? AND lane_id=?",
            [source_id, lane_id],
        ).fetchone()
        return bool(row and row[0])
    except Exception as exc:
        logger.warning("lanes: record read failed (%s)", type(exc).__name__)
        return False


def record_handoff(con, store, source_id, database, lane_id, outcome, running):
    """After a run's hand-off: `handed_off` moves `running` to the next table; `empty` (or the
    lane's last table) ends it `done`; `handoff_failed` ends it so. Only an open row changes."""
    if outcome == "handed_off":
        sql = "running=?,last_progress_at=current_timestamp"
        params = [running]
    elif outcome in ("empty", "handoff_failed"):
        sql = "ended_at=current_timestamp,end_reason=?"
        params = ["done" if outcome == "empty" else "handoff_failed"]
    else:
        return None

    def write():
        ops.execute(
            f"UPDATE {{o}}backfill_lanes SET {sql} WHERE source_id=? AND lane_id=? "
            "AND ended_at IS NULL",
            [*params, source_id, lane_id],
        )

    ops = _ops(con, store, source_id, database)
    return ops.report(BACKFILL_LANES, write)

"""resync-all's lanes on real PostgreSQL and a local store: tables that already have a generation
(every table needing a resync has its old one) are each rebuilt by their lane.

Before the lane scope, the hand-off counted any generation as started, so a lane rebuilt only its
first table and skipped the rest of its queue."""

import pytest
from test_initialize_race import SELF_ID, _drive, _published, keyed_tables

from cdc_flight import cli
from cdc_flight.core.backfill import lanes
from cdc_flight.core.backfill.backfill import Backfill
from cdc_flight.core.log.ingest import run_once
from cdc_flight.core.runtime.chain import BackfillChain, hand_off
from cdc_flight.sources.postgres.adapter import PostgresAdapter

NAMES = ("r1", "r2", "r3", "r4", "r5")


@pytest.fixture
def five(stores):
    yield from keyed_tables(stores, NAMES)


def _lane(backfill, lane, step, managed, order, *, since, lane_id):
    """A lane as the Flights run it: each table's chain, then the hand-off, passing on exactly
    what the trigger carries (the lane keys included, as config)."""
    env = {
        "MOTHERDUCK_FLIGHT_ID": SELF_ID,
        "CDC_BACKFILL_QUEUE": ",".join(lane[1:]),
        "CDC_BACKFILL_LANE_SINCE": since,
        "CDC_BACKFILL_LANE_ID": lane_id,
    }
    table = lane[0]
    while table:
        order.append(table)
        _drive(backfill, table, step, start=True)
        chain = BackfillChain.from_env(table, env)
        handed = []
        outcome, _ = hand_off(
            chain, managed, lambda target, o: handed.append(o) or 1,
            lambda t: cli.has_generation(backfill, t, chain.lane_since),
        )  # fmt: skip
        if outcome != "handed_off":
            return
        env = {"MOTHERDUCK_FLIGHT_ID": SELF_ID, **handed[0]}
        table = env["CDC_BACKFILL_TABLE"]


def _now(con):
    return con.execute(
        "SELECT strftime(current_timestamp AT TIME ZONE 'UTC','%Y-%m-%dT%H:%M:%S.%fZ')"
    ).fetchone()[0]


def _rebuilt_since(con, config, since):
    """relation id -> published (or since replaced) generations created since `since`."""
    return dict(
        con.execute(
            f'SELECT relation_id, count(*) FROM "{config.mirror_database}"._cdc.generations '
            "WHERE created_at >= ?::TIMESTAMPTZ AND state IN ('published','replaced') GROUP BY ALL",
            [since],
        ).fetchall()
    )


def _first_backfill(backfill, tables, step):
    for table in tables:
        _drive(backfill, table, step, start=True)


def test_two_lanes_rebuild_all_five_tables_that_already_have_a_generation(five):
    """The regression: 5 tables, 2 lanes, all 5 rebuilt (each has its old generation)."""
    source, tables, ingest, log, config, con = five
    backfill = Backfill(con, config, adapter=PostgresAdapter())
    backfill.initialize()
    try:
        step = lambda: run_once(ingest, log, adapter=PostgresAdapter())  # noqa: E731
        _first_backfill(backfill, tables, step)
        since = _now(con)
        assert all(cli.has_generation(backfill, t) for t in tables)  # unscoped: any counts
        assert not any(cli.has_generation(backfill, t, since) for t in tables)
        plan = lanes.plan([(t, 0) for t in tables], 2)
        assert [len(lane) for lane in plan] == [3, 2]
        order = []
        for i, lane in enumerate(plan):
            _lane(backfill, lane, step, set(tables), order, since=since, lane_id=f"run:{i}")
        assert sorted(order) == sorted(tables)
        assert sorted(_rebuilt_since(con, config, since).values()) == [1] * 5
        assert sorted(_published(con, config).values()) == [1] * 5
    finally:
        backfill.close()


def test_a_queued_table_whose_own_resync_failed_after_the_lane_began_is_still_rebuilt(five):
    """A manual resync of a queued table that failed (here abandoned) after the lane began doesn't
    count as started: the lane still rebuilds it. One that published since is skipped."""
    source, tables, ingest, log, config, con = five
    backfill = Backfill(con, config, adapter=PostgresAdapter())
    backfill.initialize()
    try:
        step = lambda: run_once(ingest, log, adapter=PostgresAdapter())  # noqa: E731
        _first_backfill(backfill, tables, step)
        since = _now(con)
        failed, done = tables[2], tables[3]
        backfill.run_table(failed, max_chunks=1, start=True)
        backfill.abandon(failed)
        _drive(backfill, done, step, start=True)  # rebuilt by hand since the lane began
        assert not cli.has_generation(backfill, failed, since)
        assert cli.has_generation(backfill, done, since)
        order = []
        _lane(backfill, list(tables), step, set(tables), order, since=since, lane_id="run:0")
        assert order == [t for t in tables if t != done]
        rebuilt = _rebuilt_since(con, config, since)
        assert sorted(rebuilt.values()) == [1] * 5  # `done` by hand, the other four by the lane
    finally:
        backfill.close()

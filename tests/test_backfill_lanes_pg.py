"""setup's backfill lanes on real PostgreSQL and a local store: a lane run end to end, and a
duplicated lane that still backfills each table exactly once. (Backfills of different tables at
once, and two first runs initializing a new store together, are in test_initialize_race.py.)"""

from test_initialize_race import SELF_ID, _drive, _published, three  # noqa: F401  (fixture)

from cdc_flight.core.backfill.backfill import Backfill
from cdc_flight.core.log.ingest import run_once
from cdc_flight.core.runtime.chain import BackfillChain, hand_off
from cdc_flight.sources.postgres.adapter import PostgresAdapter


def _run_lane(backfill, lane, ingest_step, managed, order, *, start=True):
    """A lane as the Flights run it: each table's chain, then hand_off to the next, passing on
    exactly what the handoff trigger carries."""
    queue, table = tuple(lane[1:]), lane[0]
    while table:
        order.append(table)
        _drive(backfill, table, ingest_step, start=start)
        chain = BackfillChain("x", self_flight_id=SELF_ID, queue=queue)
        handed = []
        outcome, _ = hand_off(
            chain, managed, lambda target, o: handed.append(o) or 1,
            lambda t: bool(backfill.execute(
                "SELECT count(*) FROM {m}generations WHERE relation_id=?",
                [backfill.registered(t, append_ok=True)[0]],
            ).fetchone()[0]),
        )  # fmt: skip
        if outcome != "handed_off":
            return
        nxt = handed[0]
        table, start = nxt["CDC_BACKFILL_TABLE"], nxt["CDC_BACKFILL_START"] == "1"
        queue = tuple(q for q in nxt["CDC_BACKFILL_QUEUE"].split(",") if q)


def test_a_lane_backfills_its_tables_in_order_one_at_a_time(three):  # noqa: F811
    source, tables, ingest, log, config, con = three
    backfill = Backfill(con, config, adapter=PostgresAdapter())
    backfill.initialize()
    try:
        order = []
        _run_lane(backfill, list(tables), lambda: run_once(ingest, log, adapter=PostgresAdapter()),
                  set(tables), order)  # fmt: skip
        assert order == list(tables)
        assert sorted(_published(con, config).values()) == [1, 1, 1]
    finally:
        backfill.close()


def test_a_duplicated_lane_still_backfills_each_table_exactly_once(three):  # noqa: F811
    """The same lane's head triggered twice at once (an ambiguous trigger, or a manual queued
    run): the second start joins the first's generation, and the copy whose chain ends second
    skips every table the first already backfilled."""
    source, tables, ingest, log, config, con = three
    backfill = Backfill(con, config, adapter=PostgresAdapter())
    backfill.initialize()
    try:
        step = lambda: run_once(ingest, log, adapter=PostgresAdapter())  # noqa: E731
        head = backfill.run_table(tables[0], max_chunks=1, start=True)  # copy A's first run
        dup = backfill.run_table(tables[0], max_chunks=1, start=True)  # copy B's, at once
        assert dup.generation == head.generation  # joined, not a second generation
        first, second = [], []
        _run_lane(backfill, list(tables), step, set(tables), first, start=False)
        _run_lane(backfill, list(tables), step, set(tables), second, start=False)
        assert first == list(tables) and second == [tables[0]]
        assert sorted(_published(con, config).values()) == [1, 1, 1]
    finally:
        backfill.close()

"""Setup's queue hooks on a real source: what `start` stores, the run it starts (through
`backfill_main` with exactly that config) and what `status` reads back."""

import pytest
from test_actions_queue_worker import start_backfill
from test_backfill import populated  # noqa: F401 (fixture)
from test_backfill_worker import CommandConnection, Flight

from cdc_flight.core.backfill import queue
from cdc_flight.core.setup import read_actions
from cdc_flight.deploy import setup_flight

pytestmark = pytest.mark.postgres


class SetupConnection(CommandConnection):
    """Setup's connection: the databases are the fixtures', and a Flight run is recorded."""

    def __init__(self, con):
        super().__init__(con)
        self.runs = []

    def execute(self, statement, *args):
        if statement == setup_flight.RUN_FLIGHT_SQL:
            flight, keys, values = args[0]
            self.runs.append(dict(zip(keys, values, strict=True)))
            return self.con.execute("SELECT 1")
        return super().execute(statement, *args)


@pytest.fixture
def setup(stores, populated, monkeypatch):  # noqa: F811
    source, _, ingest, log, backfill = populated
    runs = Flight(backfill, ingest, log)
    con = SetupConnection(backfill.con)
    config = backfill.config

    def queue_store(_, source_id):
        return queue.QueueStore(con, config.database, config.source_id, config.mirror_database)

    monkeypatch.setattr(setup_flight, "_queue_store", queue_store)
    monkeypatch.setattr(setup_flight, "_attach", lambda *a: True)
    monkeypatch.setattr(setup_flight, "_flight_of", lambda *a: "flight")
    yield runs, con, source


def test_start_stores_each_table_once_and_its_worker_claims_one(setup, monkeypatch):
    runs, con, source = setup
    tables = [f"{source.schema}.big", f"{source.schema}.pairs"]
    ask = setup_flight.make_queue_backfills(con, "owner")
    assert ask("shop", tables, "batch-1") == (tables, [], {})
    assert ask("shop", tables, "batch-2") == ([], tables, {})  # a resumed start asks for none
    assert runs.requests() == [("big", "queued"), ("pairs", "queued")]
    seen = setup_flight.make_queue_requests(con)("shop")
    assert seen == {table: ("queued", None, None) for table in tables}
    assert setup_flight.make_trigger_worker(con, "owner")("shop") == ("flight", 1)
    [config] = con.runs
    start_backfill(runs, config, monkeypatch)
    assert sorted(state for _, state in runs.requests()) == ["queued", "running"]


def test_below_the_queue_level_start_keeps_its_lanes(setup):
    runs, con, source = setup
    runs.backfill.execute("DELETE FROM {s}releases")
    tables = [f"{source.schema}.big"]
    assert setup_flight.make_queue_backfills(con, "owner")("shop", tables, "b") is None
    assert runs.requests() == []


def test_a_held_table_is_not_reported_queued_and_status_says_it_is_held(setup):
    runs, con, source = setup
    big, pairs = tables = [f"{source.schema}.big", f"{source.schema}.pairs"]
    runs.backfill.execute("UPDATE {s}tables SET held_reason='dropped' WHERE table_name='pairs'")
    queued, left, refused = setup_flight.make_queue_backfills(con, "owner")("shop", tables, "b")
    assert (queued, left, list(refused)) == ([big], [], [pairs]) and "held" in refused[pairs]
    requests = setup_flight.make_queue_requests(con)("shop")
    states = read_actions.backfill_states(tables, {}, [], requests)
    assert [(s["state"], s["text"]) for s in states] == [
        ("waiting", read_actions.BACKFILL_WAITING.format(table=big)),
        ("failed", read_actions.BACKFILL_HELD.format(table=pairs)),
    ]


def test_start_queues_into_a_mirror_no_run_has_touched(setup, monkeypatch):
    runs, con, source = setup
    con.execute(f'DROP SCHEMA "{runs.backfill.config.mirror_database}"._cdc CASCADE')
    tables = [f"{source.schema}.big", f"{source.schema}.pairs"]
    assert setup_flight.make_queue_backfills(con, "owner")("shop", tables, "b")[0] == tables
    setup_flight.make_trigger_worker(con, "owner")("shop")
    start_backfill(runs, con.runs[0], monkeypatch)
    assert sorted(state for _, state in runs.requests()) == ["queued", "running"]


def test_status_reads_no_queue_below_the_level_and_nothing_before_a_request(setup):
    runs, con, _ = setup
    read = setup_flight.make_queue_requests(con)
    con.execute(f'DROP TABLE "{runs.backfill.config.mirror_database}"._cdc.backfill_requests')
    assert read("shop") == {}  # the level is recorded, no request was ever stored
    runs.backfill.execute("DELETE FROM {s}releases")
    assert read("shop") is None

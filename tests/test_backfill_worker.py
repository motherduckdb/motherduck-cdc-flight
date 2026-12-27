"""One backfill run on the queue (core.backfill.worker), on a source whose backfill and apply
releases have it: chains, the other entry modes, and what each outcome does to the request."""

import time
from types import SimpleNamespace

import duckdb
import psycopg2
import pytest
from test_backfill import populated  # noqa: F401 (fixture)

from cdc_flight import cli
from cdc_flight.core.apply.apply import ApplyError
from cdc_flight.core.backfill import backfill as backfill_mod
from cdc_flight.core.backfill import concurrency, queue, queue_spec, worker
from cdc_flight.core.backfill.step import BackfillState
from cdc_flight.core.log.ingest import run_once
from cdc_flight.core.ops import ops_apply
from cdc_flight.core.ops.releases import QUEUE
from cdc_flight.core.runtime.chain import BackfillChain, ConfigError
from cdc_flight.sources.postgres.adapter import PostgresAdapter
from cdc_flight.sources.postgres.preflight import query

SELF_ID = "11111111-2222-3333-4444-555555555555"

pytestmark = pytest.mark.postgres


class Flight:
    """The backfill Flight as the queue uses it: each trigger is a later run."""

    def __init__(self, backfill, ingest, log):
        self.backfill, self.ingest, self.log = backfill, ingest, log
        self.triggered, self.states, self.codes = [], [], []
        queue.initialize(backfill)
        for command in ("backfill", "apply"):
            backfill.execute(
                "INSERT OR REPLACE INTO {s}releases (command,keyless_guard) VALUES (?,?)",
                [command, QUEUE],
            )
        assert queue.enabled(backfill)

    def run(self, overrides=None, *, table="", abandon=False):
        """One run with `overrides` as its config; returns (exit code, state)."""
        environ = {
            "MOTHERDUCK_FLIGHT_ID": SELF_ID,
            "CDC_BACKFILL_RETRIGGER_DELAY_SECONDS": "0",
            **(overrides or {}),
        }
        table = table or environ.get("CDC_BACKFILL_TABLE", "")
        chain = BackfillChain.from_env(table, environ)
        types = environ.get("CDC_BACKFILL_TYPES") or None
        state = BackfillState()

        def trigger(config):
            self.triggered.append(config)
            return ("run", len(self.triggered))

        try:
            code, _ = worker.work(
                state,
                self.backfill.con,
                self.backfill.config,
                adapter=PostgresAdapter(),
                asked=worker.entry(table, chain, abandon, types, environ),
                chain=chain,
                run_id=f"run{len(self.states)}",
                started=time.monotonic(),
                query=query,
                trigger=trigger,
            )
        except SystemExit as exc:
            code = exc.code
        self.states.append(state)
        self.codes.append(code)
        return code, state

    def drain(self, limit=200):
        """Run every triggered run, ingest advancing between them."""
        for _ in range(limit):
            if not self.triggered:
                return
            self.run(self.triggered.pop(0))
            assert run_once(self.ingest, self.log, adapter=PostgresAdapter()).status == "drained"
        raise AssertionError("the queue did not drain")

    def requests(self):
        rows = self.backfill.execute(
            "SELECT table_name,state FROM {m}backfill_requests ORDER BY table_name,created_at"
        ).fetchall()
        return [(name, state) for name, state in rows]


@pytest.fixture
def flight(stores, populated):  # noqa: F811
    source, _, ingest, log, backfill = populated
    yield Flight(backfill, ingest, log), source


def ask(backfill, *tables, types=None, batch="b"):
    return queue.enqueue(
        backfill, [queue.Ask(t, types) for t in tables], batch_id=batch, action="t", actor="t"
    )


def test_workers_drain_the_queue_and_chain_by_claim(flight):
    runs, source = flight
    ask(runs.backfill, f"{source.schema}.big", f"{source.schema}.pairs")
    code, state = runs.run({"CDC_BACKFILL_WORKER": "1"})
    assert code == 0 and state.table
    # A free slot and another request: a second worker, naming no table.
    assert {"CDC_BACKFILL_WORKER": "1"}.items() <= runs.triggered[0].items()
    assert "CDC_BACKFILL_TABLE" not in runs.triggered[0]
    successors = [t for t in runs.triggered if "CDC_BACKFILL_REQUEST" in t]
    assert successors and "CDC_BACKFILL_TABLE" not in successors[0]
    runs.drain()
    assert runs.requests() == [("big", "complete"), ("pairs", "complete")]
    assert runs.run({"CDC_BACKFILL_WORKER": "1"})[1].silent  # idle: no run row


def test_a_spent_token_does_nothing(flight):
    runs, source = flight
    ask(runs.backfill, f"{source.schema}.big")
    runs.run({"CDC_BACKFILL_WORKER": "1"})
    successor = next(t for t in runs.triggered if "CDC_BACKFILL_REQUEST" in t)
    runs.triggered.clear()
    runs.run(successor)
    runs.triggered.clear()
    assert runs.run(successor)[1].silent and not runs.triggered


def test_a_cancel_waiting_on_the_next_run_is_finished_by_it(flight):
    runs, source = flight
    ask(runs.backfill, f"{source.schema}.big")
    runs.run({"CDC_BACKFILL_WORKER": "1"})
    successor = next(t for t in runs.triggered if "CDC_BACKFILL_REQUEST" in t)
    cancelled = queue.cancel(runs.backfill, end=queue.ender(runs.backfill, "cancel"))
    assert [c.outcome for c in cancelled] == ["cancelling"]
    runs.triggered.clear()
    runs.run(successor)
    assert runs.requests() == [("big", "cancelled")]
    assert runs.backfill.execute("SELECT state FROM {m}generations").fetchall() == [("abandoned",)]


def test_a_table_named_by_hand_is_enqueued_and_claimed(flight):
    runs, source = flight
    big = f"{source.schema}.big"
    code, state = runs.run(table=big)
    assert code == 0 and state.table == big
    runs.drain()
    assert runs.requests() == [("big", "complete")]


def test_a_refused_table_named_by_hand_exits_2(flight):
    runs, source = flight
    runs.backfill.execute("UPDATE {s}tables SET held_reason='removed' WHERE table_name='big'")
    assert runs.run(table=f"{source.schema}.big")[0] == 2
    assert runs.requests() == []


def test_an_older_chains_resume_is_taken_into_the_queue(flight):
    """A 0.5.x run's successor: the table, START=0, no request. Its generation is adopted."""
    runs, source = flight
    big = f"{source.schema}.big"
    old = runs.backfill.run_table(big, max_chunks=1)
    code, state = runs.run({"CDC_BACKFILL_TABLE": big, "CDC_BACKFILL_START": "0"})
    assert code == 0 and state.result.generation == old.generation
    runs.drain()
    assert runs.requests() == [("big", "complete")]
    nothing = runs.run({"CDC_BACKFILL_TABLE": big, "CDC_BACKFILL_START": "0"})
    assert nothing[1].silent and runs.requests() == [("big", "complete")]


def test_an_older_lanes_queue_is_imported_once(flight):
    runs, source = flight
    big, pairs = f"{source.schema}.big", f"{source.schema}.pairs"
    lane = {"CDC_BACKFILL_TABLE": big, "CDC_BACKFILL_QUEUE": pairs}
    runs.run(lane)
    runs.run(lane)  # a duplicated trigger
    batches = runs.backfill.execute(
        "SELECT count(*) FROM {m}backfill_batches WHERE action='import'"
    ).fetchone()
    assert batches == (1,)
    assert all("CDC_BACKFILL_QUEUE" not in t for t in runs.triggered)
    runs.drain()
    assert runs.requests() == [("big", "complete"), ("pairs", "complete")]


def test_a_generation_that_does_not_meet_the_request_is_not_linked(flight, monkeypatch):
    """Another run's generation, found at the start, that this request would not resume."""
    runs, source = flight
    big = f"{source.schema}.big"
    ask(runs.backfill, big)
    taken = queue.claim(
        runs.backfill,
        run_id="w",
        limit=2,
        compatible=runs.backfill.compatible,
        end=queue.ender(runs.backfill, "w"),
    )
    other = runs.backfill.run_table(big, max_chunks=1)
    monkeypatch.setattr(runs.backfill, "compatible", lambda gen: False)
    state = BackfillState()
    mine = worker.Worker(state, runs.backfill, BackfillChain(big), "w", None)
    assert mine.settle(taken, other) == (0, None)
    row = runs.backfill.execute(
        "SELECT state,reason_code,generation_id FROM {m}backfill_requests"
    ).fetchone()
    assert row == ("retry_wait", "incompatible", None)


@pytest.mark.parametrize(
    "raised,state",
    [
        (ApplyError("no key"), ("blocked", "refused", 0)),
        (OSError("boom"), ("retry_wait", "OSError", 1)),
        (queue.LeaseBusy("busy"), ("retry_wait", "LeaseBusy", 0)),
    ],
)
def test_a_run_that_raises_is_recorded_on_its_request(flight, monkeypatch, raised, state):
    runs, source = flight
    ask(runs.backfill, f"{source.schema}.big")

    def fail(*args, **kwargs):
        raise raised

    monkeypatch.setattr(backfill_mod.Backfill, "run_table", fail)
    with pytest.raises(type(raised)):
        runs.run({"CDC_BACKFILL_WORKER": "1"})
    row = runs.backfill.execute(
        "SELECT state,reason_code,attempts FROM {m}backfill_requests"
    ).fetchone()
    assert row == state


def test_abandon_cancels_the_request(flight):
    runs, source = flight
    big = f"{source.schema}.big"
    ask(runs.backfill, big)
    code, state = runs.run(table=big, abandon=True)
    assert code == 0 and state.abandoned and runs.requests() == [("big", "cancelled")]


def test_a_malformed_hand_off_is_refused():
    with pytest.raises(ConfigError):
        worker.entry("", BackfillChain(""), False, None, {"CDC_BACKFILL_REQUEST": "abc"})


def test_compatible_follows_the_current_settings(flight):
    runs, source = flight
    big = f"{source.schema}.big"
    runs.backfill.run_table(big, max_chunks=1)
    gen = runs.backfill.active(runs.backfill.registered(big)[0])
    assert runs.backfill.compatible(gen)
    for changed in ({"key_version": gen["key_version"] + 1}, {"deletes": "soft"}):
        assert not runs.backfill.compatible(gen | changed)


def test_a_runs_own_failure_blocks_its_request_even_when_it_changes_the_key(flight):
    """The failure is the run's own generation's, whatever a new one would now look like."""
    runs, source = flight
    pairs = f"{source.schema}.pairs"
    ask(runs.backfill, pairs)
    runs.run({"CDC_BACKFILL_WORKER": "1"})
    successor = next(t for t in runs.triggered if "CDC_BACKFILL_REQUEST" in t)
    runs.triggered.clear()
    source.execute("ALTER TABLE pairs DROP CONSTRAINT pairs_pkey")
    source.execute("ALTER TABLE pairs ADD PRIMARY KEY (a, b, v)")
    source.execute("INSERT INTO pairs SELECT a, b, v + 1000 FROM pairs WHERE a=1")
    assert run_once(runs.ingest, runs.log, adapter=PostgresAdapter()).status == "drained"
    code, state = runs.run(successor)
    assert state.result.status == "failed" and code == 2, state.result
    assert runs.requests() == [("pairs", "blocked")]
    assert runs.backfill.execute("SELECT state,failure_code FROM {m}generations").fetchall() == [
        ("failed", "key_changed")
    ]


def test_a_cancel_during_a_run_that_raises_is_finished(flight, monkeypatch):
    runs, source = flight
    big = f"{source.schema}.big"
    ask(runs.backfill, big)
    start = backfill_mod.Backfill.run_table

    def cancel_then_fail(backfill, *args, **kwargs):
        start(backfill, *args, **kwargs)
        queue.cancel(backfill, end=queue.ender(backfill, "cancel"))
        raise OSError("boom")

    monkeypatch.setattr(backfill_mod.Backfill, "run_table", cancel_then_fail)
    with pytest.raises(OSError):
        runs.run({"CDC_BACKFILL_WORKER": "1"})
    assert runs.requests() == [("big", "cancelled")]


def test_a_resume_of_a_held_table_fails_it_and_claims_nothing_else(flight):
    runs, source = flight
    big, pairs = f"{source.schema}.big", f"{source.schema}.pairs"
    runs.backfill.run_table(big, max_chunks=1)
    ask(runs.backfill, pairs)
    runs.backfill.execute(
        "UPDATE {s}tables SET held_reason='source_missing' WHERE table_name='big'"
    )
    code, _ = runs.run({"CDC_BACKFILL_TABLE": big, "CDC_BACKFILL_START": "0"})
    assert code == 2 and runs.requests() == [("pairs", "queued")]
    assert runs.backfill.execute("SELECT state,failure_code FROM {m}generations").fetchall() == [
        ("failed", "source_held")
    ]


def test_native_types_by_hand_ask_for_nothing_in_particular(flight):
    runs, source = flight
    big = f"{source.schema}.big"
    assert runs.run({"CDC_BACKFILL_TABLE": big, "CDC_BACKFILL_TYPES": "native"})[0] == 0
    types = runs.backfill.execute("SELECT types FROM {m}backfill_requests").fetchall()
    assert types == [(None,)]


def test_a_refusal_over_an_active_generation_counts(flight, monkeypatch):
    runs, source = flight
    big = f"{source.schema}.big"
    runs.backfill.run_table(big, max_chunks=1)

    def refuse(*args, **kwargs):
        raise ApplyError("no")

    monkeypatch.setattr(backfill_mod.Backfill, "run_table", refuse)
    ask(runs.backfill, big)
    with pytest.raises(ApplyError):
        runs.run({"CDC_BACKFILL_WORKER": "1"})
    row = runs.backfill.execute("SELECT state,attempts FROM {m}backfill_requests").fetchone()
    assert row == ("retry_wait", 1)


def test_a_failing_ramp_up_read_never_fails_the_run(flight, monkeypatch):
    runs, source = flight
    ask(runs.backfill, f"{source.schema}.big")

    def broken(*args):
        raise OSError("boom")

    monkeypatch.setattr(queue, "wanted", broken)
    assert runs.run({"CDC_BACKFILL_WORKER": "1"})[0] == 0


def test_a_worker_that_cannot_reach_the_source_starts_no_other(flight, monkeypatch):
    """Otherwise each worker starts the next before it fails, around apply's wake back-off."""
    runs, source = flight
    ask(runs.backfill, f"{source.schema}.big", f"{source.schema}.pairs")

    def unreachable(*args, **kwargs):
        raise psycopg2.OperationalError("could not connect")

    monkeypatch.setattr(PostgresAdapter, "connect", unreachable)
    # One wake, one failing run: each takes the next request due and starts nothing.
    for states in (["queued", "retry_wait"], ["retry_wait", "retry_wait"]):
        with pytest.raises(psycopg2.OperationalError):
            runs.run(dict(queue_spec.WORKER_CONFIG))
        assert runs.triggered == []
        assert sorted(state for _, state in runs.requests()) == states
    assert runs.run(dict(queue_spec.WORKER_CONFIG))[1].silent and not runs.triggered


def test_a_source_wide_stop_while_connecting_leaves_the_request(flight, monkeypatch):
    runs, source = flight
    ask(runs.backfill, f"{source.schema}.big")

    def refused(*args, **kwargs):
        raise ConfigError("bad config")

    monkeypatch.setattr(PostgresAdapter, "connect", refused)
    with pytest.raises(ConfigError):
        runs.run(dict(queue_spec.WORKER_CONFIG))
    assert runs.requests() == [("big", "running")] and not runs.triggered
    attempts = runs.backfill.execute(
        "SELECT attempts,failures FROM {m}backfill_requests"
    ).fetchone()
    assert attempts == (0, 0)


def test_a_hand_off_that_ends_without_a_claim_starts_a_worker(flight):
    runs, source = flight
    ask(runs.backfill, f"{source.schema}.big")
    runs.run({"CDC_BACKFILL_WORKER": "1"})
    successor = next(t for t in runs.triggered if "CDC_BACKFILL_REQUEST" in t)
    queue.cancel(runs.backfill, end=queue.ender(runs.backfill, "cancel"))
    ask(runs.backfill, f"{source.schema}.pairs", batch="c")
    runs.triggered.clear()
    runs.run(successor)
    assert [t.get("CDC_BACKFILL_WORKER") for t in runs.triggered] == ["1"]


class CommandConnection:
    """The fixture's connection as `backfill_main` opens its own: both databases are attached
    already, and closing it leaves the test's open."""

    def __init__(self, con):
        self.con = con

    def execute(self, statement, *args):
        if statement.startswith(("ATTACH", "CREATE DATABASE")):
            return self
        return self.con.execute(statement, *args)

    def __getattr__(self, name):
        return getattr(self.con, name)

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass


class CommandDuckDB:
    """`duckdb` as cli sees it, with `connect` giving the test's connection."""

    def __init__(self, con):
        self.con = con

    def connect(self, *args, **kwargs):
        return CommandConnection(self.con)

    def __getattr__(self, name):
        return getattr(duckdb, name)


@pytest.mark.parametrize("config", [dict(queue_spec.WORKER_CONFIG), {}])
def test_the_command_started_with_the_worker_config_claims_the_next_request(
    flight, monkeypatch, config
):
    """The callers' contract (queue_spec.WORKER_CONFIG), through `backfill_main` itself."""
    runs, source = flight
    ask(runs.backfill, f"{source.schema}.big")
    environ = {"MOTHERDUCK_FLIGHT_ID": SELF_ID, "CDC_BACKFILL_RETRIGGER_DELAY_SECONDS": "0"}
    for name, value in {**environ, **config}.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(cli.BackfillConfig, "from_env", lambda: runs.backfill.config)
    # The command's own reference: patching duckdb.connect would reach the fixtures' teardown.
    monkeypatch.setattr(cli, "duckdb", CommandDuckDB(runs.backfill.con))
    monkeypatch.setattr(cli, "run_flight", lambda *a: ("run", 1))
    monkeypatch.setattr(cli, "flush_logs", lambda *a, **k: None)
    monkeypatch.setattr(ops_apply, "report_backfill", lambda *a, **k: None)
    command = SimpleNamespace(command="backfill", table="", abandon=False)
    if not config:
        with pytest.raises(SystemExit):  # no table and not a worker: refused before connecting
            cli.backfill_main(command)
        assert runs.requests() == [("big", "queued")]
        return
    cli.backfill_main(command)
    assert runs.requests() == [("big", "running")]


# What a run leaves behind it -------------------------------------------------------------------


@pytest.mark.parametrize("limit", [1, 2])
def test_a_refused_table_still_hands_on(flight, monkeypatch, limit):
    """A copy that raises after connecting starts another worker, so the tables behind it
    don't wait for apply's wake, whose back-off would double on each refused one."""
    runs, source = flight
    monkeypatch.setattr(concurrency, "limit", lambda: limit)
    big, pairs = f"{source.schema}.big", f"{source.schema}.pairs"
    ask(runs.backfill, big, pairs)
    runs.backfill.execute(
        "UPDATE {m}backfill_requests SET size_estimate=1 WHERE table_name='pairs'"
    )
    real, refused = backfill_mod.Backfill.run_table, []

    def run_table(self, table, *args, **kwargs):
        if table == big:
            refused.append(table)
            raise ApplyError("row security hides rows")
        return real(self, table, *args, **kwargs)

    monkeypatch.setattr(backfill_mod.Backfill, "run_table", run_table)
    with pytest.raises(ApplyError):
        runs.run({"CDC_BACKFILL_WORKER": "1"})
    assert runs.triggered and len(refused) == 1
    runs.drain()
    assert runs.requests() == [("big", "blocked"), ("pairs", "complete")]

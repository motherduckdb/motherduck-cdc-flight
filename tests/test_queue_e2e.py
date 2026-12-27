"""The durable backfill queue switched on, end to end on a real source: an action enqueues,
backfill runs claim and copy and start each other, apply runs wake the queue, each command
started with exactly the config the one before it gave. The queue's release level is forced
in this test only; `Platform` stands in for MotherDuck's Flight runs."""

import dataclasses
import os
import uuid
from pathlib import Path
from types import SimpleNamespace

import conftest
import deploy_golden
import psycopg2
import pytest
from test_action_flight import BACKFILL_FLIGHT, dry, go
from test_backfill import Session
from test_backfill_worker import CommandConnection
from test_phase2 import assert_mirror_equals_source

from cdc_flight import cli
from cdc_flight.core.apply.apply_run import ApplyRun
from cdc_flight.core.backfill import backfill as backfill_mod
from cdc_flight.core.backfill import queue, queue_spec, worker
from cdc_flight.core.log.bootstrap import bootstrap_log
from cdc_flight.core.log.ingest import run_once
from cdc_flight.core.ops import ops_apply, releases
from cdc_flight.core.runtime.config import BackfillConfig, IngestConfig
from cdc_flight.core.setup import read_actions
from cdc_flight.deploy import deploy_flights, setup_flight
from cdc_flight.source import Source
from cdc_flight.sources.postgres.adapter import PostgresAdapter
from cdc_flight.sources.postgres.preflight import query

pytestmark = pytest.mark.postgres

NAMES = ("big", "pairs", "third")
MEMBERSHIP_FLIGHT = "22222222-3333-4444-5555-666666666666"


def baked(command):
    """The config a deploy bakes into `command`'s Flight, from the deploy's own code."""
    src = deploy_golden.load_variant(Path(__file__).resolve().parents[1], "example")
    ids = {"backfill": BACKFILL_FLIGHT, "table-membership": MEMBERSHIP_FLIGHT}
    values = deploy_flights.config_values(src, command, ids)
    return {key: value for key, value in values.items() if value}


class SetupConnection(CommandConnection):
    """Setup's connection: the databases are the platform's, and a Flight run it starts waits
    with the others."""

    def __init__(self, platform):
        super().__init__(platform.backfill.con)
        self.platform = platform

    def execute(self, statement, *args):
        if statement == setup_flight.RUN_FLIGHT_SQL:
            flight, keys, values = args[0]
            _, number = self.platform.trigger(flight, dict(zip(keys, values, strict=True)))
            return self.con.execute("SELECT ?", [number])
        return super().execute(statement, *args)


class Killed(BaseException):
    """The process is gone: nothing after it may write."""


class Platform:
    """The Flights of one source on the test's own databases. A started run waits in
    `pending` until `pump` runs it, ingest advancing after each."""

    def __init__(self, source, backfill, ingest, log, monkeypatch):
        self.source, self.backfill, self.ingest, self.log = source, backfill, ingest, log
        self.monkeypatch = monkeypatch
        self.pending, self.ran, self.most_slots = [], [], 0
        self.apply = ApplyRun(backfill.con, backfill.config)
        self.apply.initialize()
        self.writes = self.written = 0  # rounds of source writes still to make, and made
        self.during_copy = 0  # rounds made while a generation was still copying
        self.tables = tuple(f"{source.schema}.{name}" for name in NAMES)

    # Starting and running -----------------------------------------------------------------

    def trigger(self, target, overrides):
        self.most_slots = max(self.most_slots, self.slots())
        self.pending.append((target, dict(overrides)))
        return str(uuid.uuid4()), len(self.pending)

    def _command(self, command, environ, config):
        with self.monkeypatch.context() as m:  # `duckdb.connect` is the fixtures' teardown's too
            for name, value in environ.items():
                m.setenv(name, value)
            m.setattr(cli.BackfillConfig, "from_env", lambda: config)
            m.setattr(cli.ApplyConfig, "from_env", lambda: config)
            m.setattr(cli.duckdb, "connect", lambda *a: CommandConnection(self.backfill.con))
            m.setattr(cli, "run_flight", lambda con, target, o: self.trigger(target, o))
            m.setattr(cli, "flush_logs", lambda *a, **k: None)
            m.setattr(ops_apply, "report_backfill", lambda *a, **k: None)
            m.setattr(ops_apply, "report_apply", lambda *a, **k: None)
            args = SimpleNamespace(command=command, table="", abandon=False)
            try:
                (cli.backfill_main if command == "backfill" else cli.apply_main)(args)
            except SystemExit as exc:
                return exc.code
            return 0

    def run_backfill(self, overrides, config=None):
        environ = {
            **baked("backfill"),
            "MOTHERDUCK_FLIGHT_ID": BACKFILL_FLIGHT,
            "CDC_BACKFILL_RETRIGGER_DELAY_SECONDS": "0",
            **overrides,
        }
        return self._command("backfill", environ, config or self.backfill.config)

    def run_apply(self):
        """One scheduled apply run; returns the runs it started."""
        before = len(self.pending)
        environ = {**baked("apply"), "MOTHERDUCK_FLIGHT_ID": str(uuid.uuid4())}
        code = self._command("apply", environ, self.backfill.config)
        # 2: apply reports a held table, which these cases have only until a resync publishes.
        held = self.rows("SELECT count(*) FROM {m}apply_state WHERE state='needs_resync'")[0][0]
        assert code == 0 or (code == 2 and held), code
        return self.pending[before:]

    def ingest_once(self):
        assert run_once(self.ingest, self.log, adapter=PostgresAdapter()).status == "drained"

    def write(self):
        """Inserts, updates and deletes in every table, while a copy runs."""
        if not self.writes:
            return
        self.writes -= 1
        self.written += 1
        self.during_copy += bool(
            self.rows(
                "SELECT count(*) FROM {m}generations WHERE state IN ('snapshotting','catching_up')"
            )[0][0]
        )
        n = self.written
        for name in NAMES:
            self.other.execute(f"INSERT INTO {name} VALUES (%s,'new')", [1000 + n])
            self.other.execute(f"UPDATE {name} SET v='upd{n}' WHERE id=%s", [3 + n * 7])
            self.other.execute(f"DELETE FROM {name} WHERE id=%s", [5 + n * 11])

    def step(self):
        target, overrides = self.pending.pop(0)
        assert target == BACKFILL_FLIGHT, target
        code = self.run_backfill(overrides)
        self.ran.append((overrides, code))
        self.write()
        self.ingest_once()
        self.run_apply()  # the schedule's: it may wake the queue
        return code

    def step_first(self, matches):
        """Step the first pending run whose config `matches`, ahead of the others."""
        index = next(i for i, (_, config) in enumerate(self.pending) if matches(config))
        self.pending.insert(0, self.pending.pop(index))
        return self.step()

    def pump(self, limit=300):
        for _ in range(limit):
            if not self.pending:
                return
            self.step()
        raise AssertionError(f"the queue did not drain: {self.requests()}")

    # The owner's actions ------------------------------------------------------------------

    def action(self, **env):
        h = SimpleNamespace(
            apply=self.apply,
            config=self.backfill.config,
            store=SimpleNamespace(con=self.backfill.con),
        )
        preview = dry(h, **env)
        out = go(h, trigger=self.trigger, run_id=str(uuid.uuid4()), preview_id=preview, **env)
        assert out["status"] == "done", out
        return out

    def copy_all(self):
        """A first copy of every table, asked for one by one."""
        for table in self.tables:
            self.action(action="start-snapshot", table=table)

    def hold(self, *names):
        """The tables as apply leaves them when only a resync will do."""
        for name in names:
            self.backfill.execute(
                "UPDATE {m}apply_state SET state='needs_resync',held_since=current_timestamp "
                "WHERE relation_id=?",
                [self.apply.registered(f"{self.source.schema}.{name}")[0]],
            )

    # What happened ------------------------------------------------------------------------

    def rows(self, statement):
        return self.backfill.execute(statement).fetchall()

    def requests(self):
        return {
            name: state
            for name, state in self.rows(
                "SELECT table_name,state FROM {m}backfill_requests ORDER BY created_at"
            )
        }

    def slots(self):
        return self.rows(
            "SELECT count(*) FROM {m}backfill_requests "
            "WHERE state='running' AND claim_expires_at>current_timestamp"
        )[0][0]

    def assert_copied(self, *names):
        self.ingest_once()
        self.apply.run()
        for name in names or NAMES:
            assert_mirror_equals_source(self.apply, self.source, f"{self.source.schema}.{name}")


@pytest.fixture
def platform(stores, monkeypatch):
    dsn = os.getenv("CDC_TEST_PG_DSN")
    if not dsn:
        pytest.skip("set CDC_TEST_PG_DSN for real PostgreSQL probes")
    # The queue's release, for this test's store: every run records its own level.
    for command in ("backfill", "apply", "table-action", "table-membership"):
        monkeypatch.setitem(releases.STAMP, command, releases.QUEUE)
    s, _ = stores
    rows = conftest.md_size(stores, local=200, motherduck=120)
    with Source(dsn) as source:
        schema = source.schema
        source.execute("SET lock_timeout='20s'")
        for name in NAMES:
            source.execute(f"CREATE TABLE {name} (id int PRIMARY KEY, v text)")
            source.execute(f"ALTER TABLE {name} REPLICA IDENTITY FULL")
            source.execute(
                f"INSERT INTO {name} SELECT i, 'v' || i FROM generate_series(1, %s) i", [rows]
            )
        tables = tuple(f"{schema}.{name}" for name in NAMES)
        ingest = IngestConfig(
            "backfill",
            "pb_" + schema,
            "pb_" + schema,
            tables,
            heartbeat=schema + ".pulse",
            database=s.database.strip('"'),
            dsn=dsn,
            allow_local=True,
            flush_seconds=0.1,
            runtime_seconds=60,
        )
        config = BackfillConfig(
            "backfill",
            tables,
            database=s.database.strip('"'),
            mirror_database=s.mirror_database.strip('"'),
            heartbeat=ingest.heartbeat,
            chunk_rows=40,
            marker_wait_seconds=0,
            allow_local=True,
            dsn=dsn,
        )
        other = Session(dsn, schema)
        opened = []
        try:
            log, _ = bootstrap_log(s.con, ingest, create_objects=True, adapter=PostgresAdapter())
            ingest = log.config
            backfill = backfill_mod.Backfill(s.con, config, adapter=PostgresAdapter())
            backfill.initialize()
            opened.append(backfill)
            queue.initialize(backfill)
            built = Platform(source, backfill, ingest, log, monkeypatch)
            for command in ("backfill", "apply"):
                built.backfill.execute(
                    "INSERT OR REPLACE INTO {s}releases (command,keyless_guard) VALUES (?,?)",
                    [command, releases.QUEUE],
                )
            assert queue.enabled(backfill)
            built.other = other
            yield built
        finally:
            for b in opened:
                b.close()
            other.close()
            conftest.wait_slot_released(source.con, ingest.slot)
            query(
                source.con,
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                "WHERE slot_name=%s AND NOT active",
                [ingest.slot],
            )
            query(source.con, f'DROP PUBLICATION IF EXISTS "{ingest.publication}"')


def test_first_copies_and_a_resync_all_run_two_at_a_time_under_writes(platform, monkeypatch):
    claimed = []
    claim = queue.claim

    def counting(*args, **kwargs):
        taken = claim(*args, **kwargs)
        claimed.append(platform.slots())
        return taken

    monkeypatch.setattr(queue, "claim", counting)
    platform.copy_all()
    assert platform.requests() == dict.fromkeys(NAMES, "queued")
    platform.writes = 6
    while platform.slots() < 2:
        platform.step()
    (waiting,) = [name for name, state in platform.requests().items() if state == "queued"]
    assert platform.run_backfill(dict(queue_spec.WORKER_CONFIG)) == 0  # a third worker
    assert platform.requests()[waiting] == "queued" and platform.slots() == 2
    platform.pump()
    assert platform.requests() == dict.fromkeys(NAMES, "complete")
    assert platform.most_slots == 2 and max(claimed) == 2
    assert [code for _, code in platform.ran if code] == []
    assert platform.during_copy > 0
    platform.assert_copied()
    assert platform.run_apply() == []  # nothing left to wake for

    platform.hold(*NAMES)
    platform.action(action="resync-all")  # one batch
    assert list(platform.requests().values()) == ["queued"] * 3
    platform.writes, platform.during_copy = 6, 0
    platform.pump()
    assert platform.requests() == dict.fromkeys(NAMES, "complete")
    assert platform.most_slots == 2 and platform.during_copy > 0
    platform.assert_copied()


def test_setups_start_queues_every_table_and_one_worker_copies_them_all(platform, monkeypatch):
    config = platform.backfill.config
    con = SetupConnection(platform)

    def queue_store(*_):
        return queue.QueueStore(con, config.database, config.source_id, config.mirror_database)

    monkeypatch.setattr(setup_flight, "_queue_store", queue_store)
    monkeypatch.setattr(setup_flight, "_attach", lambda *a: True)
    monkeypatch.setattr(setup_flight, "_flight_of", lambda *a: BACKFILL_FLIGHT)
    tables = list(platform.tables)
    ask = setup_flight.make_queue_backfills(con, "owner")
    assert ask("shop", tables, "start-1") == (tables, [], {})
    status = read_actions.backfill_states(
        tables, {}, [], setup_flight.make_queue_requests(con)("shop")
    )
    assert [s["state"] for s in status] == ["waiting"] * 3
    assert setup_flight.make_trigger_worker(con, "owner")("shop") == (BACKFILL_FLIGHT, 1)
    platform.writes = 6
    platform.pump()
    assert platform.requests() == dict.fromkeys(NAMES, "complete")
    assert platform.most_slots == 2 and platform.during_copy > 0
    platform.assert_copied()
    assert ask("shop", tables, "start-2") == ([], tables, {})  # a resumed start asks for none
    assert platform.run_apply() == []


def test_a_single_tables_resync_is_claimed_ahead_of_a_batch(platform):
    platform.copy_all()
    platform.pump()
    platform.hold("big", "pairs")
    platform.action(action="resync-all")
    platform.hold("third")
    platform.action(action="resync", table=platform.tables[2], expected_state="needs_resync")
    assert list(platform.requests().values()) == ["queued"] * 3
    platform.step()  # one worker: the table asked for alone, though it was asked last
    assert platform.requests() == {"big": "queued", "pairs": "queued", "third": "running"}
    platform.pump()
    assert platform.requests() == dict.fromkeys(NAMES, "complete")
    platform.assert_copied()


def held(platform, name):
    """(state, claim live, generation id, lease live, chunks) of a table's request."""
    ((state, claim_live, generation),) = platform.rows(
        "SELECT state,claim_expires_at>current_timestamp,generation_id FROM {m}backfill_requests "
        f"WHERE table_name='{name}'"
    )
    ((lease_live, chunks),) = platform.rows(
        "SELECT expires_at>current_timestamp,chunks FROM {m}generations "
        f"WHERE generation_id='{generation}'"
    )
    return state, claim_live, generation, lease_live, chunks


def expire(platform):
    """Time passes: the dead run's claim and lease run out, and the wake's wait with them."""
    for statement in (
        "UPDATE {m}backfill_requests SET claim_expires_at=current_timestamp-INTERVAL 1 SECOND "
        "WHERE state='running'",
        "UPDATE {m}generations SET expires_at=current_timestamp-INTERVAL 1 SECOND "
        "WHERE state IN ('snapshotting','catching_up')",
        "UPDATE {m}backfill_wake SET woke_at=current_timestamp-INTERVAL 2 HOUR",
    ):
        platform.backfill.execute(statement)


def kill_at_chunk(platform, monkeypatch, number):
    """Run the next worker and kill it as it starts its `number`th chunk: no handler and no
    cleanup of its own writes anything."""
    scan = backfill_mod.Backfill.scan_chunk
    seen = []

    def dying(self, *args, **kwargs):
        seen.append(1)
        if len(seen) == number:
            raise Killed
        return scan(self, *args, **kwargs)

    with monkeypatch.context() as m:
        m.setattr(backfill_mod.Backfill, "scan_chunk", dying)
        m.setattr(worker.Worker, "failed", lambda *a: None)
        m.setattr(backfill_mod.Backfill, "release_generation", lambda *a: None)  # its finally
        with pytest.raises(Killed):
            platform.run_backfill(dict(queue_spec.WORKER_CONFIG))


def recover(platform, name, generation, chunks):
    """Nothing wakes while the dead run still holds; once it doesn't, one apply run starts one
    worker, which resumes the same generation."""
    assert platform.run_apply() == []
    expire(platform)
    ((_, config),) = platform.run_apply()
    assert config == queue_spec.WORKER_CONFIG
    platform.pump()
    state, _, resumed, _, after = held(platform, name)
    assert (state, resumed) == ("complete", generation) and after > chunks
    platform.assert_copied(name)


def test_a_worker_killed_mid_copy_is_replaced_by_applys_wake(platform, monkeypatch):
    platform.action(action="start-snapshot", table=platform.tables[0])
    platform.pending.clear()
    kill_at_chunk(platform, monkeypatch, 3)
    platform.pending.clear()
    state, claim_live, generation, lease_live, chunks = held(platform, "big")
    assert (state, claim_live, lease_live, chunks) == ("running", True, True, 2)
    platform.writes = 3
    recover(platform, "big", generation, chunks)


def test_a_lost_trigger_is_recovered_by_applys_wake(platform):
    platform.action(action="start-snapshot", table=platform.tables[0])
    assert platform.run_backfill(platform.pending.pop(0)[1]) == 0
    handed = [config for _, config in platform.pending if "CDC_BACKFILL_REQUEST" in config]
    assert len(handed) == 1  # the chain's next run, which never starts
    platform.pending.clear()
    state, claim_live, generation, _, chunks = held(platform, "big")
    assert (state, claim_live) == ("running", True)
    platform.ingest_once()
    recover(platform, "big", generation, chunks - 1)


def no_generation_is_left_copying(platform):
    assert platform.rows(
        "SELECT count(*) FROM {m}generations WHERE state IN ('snapshotting','catching_up')"
    ) == [(0,)]


def test_a_cancelled_queued_copy_is_never_started(platform):
    platform.copy_all()
    platform.action(action="cancel-rebuilds", table=platform.tables[2])
    platform.pump()
    assert platform.requests() == {"big": "complete", "pairs": "complete", "third": "cancelled"}
    assert platform.rows("SELECT count(*) FROM {m}generations") == [(2,)]
    no_generation_is_left_copying(platform)


def test_cancelling_a_running_copy_gives_its_slot_to_the_waiting_one(platform):
    platform.copy_all()
    while platform.slots() < 2:
        platform.step()
    requests = platform.requests()
    cancelled, other = [name for name, state in requests.items() if state == "running"]
    (waiting,) = [name for name, state in requests.items() if state == "queued"]
    ((request_id,),) = platform.rows(
        f"SELECT request_id FROM {{m}}backfill_requests WHERE table_name='{cancelled}'"
    )
    platform.action(action="cancel-rebuilds", table=f"{platform.source.schema}.{cancelled}")
    # The cancelled copy's next run ends it and starts a worker; the other copy hasn't moved.
    assert platform.step_first(lambda c: c.get("CDC_BACKFILL_REQUEST") == request_id) == 0
    assert platform.requests()[cancelled] == "cancelled"
    assert platform.step_first(lambda c: c == queue_spec.WORKER_CONFIG) == 0
    # The waiting copy took the cancelled one's slot.
    assert platform.requests() == {cancelled: "cancelled", other: "running", waiting: "running"}
    platform.pump()
    assert platform.requests() == {cancelled: "cancelled", other: "complete", waiting: "complete"}
    assert platform.slots() == 0 and platform.most_slots == 2
    no_generation_is_left_copying(platform)


def test_a_cancel_during_a_chunk_stops_the_copy_there(platform, monkeypatch):
    platform.action(action="start-snapshot", table=platform.tables[0])
    scan, seen = backfill_mod.Backfill.scan_chunk, []

    def cancelling(self, *args, **kwargs):
        seen.append(1)
        if len(seen) == 2:
            platform.action(action="cancel-rebuilds", table=platform.tables[0])
        return scan(self, *args, **kwargs)

    monkeypatch.setattr(backfill_mod.Backfill, "scan_chunk", cancelling)
    platform.pump()
    assert platform.requests() == {"big": "cancelled"}
    assert len(seen) == 2
    ((state,),) = platform.rows("SELECT state FROM {m}generations")
    assert state == "abandoned"


def test_an_unreachable_source_costs_one_failing_run_per_wake_backing_off(platform):
    """No run of a chain, and no other worker, follows one that can't reach the source."""
    platform.copy_all()
    platform.pending.clear()  # the actions' workers: apply's wake is the only starter here
    unreachable = dataclasses.replace(
        platform.backfill.config, dsn="host=127.0.0.1 port=1 dbname=unused connect_timeout=2"
    )

    def wake_after(seconds):
        """The runs apply starts, `seconds` after the last wake, every retry being due."""
        platform.backfill.execute("UPDATE {m}backfill_requests SET not_before=NULL")
        platform.backfill.execute(
            "UPDATE {m}backfill_wake SET woke_at=current_timestamp-?*INTERVAL '1 second'",
            [seconds],
        )
        return platform.run_apply()

    started = platform.run_apply()
    for wait in (180, 360, 720):
        assert [config for _, config in started] == [queue_spec.WORKER_CONFIG]
        _, config = platform.pending.pop(0)
        with pytest.raises(psycopg2.OperationalError):
            platform.run_backfill(config, unreachable)
        assert platform.pending == []  # it started nothing itself
        assert platform.slots() == 0
        assert wake_after(wait - 5) == [], wait
        started = wake_after(wait + 5)
    assert len(started) == 1
    assert platform.rows("SELECT count(*) FROM {m}generations") == [(0,)]
    assert set(platform.requests().values()) <= {"queued", "retry_wait"}
    # The source is back.
    platform.pump()
    assert platform.requests() == dict.fromkeys(NAMES, "complete")
    platform.assert_copied()

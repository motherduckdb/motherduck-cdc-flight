"""Insert-only (append) tables across the upgrade to the durable queue: a run from before the
queue holds no request and no slot, so its copy and a queued one can run at once."""

import dataclasses
import time
import uuid

import psycopg2
import pytest
from psycopg2 import sql
from test_append_snapshot import _drive, _setup, _source_rows, ingest_once
from test_keyless_add import declare_all
from test_schema_cases import schema_source  # noqa: F401 (fixture)
from test_table_hold import add_to_publication

from cdc_flight.core.actions.membership import add_table
from cdc_flight.core.backfill import queue, worker
from cdc_flight.core.backfill.backfill import Backfill
from cdc_flight.core.backfill.step import BackfillState
from cdc_flight.core.ops import releases
from cdc_flight.core.runtime.chain import BackfillChain
from cdc_flight.sources.postgres import snapshot
from cdc_flight.sources.postgres.adapter import PostgresAdapter
from cdc_flight.sources.postgres.preflight import query

pytestmark = pytest.mark.postgres


def slots_left(snap, source):
    """This test's snapshot slots still on the server: a copy's slot is named after its
    generation, and other tests in the database hold their own."""
    rows = snap.execute("SELECT generation_id FROM {m}generations").fetchall()
    names = [f"cdc_snap_{generation[:12]}" for (generation,) in rows]
    with source.con.cursor() as cur:
        cur.execute("SELECT slot_name FROM pg_replication_slots WHERE slot_name = ANY(%s)", [names])
        return cur.fetchall()


def two_tables(schema_source):  # noqa: F811
    source, ingest, log, snap, apply, first = _setup(schema_source)
    name = "t_app2"
    source.execute(sql.SQL("CREATE TABLE {} (msg text, n int)").format(sql.Identifier(name)))
    source.execute(sql.SQL("ALTER TABLE {} REPLICA IDENTITY FULL").format(sql.Identifier(name)))
    source.execute(sql.SQL("INSERT INTO {} VALUES ('x',1),('y',2)").format(sql.Identifier(name)))
    add_to_publication(source, ingest, name)
    ingest_once(ingest, log)
    declare_all(log)
    log.forget()
    second = f"{source.schema}.{name}"
    add_table(log, apply, source.con, ingest.publication, second, mode="append",
              adapter=PostgresAdapter())  # fmt: skip
    for command in ("backfill", "apply"):
        snap.execute(
            "INSERT OR REPLACE INTO {s}releases (command,keyless_guard) VALUES (?,?)",
            [command, releases.QUEUE],
        )
    queue.initialize(snap)
    return source, ingest, log, snap, apply, first, second


def worker_run(snap, pending):
    """One backfill run on backfill's own queue entry: the next handed-on run, or a new worker."""
    chain = dataclasses.replace(BackfillChain.from_env(""), self_flight_id="f")
    return worker.work(
        BackfillState(),
        snap.con,
        snap.config,
        adapter=PostgresAdapter(),
        asked=worker.entry("", chain, False, None, pending.pop(0) if pending else {}),
        chain=chain,
        run_id=uuid.uuid4().hex,
        started=time.monotonic(),
        query=query,
        trigger=lambda o: pending.append(dict(o)) or ("f", 1),
    )


def ask(snap, table):
    (stored,) = queue.enqueue(
        snap, [queue.Ask(table)], batch_id=uuid.uuid4().hex, action="resync", actor="t"
    )
    assert stored.outcome == "queued", stored


def state_of(snap, table):
    return snap.execute(
        "SELECT state,reason_code,reason FROM {m}backfill_requests WHERE table_name=?",
        [table.split(".")[1]],
    ).fetchall()


def published(snap, table):
    return snap.execute(
        "SELECT count(*) FROM {m}generations g JOIN {s}tables t USING (relation_id) "
        "WHERE t.table_name=? AND g.state='published'",
        [table.split(".")[1]],
    ).fetchone()[0]


def assert_rows(snap, source, table):
    schema, name = table.split(".")
    rows = snap.con.execute(f'SELECT msg,n FROM {snap.mirror}."{schema}"."{name}"').fetchall()
    assert sorted(rows, key=repr) == _source_rows(source, name), name


def drain(snap, ingest, log, table, limit=30):
    pending = []
    for _ in range(limit):
        if published(snap, table):
            return
        ingest_once(ingest, log)
        worker_run(snap, pending)
    raise AssertionError((state_of(snap, table), "not published"))


def test_an_old_append_copy_and_a_queued_one_run_at_once(schema_source):  # noqa: F811
    source, ingest, log, snap, apply, first, second = two_tables(schema_source)
    other = Backfill(snap.con, snap.config, adapter=PostgresAdapter())
    other.initialize()
    seen = {}

    def while_the_old_copy_runs(stage):
        if stage != "after_slot":
            return
        source.execute(sql.SQL("INSERT INTO {} VALUES ('late',3)").format(sql.Identifier("t_app2")))
        ask(snap, second)
        drain(other, ingest, log, second)
        seen["slots"] = slots_left(snap, source)

    result = _drive(snap, first, ingest, log, fault=while_the_old_copy_runs)
    assert result.status == "published", result
    assert seen["slots"], "the old copy's slot was alive beside the queued one"
    for table in (first, second):
        assert published(snap, table) == 1
        assert_rows(snap, source, table)
    assert not slots_left(snap, source)
    assert state_of(snap, first) == []  # the old run never had a request


def no_free_slot(schema_source, monkeypatch):  # noqa: F811
    """The second copy, refused its snapshot slot until the queue blocks it. The server's own
    error, raised where the slot is made: filling the cluster's slots for real would break
    every other test on the server."""
    source, ingest, log, snap, apply, _, second = two_tables(schema_source)
    ask(snap, second)

    class Full:
        """A replication connection on a server with no free slot."""

        def cursor(self):
            raise psycopg2.errors.ConfigurationLimitExceeded("all replication slots are in use")

        def cancel(self):
            pass

        def close(self):
            pass

    pending = []
    with monkeypatch.context() as m:
        m.setattr(snapshot, "replication", lambda config: Full())
        for _ in range(12):
            worker_run(snap, pending)
            snap.execute(
                "UPDATE {m}backfill_requests SET not_before=current_timestamp-INTERVAL 1 SECOND"
            )
            if state_of(snap, second)[0][0] == "blocked":
                break
    return source, ingest, log, snap, second


def test_with_no_free_slot_the_queued_copy_blocks_and_asking_again_runs_it(
    schema_source,  # noqa: F811
    monkeypatch,
):
    source, ingest, log, snap, second = no_free_slot(schema_source, monkeypatch)
    assert state_of(snap, second)[0][0] == "blocked", state_of(snap, second)
    (again,) = queue.enqueue(
        snap, [queue.Ask(second)], batch_id=uuid.uuid4().hex, action="resync", actor="t"
    )
    assert again.outcome in ("queued", "requeued"), again
    drain(snap, ingest, log, second)
    assert_rows(snap, source, second)
    assert not slots_left(snap, source)


@pytest.mark.xfail(
    strict=True,
    reason="a server out of replication slots blocks the copy as 'other', so the owner is "
    "told to open the run log, not to free a slot (append_backfill)",
)
def test_with_no_free_slot_the_reason_is_one_the_owner_can_act_on(
    schema_source,  # noqa: F811
    monkeypatch,
):
    *_, snap, second = no_free_slot(schema_source, monkeypatch)
    ((_, code, reason),) = state_of(snap, second)
    assert code == "no_free_slot", (code, reason)

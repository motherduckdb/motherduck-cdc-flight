"""initialize against a concurrent initializer: retention_common.initializing, retention's and the
mirror's initialize under a held transaction, and backfills of a new source starting at once on real
PostgreSQL (setup's start triggers two)."""

import os
import tempfile
import threading
import time

import conftest
import duckdb
import pytest
from psycopg2 import sql
from test_backfill import Session

from cdc_flight.core.backfill.backfill import Backfill
from cdc_flight.core.log import retention_common
from cdc_flight.core.log.bootstrap import bootstrap_log
from cdc_flight.core.log.ingest import run_once
from cdc_flight.core.log.retention_common import RetentionBase, initializing
from cdc_flight.core.runtime.chain import BackfillChain, after_backfill
from cdc_flight.core.runtime.config import BackfillConfig, IngestConfig
from cdc_flight.source import Source
from cdc_flight.sources.postgres.adapter import PostgresAdapter
from cdc_flight.sources.postgres.preflight import query

# ---- the helper ---------------------------------------------------------------------------------


def _two_cursors():
    base = duckdb.connect(os.path.join(tempfile.mkdtemp(), "race.db"))
    return base, base.cursor(), base.cursor()


def test_a_conflict_is_retried_once_the_winner_commits(monkeypatch):
    """The winner's transaction is held open past the loser's first attempt; the loser waits (the
    first back-off), re-reads the catalog, finds the schema and has nothing left to create."""
    _, winner, loser = _two_cursors()
    winner.execute("BEGIN")
    winner.execute("CREATE SCHEMA s")
    slept = []

    def sleep(seconds):
        slept.append(seconds)
        winner.execute("COMMIT")  # the winner ends during the loser's back-off

    monkeypatch.setattr(retention_common, "_init_sleep", sleep)
    attempts = []

    def step():
        attempts.append(1)
        have = loser.execute("SELECT count(*) FROM duckdb_schemas() WHERE schema_name='s'")
        if not have.fetchone()[0]:
            loser.execute("BEGIN")
            try:
                loser.execute("CREATE SCHEMA s")
                loser.execute("COMMIT")
            except BaseException:
                loser.execute("ROLLBACK")
                raise

    initializing(step)
    assert len(attempts) == 2 and len(slept) == 1
    assert 0.5 <= slept[0] <= 0.5 * (1 + retention_common.INIT_JITTER)


def test_the_back_off_grows_and_stops_at_the_deadline(monkeypatch):
    """A conflict that never clears: waits of 0.5, 1, 2, 4, then 5 s (each up to a quarter more),
    until the next wait would pass 60 s; the run's own deadline, if sooner, caps it."""
    clock, slept = [1000.0], []

    def sleep(seconds):
        slept.append(seconds)
        clock[0] += seconds

    monkeypatch.setattr(retention_common, "_init_clock", lambda: clock[0])
    monkeypatch.setattr(retention_common, "_init_sleep", sleep)

    def conflict():
        raise duckdb.TransactionException('Catalog write-write conflict on create with "_cdc"')

    with pytest.raises(duckdb.TransactionException, match="conflict"):
        initializing(conflict)
    jitter = 1 + retention_common.INIT_JITTER
    steps = [0.5, 1, 2, 4] + [5] * (len(slept) - 4)
    assert all(b <= s <= b * jitter for s, b in zip(slept, steps, strict=True))
    # It stops when the next wait wouldn't fit: within one largest wait of the deadline.
    deadline = retention_common.INIT_DEADLINE_S
    assert deadline - 5 * jitter < sum(slept) <= deadline
    slept.clear()
    with pytest.raises(duckdb.TransactionException):
        initializing(conflict, deadline=clock[0] + 3)
    assert len(slept) == 2 and sum(slept) <= 3  # 0.5 and 1 fit; 2 more wouldn't


@pytest.mark.parametrize(
    "error",
    [
        duckdb.TransactionException("TransactionContext Error: cannot commit"),
        duckdb.CatalogException("x"),
        OSError(),
    ],
)
def test_anything_but_a_conflict_raises_at_once(monkeypatch, error):
    slept = []
    monkeypatch.setattr(retention_common, "_init_sleep", slept.append)

    def step():
        raise error

    with pytest.raises(type(error)):
        initializing(step)
    assert slept == []


def test_retentions_initialize_retries_a_held_concurrent_initializer(monkeypatch):
    """Two runs initialize one source's retention tables at once: the winner's transaction is
    still open at the loser's first attempt."""
    base, a, b = _two_cursors()
    base.execute("CREATE SCHEMA src")
    database = base.execute("SELECT current_database()").fetchone()[0]
    winner, loser = RetentionBase(a, database, "src"), RetentionBase(b, database, "src")
    a.execute("BEGIN")
    for statement in winner.statements(winner.catalog()):
        winner.execute(statement)
    monkeypatch.setattr(retention_common, "_init_sleep", lambda s: a.execute("COMMIT"))
    loser.initialize()
    assert loser.statements(loser.catalog()) == []  # everything exists, created once
    assert loser.floor() is None  # the guard row exists (inserted once, by the winner)


# ---- backfills of a new source starting at once, on real PostgreSQL -----------------------------


SELF_ID = "11111111-1111-1111-1111-111111111111"
NAMES = ("t1", "t2", "t3")


@pytest.fixture
def three(stores):
    """Three keyed tables, registered at bootstrap; yields (source, tables, ingest, log, config,
    store connection)."""
    yield from keyed_tables(stores, NAMES)


def keyed_tables(stores, names):
    """`names` keyed tables of 90 rows, registered at bootstrap (the body of `three`)."""
    dsn = os.getenv("CDC_TEST_PG_DSN")
    if not dsn:
        pytest.skip("set CDC_TEST_PG_DSN for real PostgreSQL probes")
    s, _ = stores
    with Source(dsn) as source:
        schema = source.schema
        source.execute("SET lock_timeout='20s'")
        for name in names:
            source.execute(
                sql.SQL("CREATE TABLE {} (id int PRIMARY KEY, v text)").format(sql.Identifier(name))
            )
            source.execute(
                sql.SQL("ALTER TABLE {} REPLICA IDENTITY FULL").format(sql.Identifier(name))
            )
            source.execute(
                sql.SQL("INSERT INTO {} SELECT i, 'v' || i FROM generate_series(1, 90) i").format(
                    sql.Identifier(name)
                )
            )
        tables = tuple(f"{schema}.{name}" for name in names)
        ingest = IngestConfig(
            "lanes", "pl_" + schema, "pl_" + schema, tables, heartbeat=schema + ".pulse",
            database=s.database.strip('"'), dsn=dsn, allow_local=True, chunk_bytes=4096,
            batch_bytes=32768, flush_seconds=0.1, runtime_seconds=60,
        )  # fmt: skip
        config = BackfillConfig(
            "lanes", tables, database=s.database.strip('"'),
            mirror_database=s.mirror_database.strip('"'), heartbeat=ingest.heartbeat,
            chunk_rows=30, marker_wait_seconds=0, max_batch_events=50, allow_local=True, dsn=dsn,
        )  # fmt: skip
        other = Session(dsn, schema)
        try:
            log, _ = bootstrap_log(s.con, ingest, create_objects=True, adapter=PostgresAdapter())
            yield source, tables, log.config, log, config, s.con
        finally:
            other.close()
            conftest.wait_slot_released(source.con, ingest.slot)
            query(
                source.con,
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                "WHERE slot_name=%s AND NOT active",
                [ingest.slot],
            )
            query(
                source.con,
                sql.SQL("DROP PUBLICATION IF EXISTS {}").format(sql.Identifier(ingest.publication)),
            )


def _published(con, config):
    """table -> number of published generations, from the mirror's generations."""
    rows = con.execute(
        f'SELECT relation_id, count(*) FROM "{config.mirror_database}"._cdc.generations '
        "WHERE state = 'published' GROUP BY ALL"
    ).fetchall()
    return dict(rows)


def _drive(backfill, table, ingest_step, *, start=True, steps=200):
    """One table's chain as the Flight runs it: run, re-trigger with what after_backfill passes,
    until the chain ends. Returns the final result."""
    environ = {"MOTHERDUCK_FLIGHT_ID": SELF_ID, "CDC_BACKFILL_START": "1" if start else "0"}
    for _ in range(steps):
        current = BackfillChain.from_env(table, environ)
        result = backfill.run_table(table, max_chunks=2, start=current.start)
        if result.status in ("waiting_for_marker", "waiting_for_ingest", "catching_up"):
            ingest_step()
        calls = []
        outcome, _ = after_backfill(
            result, current, lambda target, o: calls.append(o) or len(calls),
            ingest_lsn=backfill.source_position()[1], sleep=lambda s: None,
        )  # fmt: skip
        if outcome != "triggered":
            return result
        environ = {"MOTHERDUCK_FLIGHT_ID": SELF_ID, **calls[0]}
    raise AssertionError(f"{table}: the chain didn't end")


def _at_once(tables, con, config, ingest, log, *, first=False):
    """Each table's backfill in its own thread and store connection, with ingest beside them.
    `first`: the store isn't initialized yet, so the runs' initializers race too."""
    lock = threading.Lock()

    def ingest_step():
        with lock:  # one ingest run at a time, as the cron runs it
            run_once(ingest, log, adapter=PostgresAdapter())

    if not first:
        Backfill(con, config, adapter=PostgresAdapter()).initialize()
    results, errors = {}, []

    def one(table):
        backfill = Backfill(con.cursor(), config, adapter=PostgresAdapter())
        try:
            backfill.initialize()
            results[table] = _drive(backfill, table, ingest_step)
        except Exception as exc:  # reported below with the table
            errors.append((table, repr(exc)))
        finally:
            backfill.close()

    threads = [threading.Thread(target=one, args=(t,)) for t in tables]
    for thread in threads:
        thread.start()
    deadline = time.monotonic() + 300
    for thread in threads:
        thread.join(max(1, deadline - time.monotonic()))
    assert not any(t.is_alive() for t in threads), "a backfill thread hung"
    assert not errors, errors
    return results


def test_backfills_of_different_tables_run_at_once_and_all_publish(three):
    """Three tables' backfills at once (a source's backfills don't block each other): every one
    publishes, each its own generation."""
    source, tables, ingest, log, config, con = three
    results = _at_once(tables, con, config, ingest, log)
    assert {t: r.status for t, r in results.items()} == dict.fromkeys(tables, "published")
    assert len({r.generation for r in results.values()}) == 3
    assert sorted(_published(con, config).values()) == [1, 1, 1]


def test_two_first_runs_initialize_a_new_store_at_once(three):
    """setup's start triggers a new source's backfills together: their first runs' initializers
    race on the mirror's catalog. Before initializing's retries, one of the two always failed."""
    source, tables, ingest, log, config, con = three
    results = _at_once(tables[:2], con, config, ingest, log, first=True)
    assert {r.status for r in results.values()} == {"published"}

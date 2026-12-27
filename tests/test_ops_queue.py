"""The backfill queue's copy in cdc_ops (core/ops/ops_queue.py)."""

import uuid

import duckdb
import pytest

from cdc_flight.core.backfill import queue
from cdc_flight.core.ops import ops, ops_queue
from cdc_flight.ops_schema import PER_SOURCE, QUEUE_REQUESTS


@pytest.fixture
def con(tmp_path, monkeypatch):
    monkeypatch.setattr(ops, "attach_motherduck", lambda *a: True)
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    for name in ("cdc_ops", "m"):
        con.execute(f"ATTACH '{tmp_path / name}.duckdb' AS {name}")
    yield con
    con.close()


def make_queue(con):
    con.execute("CREATE SCHEMA m._cdc")
    con.execute(queue.TABLES["backfill_requests"].format(m="m._cdc."))


def request(con, request_id, state="queued", updated="2026-12-01 10:00:00+00", table="t"):
    con.execute(
        "INSERT OR REPLACE INTO m._cdc.backfill_requests (request_id, batch_id, schema_name, "
        "table_name, kind, state, priority, created_at, asked_at, updated_at) "
        "VALUES (?, 'b', 'public', ?, 'resync', ?, 1, ?, ?, ?)",
        [request_id, table, state, updated, updated, updated],
    )


def project(con, source="s"):
    return ops_queue.project(con, "log", source, "m", "cdc_ops")


def rows(con, source="s"):
    return con.execute(
        "SELECT request_id, table_name, state FROM cdc_ops.main.backfill_requests "
        "WHERE source_id = ? ORDER BY request_id",
        [source],
    ).fetchall()


def test_the_copy_follows_the_mirror(con):
    make_queue(con)
    request(con, "r1")
    request(con, "r2", "running", table="u")
    assert project(con) == "written"
    assert rows(con) == [("r1", "public.t", "queued"), ("r2", "public.u", "running")]
    request(con, "r1", "blocked", "2026-12-01 11:00:00+00")
    con.execute("DELETE FROM m._cdc.backfill_requests WHERE request_id = 'r2'")  # pruned
    assert project(con) == "written"
    assert rows(con) == [("r1", "public.t", "blocked")]


def test_a_row_never_goes_back_to_an_older_read(con):
    make_queue(con)
    request(con, "r1", "complete", "2026-12-01 12:00:00+00")
    project(con)
    request(con, "r1", "running", "2026-12-01 11:00:00+00")  # what an older read saw
    assert project(con) == "written"
    assert rows(con) == [("r1", "public.t", "complete")]


def test_sources_are_kept_apart_and_a_deleted_one_is_not_brought_back(con):
    make_queue(con)
    request(con, "r1")
    project(con, "s")
    project(con, "other")
    con.execute("DELETE FROM m._cdc.backfill_requests")
    project(con, "s")
    assert rows(con, "s") == [] and len(rows(con, "other")) == 1
    con.execute("INSERT INTO cdc_ops.main.deleted_sources (source_id) VALUES ('s')")
    request(con, "r3")
    assert project(con, "s") == "skipped:deleted"
    assert rows(con, "s") == []
    assert PER_SOURCE["backfill_requests"] == "source_id = ?"


def test_a_mirror_without_a_queue_writes_nothing(con):
    assert project(con) == "written"
    assert rows(con) == []


def test_a_failed_write_is_recorded_and_never_raised(con):
    make_queue(con)
    request(con, "r1")
    project(con)
    con.execute("ALTER TABLE m._cdc.backfill_requests DROP COLUMN kind")
    assert project(con).startswith("failed:")
    assert rows(con) == [("r1", "public.t", "queued")]  # rolled back whole


def test_every_projected_column_is_in_the_table(con):
    ddl = QUEUE_REQUESTS["backfill_requests"].split(",PRIMARY KEY")[0]
    declared = [column.split(" ")[0] for column in ddl.split(",")]
    assert declared[0] == "source_id"
    assert sorted(declared[1:]) == sorted(name for name, _ in ops_queue.COLUMNS)


@pytest.mark.parametrize("stores", ["motherduck"], indirect=True)
def test_two_writers_on_motherduck(stores):
    """The cross-database write, and what a concurrent second writer does."""
    store = stores[0]
    mirror = store.mirror_database.strip('"')
    other = duckdb.connect(store.address)
    try:
        other.execute(f"ATTACH IF NOT EXISTS '{store.attachment}' AS {store.mirror_database}")
        other.execute("SET TimeZone='UTC'")
        database = store.database.strip('"')
        ops_database = database  # the store's own database stands in for cdc_ops
        store.con.execute(f"CREATE SCHEMA IF NOT EXISTS {store.mirror_database}._cdc")
        store.con.execute(
            queue.TABLES["backfill_requests"].format(m=f"{store.mirror_database}._cdc.")
        )
        request_id = uuid.uuid4().hex
        insert = (
            f"INSERT INTO {store.mirror_database}._cdc.backfill_requests (request_id, "
            "schema_name, table_name, state, created_at, updated_at) "
            "VALUES (?, 'public', 't', ?, current_timestamp, current_timestamp)"
        )
        store.con.execute(insert, [request_id, "queued"])
        run = lambda con: ops_queue.project(con, database, "s", mirror, ops_database)  # noqa: E731
        assert run(store.con) == "written"
        assert run(other) == "written"
        table = f"{ops_database}.main.backfill_requests"
        # A writer holding an uncommitted change of the row against a second writer.
        store.con.execute("BEGIN TRANSACTION")
        store.con.execute(
            f"UPDATE {table} SET state = 'running' WHERE request_id = ?", [request_id]
        )
        outcome = run(other)
        store.con.execute("COMMIT")
        assert outcome == "failed:TransactionException", outcome
        assert run(other) == "written"
        count = store.con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        assert count == 1
    finally:
        other.close()

"""delete-source's cdc_ops cleanup (ops_cleanup.py) and the tombstone every writer checks
(Ops.report, ops_schema.DELETED_SOURCES). Local DuckDB: a local file attached as cdc_ops
stands in for the MotherDuck database, as in tests/test_ops.py."""

import io
import re
from contextlib import redirect_stdout
from types import SimpleNamespace

import duckdb
import pytest
from test_compaction import config as compact_config
from test_compaction import days_log
from test_phase2 import Harness

from cdc_flight import delete_source_flight, notifier, ops_schema
from cdc_flight.core.apply.apply import TableResult
from cdc_flight.core.log.compact import run_compaction
from cdc_flight.core.ops import ops_apply, ops_cleanup, ops_compact, ops_ingest
from cdc_flight.core.ops.ops import Ops, write_audit
from cdc_flight.core.runtime import flightlog, run_logs

SOURCE, OTHER = "gone", "kept"


@pytest.fixture
def con(tmp_path):
    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path / 'cdc_ops.duckdb'}' AS cdc_ops")
    yield con
    con.close()


def every_table(con, notifier_tables=True):
    """Every cdc_ops table (the bootstrap's and, optionally, the notifier's), empty."""
    assert Ops(con, "memory", "x").report({}, lambda: None) == "written"
    if notifier_tables:
        for table, ddl in notifier.NOTIFIER_TABLES.items():
            con.execute(f"CREATE TABLE cdc_ops.main.{table} ({ddl})")


def seed(con):
    """One row per source (SOURCE, OTHER, '*') in every PER_SOURCE table, plus audit."""
    tables = {
        r[0]
        for r in con.execute(
            "SELECT table_name FROM duckdb_tables() WHERE database_name='cdc_ops'"
        ).fetchall()
    }
    for table in [*ops_schema.PER_SOURCE, "audit"]:
        if table not in tables:
            continue
        for source in (SOURCE, OTHER, "*"):
            if table == "alert_outbox":
                con.execute(
                    "INSERT INTO cdc_ops.main.alert_outbox (id, alert_key) VALUES (?, ?)",
                    [f"{source}-1", f"ingest_absent|{source}"],
                )
                continue
            extra = {
                "apply_status": [("relation_id", 1)],
                "flights": [("command", "ingest")],
                "alert_state": [("alert_key", f"k|{source}"), ("episode", 1)],
                "backfill_status": [("generation_id", "g")],
                "backfill_requests": [("request_id", "r")],
                "alert_settings": [("rule", "*")],
                "alert_observations": [("alert_key", f"k|{source}")],
            }.get(table, [])
            cols = ["source_id", *(c for c, _ in extra)]
            vals = [source, *(v for _, v in extra)]
            con.execute(
                f"INSERT INTO cdc_ops.main.{table} ({','.join(cols)}) "
                f"VALUES ({','.join('?' * len(vals))})",
                vals,
            )
    if "alert_outbox" in tables:
        con.execute(
            "INSERT INTO cdc_ops.main.alert_outbox (id, alert_key) "
            "VALUES ('d', 'digest|2026-11-30')"
        )


def count(con, table, where="source_id=?", source=SOURCE):
    return con.execute(
        f"SELECT count(*) FROM cdc_ops.main.{table} WHERE {where}", [source]
    ).fetchone()[0]


# The list ---------------------------------------------------------------------------------


def ddl_tables():
    """Every table DDL ops_schema and the notifier define: {table: ddl}."""
    out = {}
    for value in vars(ops_schema).values():
        if (
            isinstance(value, dict)
            and value
            and all(isinstance(v, str) and " VARCHAR" in v for v in value.values())
        ):
            out.update(value)
    out.update(notifier.NOTIFIER_TABLES)
    return out


def test_every_table_with_a_source_is_removed_or_kept_on_purpose():
    tables = ddl_tables()
    assert {"run_logs", "alert_state", "alert_outbox", "deleted_sources"} <= set(tables)
    for table, ddl in tables.items():
        columns = {c.split(" ", 1)[0] for c in re.sub(r",PRIMARY KEY\([^)]*\)", "", ddl).split(",")}
        if "source_id" in columns:
            assert table in ops_schema.PER_SOURCE or table in ops_schema.KEPT, table
    for table, where in ops_schema.PER_SOURCE.items():
        column = where.split(" ", 1)[0]
        if column.startswith("split_part("):
            column = column[len("split_part(") :].rstrip(",")
        assert column in tables[table], (table, column)
        assert where.count("?") == 1
    # The tombstone must never be removed by the cleanup that writes it.
    assert "deleted_sources" in ops_schema.KEPT and "deleted_sources" not in ops_schema.PER_SOURCE
    assert list(ops_schema.PER_SOURCE)[-2:] == ["flights", "run_logs"]  # last, in this order


# The cleanup --------------------------------------------------------------------------------


def test_counts_then_remove_only_the_sources_rows(con):
    every_table(con)
    seed(con)
    shown = ops_cleanup.counts(con, "memory", SOURCE, "cdc_ops")
    assert shown == {t: 1 for t in ops_schema.PER_SOURCE}
    assert count(con, "ingest_status") == 1  # counting removes nothing
    outcome, removed = ops_cleanup.remove(con, "memory", SOURCE, "cdc_ops", "run-1")
    assert outcome == "done" and removed == shown
    for table, where in ops_schema.PER_SOURCE.items():
        assert count(con, table, where) == 0, table
        assert count(con, table, where, OTHER) == 1, table  # another source's stay
        assert count(con, table, where, "*") == 1, table  # the defaults and the notifier's stay
    assert count(con, "alert_outbox", "alert_key=?", "digest|2026-11-30") == 1
    assert count(con, "audit") == 1  # K1: the action history is kept
    assert con.execute("SELECT run_id FROM cdc_ops.main.deleted_sources").fetchall() == [("run-1",)]
    # An `already` re-run: the tombstone insert is a no-op, and nothing is left to remove.
    again = ops_cleanup.remove(con, "memory", SOURCE, "cdc_ops", "run-2")
    assert again == ("done", {t: 0 for t in ops_schema.PER_SOURCE})
    assert con.execute("SELECT run_id FROM cdc_ops.main.deleted_sources").fetchall() == [("run-1",)]


def test_a_missing_notifier_table_is_skipped(con):
    every_table(con, notifier_tables=False)
    seed(con)
    outcome, removed = ops_cleanup.remove(con, "memory", SOURCE, "cdc_ops", "r")
    assert outcome == "done" and "alert_state" not in removed and removed["run_logs"] == 1


class CutAt:
    """The connection, except that the DELETE of one table fails once."""

    def __init__(self, con, table):
        self.con, self.table = con, table

    def execute(self, sql, *args):
        if self.table and sql.startswith("DELETE") and f".main.{self.table} " in sql:
            self.table = None
            raise duckdb.InterruptException("watchdog")
        return self.con.execute(sql, *args)

    def interrupt(self):
        self.con.interrupt()


def test_a_cut_reports_partial_and_a_rerun_continues(con):
    every_table(con)
    seed(con)
    cut = CutAt(con, "run_logs")
    outcome, removed = ops_cleanup.remove(cut, "memory", SOURCE, "cdc_ops", "r")
    assert outcome == "partial:InterruptException"
    assert removed["flights"] == 1 and "run_logs" not in removed  # progress kept
    assert count(con, "flights") == 0 and count(con, "run_logs") == 1
    assert ops_cleanup.remove(cut, "memory", SOURCE, "cdc_ops", "r")[0] == "done"
    assert count(con, "run_logs") == 0


def test_without_cdc_ops_the_cleanup_is_skipped(con):
    con.execute("DETACH cdc_ops")
    assert ops_cleanup.remove(con, "memory", SOURCE, "cdc_ops", "r") == ("skipped:local", {})
    assert ops_cleanup.counts(con, "memory", SOURCE, "cdc_ops") is None


# The guard: every writer skips a tombstoned source, at write time ------------------------------


def tombstone(con, source=SOURCE):
    con.execute(
        "INSERT INTO cdc_ops.main.deleted_sources VALUES (?, current_timestamp, 'r')", [source]
    )


def test_a_report_after_the_tombstone_writes_nothing_and_audit_still_writes(con):
    every_table(con)
    report = Ops(con, "memory", SOURCE)
    tombstone(con)
    written = []
    assert report.report({}, lambda: written.append(1)) == "skipped:deleted"
    assert written == []
    other = Ops(con, "memory", OTHER).report({}, lambda: written.append(2))
    assert other == "written" and written == [2]
    assert write_audit(con, "memory", SOURCE, "r", "delete-source", {}, False, "{}")
    assert count(con, "audit") == 1


def test_the_guard_fails_open(con):
    """No tombstone table yet (a first preflight), or a failed read: the write goes ahead."""
    assert Ops(con, "memory", SOURCE).report({}, lambda: None) == "written"  # bootstrap
    con.execute("DROP TABLE cdc_ops.main.deleted_sources")
    assert Ops(con, "memory", SOURCE).report({}, lambda: None) == "written"
    ops_db = Ops(con, "memory", SOURCE)
    ops_db.columns = {"deleted_sources": {"source_id"}}  # listed, but the read fails
    assert ops_db.deleted() is False


def test_run_logs_skip_a_tombstoned_source(con, monkeypatch):
    every_table(con)
    tombstone(con)
    run_logs._reset()
    try:
        assert run_logs.bake(7)
        with redirect_stdout(io.StringIO()):
            flightlog.emit("lease", "ok")
        outcome = run_logs.flush(
            con, command="ingest", store="memory", source_id=SOURCE, database="cdc_ops"
        )
    finally:
        run_logs._reset()
    assert outcome == "skipped:deleted" and count(con, "run_logs") == 0


@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_runs_that_started_registered_write_nothing_once_tombstoned(stores, tmp_path):
    """The real report paths (ingest, apply, compaction): a run that started while the
    source was registered writes nothing once the tombstone is in."""
    h = Harness(stores, tmp_path)
    con = stores[0].con
    con.execute(f"ATTACH IF NOT EXISTS '{tmp_path / 'cdc_ops.duckdb'}' AS cdc_ops")
    days_log(h, ["20260101", "20260102"])
    source = h.config.source_id
    seen = {}
    result = run_compaction(compact_config(h), h.store.con, observe=seen)  # started registered
    results = [TableResult("public.items", "caught_up", 5, events=1)]
    assert ops_apply.report_apply(con, h.config, "before", results) == "written"
    tombstone(con, source)
    assert ops_apply.report_apply(con, h.config, "after", results) == "skipped:deleted"
    observed = dict(run_id="r", status="drained", as_of=100, epoch=1, checkpoint=10)
    assert ops_ingest.report_ingest(con, h.ingest_config, observed) == "skipped:deleted"
    outcome = ops_compact.report_compaction(
        con, compact_config(h), result, seen["as_of"], seen["summary"]
    )
    assert outcome == "skipped:deleted"
    runs = con.execute(
        "SELECT DISTINCT run_id FROM cdc_ops.main.apply_runs WHERE source_id=?", [source]
    ).fetchall()
    assert runs == [("before",)]
    for table in ("ingest_status", "ingest_runs", "compaction_status"):
        assert count(con, table, source=source) == 0, table


# The delete-source Flight: the preview shows counts, the real run removes ---------------------


class Kept:
    def __init__(self, con):
        self.con = con

    def __getattr__(self, name):
        return getattr(self.con, name)

    def close(self):
        pass


def flight_out(monkeypatch, con, out, *, dry_run):
    """delete_source_flight.cleanup_ops on a result `perform` returned."""
    inputs = SimpleNamespace(dry_run=dry_run)
    owner = SimpleNamespace(database="memory", source_id=SOURCE, ops_database="cdc_ops")
    with redirect_stdout(io.StringIO()):
        return delete_source_flight.cleanup_ops(con, owner, inputs, out, flightlog.Run())


def test_the_dry_run_shows_counts_and_removes_nothing(con, monkeypatch):
    every_table(con)
    seed(con)
    out = dict(status="would", detail="delete source gone", run_id="p")
    shown = flight_out(monkeypatch, con, out, dry_run=True)
    assert shown["ops_rows"]["run_logs"] == 1
    assert shown["detail"].endswith(f"; {len(ops_schema.PER_SOURCE)} cdc_ops row(s) in "
                                    f"{len(ops_schema.PER_SOURCE)} table(s) removed")  # fmt: skip
    assert count(con, "run_logs") == 1
    assert "ops_cleanup" not in shown and shown["status"] == "would"


@pytest.mark.parametrize("status", ["done", "already"])
def test_the_real_run_removes_and_keeps_its_status(con, monkeypatch, status):
    every_table(con)
    seed(con)
    out = flight_out(monkeypatch, con, dict(status=status, detail="x", run_id="r"), dry_run=False)
    assert out["status"] == status and out["ops_cleanup"] == "done"
    assert out["ops_rows_removed"]["ingest_status"] == 1
    assert count(con, "ingest_status") == 0 and count(con, "deleted_sources") == 1


@pytest.mark.parametrize("status", ["waiting", "refused"])
def test_a_source_not_yet_deleted_keeps_its_rows(con, monkeypatch, status):
    every_table(con)
    seed(con)
    out = flight_out(monkeypatch, con, dict(status=status, detail="x", run_id="r"), dry_run=False)
    assert "ops_cleanup" not in out and count(con, "ingest_status") == 1
    assert count(con, "deleted_sources") == 0


def test_a_partial_cleanup_says_to_run_again(con, monkeypatch):
    every_table(con)
    seed(con)
    out = flight_out(
        monkeypatch,
        CutAt(con, "flights"),
        dict(status="done", detail="x", run_id="r"),
        dry_run=False,
    )
    assert out["status"] == "done" and out["ops_cleanup"] == "partial:InterruptException"
    assert out["next_steps"][-1] == "run delete-source again to finish removing its cdc_ops rows"


def test_ingest_status_rows_of_a_deleted_source_never_come_back_via_preflight(con):
    """preflight_status through its real writer, after the tombstone."""
    every_table(con)
    tombstone(con)
    config = SimpleNamespace(database="memory", source_id=SOURCE)
    assert ops_ingest.report_preflight(con, config, "r", "ready") == "skipped:deleted"
    assert count(con, "preflight_status") == 0

"""delete-source's cdc_deploy cleanup (deploy_cleanup.py): a deleted source's saved deploy
files and setup record, counted by the dry run and removed by the real run, after its cdc_ops
rows. Local DuckDB: an in-memory database attached as cdc_deploy stands in for MotherDuck."""

import io
from contextlib import redirect_stdout
from types import SimpleNamespace

import duckdb
import pytest
from test_ops_cleanup import CutAt

from cdc_flight import delete_source_flight
from cdc_flight.core.ops import deploy_cleanup
from cdc_flight.core.runtime import flightlog
from cdc_flight.deploy import deploy_store

SOURCE, OTHER = "gone", "kept"


@pytest.fixture
def con():
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS cdc_deploy")
    yield con
    con.close()


def seed(con, setup=True):
    store = deploy_store.Store(con)
    for source in (SOURCE, OTHER):
        for n in (1, 2):
            store.store(source, "o", f"a = {n}\n", {}, "d", "p", "v", "u")
    if setup:  # setup's owner record: its own PR defines it; source_id is what's removed by
        con.execute("CREATE TABLE cdc_deploy.main.setup (source_id VARCHAR, body VARCHAR)")
        con.execute("INSERT INTO cdc_deploy.main.setup VALUES (?, '{}'), (?, '{}')",
                    [SOURCE, OTHER])  # fmt: skip


def count(con, table, source=SOURCE):
    return con.execute(
        f"SELECT count(*) FROM cdc_deploy.main.{table} WHERE source_id = ?", [source]
    ).fetchone()[0]


def test_the_database_is_the_deploy_tools():
    assert deploy_cleanup.DATABASE == deploy_store.DATABASE
    assert deploy_store.TABLE in deploy_cleanup.PER_SOURCE


def test_counts_then_remove_only_the_sources_rows(con):
    seed(con)
    assert deploy_cleanup.counts(con, "memory", SOURCE) == {"deploy_files": 2, "setup": 1}
    assert deploy_cleanup.remove(con, "memory", SOURCE) == (
        "done",
        {"deploy_files": 2, "setup": 1},
    )
    assert count(con, "deploy_files") == 0 and count(con, "setup") == 0
    assert count(con, "deploy_files", OTHER) == 2 and count(con, "setup", OTHER) == 1
    assert deploy_cleanup.remove(con, "memory", SOURCE) == (
        "done",
        {"deploy_files": 0, "setup": 0},
    )


def test_a_missing_table_is_skipped(con):
    seed(con, setup=False)
    assert deploy_cleanup.counts(con, "memory", SOURCE) == {"deploy_files": 2}
    assert deploy_cleanup.remove(con, "memory", SOURCE) == ("done", {"deploy_files": 2})


def test_a_cut_reports_partial_and_a_rerun_continues(con):
    seed(con)
    cut = CutAt(con, "setup")
    outcome, removed = deploy_cleanup.remove(cut, "memory", SOURCE)
    assert outcome == "partial:InterruptException" and removed == {"deploy_files": 2}
    assert count(con, "setup") == 1
    assert deploy_cleanup.remove(cut, "memory", SOURCE)[0] == "done"
    assert count(con, "setup") == 0


def test_without_cdc_deploy_the_cleanup_is_skipped(con):
    con.execute("DETACH cdc_deploy")
    assert deploy_cleanup.remove(con, "memory", SOURCE) == ("skipped:local", {})
    assert deploy_cleanup.counts(con, "memory", SOURCE) is None


# The delete-source Flight ------------------------------------------------------------------


def flight_out(con, out, *, dry_run):
    """delete_source_flight.cleanup_deploy on a result cleanup_ops returned."""
    inputs = SimpleNamespace(dry_run=dry_run)
    owner = SimpleNamespace(database="memory", source_id=SOURCE, ops_database="cdc_ops")
    with redirect_stdout(io.StringIO()) as lines:
        result = delete_source_flight.cleanup_deploy(con, owner, inputs, out, flightlog.Run())
    return result, lines.getvalue()


def test_the_dry_run_shows_counts_and_removes_nothing(con):
    seed(con)
    out = dict(status="would", detail="delete source gone; 3 cdc_ops row(s) in 2 table(s) removed")
    shown, _ = flight_out(con, out, dry_run=True)
    assert shown["deploy_rows"] == {"deploy_files": 2, "setup": 1}
    assert shown["detail"].endswith(
        "; 3 cdc_ops row(s) in 2 table(s) removed; 3 row(s) in 2 table(s) of the MotherDuck "
        "database cdc_deploy removed"
    )
    assert count(con, "deploy_files") == 2 and "deploy_cleanup" not in shown


def test_the_dry_run_without_cdc_deploy_changes_nothing(con):
    con.execute("DETACH cdc_deploy")
    out = dict(status="would", detail="x")
    assert flight_out(con, out, dry_run=True)[0] == out


@pytest.mark.parametrize("status", ["done", "already"])
def test_the_real_run_removes_and_keeps_its_status(con, status):
    seed(con)
    out, lines = flight_out(con, dict(status=status, detail="x", run_id="r"), dry_run=False)
    assert out["status"] == status and out["deploy_cleanup"] == "done"
    assert out["deploy_rows_removed"] == {"deploy_files": 2, "setup": 1}
    assert count(con, "deploy_files") == 0 and count(con, "deploy_files", OTHER) == 2
    assert "@flight-run cleanup ok" in lines and "key=cdc_deploy" in lines


@pytest.mark.parametrize("status", ["waiting", "refused"])
def test_a_source_not_yet_deleted_keeps_its_rows(con, status):
    seed(con)
    out, _ = flight_out(con, dict(status=status, detail="x", run_id="r"), dry_run=False)
    assert "deploy_cleanup" not in out and count(con, "deploy_files") == 2


def test_a_partial_cleanup_says_to_run_again(con):
    seed(con)
    out, _ = flight_out(
        CutAt(con, "deploy_files"), dict(status="done", detail="x", run_id="r"), dry_run=False
    )
    assert out["status"] == "done" and out["deploy_cleanup"] == "partial:InterruptException"
    assert out["next_steps"][-1] == (
        'run the "Delete source" action again to finish removing source gone\'s rows from '
        "the MotherDuck database cdc_deploy"
    )

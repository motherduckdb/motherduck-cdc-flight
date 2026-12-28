"""core/runtime/duck_views.py: registering Arrow data on duckdb 1.5 and 2.0.

duckdb 2.0 refuses register and unregister while an earlier execute() result is unfinished;
duck_views settles it first with abort() (not complete(), which would run the rest of the SELECT).
These run on whichever duckdb is installed, so CI's 2.0 leg checks the 2.0 path.
"""

import ast
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest

from cdc_flight.core.runtime import duck_views
from cdc_flight.core.runtime.duck_views import register, registered, settle

ROOT = Path(__file__).resolve().parents[1]
STREAMED = "SELECT i FROM range(1000000) t(i)"  # beyond one chunk: fetchone() leaves it unfinished
# A later row fails: complete() would raise it, abort() discards it.
FAILS_LATER = (
    "SELECT CASE WHEN i=999999 THEN error('a later row') ELSE i END FROM range(1000000) t(i)"
)


def connection():
    """One thread: on duckdb 2.0 a parallel scan runs ahead of the first fetch, so another thread
    can reach FAILS_LATER's last row (and raise at fetchone()) or return a row other than 0 first.
    These tests are about the state a partly read result leaves, not the scan order."""
    con = duckdb.connect()
    con.execute("SET threads=1")
    con.execute("CREATE TABLE t(i INTEGER)")
    return con


def test_a_view_registers_after_a_partly_read_select():
    con = connection()
    assert con.execute(STREAMED).fetchone() == (0,)
    with registered(con, "v", pa.table({"i": [7]})):
        con.execute("INSERT INTO t SELECT i FROM v")
    assert con.execute("SELECT i FROM t").fetchall() == [(7,)]


def test_settling_leaves_an_open_transaction_and_a_later_rows_error_alone():
    """abort() discards the unread rows: the later row's error never runs, and the transaction
    (with its earlier INSERT) commits."""
    con = connection()
    con.execute("BEGIN")
    con.execute("INSERT INTO t VALUES (1)")
    assert con.execute(FAILS_LATER).fetchone() == (0,)
    with registered(con, "v", pa.table({"i": [2]})):
        con.execute("INSERT INTO t SELECT i FROM v")
    con.execute("COMMIT")
    assert con.execute("SELECT i FROM t ORDER BY i").fetchall() == [(1,), (2,)]


def test_the_bodys_error_reaches_the_caller_in_an_aborted_transaction():
    """A constraint violation inside registered(): the caller gets it, not the unregister's
    "Current transaction is aborted" (duckdb 2.0 aborts the transaction, and unregister fails)."""
    con = duckdb.connect()
    con.execute("CREATE TABLE k(i INTEGER PRIMARY KEY)")
    con.execute("INSERT INTO k VALUES (1)")
    con.execute("BEGIN")
    with pytest.raises(duckdb.ConstraintException):
        with registered(con, "v", pa.table({"i": [1]})):
            con.execute("INSERT INTO k SELECT i FROM v")
    con.execute("ROLLBACK")
    with registered(con, "v", pa.table({"i": [2]})):  # the name registers again
        con.execute("INSERT INTO k SELECT i FROM v")
    assert con.execute("SELECT i FROM k ORDER BY i").fetchall() == [(1,), (2,)]


def test_register_keeps_the_view():
    con = connection()
    con.execute(STREAMED).fetchone()
    register(con, "kept", pa.table({"i": [3]}))
    con.execute(STREAMED).fetchone()
    assert con.execute("SELECT i FROM kept").fetchall() == [(3,)]


def test_settle_with_nothing_pending_does_nothing():
    con = connection()
    settle(con)
    settle(con)
    assert con.execute("SELECT 1").fetchall() == [(1,)]


def test_settle_uses_abort_when_duckdb_has_it(monkeypatch):
    calls = []

    class Con:
        def abort(self):
            calls.append("abort")

        def complete(self):  # never: it would run the rest of the pending SELECT
            calls.append("complete")

    settle(Con())
    assert calls == ["abort"]
    settle(object())  # duckdb 1.5: no abort(), nothing to do


# --- every register of a DuckDB connection goes through duck_views -------------------------------

# register/unregister/sql/from_arrow/view and the extension calls refuse while a result is
# unfinished on duckdb 2.0; fetch_arrow_table() and arrow() are gone from 2.0's connection.
METHODS = {
    "register",
    "unregister",
    "sql",
    "from_arrow",
    "view",
    "install_extension",
    "load_extension",
    "fetch_arrow_table",
    "arrow",
}
# Fail closed: every call of a METHOD is a DuckDB call unless its receiver is named here, per file.
# None of these is a DuckDB connection.
NOT_DUCKDB = {
    "src/cdc_flight/core/runtime/duck_views.py": {"con"},  # the helper itself
    # TimingProxy delegates to the connection it wraps. Its callers are the product's
    # duck_views calls, which settle that connection through the proxy (test_perf_harness).
    "scripts/perf/ab.py": {"self._con"},
    "src/cdc_flight/core/log/bootstrap.py": {"log"},  # IngestLog.register
    "src/cdc_flight/core/log/ingest.py": {"log"},
    "src/cdc_flight/core/runtime/fdwait.py": {"poller", "self._poll"},  # select.poll
    "src/cdc_flight/core/tunnel/ssh.py": {"atexit"},
    "src/cdc_flight/deploy/source_adapter.py": {"md"},  # MD.register: the registry writer
    "src/cdc_flight/deploy/notifier_adapter.py": {"md"},
    "tests/test_notifier_adapter.py": {"df.MD"},
    "src/cdc_flight/sources/postgres/ca.py": {"atexit"},
    "src/cdc_flight/deploy/deploy_flights.py": {"md"},  # the MotherDuck API client
    "src/cdc_flight/deploy/deploy_notifier.py": {"md"},
    "scripts/fence_actor.py": {"store"},  # Store.sql, our own
    "src/cdc_flight/store.py": {"self"},  # Store.sql, our own
    "tests/ci_shard.py": {"config.pluginmanager"},
    "tests/conftest.py": {"config.pluginmanager"},
    "tests/pg_compat.py": {"config.pluginmanager"},
    "tests/test_action_flights_v2.py": {"core"},
    "tests/test_alert_view.py": {"alert_view"},
    "tests/test_apply2.py": {"self.log"},
    # Recording and ParquetPath wrap the connection; Recording's own register delegates.
    "tests/test_arrow_spool.py": {"arrow", "log", "parquet", "self.con", "super()"},
    "tests/test_backfill2_pg.py": {"log"},
    "tests/test_benchmark.py": {"s"},  # Store
    "tests/test_claim_guard.py": {"self.store"},  # Store.sql
    "tests/test_delete_source.py": {"fresh"},
    "tests/test_deploy_flights.py": {"md"},
    "tests/test_epoch.py": {"IngestLog(h.store.con, h.ingest_config)", "expecting_one", "fresh"},
    "tests/test_ingest_log2.py": {"grouped", "log"},
    "tests/test_ingest_pipeline.py": {"log"},
    # A TimingProxy (scripts/perf/ab.py), not a connection; the product settles it through duck_views.
    "tests/test_perf_harness.py": {"proxy"},
    "tests/test_pg_tls.py": {"log"},
    "tests/test_phase1.py": {"log"},
    "tests/test_phase2.py": {"self.log"},
    "tests/test_postgres.py": {"observer", "s"},  # Stores
    "tests/test_protocols.py": {"observer", "old", "s"},
    "tests/test_replica_capture.py": {
        "log",
        "type(log)(log.con, log.config)",
        "type(log)(log.con, replace(log.config, heartbeat_writer='self'))",
    },
    "tests/test_retention2.py": {"log"},
    "tests/test_roundtrips.py": {"log", "other", "setup"},
    "tests/test_row_security.py": {"e", "env", "self"},  # the test's Env
    "tests/test_runtime.py": {"log"},
    "tests/test_setup_flight.py": {"REAL_MD(md.real)"},
    "tests/test_source_kind.py": {"log"},
    "tests/test_sql_fold_e2e.py": {"self.log"},
    "tests/test_table_hold.py": {"log"},
    "tests/test_source_inventory.py": {"df.MD(guard)"},  # the registry writer
    "tests/test_unit_keys.py": {"log"},
    "tests/upgrade_md.py": {"md", "df.MD", "BASE"},  # the registry writer; BASE is df.MD
    "tests/test_unit_lifecycle.py": {"fresh"},
    "tests/test_unit_store.py": {"log"},
    "tests/test_unit_store_shape.py": {"log"},
}


def duckdb_calls(source, allowed=frozenset()):
    """Calls of a METHOD whose receiver isn't in `allowed`: (line, call)."""
    return [
        (node.lineno, ast.unparse(node.func))
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr in METHODS
        and ast.unparse(node.func.value) not in allowed
    ]


def test_no_bare_register_on_a_duckdb_connection():
    found = [
        f"{rel}:{line} {call}"
        for path in sorted(
            [*(ROOT / "src").rglob("*.py"), *(ROOT / "tests").rglob("*.py")]
            + [*(ROOT / "scripts").rglob("*.py")]
        )
        for rel in [path.relative_to(ROOT).as_posix()]
        for line, call in duckdb_calls(path.read_text(), NOT_DUCKDB.get(rel, set()))
    ]
    assert found == []


def test_the_guard_fails_closed():
    """Any receiver not named is flagged: a new connection name, a call, a cursor."""
    source = (
        "local.register('v', t)\nx.cursor().register('v', t)\ncon.sql('SELECT 1')\n"
        "c.install_extension('json')\nlog.register(1)\n"
    )
    assert [line for line, _ in duckdb_calls(source, {"log"})] == [1, 2, 3, 4]


@pytest.mark.parametrize("name", ["settle", "register", "registered"])
def test_the_module_exports(name):
    assert callable(getattr(duck_views, name))

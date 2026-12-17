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
    con = duckdb.connect()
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
# Receivers that are DuckDB connections in this codebase (self.con, log.con, apply.con, duck...).
# Others with these method names aren't: IngestLog.register, md.register, poll and atexit.
CONNECTIONS = {"con", "duck", "connection"}
ALLOWED = {
    ROOT / "src/cdc_flight/core/runtime/duck_views.py",
    ROOT / "tests/test_arrow_spool.py",  # its Recording wrapper delegates to the real connection
}


def test_no_bare_register_on_a_duckdb_connection():
    found = []
    for path in sorted([*(ROOT / "src").rglob("*.py"), *(ROOT / "tests").rglob("*.py")]):
        if path in ALLOWED:
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
                continue
            receiver = node.func.value
            name = (
                receiver.attr
                if isinstance(receiver, ast.Attribute)
                else getattr(receiver, "id", None)
            )
            if node.func.attr in METHODS and name in CONNECTIONS:
                found.append(f"{path.relative_to(ROOT)}:{node.lineno} {ast.unparse(node.func)}")
    assert found == []


def test_the_guard_sees_a_bare_register():
    tree = ast.parse("self.con.register('v', t)\nlog.con.unregister('v')\nmd.register(x)")
    hits = [
        n
        for n in ast.walk(tree)
        if isinstance(n, ast.Call)
        and n.func.attr in METHODS
        and isinstance(n.func.value, ast.Attribute)
        and n.func.value.attr in CONNECTIONS
    ]
    assert len(hits) == 2


@pytest.mark.parametrize("name", ["settle", "register", "registered"])
def test_the_module_exports(name):
    assert callable(getattr(duck_views, name))

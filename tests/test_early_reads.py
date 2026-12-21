"""Reads that stop early never cover SQL that can raise on a later row.

On duckdb 2.0 a parallel scan runs ahead of the first fetch: fetchone() or fetchmany() on a
partly read result can raise an error from a row the caller never reads (1.5.6 didn't). The
per-row errors the product writes are the mirror casts (cast_sql, with its error() guards), so
every function that builds them may only read results whole, or read one row of a statement that
reads every source row before it returns (an aggregate). The allowlist says why for each one.

The check is per function: a statement built in one function and read early by its caller escapes
it (today every built statement runs whole, as a MERGE or an INSERT). It also doesn't look inside
the SQL, so a LIMIT over a cast projection, which stops a result early without fetchone(), needs
a reviewer's eye.
"""

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src" / "cdc_flight"
EARLY = {"fetchone", "fetchmany"}
CASTS = {"cast_sql", "source_sql"}
ALLOWED = {
    ("core/apply/apply.py", "_merge"): "the precheck's fetchone() is one count(*) row",
    ("core/backfill/append_backfill.py", "_copy_rows"): (
        "fetchmany() reads the PostgreSQL cursor; the casts run in a whole INSERT"
    ),
}
OWNERS = {("sources/postgres/types.py", "_array_sql"), ("sources/postgres/types.py", "cast_sql")}


def early_reads(source):
    """(function, line) for each fetchone/fetchmany in a function that builds per-row casts."""
    found = []
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        names = {
            n.attr if isinstance(n, ast.Attribute) else n.id
            for n in ast.walk(node)
            if isinstance(n, (ast.Attribute, ast.Name))
        }
        if names & CASTS:
            found += [
                (node.name, n.lineno)
                for n in ast.walk(node)
                if isinstance(n, ast.Attribute) and n.attr in EARLY
            ]
    return found


def functions_with_casts():
    for path in sorted(SRC.rglob("*.py")):
        rel = path.relative_to(SRC).as_posix()
        for name, line in early_reads(path.read_text()):
            if (rel, name) not in OWNERS:
                yield rel, name, line


def test_no_early_read_over_per_row_casts():
    unexpected = [
        f"{rel}:{line} {name}"
        for rel, name, line in functions_with_casts()
        if (rel, name) not in ALLOWED
    ]
    assert not unexpected, (
        "a partly read result over per-row casts can raise a later row's error on duckdb 2.0: "
        f"read it whole, or allowlist it with the reason it is one row: {unexpected}"
    )


def test_every_allowlisted_function_still_reads_early():
    seen = {(rel, name) for rel, name, _ in functions_with_casts()}
    assert set(ALLOWED) <= seen, sorted(set(ALLOWED) - seen)


def test_the_guard_fails_closed():
    source = (
        "def f(con, cast_sql):\n"
        "    return con.execute(f'SELECT {cast_sql(\"c0\", t)} FROM r').fetchone()\n"
    )
    assert early_reads(source) == [("f", 2)]


def test_only_the_casts_write_sql_errors():
    """error() in SQL text appears only where the casts are built."""
    writers = sorted(
        path.relative_to(SRC).as_posix()
        for path in SRC.rglob("*.py")
        if "error('" in path.read_text()
    )
    assert writers == ["sources/postgres/types.py"]

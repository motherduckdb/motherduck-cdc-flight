"""Tests that can't pass on a duckdb other than the one pyproject pins, by exact node id.

A duckdb CI leg (tests/test_ci_duckdb.py) runs the suite on another duckdb than the pin. Each entry
is expected to fail there (strict xfail: if it passes, the run fails, so an entry can't outlive its
reason), and the PR that moves the pin removes it. Nothing here applies when the installed duckdb is
the pin. Empty since the pin moved to 2.0.1.
"""

VERSION_BOUND: dict[str, str] = {}

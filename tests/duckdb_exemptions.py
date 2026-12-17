"""Tests that can't pass on a duckdb other than the one pyproject pins, by exact node id.

The duckdb 2.0 CI leg runs the suite on duckdb 2.0.1 while the pin is still 1.5.6. Each entry is
expected to fail there (strict xfail: if it passes, the run fails, so an entry can't outlive its
reason). The pin-bump PR removes them. Nothing here applies when the installed duckdb is the pin.
"""

VERSION_BOUND = {
    "tests/test_build_notifier.py::test_requirements_pin_the_packages_duckdb": (
        "the notifier pins the installed duckdb, which differs from pyproject's until the pin moves"
    ),
}

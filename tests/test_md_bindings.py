"""MotherDuck's own SQL functions, bound for real: every MD_* statement the Setup Flight's path
sends, as its code builds it, through DESCRIBE in the test org.

The setup tests drive these paths through a fake connection, which accepts any named parameter
or column. The fake once let `MD_GET_FLIGHT_RUN(run_id := ...)` through, but MotherDuck's
binder refuses it. Here a recording connection runs the real functions and keeps each statement
with its parameters, then MotherDuck binds them. DESCRIBE binds named parameters, argument
types and selected columns without running the function, so nothing is created, started or
deleted. The statements come from the code itself, never copied, so this can't drift from
what ships.
"""

import os
import uuid

import duckdb
import pytest

from cdc_flight.core.runtime import flight_schedules
from cdc_flight.deploy import deploy_dive, deploy_flights, setup_flight

ZERO = "00000000-0000-0000-0000-000000000000"


class Result:
    def __init__(self, rows, names=None):
        self.rows = rows
        self.description = [(n,) for n in (names or [])]

    def fetchall(self):
        return list(self.rows)

    def fetchone(self):
        return self.rows[0] if self.rows else None


class Recorder:
    """Answers each statement from `rows` (the first key found in its text wins) and records
    it with its parameters."""

    def __init__(self, rows=()):
        self.rows = list(rows)
        self.calls = []

    def execute(self, sql, params=None):
        self.calls.append((sql, None if params is None else list(params)))
        for key, value in self.rows:
            if key in sql:
                return value
        return Result([])

    def interrupt(self):
        pass


def _run_report_calls():
    con = Recorder(
        [
            ("MD_RUN_FLIGHT", Result([(uuid.UUID(ZERO), 1)])),
            ("MD_GET_FLIGHT_RUN", Result([("SUCCEEDED",)])),
        ]
    )
    setup_flight.make_run_report(con, wait=5, poll=0)(ZERO)
    return con.calls


def _bootstrap_calls():
    con = Recorder(
        [
            ("duckdb_databases()", Result([(1,)])),
            ("MD_LIST_DATABASE_SHARES", Result([("md:_share/cdc_ops/" + ZERO,)])),
            ("MD_LIST_DIVES", Result([(1,)])),
        ]
    )
    setup_flight.make_bootstrap(con)("owner", "org")
    return con.calls


def _delete_flight_calls():
    con = Recorder([("MD_GET_FLIGHT(", Result([("cdc-x-preflight", "me", "ACTIVE")]))])
    setup_flight.make_delete_flight(con, "me")(ZERO, "cdc-x-preflight")
    return con.calls


def _self_owner_calls():
    con = Recorder([("MD_GET_FLIGHT(", Result([("me",)]))])
    setup_flight._self_owner(con, {"MOTHERDUCK_FLIGHT_ID": ZERO})
    return con.calls


def _flight_schedules_calls():
    con = Recorder()
    flight_schedules._get(con, ZERO)
    return con.calls


def _dive_statements():
    """Both of dive_statements' shapes: a new Dive, and an update of the one with the title."""
    share = "md:_share/cdc_ops/" + ZERO
    found = Recorder([("MD_LIST_DIVES", Result([(ZERO,)]))])
    new = Recorder()
    out = []
    for con in (new, found):
        statements = deploy_dive.dive_statements(con, "CDC test title", "content", share)
        out += con.calls + [(s, None) for s in statements]
    return out


def _deploy_flights_calls():
    """deploy_flights.MD's statements for the Setup Flight's own definition: create, every
    field of update, the read-back state, the list and the grantee count."""
    desired = setup_flight.definition("0.0.0", "0.0.0")
    desired = deploy_flights.Desired(
        **{**desired.__dict__, "instance": desired.instance or "flight.standard"}
    )
    con = Recorder(
        [
            ("MD_GET_FLIGHT_VERSION", Result([tuple([None] * 8)], ["source_code"] * 8)),
            ("MD_GET_FLIGHT(", Result([("n", 1, "", "", "", "me")], ["flight_name",
             "current_version", "schedule_cron", "schedule_status", "status", "owner_name"])),
            ("MD_LIST_FLIGHT_GRANTEES", Result([(0,)], ["n"])),
        ]
    )  # fmt: skip
    md = deploy_flights.MD(con)
    md.create(desired)
    md.update(ZERO, desired, sorted(
        ["source_code", "requirements_txt", "config", "secrets", "instance",
         "max_runtime_sec", "schedule", "chart"]))  # fmt: skip
    md.state(ZERO)
    md.flights(True)
    md.grantees(ZERO)
    return con.calls


def _start_statements():
    """The `start` action's own statements, when that action is present."""
    table = getattr(setup_flight, "START_STATEMENTS", {})
    return [
        (sql.replace("{ops}", '"cdc_ops"'), list(params) if params is not None else None)
        for sql, params in table.values()
    ]


SOURCES = {
    "run_report": _run_report_calls,
    "bootstrap": _bootstrap_calls,
    "delete_flight": _delete_flight_calls,
    "self_owner": _self_owner_calls,
    "flight_schedules": _flight_schedules_calls,
    "dive_statements": _dive_statements,
    "deploy_flights": _deploy_flights_calls,
    "start": _start_statements,
}


def md_statements():
    """[(source, sql, params)] for every recorded statement that calls an MD_* function."""
    out = []
    for name, collect in SOURCES.items():
        for sql, params in collect():
            if "MD_" in sql.upper():
                out.append((name, sql, params))
    return out


def test_every_source_records_its_md_statements():
    """Locally: each path still reaches MotherDuck's functions, so the remote case binds what
    ships. A path that stops recording would quietly drop out of the binding check."""
    found = {name for name, _, _ in md_statements()}
    expected = set(SOURCES) - (
        {"start"} if not hasattr(setup_flight, "START_STATEMENTS") else set()
    )
    assert found == expected


def test_run_report_names_a_run_by_flight_and_number():
    texts = [sql for sql, _ in _run_report_calls()]
    assert not any("run_id :=" in t for t in texts)
    assert any("ORDER BY line_number DESC" in t for t in texts)


@pytest.mark.motherduck
def test_setup_md_statements_bind():
    """Every recorded MD_* statement binds in the test org. Creates nothing: DESCRIBE only."""
    if os.getenv("CDC_TEST_MD") != "1":
        pytest.skip("set CDC_TEST_MD=1 to run real MotherDuck probes")
    import conftest

    conftest.md_token()
    statements = md_statements()
    failures = []
    with duckdb.connect("md:") as con:
        for name, sql, params in statements:
            try:
                con.execute("DESCRIBE " + sql, params or []).fetchall()
            except Exception as exc:
                failures.append(f"{name}: {type(exc).__name__}: {str(exc).splitlines()[0]}")
    assert failures == []
    assert len(statements) >= 20

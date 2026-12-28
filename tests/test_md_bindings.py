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

import ast
import io
import os
import re
import uuid
from pathlib import Path

import duckdb
import pytest
import srcscan

from cdc_flight.core.runtime import flight_schedules
from cdc_flight.deploy import deploy_dive, deploy_flights, setup_cli, setup_flight

ZERO = "00000000-0000-0000-0000-000000000000"
# Every name the recorded statements carry starts with this, so a bind that ever did work could
# only touch a probe object, and the remote node checks afterwards that none exists.
PROBE = "cdc-bindprobe"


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
    name = PROBE + "-preflight"
    con = Recorder([("MD_GET_FLIGHT(", Result([(name, "me", "ACTIVE")]))])
    setup_flight.make_delete_flight(con, "me")(ZERO, name)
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
        statements = deploy_dive.dive_statements(con, PROBE + " dive", "content", share)
        out += con.calls + [(s, None) for s in statements]
    return out


def _inspect_calls():
    """The Dive inspection's reads: a listed Dive, and one registered action Flight."""
    con = Recorder(
        [
            ("current_user", Result([("me",)])),
            ("FROM MD_LIST_DIVES", Result([(ZERO, "me", "d", 1)])),
            ("FROM MD_GET_DIVE_VERSION", Result([("ops", "md:_share/cdc_ops/" + ZERO)])),
            ("FROM MD_GET_DIVE(", Result([('"__CDC_FLIGHTS__"',)])),
            ("duckdb_databases", Result([(1,)])),
            ("duckdb_tables", Result([(1,)])),
            ("main.flights", Result([(PROBE, "table-action", ZERO)])),
            ("MD_GET_FLIGHT_VERSION", Result([([],)])),
            ("MD_GET_FLIGHT(", Result([("me", 1)])),
        ]
    )
    deploy_dive.inspect(
        con,
        title=PROBE + " dive",
        database="cdc_ops",
        share="md:_share/cdc_ops/" + ZERO,
        expect_user="me",
    )
    return con.calls


def _deploy_flights_calls():
    """deploy_flights.MD's statements for the Setup Flight's own definition: create, every
    field of update, the read-back state, the list and the grantee count."""
    desired = setup_flight.definition("0.0.0", "0.0.0")
    desired = deploy_flights.Desired(
        **{
            **desired.__dict__,
            "name": PROBE + "-setup",
            "instance": desired.instance or "flight.standard",
        }
    )
    con = Recorder(
        [
            ("MD_GET_FLIGHT_VERSION", Result([tuple([None] * 8)], ["source_code"] * 8)),
            ("MD_GET_FLIGHT(", Result([("n", 1, "", "", "", "me")], ["flight_name",
             "current_version", "schedule_cron", "schedule_status", "status", "owner_name"])),
            ("MD_LIST_FLIGHT_GRANTEES", Result([(0,)], ["n"])),
            ("MD_LIST_FLIGHT_RUNS", Result([], ["run_number", "status", "flight_version"])),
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
    md.runs(ZERO)
    return con.calls


def _setup_cli_calls():
    """cdc-flight-deploy setup's own statements: one dry run, through main."""
    con = Recorder(
        [
            ("MD_RUN_FLIGHT", Result([(uuid.UUID(ZERO), 1)])),
            ("MD_GET_FLIGHT_RUN", Result([("SUCCEEDED", 0)])),
            ("MD_GET_FLIGHT_LOGS", Result([('{"status": "would", "run_id": "r"}',)])),
            ("cdc_ops.main.flights", Result([(ZERO,)])),
        ]
    )
    setup_cli.main(["start", "--source", PROBE], con=con, out=io.StringIO(), sleep=lambda s: None)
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
    "setup_cli": _setup_cli_calls,
    "inspect": _inspect_calls,
}


# ---- the recorder's coverage: every MD_ literal on the setup path is recorded, or ruled out --

ROOT = Path(__file__).resolve().parents[1]
# The modules the Setup Flight's path runs MD_* statements from (and the `start` action's, in the
# same module). A new module on the path goes here.
SETUP_PATH_FILES = (
    "src/cdc_flight/deploy/setup_flight.py",
    "src/cdc_flight/deploy/deploy_dive.py",
    "src/cdc_flight/deploy/deploy_flights.py",
    "src/cdc_flight/core/runtime/flight_schedules.py",
    # cdc-flight-deploy setup, the Setup Flight's client: the same MD_ functions, from a terminal
    "src/cdc_flight/deploy/setup_cli.py",
    # recursively (srcscan.src_files): a flat glob would miss a subpackage
    *(str(p.relative_to(ROOT)) for p in srcscan.src_files(srcscan.SRC / "core" / "setup")),
)
# (file stem, enclosing function) -> the SOURCES entry that records its statements.
COVERED = {
    ("setup_flight", "make_bootstrap.bootstrap"): "bootstrap",
    ("setup_flight", "make_delete_flight.delete_flight"): "delete_flight",
    ("setup_flight", "make_run_report.run_report"): "run_report",
    ("setup_flight", "_self_owner"): "self_owner",
    # start's own statements, module-level constants it lists in START_STATEMENTS.
    ("setup_flight", "<module>"): "start",
    ("deploy_dive", "dive_statements"): "dive_statements",
    ("deploy_dive", "flight_record"): "inspect",
    ("deploy_dive", "declared_inputs"): "inspect",
    ("deploy_dive", "other_run_grantees"): "inspect",
    ("deploy_dive", "_live_dive"): "inspect",
    ("deploy_flights", "MD.flights"): "deploy_flights",
    ("deploy_flights", "MD.state"): "deploy_flights",
    ("deploy_flights", "MD.grantees"): "deploy_flights",
    ("deploy_flights", "MD.runs"): "deploy_flights",
    ("deploy_flights", "MD.create"): "deploy_flights",
    ("deploy_flights", "MD.update"): "deploy_flights",
    ("flight_schedules", "_get"): "flight_schedules",
    # its statements are module-level constants (RUN, STATE, LAST_LINES)
    ("setup_cli", "<module>"): "setup_cli",
}
# (file stem, enclosing function) -> why the Setup Flight never runs it.
NOT_ON_SETUP_PATH = {
    (
        "flight_schedules",
        "unschedule",
    ): "Delete source's schedule-off; setup's discard deletes Flights instead",
}
MD_CALL = re.compile(r"\bMD_[A-Z_]+(?=\s*\()")


def md_literal_sites(text):
    """{enclosing function: {MD_ function names}} for the string literals in `text` that call an
    MD_* function. Docstrings don't count: they describe, they don't run."""
    tree = ast.parse(text)
    docstrings = set()
    for node in ast.walk(tree):
        body = getattr(node, "body", None)
        if isinstance(body, list) and body and isinstance(body[0], ast.Expr):
            if isinstance(body[0].value, ast.Constant) and isinstance(body[0].value.value, str):
                docstrings.add(id(body[0].value))
    sites = {}

    def walk(node, stack):
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                walk(child, [*stack, child.name])
                continue
            if (
                isinstance(child, ast.Constant)
                and isinstance(child.value, str)
                and id(child) not in docstrings
            ):
                names = set(MD_CALL.findall(child.value))
                if names:
                    sites.setdefault(".".join(stack) or "<module>", set()).update(names)
            walk(child, stack)

    walk(tree, [])
    return sites


def coverage_errors(texts, covered, ruled_out, recorded):
    """`texts`: {file stem: source}. `recorded`: {SOURCES name: {MD_ names it recorded}}. Every
    site is listed exactly once, no listing is stale, and each covered site's MD_ functions all
    appear in what its source recorded."""
    errors = []
    found = {}
    for stem, text in texts.items():
        for where, names in md_literal_sites(text).items():
            found[(stem, where)] = names
    for key in sorted(found):
        if key in covered and key in ruled_out:
            errors.append(f"{key}: both covered and ruled out")
        elif key not in covered and key not in ruled_out:
            errors.append(
                f"{key}: an MD_ statement the binding check doesn't record ({sorted(found[key])})"
            )
        elif key in covered:
            missing = found[key] - recorded.get(covered[key], set())
            if missing:
                errors.append(f"{key}: {covered[key]} doesn't record {sorted(missing)}")
    for key in sorted(set(covered) | set(ruled_out)):
        if key not in found:
            errors.append(f"{key}: listed but has no MD_ statement (stale)")
    return errors


def _recorded():
    out = {}
    for name, sql, _ in md_statements():
        out.setdefault(name, set()).update(MD_CALL.findall(sql))
    return out


def _texts():
    return {Path(f).stem: (ROOT / f).read_text() for f in SETUP_PATH_FILES}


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


def test_every_md_statement_on_the_setup_path_is_recorded_or_ruled_out():
    assert coverage_errors(_texts(), COVERED, NOT_ON_SETUP_PATH, _recorded()) == []


def test_canary_an_unrecorded_md_statement_fails():
    text = 'def new_step(con):\n    con.execute("SELECT * FROM MD_LIST_SECRETS()")\n'
    errors = coverage_errors({"setup_flight": text}, {}, {}, {})
    assert errors == [
        "('setup_flight', 'new_step'): an MD_ statement the binding check doesn't record "
        "(['MD_LIST_SECRETS'])"
    ]


def test_canary_a_covered_site_its_source_doesnt_record_fails():
    text = 'def step(con):\n    con.execute("SELECT 1 FROM MD_GET_FLIGHT(flight_id := ?)")\n'
    covered = {("setup_flight", "step"): "run_report"}
    errors = coverage_errors({"setup_flight": text}, covered, {}, {"run_report": {"MD_RUN_FLIGHT"}})
    assert errors == ["('setup_flight', 'step'): run_report doesn't record ['MD_GET_FLIGHT']"]


def test_canary_a_stale_listing_and_a_docstring_fail_and_pass():
    text = 'def step(con):\n    """Calls MD_GET_FLIGHT(flight_id := ...) in prose."""\n'
    errors = coverage_errors({"setup_flight": text}, {}, {("setup_flight", "step"): "x"}, {})
    assert errors == ["('setup_flight', 'step'): listed but has no MD_ statement (stale)"]


def test_run_report_names_a_run_by_flight_and_number():
    texts = [sql for sql, _ in _run_report_calls()]
    assert not any("run_id :=" in t for t in texts)
    assert any("ORDER BY line_number DESC" in t for t in texts)


def probes(con):
    """(Flights, Dives) in the org whose name starts with PROBE."""
    flights = con.execute(
        'SELECT count(*) FROM MD_LIST_FLIGHTS("LIMIT" := 10000, "OFFSET" := 0, owner_only := false) '
        "WHERE flight_name LIKE ?",
        [PROBE + "%"],
    ).fetchone()[0]
    dives = con.execute(
        "SELECT count(*) FROM MD_LIST_DIVES() WHERE title LIKE ?", [PROBE + "%"]
    ).fetchone()[0]
    return flights, dives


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
        before = probes(con)
        for name, sql, params in statements:
            try:
                con.execute("DESCRIBE " + sql, params or []).fetchall()
            except Exception as exc:
                failures.append(f"{name}: {type(exc).__name__}: {str(exc).splitlines()[0]}")
        after = probes(con)
    assert failures == []
    # In case MotherDuck ever did work at bind: no probe-named Flight or Dive, before or after.
    assert (before, after) == ((0, 0), (0, 0))
    assert len(statements) >= 20

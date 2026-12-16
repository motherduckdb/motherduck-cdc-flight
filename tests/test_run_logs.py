"""Run logs (run_logs.py, logredact.py): what a run's log lines write to
`cdc_ops.run_logs`, and the proof that no secret reaches it.

All local: a local DuckDB file attached as `cdc_ops` stands in for the MotherDuck
database (as tests/test_ops.py does), and no PostgreSQL is reached. Each secret is a
distinct marker string, fed through each captured path; every column of every written
row is then searched for it.
"""

import ast
import gc
import io
import json
import logging
import os
import subprocess
import sys
import textwrap
from contextlib import redirect_stdout
from pathlib import Path

import duckdb
import pytest
from flight_stub import SHA, VERSION, build_flight
from srcscan import rel, src_files

from cdc_flight import cli, epoch_flight
from cdc_flight.core.backfill.generation_spec import InvariantViolation
from cdc_flight.core.log import expiry
from cdc_flight.core.log.ingest_log import SourceMismatch
from cdc_flight.core.ops import ops
from cdc_flight.core.runtime import explain, flightlog, run_logs
from cdc_flight.core.runtime.logredact import REDACTED, Redactor

ROOT = Path(__file__).resolve().parents[1]

# The markers: each one alone must never be written.
USER = "u_leak_7q"
PASSWORD = {"keyword": "pw leak 7q", "uri": "pw_leak_7q"}  # keyword form: quoted, a space
HOST = "host-leak-7q.example.com"
SSL_PASSWORD = "sslval_q7m4"
TOKEN = "eyJleak7qAAAA.payload7qBB.sig7qCC"  # JWT-shaped
PG_PASSWORD = "pgval_q7m3"
X_PASSWORD = "xval_q7m2"
# A DSN this run doesn't hold: only the pattern layer can catch it.
OTHER = {
    "keyword": "host=other.example user=other_user password=other_pw_7q dbname=x",
    "uri": "postgresql://other_user:other_pw_7q@other.example/x",
}
DSN_ENV = "cdc_pg_DSN"  # a Flight's <secret>_<key>, named through CDC_DSN_ENV


def dsn(form):
    if form == "keyword":
        return (
            f"host={HOST} port=5432 dbname=shop user={USER} "
            f"password='{PASSWORD['keyword']}' sslpassword={SSL_PASSWORD} sslmode=require"
        )
    return f"postgresql://{USER}:{PASSWORD['uri']}@{HOST}:5432/shop?sslpassword={SSL_PASSWORD}"


def test_the_markers_are_distinct():
    """No marker contains another, so each one is caught on its own merit."""
    every = [USER, HOST, SSL_PASSWORD, TOKEN, PG_PASSWORD, X_PASSWORD, *PASSWORD.values()]
    assert not [(a, b) for a in every for b in every if a != b and a in b]


def markers(form):
    return [PASSWORD[form], HOST, SSL_PASSWORD, TOKEN, PG_PASSWORD, X_PASSWORD, dsn(form)]


@pytest.fixture(params=["keyword", "uri"])
def form(request):
    return request.param


@pytest.fixture
def secrets_env(monkeypatch, form):
    for key, value in {
        "CDC_DSN_ENV": DSN_ENV,
        DSN_ENV: dsn(form),
        "MOTHERDUCK_TOKEN": TOKEN,
        "PGPASSWORD": PG_PASSWORD,
        "x_password": X_PASSWORD,  # lower case: the suffix match ignores case
    }.items():
        monkeypatch.setenv(key, value)
    return form


@pytest.fixture
def logs_on(secrets_env):
    run_logs._reset()
    assert run_logs.bake(7) is True
    yield run_logs.active()
    run_logs._reset()


@pytest.fixture
def ops_con(tmp_path):
    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path / 'cdc_ops.duckdb'}' AS cdc_ops")
    yield con
    con.close()


def flush(con, **kw):
    return run_logs.flush(
        con,
        **{
            "command": "ingest",
            "store": "cdc_internal",
            "source_id": "s",
            "database": "cdc_ops",
            "run_id": "r1",
            **kw,
        },
    )


def rows(con, source="s"):
    cursor = con.execute(
        "SELECT * REPLACE (ts::VARCHAR AS ts, written_at::VARCHAR AS written_at) "
        "FROM cdc_ops.main.run_logs WHERE source_id=? ORDER BY run_id, seq",
        [source],
    )
    names = [d[0] for d in cursor.description]
    return [dict(zip(names, r)) for r in cursor.fetchall()]


def everything(con):
    """Every column of every row, as one text."""
    return json.dumps(
        con.execute("SELECT COLUMNS(*)::VARCHAR FROM cdc_ops.main.run_logs").fetchall(), default=str
    )


def meta(con):
    found = [json.loads(r["fields"]) for r in rows(con) if r["kind"] == "meta"]
    return found[0] if found else dict(redacted=0, redacted_names=0, dropped=0)


def assert_clean(con, form):
    text = everything(con)
    for marker in markers(form):
        assert marker not in text, marker
    assert "other_pw_7q" not in text


class NoWrite:
    """A stdout that swallows lines (the run's printed output isn't under test)."""

    def write(self, _text):
        pass

    def flush(self):
        pass


# 1. Every captured path, fed secrets ----------------------------------------------------


class Info:
    def __init__(self, held):
        self.held = held


class Registry:
    def __init__(self, name):
        self.name = name

    def registry(self):
        return [{"relation_id": 7, "schema_name": self.name, "table_name": "t"}]


class Retention:
    def __init__(self, message):
        self.message = message

    def expire(self, *args):
        raise InvariantViolation(self.message)


def _event(text):
    flightlog.emit("table", "ok", key=text)


def _timing(text):
    flightlog.timing("connect", note=text)


def _held_note(text):
    explain.tables_held(flightlog.Run(), Registry(text), Info({7: ("renamed", "")}))


def _warning(text):
    logging.getLogger("cdc_flight.test").warning("lost %s", text)


def _expiry(text):
    assert expiry._expire(Retention(f"pin of {text} broke"), text, "g", 1, 2) == "invariant"


def _unrelated(form):
    flightlog.emit("table", "ok", detail=OTHER[form])


# (path, what feeds it, the exact `redacted` count): a field holding the whole DSN is one
# replacement (the DSN is a known value, replaced before its parts); a dropped value never
# reaches the redactor, so it adds nothing. No host is left to count in either case.
PATHS = [
    ("event", _event, 1),
    ("timing", _timing, 1),
    ("held note", _held_note, 1),
    ("warning args", _warning, 0),
    ("expiry exception", _expiry, 0),
]


@pytest.mark.parametrize("name,path,redacted", PATHS, ids=[p[0] for p in PATHS])
def test_each_captured_path_writes_no_secret(logs_on, ops_con, form, name, path, redacted):
    with redirect_stdout(NoWrite()):
        path(dsn(form))
    assert flush(ops_con) == "written"
    assert_clean(ops_con, form)
    assert meta(ops_con) == dict(dropped=0, redacted=redacted, redacted_names=0), name
    assert (REDACTED in everything(ops_con)) is bool(redacted)


def test_bare_secret_values_are_caught_by_the_known_values_layer(logs_on, ops_con, form):
    """No key, no URI: only the values read from the environment can catch these."""
    with redirect_stdout(NoWrite()):
        flightlog.emit(
            "table",
            "ok",
            a=PASSWORD[form],
            b=X_PASSWORD,
            c=SSL_PASSWORD,
            d=PG_PASSWORD,
            e=f"near {HOST}",
        )
    assert flush(ops_con) == "written"
    assert_clean(ops_con, form)
    assert meta(ops_con) == dict(dropped=0, redacted=4, redacted_names=1)


def test_the_pattern_layer_catches_a_dsn_this_run_doesnt_hold(logs_on, ops_con, form):
    with redirect_stdout(NoWrite()):
        _unrelated(form)
    assert flush(ops_con) == "written"
    assert_clean(ops_con, form)
    assert meta(ops_con)["redacted"] == 1


def test_a_warning_keeps_its_template_and_exception_names_only(logs_on, ops_con, form):
    with redirect_stdout(NoWrite()):
        _expiry(dsn(form))
        # A class loaded after the bake (as duckdb's are in a Flight) is still a name. The
        # walk finds it through __subclasses__, which holds weak references: keep this one
        # alive (a module holds a real one), and collect, so the outcome isn't up to the GC.
        loaded = type("LoadedLaterError", (Exception,), {})
        gc.collect()
        logging.getLogger("cdc_flight.test").warning("write failed (%s)", "LoadedLaterError")
        logging.getLogger("cdc_flight.test").warning("count %s of %s", 3, dsn(form))
    assert flush(ops_con) == "written"
    found = [json.loads(r["fields"]) for r in rows(ops_con) if r["kind"] == "warning"]
    assert found[0] == {
        "logger": "cdc_flight.expiry",
        "template": "expiry: pin %s: %s",
        "args": ["?", "?"],
    }
    assert found[1]["args"] == ["LoadedLaterError"]
    assert loaded.__name__ == "LoadedLaterError"  # alive until the walk has run
    assert found[2]["args"] == [3, "?"]
    assert [r["level"] for r in rows(ops_con) if r["kind"] == "warning"] == [
        "ERROR",
        "WARNING",
        "WARNING",
    ]
    assert_clean(ops_con, form)


def test_an_uncaught_exception_leaves_only_its_type(logs_on, ops_con, form):
    try:
        try:
            raise ValueError(f"cannot reach {dsn(form)}")
        finally:
            outcome = flush(ops_con, result=run_logs.result_of({"step": "slot"}))
    except ValueError:
        pass
    assert outcome == "written"
    result = [json.loads(r["fields"]) for r in rows(ops_con) if r["kind"] == "result"]
    assert result == [{"error": "ValueError", "status": "failed", "step": "slot"}]
    assert_clean(ops_con, form)
    assert meta(ops_con)["redacted"] == 0  # dropped by the rule, never redacted


class NoStore:
    """preflight's `md:` bootstrap connection, stubbed: nothing is reached."""

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, *args):
        return self


class Kept:
    """The local connection, kept open across the command's own close()."""

    def __init__(self, con):
        self.con = con

    def __getattr__(self, name):
        return getattr(self.con, name)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def close(self):
        pass


def test_waiting_for_primary_writes_its_status_never_its_message(
    logs_on, ops_con, form, monkeypatch
):
    """cli.py's waiting_for_primary prints str(exc); the run logs keep the status only."""
    from cdc_flight.core.log import bootstrap
    from cdc_flight.core.ops import ops_ingest
    from cdc_flight.sources.postgres.standby import WaitingForPrimary

    for key, value in dict(
        CDC_SOURCE_ID="s", CDC_TABLES='["public.t"]', CDC_HEARTBEAT_WRITER="external"
    ).items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(sys, "argv", ["cdc-flight", "preflight"])
    # preflight's CREATE DATABASE goes to a stub; the run's own connection is local.
    monkeypatch.setattr(
        cli.duckdb, "connect", lambda path, **k: NoStore() if path == "md:" else Kept(ops_con)
    )

    def wait(*a, **k):
        raise WaitingForPrimary(f"no slot on {dsn(form)}")

    monkeypatch.setattr(bootstrap, "bootstrap_log", wait)
    monkeypatch.setattr(ops_ingest, "report_preflight", lambda *a, **k: "written")
    out = io.StringIO()
    with redirect_stdout(out), pytest.raises(SystemExit) as exited:
        cli.main()
    assert exited.value.code == 3  # unchanged by the logs write
    assert dsn(form) in out.getvalue()  # the printed line still carries it, as before
    result = [r for r in rows(ops_con) if r["kind"] == "result"]
    assert len(result) == 1 and result[0]["status"] == "waiting_for_primary"
    assert {r["command"] for r in rows(ops_con)} == {"preflight"}
    assert_clean(ops_con, form)


def test_an_action_refusal_keeps_its_kind_never_its_text(logs_on, ops_con, form, monkeypatch):
    """epoch_flight's attach refusal embeds the exception's text; the result row keeps
    the action, status, exit code and the refusal's kind only."""
    monkeypatch.setattr(epoch_flight.duckdb, "connect", lambda *a, **k: Kept(ops_con))
    monkeypatch.setattr(
        epoch_flight, "open_log", lambda *a, **k: (_ for _ in ()).throw(SourceMismatch(dsn(form)))
    )
    owner = epoch_flight.Owner(source_id="s", dsn_env=DSN_ENV)
    environ = dict(
        os.environ,
        CDC_ACTION="recover-slot",
        CDC_EXPECTED_EPOCH="1",
        CDC_CONFIRM="RECOVER s EPOCH 2",
        CDC_DRY_RUN="1",
        MOTHERDUCK_FLIGHT_RUN_ID="00000000-0000-0000-0000-00000000000a",
    )
    out = io.StringIO()
    with redirect_stdout(out):
        code = epoch_flight.main(owner, environ)
    assert code == 2
    assert dsn(form) in out.getvalue()  # the printed result is unchanged
    result = [json.loads(r["fields"]) for r in rows(ops_con) if r["kind"] == "result"]
    assert result == [
        {
            "action": "recover-slot",
            "dry_run": True,
            "exit_code": 2,
            "refusal": "refused",
            "status": "refused",
        }
    ]
    assert {r["command"] for r in rows(ops_con)} == {"epoch"}
    assert_clean(ops_con, form)


def test_a_role_named_after_its_schema_is_not_a_leak(monkeypatch, ops_con):
    monkeypatch.setenv("CDC_DSN_ENV", DSN_ENV)
    monkeypatch.setenv(DSN_ENV, "host=db.example.com user=analytics password=pw_x_1234")
    run_logs._reset()
    try:
        assert run_logs.bake(7)
        with redirect_stdout(NoWrite()):
            flightlog.emit("table", "ok", key="analytics.orders")
            flightlog.emit("whois", "ok", user="analytics")
            flightlog.emit("connect", "ok", target="db.example.com:5432")
        assert flush(ops_con) == "written"
    finally:
        run_logs._reset()
    events = [r for r in rows(ops_con) if r["kind"] == "event"]
    assert events[0]["table_name"] == "analytics.orders"
    assert json.loads(events[1]["fields"]) == {"user": REDACTED}
    assert json.loads(events[2]["fields"]) == {"target": f"{REDACTED}:5432"}
    assert meta(ops_con) == dict(dropped=0, redacted=0, redacted_names=2)


def test_the_redactor_rules():
    redactor = Redactor(secrets=["s3cret-value"], hosts=["db.example.com"], users=["analytics"])
    assert redactor.text("analytics") == (REDACTED, 0, 1)
    assert redactor.text("analytics.orders") == ("analytics.orders", 0, 0)
    assert redactor.text("x s3cret-value y") == (f"x {REDACTED} y", 1, 0)
    assert redactor.text("at db.example.com:5432") == (f"at {REDACTED}:5432", 0, 1)
    assert redactor.text("password='a b\\' c' next") == (f"password={REDACTED} next", 1, 0)
    assert redactor.text("x://u:p@h/d") == (f"x://{REDACTED}@h/d", 1, 0)
    assert redactor.text("password=s3cret-value") == (f"password={REDACTED}", 1, 0)
    assert redactor.text("eyJabcd.efgh1.sig") == (REDACTED, 1, 0)
    assert redactor.text(42) == ("42", 0, 0)
    # A known secret inside a quoted keyword value is one hit, not two.
    quoted = Redactor(secrets=["p w_1234"])
    assert quoted.text("password='p w_1234'") == (f"password='{REDACTED}'", 1, 0)


# 2. Templates are literals ---------------------------------------------------------------

LEVELS = {"debug", "info", "warning", "error", "exception", "critical"}


def _logging_call(node):
    func = node.func
    if not isinstance(func, ast.Attribute) or func.attr not in LEVELS | {"log"}:
        return False
    target = func.value
    if isinstance(target, ast.Name):
        return target.id in ("logger", "logging", "log")
    return (
        isinstance(target, ast.Call)
        and isinstance(target.func, ast.Attribute)
        and target.func.attr == "getLogger"
    )


def test_every_logging_template_in_the_package_is_a_literal():
    """The warning record keeps the template as is: it must be code, never data."""
    bad = []
    for path in src_files():
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Call) and _logging_call(node):
                args = node.args[1:] if node.func.attr == "log" else node.args
                if not args or not (
                    isinstance(args[0], ast.Constant) and isinstance(args[0].value, str)
                ):
                    bad.append(f"{rel(path)}:{node.lineno}")
    assert bad == []


# 3. Never fails a run ----------------------------------------------------------------------


class Failing:
    def __init__(self, con):
        self.con = con

    def execute(self, sql, *args):
        if "INSERT INTO" in sql and "run_logs" in sql:
            raise duckdb.IOException("disk gone")
        return self.con.execute(sql, *args)

    def interrupt(self):
        self.con.interrupt()


def test_the_write_never_raises(logs_on, ops_con):
    with redirect_stdout(NoWrite()):
        flightlog.emit("lease", "ok")
    assert flush(Failing(ops_con)) == "failed:IOException"
    with redirect_stdout(NoWrite()):
        flightlog.emit("lease", "ok")
    assert flush(ops_con, remaining=ops.MARGIN - 1) == "skipped:time"
    ops_con.execute("DETACH cdc_ops")
    with redirect_stdout(NoWrite()):
        flightlog.emit("lease", "ok")
    assert flush(ops_con) == "skipped:local"


# 4. Unchanged stdout ------------------------------------------------------------------------


def test_capture_doesnt_change_the_printed_lines(secrets_env):
    def printed():
        out = io.StringIO()
        with redirect_stdout(out):
            flightlog.emit("table", "ok", key="public.t", rows=3, effect=["a", "b c"])
            flightlog.timing("append", n=1, wall=0.25)
            flightlog.note("append_durable", "append batch 1 is durable", n=1)
        return [line.rsplit(" ts=", 1)[0] for line in out.getvalue().splitlines()]

    run_logs._reset()
    off = printed()
    try:
        assert run_logs.bake(7)
        on = printed()
    finally:
        run_logs._reset()
    assert on == off
    assert off[2] == "@flight-log append batch 1 is durable"


def test_rows_carry_order_tags_and_fields(logs_on, ops_con, monkeypatch):
    monkeypatch.setenv("MOTHERDUCK_FLIGHT_ID", "f-1")
    monkeypatch.setenv("MOTHERDUCK_FLIGHT_RUN_ID", "fr-1")
    with redirect_stdout(NoWrite()):
        flightlog.emit("table", "ok", key="public.orders", rows=3, effect="table:m.public.orders")
        flightlog.timing("append", n=1, wall=0.25)
        flightlog.note("append_durable", "append batch 1 is durable", n=1)
    assert (
        flush(
            ops_con,
            result=run_logs.result_of({"status": "drained", "transactions": 9}),
            slot="md_cdc_s",
            epoch=2,
            mirror=None,
        )
        == "written"
    )
    found = rows(ops_con)
    assert [(r["seq"], r["kind"], r["node"]) for r in found] == [
        (0, "event", "table"),
        (1, "timing", "append"),
        (2, "note", "append_durable"),
        (3, "result", None),
    ]
    first = found[0]
    assert first["table_name"] == "public.orders" and first["status"] == "ok"
    assert json.loads(first["fields"]) == {
        "effect": "table:m.public.orders",
        "key": "public.orders",
        "rows": 3,
    }
    assert {(r["flight_id"], r["flight_run_id"], r["run_id"]) for r in found} == {
        ("f-1", "fr-1", "r1")
    }
    assert {(r["slot"], r["epoch"]) for r in found} == {("md_cdc_s", 2)}
    assert json.loads(found[3]["fields"]) == {"status": "drained", "transactions": 9}
    assert found[0]["ts"] and found[0]["written_at"]


def test_a_full_buffer_counts_what_it_drops(logs_on, ops_con, monkeypatch):
    monkeypatch.setattr(run_logs, "MAX_ROWS", 3)
    with redirect_stdout(NoWrite()):
        for i in range(5):
            flightlog.emit("append", "ok", n=i)
        flightlog.emit("table", "ok", detail="x" * (run_logs.FIELD_MAX + 1))
    assert flush(ops_con) == "written"
    assert [r["kind"] for r in rows(ops_con)] == ["event"] * 3 + ["meta"]
    assert meta(ops_con) == dict(dropped=3, redacted=0, redacted_names=0)


# 5. Retention ----------------------------------------------------------------------------------


def test_prune_only_in_the_window_and_only_the_writers_source(logs_on, ops_con, monkeypatch):
    with redirect_stdout(NoWrite()):
        flightlog.emit("lease", "ok")
    assert flush(ops_con) == "written"  # creates the table
    for source, age in (("s", 8), ("s", 6), ("t", 30)):
        ops_con.execute(
            "INSERT INTO cdc_ops.main.run_logs (source_id,run_id,written_at,kind) "
            f"VALUES (?, 'old', current_timestamp - INTERVAL {age} DAY, 'event')",
            [source],
        )
    monkeypatch.setattr(ops, "prune_window", lambda: False)
    with redirect_stdout(NoWrite()):
        flightlog.emit("lease", "ok")
    flush(ops_con)
    assert len(rows(ops_con, "s")) == 4 and len(rows(ops_con, "t")) == 1
    monkeypatch.setattr(ops, "prune_window", lambda: True)
    with redirect_stdout(NoWrite()):
        flightlog.emit("lease", "ok")
    flush(ops_con)
    kept = rows(ops_con, "s")
    assert len(kept) == 4  # the 8-day-old row went; this run's own row was inserted first
    assert len(rows(ops_con, "t")) == 1  # never another source's


# 6. Off means off, and the setting is baked --------------------------------------------------


def test_nothing_baked_means_off_whatever_the_environment(ops_con, monkeypatch):
    run_logs._reset()
    monkeypatch.setenv("CDC_LOGS", "1")
    monkeypatch.setenv("CDC_LOGS_DAYS", "1")
    with redirect_stdout(NoWrite()):
        flightlog.emit("lease", "ok")
        logging.getLogger("cdc_flight.test").warning("x %s", 1)
    assert flush(ops_con) is None
    assert not ops_con.execute(
        "SELECT * FROM duckdb_tables() WHERE database_name='cdc_ops'"
    ).fetchall()


@pytest.mark.parametrize("bad", [0, 31, True, "7", 7.0, None])
def test_a_bad_baked_value_leaves_logs_off_and_never_raises(bad):
    run_logs._reset()
    assert run_logs.bake(bad) is False
    assert run_logs.active() is None


def test_baking_twice_keeps_the_first():
    run_logs._reset()
    try:
        assert run_logs.bake(7) is True
        assert run_logs.bake(7) is True
        assert run_logs.bake(3) is False
        assert run_logs.active().days == 7
    finally:
        run_logs._reset()


def test_the_stub_bakes_the_retention_before_main():
    plain = build_flight.stub("ingest", SHA, VERSION)
    assert build_flight.stub("ingest", SHA, VERSION, logs_days=None) == plain
    baked = build_flight.stub("apply", SHA, VERSION, logs_days=7)
    ast.parse(baked)
    assert "LOGS_DAYS = 7\n" in baked and "run_logs.bake(LOGS_DAYS)" in baked
    assert baked.index("run_logs.bake") < baked.index("from cdc_flight.cli import main")
    for bad in (0, 31, True, "7"):
        with pytest.raises(ValueError, match="logs days"):
            build_flight.stub("apply", SHA, VERSION, logs_days=bad)


def test_a_chained_run_follows_its_own_stub():
    """Chaining starts another Flight (MD_RUN_FLIGHT) with config overrides only: the
    target runs its own stub, so its own bake (or none) decides. No config key turns
    logs on or off, so no caller can pass one."""
    from cdc_flight.core.runtime.chain import FLIGHT_CONFIG

    assert not [k for keys in FLIGHT_CONFIG.values() for k in keys if "LOGS" in k]


# 8. stderr unchanged (subprocess: pytest's own handlers hide lastResort in-process) -------

SCRIPT = textwrap.dedent(
    """
    import logging, sys
    if sys.argv[2] == "configured":
        logging.basicConfig(format="host: %(message)s")
    from cdc_flight import run_logs
    if sys.argv[1] == "on":
        assert run_logs.bake(7)
    log = logging.getLogger("cdc_flight.x")
    log.info("not shown %s", 1)
    log.warning("status write failed (%s)", "TimeoutException")
    try:
        raise ValueError("boom")
    except ValueError:
        log.exception("expiry: pin %s: %s", "o", "e")
    log.error("plain error")
    print(len(logging.getLogger("cdc_flight").handlers), file=sys.stdout)
    """
)


@pytest.mark.parametrize("host", ["bare", "configured"])
def test_stderr_is_byte_identical_with_logs_on_and_off(host):
    env = {k: v for k, v in os.environ.items() if not k.startswith("PYTEST")}

    def run(mode):
        return subprocess.run(
            [sys.executable, "-c", SCRIPT, mode, host], capture_output=True, env=env, check=True
        )

    off, on = run("off"), run("on")
    assert on.stderr == off.stderr
    assert b"status write failed (TimeoutException)" in off.stderr
    assert b"ValueError: boom" in off.stderr
    # Logs on adds the capture handler, plus the stderr one only on a bare chain.
    assert off.stdout.strip() == b"0"
    assert on.stdout.strip() == (b"2" if host == "bare" else b"1")


# A failing logs write changes neither the run's exit code nor its status or audit row ---------


class FailingLogs(Kept):
    """The local connection, except that the run logs' INSERT fails."""

    def execute(self, sql, *args):
        if "INSERT INTO" in sql and "run_logs" in sql:
            raise duckdb.IOException("disk gone")
        return self.con.execute(sql, *args)


def test_a_failing_logs_write_leaves_the_cli_runs_exit_and_status(logs_on, ops_con, monkeypatch):
    from cdc_flight.core.log import bootstrap
    from cdc_flight.core.ops import ops_ingest
    from cdc_flight.sources.postgres.standby import WaitingForPrimary

    for key, value in dict(
        CDC_SOURCE_ID="s", CDC_TABLES='["public.t"]', CDC_HEARTBEAT_WRITER="external"
    ).items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(sys, "argv", ["cdc-flight", "preflight"])
    monkeypatch.setattr(
        cli.duckdb,
        "connect",
        lambda path, **k: NoStore() if path == "md:" else FailingLogs(ops_con),
    )
    monkeypatch.setattr(
        bootstrap, "bootstrap_log", lambda *a, **k: (_ for _ in ()).throw(WaitingForPrimary("x"))
    )
    reported = []
    monkeypatch.setattr(
        ops_ingest,
        "report_preflight",
        lambda con, config, run_id, status, **k: reported.append(status),
    )
    with redirect_stdout(io.StringIO()), pytest.raises(SystemExit) as exited:
        cli.main()
    assert exited.value.code == 3 and reported == ["waiting_for_primary"]
    assert not ops_con.execute("SELECT count(*) FROM cdc_ops.main.run_logs").fetchone()[0]


def test_a_failing_logs_write_leaves_the_action_runs_exit_and_audit(
    logs_on, ops_con, form, monkeypatch
):
    monkeypatch.setattr(epoch_flight.duckdb, "connect", lambda *a, **k: FailingLogs(ops_con))
    monkeypatch.setattr(
        epoch_flight, "open_log", lambda *a, **k: (_ for _ in ()).throw(SourceMismatch("x"))
    )
    environ = dict(
        os.environ,
        CDC_ACTION="recover-slot",
        CDC_EXPECTED_EPOCH="1",
        CDC_CONFIRM="RECOVER s EPOCH 2",
        CDC_DRY_RUN="1",
        MOTHERDUCK_FLIGHT_RUN_ID="00000000-0000-0000-0000-00000000000b",
    )
    with redirect_stdout(io.StringIO()):
        code = epoch_flight.main(epoch_flight.Owner(source_id="s", dsn_env=DSN_ENV), environ)
    assert code == 2
    audit = ops_con.execute("SELECT action, dry_run FROM cdc_ops.main.audit").fetchall()
    assert audit == [("recover-slot", True)]
    assert not ops_con.execute("SELECT count(*) FROM cdc_ops.main.run_logs").fetchone()[0]


# --- the redact seam (cleanup G1a): DSN parsing per source kind --------------------------------


def test_each_kinds_credential_parser_is_guarded_on_its_own(monkeypatch):
    """The redactor unions every kind's parser (core.kinds.credential_parsers); one parser
    failing (a value of another kind) must not drop another's findings, and nothing raises."""
    from cdc_flight.core import kinds
    from cdc_flight.sources.postgres import credentials

    def broken(value):
        raise RuntimeError("a parser that fails")

    monkeypatch.setattr(kinds, "credential_parsers", lambda: (broken, credentials.dsn_parts))
    dsn = "host=db.example.internal user=role_x password=s3cret-pass dbname=app"
    redactor = Redactor.from_environ({"CDC_DSN_ENV": "X_DSN", "X_DSN": dsn})
    assert "s3cret-pass" in redactor.secrets
    assert redactor.hosts == ["db.example.internal"]
    assert redactor.users == {"role_x"}


@pytest.mark.parametrize(
    "wrong", [((), ()), ((), (), (), ()), None, 42, ("ab", "cd", "ef"), (1, 2, 3)]
)
def test_a_wrong_shape_parser_beside_a_good_one_never_raises(monkeypatch, wrong):
    """A non-conforming kind parser (the wrong arity, not iterable, not lists) is one failed
    parser: the good one's findings stay, and building the redactor never raises (run_logs'
    capture setup calls it unguarded)."""
    from cdc_flight.core import kinds
    from cdc_flight.sources.postgres import credentials

    monkeypatch.setattr(
        kinds, "credential_parsers", lambda: (lambda value: wrong, credentials.dsn_parts)
    )
    dsn = "host=db.example.internal user=role_x password=s3cret-pass dbname=app"
    redactor = Redactor.from_environ({"X_DSN": dsn})
    assert "s3cret-pass" in redactor.secrets
    assert redactor.text("leaked s3cret-pass")[0] == f"leaked {REDACTED}"


def test_a_failing_parser_list_still_redacts_the_known_values(monkeypatch):
    from cdc_flight.core import kinds

    def no_parsers():
        raise RuntimeError("no registry")

    monkeypatch.setattr(kinds, "credential_parsers", no_parsers)
    dsn = "host=db.example.internal password=s3cret-pass"
    redactor = Redactor.from_environ({"X_DSN": dsn})
    assert redactor.text(f"saw {dsn}")[0] == f"saw {REDACTED}"


@pytest.mark.parametrize(
    "value", ["mysql://u:pw@h:3306/db", "not a dsn at all ='", "", "host='unclosed"]
)
def test_postgres_credentials_never_raise_and_return_empty_for_a_foreign_value(value):
    """The capability's contract: (passwords, hosts, users), never raising; a value libpq
    can't parse comes back empty (the redactor tries every kind's parser on every DSN)."""
    from cdc_flight.sources.postgres import credentials

    found = credentials.dsn_parts(value)
    assert len(found) == 3 and not any(found)


def test_the_registry_offers_postgres_credentials():
    from cdc_flight.core import kinds
    from cdc_flight.sources.postgres import credentials

    assert kinds.credential_parsers() == (credentials.dsn_parts,)

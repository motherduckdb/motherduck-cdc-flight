"""What `backfill_main` does with each way a run can end, pinned with a stand-in Backfill: the
exit code, the printed lines, the report row, the notifier kick, the lane's handoff and the
order of the source session's close against the re-trigger."""

import json
from types import SimpleNamespace

import duckdb
import psycopg2
import pytest
from test_apply2 import LocalMD

from cdc_flight import cli
from cdc_flight.core import errors
from cdc_flight.core.apply.apply import ApplyError
from cdc_flight.core.apply.apply import FenceLost as ApplyFenceLost
from cdc_flight.core.backfill import backfill as backfill_mod
from cdc_flight.core.backfill import reasons, table_set
from cdc_flight.core.backfill.backfill import BackfillResult
from cdc_flight.core.log.ingest_common import FenceLost
from cdc_flight.core.log.retention_common import SourceDeleted
from cdc_flight.core.ops import ops_apply
from cdc_flight.core.ops.ops import Ops
from cdc_flight.core.runtime.chain import progress_signature
from cdc_flight.core.runtime.config import LeaseBusy
from cdc_flight.ops_schema import BACKFILL_V2
from cdc_flight.sources.postgres import ssh_tunnel

SELF_ID = "11111111-2222-3333-4444-555555555555"
NOTIFY_ID = "66666666-7777-8888-9999-aaaaaaaaaaaa"


def result(status, detail=""):
    return BackfillResult("public.a", "g1", status, 3, 30, 0, detail)


@pytest.fixture
def run(tmp_path, monkeypatch, capsys):
    """run(outcome, ...) -> what the command did. `outcome` is the BackfillResult run_table
    returns, or an exception it raises."""
    env = dict(
        CDC_SOURCE_ID="steps", CDC_TABLES="", CDC_DATABASE="steps_log",
        CDC_MIRROR_DATABASE="steps_mirror", CDC_OPS_DATABASE="steps_ops",
        CDC_PG_DSN="host=127.0.0.1 port=1 dbname=unused",  # never connected
        MOTHERDUCK_FLIGHT_ID=SELF_ID, CDC_NOTIFY_FLIGHT_ID=NOTIFY_ID,
    )  # fmt: skip
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(cli.duckdb, "connect", LocalMD(tmp_path))
    calls, reports, triggered = [], [], []

    def go(outcome, *, abandon=False, initialize=None, trigger_error=None, chunks=None, **more):
        for name, value in more.items():
            monkeypatch.setenv(name, value)

        class Fake:
            fold_stats = None

            def __init__(self, con, config, adapter=None):
                self.requested_types, self.pg = None, None

            def initialize(self, deadline=None):
                calls.append("initialize")
                if initialize:
                    raise initialize

            def execute(self, *a, **k):
                return SimpleNamespace(fetchall=lambda: [], fetchone=lambda: None)

            def registered(self, table, append_ok=False):
                return (1, "keyed")

            def active(self, relation_id):
                return None

            def abandon(self, table):
                calls.append("abandon")
                return "g0"

            def run_table(self, table, *, run_id, deadline, start, fault):
                calls.append(("run_table", table, start, self.requested_types))
                if isinstance(outcome, BaseException):
                    raise outcome
                return outcome

            def source_position(self):
                return (1, 7)

            def close(self):
                calls.append("close")

        def flight(con, target, overrides):
            calls.append("trigger")
            if trigger_error and target == SELF_ID:
                raise trigger_error
            triggered.append((target, overrides))
            return ("r", 1)

        monkeypatch.setattr(backfill_mod, "Backfill", Fake)
        monkeypatch.setattr(table_set, "registered", lambda b: [("public.a", 1), ("public.b", 1)])
        monkeypatch.setattr("cdc_flight.core.ops.releases.record_release", lambda *a, **k: None)
        monkeypatch.setattr(cli, "has_generation", lambda backfill, table, since="": False)
        monkeypatch.setattr(cli.explain, "estimate_chunks", lambda *a: chunks)
        monkeypatch.setattr(ops_apply, "report_backfill", lambda *a, **k: reports.append(k))
        monkeypatch.setattr(cli, "flush_logs", lambda *a, **k: None)
        monkeypatch.setattr(cli, "run_flight", flight)
        code, raised = None, None
        try:
            cli.backfill_main(
                SimpleNamespace(command="backfill", table="public.a", abandon=abandon)
            )
        except SystemExit as exc:
            code = exc.code
        except BaseException as exc:  # noqa: BLE001 - the test looks at what escaped
            raised = exc
        lines = [
            json.loads(line)
            for line in capsys.readouterr().out.splitlines()
            if line.startswith("{")
        ]
        [report] = reports
        return SimpleNamespace(
            code=code, raised=raised, lines=lines, report=report, calls=calls,
            triggered=triggered,
            kicked=[t for t, _ in triggered if t == NOTIFY_ID],
            handed=[o["CDC_BACKFILL_TABLE"] for t, o in triggered
                    if t == SELF_ID and o.get("CDC_BACKFILL_START") == "1"],
        )  # fmt: skip

    return go


@pytest.mark.parametrize("status", ["failed", "refused"])
def test_a_failed_or_refused_table_exits_2_without_a_re_trigger_and_hands_off(run, status):
    out = run(result(status, "why"), CDC_BACKFILL_START="1", CDC_BACKFILL_QUEUE="public.b")
    assert out.code == 2 and out.raised is None
    assert out.report["status"] == "failed" and out.report["error"] == "SystemExit"
    assert out.report["reason"] == ("generation_failed" if status == "failed" else "refused")
    assert out.report["detail"] == "why" and out.report["generation"] == "g1"
    assert out.handed == ["public.b"] and len(out.kicked) == 1
    assert [
        o for t, o in out.triggered if t == SELF_ID and o["CDC_BACKFILL_TABLE"] == "public.a"
    ] == []
    assert out.calls.index("close") < out.calls.index("trigger")


def test_a_published_table_closes_the_session_before_its_chain_ends(run):
    out = run(result("published"), CDC_BACKFILL_START="1", chunks=4)
    assert out.report["totals"] == {"g1": 4}
    assert out.code is None and out.report["status"] == "published"
    assert out.lines[-1]["status"] == "published" and "fold" in out.lines[-1]
    assert out.triggered == [] and out.calls[-1] == "close"
    assert ("run_table", "public.a", True, None) in out.calls


def test_work_left_re_triggers_after_the_session_is_closed(run):
    out = run(result("snapshotting"), CDC_BACKFILL_TYPES="text", CDC_BACKFILL_START="0")
    assert out.code is None and out.report["status"] == "snapshotting"
    [(target, overrides)] = out.triggered
    assert target == SELF_ID and overrides["CDC_BACKFILL_START"] == "0"
    assert out.calls.index("close") < out.calls.index("trigger")
    assert ("run_table", "public.a", False, "text") in out.calls


def test_a_stalled_chain_exits_3_and_is_reported_failed(run):
    stuck = result("waiting_for_ingest")
    out = run(
        stuck,
        CDC_BACKFILL_LAST_PROGRESS=progress_signature(stuck, 7),
        CDC_BACKFILL_STALLED_RUNS="99",
    )
    assert out.code == 3 and out.lines[-1]["status"] == "stalled"
    assert out.lines[-1] == dict(
        status="stalled", bound="stalled", table="public.a", generation="g1",
        detail="neither the generation nor ingest moved; check ingest",
        last_status=stuck.status, stalled_runs=100, waiting_runs=1,
    )  # fmt: skip
    assert out.report["status"] == "failed" and out.report["error"] == "SystemExit"
    assert out.report["reason"] == "stalled"


def test_a_re_trigger_that_cannot_start_exits_3(run):
    out = run(result("snapshotting"), trigger_error=RuntimeError("no"))
    assert out.code == 3 and out.lines[-1]["status"] == "retrigger_failed"
    assert out.report["status"] == "failed" and out.report["reason"] == "trigger_failed"


def test_a_busy_result_says_so_and_does_not_fail(run):
    out = run(result("busy"))
    assert out.code is None and out.report["status"] == "busy"
    assert out.report.get("reason") is None  # only a failed run has one
    assert [line["status"] for line in out.lines if line["status"] == "busy"] == ["busy", "busy"]


def test_abandon_returns_with_no_handoff_and_no_exit_code(run):
    out = run(None, abandon=True, CDC_BACKFILL_QUEUE="public.b")
    assert out.code is None and out.raised is None
    assert out.lines == [dict(status="abandoned", table="public.a", generation="g0")]
    assert out.report["status"] == "abandoned" and out.triggered == []
    assert out.calls[-2:] == ["abandon", "close"]


def test_an_error_before_the_managed_tables_are_read_hands_nothing_off(run):
    out = run(None, initialize=RuntimeError("boom"), CDC_BACKFILL_QUEUE="public.b")
    assert isinstance(out.raised, RuntimeError)
    assert out.report["error"] == "RuntimeError" and out.handed == []
    assert out.calls == ["initialize", "close", "trigger"]  # the trigger is the failure's kick


def test_a_source_level_stop_before_the_result_hands_nothing_off(run):
    out = run(SystemExit("deleted"), CDC_BACKFILL_QUEUE="public.b", CDC_BACKFILL_START="1")
    assert out.code == "deleted" and out.handed == []


def test_another_error_from_the_table_hands_off_to_the_next(run):
    out = run(RuntimeError("x"), CDC_BACKFILL_QUEUE="public.b", CDC_BACKFILL_START="1")
    assert isinstance(out.raised, RuntimeError) and out.handed == ["public.b"]
    assert out.report["error"] == "RuntimeError" and len(out.kicked) == 1
    assert out.report["step"] == "pin"  # the Flight Explainer node that failed


def test_a_types_value_outside_the_two_is_refused(run):
    out = run(None, CDC_BACKFILL_TYPES="other")
    assert out.code == "CDC_BACKFILL_TYPES must be native or text"
    assert "initialize" not in out.calls


@pytest.mark.parametrize(
    "raised,reason",
    [
        (ApplyError("public.a is held"), "refused"),
        (errors.PreflightError("no primary key"), "refused"),
        (LeaseBusy("held"), "busy"),
        (duckdb.TransactionException("Conflict on update!"), "busy"),
        (FenceLost("taken"), "fence_lost"),
        (ApplyFenceLost("taken"), "fence_lost"),
        (SourceDeleted("deleting"), "source_deleted"),
        (errors.SourceMismatch("another store"), "config"),
        (psycopg2.OperationalError("connection reset"), "infra"),
        (ssh_tunnel.TunnelConfigError("no usable key"), "config"),
        (ssh_tunnel.TunnelError("bastion refused"), "infra"),
        (duckdb.IOException("broken pipe"), "infra"),
        (duckdb.InvalidInputException("Request failed: DEADLINE_EXCEEDED"), "infra"),
        (duckdb.InvalidInputException("UNAUTHENTICATED: could not connect to MotherDuck"), "error"),
        (duckdb.TransactionException("cannot commit"), "error"),
        (KeyError("a bug"), "error"),
    ],
    ids=lambda v: v if isinstance(v, str) else type(v).__name__,
)
def test_an_error_from_the_table_is_reported_with_its_reason(run, raised, reason):
    out = run(raised)
    assert out.report["status"] == "failed" and out.report["reason"] == reason
    assert (reason in reasons.RETRYABLE) != (reason in reasons.BLOCKED)


def test_every_reason_is_retryable_or_blocked():
    named = {v for k, v in vars(reasons).items() if k.isupper() and isinstance(v, str)}
    assert named == reasons.RETRYABLE | reasons.BLOCKED
    assert not reasons.RETRYABLE & reasons.BLOCKED


@pytest.mark.parametrize("stores", ["local", "motherduck"], indirect=True)
def test_a_backfill_runs_table_from_before_the_reason_is_extended_in_place(stores):
    """The mirror database stands in for cdc_ops, so the fixture drops it."""
    store, _ = stores
    database = store.mirror_database.strip('"')
    ops = Ops(store.con, store.database.strip('"'), "shop", database)
    before = BACKFILL_V2["backfill_runs"].replace(",reason VARCHAR", "")
    assert before != BACKFILL_V2["backfill_runs"]
    store.con.execute(f"CREATE TABLE {store.mirror_database}.main.backfill_runs ({before})")
    ops._schema({"backfill_runs": BACKFILL_V2["backfill_runs"]})
    store.con.execute(
        f"INSERT INTO {store.mirror_database}.main.backfill_runs (source_id,run_id,reason) "
        "VALUES ('shop','r','stalled')"
    )
    assert store.con.execute(
        f"SELECT reason FROM {store.mirror_database}.main.backfill_runs"
    ).fetchall() == [("stalled",)]


@pytest.mark.parametrize(
    ("status", "reason"), [("failed", "generation_failed"), ("refused", "refused")]
)
def test_a_run_on_the_queue_records_why_it_failed(run, monkeypatch, status, reason):
    """The worker returns the exit code; the reason comes from its result."""
    from cdc_flight.core.backfill import queue, worker

    def work(state, *args, **kwargs):
        state.result, state.table = result(status, "no"), "public.a"
        return 2, None

    monkeypatch.setattr(queue, "enabled", lambda store: True)
    monkeypatch.setattr(worker, "work", work)
    done = run(result(status))
    assert done.code == 2 and done.report["reason"] == reason

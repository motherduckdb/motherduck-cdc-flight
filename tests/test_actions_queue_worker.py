"""Each queue action on a real source, then `backfill_main` with exactly the config the
action started the backfill Flight with: that run claims the stored request."""

import uuid
from types import SimpleNamespace

import pytest
from test_action_flight import Trigger, dry, go, mirror_sql, rel
from test_backfill import populated  # noqa: F401 (fixture)
from test_backfill_worker import SELF_ID, CommandConnection, Flight, ask

from cdc_flight import cli
from cdc_flight.core.apply.apply import Apply, ApplyError
from cdc_flight.core.backfill import backfill, queue_spec, wake, worker
from cdc_flight.core.ops import ops_apply

pytestmark = pytest.mark.postgres


@pytest.fixture
def flight(stores, populated):  # noqa: F811
    source, _, ingest, log, backfill = populated
    apply = Apply(backfill.con, backfill.config)
    apply.initialize()
    h = SimpleNamespace(
        apply=apply, config=backfill.config, store=SimpleNamespace(con=backfill.con)
    )
    yield Flight(backfill, ingest, log), h, source


def start_backfill(runs, config, monkeypatch, *, kicked=None, shown=None):
    """The `backfill` command as the Flight runs it, with `config` as its overrides."""
    environ = {"MOTHERDUCK_FLIGHT_ID": SELF_ID, "CDC_BACKFILL_RETRIGGER_DELAY_SECONDS": "0"}
    with monkeypatch.context() as m:  # `duckdb.connect` is the fixtures' teardown's too
        for name, value in {**environ, **config}.items():
            m.setenv(name, value)
        m.setattr(cli.BackfillConfig, "from_env", lambda: runs.backfill.config)
        m.setattr(cli.duckdb, "connect", lambda *a: CommandConnection(runs.backfill.con))
        m.setattr(cli, "run_flight", lambda *a: ("run", 1))
        if kicked is not None:
            m.setattr(cli, "notify_flight", lambda: "notifier")
            m.setattr(cli, "kick", lambda con, target, reason, left: kicked.append(reason))
        if shown is not None:
            m.setattr(wake, "project_now", lambda *a: shown.append(runs.requests()) or True)
        m.setattr(cli, "flush_logs", lambda *a, **k: None)
        m.setattr(ops_apply, "report_backfill", lambda *a, **k: None)
        cli.backfill_main(SimpleNamespace(command="backfill", table="", abandon=False))


@pytest.mark.parametrize("action", ["start-snapshot", "resync", "resync-all"])
def test_the_run_an_action_starts_claims_its_request(flight, monkeypatch, action):
    runs, h, source = flight
    table = f"{source.schema}.big"
    env = dict(action=action)
    if action != "resync-all":
        env["table"] = table
    before = []
    if action != "start-snapshot":  # a table with a first copy, which then needs a resync
        ask(runs.backfill, table, batch="first")
        runs.run(dict(queue_spec.WORKER_CONFIG))
        runs.drain()
        assert runs.requests() == [("big", "complete")]
        before = runs.requests()
        mirror_sql(
            h,
            "UPDATE {m}apply_state SET state='needs_resync',held_since=current_timestamp "
            "WHERE relation_id=?",
            [rel(h, table)],
        )
    if action == "resync":
        env["expected_state"] = "needs_resync"
    trigger = Trigger()
    out = go(h, trigger=trigger, run_id=str(uuid.uuid4()), preview_id=dry(h, **env), **env)
    assert out["status"] == "done", out
    assert runs.requests() == before + [("big", "queued")]
    [(_, config)] = trigger.calls
    start_backfill(runs, config, monkeypatch)
    assert runs.requests() == before + [("big", "running")]


def test_a_run_that_blocks_its_table_shows_it_and_starts_the_notifier(flight, monkeypatch):
    runs, _, source = flight
    ask(runs.backfill, f"{source.schema}.big")

    def refuse(*args, **kwargs):
        raise ApplyError("no key")

    kicked, shown = [], []
    with monkeypatch.context() as m:
        m.setattr(backfill.Backfill, "run_table", refuse)
        with pytest.raises(ApplyError):
            start_backfill(
                runs, dict(queue_spec.WORKER_CONFIG), monkeypatch, kicked=kicked, shown=shown
            )
    # Shown once when claimed and once at the end; one kick, the failed run's own.
    assert shown == [[("big", "running")], [("big", "blocked")]]
    assert kicked == ["backfill_failed"]


def test_a_table_blocked_by_a_run_that_succeeds_starts_the_notifier_once_it_shows(
    flight, monkeypatch
):
    runs, _, source = flight
    ask(runs.backfill, f"{source.schema}.big")

    def block_at_claim(state, *args, **kwargs):
        runs.backfill.execute("UPDATE {m}backfill_requests SET state='blocked'")
        state.silent = True
        return 0, None

    monkeypatch.setattr(worker, "work", block_at_claim)
    kicked, shown = [], []
    start_backfill(runs, dict(queue_spec.WORKER_CONFIG), monkeypatch, kicked=kicked, shown=shown)
    assert shown == [[("big", "blocked")]] and kicked == ["backfill_blocked"]
    start_backfill(runs, dict(queue_spec.WORKER_CONFIG), monkeypatch, kicked=kicked, shown=shown)
    assert kicked == ["backfill_blocked"]  # an old blocked request is not this run's


def test_resync_all_then_the_workers_publish_every_table(flight, monkeypatch):
    runs, h, source = flight
    tables = [f"{source.schema}.big", f"{source.schema}.pairs"]
    ask(runs.backfill, *tables, batch="first")
    runs.run(dict(queue_spec.WORKER_CONFIG))
    runs.drain()
    for table in tables:
        mirror_sql(
            h,
            "UPDATE {m}apply_state SET state='needs_resync',held_since=current_timestamp "
            "WHERE relation_id=?",
            [rel(h, table)],
        )
    trigger = Trigger()
    env = dict(action="resync-all")
    out = go(h, trigger=trigger, run_id=str(uuid.uuid4()), preview_id=dry(h, **env), **env)
    assert out["status"] == "done", out
    [(_, config)] = trigger.calls
    runs.run(config)
    runs.drain()
    assert runs.requests().count(("big", "complete")) == 2
    assert runs.requests().count(("pairs", "complete")) == 2

"""The immediate kicks (docs/alerting.md): ingest, apply, backfill and epoch start the
notifier Flight on a transition they made, best effort, never on a state they only saw."""

import uuid

import duckdb
import pytest
from test_ops import ingest_config, observed, ops_db  # noqa: F401 (fixture)
from test_phase2 import Harness

from cdc_flight import alert_view, cli
from cdc_flight.core.ops import ops_ingest
from cdc_flight.core.runtime.chain import FLIGHT_CONFIG, ConfigError, kick_notifier, notify_flight

NOTIFY = str(uuid.uuid4())


class Recorder:
    def __init__(self, error=None):
        self.calls, self.error = [], error

    def __call__(self, target, overrides):
        self.calls.append((target, overrides))
        if self.error:
            raise self.error
        return ("run", 1)


def test_kick_starts_the_notifier_with_no_overrides(capsys):
    trigger = Recorder()
    assert kick_notifier(NOTIFY, trigger, "held") == "triggered"
    assert trigger.calls == [(NOTIFY, {})]
    assert '"target": "notify"' in capsys.readouterr().err


def test_no_notifier_no_kick():
    trigger = Recorder()
    assert kick_notifier("", trigger, "held") == "disabled" and trigger.calls == []


def test_a_failed_kick_never_raises_and_hides_the_message(capsys):
    trigger = Recorder(RuntimeError("host db.internal refused"))
    assert kick_notifier(NOTIFY, trigger, "slot_lost") == "trigger_failed"
    err = capsys.readouterr().err
    assert "RuntimeError" in err and "db.internal" not in err


def test_the_notifier_id_is_declared_config_and_validated():
    for command in ("ingest", "apply", "backfill"):
        assert "CDC_NOTIFY_FLIGHT_ID" in FLIGHT_CONFIG[command]
    assert notify_flight({}) == ""
    assert notify_flight({"CDC_NOTIFY_FLIGHT_ID": NOTIFY}) == NOTIFY
    with pytest.raises(ConfigError, match="CDC_NOTIFY_FLIGHT_ID"):
        notify_flight({"CDC_NOTIFY_FLIGHT_ID": "not-a-uuid"})


def test_cli_kick_skips_without_a_target_or_near_the_budget(monkeypatch):
    seen = []
    monkeypatch.setattr(cli, "run_flight", lambda con, target, o: seen.append(target) or ("r", 1))
    assert cli.kick(None, "", "held", 100) == "skipped"
    assert cli.kick(None, NOTIFY, "held", cli.KICK_MARGIN_S - 1) == "skipped"
    assert cli.kick(None, NOTIFY, "held", 100) == "triggered" and seen == [NOTIFY]


def test_failed_streak(tmp_path):
    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path / 'ops.duckdb'}' AS cdc_ops")
    con.execute(
        "CREATE TABLE cdc_ops.main.apply_runs (source_id VARCHAR, run_id VARCHAR, table_name VARCHAR, "
        "written_at TIMESTAMPTZ, status VARCHAR)"
    )

    def run(i, status):
        con.execute(
            "INSERT INTO cdc_ops.main.apply_runs VALUES ('s', ?, NULL, current_timestamp + to_seconds(?), ?)",
            [f"r{i}", i, status],
        )

    run(0, "done")
    run(1, "failed")
    run(2, "failed")
    assert not cli.failed_streak(con, "cdc_ops", "s", "apply")
    run(3, "busy")  # ignored
    run(4, "failed")
    assert cli.failed_streak(con, "cdc_ops", "s", "apply")  # the 3rd in a row: kick
    run(5, "failed")
    assert not cli.failed_streak(con, "cdc_ops", "s", "apply")  # the 4th: already kicked
    run(6, "done")
    run(7, "failed")
    run(8, "failed")
    run(9, "failed")
    assert cli.failed_streak(con, "cdc_ops", "s", "apply")  # a new streak
    assert not cli.failed_streak(con, "missing_db", "s", "apply")  # unknown is no


def test_a_streak_from_the_first_runs_counts(tmp_path):
    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path / 'ops.duckdb'}' AS cdc_ops")
    con.execute(
        "CREATE TABLE cdc_ops.main.apply_runs (source_id VARCHAR, run_id VARCHAR, table_name VARCHAR, "
        "written_at TIMESTAMPTZ, status VARCHAR)"
    )
    for i in range(3):
        con.execute(
            "INSERT INTO cdc_ops.main.apply_runs VALUES ('s', ?, NULL, current_timestamp + to_seconds(?), 'failed')",
            [f"r{i}", i],
        )
    assert cli.failed_streak(con, "cdc_ops", "s", "apply")  # no run before them


def slots(status):
    return [dict(name="md_cdc_s", is_current=True, wal_status=status)]


@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_ingest_marks_a_newly_lost_slot_once(stores, tmp_path, ops_db):  # noqa: F811
    h = Harness(stores, tmp_path)
    config = ingest_config(h)
    healthy = observed(run_id="r1", as_of=100, slots=slots("reserved"))
    ops_ingest.report_ingest(ops_db, config, healthy)
    assert "slot_newly_bad" not in healthy  # a healthy run reads nothing more
    lost = observed(run_id="r2", as_of=200, slots=slots("lost"))
    ops_ingest.report_ingest(ops_db, config, lost)
    assert lost["slot_newly_bad"] is True
    still = observed(run_id="r3", as_of=300, slots=slots("lost"))
    ops_ingest.report_ingest(ops_db, config, still)
    assert still["slot_newly_bad"] is False  # seen, not made: no kick
    conflict = observed(
        run_id="r4",
        as_of=400,
        slots=[dict(slots("reserved")[0], invalidated_by_conflict="rows_removed")],
    )
    ops_ingest.report_ingest(ops_db, config, conflict)
    assert conflict["slot_newly_bad"] is False  # was already bad (lost)


def test_slot_bad():
    assert ops_ingest.slot_bad(slots("lost")) and ops_ingest.slot_bad(slots("missing"))
    assert not ops_ingest.slot_bad(slots("reserved")) and not ops_ingest.slot_bad([])
    assert ops_ingest.slot_bad([dict(slots("reserved")[0], invalidated_by_conflict="x")])
    assert not ops_ingest.slot_bad([dict(slots("lost")[0], is_current=False)])


def test_epoch_owner_takes_the_notifier_id():
    from cdc_flight.epoch_flight import Owner

    assert Owner(source_id="s", notify_flight=NOTIFY.upper()).notify_flight == NOTIFY
    assert Owner(source_id="s").notify_flight == ""
    with pytest.raises(ValueError):
        Owner(source_id="s", notify_flight="nope")


def streak_db(tmp_path, settings=()):
    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path / 'ops.duckdb'}' AS cdc_ops")
    for table, extra in (("apply_runs", ", table_name VARCHAR"), ("ingest_runs", "")):
        con.execute(
            f"CREATE TABLE cdc_ops.main.{table} (source_id VARCHAR, run_id VARCHAR, "
            f"written_at TIMESTAMPTZ, status VARCHAR{extra})"
        )
    con.execute(
        "CREATE TABLE cdc_ops.main.alert_settings (source_id VARCHAR, rule VARCHAR, threshold DOUBLE)"
    )
    for row in settings:
        con.execute("INSERT INTO cdc_ops.main.alert_settings VALUES (?, ?, ?)", list(row))
    return con


def fail(con, table, runs):
    for i in range(runs):
        con.execute(
            f"INSERT INTO cdc_ops.main.{table} (source_id, run_id, written_at, status) "
            "VALUES ('s', ?, current_timestamp + to_seconds(?), 'failed')",
            [
                uuid.uuid4().hex,
                con.execute(f"SELECT count(*) FROM cdc_ops.main.{table}").fetchone()[0],
            ],
        )


@pytest.mark.parametrize("command", ["apply", "ingest"])
@pytest.mark.parametrize(
    ("settings", "runs"),
    [
        ((), 3),
        ((("s", 5.0),), 5),
        ((("*", 2.0),), 2),
        ((("*", 2.0), ("s", 4.0)), 4),
        ((("s", None), ("*", 2.0)), 2),  # a source row that only mutes: the '*' threshold
        ((("other", 1.0),), 3),
    ],
)
def test_the_streak_is_the_sources_own_threshold(tmp_path, command, settings, runs):
    """The kick comes at the run that makes the alert true, and only at that run."""
    con = streak_db(tmp_path, [(source, f"{command}_failing", value) for source, value in settings])
    fired = []
    for i in range(1, 8):
        fail(con, f"{command}_runs", 1)
        if cli.failed_streak(con, "cdc_ops", "s", command):
            fired.append(i)
    assert fired == [runs]


@pytest.mark.parametrize("command", ["apply", "ingest"])
def test_unreadable_settings_fall_back_to_the_default_threshold(tmp_path, command):
    con = streak_db(tmp_path)
    con.execute("DROP TABLE cdc_ops.main.alert_settings")
    fail(con, f"{command}_runs", 3)
    assert cli.failed_streak(con, "cdc_ops", "s", command)


def test_a_threshold_of_zero_never_kicks(tmp_path):
    con = streak_db(tmp_path, [("s", "ingest_failing", 0.0)])
    fail(con, "ingest_runs", 1)
    assert not cli.failed_streak(con, "cdc_ops", "s", "ingest")


@pytest.mark.parametrize(
    ("observed", "runs", "reason"),
    [
        (dict(status="failed"), 3, "ingest_failing"),
        (dict(status="failed"), 2, None),
        (dict(status="drained"), 3, None),  # only a failed run reads the streak
        (dict(status="failed", slot_newly_bad=True), 3, "slot_lost"),  # one kick per run
        (dict(status="drained", slot_newly_bad=True), 0, "slot_lost"),
    ],
)
def test_ingests_kick_reason(tmp_path, observed, runs, reason):
    con = streak_db(tmp_path)
    fail(con, "ingest_runs", runs)
    assert cli.ingest_kick_reason(con, "cdc_ops", "s", observed, NOTIFY) == reason


def test_no_notifier_reads_nothing_for_ingests_kick():
    assert cli.ingest_kick_reason(None, "cdc_ops", "s", dict(status="failed"), "") is None


def test_the_streak_and_threshold_reads_on_the_server(stores):
    """The two reads a failed run makes, against the tables a report creates. Local in every
    run; [motherduck] by naming the node."""
    con, name = stores[0].con, stores[0].database.strip('"')
    alert_view.bootstrap(con, name)
    q = stores[0].database
    for source, threshold in (("*", 2.0), ("s", 4.0)):
        con.execute(
            f"INSERT INTO {q}.main.alert_settings (source_id, rule, threshold) "
            "VALUES (?, 'ingest_failing', ?)",
            [source, threshold],
        )
    assert cli.failing_threshold(con, name, "s", "ingest_failing") == 4
    assert cli.failing_threshold(con, name, "other", "ingest_failing") == 2
    assert cli.failing_threshold(con, name, "s", "apply_failing") == 3
    for i in range(4):
        con.execute(
            f"INSERT INTO {q}.main.ingest_runs (source_id, run_id, written_at, status) "
            "VALUES ('s', ?, current_timestamp + to_seconds(?), 'failed')",
            [f"r{i}", i],
        )
    assert cli.failed_streak(con, name, "s", "ingest")

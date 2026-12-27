"""The alerts view (cdc_flight.alert_view) over a local cdc_ops: each rule fires on its
condition and clears without it, with the settings, mutes and the cases that must not alert
(setup, unknown times, deleted sources, stale rows)."""

import datetime as dt
import json
import re
from types import SimpleNamespace

import duckdb
import pytest

from cdc_flight import alert_rules, alert_view
from cdc_flight.core.ops import ops

NOW = dt.datetime.now(dt.timezone.utc)


@pytest.fixture(autouse=True)
def _clock():
    """Each test's own "now": the view and the notifier read the live clock, so a time
    taken at import drifts by however long the earlier tests took (file-order flakes)."""
    global NOW
    NOW = dt.datetime.now(dt.timezone.utc)


def ago(**kw):
    return NOW - dt.timedelta(**kw)


def us(t):
    return int(t.timestamp() * 1e6)


class Ops:
    def __init__(self, con):
        self.con = con

    def add(self, table, **cols):
        names = ", ".join(cols)
        marks = ", ".join("?" for _ in cols)
        values = [json.dumps(v) if isinstance(v, (list, dict)) else v for v in cols.values()]
        self.con.execute(f"INSERT INTO {table} ({names}) VALUES ({marks})", values)

    def alerts(self, source=None):
        rows = self.con.execute(
            "SELECT * REPLACE (epoch(since) AS since, epoch(observed_at) AS observed_at) FROM alerts"
            + (" WHERE source_id = ?" if source else "")
            + " ORDER BY alert_key",
            [source] if source else [],
        )
        names = [d[0] for d in rows.description]
        return [dict(zip(names, r)) for r in rows.fetchall()]

    def rules(self, source=None):
        return sorted(a["rule"] for a in self.alerts(source))

    def one(self, rule):
        [row] = [a for a in self.alerts() if a["rule"] == rule]
        return row


@pytest.fixture
def db(tmp_path):
    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path / 'ops.duckdb'}' AS cdc_ops")
    ops.Ops(con, None, None, "cdc_ops")._schema({}, bootstrap=True)
    con.execute("USE cdc_ops")
    con.execute(alert_view.create_statement())
    yield Ops(con)
    con.close()


def ingest(db, source="s", ok=None, epoch=1, slots=(), **extra):
    db.add("ingest_status", source_id=source, written_at=NOW, epoch=epoch,
           last_success_as_of=None if ok is None else us(ok), status_as_of=us(NOW),
           slots=list(slots), slots_as_of=us(NOW), **extra)  # fmt: skip


def deploy(db, source="s", schedule="*/3 * * * *", interval_s=180, at=None):
    db.add("flights", source_id=source, command="ingest", flight_id="f", schedule=schedule,
           interval_s=interval_s, written_at=at or ago(days=3))  # fmt: skip


def slot(**kw):
    return {"v": 1, "name": "cdc_s", "is_current": True, "wal_status": "reserved", **kw}


# --- ingest_absent -----------------------------------------------------------------------


def test_ingest_absent_after_five_intervals(db):
    deploy(db)
    ingest(db, ok=ago(minutes=20))
    a = db.one("ingest_absent")
    assert a["severity"] == "page" and a["source_label"] == "s"
    assert a["message"].startswith("No successful ingest reported for 20 min (usually every 3 min)")
    assert a["since"] == pytest.approx(ago(minutes=5).timestamp(), abs=5)


def _skewed_runs(db, last):
    """20 ingest runs on the skewed cron's pattern, the newest at `last`: mostly 2 min apart, so
    the inferred interval (the 75th percentile gap) is 2 min."""
    t, gaps = last, [2] * 7 + [46]
    for k in range(20):
        db.add(
            "ingest_runs",
            source_id="s",
            run_id=f"r{k}",
            written_at=t,
            status="drained",
            as_of=us(t),
        )
        t -= dt.timedelta(minutes=gaps[k % 8])


@pytest.mark.parametrize("interval_s, absent", [(46 * 60, False), (None, True)])
def test_a_skewed_cron_waits_for_its_longest_gap(db, interval_s, absent):
    """Deploy records an uneven cron's largest gap as interval_s: 46 min for eight runs two
    minutes apart, then a 46-minute wait. The hourly long wait isn't an absence. Without it
    (NULL, inferred), the 2-minute 75th-percentile gap pages on every hour's long wait."""
    deploy(db, schedule="0,2,4,6,8,10,12,14 * * * *", interval_s=interval_s)
    _skewed_runs(db, ago(minutes=40))
    ingest(db, ok=ago(minutes=40))
    assert ("ingest_absent" in db.rules()) is absent


def test_a_skewed_cron_is_absent_after_five_longest_gaps(db):
    deploy(db, schedule="0,2,4,6,8,10,12,14 * * * *", interval_s=46 * 60)
    _skewed_runs(db, ago(minutes=5 * 46 + 5))
    ingest(db, ok=ago(minutes=5 * 46 + 5))
    assert "ingest_absent" in db.rules()


def test_ingest_within_five_intervals_is_fine(db):
    deploy(db)
    ingest(db, ok=ago(minutes=10))
    assert db.rules() == []


def test_unscheduled_ingest_never_alerts(db):
    """Setup step 7 deploys ingest disabled: schedule 'none', however long it takes."""
    deploy(db, schedule="none", interval_s=None)
    ingest(db, ok=None)
    ingest(db, source="t", ok=ago(days=2))
    deploy(db, source="t", schedule="none", interval_s=None)
    assert db.rules() == []


def test_a_source_mid_setup_start_is_quiet(db):
    """Setup's start, between its first apply and turning the ingest Flight on: every Flight is
    registered (cdc_ops.flights), ingest's schedule is 'none', and preflight hasn't reported, so
    there's no status row at all. No rule fires, however long preflight takes; the same holds an
    hour later. Then start turns ingest on with a second apply: counted from that deploy, so it
    isn't late either."""
    commands = ("preflight", "apply", "backfill", "compact", "table-action", "table-membership",
                "quarantine", "epoch", "delete-source")  # fmt: skip
    for i, command in enumerate(commands):
        db.add(
            "flights", source_id="s", command=command, flight_id=f"f{i}", written_at=ago(minutes=60)
        )
    deploy(db, schedule="none", interval_s=None, at=ago(minutes=60))
    assert db.rules("s") == []
    db.con.execute(
        "UPDATE flights SET schedule = '*/3 * * * *', interval_s = 180, written_at = ? "
        "WHERE command = 'ingest'",
        [ago(minutes=1)],
    )
    assert db.rules("s") == []


def test_never_succeeded_counts_from_the_deploy(db):
    deploy(db, at=ago(minutes=5))
    ingest(db, ok=None)
    assert db.rules() == []
    db.con.execute("UPDATE flights SET written_at = ?", [ago(minutes=20)])
    assert db.one("ingest_absent")["message"].startswith(
        "No successful ingest reported since the deploy"
    )


def test_a_newly_enabled_ingest_is_not_late(db):
    """Disabled for days, enabled by a deploy 5 min ago: the deploy is the baseline."""
    deploy(db, at=ago(minutes=5))
    ingest(db, ok=ago(days=2))
    assert db.rules() == []


def test_unknown_schedule_infers_the_interval(db):
    """A flights row from before the schedule columns (NULL): the runs' cadence, else 10 min."""
    deploy(db, schedule=None, interval_s=None)
    ingest(db, ok=ago(minutes=40))
    assert db.rules() == []  # 5 x the 10 min floor
    db.con.execute("UPDATE ingest_status SET last_success_as_of = ?", [us(ago(minutes=55))])
    assert db.rules() == ["ingest_absent"]
    # Without any deploy row and with no success ever: no "never succeeded" alert.
    ingest(db, source="t", ok=None)
    assert db.rules("t") == []


def test_unreported_successes_say_so(db):
    deploy(db)
    ingest(db, ok=ago(minutes=30))
    db.add("alert_observations", alert_key="ingest_unreported|s", rule="ingest_unreported",
           source_id="s", observed_at=ago(minutes=1))  # fmt: skip
    a = db.one("ingest_absent")
    assert a["message"].startswith("Ingest runs succeed but don't report to cdc_ops")
    db.con.execute("UPDATE alert_observations SET observed_at = ?", [ago(minutes=30)])
    assert db.one("ingest_absent")["message"].startswith("No successful ingest reported")


# --- WAL and the slot ----------------------------------------------------------------------


def test_wal_retained_over_half_the_limit(db):
    ingest(db, ok=NOW, slots=[slot(retained_bytes=60, safe_wal_size=40)])
    a = db.one("wal_retained")
    assert a["severity"] == "page" and a["value"] == pytest.approx(0.6)
    assert "60 % of the slot's limit" in a["message"]
    db.con.execute("DELETE FROM ingest_status")
    ingest(db, ok=NOW, slots=[slot(retained_bytes=40, safe_wal_size=60)])
    assert db.rules() == []


def test_wal_unreserved_pages(db):
    ingest(db, ok=NOW, slots=[slot(retained_bytes=10, safe_wal_size=0, wal_status="unreserved")])
    assert "unreserved" in db.one("wal_retained")["message"]


def test_wal_without_a_limit_uses_bytes(db):
    gib = 1073741824
    ingest(db, ok=NOW, slots=[slot(retained_bytes=60 * gib, safe_wal_size=None)])
    a = db.one("wal_retained_bytes")
    assert a["alert_key"] == "wal|s" and "no WAL limit" in a["message"]
    db.con.execute("DELETE FROM ingest_status")
    ingest(db, ok=NOW, slots=[slot(retained_bytes=40 * gib, safe_wal_size=None)])
    assert db.rules() == []


def test_wal_since_from_the_run_rows(db):
    ingest(db, ok=NOW, slots=[slot(retained_bytes=60, safe_wal_size=40)])
    for minutes, rb in ((30, 10), (20, 70), (10, 80)):
        db.add("ingest_runs", source_id="s", run_id=f"r{minutes}", written_at=ago(minutes=minutes),
               status="drained", retained_bytes=rb)  # fmt: skip
    assert db.one("wal_retained")["since"] == pytest.approx(ago(minutes=20).timestamp(), abs=5)


@pytest.mark.parametrize("bad", [dict(wal_status="lost"), dict(wal_status="missing"),
                                 dict(invalidated_by_conflict="rows_removed")])  # fmt: skip
def test_slot_lost(db, bad):
    ingest(db, ok=NOW, epoch=3, slots=[slot(**{"wal_status": "reserved", **bad})])
    a = db.one("slot_lost")
    assert a["severity"] == "page" and a["alert_key"] == "slot|s|3"
    assert a["action"] == 'use the "Recover slot" action'


def _lost_slot_and_wal(db, source):
    ingest(db, source=source, ok=ago(hours=2), epoch=3,
           slots=[slot(wal_status="lost", retained_bytes=60, safe_wal_size=40)])  # fmt: skip
    deploy(db, source=source)


def test_postgresql_rules_skip_a_source_of_another_type(db):
    """wal_retained, wal_retained_bytes and slot_lost are PostgreSQL's (alert_rules.RULE_KIND): a
    mysql source's slot data, however it got there, never raises them; neutral rules still do."""
    _lost_slot_and_wal(db, "my")
    db.add("sources", source_id="my", written_at=NOW, source_kind="mysql")
    assert db.rules("my") == ["ingest_absent"]


@pytest.mark.parametrize("kind", ["postgres", None, "no row"])
def test_a_postgres_null_or_unrecorded_kind_keeps_the_postgresql_rules(db, kind):
    _lost_slot_and_wal(db, "pg")
    if kind != "no row":
        db.add("sources", source_id="pg", written_at=NOW, source_kind=kind)
    assert {"slot_lost", "ingest_absent"} <= set(db.rules("pg"))


def test_a_slot_that_cant_decode_pages_for_recover_slot_and_a_resync(db):
    """PostgreSQL's decoding race at slot creation (sources/postgres/capture.py): ingest marks the
    current slot unusable; the slot looks healthy to the catalog."""
    ingest(db, ok=NOW, epoch=2, slots=[slot(wal_status="reserved", unusable=True)])
    a = db.one("slot_lost")
    assert a["severity"] == "page" and a["alert_key"] == "slot|s|2"
    assert a["message"] == "The replication slot can't decode (a PostgreSQL race at its creation)"
    assert a["action"] == 'use the "Recover slot" action, then resync every table'


def test_long_transaction_is_digest(db):
    ingest(db, ok=NOW, slots=[slot(retained_bytes=1, safe_wal_size=99, oldest_xact_age_s=7200.0)])
    a = db.one("long_transaction")
    assert a["severity"] == "digest" and "2 h" in a["message"]


# --- the mirror and the tables -------------------------------------------------------------


def table(db, name, state="live", lag=None, epoch=1, lsn=100, run="a1", as_of=None, **extra):
    db.add("apply_status", source_id="s", relation_id=abs(hash(name)) % 100000, table_name=name,
           state=state, epoch=epoch, applied_lsn=lsn, run_id=run, as_of=as_of or us(NOW),
           applied_through_commit_ts=None if lag is None else ago(minutes=lag),
           applied_through_epoch=epoch, applied_through_lsn=lsn, **extra)  # fmt: skip


def apply_run(db, run="a1", status="done", at=None):
    db.add("apply_runs", source_id="s", run_id=run, written_at=at or NOW, status=status)


def test_mirror_behind_notify_then_page_one_key(db):
    ingest(db, ok=NOW)
    apply_run(db)
    table(db, "public.a", lag=20)
    table(db, "public.b", lag=3)
    a = db.one("mirror_behind")
    assert a["severity"] == "notify" and a["table_name"] == "public.a"
    assert a["message"].startswith("public.a is 20 min behind the source")
    db.con.execute("UPDATE apply_status SET applied_through_commit_ts = ?", [ago(minutes=70)])
    [a] = db.alerts()
    assert (a["rule"], a["severity"], a["alert_key"]) == ("mirror_behind_page", "page", "behind|s")
    assert "(2 tables over 1 h)" in a["message"] and "1 h 10 min behind" in a["message"]


def test_unknown_time_never_reads_behind(db):
    """The pair doesn't match the table's position (an older writer moved it): unknown."""
    ingest(db, ok=NOW)
    apply_run(db)
    table(db, "public.a", lag=90)
    db.con.execute("UPDATE apply_status SET applied_through_lsn = 99")
    assert db.rules() == []


def test_needs_action_alerts_at_once_with_its_next_step(db):
    ingest(db, ok=NOW)
    apply_run(db)
    table(db, "public.a", state="needs_action", hold_code="poison", detail="bad row",
          held_since=ago(minutes=1))  # fmt: skip
    a = db.one("table_needs_action")
    assert a["severity"] == "notify" and a["table_name"] == "public.a"
    assert a["message"] == "public.a needs action: poison (bad row)"
    assert a["action"] == alert_rules.HOLD_NEXT["poison"]


def test_needs_resync_and_registry_holds_wait_15_minutes(db):
    ingest(db, ok=NOW, holds=[dict(v=1, table="public.r", reason="no_select", detail="grant",
                                   held_since=str(ago(minutes=5)))])  # fmt: skip
    apply_run(db)
    table(db, "public.a", state="needs_resync", hold_code="truncate", held_since=ago(minutes=5))
    assert db.rules() == []
    db.con.execute("UPDATE apply_status SET held_since = ?", [ago(minutes=20)])
    db.con.execute(
        "UPDATE ingest_status SET holds = ?",
        [
            json.dumps(
                [dict(v=1, table="public.r", reason="no_select", held_since=str(ago(minutes=20)))]
            )
        ],
    )
    got = {a["table_name"]: a for a in db.alerts() if a["rule"] == "table_held"}
    assert set(got) == {"public.a", "public.r"}
    assert got["public.r"]["message"].startswith("public.r is held by the source: no_select")


def test_paused_removed_and_stale_rows_dont_alert(db):
    ingest(db, ok=NOW)
    apply_run(db, run="old", at=ago(hours=2))
    apply_run(db, run="new")
    table(db, "public.p", state="paused", hold_code="paused", held_since=ago(days=1), run="new")
    # A row the newest snapshot didn't rewrite: the table is no longer reported.
    table(db, "public.gone", state="needs_action", hold_code="poison", held_since=ago(days=1),
          run="old", as_of=us(ago(hours=2)))  # fmt: skip
    assert db.rules() == []


def test_a_recovery_notifies_once_and_pages_when_stuck(db):
    ingest(db, ok=NOW, epoch=2)
    apply_run(db)
    table(
        db,
        "public.a",
        state="needs_resync",
        hold_code="epoch_changed",
        epoch=1,
        held_since=ago(hours=1),
    )
    table(db, "public.b", epoch=2)
    db.add(
        "ingest_runs",
        source_id="s",
        run_id="e2",
        written_at=ago(hours=1),
        status="drained",
        epoch=2,
    )
    a = db.one("new_epoch")  # the queued table isn't a separate table_held alert
    assert db.rules() == ["new_epoch"]
    assert (
        a["severity"] == "notify" and a["alert_key"] == "epoch|s|2" and "1 tables" in a["message"]
    )
    db.con.execute("UPDATE ingest_runs SET written_at = ?", [ago(hours=7)])
    [a] = db.alerts()
    assert (a["rule"], a["severity"], a["alert_key"]) == ("recovery_stuck", "page", "epoch|s|2")


@pytest.mark.parametrize("flight", ["ingest", "apply"])
def test_three_failed_runs_in_a_row(db, flight):
    ingest(db, ok=NOW)

    def run(i, status):
        if flight == "ingest":
            db.add(
                "ingest_runs",
                source_id="s",
                run_id=f"r{i}",
                written_at=ago(minutes=10 - i),
                status=status,
            )
        else:
            apply_run(db, run=f"r{i}", status=status, at=ago(minutes=10 - i))

    run(0, "drained" if flight == "ingest" else "done")
    run(1, "failed")
    run(2, "failed")
    run(3, "busy")  # ignored
    assert f"{flight}_failing" not in db.rules()
    run(4, "failed")
    a = db.one(f"{flight}_failing")
    assert a["message"] == f"The last 3 {flight} runs failed" and a["run_id"] == "r4"


def test_backfill_failed_and_stalled(db):
    ingest(db, ok=NOW)
    db.add("backfill_status", source_id="s", generation_id="g1", table_name="public.a",
           state="snapshotting", created_at=ago(hours=3), updated_at=ago(hours=2))  # fmt: skip
    assert db.one("backfill_stalled")["message"].startswith(
        "The backfill of public.a made no progress for 2 h"
    )
    db.add("backfill_runs", source_id="s", run_id="b1", generation_id="g1", table_name="public.a",
           written_at=ago(minutes=1), status="failed", error="SystemExit", step="snapshot")  # fmt: skip
    a = db.one("backfill_failed")
    assert (
        a["message"] == "The backfill of public.a failed: SystemExit at snapshot"
        and a["run_id"] == "b1"
    )
    db.add("backfill_runs", source_id="s", run_id="b2", generation_id="g1", table_name="public.a",
           written_at=NOW, status="snapshotting")  # fmt: skip
    assert "backfill_failed" not in db.rules()


def test_paused_table_near_its_expiry(db):
    ingest(db, ok=NOW)
    apply_run(db)
    table(db, "public.p", state="paused", hold_code="paused", held_since=ago(days=6))
    rel = db.con.execute("SELECT relation_id FROM apply_status").fetchone()[0]
    db.add("compaction_status", source_id="s", run_as_of=us(NOW), status="done",
           pins=[dict(v=1, kind="table", relation_id=rel, expires_at_us=us(NOW + dt.timedelta(hours=5)))])  # fmt: skip
    a = db.one("paused_expiring")
    assert a["action"] == 'the "Resume" action, or the "Resync" action after it expires'


# --- read replicas ------------------------------------------------------------------------


def standby(db, beat_age_s, replay_age_s=1, interval=60):
    observed = ago(seconds=10)
    ingest(db, ok=NOW, standby=dict(v=1, observed_ts=str(observed),
           heartbeat_ts=None if beat_age_s is None else str(observed - dt.timedelta(seconds=beat_age_s)),
           last_replay_commit_ts=str(observed - dt.timedelta(seconds=replay_age_s)),
           heartbeat_interval_s=interval))  # fmt: skip


def test_replica_heartbeat_stale(db):
    standby(db, beat_age_s=600)
    assert db.rules() == ["replica_heartbeat"]
    assert "10 min old" in db.one("replica_heartbeat")["message"]


def test_replica_heartbeat_missing(db):
    standby(db, beat_age_s=None)
    assert db.one("replica_heartbeat")["message"] == "The read replica's heartbeat is missing"


def test_replica_lag_only_with_a_fresh_heartbeat(db):
    standby(db, beat_age_s=30, replay_age_s=900)
    assert db.rules() == ["replica_lag"]
    db.con.execute("DELETE FROM ingest_status")
    standby(db, beat_age_s=900, replay_age_s=900)
    assert db.rules() == ["replica_heartbeat"]


def test_heartbeat_job_not_running(db):
    standby(db, beat_age_s=30)
    for i in range(3):
        db.add("ingest_runs", source_id="s", run_id=f"r{i}", written_at=ago(minutes=9 - 3 * i), status="capped",
               standby=dict(v=1, heartbeat_marker="m1", receiver_status="streaming", replay_lsn=str(i),
                            upstream_contact_ts=str(ago(minutes=9 - 3 * i))))  # fmt: skip
    assert "heartbeat job isn't running" in db.one("replica_heartbeat")["message"]


# --- digest --------------------------------------------------------------------------------


def test_compaction_problems(db):
    db.add(
        "compaction_status", source_id="s", run_as_of=us(NOW), status="failed", error="IOException"
    )
    a = db.one("compaction_problem")
    assert a["severity"] == "digest" and a["message"] == "Compaction failed: IOException"
    db.con.execute(
        "UPDATE compaction_status SET status = 'done', run_as_of = ?", [us(ago(hours=30))]
    )
    assert db.one("compaction_problem")["message"] == "No compaction run for 30 h"
    db.con.execute("UPDATE compaction_status SET run_as_of = ?", [us(ago(hours=1))])
    assert db.rules() == []


def test_storage_budget_and_growth(db):
    gib = 1073741824
    days = [dict(v=1, day=str((NOW - dt.timedelta(days=d)).date()), bytes=(gib if d < 7 else gib // 4))
            for d in range(14)]  # fmt: skip
    db.add("compaction_status", source_id="s", run_as_of=us(NOW), status="done", days=days,
           limits=dict(storage_budget_gb=10))  # fmt: skip
    got = {a["rule"]: a for a in db.alerts()}
    assert set(got) == {"storage_budget", "storage_growth"}
    assert "% of its storage budget" in got["storage_budget"]["message"]
    assert "300 % more than the 7 before" in got["storage_growth"]["message"]


def test_consumer_expiry(db):
    db.add("compaction_status", source_id="s", run_as_of=us(NOW), status="done",
           pins=[dict(v=1, kind="consumer", owner="etl", expires_at_us=us(NOW + dt.timedelta(hours=10)))])  # fmt: skip
    assert db.one("consumer_expiry")["message"].startswith("A retention pin (etl) expires in 9 h")


# --- observations, settings, suppression ---------------------------------------------------


def test_notifier_observations_become_alerts_while_fresh(db):
    db.add("alert_observations", alert_key="flight_missing|s|apply", rule="flight_missing", source_id="s",
           message="The apply Flight is gone", action="redeploy", since=ago(minutes=3), observed_at=ago(minutes=1))  # fmt: skip
    ingest(db, ok=NOW)
    a = db.one("flight_missing")
    assert a["message"] == "The apply Flight is gone" and a["severity"] == "notify"
    db.con.execute("UPDATE alert_observations SET observed_at = ?", [ago(minutes=20)])
    assert db.rules() == []


def setting(db, source, rule, threshold=None, enabled=True, muted_until=None):
    db.add("alert_settings", source_id=source, rule=rule, threshold=threshold, enabled=enabled,
           muted_until=muted_until, written_at=NOW)  # fmt: skip


def test_thresholds_come_from_the_source_then_star_then_default(db):
    deploy(db)
    ingest(db, ok=ago(minutes=20))  # 5 x 3 min passed
    setting(db, "*", "ingest_absent", threshold=10)  # 30 min
    assert db.rules() == []
    setting(db, "s", "ingest_absent", threshold=4)  # 12 min
    assert db.one("ingest_absent")["threshold"] == 720


def test_disabled_and_muted_rules_have_no_row(db):
    deploy(db)
    ingest(db, ok=ago(minutes=20))
    setting(db, "s", "ingest_absent", enabled=False)
    assert db.rules() == []
    db.con.execute("DELETE FROM alert_settings")
    setting(db, "s", "*", muted_until=NOW + dt.timedelta(hours=1))
    assert db.rules() == []
    db.con.execute("UPDATE alert_settings SET muted_until = ?", [ago(minutes=1)])
    assert db.rules() == ["ingest_absent"]
    setting(db, "*", "ingest_absent", muted_until=NOW + dt.timedelta(hours=1))
    assert db.rules() == []


def test_a_deleted_source_has_no_alerts(db):
    deploy(db)
    ingest(db, ok=ago(days=1), slots=[slot(wal_status="lost")], lifecycle="deleting_or_deleted")
    assert db.rules() == []


def test_the_view_names_no_database():
    """A share is attached under the reader's own alias: a qualified name would break."""
    text = alert_view.sql()
    assert not re.search(r"\bcdc_ops\s*\.|\bmain\s*\.|\"main\"", text)


def test_the_view_reads_through_another_alias(tmp_path):
    path = tmp_path / "ops.duckdb"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        ops.Ops(con, None, None, "cdc_ops")._schema({}, bootstrap=True)
        con.execute("USE cdc_ops")
        con.execute(alert_view.create_statement())
        con.execute(
            "INSERT INTO ingest_status (source_id, slots, slots_as_of) VALUES ('s', ?, ?)",
            [json.dumps([slot(wal_status="lost")]), us(NOW)],
        )
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS shared_ops (READ_ONLY)")
        rows = con.execute("SELECT rule FROM shared_ops.main.alerts").fetchall()
    assert rows == [("slot_lost",)]


def test_every_rule_is_covered():
    """Each rule in RULES is produced by the view (or is a notifier observation)."""
    text = alert_view.sql()
    for rule in alert_rules.RULES:
        assert f"'{rule}'" in text or rule in ("ingest_failing", "apply_failing"), rule


def test_install_never_downgrades(tmp_path):
    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path / 'ops.duckdb'}' AS cdc_ops")
    assert alert_view.install(con, "cdc_ops") == "created"
    assert alert_view.install(con, "cdc_ops") == "current"
    newer = alert_view.VERSION + 1
    con.execute(f"CREATE OR REPLACE VIEW cdc_ops.main.alerts AS SELECT {newer} AS alerts_version")
    assert alert_view.installed_version(con, "cdc_ops") == newer
    assert alert_view.install(con, "cdc_ops") == "newer"  # a rolled-back build leaves it
    con.execute("CREATE OR REPLACE VIEW cdc_ops.main.alerts AS SELECT 1 AS x")
    assert alert_view.install(con, "cdc_ops") == "replaced"  # an unversioned view is older
    assert alert_view.installed_version(con, "cdc_ops") == alert_view.VERSION
    assert con.execute("SELECT current_database()").fetchone()[0] == "memory"


def test_install_on_an_older_releases_cdc_ops(tmp_path):
    """An existing cdc_ops whose writers haven't run this build: tables and columns the view
    reads are missing until install bootstraps them (DuckDB binds a view at CREATE)."""
    from cdc_flight.ops_schema import TABLES_V2

    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path / 'ops.duckdb'}' AS cdc_ops")
    newer = {"standby", "hold_code", "applied_through_commit_ts", "applied_through_epoch",
             "applied_through_lsn", "limits", "schedule", "interval_s", "schedule_since",
             "source_kind"}  # fmt: skip
    for table, ddl in TABLES_V2.items():
        if table in ("alert_observations", "alert_settings"):
            continue
        body = re.sub(r",PRIMARY KEY\([^)]*\)", "", ddl)
        cols = [c for c in body.split(",") if c.split(" ")[0] not in newer]
        con.execute(f"CREATE TABLE cdc_ops.main.{table} ({','.join(cols)})")
    con.execute("INSERT INTO cdc_ops.main.ingest_status (source_id) VALUES ('s')")
    assert alert_view.install(con, "cdc_ops") == "created"
    assert con.execute("SELECT count(*) FROM cdc_ops.main.alerts").fetchone()[0] == 0
    assert con.execute("SELECT count(*) FROM cdc_ops.main.ingest_status").fetchone()[0] == 1


def test_a_redeploy_does_not_reset_the_absence_clock(db):
    """schedule_since, not written_at: a deploy with the same schedule keeps it."""
    deploy(db)
    ingest(db, ok=ago(minutes=20))
    db.con.execute(
        "UPDATE flights SET written_at = ?, schedule_since = ?", [ago(minutes=1), ago(days=3)]
    )
    assert db.rules() == ["ingest_absent"]


def test_backfill_failed_only_for_a_current_generation_of_a_managed_table(db):
    ingest(db, ok=NOW)
    apply_run(db)
    for gen, state in (("g1", "abandoned"), ("g2", "failed")):
        db.add("backfill_status", source_id="s", generation_id=gen, table_name=f"public.{gen}",
               state=state, created_at=ago(hours=1), updated_at=ago(hours=1))  # fmt: skip
        db.add("backfill_runs", source_id="s", run_id=f"r{gen}", generation_id=gen, table_name=f"public.{gen}",
               written_at=ago(minutes=5), status="failed", error="SystemExit")  # fmt: skip
    assert [a["table_name"] for a in db.alerts() if a["rule"] == "backfill_failed"] == ["public.g2"]
    table(db, "public.g2", state="removed", hold_code="removed")
    assert "backfill_failed" not in db.rules()


def test_a_needs_action_table_behind_the_epoch_points_to_resync(db):
    ingest(db, ok=NOW, epoch=2)
    apply_run(db)
    table(
        db, "public.a", state="needs_action", hold_code="poison", epoch=1, held_since=ago(minutes=1)
    )
    a = db.one("table_needs_action")
    assert a["action"] == 'the "Resync" action (the table is behind the source\'s new epoch)'


def test_a_held_table_without_an_ingest_row_still_alerts(db):
    apply_run(db)
    table(db, "public.a", state="needs_resync", hold_code="truncate", held_since=ago(hours=1))
    assert db.rules() == ["table_held"]


def test_the_notifiers_own_alert_has_no_source(db):
    db.add("alert_observations", alert_key="notifier_failing|*|slack", rule="notifier_failing", source_id="*",
           message="The notifier can't deliver to slack", observed_at=ago(minutes=1))  # fmt: skip
    a = db.one("notifier_failing")
    assert (a["source_id"], a["source_label"], a["severity"]) == ("*", "*", "notify")


def test_a_tombstoned_source_has_no_alerts(db):
    """delete-source's tombstone (deleted_sources) silences a source even before its rows
    are gone, and after its ingest_status row (with the lifecycle) is."""
    deploy(db)
    ingest(db, ok=ago(days=1), slots=[slot(wal_status="lost")])
    assert db.rules() != []
    db.add("deleted_sources", source_id="s", deleted_at=NOW)
    assert db.rules() == []


# --- a recovery before ingest reports its new epoch ---------------------------------------


def audit(db, at=None, status="done", action="recover-slot", epoch=2, dry_run=False, source="s"):
    """The epoch Flight's audit row, its result built as the Flight builds it."""
    from cdc_flight.core.actions.action_base import envelope
    from cdc_flight.epoch_flight import _out

    out = _out(SimpleNamespace(action=action), status, "", run_id="e", epoch=epoch)
    db.add("audit", source_id=source, run_id="e", written_at=at or ago(seconds=20), action=action,
           dry_run=dry_run, result=json.dumps(envelope(out), sort_keys=True))  # fmt: skip


def before_the_recovery_is_ingested(db):
    """A recovery has begun; ingest's last report is still the old epoch's."""
    ingest(db, ok=NOW, epoch=1, slots=[slot(wal_status="lost")])
    apply_run(db)
    table(
        db,
        "public.a",
        state="needs_resync",
        hold_code="epoch_changed",
        epoch=1,
        held_since=ago(hours=1),
    )


def ingest_run(db, run, epoch, as_of, written_at):
    db.add("ingest_runs", source_id="s", run_id=run, epoch=epoch, as_of=us(as_of),
           written_at=written_at, status="drained")  # fmt: skip


@pytest.mark.parametrize("action", ["recover-slot", "skip-to-lsn"])
@pytest.mark.parametrize("status", ["done", "already"])
def test_an_audited_recovery_alerts_before_ingest_reports_it(db, action, status):
    before_the_recovery_is_ingested(db)
    audit(db, action=action, status=status)
    a = db.one("new_epoch")
    assert a["alert_key"] == "epoch|s|2" and "1 tables" in a["message"]
    assert a["since"] == pytest.approx(ago(seconds=20).timestamp(), abs=5)
    # no table alert beside it, and the lost slot keeps its own key (the old epoch's)
    assert db.rules() == ["new_epoch", "slot_lost"]
    assert db.one("slot_lost")["alert_key"] == "slot|s|1"


def test_a_recovery_ingest_never_reports_still_pages(db):
    before_the_recovery_is_ingested(db)
    audit(db, at=ago(hours=7))
    assert db.one("recovery_stuck")["severity"] == "page"


@pytest.mark.parametrize(
    "row",
    [
        dict(dry_run=True),
        dict(status="refused"),
        dict(status="waiting"),
        dict(action="resync"),
        dict(source="other"),
    ],
)
def test_other_audit_rows_start_no_recovery(db, row):
    before_the_recovery_is_ingested(db)
    audit(db, **row)
    assert "new_epoch" not in db.rules()


def test_a_report_read_before_the_recovery_and_written_after_it_keeps_the_alert(db):
    before_the_recovery_is_ingested(db)
    audit(db, at=ago(minutes=2))
    ingest_run(db, "r1", epoch=1, as_of=ago(minutes=3), written_at=ago(minutes=1))
    assert "new_epoch" in db.rules()


def test_a_later_read_of_a_lower_epoch_drops_a_stale_audit_row(db):
    before_the_recovery_is_ingested(db)  # a store rebuilt under the same source id
    audit(db, at=ago(days=2))
    ingest_run(db, "r1", epoch=1, as_of=ago(minutes=3), written_at=ago(minutes=3))
    assert "new_epoch" not in db.rules() and "recovery_stuck" not in db.rules()


# --- a backfill run that raised ------------------------------------------------------------


def generation(db, state="snapshotting"):
    ingest(db, ok=NOW)
    db.add("backfill_status", source_id="s", generation_id="g1", table_name="public.a",
           state=state, created_at=ago(hours=1), updated_at=ago(minutes=1))  # fmt: skip


def backfill_run(db, run, at, status="failed", generation_id=None, error="OperationalError"):
    db.add("backfill_runs", source_id="s", run_id=run, generation_id=generation_id,
           table_name="public.a", written_at=at, status=status, error=error)  # fmt: skip


def test_a_backfill_run_that_raised_alerts_for_the_tables_generation(db):
    generation(db)
    backfill_run(db, "b1", at=ago(minutes=2))
    a = db.one("backfill_failed")
    assert a["message"] == "The backfill of public.a failed: OperationalError"
    assert a["run_id"] == "b1" and a["alert_key"] == "bf_fail|s|g1"
    backfill_run(db, "b2", at=ago(minutes=1), status="snapshotting", generation_id="g1", error=None)
    assert "backfill_failed" not in db.rules()  # the chain went on


@pytest.mark.parametrize(
    "run",
    [
        dict(error="FenceLost"),  # lost its lease to another run, which carries on
        dict(at="before"),  # an earlier generation's crash
        dict(status="abandoned"),
    ],
)
def test_runs_without_a_generation_that_dont_alert(db, run):
    generation(db)
    at = ago(hours=2) if run.pop("at", None) else ago(minutes=2)
    backfill_run(db, "b1", at=at, **run)
    assert "backfill_failed" not in db.rules()


def test_audited_recoveries_and_raised_backfills_on_the_server(stores):
    """The view's audit JSON reads, lease-read bound and NULL-generation union, installed as
    a deploy installs it. Local in every run; [motherduck] by naming the node."""
    con, name = stores[0].con, stores[0].database.strip('"')
    assert alert_view.install(con, name) == "created"
    con.execute(f"USE {stores[0].database}")
    db = Ops(con)
    before_the_recovery_is_ingested(db)
    audit(db, at=ago(minutes=2))
    ingest_run(db, "r1", epoch=1, as_of=ago(minutes=3), written_at=ago(minutes=1))
    db.add("backfill_status", source_id="s", generation_id="g1", table_name="public.b",
           state="snapshotting", created_at=ago(hours=1), updated_at=ago(minutes=1))  # fmt: skip
    backfill_run(db, "b1", at=ago(minutes=2))
    db.con.execute("UPDATE backfill_runs SET table_name = 'public.b'")
    got = {
        r[0]: r[1]
        for r in con.execute("SELECT rule, alert_key FROM alerts WHERE source_id = 's'").fetchall()
    }
    assert got == {"new_epoch": "epoch|s|2", "slot_lost": "slot|s|1", "backfill_failed": "bf_fail|s|g1"}  # fmt: skip
    # a rebuilt store: a lower epoch read after the audited recovery
    ingest_run(db, "r2", epoch=1, as_of=ago(minutes=1), written_at=ago(minutes=1))
    assert con.execute("SELECT count(*) FROM alerts WHERE rule = 'new_epoch'").fetchone()[0] == 0


@pytest.mark.parametrize("state", ["snapshotting", "catching_up", "failed"])
def test_a_failed_backfills_next_step_follows_its_generation(db, state):
    """ "Resync" is refused while the generation is active, so that one is resumed."""
    generation(db, state=state)
    backfill_run(db, "b1", at=ago(minutes=2), generation_id="g1")
    table(db, "public.a")  # it has a replica: a first copy's next step is another
    [action] = [a["action"] for a in db.alerts() if a["rule"] == "backfill_failed"]
    if state == "failed":
        assert action == 'open the backfill Flight\'s run log; the "Resync" action starts it again'
    else:
        assert action == (
            "open the backfill Flight's run log and fix the cause; then run the backfill Flight "
            "with CDC_BACKFILL_TABLE=public.a and CDC_BACKFILL_START=0, which resumes this backfill"
        )

# ruff: noqa: F811 (the imported db fixture is used as a parameter)
"""The alerts view's slot-loss rules (docs/alerting.md): wal_time_to_loss and its page twin (retained
WAL growing while ingest runs), ingest_absent's time to the WAL limit at the peak generation rate,
and replica_feedback_off. The texts are the approved ones, in the alert form (no final period)."""

import datetime as dt
import json
import re

import pytest
from test_alert_view import _clock, ago, db, deploy, slot, us  # noqa: F401 (fixtures)

from cdc_flight import alert_rules, alert_view

RATE = 10_000  # bytes/s of WAL generated in the fixture's runs


def status(db, *, ok, slots, epoch=1, standby=None, source="s"):
    """ingest_status as the last run left it: its slots were read at that run (`ok`)."""
    db.add("ingest_status", source_id=source, written_at=ok, epoch=epoch, last_success_as_of=us(ok),
           status_as_of=us(ok), slots=list(slots), slots_as_of=us(ok),
           standby=None if standby is None else json.dumps(standby))  # fmt: skip


def run(db, minutes_ago, *, lsn=None, rb=None, epoch=1, observed=None, source="s", n=[0]):
    n[0] += 1
    db.add("ingest_runs", source_id=source, run_id=f"r{n[0]}", written_at=ago(minutes=minutes_ago),
           status="drained", epoch=epoch, wal_lsn=lsn, retained_bytes=rb,
           standby=None if observed is None else json.dumps({"observed_ts": observed.isoformat()}))  # fmt: skip


def steady_runs(db, *, hours=2, every=10, rate=RATE, start=10**9, epoch=1, until=20):
    """Runs every `every` minutes for `hours`, the WAL position growing at `rate`, the newest
    `until` minutes ago."""
    lsn = start
    for m in range(until + hours * 60, until - 1, -every):
        run(db, m, lsn=lsn, epoch=epoch)
        lsn += rate * every * 60
    return lsn


def absent(db, *, safe, wal_status="reserved", last=20):
    """Ingest last ran `last` minutes ago (past ingest_absent's 5 × 3 min)."""
    deploy(db)
    status(
        db,
        ok=ago(minutes=last),
        slots=[slot(retained_bytes=0, safe_wal_size=safe, wal_status=wal_status)],
    )
    return db.one("ingest_absent")["message"]


ABSENT = "No successful ingest reported for 20 min (usually every 3 min)"


def at(seconds_after_last, last=20):
    t = ago(minutes=last).timestamp() + seconds_after_last
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%d %H:%M") + " UTC"


# --- ingest_absent's time to the WAL limit (S2) ----------------------------------------------------


@pytest.mark.parametrize(
    "hours, phrase",
    [(5, "in about 4 hours"), (2.0, "in about 1 hour"), (1.2, "in less than an hour")],
)
def test_absent_says_when_the_slot_reaches_its_limit_at_the_peak_rate(db, hours, phrase):
    """The headroom at the last run, at the peak rate, minus the 20 min since: 5 h → about 4 h."""
    steady_runs(db)
    safe = RATE * 3600 * hours
    msg = absent(db, safe=safe)
    assert msg == (
        f"{ABSENT}. At the peak WAL rate of the last 7 days, the slot would reach its WAL limit "
        f"{phrase} ({at(safe / RATE)})"
    )


def test_absent_past_the_projected_time_says_it_may_already_have_reached_it(db):
    steady_runs(db)
    msg = absent(db, safe=RATE * 600)  # 10 min of headroom, 20 min ago
    assert msg == (
        f"{ABSENT}. At the peak WAL rate of the last 7 days, the slot may already have reached its "
        f"WAL limit (at about {at(600)})"
    )


def test_absent_with_no_wal_limit_says_so(db):
    steady_runs(db)
    assert absent(db, safe=None) == f"{ABSENT}. {alert_view.NO_LIMIT}"
    assert (
        alert_view.NO_LIMIT
        == "No WAL limit is set, so a stalled slot keeps WAL until it fills the disk"
    )


@pytest.mark.parametrize("wal_status", ["lost", "missing"])
def test_absent_with_a_lost_slot_adds_nothing(db, wal_status):
    steady_runs(db)
    assert absent(db, safe=10**9, wal_status=wal_status) == ABSENT


def test_absent_with_no_measured_rate_adds_nothing(db):
    run(db, 30)  # a run without a WAL position (an older ingest)
    assert absent(db, safe=10**9) == ABSENT


def test_the_peak_is_the_highest_hour(db):
    """Two hours at RATE, then over two at 3 × RATE: the 3 × hour is the peak. The fast runs span
    more than two hours, so a whole UTC hour holds only their pairs, wherever now falls in the
    hour (with under one, an hour could also hold the slower pair before them, and its average
    rate would be the peak: a time-dependent result)."""
    lsn = steady_runs(db, hours=2, until=170)
    for m in range(160, 19, -10):
        run(db, m, lsn=lsn)
        lsn += 3 * RATE * 600
    safe = 3 * RATE * 3600 * 5
    assert "in about 4 hours" in absent(db, safe=safe)


def test_gaps_are_not_rates(db):
    """An epoch change (the position restarts), a backwards position and a zero-time pair are
    gaps: counted as rates, the first two would make the peak negative or huge."""
    lsn = steady_runs(db, until=80)
    run(db, 70, lsn=lsn + 10**12, epoch=2)  # a new epoch far ahead: no pair across epochs
    run(db, 60, lsn=10**6, epoch=2)  # backwards within the epoch
    run(db, 60, lsn=10**15, epoch=2)  # zero time
    assert "in about 4 hours" in absent(db, safe=RATE * 3600 * 5)


def test_a_read_replicas_rate_uses_when_its_position_was_read(db):
    """written_at is 10 min apart, but the positions were read 20 min apart: half the rate."""
    lsn = 10**9
    for k, m in enumerate(range(140, 19, -10)):
        run(db, m, lsn=lsn, observed=ago(minutes=280 - 20 * k))
        lsn += RATE * 600
    # At RATE / 2, 5 h of RATE-headroom lasts 10 h: about 9 h after the 20 min since.
    assert "in about 9 hours" in absent(db, safe=RATE * 3600 * 5)


def test_an_ops_database_without_the_new_columns_still_reads(db):
    """C1: an ingest_runs from before wal_lsn reads with no rate, never an error."""
    steady_runs(db)
    db.con.execute("ALTER TABLE ingest_runs DROP COLUMN wal_lsn")
    assert absent(db, safe=10**9) == ABSENT


# --- wal_time_to_loss (retained WAL growing while ingest runs) ------------------------------------

GROWTH = 20_000  # bytes/s


def lagging(db, *, safe, runs=6, growth=GROWTH, wal_status="reserved", every=10):
    """Runs over the last hour, retained WAL growing at `growth`; the newest run now."""
    deploy(db)
    status(db, ok=ago(minutes=0), slots=[slot(name="cdc_s", retained_bytes=10**6, safe_wal_size=safe,
                                               wal_status=wal_status)])  # fmt: skip
    for k in range(runs):
        m = every * (runs - 1 - k)
        run(db, m, rb=10**8 + growth * 60 * (every * k))


def test_growing_retained_wal_notifies_with_the_time_to_the_limit(db):
    lagging(db, safe=GROWTH * 3600 * 10)
    a = db.one("wal_time_to_loss")
    assert a["severity"] == "notify" and a["alert_key"] == "loss|s"
    m = re.fullmatch(
        r"At the current WAL rate, the replication slot cdc_s reaches its WAL limit in about 10 hours "
        r"\((\d{4}-\d\d-\d\d \d\d:\d\d) UTC\)\. Then it's lost, and every table needs a rebuild",
        a["message"],
    )
    assert m, a["message"]
    when = dt.datetime.strptime(m.group(1), "%Y-%m-%d %H:%M").replace(tzinfo=dt.timezone.utc)
    assert abs(when.timestamp() - (ago(minutes=0).timestamp() + 36000)) <= 90
    assert a["action"] == "check that ingest is running and keeping up"
    assert a["value"] == pytest.approx(10, abs=0.05) and a["threshold"] == 24


def test_under_four_hours_it_pages_on_the_same_key(db):
    lagging(db, safe=GROWTH * 3600 * 3)
    assert db.rules() == ["wal_time_to_loss_page"]
    assert db.one("wal_time_to_loss_page")["severity"] == "page"


@pytest.mark.parametrize(
    "case",
    ["far", "sawtooth", "few_runs", "no_limit", "lost"],
)
def test_no_time_to_loss_alert(db, case):
    if case == "far":
        lagging(db, safe=GROWTH * 3600 * 30)  # 30 h: past the 24 h threshold
    elif case == "sawtooth":
        deploy(db)
        status(db, ok=ago(minutes=0), slots=[slot(retained_bytes=10**6, safe_wal_size=10**9)])
        for m, rb in ((50, 5 * 10**8), (40, 9 * 10**8), (30, 2 * 10**8), (20, 9 * 10**8), (10, 3 * 10**8),
                      (0, 4 * 10**8)):  # fmt: skip
            run(db, m, rb=rb)
    elif case == "few_runs":
        lagging(db, safe=GROWTH * 3600, runs=3)
    elif case == "no_limit":
        lagging(db, safe=None)
    else:
        lagging(db, safe=GROWTH * 3600, wal_status="lost")
    assert not [r for r in db.rules() if r.startswith("wal_time_to_loss")]


def test_the_threshold_comes_from_alert_settings(db):
    lagging(db, safe=GROWTH * 3600 * 10)
    db.add("alert_settings", source_id="s", rule="wal_time_to_loss", threshold=5.0, enabled=True)
    assert "wal_time_to_loss" not in db.rules()


def test_only_the_current_epochs_runs_count(db):
    """Retained bytes from an older epoch's runs don't make a slope."""
    deploy(db)
    status(
        db,
        ok=ago(minutes=0),
        epoch=2,
        slots=[slot(retained_bytes=10**6, safe_wal_size=GROWTH * 3600)],
    )
    for m in (50, 40, 30, 20, 10, 0):
        run(db, m, rb=10**8 + GROWTH * 60 * (50 - m), epoch=1)
    assert db.rules() == []


# --- replica_feedback_off -----------------------------------------------------------------------


def replica(db, feedback):
    deploy(db)
    standby = {"observed_ts": ago(minutes=1).isoformat(), "heartbeat_interval_s": 60}
    if feedback is not None:
        standby["hot_standby_feedback"] = feedback
    status(db, ok=ago(minutes=1), slots=[], standby=standby)


def test_feedback_off_on_the_replica_notifies(db):
    replica(db, "off")
    a = db.one("replica_feedback_off")
    assert a["severity"] == "notify" and a["alert_key"] == "feedback|s"
    assert a["message"] == (
        "hot_standby_feedback is off on the read replica. Without it the primary can remove catalog "
        "rows the replication slot needs, and the slot is lost"
    )
    assert a["action"] == (
        "turn hot_standby_feedback back on in the read replica's parameter group (it applies "
        "without a reboot)"
    )


@pytest.mark.parametrize("feedback", ["on", None])
def test_feedback_on_or_unknown_is_quiet(db, feedback):
    replica(db, feedback)
    assert "replica_feedback_off" not in db.rules()


def test_the_new_rules_are_postgresqls():
    for rule in ("wal_time_to_loss", "wal_time_to_loss_page", "replica_feedback_off"):
        assert alert_rules.RULE_KIND[rule] == "postgres"
    assert alert_rules.RULES["wal_time_to_loss"][:2] == (alert_rules.NOTIFY, 24.0)
    assert alert_rules.RULES["wal_time_to_loss_page"][:2] == (alert_rules.PAGE, 4.0)


def test_a_slot_report_without_its_name_reads_without_a_gap(db):
    deploy(db)
    status(db, ok=ago(minutes=0), slots=[{"v": 1, "is_current": True, "wal_status": "reserved",
                                          "retained_bytes": 10**6, "safe_wal_size": GROWTH * 3600 * 10}])  # fmt: skip
    for k in range(6):
        run(db, 10 * (5 - k), rb=10**8 + GROWTH * 600 * k)
    assert db.one("wal_time_to_loss")["message"].startswith(
        "At the current WAL rate, the replication slot reaches its WAL limit in about 10 hours"
    )


def test_a_recoverys_next_step_names_resync_next_queued_table():
    assert alert_view.RECOVERY_ACTION == (
        'follow the recovery in the operations Dive; its "Resync tables that need it" action '
        "rebuilds the next one, or with the rebuild queue queues them all, "
        "except insert-only ones"
    )
    assert "Resync all queued tables" not in alert_view.create_statement()

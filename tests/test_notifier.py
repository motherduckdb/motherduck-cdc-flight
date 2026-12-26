"""The notifier (cdc_flight.notifier) over a local cdc_ops with fake channels: each alert
sent once, escalations and resolves once, the flap guard, retries and undelivered messages,
the digest, the lease and the kick handoff, observations, and 'ids' messages."""

import datetime as dt
import hashlib
import hmac
import json
import re

import duckdb
import pytest

from cdc_flight import notifier

NOW = dt.datetime.now(dt.timezone.utc)


@pytest.fixture(autouse=True)
def _clock():
    """Each test's own "now": the view and the notifier read the live clock, so a time
    taken at import drifts by however long the earlier tests took (file-order flakes)."""
    global NOW
    NOW = dt.datetime.now(dt.timezone.utc)


def us(t):
    return int(t.timestamp() * 1e6)


class FakeTransport:
    def __init__(self):
        self.sent = []
        self.down = set()
        self.pings = 0

    def send(self, channel, subject, body, payload):
        if channel in self.down:
            raise ConnectionError("down")
        self.sent.append((channel, payload["event"], payload["alert_key"], subject, body))

    def ping(self):
        self.pings += 1


class FakeLister:
    def __init__(self, ids=(), runs=None):
        self.ids, self._runs = set(ids), runs or {}

    def flight_ids(self):
        return self.ids

    def runs(self, flight_id):
        return self._runs.get(flight_id, [])


ENV = {
    # No digest route here: a run on the real clock past the digest hour would send one and
    # change every message count (a time-of-day flake). The digest test routes its own.
    "CDC_ALERT_ROUTES": "slack:page,notify;pagerduty:page",
    "cdc_alerts_SLACK_WEBHOOK_URL": "https://hooks.example/x",
    "cdc_alerts_PAGERDUTY_ROUTING_KEY": "rk",
    "CDC_ALERT_DIVE_URL": "https://dive.example/d",
    "CDC_ALERT_DIGEST_HOUR_UTC": "23",
}


@pytest.fixture
def h(tmp_path):
    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path / 'ops.duckdb'}' AS cdc_ops")
    notifier.ensure_schema(con, "cdc_ops")

    class H:
        pass

    h = H()
    h.con, h.t, h.settings = con, FakeTransport(), notifier.Settings(ENV)

    def run(now_s=None, lister=None, settings=None):
        return notifier.run(con, settings or h.settings, h.t, lister, now_s=now_s)

    def lost(source="s"):
        con.execute(
            "INSERT OR REPLACE INTO cdc_ops.main.ingest_status (source_id, epoch, slots, slots_as_of) VALUES (?, 1, ?, ?)",
            [
                source,
                json.dumps([dict(v=1, name="x", is_current=True, wal_status="lost")]),
                us(NOW),
            ],
        )

    def healthy(source="s"):
        # recovered, not deleted: the source keeps its row (a missing one reads as deleted)
        con.execute(
            "UPDATE cdc_ops.main.ingest_status SET slots = ? WHERE source_id = ?",
            [json.dumps([dict(v=1, name="x", is_current=True, wal_status="reserved")]), source],
        )

    def outbox():
        return con.execute(
            "SELECT channel, event, status FROM cdc_ops.main.alert_outbox ORDER BY created_at, channel"
        ).fetchall()

    h.run, h.lost, h.healthy, h.outbox = run, lost, healthy, outbox
    yield h
    con.close()


def test_a_new_alert_is_sent_once_per_routed_channel(h):
    h.lost()
    t0 = NOW.timestamp()
    r = h.run(now_s=t0)
    assert (r["status"], r["opened"], r["sent"]) == ("done", 1, 2)
    assert sorted((c, e) for c, e, *_ in h.t.sent) == [("pagerduty", "open"), ("slack", "open")]
    subject = h.t.sent[0][3]
    assert subject.startswith("🔴 PAGE · s · The slot is lost")
    assert 'Next: use the "Recover slot" action.' in h.t.sent[0][4]
    assert h.t.sent[0][4].endswith("Dive: https://dive.example/d")
    h.run(now_s=t0 + 300)
    assert len(h.t.sent) == 2  # still active: nothing new
    assert h.t.pings == 2


def test_resolve_needs_two_absent_evaluations_four_minutes_apart(h):
    h.lost()
    t0 = NOW.timestamp()
    h.run(now_s=t0)
    h.healthy()
    h.run(now_s=t0 + 60)
    h.run(now_s=t0 + 120)  # absent twice, but only 1 min apart
    assert [e for _, e, *_ in h.t.sent].count("resolve") == 0
    h.run(now_s=t0 + 400)
    resolves = [s for c, e, k, s, b in h.t.sent if e == "resolve"]
    assert len(resolves) == 2 and resolves[0].startswith("✅ RESOLVED · s · The slot is lost")
    h.run(now_s=t0 + 800)
    assert [e for _, e, *_ in h.t.sent].count("resolve") == 2  # once


def test_a_reappearing_alert_resets_the_absence(h):
    h.lost()
    t0 = NOW.timestamp()
    h.run(now_s=t0)
    h.healthy()
    h.run(now_s=t0 + 60)
    h.lost()
    h.run(now_s=t0 + 120)
    h.healthy()
    h.run(now_s=t0 + 400)  # absent once since it came back
    assert [e for _, e, *_ in h.t.sent].count("resolve") == 0


def test_escalation_is_sent_once(h):
    h.con.execute(
        "INSERT INTO cdc_ops.main.apply_status (source_id, relation_id, table_name, state, epoch, applied_lsn, "
        "as_of, applied_through_commit_ts, applied_through_epoch, applied_through_lsn) "
        "VALUES ('s', 1, 'public.a', 'live', 1, 10, ?, ?, 1, 10)",
        [us(NOW), NOW - dt.timedelta(minutes=20)],
    )
    t0 = NOW.timestamp()
    h.run(now_s=t0)
    assert [(c, e) for c, e, *_ in h.t.sent] == [("slack", "open")]  # notify: not PagerDuty
    h.con.execute(
        "UPDATE cdc_ops.main.apply_status SET applied_through_commit_ts = ?",
        [NOW - dt.timedelta(hours=2)],
    )
    h.run(now_s=t0 + 60)
    assert sorted((c, e) for c, e, *_ in h.t.sent[1:]) == [
        ("pagerduty", "escalate"),
        ("slack", "escalate"),
    ]
    assert "(escalated)" in h.t.sent[1][3]
    h.run(now_s=t0 + 120)
    assert len(h.t.sent) == 3


def test_flapping_holds_notify_but_never_a_page(h):
    t0 = NOW.timestamp()
    for i in range(5):
        h.lost()
        h.run(now_s=t0 + 600 * i)
        h.healthy()
        h.run(now_s=t0 + 600 * i + 60)
        h.run(now_s=t0 + 600 * i + 400)
    opens = [s for c, e, k, s, b in h.t.sent if e == "open" and c == "slack"]
    assert len(opens) == 5  # a page is sent every time...
    assert opens[-1].endswith("(flapping)")  # ...marked once it flaps


def test_a_failing_channel_retries_and_never_blocks_another(h):
    h.lost()
    h.t.down.add("pagerduty")
    t0 = NOW.timestamp()
    r = h.run(now_s=t0)
    assert (r["sent"], r["failed"]) == (1, 1)
    assert ("pagerduty", "open", "retry") in h.outbox()
    h.t.down.clear()
    h.run(now_s=t0 + 60)  # not due yet (backoff)
    assert ("pagerduty", "open", "retry") in h.outbox()
    h.con.execute(
        "UPDATE cdc_ops.main.alert_outbox SET next_attempt_at = current_timestamp - INTERVAL 1 SECOND"
    )
    h.run(now_s=t0 + 120)
    assert ("pagerduty", "open", "sent") in h.outbox()


def test_undelivered_after_a_day_raises_notifier_failing(h):
    h.lost()
    h.t.down.add("pagerduty")
    t0 = NOW.timestamp()
    h.run(now_s=t0)
    h.con.execute(
        "UPDATE cdc_ops.main.alert_outbox SET next_attempt_at = current_timestamp - INTERVAL 1 SECOND"
    )
    h.run(now_s=t0 + 25 * 3600)
    assert ("pagerduty", "open", "undelivered") in h.outbox()
    h.run(now_s=t0 + 25 * 3600 + 60)  # the observation is written, then read
    keys = [k for c, e, k, *_ in h.t.sent if c == "slack"]
    assert "notifier_failing|*|pagerduty" in keys


def test_a_muted_alert_closes_without_a_resolve(h):
    h.lost()
    t0 = NOW.timestamp()
    h.run(now_s=t0)
    h.con.execute(
        "INSERT INTO cdc_ops.main.alert_settings (source_id, rule, enabled, muted_until) "
        "VALUES ('s', '*', true, current_timestamp + INTERVAL 1 HOUR)"
    )
    for dt_s in (60, 400):
        h.run(now_s=t0 + dt_s)
    assert [e for _, e, *_ in h.t.sent].count("resolve") == 0
    assert h.con.execute("SELECT resolution FROM cdc_ops.main.alert_state").fetchone()[0] == "muted"


def test_the_digest_is_sent_once_a_day_after_its_hour(h):
    settings = notifier.Settings(
        {**ENV, "CDC_ALERT_ROUTES": "slack:page,notify,digest;pagerduty:page"}
    )
    early = dt.datetime(2026, 12, 1, 22, 0, tzinfo=dt.timezone.utc).timestamp()
    h.run(now_s=early, settings=settings)
    assert not [e for _, e, *_ in h.t.sent if e == "digest"]
    late = early + 3600
    assert h.run(now_s=late, settings=settings)["digest"] is True
    assert h.run(now_s=late + 300, settings=settings)["digest"] is False
    digests = [(c, s) for c, e, k, s, b in h.t.sent if e == "digest"]
    assert digests == [
        ("slack", "Daily alert digest, 2026-12-01: 0 active; last 24 h: 0 opened, 0 resolved.")
    ]


def test_a_busy_notifier_records_the_kick(h):
    h.con.execute("INSERT INTO cdc_ops.main.notifier_status (id, lease_run, lease_until) "
                  "VALUES ('notifier', 'other', current_timestamp + INTERVAL 1 MINUTE)")  # fmt: skip
    assert h.run()["status"] == "busy"
    assert h.con.execute(
        "SELECT pending_kick_at IS NOT NULL FROM cdc_ops.main.notifier_status"
    ).fetchone()[0]
    assert h.t.sent == []


def test_the_handoff_reevaluates_once_and_clears_only_its_kick(h, monkeypatch):
    """A kick recorded after this run's read: one more pass, then cleared."""
    calls = []
    real = notifier.evaluate

    def evaluate(con, settings, now_s=None):
        read_at, counts = real(con, settings, now_s)
        calls.append(read_at)
        if len(calls) == 1:
            con.execute(
                "UPDATE cdc_ops.main.notifier_status SET pending_kick_at = current_timestamp + INTERVAL 1 SECOND"
            )
        return read_at, counts

    monkeypatch.setattr(notifier, "evaluate", evaluate)
    h.run()
    assert len(calls) == 2
    assert (
        h.con.execute("SELECT pending_kick_at FROM cdc_ops.main.notifier_status").fetchone()[0]
        is None
    )


def test_an_expired_lease_is_taken(h):
    h.con.execute("INSERT INTO cdc_ops.main.notifier_status (id, lease_run, lease_until) "
                  "VALUES ('notifier', 'crashed', current_timestamp - INTERVAL 1 MINUTE)")  # fmt: skip
    assert h.run()["status"] == "done"
    assert (
        h.con.execute("SELECT lease_until FROM cdc_ops.main.notifier_status").fetchone()[0] is None
    )


def test_observations(h):
    h.con.execute(
        "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id, flight_name, max_runtime_sec) VALUES "
        "('s', 'apply', 'fa', 'cdc-s-apply', 900), ('s', 'ingest', 'fi', 'cdc-s-ingest', 900), "
        "('s', 'epoch', 'fe', 'cdc-s-epoch', 600)"
    )
    h.con.execute("INSERT INTO cdc_ops.main.ingest_status (source_id, last_success_as_of) VALUES ('s', ?)",
                  [us(NOW - dt.timedelta(hours=1))])  # fmt: skip
    now = NOW.timestamp()
    lister = FakeLister(
        ids={"fa", "fi"},
        runs={"fa": [dict(run_id="r1", status="RUNNING", started_s=now - 3600, ended_s=None)],
              "fi": [dict(run_id="r2", status="SUCCEEDED", started_s=now - 70, ended_s=now - 60)]},
    )  # fmt: skip
    h.run(lister=lister)
    rules = {
        r[0] for r in h.con.execute("SELECT rule FROM cdc_ops.main.alert_observations").fetchall()
    }
    assert rules == {"flight_missing", "flight_stuck", "ingest_unreported"}
    alerts = {r[0] for r in h.con.execute("SELECT rule FROM cdc_ops.main.alerts").fetchall()}
    assert {"flight_missing", "flight_stuck"} <= alerts


def test_a_failing_lister_never_blocks_the_alerts(h):
    class Broken:
        def flight_ids(self):
            raise RuntimeError("no")

    h.lost()
    r = h.run(lister=Broken())
    assert r["observations"] == "failed:RuntimeError" and r["sent"] == 2


def test_ids_detail_sends_no_names_or_texts(h):
    settings = notifier.Settings({**ENV, "CDC_ALERT_MESSAGE_DETAIL": "ids"})
    h.con.execute("INSERT INTO cdc_ops.main.sources (source_id, label) VALUES ('s', 'orders-prod')")
    h.lost()
    h.run(settings=settings)
    for _, _, _, subject, body in h.t.sent:
        assert "orders-prod" not in body and "The slot is lost" not in body
        assert subject.startswith("🔴 PAGE · s · slot_lost")


def test_names_detail_uses_the_label(h):
    h.con.execute("INSERT INTO cdc_ops.main.sources (source_id, label) VALUES ('s', 'orders-prod')")
    h.lost()
    h.run()
    assert h.t.sent[0][3].startswith("🔴 PAGE · orders-prod · ")


def test_heartbeat_row_and_view_install(h):
    h.lost()
    r = h.run()
    assert r["view"] == "current"  # the fixture's ensure_schema created it
    row = h.con.execute(
        "SELECT page, notify, digest, alerts_version FROM cdc_ops.main.alerts_heartbeat"
    ).fetchone()
    assert row == (1, 0, 0, notifier.alert_view.VERSION)


def test_pagerduty_events_dedupe_and_resolve():
    p = dict(event="open", alert_key="slot|s|1", episode=2, severity="page", source_id="s")
    e = notifier.pagerduty_event("rk", "subject", p)
    assert (e["event_action"], e["dedup_key"], e["payload"]["severity"]) == (
        "trigger",
        "slot|s|1#2",
        "critical",
    )
    r = notifier.pagerduty_event("rk", "subject", dict(p, event="resolve"))
    assert r == dict(routing_key="rk", event_action="resolve", dedup_key="slot|s|1#2")


def test_the_webhook_is_signed(monkeypatch):
    seen = {}
    monkeypatch.setattr(
        notifier,
        "http_post",
        lambda url, data, headers: seen.update(url=url, data=data, headers=headers),
    )
    s = notifier.Settings({"CDC_ALERT_ROUTES": "webhook", "cdc_alerts_WEBHOOK_URL": "https://w.example",
                           "cdc_alerts_WEBHOOK_SIGNING_KEY": "k"})  # fmt: skip
    notifier.Transport(s).send("webhook", "subj", "body", dict(event="open", alert_key="a"))
    want = hmac.new(b"k", seen["data"], hashlib.sha256).hexdigest()
    assert seen["headers"]["X-CDC-Signature"] == f"sha256={want}"


@pytest.mark.parametrize(
    "env, message",
    [
        ({"CDC_ALERT_ROUTES": "sms:page"}, "unknown channel"),
        ({"CDC_ALERT_ROUTES": "slack:urgent"}, "unknown severity"),
        ({"CDC_ALERT_ROUTES": "slack"}, "no SLACK_WEBHOOK_URL"),
        ({"CDC_ALERT_ROUTES": "email"}, "email needs"),
        ({"CDC_ALERT_DIGEST_HOUR_UTC": "24"}, "0..23"),
        ({"CDC_ALERT_MESSAGE_DETAIL": "all"}, "names or ids"),
    ],
)
def test_bad_settings_are_refused(env, message):
    with pytest.raises(SystemExit, match=message):
        notifier.Settings(env)


def test_secret_values_never_reach_the_result_or_state(h):
    h.lost()
    h.t.down.add("slack")
    r = h.run()
    text = json.dumps(r) + str(
        h.con.execute(
            "SELECT subject, body, payload, last_error FROM cdc_ops.main.alert_outbox"
        ).fetchall()
    )
    assert "hooks.example" not in text and "rk" not in json.dumps(r)


def test_duration():
    assert [notifier.duration(s) for s in (5, 600, 3660, 90000, 200000)] == [
        "5 s",
        "10 min",
        "1 h 1 min",
        "25 h",
        "2 d 7 h",
    ]


def held(h, table="public.secret_table"):
    h.con.execute("DELETE FROM cdc_ops.main.apply_status")
    h.con.execute(
        "INSERT INTO cdc_ops.main.apply_status (source_id, relation_id, table_name, state, hold_code, epoch, "
        "applied_lsn, as_of, held_since) VALUES ('s', 7, ?, 'needs_action', 'poison', 1, 1, ?, ?)",
        [table, us(NOW), NOW - dt.timedelta(minutes=1)],
    )


def unheld(h):
    h.con.execute(
        "UPDATE cdc_ops.main.apply_status SET state = 'live', hold_code = NULL, held_since = NULL"
    )


def test_a_run_killed_between_state_and_outbox_sends_on_the_next(h, monkeypatch):
    """The episode and its outbox rows commit together: no lost alert."""
    h.lost()
    real = notifier.queue

    def dies(*a, **kw):
        raise KeyboardInterrupt  # the run is killed right after the state INSERT

    monkeypatch.setattr(notifier, "queue", dies)
    with pytest.raises(KeyboardInterrupt):
        h.run()
    assert h.con.execute("SELECT count(*) FROM cdc_ops.main.alert_state").fetchone()[0] == 0
    h.con.execute("UPDATE cdc_ops.main.notifier_status SET lease_until = NULL")  # the lease expired
    monkeypatch.setattr(notifier, "queue", real)
    h.run()
    assert sorted(c for c, e, *_ in h.t.sent if e == "open") == ["pagerduty", "slack"]


def test_a_row_left_sending_is_retried(h):
    h.lost()
    h.t.down = {"slack", "pagerduty"}
    h.run()
    # As if the run died mid-send: 'sending', due again.
    h.con.execute(
        "UPDATE cdc_ops.main.alert_outbox SET status = 'sending', next_attempt_at = current_timestamp - INTERVAL 1 SECOND"
    )
    h.t.down = set()
    h.run()
    assert {s for _, _, s in h.outbox()} == {"sent"}


def test_sending_sets_the_next_attempt(h, monkeypatch):
    """A send that never returns (the run is killed) is due again after its backoff."""
    h.lost()

    def hangs(*a):
        raise KeyboardInterrupt

    monkeypatch.setattr(h.t, "send", hangs)
    with pytest.raises(KeyboardInterrupt):
        h.run()
    row = h.con.execute(
        "SELECT status, next_attempt_at > current_timestamp FROM cdc_ops.main.alert_outbox LIMIT 1"
    ).fetchone()
    assert row == ("sending", True)


def test_ids_detail_hashes_the_key(h):
    settings = notifier.Settings({**ENV, "CDC_ALERT_MESSAGE_DETAIL": "ids"})
    held(h)
    h.run(settings=settings)
    payloads = [
        p for (p,) in h.con.execute("SELECT payload FROM cdc_ops.main.alert_outbox").fetchall()
    ]
    assert payloads
    for text in payloads + [b for *_, s, b in h.t.sent] + [s for *_, s, b in h.t.sent]:
        assert "secret_table" not in text
    assert json.loads(payloads[0])["alert_key"].startswith("k-")


def test_a_flapping_notify_alert_is_sent_after_an_hour_open(h):
    t0 = NOW.timestamp()

    def events(since):
        return [e for _, e, *_ in h.t.sent[since:] if e != "digest"]

    for i in range(4):  # the 4th opening (3 reopenings) flaps: said once
        held(h)
        h.run(now_s=t0 + 400 * i)
        unheld(h)
        h.run(now_s=t0 + 400 * i + 60)
        h.run(now_s=t0 + 400 * i + 310)
    assert h.con.execute("SELECT count(*) FROM cdc_ops.main.alert_state").fetchone()[0] == 4
    before = len(h.t.sent)
    held(h)
    h.run(now_s=t0 + 1700)  # the 5th: held back
    assert events(before) == []
    # open for an hour (plus a margin: times round-trip through TIMESTAMPTZ): sent, once
    h.run(now_s=t0 + 1700 + 3610)
    assert events(before) == ["open"]
    h.run(now_s=t0 + 1700 + 3700)
    unheld(h)
    h.run(now_s=t0 + 1700 + 3800)
    h.run(now_s=t0 + 1700 + 4100)
    assert events(before) == ["open", "resolve"]  # notified: resolved too


def test_an_undelivered_message_stays_visible_a_day(h):
    """A later success elsewhere on the channel doesn't hide a message given up on: its own
    failure may be permanent. It ages out a day after the give-up."""
    h.lost()
    h.t.down.add("pagerduty")
    t0 = NOW.timestamp()
    h.run(now_s=t0)
    h.con.execute(
        "UPDATE cdc_ops.main.alert_outbox SET next_attempt_at = current_timestamp - INTERVAL 1 SECOND"
    )
    h.run(now_s=t0 + 25 * 3600)
    h.con.execute(
        "INSERT INTO cdc_ops.main.alert_outbox (id, channel, status, attempts, created_at, sent_at) "
        "VALUES ('later', 'pagerduty', 'sent', 1, current_timestamp + INTERVAL 1 SECOND, current_timestamp + INTERVAL 1 SECOND)"
    )
    assert "undelivered" in notifier.failing_channels(h.con, "cdc_ops")["pagerduty"]
    h.con.execute(
        "UPDATE cdc_ops.main.alert_outbox SET gave_up_at = current_timestamp - INTERVAL 25 HOUR WHERE status = 'undelivered'"
    )
    assert notifier.failing_channels(h.con, "cdc_ops") == {}


def test_a_later_success_clears_repeated_failures(h):
    h.lost()
    h.t.down.add("pagerduty")
    for _ in range(3):
        h.con.execute(
            "UPDATE cdc_ops.main.alert_outbox SET next_attempt_at = current_timestamp - INTERVAL 1 SECOND"
        )
        h.run()
    assert "pagerduty" in notifier.failing_channels(h.con, "cdc_ops")
    h.con.execute(
        "INSERT INTO cdc_ops.main.alert_outbox (id, channel, status, attempts, created_at, sent_at) "
        "VALUES ('later', 'pagerduty', 'sent', 1, current_timestamp + INTERVAL 1 SECOND, current_timestamp + INTERVAL 1 SECOND)"
    )
    assert notifier.failing_channels(h.con, "cdc_ops") == {}


def test_a_row_sending_past_a_day_is_given_up(h):
    """A send that kills the run every time: never retried forever."""
    h.lost()
    h.run()
    h.con.execute(
        "UPDATE cdc_ops.main.alert_outbox SET status = 'sending', created_at = current_timestamp - INTERVAL 25 HOUR, "
        "next_attempt_at = current_timestamp - INTERVAL 1 SECOND"
    )
    sent = len(h.t.sent)
    h.run()
    assert {s for _, _, s in h.outbox()} == {"undelivered"} and len(h.t.sent) == sent
    assert set(notifier.failing_channels(h.con, "cdc_ops")) == {"slack", "pagerduty"}


def test_three_failures_of_one_message_mark_the_channel(h):
    h.lost()
    h.t.down.add("pagerduty")
    for _ in range(3):
        h.con.execute(
            "UPDATE cdc_ops.main.alert_outbox SET next_attempt_at = current_timestamp - INTERVAL 1 SECOND"
        )
        h.run()
    assert (
        "failed 3 times (ConnectionError)"
        in notifier.failing_channels(h.con, "cdc_ops")["pagerduty"]
    )


def test_an_empty_listing_is_a_lister_failure(h):
    h.con.execute(
        "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id, flight_name) VALUES ('s', 'apply', 'fa', 'x')"
    )
    r = h.run(lister=FakeLister(ids=()))
    assert r["observations"] == "failed:RuntimeError"
    assert (
        h.con.execute(
            "SELECT count(*) FROM cdc_ops.main.alert_observations WHERE rule = 'flight_missing'"
        ).fetchone()[0]
        == 0
    )


def test_the_resolve_message_uses_the_label(h):
    h.con.execute("INSERT INTO cdc_ops.main.sources (source_id, label) VALUES ('s', 'orders-prod')")
    h.lost()
    t0 = NOW.timestamp()
    h.run(now_s=t0)
    h.healthy()
    h.run(now_s=t0 + 60)
    h.run(now_s=t0 + 400)
    assert [s for c, e, k, s, b in h.t.sent if e == "resolve"][0].startswith(
        "✅ RESOLVED · orders-prod · "
    )


def test_smtp_465_uses_implicit_tls(monkeypatch):
    used = []

    class Conn:
        def __init__(self, *a, **kw):
            used.append(type(self).__name__)

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def starttls(self, **kw):
            used.append("starttls")

        def login(self, *a):
            pass

        def send_message(self, m):
            used.append("sent")

    monkeypatch.setattr(notifier.smtplib, "SMTP_SSL", type("SMTP_SSL", (Conn,), {}))
    monkeypatch.setattr(notifier.smtplib, "SMTP", type("SMTP", (Conn,), {}))
    base = {"CDC_ALERT_ROUTES": "email", "CDC_ALERT_EMAIL_TO": "a@example.com", "CDC_ALERT_EMAIL_FROM": "b@example.com",
            "CDC_ALERT_SMTP_HOST": "smtp.example.com"}  # fmt: skip
    notifier.send_email(notifier.Settings({**base, "CDC_ALERT_SMTP_PORT": "465"}), "s", "b")
    notifier.send_email(notifier.Settings(base), "s", "b")
    assert used == ["SMTP_SSL", "sent", "SMTP", "starttls", "sent"]


def test_no_observation_for_a_source_no_longer_deployed(h):
    """A run that listed flights before delete-source's cleanup removed the source's rows
    writes nothing back for it; the notifier's own '*' rows are unaffected."""

    class Racing(FakeLister):
        def flight_ids(self):
            h.con.execute("DELETE FROM cdc_ops.main.flights WHERE source_id = 's'")  # the cleanup
            return {"other"}

    h.con.execute(
        "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id, flight_name) VALUES ('s', 'apply', 'fa', 'x')"
    )
    h.run(lister=Racing())
    rows = h.con.execute("SELECT source_id FROM cdc_ops.main.alert_observations").fetchall()
    assert rows == []


def test_a_deleted_sources_alerts_close_without_a_resolve(h):
    h.lost()
    t0 = NOW.timestamp()
    h.run(now_s=t0)
    h.con.execute("UPDATE cdc_ops.main.ingest_status SET lifecycle = 'deleting_or_deleted'")
    h.run(now_s=t0 + 60)
    h.run(now_s=t0 + 400)
    assert [e for _, e, *_ in h.t.sent].count("resolve") == 0
    assert (
        h.con.execute("SELECT resolution FROM cdc_ops.main.alert_state").fetchone()[0] == "deleted"
    )


def test_an_unrouted_channels_old_messages_are_skipped_not_given_up(h):
    h.lost()
    h.t.down.add("pagerduty")
    h.run()
    h.con.execute(
        "UPDATE cdc_ops.main.alert_outbox SET created_at = current_timestamp - INTERVAL 25 HOUR WHERE channel = 'pagerduty'"
    )
    settings = notifier.Settings({**ENV, "CDC_ALERT_ROUTES": "slack:page,notify,digest"})
    h.run(settings=settings)
    assert ("pagerduty", "open", "skipped") in h.outbox()
    assert notifier.failing_channels(h.con, "cdc_ops") == {}


def test_the_busy_path_reports_the_lease_skipped(h, capsys):
    h.con.execute("INSERT INTO cdc_ops.main.notifier_status (id, lease_run, lease_until) "
                  "VALUES ('notifier', 'other', current_timestamp + INTERVAL 1 MINUTE)")  # fmt: skip
    h.run()
    assert "@flight-run lease skipped" in capsys.readouterr().out


def test_a_tombstoned_source_gets_no_observation_and_no_new_episode(h, monkeypatch):
    """A run that read before delete-source tombstoned the source writes nothing back."""
    h.con.execute(
        "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id, flight_name) VALUES ('s', 'apply', 'fa', 'x')"
    )
    h.con.execute("INSERT INTO cdc_ops.main.deleted_sources (source_id) VALUES ('s')")
    h.run(lister=FakeLister(ids={"other"}))  # 'fa' gone: would be flight_missing
    assert h.con.execute("SELECT count(*) FROM cdc_ops.main.alert_observations").fetchone()[0] == 0
    # The view read the alert just before the tombstone landed.
    real = notifier.read_alerts

    def stale(con, database):
        read_at, _ = real(con, database)
        a = dict(alert_key="slot|s|1", rule="slot_lost", severity="page", source_id="s", source_label="s",
                 table_name=None, message="The slot is lost", action="", since_s=None, value=None,
                 threshold=None, run_id=None)  # fmt: skip
        return read_at, {a["alert_key"]: a}

    monkeypatch.setattr(notifier, "read_alerts", stale)
    h.run()
    assert h.con.execute("SELECT count(*) FROM cdc_ops.main.alert_state").fetchone()[0] == 0
    assert h.t.sent == []


def test_a_tombstoned_sources_open_alerts_close_silently(h):
    h.lost()
    t0 = NOW.timestamp()
    h.run(now_s=t0)
    h.con.execute("INSERT INTO cdc_ops.main.deleted_sources (source_id) VALUES ('s')")
    h.run(now_s=t0 + 60)
    h.run(now_s=t0 + 400)
    assert [e for _, e, *_ in h.t.sent].count("resolve") == 0
    assert (
        h.con.execute("SELECT resolution FROM cdc_ops.main.alert_state").fetchone()[0] == "deleted"
    )


def test_no_channels_records_alerts_and_sends_nothing(h, capsys):
    """routes 'none' (chosen at deploy): episodes open and resolve in alert_state as usual,
    no outbox row is written, no digest is queued, and the run never errors."""
    settings = notifier.Settings({"CDC_ALERT_ROUTES": "none", "CDC_ALERT_DIGEST_HOUR_UTC": "0"})
    assert settings.routes == {}
    h.lost()
    t0 = NOW.timestamp()
    r = h.run(now_s=t0, settings=settings)
    assert (r["status"], r["opened"], r["sent"], r["failed"]) == ("done", 1, 0, 0)
    assert r["channels"] == "none" and r["digest"] is True  # the day is marked, nothing queued
    assert "@flight-run deliver skipped" in capsys.readouterr().out
    h.healthy()
    h.run(now_s=t0 + 300, settings=settings)
    h.run(now_s=t0 + 600, settings=settings)
    state = h.con.execute(
        "SELECT rule, resolution FROM cdc_ops.main.alert_state ORDER BY first_seen_at"
    ).fetchall()
    assert state == [("slot_lost", "resolved")]
    assert h.outbox() == [] and h.t.sent == []
    assert notifier.failing_channels(h.con, "cdc_ops") == {}


def test_switching_to_no_channels_skips_waiting_messages(h):
    h.lost()
    h.t.down.add("pagerduty")
    h.run()
    h.run(settings=notifier.Settings({"CDC_ALERT_ROUTES": "none"}))
    assert ("pagerduty", "open", "skipped") in h.outbox()
    assert notifier.failing_channels(h.con, "cdc_ops") == {}


def test_a_channel_added_later_sends_the_open_alerts_once(h):
    none = notifier.Settings({"CDC_ALERT_ROUTES": "none"})
    h.lost()
    t0 = NOW.timestamp()
    h.run(now_s=t0, settings=none)
    assert h.con.execute("SELECT notified FROM cdc_ops.main.alert_state").fetchall() == [(False,)]
    r = h.run(now_s=t0 + 300)  # ENV routes slack and pagerduty for pages
    assert sorted((c, e) for c, e, *_ in h.t.sent) == [("pagerduty", "open"), ("slack", "open")]
    assert r["sent"] == 2
    h.run(now_s=t0 + 600)
    assert len(h.t.sent) == 2  # once
    h.healthy()
    h.run(now_s=t0 + 900)
    h.run(now_s=t0 + 1200)
    assert sorted((c, e) for c, e, *_ in h.t.sent[2:]) == [
        ("pagerduty", "resolve"),
        ("slack", "resolve"),
    ]


def test_an_alert_resolved_with_no_channels_is_never_sent(h):
    none = notifier.Settings({"CDC_ALERT_ROUTES": "none"})
    h.lost()
    t0 = NOW.timestamp()
    h.run(now_s=t0, settings=none)
    h.healthy()
    h.run(now_s=t0 + 300, settings=none)
    h.run(now_s=t0 + 600, settings=none)
    h.run(now_s=t0 + 900)
    assert h.t.sent == [] and h.outbox() == []


def test_the_digest_header_counts_problems_not_followed_schema_changes(h):
    """schema_followed (an event rule) is listed in the digest but never counted as opened or
    resolved: a day of followed changes would read as a day of problems."""
    settings = notifier.Settings({**ENV, "CDC_ALERT_ROUTES": "slack:digest"})
    for rule in ("storage_growth", "schema_followed"):
        h.con.execute(
            "INSERT INTO cdc_ops.main.alert_state (alert_key, episode, rule, severity, source_id, "
            "first_seen_at, last_seen_at, resolved_at, resolution) VALUES (?, 1, ?, 'digest', 's', "
            "current_timestamp, current_timestamp, current_timestamp, 'resolved')",
            [f"{rule}|s", rule],
        )
    late = dt.datetime(2026, 12, 1, 23, 0, tzinfo=dt.timezone.utc).timestamp()
    assert h.run(now_s=late, settings=settings)["digest"] is True
    (subject,) = [s for _, e, _, s, _ in h.t.sent if e == "digest"]
    assert subject.endswith("last 24 h: 1 opened, 1 resolved.")


def test_a_hung_run_behind_many_newer_ones_is_still_seen(h):
    """An ingest or apply run that hangs stays listed behind the runs started after it."""
    h.con.execute(
        "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id, flight_name, max_runtime_sec) "
        "VALUES ('s', 'apply', '00000000-0000-0000-0000-000000000001', 'cdc-s-apply', 900)"
    )
    asked = []

    class Listing:
        def execute(self, statement, parameters=None):
            limit = int(re.search(r'"limit" := (\d+)', statement).group(1))
            asked.append(limit)
            now = NOW.timestamp()
            newer = [(f"n{i}", "SUCCEEDED", now - 60 * i, now - 60 * i) for i in range(40)]
            self.rows = (newer + [("hung", "RUNNING", now - 7200, None)])[:limit]
            return self

        def fetchall(self):
            return self.rows

    class Lister(notifier.MotherDuckFlights):
        def flight_ids(self):
            return {"00000000-0000-0000-0000-000000000001"}

    h.run(lister=Lister(Listing()))
    assert asked == [notifier.RUNS_LISTED]
    assert h.con.execute(
        "SELECT run_id FROM cdc_ops.main.alert_observations WHERE rule = 'flight_stuck'"
    ).fetchall() == [("hung",)]


def test_a_failed_send_is_due_before_the_next_sweep(h):
    """The sweep is every 5 minutes: a retry due at exactly 300 s after the send would
    often be found a moment early and wait another 5."""
    h.lost()
    h.t.down.add("pagerduty")
    h.run()
    due = h.con.execute(
        "SELECT epoch(next_attempt_at) - epoch(current_timestamp) FROM cdc_ops.main.alert_outbox "
        "WHERE status = 'retry'"
    ).fetchone()[0]
    assert 200 < due <= 300 - notifier.RETRY_EARLY_S

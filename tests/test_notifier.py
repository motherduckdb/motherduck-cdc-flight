"""The notifier (cdc_flight.notifier) over a local cdc_ops with fake channels: each alert
sent once, escalations and resolves once, the flap guard, retries and undelivered messages,
the digest, the lease and the kick handoff, observations, and 'ids' messages."""

import datetime as dt
import hashlib
import hmac
import json

import duckdb
import pytest

from cdc_flight import notifier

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
    "CDC_ALERT_ROUTES": "slack:page,notify,digest;pagerduty:page",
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
            "INSERT INTO cdc_ops.main.ingest_status (source_id, epoch, slots, slots_as_of) VALUES (?, 1, ?, ?)",
            [
                source,
                json.dumps([dict(v=1, name="x", is_current=True, wal_status="lost")]),
                us(NOW),
            ],
        )

    def healthy(source="s"):
        con.execute("DELETE FROM cdc_ops.main.ingest_status WHERE source_id = ?", [source])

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
    early = dt.datetime(2026, 12, 1, 22, 0, tzinfo=dt.timezone.utc).timestamp()
    h.run(now_s=early)
    assert not [e for _, e, *_ in h.t.sent if e == "digest"]
    late = early + 3600
    assert h.run(now_s=late)["digest"] is True
    assert h.run(now_s=late + 300)["digest"] is False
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

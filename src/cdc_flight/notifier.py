"""The notifier (docs/alerting.md): reads cdc_ops.main.alerts, sends each new alert once,
each escalation once and each resolve once, to Slack, a webhook, PagerDuty or email, plus a
daily digest; keeps its state in cdc_ops; pings an external heartbeat.

It runs as a self-contained Flight: the build (scripts/build_flight.py notifier_source)
inlines ops_schema, alert_rules, alert_view and this module into one file whose only
dependency is duckdb, so it never installs this package. Rules:
- stdlib and duckdb only; no TIMESTAMPTZ value is ever fetched into Python (the Flight
  image has no pytz): times leave SQL as epoch seconds;
- a channel's secret values are read from the environment and never logged; errors are
  logged as exception types;
- one run at a time (a lease row); a run that finds the lease taken records the kick
  (pending_kick_at) for the running notifier and exits busy.
"""

import datetime
import hashlib
import hmac
import json
import os
import smtplib
import ssl
import sys
import time
import urllib.request
import uuid
from email.message import EmailMessage

from cdc_flight import alert_rules, alert_view, ops_schema

DATABASE = "cdc_ops"
SECRET = "cdc_alerts"  # the Flights secret holding the channels' keys (config: CDC_ALERT_SECRET)
SECRET_KEYS = (
    "SLACK_WEBHOOK_URL",
    "WEBHOOK_URL",
    "WEBHOOK_SIGNING_KEY",
    "PAGERDUTY_ROUTING_KEY",
    "SMTP_USER",
    "SMTP_PASSWORD",
    "HEARTBEAT_URL",
)
CHANNELS = ("slack", "webhook", "pagerduty", "email")
NO_CHANNELS = "none"  # CDC_ALERT_ROUTES for no channels: alerts recorded, never sent
LEASE_S = 300  # above the Flight's max runtime (deploy: 240 s)
RESOLVE_ABSENT_RUNS = 2  # an alert resolves once absent this many evaluations...
RESOLVE_ABSENT_S = 240  # ...at least this far apart (the flap guard)
FLAP_REOPENS, FLAP_WINDOW_S, FLAP_QUIET_S = 3, 3600, 3600
RETRY_CAP_S = 3600
# A retry is due this much before its backoff ends: the sweep runs every 5 minutes, and a row
# due at exactly 300 s would often be read a moment early and wait another sweep.
RETRY_EARLY_S = 60
# The runs listed per Flight. A hung run stays behind every run started after it.
RUNS_LISTED = 100
UNDELIVERED_S = 24 * 3600
CHANNEL_FAILING_RUNS = 3
STATE_DAYS = 30
HTTP_TIMEOUT_S = 10
SEVERITY_ICON = {alert_rules.PAGE: "🔴 PAGE", alert_rules.NOTIFY: "🟠 NOTIFY", alert_rules.DIGEST: "🔵 DIGEST"}  # fmt: skip
RANK = alert_view.SEVERITY_RANK


NOTIFIER_TABLES = {
    # One row per alert episode: opened when a key appears, resolved once it's been absent
    # for RESOLVE_ABSENT_RUNS evaluations; a key that comes back opens a new episode.
    "alert_state": "alert_key VARCHAR,episode INTEGER,rule VARCHAR,severity VARCHAR,"
    "source_id VARCHAR,table_name VARCHAR,message VARCHAR,action VARCHAR,"
    "first_seen_at TIMESTAMPTZ,last_seen_at TIMESTAMPTZ,absent_count INTEGER,"
    "first_absent_at TIMESTAMPTZ,resolved_at TIMESTAMPTZ,resolution VARCHAR,"
    # notified: its open message was queued (a flapping notify episode's waits for an hour
    # of being continuously open); a resolve is sent only for a notified episode.
    "flapping BOOLEAN,notified BOOLEAN,source_label VARCHAR,PRIMARY KEY(alert_key,episode)",
    # One row per message per channel: what to send, and whether it went.
    "alert_outbox": "id VARCHAR PRIMARY KEY,alert_key VARCHAR,episode INTEGER,event VARCHAR,"
    "channel VARCHAR,severity VARCHAR,subject VARCHAR,body VARCHAR,payload VARCHAR,"
    "status VARCHAR,attempts INTEGER,next_attempt_at TIMESTAMPTZ,last_error VARCHAR,"
    "created_at TIMESTAMPTZ,sent_at TIMESTAMPTZ,gave_up_at TIMESTAMPTZ",
    # The single notifier row: the lease, the kick handoff, the last run and digest.
    "notifier_status": "id VARCHAR PRIMARY KEY,lease_run VARCHAR,lease_until TIMESTAMPTZ,"
    "last_run_id VARCHAR,last_run_at TIMESTAMPTZ,last_read_at TIMESTAMPTZ,"
    "pending_kick_at TIMESTAMPTZ,last_digest_day DATE,last_result VARCHAR",
    # For an external monitor: when the alerts were last evaluated, and their counts.
    "alerts_heartbeat": "id VARCHAR PRIMARY KEY,evaluated_at TIMESTAMPTZ,alerts_version INTEGER,"
    "page INTEGER,notify INTEGER,digest INTEGER",
}


class Busy(Exception):
    """Another notifier run holds the lease."""


# --- settings ------------------------------------------------------------------------------


class Settings:
    """The Flight's config (owner-set at deploy; the notifier has no RUN grants) and the
    channels' secrets (names in SECRET_KEYS, read from `<secret>_<KEY>`)."""

    def __init__(self, environ=None):
        env = os.environ if environ is None else environ
        self.database = env.get("CDC_OPS_DATABASE") or DATABASE
        self.dive_url = env.get("CDC_ALERT_DIVE_URL") or ""
        hour = env.get("CDC_ALERT_DIGEST_HOUR_UTC") or "8"
        if not hour.isdigit() or not 0 <= int(hour) <= 23:
            raise SystemExit("CDC_ALERT_DIGEST_HOUR_UTC must be 0..23")
        self.digest_hour = int(hour)
        self.detail = env.get("CDC_ALERT_MESSAGE_DETAIL") or "names"
        if self.detail not in ("names", "ids"):
            raise SystemExit("CDC_ALERT_MESSAGE_DETAIL must be names or ids")
        self.routes = parse_routes(env.get("CDC_ALERT_ROUTES") or "")
        self.email_to = [
            a.strip() for a in (env.get("CDC_ALERT_EMAIL_TO") or "").split(",") if a.strip()
        ]
        self.email_from = env.get("CDC_ALERT_EMAIL_FROM") or ""
        self.smtp_host = env.get("CDC_ALERT_SMTP_HOST") or ""
        port = env.get("CDC_ALERT_SMTP_PORT") or "587"
        if not port.isdigit():
            raise SystemExit("CDC_ALERT_SMTP_PORT must be a number")
        self.smtp_port = int(port)
        secret = env.get("CDC_ALERT_SECRET") or SECRET
        self.secrets = {k: env.get(f"{secret}_{k}") or "" for k in SECRET_KEYS}
        if "email" in self.routes and not (self.email_to and self.email_from and self.smtp_host):
            raise SystemExit(
                "email needs CDC_ALERT_EMAIL_TO, CDC_ALERT_EMAIL_FROM and CDC_ALERT_SMTP_HOST"
            )
        needs = dict(
            slack="SLACK_WEBHOOK_URL", webhook="WEBHOOK_URL", pagerduty="PAGERDUTY_ROUTING_KEY"
        )
        for channel, key in needs.items():
            if channel in self.routes and not self.secrets[key]:
                raise SystemExit(f"{channel} is routed but the secret has no {key}")


def parse_routes(text):
    """'slack:page,notify,digest;pagerduty:page' -> {channel: {severities}}. 'none' (no
    channels, chosen at deploy) -> {}: alerts are evaluated and recorded, nothing is sent."""
    routes = {}
    if text.strip() == NO_CHANNELS:
        return routes
    for part in filter(None, (p.strip() for p in text.split(";"))):
        channel, _, levels = part.partition(":")
        channel = channel.strip()
        if channel not in CHANNELS:
            raise SystemExit(f"CDC_ALERT_ROUTES: unknown channel {channel!r}")
        wanted = {s.strip() for s in levels.split(",") if s.strip()} or {alert_rules.PAGE, alert_rules.NOTIFY, alert_rules.DIGEST}  # fmt: skip
        unknown = wanted - set(RANK)
        if unknown:
            raise SystemExit(f"CDC_ALERT_ROUTES: unknown severity {sorted(unknown)}")
        routes[channel] = wanted
    return routes


# --- schema --------------------------------------------------------------------------------


def _columns(ddl):
    body = ddl.split(",PRIMARY KEY(")[0]
    return [c.split(" ", 1) for c in body.split(",")]


def ensure_schema(con, database):
    """The notifier's own tables (created, or missing columns added), then the view, whose
    install bootstraps every table and column it reads."""
    have = {}
    for table, column in con.execute(
        "SELECT table_name, column_name FROM duckdb_columns() WHERE database_name = ? "
        "AND schema_name = 'main'",
        [database],
    ).fetchall():
        have.setdefault(table, set()).add(column)
    q = quote(database)
    for table, ddl in NOTIFIER_TABLES.items():
        if table not in have:
            con.execute(f"CREATE TABLE IF NOT EXISTS {q}.main.{table} ({ddl})")
            continue
        for name, kind in _columns(ddl):
            if name not in have[table]:
                con.execute(
                    f"ALTER TABLE {q}.main.{table} ADD COLUMN IF NOT EXISTS {name} {kind.split(' ')[0]}"
                )
    # Every run, not just at install: the notifier reads columns (flights.max_runtime_sec) a
    # view installed by an older build of the same view version didn't add. One catalog read.
    alert_view.bootstrap(con, database)
    return alert_view.install(con, database)


def not_deleted(database):
    """ops_schema.NOT_DELETED for the notifier's naming: one bound source id; true unless
    delete-source has tombstoned it (a run that read before the deletion writes nothing
    back for it)."""
    return ops_schema.NOT_DELETED.replace("{o}", f"{quote(database)}.main.")


def quote(name):
    return '"' + name.replace('"', '""') + '"'


# --- the lease and the kick handoff --------------------------------------------------------


def take_lease(con, database, run_id):
    """The single notifier row's lease, as apply.take_lease does it: a conditional UPDATE
    in a transaction; zero rows, or a transaction conflict, is busy."""
    t = f"{quote(database)}.main.notifier_status"
    try:
        con.execute(f"INSERT INTO {t} (id) SELECT 'notifier' WHERE NOT EXISTS (SELECT 1 FROM {t})")
    except Exception as exc:
        if conflict(exc):
            raise Busy() from None
        raise
    try:
        con.execute("BEGIN TRANSACTION")
        n = con.execute(
            f"UPDATE {t} SET lease_run = ?, lease_until = current_timestamp + INTERVAL {LEASE_S} SECOND "
            "WHERE id = 'notifier' AND (lease_until IS NULL OR lease_until < current_timestamp)",
            [run_id],
        ).fetchone()[0]
        if n != 1:
            con.execute("ROLLBACK")
            raise Busy()
        con.execute("COMMIT")
    except Busy:
        raise
    except Exception as exc:  # a concurrent UPDATE's transaction conflict
        try:
            con.execute("ROLLBACK")
        except Exception:
            pass
        if conflict(exc):
            raise Busy() from None
        raise


def conflict(exc):
    """A MotherDuck/DuckDB write-write conflict between concurrent transactions."""
    return type(exc).__name__ == "TransactionException" or "conflict" in str(exc).lower()


def record_kick(con, database):
    """A kicked run that found the notifier busy: the running one re-evaluates (step 8)."""
    con.execute(
        f"UPDATE {quote(database)}.main.notifier_status SET pending_kick_at = current_timestamp WHERE id = 'notifier'"
    )


def release(con, database, run_id, result):
    con.execute(
        f"UPDATE {quote(database)}.main.notifier_status SET lease_until = NULL, last_run_id = ?, "
        "last_run_at = current_timestamp, last_result = ? WHERE id = 'notifier' AND lease_run = ?",
        [run_id, result, run_id],
    )


# --- observations (what only the notifier can see) ----------------------------------------


def observe(con, database, lister):
    """Write alert_observations for: a deployed Flight gone (flight_missing), a run past its
    max runtime (flight_stuck), ingest runs succeeding without a report (ingest_unreported),
    and the notifier's own failing channels (notifier_failing). `lister` reads MotherDuck's
    Flights (MotherDuckFlights); None skips the Flight checks (tests, or a failure)."""
    q = quote(database)
    rows = []
    if lister is not None:
        deployed = con.execute(
            f"SELECT source_id, command, flight_id, flight_name, max_runtime_sec FROM {q}.main.flights "
            "WHERE source_id <> '*'"
        ).fetchall()
        existing = lister.flight_ids()
        if deployed and not existing:
            # an empty listing while Flights are deployed is a listing failure, not N gone
            raise RuntimeError("empty Flight listing")
        for source, command, fid, name, max_runtime in deployed:
            if fid not in existing:
                rows.append(dict(
                    alert_key=f"flight_missing|{source}|{command}", rule="flight_missing", source_id=source,
                    message=f"The {command} Flight ({name}) no longer exists",
                    action="deploy the source's Flights again (scripts/deploy_flights.py)"))  # fmt: skip
                continue
            if command not in ("ingest", "apply", "backfill", "compact"):
                continue
            for run in lister.runs(fid):
                limit = (max_runtime or 86400) + 60 * stuck_grace_min(con, database, source)
                if (
                    run["status"] == "RUNNING"
                    and run["started_s"]
                    and time.time() - run["started_s"] > limit
                ):
                    rows.append(dict(
                        alert_key=f"flight_stuck|{source}|{command}", rule="flight_stuck", source_id=source,
                        message=f"A {command} run has been running for {duration(time.time() - run['started_s'])}, past its max runtime",
                        action="cancel the run in MotherDuck, then check its log", since_s=run["started_s"],
                        run_id=run["run_id"]))  # fmt: skip
            if command == "ingest":
                reported = con.execute(
                    f"SELECT last_success_as_of / 1e6 FROM {q}.main.ingest_status WHERE source_id = ?",
                    [source],
                ).fetchone()
                ok = [
                    r["ended_s"]
                    for r in lister.runs(fid)
                    if r["status"] == "SUCCEEDED" and r["ended_s"]
                ]
                if ok and (reported is None or reported[0] is None or max(ok) - reported[0] > 300):
                    rows.append(dict(alert_key=f"ingest_unreported|{source}", rule="ingest_unreported",
                                     source_id=source, message="Ingest runs succeed but don't report"))  # fmt: skip
    for channel, failing in failing_channels(con, database).items():
        rows.append(dict(
            alert_key=f"notifier_failing|*|{channel}", rule="notifier_failing", source_id="*",
            message=f"The notifier can't deliver to {channel}: {failing}",
            action="check the channel's secret and the notifier Flight's log"))  # fmt: skip
    for r in rows:
        con.execute(
            # Only while the source is still deployed: delete-source's cleanup removes its
            # flights rows, so a run that read flights before the cleanup writes nothing
            # back once they're gone (cdc_ops alone: the notifier never opens a store).
            f"INSERT INTO {q}.main.alert_observations (alert_key, rule, source_id, table_name, message, action, "
            "since, observed_at, run_id, details) SELECT ?, ?, ?, NULL, ?, ?, to_timestamp(?), current_timestamp, ?, NULL "
            f"WHERE (? = '*' OR EXISTS (SELECT 1 FROM {q}.main.flights WHERE source_id = ?)) "
            f"AND {not_deleted(database)}",
            [r["alert_key"], r["rule"], r["source_id"], r["message"], r.get("action"),
             r.get("since_s", time.time()), r.get("run_id"), r["source_id"], r["source_id"],
             r["source_id"]],
        )  # fmt: skip
    con.execute(
        f"DELETE FROM {q}.main.alert_observations WHERE observed_at < current_timestamp - INTERVAL 1 DAY"
    )
    return len(rows)


def stuck_grace_min(con, database, source):
    row = con.execute(
        f"SELECT coalesce((SELECT threshold FROM {quote(database)}.main.alert_settings WHERE source_id = ? AND rule = 'flight_stuck'), "
        f"(SELECT threshold FROM {quote(database)}.main.alert_settings WHERE source_id = '*' AND rule = 'flight_stuck'))",
        [source],
    ).fetchone()
    return row[0] if row and row[0] is not None else alert_rules.RULES["flight_stuck"][1]


def failing_channels(con, database):
    """{channel: why} for a channel with a message failed CHANNEL_FAILING_RUNS times or
    undelivered, since the channel's last successful send (a channel that works again
    clears it)."""
    t = f"{quote(database)}.main.alert_outbox"
    return {
        channel: (
            "a message is undelivered after 24 h"
            if undelivered
            else f"a message failed {CHANNEL_FAILING_RUNS} times ({error})"
        )
        for channel, undelivered, error in con.execute(
            f"""SELECT channel, bool_or(status = 'undelivered'), arg_max(last_error, attempts)
                FROM {t} o
                WHERE (status IN ('retry', 'sending') AND attempts >= {CHANNEL_FAILING_RUNS}
                       AND created_at > coalesce((SELECT max(s.sent_at) FROM {t} s
                                                  WHERE s.channel = o.channel AND s.status = 'sent'),
                                                 '-infinity'::TIMESTAMPTZ))
                   -- a message given up on stays visible a day, even if the channel works
                   -- again for others (its own failure may be permanent)
                   OR (status = 'undelivered'
                       AND gave_up_at > current_timestamp - INTERVAL {UNDELIVERED_S} SECOND)
                GROUP BY channel"""
        ).fetchall()
    }


class MotherDuckFlights:
    """MotherDuck's Flight listings on the notifier's connection (owner-only Flights)."""

    def __init__(self, con):
        self.con = con
        self._runs = {}

    LIMIT = 1000

    def flight_ids(self):
        ids = {r[0] for r in self.con.execute(
            "SELECT flight_id::VARCHAR FROM MD_LIST_FLIGHTS(\"LIMIT\" := ?, \"OFFSET\" := 0, owner_only := true)",
            [self.LIMIT],
        ).fetchall()}  # fmt: skip
        if len(ids) >= self.LIMIT:  # one page can't prove a Flight is gone
            raise RuntimeError("too many Flights to list in one page")
        return ids

    def runs(self, flight_id):
        if flight_id not in self._runs:
            rows = self.con.execute(
                "SELECT run_id::VARCHAR, status::VARCHAR, epoch(started_at), epoch(ended_at) "
                f'FROM MD_LIST_FLIGHT_RUNS(flight_id := ?::UUID, "limit" := {RUNS_LISTED})',
                [flight_id],
            ).fetchall()
            self._runs[flight_id] = [
                dict(run_id=r[0], status=r[1], started_s=r[2], ended_s=r[3]) for r in rows
            ]
        return self._runs[flight_id]


# --- evaluation ----------------------------------------------------------------------------


def read_alerts(con, database):
    """(read_at epoch seconds, {alert_key: alert}) in one clock: the server's."""
    read_at = con.execute("SELECT epoch(current_timestamp)").fetchone()[0]
    cur = con.execute(
        "SELECT alert_key, rule, severity, source_id, source_label, table_name, message, action, "
        f"epoch(since), value, threshold, run_id FROM {quote(database)}.main.alerts"
    )
    names = ["alert_key", "rule", "severity", "source_id", "source_label", "table_name", "message",
             "action", "since_s", "value", "threshold", "run_id"]  # fmt: skip
    return read_at, {r[0]: dict(zip(names, r)) for r in cur.fetchall()}


def open_episodes(con, database):
    cur = con.execute(
        "SELECT alert_key, episode, rule, severity, source_id, table_name, message, action, "
        "epoch(first_seen_at), absent_count, epoch(first_absent_at), flapping, "
        "coalesce(notified, true), source_label "
        f"FROM {quote(database)}.main.alert_state WHERE resolved_at IS NULL"
    )
    names = ["alert_key", "episode", "rule", "severity", "source_id", "table_name", "message",
             "action", "first_seen_s", "absent_count", "first_absent_s", "flapping", "notified",
             "source_label"]  # fmt: skip
    return {r[0]: dict(zip(names, r)) for r in cur.fetchall()}


def muted(con, database, source, rule):
    """Is `rule` disabled or muted for `source` now (the view's precedence)? Then a vanished
    alert closes silently instead of reading as resolved."""
    row = con.execute(
        f"""SELECT coalesce(max(CASE WHEN rule = ? AND source_id = ? THEN NOT enabled END),
                            max(CASE WHEN rule = ? AND source_id = '*' THEN NOT enabled END), false)
                   OR coalesce(max(muted_until) > current_timestamp, false)
            FROM {quote(database)}.main.alert_settings
            WHERE source_id IN (?, '*') AND rule IN (?, '*')""",
        [rule, source, rule, source, rule],
    ).fetchone()
    return bool(row and row[0])


class atomic:
    """One transaction: a key's state change and its outbox rows commit together, so a run
    killed in between leaves neither (the next run redoes both)."""

    def __init__(self, con):
        self.con = con

    def __enter__(self):
        self.con.execute("BEGIN TRANSACTION")

    def __exit__(self, kind, exc, tb):
        if kind is None:
            self.con.execute("COMMIT")
        else:
            try:
                self.con.execute("ROLLBACK")
            except Exception:
                pass
        return False


def deleted(con, database, source):
    """Is `source` being deleted, or gone (no row left anywhere the view reads)? Its alerts
    then close without a resolve: the source didn't recover, it went away."""
    if source == "*":
        return False
    q = quote(database)
    row = con.execute(
        f"""SELECT NOT ({not_deleted(database)})
                   OR coalesce((SELECT lifecycle = 'deleting_or_deleted' FROM {q}.main.ingest_status
                             WHERE source_id = ?), false)
                   OR NOT (EXISTS (SELECT 1 FROM {q}.main.ingest_status WHERE source_id = ?)
                           OR EXISTS (SELECT 1 FROM {q}.main.apply_status WHERE source_id = ?)
                           OR EXISTS (SELECT 1 FROM {q}.main.flights WHERE source_id = ?))""",
        [source, source, source, source, source],
    ).fetchone()
    return bool(row and row[0])


def evaluate(con, settings, now_s=None):
    """Diff the view against the open episodes; write state and queue outbox messages, one
    transaction per key. Returns (read_at, counts)."""
    db = settings.database
    q = quote(db)
    read_at, alerts = read_alerts(con, db)
    now_s = read_at if now_s is None else now_s
    con.execute(
        f"UPDATE {q}.main.notifier_status SET last_read_at = to_timestamp(?) WHERE id = 'notifier'",
        [read_at],
    )
    episodes = open_episodes(con, db)
    counts = dict(opened=0, escalated=0, resolved=0, closed=0)
    for key, a in alerts.items():
        e = episodes.get(key)
        with atomic(con):
            if e is None:
                _open(con, settings, a, now_s, counts)
            else:
                _still_open(con, settings, a, e, now_s, counts)
    for key, e in episodes.items():
        if key not in alerts:
            with atomic(con):
                _absent(con, settings, e, now_s, counts)
    con.execute(
        f"INSERT OR REPLACE INTO {q}.main.alerts_heartbeat (id, evaluated_at, alerts_version, page, notify, digest) "
        "VALUES ('alerts', to_timestamp(?), ?, ?, ?, ?)",
        [read_at, alert_view.VERSION] + [sum(a["severity"] == s for a in alerts.values()) for s in (alert_rules.PAGE, alert_rules.NOTIFY, alert_rules.DIGEST)],
    )  # fmt: skip
    con.execute(
        f"DELETE FROM {q}.main.alert_state WHERE resolved_at < current_timestamp - INTERVAL {STATE_DAYS} DAY"
    )
    con.execute(f"DELETE FROM {q}.main.alert_outbox WHERE status IN ('sent', 'undelivered', 'skipped') AND created_at < current_timestamp - INTERVAL {STATE_DAYS} DAY")  # fmt: skip
    return read_at, counts


def _open(con, settings, a, now_s, counts):
    q = quote(settings.database)
    key = a["alert_key"]
    episode = 1 + con.execute(f"SELECT coalesce(max(episode), 0) FROM {q}.main.alert_state WHERE alert_key = ?", [key]).fetchone()[0]  # fmt: skip
    # Episodes of this key opened within the window, this one excluded: more than
    # FLAP_REOPENS of them (this one is the 4th reopening or later) is flapping.
    reopens = con.execute(
        f"SELECT count(*) FROM {q}.main.alert_state WHERE alert_key = ? AND first_seen_at > to_timestamp(?)",
        [key, now_s - FLAP_WINDOW_S],
    ).fetchone()[0]
    flapping = reopens >= FLAP_REOPENS
    # No channels: nothing is queued and the episode stays un-notified, so a channel added
    # later sends it (_still_open).
    sendable = a["severity"] != alert_rules.DIGEST and bool(settings.routes)
    # A page always goes out; a flapping notify says so once (its first flapping episode),
    # then waits for an hour of being continuously open (_still_open).
    send = sendable and (
        not flapping or a["severity"] == alert_rules.PAGE or reopens == FLAP_REOPENS
    )
    inserted = con.execute(
        f"INSERT INTO {q}.main.alert_state (alert_key, episode, rule, severity, source_id, table_name, "
        "message, action, first_seen_at, last_seen_at, absent_count, flapping, notified, source_label) "
        "SELECT ?, ?, ?, ?, ?, ?, ?, ?, to_timestamp(?), to_timestamp(?), 0, ?, ?, ? "
        f"WHERE {not_deleted(settings.database)}",
        [key, episode, a["rule"], a["severity"], a["source_id"], a["table_name"], a["message"],
         a["action"], now_s, now_s, flapping, send, a.get("source_label"), a["source_id"]],
    ).fetchone()[0]  # fmt: skip
    if not inserted:  # tombstoned since the view was read: nothing for a deleted source
        return
    counts["opened"] += 1
    if send:
        queue(con, settings, a, episode, "open", flapping=flapping)


def _still_open(con, settings, a, e, now_s, counts):
    q = quote(settings.database)
    up = RANK[a["severity"]] < RANK[e["severity"]]
    live = bool(settings.routes)
    # Un-notified: held while flapping (sent after an hour open), or opened with no channels
    # (sent once a channel is routed).
    late = (
        live
        and not e["notified"]
        and a["severity"] != alert_rules.DIGEST
        and (not e["flapping"] or now_s - e["first_seen_s"] >= FLAP_QUIET_S)
    )
    con.execute(
        f"UPDATE {q}.main.alert_state SET last_seen_at = to_timestamp(?), absent_count = 0, first_absent_at = NULL, "
        "message = ?, action = ?, source_label = ?, severity = CASE WHEN ? THEN ? ELSE severity END, "
        "notified = notified OR ? WHERE alert_key = ? AND episode = ?",
        [now_s, a["message"], a["action"], a.get("source_label"), up, a["severity"],
         (up and live) or late, a["alert_key"], e["episode"]],
    )  # fmt: skip
    if up and e["notified"]:
        counts["escalated"] += 1
        queue(con, settings, a, e["episode"], "escalate", flapping=e["flapping"])
    elif (up and live) or late:
        # held (flapping, or no channel until now), now escalated, open for an hour or routed:
        # its open message, once
        queue(con, settings, a, e["episode"], "open")


def _absent(con, settings, e, now_s, counts):
    q = quote(settings.database)
    absent = (e["absent_count"] or 0) + 1
    first_absent = e["first_absent_s"] if e["first_absent_s"] is not None else now_s
    if absent < RESOLVE_ABSENT_RUNS or now_s - first_absent < RESOLVE_ABSENT_S:
        con.execute(
            f"UPDATE {q}.main.alert_state SET absent_count = ?, first_absent_at = to_timestamp(?) WHERE alert_key = ? AND episode = ?",
            [absent, first_absent, e["alert_key"], e["episode"]],
        )  # fmt: skip
        return
    gone = deleted(con, settings.database, e["source_id"])
    quiet = gone or muted(con, settings.database, e["source_id"], e["rule"])
    con.execute(
        f"UPDATE {q}.main.alert_state SET resolved_at = to_timestamp(?), resolution = ?, absent_count = ? "
        "WHERE alert_key = ? AND episode = ?",
        [now_s, "deleted" if gone else "muted" if quiet else "resolved", absent, e["alert_key"], e["episode"]],
    )  # fmt: skip
    if quiet:
        counts["closed"] += 1
        return
    counts["resolved"] += 1
    if e["notified"]:  # never a resolve for an alert whose open wasn't sent
        queue(con, settings, e, e["episode"], "resolve", opened_s=e["first_seen_s"], now_s=now_s)


# --- messages ------------------------------------------------------------------------------


def duration(seconds):
    s = max(0, int(seconds))
    if s < 60:
        return f"{s} s"
    if s < 3600:
        return f"{round(s / 60)} min"
    if s < 172800:
        h, m = divmod(s // 60, 60)
        return f"{h} h" + (f" {m} min" if m else "")
    d, h = divmod(s // 3600, 24)
    return f"{d} d" + (f" {h} h" if h else "")


def utc(seconds):
    return datetime.datetime.fromtimestamp(seconds, datetime.timezone.utc).strftime("%H:%M UTC")


def compose(settings, a, event, *, flapping=False, opened_s=None, now_s=None):
    """(subject, body) of one message. 'ids' detail sends no labels, tables or texts."""
    names = settings.detail == "names"
    who = (a.get("source_label") or a["source_id"]) if names else a["source_id"]
    if event == "resolve":
        what = a["message"] if names else a["rule"]
        took = f" (open {duration(now_s - opened_s)})" if opened_s and now_s else ""
        subject = f"✅ RESOLVED · {who} · {what}{took}"
        body = subject
    else:
        head = SEVERITY_ICON[a["severity"]] + (" (escalated)" if event == "escalate" else "")
        what = (
            a["message"]
            if names
            else f"{a['rule']}" + (" on a table" if a.get("table_name") else "")
        )
        subject = f"{head} · {who} · {what}" + (" (flapping)" if flapping else "")
        lines = [subject]
        if a.get("since_s"):
            lines.append(f"Since {utc(a['since_s'])}.")
        if names and a.get("action"):
            lines.append(f"Next: {a['action']}.")
        if flapping and a["severity"] != alert_rules.PAGE:
            lines.append(
                "It keeps coming back: further messages for it are held for an hour of quiet."
            )
        body = "\n".join(lines)
    if settings.dive_url:
        body += f"\nDive: {settings.dive_url}"
    return subject, body


def public_key(settings, key):
    """The alert key as sent: with 'ids' detail a stable hash, since keys embed table names
    and pin owners (held|src|<table>|..., expiry|src|<owner>)."""
    if settings.detail == "names":
        return key
    return "k-" + hashlib.sha256(key.encode()).hexdigest()[:20]


def queue(con, settings, a, episode, event, **kw):
    """One outbox row per channel routed for the alert's severity."""
    subject, body = compose(settings, a, event, **kw)
    payload = dict(event=event, alert_key=public_key(settings, a["alert_key"]), episode=episode, rule=a["rule"],
                   severity=a["severity"], source_id=a["source_id"],
                   table=a.get("table_name") if settings.detail == "names" else None,
                   message=a.get("message") if settings.detail == "names" else None,
                   action=a.get("action") if settings.detail == "names" else None,
                   since=a.get("since_s"), value=a.get("value"), threshold=a.get("threshold"),
                   run_id=a.get("run_id"), dive_url=settings.dive_url or None)  # fmt: skip
    for channel, severities in settings.routes.items():
        if a["severity"] in severities:
            con.execute(
                f"INSERT INTO {quote(settings.database)}.main.alert_outbox (id, alert_key, episode, event, channel, "
                "severity, subject, body, payload, status, attempts, next_attempt_at, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', 0, current_timestamp, current_timestamp)",
                [uuid.uuid4().hex, a["alert_key"], episode, event, channel, a["severity"], subject, body, json.dumps(payload)],
            )  # fmt: skip


def digest(con, settings, now_s):
    """The daily digest, once a UTC day at the configured hour: the digest-tier alerts and
    the last 24 h of opened and resolved alerts. Returns True when queued."""
    q = quote(settings.database)
    day = datetime.datetime.fromtimestamp(now_s, datetime.timezone.utc)
    if day.hour < settings.digest_hour:
        return False
    sent = con.execute(
        f"SELECT last_digest_day::VARCHAR FROM {q}.main.notifier_status WHERE id = 'notifier'"
    ).fetchone()
    if sent and sent[0] == day.date().isoformat():
        return False
    names = settings.detail == "names"
    active = con.execute(
        f"SELECT severity, coalesce(source_label, source_id), source_id, rule, message FROM {q}.main.alerts ORDER BY severity, source_id"
    ).fetchall()
    # The header counts problems: an event rule's alerts (alert_rules.EVENT_RULES) aren't counted.
    events = sorted(alert_rules.EVENT_RULES)
    opened = con.execute(
        f"SELECT count(*) FILTER (WHERE first_seen_at > current_timestamp - INTERVAL 1 DAY), "
        f"count(*) FILTER (WHERE resolved_at > current_timestamp - INTERVAL 1 DAY AND resolution = 'resolved') FROM {q}.main.alert_state "
        f"WHERE rule NOT IN ({', '.join('?' for _ in events)})",
        events,
    ).fetchone()
    lines = [f"Daily alert digest, {day.date().isoformat()}: {len(active)} active; last 24 h: {opened[0]} opened, {opened[1]} resolved."]  # fmt: skip
    for severity, label, source, rule, message in active:
        lines.append(f"- {severity} · {label if names else source} · {message if names else rule}")
    if settings.dive_url:
        lines.append(f"Dive: {settings.dive_url}")
    a = dict(alert_key=f"digest|{day.date().isoformat()}", rule="digest", severity=alert_rules.DIGEST,
             source_id="*", message=lines[0])  # fmt: skip
    for channel, severities in settings.routes.items():
        if alert_rules.DIGEST in severities:
            con.execute(
                f"INSERT INTO {q}.main.alert_outbox (id, alert_key, episode, event, channel, severity, subject, body, "
                "payload, status, attempts, next_attempt_at, created_at) VALUES (?, ?, 1, 'digest', ?, 'digest', ?, ?, ?, "
                "'pending', 0, current_timestamp, current_timestamp)",
                [uuid.uuid4().hex, a["alert_key"], channel, lines[0], "\n".join(lines),
                 json.dumps(dict(event="digest", alert_key=a["alert_key"], lines=lines))],
            )  # fmt: skip
    con.execute(
        f"UPDATE {q}.main.notifier_status SET last_digest_day = ?::DATE WHERE id = 'notifier'",
        [day.date().isoformat()],
    )
    return True


# --- delivery ------------------------------------------------------------------------------


def http_post(url, data, headers):
    request = urllib.request.Request(url, data=data, headers=headers, method="POST")
    with urllib.request.urlopen(request, timeout=HTTP_TIMEOUT_S) as response:  # noqa: S310 (owner-set URL)
        if not 200 <= response.status < 300:
            raise RuntimeError(f"HTTP {response.status}")


def http_get(url):
    with urllib.request.urlopen(url, timeout=HTTP_TIMEOUT_S) as response:  # noqa: S310
        response.read(0)


def send_email(settings, subject, body):
    message = EmailMessage()
    message["Subject"], message["From"], message["To"] = (
        subject,
        settings.email_from,
        ", ".join(settings.email_to),
    )
    message.set_content(body)
    context = ssl.create_default_context()
    if settings.smtp_port == 465:  # implicit TLS
        connection = smtplib.SMTP_SSL(
            settings.smtp_host, 465, timeout=HTTP_TIMEOUT_S, context=context
        )
    else:
        connection = smtplib.SMTP(settings.smtp_host, settings.smtp_port, timeout=HTTP_TIMEOUT_S)
    with connection as smtp:
        if settings.smtp_port != 465:
            smtp.starttls(context=context)
        if settings.secrets["SMTP_USER"]:
            smtp.login(settings.secrets["SMTP_USER"], settings.secrets["SMTP_PASSWORD"])
        smtp.send_message(message)


class Transport:
    """The channels' network calls; tests replace it."""

    def __init__(self, settings):
        self.s = settings

    def send(self, channel, subject, body, payload):
        s = self.s.secrets
        if channel == "slack":
            http_post(
                s["SLACK_WEBHOOK_URL"],
                json.dumps(dict(text=body)).encode(),
                {"Content-Type": "application/json"},
            )
        elif channel == "webhook":
            data = json.dumps(payload, sort_keys=True).encode()
            headers = {"Content-Type": "application/json"}
            if s["WEBHOOK_SIGNING_KEY"]:
                sig = hmac.new(s["WEBHOOK_SIGNING_KEY"].encode(), data, hashlib.sha256).hexdigest()
                headers["X-CDC-Signature"] = f"sha256={sig}"
            http_post(s["WEBHOOK_URL"], data, headers)
        elif channel == "pagerduty":
            http_post("https://events.pagerduty.com/v2/enqueue", json.dumps(pagerduty_event(s["PAGERDUTY_ROUTING_KEY"], subject, payload)).encode(),
                      {"Content-Type": "application/json"})  # fmt: skip
        elif channel == "email":
            send_email(self.s, subject, body)
        else:
            raise ValueError(channel)

    def ping(self):
        if self.s.secrets["HEARTBEAT_URL"]:
            http_get(self.s.secrets["HEARTBEAT_URL"])


def pagerduty_event(routing_key, subject, payload):
    dedup = f"{payload['alert_key']}#{payload.get('episode', 1)}"
    if payload["event"] == "resolve":
        return dict(routing_key=routing_key, event_action="resolve", dedup_key=dedup)
    severity = {alert_rules.PAGE: "critical", alert_rules.NOTIFY: "warning"}.get(
        payload.get("severity"), "info"
    )
    return dict(routing_key=routing_key, event_action="trigger", dedup_key=dedup,
                payload=dict(summary=subject[:1024], source=payload.get("source_id") or "cdc-flight",
                             severity=severity, custom_details=payload))  # fmt: skip


def deliver(con, settings, transport, now_s, budget_s=60):
    """Send the due outbox rows; a failure retries with backoff (1, 2, 4... runs' worth,
    capped at RETRY_CAP_S) and turns undelivered after UNDELIVERED_S. A failing channel never
    blocks another. Returns (sent, failed)."""
    q = quote(settings.database)
    # A channel no longer routed: its waiting messages are skipped, never given up on (which
    # would raise notifier_failing for a channel nobody sends to).
    routed = sorted(settings.routes) or [""]
    con.execute(
        f"UPDATE {q}.main.alert_outbox SET status = 'skipped' WHERE status IN ('pending', 'retry', 'sending') "
        f"AND channel NOT IN ({', '.join('?' for _ in routed)})",
        routed,
    )
    # Past UNDELIVERED_S, a message is given up on before any send: also one whose send kills
    # the run every time (it stays 'sending' and would otherwise retry forever).
    con.execute(
        f"UPDATE {q}.main.alert_outbox SET status = 'undelivered', gave_up_at = current_timestamp "
        "WHERE status IN ('pending', 'retry', 'sending') AND created_at < current_timestamp - to_seconds(?)",
        [UNDELIVERED_S],
    )
    rows = con.execute(
        f"SELECT id, channel, subject, body, payload, attempts, epoch(created_at) FROM {q}.main.alert_outbox "
        # 'sending' too: a run killed mid-send left it; the lease means no other run is
        # sending it now, and its next_attempt_at (set with 'sending') says when it's due
        "WHERE status IN ('pending', 'retry', 'sending') AND next_attempt_at <= current_timestamp "
        "ORDER BY created_at"
    ).fetchall()
    sent = failed = 0
    start = time.monotonic()
    down = set()
    for oid, channel, subject, body, payload, attempts, created_s in rows:
        if channel not in settings.routes:
            con.execute(f"UPDATE {q}.main.alert_outbox SET status = 'skipped' WHERE id = ?", [oid])
            continue
        if channel in down or time.monotonic() - start > budget_s:
            continue  # this run gave up on the channel; the next run retries
        backoff = min(RETRY_CAP_S, 300 * 2**attempts) - RETRY_EARLY_S
        con.execute(
            f"UPDATE {q}.main.alert_outbox SET status = 'sending', attempts = attempts + 1, "
            "next_attempt_at = current_timestamp + to_seconds(?) WHERE id = ?",
            [backoff, oid],
        )
        try:
            transport.send(channel, subject, body, json.loads(payload))
        except Exception as exc:
            failed += 1
            down.add(channel)
            give_up = now_s - created_s > UNDELIVERED_S
            con.execute(
                f"UPDATE {q}.main.alert_outbox SET status = ?, last_error = ?, "
                "next_attempt_at = current_timestamp + to_seconds(?), "
                "gave_up_at = CASE WHEN ? THEN current_timestamp END WHERE id = ?",
                ["undelivered" if give_up else "retry", type(exc).__name__, backoff, give_up, oid],
            )
            continue
        sent += 1
        con.execute(f"UPDATE {q}.main.alert_outbox SET status = 'sent', sent_at = current_timestamp, last_error = NULL WHERE id = ?", [oid])  # fmt: skip
    return sent, failed


# --- a run ---------------------------------------------------------------------------------


def step(node, state, **fields):
    """A Flight Explainer progress line (src/cdc_flight/deploy/charts/notify.mmd)."""
    extra = "".join(f" {k}={v}" for k, v in fields.items())
    print(f"@flight-run {node} {state}{extra}", flush=True)


def run(con, settings, transport, lister=None, now_s=None):
    """One notifier run on an attached cdc_ops: schema, lease, observations, evaluate,
    digest, deliver, heartbeat, the kick handoff. Returns the result dict."""
    db = settings.database
    q = quote(db)
    run_id = os.environ.get("MOTHERDUCK_FLIGHT_RUN_ID") or uuid.uuid4().hex
    step("schema", "running")
    try:
        view = ensure_schema(con, db)
        step("schema", "ok")
        take_lease(con, db, run_id)
    except Exception as exc:
        # Busy, or a concurrent first run's DDL or seed row conflicting with ours: either
        # way another notifier is running; leave it the kick.
        if not (isinstance(exc, Busy) or conflict(exc)):
            raise
        step("lease", "skipped")
        step("kick", "running")
        try:
            record_kick(con, db)
        except Exception:
            pass
        step("kick", "ok")
        return dict(status="busy")
    step("lease", "ok")
    result = dict(status="done", view=view)
    try:
        step("observe", "running")
        try:
            result["observations"] = observe(con, db, lister)
            step("observe", "ok", rows=result["observations"])
        except Exception as exc:  # never blocks the alerts themselves
            result["observations"] = f"failed:{type(exc).__name__}"
            step("observe", "failed", error=type(exc).__name__)
            observe(con, db, None)
        step("evaluate", "running")
        passes = 0
        while True:
            read_at, counts = evaluate(con, settings, now_s=now_s)
            for k, v in counts.items():
                result[k] = result.get(k, 0) + v
            pending = con.execute(f"SELECT epoch(pending_kick_at) FROM {q}.main.notifier_status WHERE id = 'notifier'").fetchone()[0]  # fmt: skip
            if pending is not None:
                # Clear only the kick we saw, so a newer one isn't lost.
                con.execute(f"UPDATE {q}.main.notifier_status SET pending_kick_at = NULL WHERE id = 'notifier' AND epoch(pending_kick_at) = ?", [pending])  # fmt: skip
            if pending is None or pending <= read_at or passes >= 1:
                break
            passes += 1
        step("evaluate", "ok", rows=result["opened"])
        step("digest", "running")
        result["digest"] = digest(con, settings, now_s if now_s is not None else read_at)
        step("digest", "ok" if result["digest"] else "skipped")
        step("deliver", "running")
        result["sent"], result["failed"] = deliver(
            con, settings, transport, now_s if now_s is not None else read_at
        )
        if not settings.routes:
            result["channels"] = NO_CHANNELS
            step("deliver", "skipped")
        else:
            step("deliver", "failed" if result["failed"] else "ok", rows=result["sent"])
        step("heartbeat", "running")
        try:
            transport.ping()
            result["heartbeat_ping"] = "ok" if settings.secrets["HEARTBEAT_URL"] else "unset"
            step("heartbeat", "ok")
        except Exception as exc:
            result["heartbeat_ping"] = f"failed:{type(exc).__name__}"
            step("heartbeat", "failed", error=type(exc).__name__)
    finally:
        release(con, db, run_id, json.dumps(result))
    return result


def main(environ=None):
    settings = Settings(environ)
    import duckdb

    con = duckdb.connect(f"md:{settings.database}?attach_mode=single")
    result = run(con, settings, Transport(settings), MotherDuckFlights(con))
    try:
        con.execute(f"CREATE SNAPSHOT OF {quote(settings.database)}")
    except Exception:  # best effort: share readers see it at their next refresh
        pass
    print(json.dumps(dict(notifier=result)), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

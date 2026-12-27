"""The `alerts` view (docs/alerting.md): one row per active alert, computed when it's read
from the cdc_ops tables. Rendered from alert_rules; created by the notifier and by its
deploy, never by a status report.

- Every table is named unqualified: the view must resolve inside the share it's read
  through, under whatever alias the reader attached it (tested over a share: the alias
  differs, so a database-qualified name would break for readers).
- Stateless: `since` is derived from the stored rows; the notifier keeps its own state.
- A rule's threshold is the source's alert_settings row, else the '*' row, else the default
  (alert_rules.RULES). A disabled or muted rule has no row. Deleted sources have none.
- A rule belonging to one source database type (alert_rules.RULE_KIND) is evaluated only for
  sources of that type: cdc_ops.sources.source_kind, NULL (no row, or a source from before the
  column) read as alert_rules.DEFAULT_KIND.
- Two rules share a key when one escalates the other (mirror_behind → mirror_behind_page,
  new_epoch → recovery_stuck); only the more severe row is returned.
No runtime imports: the notifier's single-file build inlines this module."""

import re

from cdc_flight import alert_rules, ops_schema

VIEW = "alerts"
# Bumped whenever the view's SQL changes: the notifier replaces the view only when its own
# version is newer than the stored one, so a rolled-back notifier never downgrades it.
# 2: a source in deleted_sources (delete-source's tombstone) has no alerts.
# 3: a rule of another source database type (alert_rules.RULE_KIND) isn't evaluated for a source.
# 4: wal_time_to_loss(_page), replica_feedback_off, and ingest_absent's time to the WAL limit.
# 5: WAL positions read exactly (HUGEINT), S1's text with no double space when the slot report
#    lacks its name, and the recovery rules' next step naming the Dive's resync action.
# 6: schema_followed (cdc_ops.schema_changes).
# 7: a recovery alerts from the epoch Flight's audit row, before ingest reports the new epoch;
#    backfill_failed for a run that raised (no generation_id on its row).
# 9: the backfill queue (cdc_ops.backfill_requests): backfill_blocked, backfill_not_progressing,
#    backfill_queue_stuck; a queued table no longer raises table_held; a failed first copy's
#    next step is "Start first copy".
# 8: the recovery rules' next step names "Resync next queued table", which rebuilds one.
# 10: the recovery rules name the action by its new label, "Resync tables that need it".
# 11: a rebuild blocked for no free replication slot or walsender says so.
# 12: the backfill queue's rows of a source that doesn't use the queue are ignored;
#     copy_too_long's fix says which tables "Start from log" takes.
# 13: a blocked keyless table names the missing key; backfill_queue_stuck points at an
#     unreachable source, and says it counts the rebuilds due for a try.
VERSION = 13
# alert_observations rows (the notifier's own checks) count while this fresh.
OBSERVATION_FRESH_MIN = 15
SEVERITY_RANK = {alert_rules.PAGE: 1, alert_rules.NOTIFY: 2, alert_rules.DIGEST: 3}
# schema_followed: a followed schema change is listed for this long after it, so each daily
# digest carries the changes since the one before.
SCHEMA_FOLLOWED_HOURS = 24
# The audit actions that begin a new epoch, and the statuses of a real run that did (or had).
EPOCH_ACTIONS = ("recover-slot", "skip-to-lsn")
EPOCH_BEGUN = ("done", "already")
# Generation states still being built (the Dive's ACTIVE_GENERATION).
ACTIVE_GENERATION = ("snapshotting", "catching_up")


def _q(text):
    return "NULL" if text is None else "'" + str(text).replace("'", "''") + "'"


def _values(rows):
    return ",\n    ".join("(" + ", ".join(_q(v) if not isinstance(v, (int, float)) or isinstance(v, bool) else repr(float(v)) for v in row) + ")" for row in rows)  # fmt: skip


def dur(seconds):
    """SQL: a duration in seconds as '42 s', '52 min', '3 h 10 min' or '2 d 4 h'."""
    s = f"greatest(({seconds}), 0)"
    return (
        f"CASE WHEN ({seconds}) IS NULL THEN 'unknown' "
        f"WHEN {s} < 60 THEN round({s})::BIGINT || ' s' "
        f"WHEN {s} < 3600 THEN round({s} / 60)::BIGINT || ' min' "
        f"WHEN {s} < 172800 THEN floor({s} / 3600)::BIGINT || ' h' || CASE WHEN floor(({s} % 3600) / 60) > 0 "
        f"THEN ' ' || floor(({s} % 3600) / 60)::BIGINT || ' min' ELSE '' END "
        f"ELSE floor({s} / 86400)::BIGINT || ' d' || CASE WHEN floor(({s} % 86400) / 3600) > 0 "
        f"THEN ' ' || floor(({s} % 86400) / 3600)::BIGINT || ' h' ELSE '' END END"
    )


def items(column):
    return f"unnest(from_json(coalesce({column}, '[]'), '[\"json\"]'))"


# The slot-loss texts (approved owner texts; an alert message has no final period).
NO_LIMIT = "No WAL limit is set, so a stalled slot keeps WAL until it fills the disk"
LOSS_ACTION = "check that ingest is running and keeping up"
FEEDBACK_OFF = (
    "hot_standby_feedback is off on the read replica. Without it the primary can remove catalog "
    "rows the replication slot needs, and the slot is lost"
)
# new_epoch's and recovery_stuck's next step.
RECOVERY_ACTION = (
    'follow the recovery in the operations Dive; its "Resync tables that need it" action rebuilds '
    "the next one, or with the rebuild queue queues them all, "
    "except insert-only ones"
)
FEEDBACK_ACTION = (
    "turn hot_standby_feedback back on in the read replica's parameter group (it applies without "
    "a reboot)"
)
# The WAL generation rate's window: its peak hour over this many days (ingest_runs keeps about
# as long, so it's the whole history).
PEAK_DAYS = 7


def in_hours(seconds):
    """SQL: 'in about <N> hours' (rounded down), 'in about 1 hour', or 'in less than an hour'."""
    return (
        f"CASE WHEN ({seconds}) < 3600 THEN 'in less than an hour' "
        f"WHEN ({seconds}) < 7200 THEN 'in about 1 hour' "
        f"ELSE 'in about ' || floor(({seconds}) / 3600)::BIGINT || ' hours' END"
    )


def utc_minute(epoch_s):
    """SQL: an epoch as '<YYYY-MM-DD HH:MM> UTC'."""
    return f"strftime(to_timestamp({epoch_s}) AT TIME ZONE 'UTC', '%Y-%m-%d %H:%M') || ' UTC'"


def sql():
    """The view's SELECT (no CREATE): every column, every rule."""
    rules = _values(
        (
            rule,
            sev,
            SEVERITY_RANK[sev],
            -1.0 if default is None else default,
            alert_rules.RULE_KIND.get(rule),
        )
        for rule, (sev, default, _) in alert_rules.RULES.items()
    )
    hold_next = _values(sorted(alert_rules.HOLD_NEXT.items()))
    health = _values(
        (flight, status, h)
        for flight, statuses in sorted(alert_rules.STATUS_HEALTH.items())
        for status, h in sorted(statuses.items())
    )
    active = ", ".join(_q(s) for s in ACTIVE_GENERATION)
    queue_reason = _values(
        (code, what, fix) for code, (what, fix) in sorted(alert_rules.QUEUE_REASONS.items())
    )
    unknown_what, unknown_fix = map(_q, alert_rules.QUEUE_REASON_UNKNOWN)
    # What re-queues a blocked table: "Resync" is refused for one that has no replica yet.
    ask_resync = _q('use the table\'s "Resync" action')
    ask_first = _q('ask the agent to run "Start first copy"')
    epoch_actions = ", ".join(_q(a) for a in EPOCH_ACTIONS)
    epoch_begun = ", ".join(_q(s) for s in EPOCH_BEGUN)
    now = "epoch(current_timestamp)"
    fresh = f"current_timestamp - INTERVAL {OBSERVATION_FRESH_MIN} MINUTE"
    return f"""
WITH meta AS (SELECT {VERSION} AS alerts_version  -- install() reads the version from here
), rules(rule, severity, rank, default_threshold, kind) AS (VALUES
    {rules}
), hold_next(code, next_step) AS (VALUES
    {hold_next}
), health(flight, status, health) AS (VALUES
    {health}
), deleted AS (
    SELECT source_id FROM ingest_status WHERE lifecycle = 'deleting_or_deleted'
    UNION SELECT source_id FROM deleted_sources
), srcs AS (
    SELECT source_id FROM ingest_status UNION SELECT source_id FROM apply_status
    UNION SELECT source_id FROM flights WHERE source_id <> '*'
    UNION SELECT source_id FROM compaction_status
    UNION SELECT '*'  -- the notifier's own alerts (notifier_failing) belong to no source
), cfg AS (
    SELECT s.source_id, r.rule, r.severity, r.rank,
           coalesce(o.threshold, d.threshold, nullif(r.default_threshold, -1)) AS threshold,
           coalesce(o.enabled, d.enabled, true)
             AND coalesce(greatest(o.muted_until, d.muted_until, oa.muted_until, da.muted_until)
                          <= current_timestamp, true) AS active
    FROM srcs s CROSS JOIN rules r
    LEFT JOIN sources k ON k.source_id = s.source_id
    LEFT JOIN alert_settings o ON o.source_id = s.source_id AND o.rule = r.rule
    LEFT JOIN alert_settings d ON d.source_id = '*' AND d.rule = r.rule
    LEFT JOIN alert_settings oa ON oa.source_id = s.source_id AND oa.rule = '*'
    LEFT JOIN alert_settings da ON da.source_id = '*' AND da.rule = '*'
    -- a type's own rule only for its sources (alert_rules.RULE_KIND); NULL source_kind: the default
    WHERE r.kind IS NULL OR r.kind = coalesce(k.source_kind, {_q(alert_rules.DEFAULT_KIND)})
), ing AS (
    SELECT source_id, epoch, run_id, status_as_of, last_success_as_of / 1e6 AS ok_s,
           last_failure_at, last_failure_run_id, last_failure_step, last_failure_error,
           slots, slots_as_of, standby
    FROM ingest_status
), audited AS (
    SELECT source_id, written_at, TRY_CAST(TRY_CAST(result AS JSON) ->> 'epoch' AS INTEGER) AS ep
    FROM audit
    WHERE action IN ({epoch_actions}) AND NOT dry_run
      AND (TRY_CAST(result AS JSON) ->> 'status') IN ({epoch_begun})
), audit_epoch AS (
    -- A row is stale once ingest has since read a lower epoch (a store rebuilt under the same
    -- source id; delete-source keeps audit). as_of is the run's lease read, so a run that read
    -- the old epoch before the recovery and reported after it doesn't count.
    SELECT source_id, ep, epoch(min(written_at)) AS at_s FROM audited a
    WHERE ep IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM ingest_runs r WHERE r.source_id = a.source_id AND r.epoch < a.ep
          AND r.as_of > epoch_us(a.written_at))
    GROUP BY source_id, ep
    QUALIFY row_number() OVER (PARTITION BY source_id ORDER BY ep DESC) = 1
), src_epoch AS (
    -- The source's epoch: ingest's last report, or the recovery the epoch Flight audited since
    -- (ingest reports it on its next run). Not for slot_lost or walgrow: their rows are ingest's.
    SELECT i.source_id, greatest(i.epoch, a.ep) AS epoch,
           CASE WHEN a.ep >= coalesce(i.epoch, a.ep) THEN a.at_s END AS audited_s
    FROM ing i LEFT JOIN audit_epoch a USING (source_id)
), cur_slot AS (
    SELECT source_id, slots_as_of, i FROM (
        SELECT source_id, slots_as_of, {items("slots")} AS i FROM ingest_status)
    WHERE (i ->> 'is_current')::BOOLEAN
), fl AS (
    SELECT source_id, schedule, interval_s, epoch(coalesce(schedule_since, written_at)) AS deployed_s
    FROM flights WHERE command = 'ingest' AND source_id <> '*'
), cadence AS (
    SELECT source_id, count(*) AS runs, quantile_cont(gap, 0.75) AS gap_s FROM (
        SELECT source_id, as_of / 1e6 - lag(as_of / 1e6) OVER (PARTITION BY source_id ORDER BY as_of) AS gap,
               row_number() OVER (PARTITION BY source_id ORDER BY as_of DESC) AS k
        FROM ingest_runs WHERE as_of IS NOT NULL)
    WHERE k <= 20 GROUP BY source_id
), ival AS (
    -- schedule 'none': unscheduled (no absence rule); NULL or no deploy row: unknown, inferred
    SELECT s.source_id, fl.schedule, fl.deployed_s,
           coalesce(fl.interval_s, CASE WHEN c.runs >= 5 THEN c.gap_s END, 600) AS interval_s
    FROM srcs s LEFT JOIN fl USING (source_id) LEFT JOIN cadence c USING (source_id)
), runpos AS (
    -- Each run's WAL position and retained bytes. A column an older ingest never wrote (wal_lsn,
    -- standby, epoch) is read through to_json, so its absence reads as NULL, never an error. A
    -- read replica's position was read at standby.observed_ts, not at written_at.
    SELECT r.source_id,
           TRY_CAST(to_json(r) ->> 'epoch' AS INTEGER) AS ep,
           coalesce(epoch(TRY_CAST(TRY_CAST(to_json(r) ->> 'standby' AS JSON) ->> 'observed_ts' AS TIMESTAMPTZ)),
                    epoch(r.written_at)) AS t,
           TRY_CAST(to_json(r) ->> 'wal_lsn' AS HUGEINT) AS lsn,
           r.retained_bytes AS rb
    FROM ingest_runs r WHERE r.written_at IS NOT NULL
), walpair AS (
    -- Consecutive runs of one epoch. A pair whose position or time didn't move forward (a
    -- failover, a replaced replica, the receive-to-replay fallback) is a gap, not a rate.
    SELECT source_id, t, lsn - lag(lsn) OVER w AS db, t - lag(t) OVER w AS dt
    FROM runpos WHERE lsn IS NOT NULL
    WINDOW w AS (PARTITION BY source_id, ep ORDER BY t)
), walrate AS (
    -- The WAL generation rate's peak hour over the last {PEAK_DAYS} days: per UTC hour, the bytes
    -- over the seconds of the pairs ending in it. A pair spanning an ingest outage only lowers
    -- its hour's rate, never raises the peak. A read replica's step from its replay position to
    -- its receive position (ops_ingest.wal_lsn's fallback ending) can raise an hour's rate once:
    -- pessimistic (an earlier time to the limit), never optimistic.
    SELECT source_id, max(rate) AS peak FROM (
        SELECT source_id, floor(t / 3600) AS h, sum(db)::DOUBLE / sum(dt) AS rate
        FROM walpair WHERE db > 0 AND dt > 0 AND t >= {now} - {PEAK_DAYS} * 86400
        GROUP BY source_id, h)
    GROUP BY source_id
), walgrow AS (
    -- Retained WAL growing while ingest runs (it lags): the slope over the current epoch's runs
    -- of the last hour, with the newest run above the oldest (a sawtooth doesn't count).
    SELECT p.source_id, regr_slope(p.rb, p.t) AS slope, count(*) AS n,
           arg_max(p.rb, p.t) AS rb_new, arg_min(p.rb, p.t) AS rb_old
    FROM runpos p JOIN ing g ON g.source_id = p.source_id AND p.ep IS NOT DISTINCT FROM g.epoch
    WHERE p.rb IS NOT NULL AND p.t >= {now} - 3600
    GROUP BY p.source_id
), newest_apply AS (
    SELECT source_id, arg_max(run_id, written_at) AS run_id
    FROM apply_runs WHERE table_name IS NULL GROUP BY source_id
), apply_cur AS (
    -- apply_status is upserted, never deleted: current rows are those at or after the newest
    -- full snapshot (the rows the newest apply run wrote); no run row yet: all
    SELECT a.* FROM apply_status a LEFT JOIN newest_apply n USING (source_id)
    WHERE n.run_id IS NULL OR a.as_of >= (
        SELECT max(b.as_of) FROM apply_status b WHERE b.source_id = a.source_id AND b.run_id = n.run_id)
), counted AS (
    SELECT * FROM apply_cur
    WHERE coalesce(hold_code, '') NOT IN ('removed', 'unmanaged') AND state <> 'removed'
), recovery AS (
    SELECT c.source_id, i.epoch, count(*) AS behind, least((
        SELECT min(epoch(r.written_at)) FROM ingest_runs r
        WHERE r.source_id = c.source_id AND r.epoch = i.epoch), i.audited_s) AS since_s
    FROM counted c JOIN src_epoch i USING (source_id)
    WHERE c.epoch < i.epoch GROUP BY c.source_id, i.epoch, i.audited_s
), behind AS (
    SELECT source_id, table_name,
           {now} - epoch(applied_through_commit_ts) AS lag_s
    FROM apply_cur
    WHERE state = 'live' AND applied_through_commit_ts IS NOT NULL
      AND applied_through_epoch = epoch AND applied_through_lsn = applied_lsn
), registry AS (
    SELECT source_id, (i ->> 'table') AS table_name, (i ->> 'reason') AS code, (i ->> 'detail') AS detail,
           TRY_CAST(i ->> 'held_since' AS TIMESTAMPTZ) AS held_since
    FROM (SELECT source_id, {items("holds")} AS i FROM ingest_status)
    WHERE (i ->> 'reason') NOT IN ('key_change_pending', 'removed', 'unmanaged')
), held AS (
    -- needs_action and needs_resync tables, and registry holds (ingest's list wins); paused,
    -- not-started, removed and unmanaged tables are left out, and so are tables queued in a
    -- recovery (new_epoch covers them)
    SELECT coalesce(r.source_id, a.source_id) AS source_id,
           coalesce(r.table_name, a.table_name) AS table_name,
           CASE WHEN r.code IS NOT NULL THEN 'registry' ELSE a.state END AS kind,
           coalesce(r.code, a.hold_code) AS code, coalesce(r.detail, a.detail) AS detail,
           coalesce(r.held_since, a.held_since) AS held_since, a.generation_id,
           coalesce(a.epoch < i.epoch, false) AS behind_epoch
    FROM (SELECT * FROM apply_cur WHERE state IN ('needs_action', 'needs_resync')) a
    FULL JOIN registry r ON r.source_id = a.source_id AND r.table_name = a.table_name
    LEFT JOIN src_epoch i ON i.source_id = coalesce(r.source_id, a.source_id)
    WHERE NOT coalesce(r.code IS NULL AND a.state = 'needs_resync' AND a.epoch < i.epoch, false)
), run_streak AS (
    SELECT 'ingest' AS flight, source_id, run_id, status, written_at FROM ingest_runs WHERE status <> 'busy'
    UNION ALL
    SELECT 'apply', source_id, run_id, status, written_at FROM apply_runs
    WHERE table_name IS NULL AND status <> 'busy'
), streak AS (
    SELECT r.flight, r.source_id, count(*) AS n,
           bool_and(coalesce(h.health, 'unknown') = 'failed') AS all_failed,
           min(epoch(r.written_at)) AS since_s, arg_max(r.run_id, r.written_at) AS newest_run
    FROM (SELECT *, row_number() OVER (PARTITION BY flight, source_id ORDER BY written_at DESC) AS k
          FROM run_streak) r
    LEFT JOIN health h USING (flight, status)
    JOIN cfg c ON c.source_id = r.source_id AND c.rule = r.flight || '_failing'
    WHERE r.k <= c.threshold
    GROUP BY r.flight, r.source_id, c.threshold HAVING count(*) = c.threshold
), unreachable AS (
    -- sources whose newest ingest run failed with a source connection error
    SELECT i.source_id FROM ingest_status i
    JOIN (SELECT source_id, arg_max(status, written_at) AS status FROM ingest_runs
          WHERE status <> 'busy' GROUP BY source_id) r ON r.source_id = i.source_id
    WHERE r.status = 'failed' AND i.last_failure_error = 'OperationalError'
), queue_reason(code, what, fix) AS (VALUES
    {queue_reason}
), requests AS (
    -- the source's queued rebuilds, live ones first per table (core.ops.ops_queue's copy)
    -- Not of a source whose newest apply run says it doesn't use the queue (a rollback: an
    -- earlier release records nothing and leaves the rows as they were).
    SELECT * FROM backfill_requests
    WHERE state IN ('queued', 'running', 'retry_wait', 'cancelling', 'blocked')
      AND source_id NOT IN (
          SELECT source_id FROM apply_runs WHERE table_name IS NULL AND source_id IS NOT NULL
            AND (rebuild_queue IS NOT NULL OR status <> 'failed')
          GROUP BY source_id HAVING NOT arg_max(coalesce(rebuild_queue, false), written_at)
      )
), blocked_shown AS (
    -- blocked rebuilds that backfill_blocked reports (not muted or disabled): only those stand
    -- in for another alert about the table
    SELECT q.source_id, q.table_name FROM requests q
    JOIN cfg c ON c.source_id = q.source_id AND c.rule = 'backfill_blocked' AND c.active
    WHERE q.state = 'blocked'
), no_replica AS (
    -- tables that never had a copy: no published generation and no applied state
    SELECT DISTINCT source_id, table_name FROM backfill_status g
    WHERE NOT EXISTS (SELECT 1 FROM backfill_status p WHERE p.source_id = g.source_id
                      AND p.table_name = g.table_name AND p.state IN ('published', 'replaced'))
      AND NOT EXISTS (SELECT 1 FROM apply_cur a WHERE a.source_id = g.source_id
                      AND a.table_name = g.table_name AND a.state <> 'not_started')
), gen AS (
    SELECT * FROM backfill_status
    QUALIFY row_number() OVER (PARTITION BY source_id, table_name ORDER BY created_at DESC) = 1
), gen_run AS (
    -- A run that raised has no generation_id (the run never got a result): a failed one counts
    -- for the table's latest generation when written after it was created. Not FenceLost: that
    -- run lost its lease to another, which carries on.
    SELECT source_id, generation_id, run_id, status, error, step, written_at FROM (
        SELECT source_id, generation_id, run_id, status, error, step, written_at
        FROM backfill_runs WHERE generation_id IS NOT NULL
        UNION ALL
        SELECT r.source_id, g.generation_id, r.run_id, r.status, r.error, r.step, r.written_at
        FROM backfill_runs r JOIN gen g ON g.source_id = r.source_id AND g.table_name = r.table_name
        WHERE r.generation_id IS NULL AND r.status = 'failed'
          AND r.error IS DISTINCT FROM 'FenceLost' AND r.written_at > g.created_at)
    QUALIFY row_number() OVER (PARTITION BY source_id, generation_id ORDER BY written_at DESC) = 1
), std AS (
    SELECT source_id, standby,
           TRY_CAST(standby ->> 'observed_ts' AS TIMESTAMPTZ) AS observed,
           TRY_CAST(standby ->> 'heartbeat_ts' AS TIMESTAMPTZ) AS beat,
           TRY_CAST(standby ->> 'last_replay_commit_ts' AS TIMESTAMPTZ) AS replayed,
           TRY_CAST(standby ->> 'heartbeat_interval_s' AS DOUBLE) AS interval_s
    FROM ingest_status WHERE standby IS NOT NULL
), std_runs AS (
    SELECT source_id, status, epoch(written_at) AS t, standby AS r,
           TRY_CAST(standby ->> 'upstream_contact_ts' AS TIMESTAMPTZ) AS contact
    FROM ingest_runs WHERE source_id IN (SELECT source_id FROM std)
    QUALIFY row_number() OVER (PARTITION BY source_id ORDER BY written_at DESC) <= 3
), hb_job AS (
    -- the Dive's "heartbeat job not running" (docs/dive.md, Read replica sources)
    SELECT source_id, min(t) AS since_s,
           count(*) = 3 AND bool_and(status = 'capped' AND r IS NOT NULL)
             AND bool_and(coalesce(r ->> 'heartbeat_marker', '') <> '')
             AND count(DISTINCT (r ->> 'heartbeat_marker')) = 1
             AND NOT coalesce(count(DISTINCT (r ->> 'replay_lsn')) = 1
                              AND arg_max(TRY_CAST(r ->> 'replay_lag_bytes' AS BIGINT), t) > 0, false) AS stuck,
           bool_and(r ->> 'receiver_status' = 'streaming' AND contact IS NOT NULL)
             AND arg_max(contact, t) > arg_min(contact, t) AS sure
    FROM std_runs GROUP BY source_id
), pins AS (
    SELECT source_id, (i ->> 'kind') AS kind, TRY_CAST(i ->> 'relation_id' AS UINTEGER) AS relation_id,
           (i ->> 'owner') AS owner, TRY_CAST(i ->> 'expires_at_us' AS BIGINT) / 1e6 AS expires_s
    FROM (SELECT source_id, {items("pins")} AS i FROM compaction_status)
), log_days AS (
    SELECT source_id, TRY_CAST(i ->> 'day' AS DATE) AS day, TRY_CAST(i ->> 'bytes' AS BIGINT) AS bytes
    FROM (SELECT source_id, {items("days")} AS i FROM compaction_status)
), obs AS (
    SELECT * FROM alert_observations WHERE observed_at >= {fresh}
    QUALIFY row_number() OVER (PARTITION BY alert_key ORDER BY observed_at DESC) = 1
), raw AS (
    -- page ------------------------------------------------------------------------------
    SELECT 'ingest_absent' AS rule, i.source_id, NULL AS table_name,
           'ingest_absent|' || i.source_id AS alert_key,
           CASE WHEN u.alert_key IS NOT NULL
                THEN 'Ingest runs succeed but don''t report to cdc_ops: no successful ingest reported for '
                     || {dur(f"{now} - b.base_s")}
                ELSE CASE WHEN g.ok_s IS NULL THEN 'No successful ingest reported since the deploy, '
                          ELSE 'No successful ingest reported for ' END
                     || {dur(f"{now} - b.base_s")} || ' (usually every ' || {dur("i.interval_s")} || ')'
                     -- the time to the WAL limit (S2), at the last run's headroom and the peak rate
                     || CASE WHEN cs.source_id IS NULL OR coalesce(cs.i ->> 'wal_status', '') IN ('lost', 'missing')
                             THEN ''
                             WHEN z.safe IS NULL THEN '. ' || {_q(NO_LIMIT)}
                             WHEN w.peak IS NULL THEN ''
                             WHEN z.loss_at > {now}
                             THEN '. At the peak WAL rate of the last {PEAK_DAYS} days, the slot would reach its WAL limit '
                                  || {in_hours(f"z.loss_at - {now}")} || ' (' || {utc_minute("z.loss_at")} || ')'
                             ELSE '. At the peak WAL rate of the last {PEAK_DAYS} days, the slot may already have reached '
                                  || 'its WAL limit (at about ' || {utc_minute("z.loss_at")} || ')' END
                END AS message,
           CASE WHEN u.alert_key IS NOT NULL THEN 'check the ingest Flight''s run log for the status report'
                ELSE 'open the ingest Flight''s run log' END AS action,
           b.base_s + c.threshold * i.interval_s AS since_s, {now} - b.base_s AS value,
           c.threshold * i.interval_s AS threshold, g.status_as_of / 1e6 AS observed_s,
           g.last_failure_run_id AS run_id,
           json_object('interval_s', i.interval_s, 'last_failure_error', g.last_failure_error,
                       'last_failure_step', g.last_failure_step) AS details
    FROM ival i
    JOIN cfg c ON c.source_id = i.source_id AND c.rule = 'ingest_absent'
    LEFT JOIN ing g ON g.source_id = i.source_id
    LEFT JOIN obs u ON u.alert_key = 'ingest_unreported|' || i.source_id
    LEFT JOIN cur_slot cs ON cs.source_id = i.source_id
    LEFT JOIN walrate w ON w.source_id = i.source_id
    CROSS JOIN LATERAL (SELECT TRY_CAST(cs.i ->> 'safe_wal_size' AS DOUBLE) AS safe,
                               cs.slots_as_of / 1e6 + TRY_CAST(cs.i ->> 'safe_wal_size' AS DOUBLE)
                                 / nullif(w.peak, 0) AS loss_at) z
    CROSS JOIN LATERAL (SELECT CASE
        -- a known schedule counts from the deploy too (a newly enabled ingest isn't late)
        WHEN i.schedule IS NOT NULL THEN greatest(g.ok_s, i.deployed_s)
        ELSE g.ok_s END AS base_s) b
    WHERE i.schedule IS DISTINCT FROM 'none' AND b.base_s IS NOT NULL
      AND {now} - b.base_s > c.threshold * i.interval_s
    UNION ALL
    SELECT 'wal_retained', s.source_id, NULL, 'wal|' || s.source_id,
           CASE WHEN (s.i ->> 'wal_status') = 'unreserved'
                THEN 'The slot''s WAL is past max_slot_wal_keep_size (unreserved): it will be invalidated'
                ELSE 'Retained WAL is ' || round(100 * f.frac)::BIGINT || ' % of the slot''s limit ('
                     || format_bytes(f.rb) || ')' END,
           'let ingest catch up (check its runs), or raise max_slot_wal_keep_size',
           (SELECT min(epoch(r.written_at)) FROM ingest_runs r
            WHERE r.source_id = s.source_id AND r.written_at > coalesce((
                SELECT max(x.written_at) FROM ingest_runs x WHERE x.source_id = s.source_id
                  AND x.retained_bytes / nullif(x.retained_bytes + f.safe, 0) <= c.threshold), '-infinity')),
           f.frac, c.threshold, s.slots_as_of / 1e6, NULL,
           json_object('retained_bytes', f.rb, 'safe_wal_size', f.safe, 'wal_status', (s.i ->> 'wal_status'))
    FROM cur_slot s
    CROSS JOIN LATERAL (SELECT TRY_CAST((s.i ->> 'retained_bytes') AS BIGINT) AS rb,
                               TRY_CAST((s.i ->> 'safe_wal_size') AS BIGINT) AS safe) v
    CROSS JOIN LATERAL (SELECT v.rb AS rb, v.safe AS safe,
                               v.rb / nullif(v.rb + v.safe, 0) AS frac) f
    JOIN cfg c ON c.source_id = s.source_id AND c.rule = 'wal_retained'
    WHERE (s.i ->> 'wal_status') = 'unreserved' OR f.frac > c.threshold
    UNION ALL
    SELECT 'wal_retained_bytes', s.source_id, NULL, 'wal|' || s.source_id,
           'Retained WAL is ' || format_bytes(v.rb) || ' and the source sets no WAL limit (disk is the limit)',
           'let ingest catch up (check its runs); set max_slot_wal_keep_size',
           NULL, v.rb / 1073741824, c.threshold, s.slots_as_of / 1e6, NULL,
           json_object('retained_bytes', v.rb)
    FROM cur_slot s
    CROSS JOIN LATERAL (SELECT TRY_CAST((s.i ->> 'retained_bytes') AS BIGINT) AS rb) v
    JOIN cfg c ON c.source_id = s.source_id AND c.rule = 'wal_retained_bytes'
    WHERE (s.i ->> 'safe_wal_size') IS NULL AND coalesce((s.i ->> 'wal_status'), '') NOT IN ('lost', 'missing')
      AND v.rb > c.threshold * 1073741824
    UNION ALL
    -- wal_time_to_loss(_page): retained WAL growing while ingest runs; the time until the last
    -- run's headroom runs out at that growth (the time since the run is negligible while it runs)
    SELECT c.rule, s.source_id, NULL, 'loss|' || s.source_id,
           'At the current WAL rate, the replication slot' || coalesce(' ' || (s.i ->> 'name'), '') || ' reaches its WAL limit '
             || {in_hours("x.ttl_s")} || ' (' || {utc_minute(f"{now} + x.ttl_s")} || '). Then it''s lost, and every '
             || 'table needs a rebuild',
           {_q(LOSS_ACTION)}, NULL, x.ttl_s / 3600, c.threshold, s.slots_as_of / 1e6, NULL,
           json_object('slot', s.i ->> 'name', 'safe_wal_size', f.safe, 'growth_bytes_per_s', w.slope, 'runs', w.n)
    FROM cur_slot s JOIN walgrow w ON w.source_id = s.source_id
    CROSS JOIN LATERAL (SELECT TRY_CAST((s.i ->> 'safe_wal_size') AS DOUBLE) AS safe) f
    CROSS JOIN LATERAL (SELECT f.safe / w.slope AS ttl_s) x
    JOIN cfg c ON c.source_id = s.source_id AND c.rule IN ('wal_time_to_loss', 'wal_time_to_loss_page')
    WHERE f.safe IS NOT NULL AND coalesce((s.i ->> 'wal_status'), '') NOT IN ('lost', 'missing')
      AND w.n >= 4 AND w.slope > 0 AND w.rb_new > w.rb_old AND x.ttl_s < c.threshold * 3600
    UNION ALL
    SELECT 'slot_lost', s.source_id, NULL, 'slot|' || s.source_id || '|' || coalesce(g.epoch::VARCHAR, ''),
           CASE WHEN (s.i ->> 'unusable') = 'true'
                THEN 'The replication slot can''t decode (a PostgreSQL race at its creation)'
                WHEN (s.i ->> 'invalidated_by_conflict') IS NOT NULL
                THEN 'The slot was invalidated by a recovery conflict (' || ((s.i ->> 'invalidated_by_conflict')) || ')'
                ELSE 'The slot is ' || ((s.i ->> 'wal_status')) || ': replication has stopped' END,
           CASE WHEN (s.i ->> 'unusable') = 'true'
                THEN 'use the "Recover slot" action, then resync every table'
                ELSE 'use the "Recover slot" action' END,
           s.slots_as_of / 1e6, NULL, NULL, s.slots_as_of / 1e6,
           g.run_id, json_object('slot', (s.i ->> 'name'), 'wal_status', (s.i ->> 'wal_status'))
    FROM cur_slot s JOIN ing g USING (source_id)
    WHERE (s.i ->> 'wal_status') IN ('lost', 'missing') OR (s.i ->> 'invalidated_by_conflict') IS NOT NULL
      OR (s.i ->> 'unusable') = 'true'
    UNION ALL
    SELECT c.rule, b.source_id, arg_max(b.table_name, b.lag_s), 'behind|' || b.source_id,
           arg_max(b.table_name, b.lag_s) || ' is ' || {dur("max(b.lag_s)")} || ' behind the source'
             || CASE WHEN count(*) > 1 THEN ' (' || count(*) || ' tables over ' || {dur("c.threshold * 60")} || ')'
                     ELSE '' END,
           'check the apply Flight''s runs; the times are the source''s clock against MotherDuck''s',
           {now} - max(b.lag_s) + c.threshold * 60, max(b.lag_s), c.threshold * 60, NULL, NULL,
           json_object('tables', count(*))
    FROM behind b JOIN cfg c ON c.source_id = b.source_id AND c.rule IN ('mirror_behind', 'mirror_behind_page')
    WHERE b.lag_s > c.threshold * 60
    GROUP BY c.rule, b.source_id, c.threshold
    UNION ALL
    SELECT c.rule, r.source_id, NULL, 'epoch|' || r.source_id || '|' || r.epoch,
           CASE WHEN c.rule = 'recovery_stuck'
                THEN 'A recovery (epoch ' || r.epoch || ') is still incomplete after ' || {dur(f"{now} - r.since_s")}
                     || ': ' || r.behind || ' tables not rebuilt'
                ELSE 'A recovery started (epoch ' || r.epoch || '): ' || r.behind || ' tables to rebuild' END,
           {_q(RECOVERY_ACTION)},
           CASE WHEN c.rule = 'recovery_stuck' THEN r.since_s + c.threshold * 3600 ELSE r.since_s END,
           r.behind, c.threshold, NULL, NULL, json_object('epoch', r.epoch, 'tables_behind', r.behind)
    FROM recovery r JOIN cfg c ON c.source_id = r.source_id AND c.rule IN ('new_epoch', 'recovery_stuck')
    WHERE c.rule = 'new_epoch' OR (r.since_s IS NOT NULL AND {now} - r.since_s > c.threshold * 3600)
    -- notify ----------------------------------------------------------------------------
    UNION ALL
    SELECT s.flight || '_failing', s.source_id, NULL, s.flight || '_fail|' || s.source_id,
           'The last ' || s.n || ' ' || s.flight || ' runs failed',
           'open the ' || s.flight || ' Flight''s run log', s.since_s, s.n, s.n, NULL, s.newest_run,
           json_object('runs', s.n)
    FROM streak s WHERE s.all_failed
    UNION ALL
    SELECT c.rule, h.source_id, h.table_name,
           'held|' || h.source_id || '|' || h.table_name || '|' || coalesce(h.generation_id, ''),
           h.table_name || CASE h.kind WHEN 'needs_action' THEN ' needs action'
                                       WHEN 'needs_resync' THEN ' needs a resync'
                                       ELSE ' is held by the source' END
             || coalesce(': ' || h.code, '') || coalesce(' (' || left(h.detail, 200) || ')', ''),
           CASE WHEN h.behind_epoch AND h.kind = 'needs_action'
                -- held at an older epoch: its unit predates the recovery, so retrying is moot
                THEN 'the "Resync" action (the table is behind the source''s new epoch)'
                ELSE coalesce(n.next_step, 'see the table in the Dive') END,
           epoch(h.held_since) + c.threshold * 60, {now} - epoch(h.held_since), c.threshold * 60,
           NULL, NULL, json_object('kind', h.kind, 'hold_code', h.code)
    FROM held h
    JOIN cfg c ON c.source_id = h.source_id
      AND c.rule = CASE WHEN h.kind = 'needs_action' THEN 'table_needs_action' ELSE 'table_held' END
    LEFT JOIN hold_next n ON n.code = h.code
    WHERE (h.held_since IS NULL OR {now} - epoch(h.held_since) >= c.threshold * 60)
      -- its rebuild is waiting its turn or running: that can take hours
      -- (a hold by the source stays: a rebuild can't run under it, and it has its own next step)
      AND NOT (h.kind <> 'registry' AND EXISTS (SELECT 1 FROM requests q
               WHERE q.source_id = h.source_id AND q.table_name = h.table_name AND q.state <> 'blocked'))
      -- backfill_blocked says why the rebuild stopped (apply's own stop stays)
      AND NOT (h.kind = 'needs_resync' AND EXISTS (SELECT 1 FROM blocked_shown b
               WHERE b.source_id = h.source_id AND b.table_name = h.table_name))
    UNION ALL
    SELECT 'backfill_failed', g.source_id, g.table_name, 'bf_fail|' || g.source_id || '|' || g.generation_id,
           'The backfill of ' || g.table_name || ' failed' || coalesce(': ' || r.error, '')
             || coalesce(' at ' || r.step, ''),
           -- "Resync" is refused while the generation is active: that one is resumed
           CASE WHEN g.state = 'failed' AND EXISTS (SELECT 1 FROM requests q
                     WHERE q.source_id = g.source_id AND q.table_name = g.table_name
                     AND q.state IN ('queued', 'retry_wait'))
                THEN 'it is queued to run again; open the backfill Flight''s run log'
                WHEN g.state = 'failed' AND EXISTS (SELECT 1 FROM no_replica x
                     WHERE x.source_id = g.source_id AND x.table_name = g.table_name)
                THEN 'open the backfill Flight''s run log; then ' || {ask_first}
                WHEN g.state = 'failed'
                THEN 'open the backfill Flight''s run log; the "Resync" action starts it again'
                ELSE 'open the backfill Flight''s run log and fix the cause; then run the backfill Flight with '
                     || 'CDC_BACKFILL_TABLE=' || g.table_name
                     || ' and CDC_BACKFILL_START=0, which resumes this backfill' END,
           epoch(r.written_at), NULL, NULL, NULL, r.run_id, json_object('generation_id', g.generation_id)
    FROM gen g JOIN gen_run r USING (source_id, generation_id)
    WHERE r.status = 'failed' AND g.state IN ({active}, 'failed')
      -- not for a table no longer managed (the Dive's own rule)
      AND NOT EXISTS (SELECT 1 FROM apply_cur a WHERE a.source_id = g.source_id
                      AND a.table_name = g.table_name AND (a.state = 'removed'
                      OR coalesce(a.hold_code, '') IN ('removed', 'unmanaged')))
      AND NOT EXISTS (SELECT 1 FROM (SELECT source_id, (i ->> 'table') AS t, (i ->> 'reason') AS reason
                      FROM (SELECT source_id, {items("holds")} AS i FROM ingest_status)) h
                      WHERE h.source_id = g.source_id AND h.t = g.table_name
                      AND h.reason IN ('removed', 'unmanaged'))
      AND NOT EXISTS (SELECT 1 FROM blocked_shown b WHERE b.source_id = g.source_id
                      AND b.table_name = g.table_name)
    UNION ALL
    SELECT 'backfill_stalled', g.source_id, g.table_name, 'bf_stall|' || g.source_id || '|' || g.generation_id,
           'The backfill of ' || g.table_name || ' made no progress for ' || {dur(f"{now} - epoch(g.updated_at)")},
           'open the backfill Flight''s run log', epoch(g.updated_at) + c.threshold * 60,
           {now} - epoch(g.updated_at), c.threshold * 60, NULL, NULL,
           json_object('generation_id', g.generation_id, 'state', g.state, 'chunks', g.chunks,
                       'chunks_total', g.chunks_total)
    FROM gen g JOIN cfg c ON c.source_id = g.source_id AND c.rule = 'backfill_stalled'
    WHERE g.state IN ({active}) AND {now} - epoch(g.updated_at) > c.threshold * 60
      AND NOT EXISTS (SELECT 1 FROM requests q WHERE q.source_id = g.source_id
                      AND q.table_name = g.table_name AND q.state = 'retry_wait')
    UNION ALL
    SELECT 'backfill_blocked', q.source_id, q.table_name, 'bq_blocked|' || q.source_id || '|' || q.request_id,
           'The rebuild of ' || q.table_name || ' is blocked: ' || coalesce(w.what, {unknown_what}),
           coalesce(CASE WHEN w.code IS NULL THEN {unknown_fix} ELSE nullif(w.fix, '') END || '; then ', '')
             || CASE WHEN q.kind = 'first_copy' THEN {ask_first} ELSE {ask_resync} END,
           epoch(q.updated_at), NULL, NULL, NULL, NULL,
           json_object('request_id', q.request_id, 'reason_code', q.reason_code)
    FROM requests q LEFT JOIN queue_reason w ON w.code = q.reason_code
    WHERE q.state = 'blocked'
    UNION ALL
    SELECT 'backfill_not_progressing', q.source_id, q.table_name,
           'bq_slow|' || q.source_id || '|' || q.request_id,
           'The rebuild of ' || q.table_name || ' made no progress for '
             || {dur(f"{now} - epoch(q.progressed_at)")},
           'open the backfill Flight''s run log' || CASE WHEN q.state = 'cancelling' THEN ''
             ELSE '; the "Cancel queued rebuilds" action stops it' END,
           epoch(q.progressed_at) + c.threshold * 60, {now} - epoch(q.progressed_at), c.threshold * 60,
           NULL, NULL, json_object('request_id', q.request_id, 'state', q.state)
    FROM requests q JOIN cfg c ON c.source_id = q.source_id AND c.rule = 'backfill_not_progressing'
    WHERE q.state IN ('running', 'retry_wait', 'cancelling')
      AND {now} - epoch(q.progressed_at) > c.threshold * 60
    UNION ALL
    -- eligible for the threshold (a back-off that isn't due yet doesn't count) while nothing of
    -- the source's queue moved
    SELECT 'backfill_queue_stuck', q.source_id, NULL, 'bq_stuck|' || q.source_id,
           count(*) || ' rebuild(s) due for a try have waited for ' || {dur(f"{now} - min(q.eligible_s)")}
             || ' and none has moved',
           CASE WHEN bool_or(u.source_id IS NOT NULL)
                THEN 'the ingest Flight''s last run couldn''t connect to the source, or lost its '
                     || 'connection: check that the source database is reachable'
                ELSE 'check that the apply Flight is running, then open the backfill Flight''s runs' END,
           min(q.eligible_s) + c.threshold * 60, {now} - min(q.eligible_s), c.threshold * 60, NULL, NULL,
           json_object('waiting', count(*))
    FROM (SELECT source_id, epoch(greatest(asked_at, coalesce(not_before, asked_at))) AS eligible_s
          FROM requests WHERE state IN ('queued', 'retry_wait')) q
    JOIN cfg c ON c.source_id = q.source_id AND c.rule = 'backfill_queue_stuck'
    LEFT JOIN unreachable u ON u.source_id = q.source_id
    WHERE {now} - q.eligible_s > c.threshold * 60
      -- a running rebuild holds the others up, however long it takes (progressed_at moves only
      -- when a run takes, renews or retries it); a dead one is backfill_not_progressing's
      AND NOT EXISTS (SELECT 1 FROM requests r WHERE r.source_id = q.source_id AND r.state = 'running')
      AND NOT EXISTS (SELECT 1 FROM backfill_requests m WHERE m.source_id = q.source_id
                      AND ({now} - epoch(m.progressed_at) <= c.threshold * 60
                           OR (m.state = 'complete' AND {now} - epoch(m.updated_at) <= c.threshold * 60)))
    GROUP BY q.source_id, c.threshold
    UNION ALL
    SELECT 'replica_heartbeat', s.source_id, NULL, 'hb|' || s.source_id,
           CASE WHEN j.stuck AND j.sure THEN 'The read replica''s heartbeat job isn''t running (the last 3 runs saw the same marker)'
                WHEN j.stuck THEN 'The read replica''s heartbeat hasn''t moved in 3 runs: the job stopped, or the replica isn''t receiving'
                WHEN s.beat IS NULL THEN 'The read replica''s heartbeat is missing'
                ELSE 'The read replica''s heartbeat is ' || {dur("epoch(s.observed) - epoch(s.beat)")}
                     || ' old: stale, or the primary is unreachable' END,
           'check the heartbeat job on the primary (read-replica.md, The heartbeat job)',
           CASE WHEN j.stuck THEN j.since_s ELSE epoch(s.beat) + c.threshold * s.interval_s END,
           epoch(s.observed) - epoch(s.beat), c.threshold * s.interval_s, epoch(s.observed), NULL,
           json_object('heartbeat_interval_s', s.interval_s)
    FROM std s LEFT JOIN hb_job j USING (source_id)
    JOIN cfg c ON c.source_id = s.source_id AND c.rule = 'replica_heartbeat'
    WHERE coalesce(j.stuck, false) OR s.beat IS NULL
       OR epoch(s.observed) - epoch(s.beat) > c.threshold * s.interval_s
    UNION ALL
    SELECT 'replica_lag', s.source_id, NULL, 'replag|' || s.source_id,
           'The read replica is ' || {dur("epoch(s.observed) - epoch(s.replayed)")} || ' behind its primary (approximate: two clocks)',
           'check the read replica''s replay (paused, or a recovery conflict)',
           epoch(s.replayed) + c.threshold * 60, epoch(s.observed) - epoch(s.replayed), c.threshold * 60,
           epoch(s.observed), NULL, json_object('replay_lag_bytes', TRY_CAST((s.standby ->> 'replay_lag_bytes') AS BIGINT))
    FROM std s JOIN cfg c ON c.source_id = s.source_id AND c.rule = 'replica_lag'
    JOIN cfg h ON h.source_id = s.source_id AND h.rule = 'replica_heartbeat'
    LEFT JOIN hb_job j ON j.source_id = s.source_id
    WHERE epoch(s.observed) - epoch(s.replayed) > c.threshold * 60
      AND s.beat IS NOT NULL AND epoch(s.observed) - epoch(s.beat) <= coalesce(h.threshold, 3) * s.interval_s
      AND NOT coalesce(j.stuck, false)
    UNION ALL
    SELECT 'replica_feedback_off', s.source_id, NULL, 'feedback|' || s.source_id,
           {_q(FEEDBACK_OFF)}, {_q(FEEDBACK_ACTION)}, epoch(s.observed), NULL, NULL, epoch(s.observed), NULL,
           json_object('hot_standby_feedback', s.standby ->> 'hot_standby_feedback')
    FROM std s JOIN cfg c ON c.source_id = s.source_id AND c.rule = 'replica_feedback_off'
    WHERE (s.standby ->> 'hot_standby_feedback') = 'off'
    UNION ALL
    SELECT 'paused_expiring', a.source_id, a.table_name, 'pause_exp|' || a.source_id || '|' || a.table_name,
           a.table_name || ' is paused and its retention expires in ' || {dur(f"p.expires_s - {now}")},
           'the "Resume" action, or the "Resync" action after it expires', p.expires_s - c.threshold * 3600,
           p.expires_s - {now}, c.threshold * 3600, NULL, NULL, json_object('expires_at', to_timestamp(p.expires_s))
    FROM apply_cur a JOIN pins p ON p.source_id = a.source_id AND p.kind = 'table' AND p.relation_id = a.relation_id
    JOIN cfg c ON c.source_id = a.source_id AND c.rule = 'paused_expiring'
    WHERE a.state = 'paused' AND p.expires_s - {now} < c.threshold * 3600
    UNION ALL
    -- the notifier's own checks: flight_missing, flight_stuck, notifier_failing
    SELECT o.rule, o.source_id, o.table_name, o.alert_key, o.message, o.action, epoch(o.since),
           NULL, NULL, epoch(o.observed_at), o.run_id, o.details
    FROM obs o WHERE o.rule IN ('flight_missing', 'flight_stuck', 'notifier_failing')
    -- digest ----------------------------------------------------------------------------
    UNION ALL
    SELECT 'compaction_problem', p.source_id, NULL, 'compaction|' || p.source_id,
           CASE WHEN coalesce(h.health, 'unknown') = 'failed' THEN 'Compaction failed' || coalesce(': ' || p.error, '')
                WHEN h.health = 'attention' THEN 'Compaction is held (a published table lost its pin)'
                ELSE 'No compaction run for ' || {dur(f"{now} - p.run_as_of / 1e6")} END,
           'open the compaction Flight''s run log', p.run_as_of / 1e6, NULL, c.threshold * 3600,
           p.run_as_of / 1e6, p.run_id, json_object('status', p.status)
    FROM compaction_status p LEFT JOIN health h ON h.flight = 'compaction' AND h.status = p.status
    JOIN cfg c ON c.source_id = p.source_id AND c.rule = 'compaction_problem'
    WHERE h.health IN ('failed', 'attention') OR {now} - p.run_as_of / 1e6 > c.threshold * 3600
    UNION ALL
    SELECT 'consumer_expiry', p.source_id, NULL, 'expiry|' || p.source_id || '|' || coalesce(p.owner, p.kind),
           'A retention pin (' || coalesce(p.owner, p.kind) || ') expires in ' || {dur(f"p.expires_s - {now}")},
           'see retention.md (consumer expiry)', p.expires_s - c.threshold * 3600, p.expires_s - {now},
           c.threshold * 3600, NULL, NULL, json_object('kind', p.kind, 'owner', p.owner)
    FROM pins p JOIN cfg c ON c.source_id = p.source_id AND c.rule = 'consumer_expiry'
    WHERE p.kind <> 'table' AND p.expires_s - {now} < c.threshold * 3600
    UNION ALL
    SELECT 'storage_budget', d.source_id, NULL, 'storage|' || d.source_id,
           'The change log uses ' || format_bytes(sum(d.bytes)::BIGINT) || ', ' || round(100 * sum(d.bytes) / (b.gb * 1073741824))::BIGINT
             || ' % of its storage budget', 'see retention.md (storage budget)', NULL,
           100 * sum(d.bytes) / (b.gb * 1073741824), c.threshold, NULL, NULL, json_object('budget_gb', b.gb)
    FROM log_days d
    JOIN (SELECT source_id, TRY_CAST(limits ->> 'storage_budget_gb' AS DOUBLE) AS gb FROM compaction_status) b USING (source_id)
    JOIN cfg c ON c.source_id = d.source_id AND c.rule = 'storage_budget'
    WHERE b.gb > 0 GROUP BY d.source_id, b.gb, c.threshold
    HAVING 100 * sum(d.bytes) / (b.gb * 1073741824) > c.threshold
    UNION ALL
    SELECT 'storage_growth', w.source_id, NULL, 'growth|' || w.source_id,
           'The change log grew ' || format_bytes(w.recent::BIGINT) || ' in the last 7 days, '
             || round(100 * (w.recent - w.prior) / w.prior)::BIGINT || ' % more than the 7 before',
           'see retention.md', NULL, 100 * (w.recent - w.prior) / w.prior, c.threshold, NULL, NULL,
           json_object('recent_bytes', w.recent, 'prior_bytes', w.prior)
    FROM (SELECT source_id,
                 sum(bytes) FILTER (WHERE day > current_date - 7) AS recent,
                 sum(bytes) FILTER (WHERE day <= current_date - 7 AND day > current_date - 14) AS prior
          FROM log_days GROUP BY source_id) w
    JOIN cfg c ON c.source_id = w.source_id AND c.rule = 'storage_growth'
    WHERE w.prior > 0 AND 100 * (w.recent - w.prior) / w.prior > c.threshold
    UNION ALL
    SELECT 'long_transaction', s.source_id, NULL, 'xact|' || s.source_id,
           'A source transaction has been open for ' || {dur("TRY_CAST((s.i ->> 'oldest_xact_age_s') AS DOUBLE)")}
             || ', holding the slot''s WAL', 'find it in pg_stat_activity on the source',
           s.slots_as_of / 1e6 - TRY_CAST((s.i ->> 'oldest_xact_age_s') AS DOUBLE),
           TRY_CAST((s.i ->> 'oldest_xact_age_s') AS DOUBLE), c.threshold * 60, s.slots_as_of / 1e6, NULL,
           json_object('restart_gap_bytes', TRY_CAST((s.i ->> 'restart_gap_bytes') AS BIGINT))
    FROM cur_slot s JOIN cfg c ON c.source_id = s.source_id AND c.rule = 'long_transaction'
    WHERE TRY_CAST((s.i ->> 'oldest_xact_age_s') AS DOUBLE) > c.threshold * 60
    UNION ALL
    -- one line per schema change a replica table followed (the table's History row's texts)
    SELECT 'schema_followed', x.source_id, x.table_name,
           'schema|' || x.source_id || '|' || x.table_name || '|' || x.code || '|'
             || coalesce(x.column_name, '') || '|' || coalesce(x.run_id, '') || '|' || epoch_us(x.written_at),
           'Table ''' || x.table_name || '''' || coalesce(', column ''' || x.column_name || '''', '')
             || ': ' || x.detail || '; ' || rtrim(x.effect, '.'),
           'see the table''s History in the operations Dive', epoch(x.written_at), NULL, NULL, epoch(x.written_at),
           x.run_id, json_object('code', x.code, 'column', x.column_name)
    FROM schema_changes x JOIN cfg c ON c.source_id = x.source_id AND c.rule = 'schema_followed'
    WHERE x.written_at > current_timestamp - INTERVAL {SCHEMA_FOLLOWED_HOURS} HOUR
)
SELECT r.alert_key, r.rule, c.severity, r.source_id, coalesce(l.label, r.source_id) AS source_label,
       r.table_name, r.message, r.action, to_timestamp(r.since_s) AS since, r.value::DOUBLE AS value,
       r.threshold::DOUBLE AS threshold, to_timestamp(r.observed_s) AS observed_at, r.run_id,
       r.details::VARCHAR AS details
FROM raw r
JOIN cfg c ON c.source_id = r.source_id AND c.rule = r.rule
LEFT JOIN sources l ON l.source_id = r.source_id
WHERE c.active AND r.source_id NOT IN (SELECT source_id FROM deleted)
QUALIFY row_number() OVER (PARTITION BY r.alert_key ORDER BY c.rank, r.rule) = 1
"""


def create_statement():
    return f"CREATE OR REPLACE VIEW {VIEW} AS {sql()}"


VERSION_IN_SQL = re.compile(r"SELECT (\d+) AS alerts_version")


def installed_version(con, database):
    """The stored view's version (from its own SQL, so it survives CREATE OR REPLACE and
    needs no COMMENT support), 0 for a view without one, None when absent."""
    row = con.execute(
        "SELECT sql FROM duckdb_views() WHERE database_name = ? AND schema_name = 'main' "
        "AND view_name = ?",
        [database, VIEW],
    ).fetchone()
    if row is None:
        return None
    found = VERSION_IN_SQL.search(row[0] or "")
    return int(found.group(1)) if found else 0


def bootstrap(con, database):
    """Every cdc_ops table and column the view reads, before it's created (DuckDB binds a
    view at CREATE): missing tables from the writers' shared DDL, and missing columns added
    to every table (additive only, as ops_init does). On an existing cdc_ops, a writer that
    hasn't run on this build yet would otherwise leave a column the view names missing."""
    have = {}
    for table, column in con.execute(
        "SELECT table_name, column_name FROM duckdb_columns() WHERE database_name = ? "
        "AND schema_name = 'main'",
        [database],
    ).fetchall():
        have.setdefault(table, set()).add(column)
    q = '"' + database.replace('"', '""') + '"'
    for table, ddl in ops_schema.TABLES_V2.items():
        if table not in have:
            con.execute(f"CREATE TABLE IF NOT EXISTS {q}.main.{table} ({ddl})")
            continue
        body = re.sub(r",PRIMARY KEY\([^)]*\)", "", ddl)
        for name, kind in (c.split(" ", 1) for c in body.split(",")):
            if name not in have[table]:
                con.execute(
                    f"ALTER TABLE {q}.main.{table} ADD COLUMN IF NOT EXISTS {name} {kind.split(' ')[0]}"
                )


def install(con, database):
    """Create or replace `database`.main.alerts when this build's VERSION is newer than the
    stored one; never downgrade. Bootstraps the tables first. Returns 'created',
    'replaced', 'current' or 'newer'. The body binds unqualified, so it's created with
    `database` as the current database, then the previous one is restored."""
    have = installed_version(con, database)
    if have is not None and have >= VERSION:
        return "current" if have == VERSION else "newer"
    bootstrap(con, database)
    before = con.execute("SELECT current_database()").fetchone()[0]
    quoted = '"' + database.replace('"', '""') + '"'
    con.execute(f"USE {quoted}")
    try:
        con.execute(create_statement())
    finally:
        con.execute('USE "' + before.replace('"', '""') + '"')
    return "created" if have is None else "replaced"

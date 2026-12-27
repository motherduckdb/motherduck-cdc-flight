# Alerting

> New in 0.2.0.

Alerting is two parts:
- **An `alerts` view in `cdc_ops`:** one row per active alert, with its severity, source,
  table, message and start time, for any monitoring tool to read.
- **A notifier Flight:** sends each new and each resolved alert once, to Slack, a webhook,
  PagerDuty or email.

## The `alerts` view

`cdc_ops.main.alerts` has one row per active alert, computed from the `cdc_ops` tables each
time it's read. Read it through the `cdc_ops` share like any table:

```sql
SELECT severity, source_label, table_name, message, action, since
FROM cdc_ops.main.alerts ORDER BY severity, since;
```

| Column | Meaning |
|---|---|
| `alert_key` | stable while the alert is active: the rule's key plus the source (and table, epoch or generation where they apply) |
| `rule`, `severity` | the rule and its severity (below) |
| `source_id`, `source_label` | the source, and its label when one is set |
| `table_name` | the table, for a table's alert; else NULL |
| `message`, `action` | what's wrong, and the next step (actions named by their Dive label) |
| `since` | when the alert became active, as far as the stored rows tell; NULL when they can't |
| `value`, `threshold` | the measured value against the threshold, in the rule's unit (seconds for times) |
| `observed_at` | when the data behind it was read, when that's known |
| `run_id` | the run behind it (a failed run, the last ingest run), when there is one |
| `details` | JSON with the rule's extra fields |

- **Created by the source deploy:** `scripts/deploy_flights.py --apply` installs or upgrades
  the view after it writes `cdc_ops.flights` (the summary's `alerts_view`). It first adds
  any table or column the view reads that's still missing (a writer that hasn't run on
  this build yet), additively. The view carries its version in its own SQL, and an older
  build never replaces a newer view.
- **Times compare two clocks.** "Behind the source" is MotherDuck's time minus the source's
  commit time, so it's approximate, and right only while the source commits a heartbeat.
- **One row per key:** a rule that escalates keeps its key. `mirror_behind` becomes
  `mirror_behind_page`, and `new_epoch` becomes `recovery_stuck`; only the more severe row is
  shown.
- **No alerts for a deleted source,** for a paused, removed or not-started table, or for a
  table queued in a recovery (the `new_epoch` alert covers those).
- **Held tables are the current ones:** rows of `apply_status` that the newest apply run
  didn't write are left out, for every state. That's stricter than the Dive, which drops only
  stale not-started rows.
- **The read replica's heartbeat alerts where the Dive's card is quiet,** on purpose: a
  missing or stale heartbeat, or the job not running, is worth a message even when the card
  only warns.
- **Absent ingest counts from the schedule's start:** `flights.schedule_since` is when the
  schedule became what it is. A redeploy with the same schedule keeps it, so a deploy never
  forgives a late ingest.

## Severities

| Severity | Meaning |
|---|---|
| `page` | Act now: replication is stopped, or WAL is building up on the source. |
| `notify` | Act soon: a table is held, the mirror is behind, or a run keeps failing. |
| `digest` | Once a day: compaction, retention expiry, storage, long transactions. |

## Rules and default thresholds

The rules and their defaults are listed in `cdc_flight/alert_rules.py`, `RULES`.

| Rule | Severity | Default threshold |
|---|---|---|
| `ingest_absent` | page | no successful ingest reported for 5 × its schedule's interval |
| `wal_retained` | page | retained WAL over 0.5 of the slot's WAL limit (`max_slot_wal_keep_size`) |
| `wal_retained_bytes` | page | retained WAL over 50 GiB, when the source sets no WAL limit |
| `wal_time_to_loss_page` | page | retained WAL growing while ingest runs, at a rate that reaches the slot's WAL limit within 4 h |
| `slot_lost` | page | the slot is lost, missing or invalidated, or can't decode (a PostgreSQL race at its creation; then the "Recover slot" action and a resync of every table) |
| `mirror_behind_page` | page | a table over 60 min behind the source |
| `recovery_stuck` | page | a recovery (a new epoch) still incomplete after 6 h |
| `new_epoch` | notify | a recovery started (the "Recover slot" or "Skip to LSN" action) |
| `ingest_failing` | notify | 3 failed ingest runs in a row |
| `wal_time_to_loss` | notify | the same, within 24 h |
| `mirror_behind` | notify | a table over 15 min behind the source |
| `table_needs_action` | notify | a table in Needs action, at once (0 min) |
| `table_held` | notify | a table needing a resync, or held by the source, for 15 min |
| `apply_failing` | notify | 3 failed apply runs in a row |
| `backfill_failed` | notify | a backfill gave up, or a run of it stopped on an error |
| `backfill_stalled` | notify | a backfill without progress for 60 min |
| `backfill_blocked` | notify | a queued rebuild that stopped and waits for you; the next step names the fix |
| `backfill_not_progressing` | notify | a rebuild that is running, waiting to retry or stopping, without progress for 3 h |
| `backfill_queue_stuck` | notify | queued rebuilds ready for over 60 min while none moves |
| `replica_heartbeat` | notify | a read replica's heartbeat older than 3 × its interval |
| `replica_lag` | notify | a read replica over 5 min behind its primary |
| `replica_feedback_off` | notify | `hot_standby_feedback` is off on the read replica (from ingest's last report) |
| `paused_expiring` | notify | a paused table within 24 h of its retention expiry |
| `flight_missing` | notify | a deployed Flight no longer exists |
| `flight_stuck` | notify | a run 10 min past its Flight's max runtime, among the Flight's newest runs (about 100) |
| `notifier_failing` | notify | a channel failing 3 runs in a row |
| `compaction_problem` | digest | compaction failed or held, or no run for 26 h |
| `consumer_expiry` | digest | a retention pin expiring within 72 h |
| `storage_budget` | digest | the change log over 80 % of its storage budget |
| `storage_growth` | digest | the change log 50 % larger than the prior 7 days |
| `long_transaction` | digest | a source transaction holding the slot for 60 min |
| `schema_followed` | digest | a schema change a replica table followed in the last 24 h, one line each (the same texts as the table's History); not counted in the digest's opened and resolved totals |

## Per-source settings

Set them in the source's deploy file. `scripts/deploy_flights.py --apply` writes them to
`cdc_ops.alert_settings`. They aren't Flight config, so changing one needs no Flight update,
and a user who can only run a Flight can't change or silence alerts.

```toml
[alerts]
muted_until = 2026-12-01T06:00:00Z   # mute every rule of this source until then

[alerts.mirror_behind]
threshold = 30                       # minutes (the rule's unit; see RULES)

[alerts.replica_lag]
enabled = false
```

- A rule's table takes `threshold` (a finite number ≥ 0, in the rule's unit; at most 1 for a
  fraction and 100 for a percentage of a budget), `enabled` (default `true`) and
  `muted_until` (a date-time with an offset).
- **The plan shows them,** one `alerts:` line per row, and they're in the plan digest. A mute or
  a disabled rule is approved like a Flight change: `--apply --expect` refuses a file whose
  `[alerts]` changed after the plan was approved. A file without `[alerts]` prints
  `alerts: defaults` and keeps its earlier digest.
- Rules without a threshold (`slot_lost`, `new_epoch`, `backfill_failed`, `backfill_blocked`,
  `flight_missing`, `replica_feedback_off`, `schema_followed`) refuse one.
- **`wal_retained`, `wal_retained_bytes`, `slot_lost`, `wal_time_to_loss`, `wal_time_to_loss_page` and
  `replica_feedback_off` are PostgreSQL rules**
  (`alert_rules.RULE_KIND`). They're evaluated only for PostgreSQL sources, and a deploy file whose
  `source_database_type` is another type refuses their tables. The organization's defaults
  (`cdc-flight-deploy notifier`) may set any rule. A source's type is recorded at its first
  ingest run; until then it's treated as PostgreSQL.
- Each deploy replaces the source's rows: a rule left out of the file goes back to its
  default.
- A global mute (`muted_until` with source `*` and rule `*`) silences every alert, the
  notifier's own `notifier_failing` included.
- A `runs` threshold is a whole number.

## What the rules read

Alerting reads only what `cdc_ops` already records ([operations.md](operations.md)), plus:
- **`flights.schedule` and `flights.interval_s`:** the deployed schedule. `none` means
  unscheduled, so a source whose ingest is deployed disabled (setup step 7) or turned off is
  never alerted as absent. `interval_s` is the longest wait between runs: the interval, or an
  uneven cron's largest gap. NULL means a row written before these columns existed; the
  interval is then inferred from the runs, as the Dive does.
- **The hold-code map** (`alert_rules.HOLD_NEXT`): each hold code's next step. It names
  actions by their Dive label (the "Resync" action). Tests hold it equal to
  `hold_codes.HOLD_CODES` and to the Dive's own maps.

## The notifier Flight

One notifier per `cdc_ops` (it covers every source) reads the `alerts` view and sends:
- each new alert once, to every channel routed for its severity;
- an escalation once (`mirror_behind` turning into `mirror_behind_page`, say);
- each resolve once, after the alert has been absent from 2 evaluations at least 4 minutes
  apart (so a flapping condition doesn't send resolve and open pairs);
- a daily digest at a set hour (UTC): the `digest` alerts, plus how many alerts opened and
  resolved in the last 24 h. `digest` alerts aren't sent one by one.

A rule disabled or muted while its alert is active closes it without a resolve. An alert
that reopens more than 3 times in an hour is marked flapping: its notify messages are held,
and one that then stays open for an hour is sent once (with its resolve later); a page is
sent every time, marked "(flapping)". No resolve is sent for an alert whose open wasn't.

### Deploy the notifier

1. Create the Flights secret (`cdc_alerts` by default) in the MotherDuck UI with the keys your
   channels need (below). Never put a key in a file or a command.
2. Copy [notifier.example.toml](notifier.example.toml) and set `org` and `routes`.
3. Plan, then apply the plan you approved:

   ```bash
   uvx --env-file .env --from motherduck-cdc-flight==X.Y.Z cdc-flight-deploy notifier notifier.toml
   uvx --env-file .env --from motherduck-cdc-flight==X.Y.Z cdc-flight-deploy notifier notifier.toml --apply --expect <digest>
   ```

   The notifier runs the code of the release that deploys it. From a checkout,
   `uv run python scripts/deploy_notifier.py` takes the same flags and deploys the checkout's code.

- The plan shows the Flight's create or update and the `[alerts]` defaults, and its digest
  covers both.
- The Flight is owner-only, runs every 5 minutes, and its max runtime is 240 s.
- After a clean read-back, the deploy records the notifier in `cdc_ops.flights` (source `*`,
  command `notify`), writes the `[alerts]` defaults as source `*` in `cdc_ops.alert_settings`
  (each source's own `[alerts]` wins), and installs the `alerts` view.
- It refuses a same-named Flight that someone else owns, one with grantees, or one that isn't
  the notifier build (unless `--adopt`).
- **Check the first run's log.** A secret missing a key that a routed channel needs stops
  every run before it reads anything, so there's no heartbeat and no `notifier_failing`: only
  the Flight's run log says why (and the external heartbeat monitor, if set, alerts).
- A deleted source's open alerts close without a resolve message.

### Without a channel

To start before any channel exists, set `routes = "none"`. An empty or missing `routes` is
refused, so a notifier with no channels is always a choice.
- The notifier evaluates alerts every run and keeps their episodes in `cdc_ops.alert_state`
  (opened, escalated, resolved), and the `alerts` view, the heartbeat and the observations
  work as usual.
- Nothing is sent and nothing is written to `alert_outbox`, so there's no digest. After a
  day there's no `notifier_failing` either; until then it's recorded for messages a channel
  failed to deliver before the switch.
- Switching a notifier that has channels to `none` drops its waiting messages, and no
  resolve is sent for an alert that resolves meanwhile. An incident already open in
  PagerDuty then never resolves on its own: resolve it there.
- No Flights secret is needed. Name one with `secret` only for `HEARTBEAT_URL`.
- The plan shows `channels: none (alerts recorded only)`.

To add a channel later:
1. Create the Flights secret with the channel's keys (below).
2. Set `routes` (and `secret`, if it isn't `cdc_alerts`) in the notifier file.
3. Plan and apply again. The update replaces the Flight's config and secret.

The first run after the update sends each alert that's still open, once (and its resolve
later). Alerts that opened and resolved while there was no channel are never sent; their
episodes stay in `alert_state`.

### Channels and settings

Routes and options are the Flight's config; the channels' keys are in one Flights secret
(`cdc_alerts` by default, set with `CDC_ALERT_SECRET`). Only names are listed here.

| Config | Meaning |
|---|---|
| `CDC_ALERT_ROUTES` | `channel:severities;…`, for example `slack:page,notify,digest;pagerduty:page`. Channels: `slack`, `webhook`, `pagerduty`, `email`. `none`: no channels (above) |
| `CDC_ALERT_DIVE_URL` | the operations Dive's link, added to every message |
| `CDC_ALERT_DIGEST_HOUR_UTC` | the digest's hour, 0–23 (default 8) |
| `CDC_ALERT_MESSAGE_DETAIL` | `names` (default) or `ids`: `ids` sends only source ids and rule names, no labels, table names or texts, and a hash in place of the alert key (keys embed table names) |
| `CDC_ALERT_EMAIL_TO`, `CDC_ALERT_EMAIL_FROM`, `CDC_ALERT_SMTP_HOST`, `CDC_ALERT_SMTP_PORT` | email over SMTP (port 587 with STARTTLS by default; 465 for implicit TLS). Port 25 is blocked from Flights |
| `CDC_OPS_DATABASE` | the status database (default `cdc_ops`) |

| Secret key | Used for |
|---|---|
| `SLACK_WEBHOOK_URL` | Slack (an incoming webhook) |
| `WEBHOOK_URL`, `WEBHOOK_SIGNING_KEY` | the webhook: JSON with `event`, `alert_key`, `episode`, `rule`, `severity`, `source_id`, `table`, `message`, `action`, `since`, `value`, `threshold`, `run_id`, `dive_url`; signed in `X-CDC-Signature: sha256=<HMAC-SHA256 of the body>` when a key is set. `alert_key` plus `episode` identifies a message for deduplication. An email provider's HTTPS API can be fed from here |
| `PAGERDUTY_ROUTING_KEY` | PagerDuty Events v2: trigger and resolve with `dedup_key` = alert key and episode |
| `SMTP_USER`, `SMTP_PASSWORD` | email |
| `HEARTBEAT_URL` | an external dead-man's switch, fetched (GET) at the end of every run |

**What leaves MotherDuck:** with `names`, messages carry source labels and table names to
Slack, PagerDuty, your webhook or your email provider. Use `ids` to keep them inside.

### Delivery

- Each message is a row in `cdc_ops.main.alert_outbox`, one per channel. A failed send
  is due again after about 4, 9, 19 … minutes (at most about hourly), slightly early so that a
  5-minute scheduled run picks it up, and is marked `undelivered` after 24 h. A failing channel never
  holds up another.
- Delivery is at least once: a crash between a send and its record can send a message
  twice. The webhook and PagerDuty deduplicate on `alert_key` plus `episode`; Slack and email
  can't.
- A channel with a message that failed 3 times since its last successful send raises
  `notifier_failing`, sent on the channels that still work and shown in the view; a
  successful send clears it. An undelivered message keeps it raised for a day after the
  notifier gave up on it, even if the channel works again for other messages.
- A run killed mid-send leaves the message `sending`; it's due again after its backoff.
  A run killed while recording an alert records neither the alert nor its messages, so the
  next run does both.

### Immediate kicks

The notifier runs every 5 minutes. On top of that, the Flights that make a change worth an
immediate alert start it at once, after their status report:

| Flight | starts the notifier when the run |
|---|---|
| ingest | found the slot lost, missing or invalidated, and the stored status didn't say so yet; or made `ingest_failing` true: the failed run that completes its threshold of failures in a row (3 by default), once per streak |
| apply | moved a table into Needs action or needs-resync (below), or made `apply_failing` true: the failed run that completes its threshold of failures in a row (3 by default), once per streak |
| backfill | failed (a failed backfill run never re-triggers its own table's copy); or, with the rebuild queue, left a table's rebuild newly blocked |
| epoch ("Recover slot", "Skip to LSN") | registered a new epoch |

- **A needs-resync table's alert waits for its threshold** (`table_held`, 15 minutes by default). The
  notifier the apply Flight starts at the change has nothing to send yet; a scheduled run sends the alert.
  With the threshold set to 0 it's sent at once.
- **Only on a transition the run made:** a run that finds an existing hold or a lost slot
  doesn't start it again.
- **Best effort:** a failed start never fails or changes the run, and it's skipped with less
  than 15 s of the run's budget left. A start that never happens costs latency only: the
  notifier's schedule finds the alert within 5 minutes.
- **Runs at once when busy:** a notifier already running records the start and evaluates
  once more before it finishes. Deduplication makes a double start harmless.
- **How they find it:** the source deploy reads the notifier's id from `cdc_ops.flights`
  (source `*`) into `CDC_NOTIFY_FLIGHT_ID` (ingest, apply, backfill) and the epoch Flight's
  `OWNER`. Deploy the notifier first, then the sources; a source deployed before the notifier
  has no kicks until its next deploy. **Recreating the notifier** (a new Flight id) means
  deploying each source again; until then its kicks go to the old id and fail harmlessly.
- **Everything else waits for the scheduled run,** so it can be up to 5 minutes later than the data
  that shows it:
  - the WAL alerts (`wal_retained`, `wal_retained_bytes`, `wal_time_to_loss`, `wal_time_to_loss_page`),
    mirror lag, the read replica's alerts, and registry holds (after `table_held`'s threshold);
  - alerts that only time brings about: `ingest_absent`, `recovery_stuck`, `backfill_stalled`,
    `backfill_not_progressing`, `backfill_queue_stuck`,
    `paused_expiring`, and every alert of a source whose Flights have all stopped;
  - what only the notifier itself sees: `flight_missing`, `flight_stuck`, `notifier_failing`.
- **A resolve takes two evaluations** at least 4 minutes apart, so usually 5 to 10 minutes after the
  condition clears.
- **`digest` alerts** come with the daily digest.

| Alert class | Time to a message |
|---|---|
| a lost slot, a new epoch | the ingest or epoch run that sees it, plus about a minute |
| a table newly in Needs action, apply or backfill failing | the apply or backfill run, plus about a minute |
| ingest failing | the ingest run that completes the streak, plus about a minute |
| a table needing a resync, or held by the source | 15 minutes (`table_held`), plus up to 5 minutes |
| thresholds (lag, WAL, the read replica) | the data's age, plus up to 5 minutes |
| absent ingest | 5 × its schedule's interval, plus up to 5 minutes |

### When the notifier itself stops

- **Its own state** is in `cdc_ops`: `alert_state` (one row per alert episode),
  `alert_outbox`, `notifier_status` (the lease, the last run, the last digest) and
  `alerts_heartbeat` (when the alerts were last evaluated).
- **One run at a time:** a run that finds another running records that it was started and
  exits; the running one evaluates once more before it finishes.
- **It installs no package of this project:** the Flight is one self-contained file
  (`scripts/build_notifier.py`). Its only dependency is a pinned `duckdb`, from PyPI on each
  run. **So a PyPI outage stops the notifier too,** along with the other Flights.
- **If MotherDuck's Flight scheduler is down,** every Flight stops, the notifier included,
  and nothing inside MotherDuck can say so.
- **Cover both with an external check.** Set `HEARTBEAT_URL` to a dead-man's switch that
  alerts when the pings stop for over 15 minutes; it needs no MotherDuck credentials. Or point
  a monitoring tool at `SELECT now() - evaluated_at FROM cdc_ops.main.alerts_heartbeat` and
  alert over 15 minutes. Recommended for anyone who needs alerts through a PyPI or MotherDuck
  outage.


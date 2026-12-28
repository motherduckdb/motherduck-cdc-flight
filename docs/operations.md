# Operations: the `cdc_ops` status database

Each Flight writes its status to a MotherDuck database, `cdc_ops` (`CDC_OPS_DATABASE`,
an owner setting), for the operations Dive. The Dive reads only this database, through
a share; it never reads `cdc_internal` or the stores.

**`cdc_ops` is lossy and eventually consistent.** A Flight writes it once per run,
after its own work, as best effort: a failed write is logged as its exception type
and never changes the run's result. Never act on it alone: the action Flights re-read
the authoritative stores.

## Tables

| Table | Written by | Rows | Content |
| --- | --- | --- | --- |
| `ingest_status` | ingest | one per source | the last leased run (status, failing step and exception type, epoch, the checkpoint it reached, counts), the last successful run, `slots` (JSON: the current slot and any pending `<slot>_e<n>`, with WAL status, retained and lag bytes, the restart gap and, past 1 GiB, the oldest open transaction's age), `holds` (JSON: the registry's held tables with reason, detail and first seen), the last busy and last failed runs, and `lifecycle` (`deleting_or_deleted`, when a failed run found the slot tombstoned by delete-source). Also (added in place, by `ADD COLUMN IF NOT EXISTS`, by the first report): the unit position (`format_version`, `confirmed_end`, `open_unit_anchor`, `partial`, `open_chunks`, `durable_frame_end` (a frame ordinal, not an LSN), `config_revision`), also on each `ingest_runs` row, and `last_conflict_*`: the last run that kept its durable progress but stopped on a compaction conflict (status `conflict`), and "current as of" (`durable_through_commit_ts` with its `durable_through_epoch`/`durable_through_lsn`; see [Current as of](#current-as-of)) |
| `ingest_runs` | ingest | one per run, 7 days | transactions, chunks, duration, retained and lag bytes, PostgreSQL TLS (`tls_mode`, `tls_ca`, `tls_in_use`; see below), `cleanup_release_attempts` (cleanup autocommit release attempts only), `epoch`, `durable_through_commit_ts` (the commit time at this run's `confirmed_end`, NULL when unknown), and `wal_lsn` (the source's WAL position at the run's end) |
| `apply_status` | apply | one per table | state, `held_since` (first seen), detail, blocked commit, applied checkpoint, generation, key version, registry hold, table pin, and `quarantines` (JSON: the current generation's quarantined commits, the newest 200 across the source, with an exact per-table `quarantine_count`; the operator's reason stays in the audit row) Also `format_version`, `blocked_unit_start_lsn` (the held unit; equals the applied checkpoint while held; `blocked_commit_lsn` still names the original commit), `blocked_unit_end_lsn` (that unit's end, from the complete unit; the Dive builds Quarantine's confirmation from both), each `quarantines` item's `unit_start_lsn`/`unit_end_lsn` (the whole unit it skipped), and "current as of" (`applied_through_commit_ts` with its `applied_through_epoch`/`applied_through_lsn`), and `hold_code` (see Hold codes). A registered table with no generation yet has a row too, with state `not_started`. |
| `apply_runs` | apply | one per table per run plus the run's own row (`table_name` NULL), 30 days | status, events, applied checkpoint; for the run's row, the exception type and step of a failed run. Also `format_version`, `units_applied` (whole units committed), `applied_through_commit_ts` (the commit time at the row's applied checkpoint; NULL when unknown and on the run's row), and `rebuild_queue` (on the run's row: whether the source used the [rebuild queue](#the-rebuild-queue) then). |
| `backfill_status` | backfill | one per generation, kept (one per backfill) | state, chunks done and estimated total, rows, scan done, catch-up and marker LSNs, timestamps |
| `backfill_runs` | backfill | one per run | table, generation, status, the exception type and step of a failed run, its `reason` (`stalled`, `waiting`, `trigger_failed`, `busy`, `fence_lost` or `infra`: a later run may succeed; `generation_failed`, `refused`, `config`, `source_deleted` or `error`: it would meet the same thing), and PostgreSQL TLS. Also `format_version`, `units_applied`, and the run's catch-up batches by fold, `sql_batches`, `fallback_batches` and `redo_batches` (NULL before this build). |
| `backfill_requests` | whatever changes the [rebuild queue](#the-rebuild-queue), and apply after its runs | one per rebuild; closed ones for 30 days | a copy of the queue: table, `kind` (`first_copy` or `resync`), `state`, `reason_code` and `reason`, `priority`, `attempts`, estimated size, when it was queued, last asked for, may run again (`not_before`) and last progressed, and its generation. The mirror's `_cdc.backfill_requests` stays the authority. |
| `schema_changes` | apply, table-membership | one per followed schema change | the table, what changed and what it did, and a renamed table's old name ([source DDL](tables.md#source-ddl)) |
| `setup` | the "Setup" Flight | one per source being set up | its public progress: codes and states only, never a host, database or user |
| `compaction_status` | compaction | one per source | the last run (status, drops, prunes, kept reason, budget, expiry counts, limits in force), `pins` (JSON: every retention pin's held day, last advance, rule and estimated expiry, and how many runs in a row reported it superseded), `days` (JSON: every retained log day's status, events, bytes and LSN range), `expirations` (JSON: the last 30 days of released pins, with rule, outcome and floor) Also `format_version`, `chunks_pruned`, `units_pruned`; `batches_pruned`/`manifests_pruned` are always NULL (an earlier log format's). |
| `preflight_status` | preflight | one per source | status, exception type, warnings |
| `sources` | ingest | one per source | the owner-set `label` and `description` (NULL when unset or withheld), `label_revision`, `label_withheld` (why a set label isn't shown), `owner_user` (the MotherDuck user of the token ingest ran with: the Flight owner), and `source_kind` (the source database type; NULL for PostgreSQL, so alerting skips another type's rules). See [Source label](#source-label) |
| `flights` | `scripts/deploy_flights.py --apply`, not a Flight | one per source and command | each deployed Flight's `flight_id` and `flight_name`, its `flight_version`, the `package` commit and `package_version`, `written_at` and `written_by`, and its `schedule` (the cron, `none` when unscheduled, such as ingest deployed with `[ingest] enabled = false`; NULL when a deploy before this column wrote the row) with `interval_s` (the longest wait in seconds between runs over a day: the interval when they're evenly spaced, else the largest gap; NULL when a day-of-month, month or weekday field limits the cron), and `schedule_since` (when the schedule became what it is; a redeploy with the same schedule keeps it), and the [run logs](#run-logs) setting as deployed: `logs_enabled` and `logs_days` (NULL when a deploy before these columns wrote the row). Written only after a clean read-back; a deploy replaces its source's rows, so an opted-out command has none. Find a source's Flights here ([actions-api.md](actions-api.md#finding-a-sources-action-flights)). |
| `alert_settings` | `scripts/deploy_flights.py --apply`, not a Flight | one per source and rule | the deploy file's `[alerts]` thresholds, `enabled` and `muted_until` per rule (rule `*`: a source-wide mute; source `*`: every source's default). See [alerting.md](alerting.md). |
| `alert_observations` | the notifier Flight | one per check per notifier run | what only the notifier can see (a deployed Flight gone or stuck, ingest runs that succeed without reporting, its own failing channels), read by the `alerts` view while fresh. See [alerting.md](alerting.md). |
| `alert_state`, `alert_outbox`, `notifier_status`, `alerts_heartbeat` | the notifier Flight | per alert episode; per message per channel; one; one | the notifier's state: episodes with their resolution, each message's delivery, the lease and last digest, and when the alerts were last evaluated. See [alerting.md](alerting.md#the-notifier-flight). |
| `run_logs` | every Flight, when its stub bakes logs on | one per captured log line, `logs_days` days | each run's structured log lines, tagged with the source, command, Flight, run, table, slot, epoch and mirror. See [Run logs](#run-logs). |
| `deleted_sources` | the delete-source Flight | one per deleted source, never removed (`deploy_flights.py --reuse-deleted-source` clears one) | the tombstone: `source_id`, `deleted_at`, `run_id`. Every writer skips a source listed here. The Dive doesn't read it. See [the delete-source Flight](#the-delete-source-flight). |
| `audit` | action Flights | one per action | `token_user` (the Flight owner's token), `started_by` (who started the run, when the run could read it), run id, action, inputs, dry run, result, PostgreSQL TLS for the actions that connect to it, and `request_id` (the caller's `CDC_REQUEST_ID`, NULL when not given) |

JSON items carry a format version `v`; keys are only ever added.

**PostgreSQL TLS** ([flights.md](flights.md#postgresql-tls-verify-full)) is recorded in run
rows only (`ingest_runs`, `backfill_runs`, `audit`), never in a status row: a status row
is upserted with the columns the running build knows, so after a rollback it would keep
a newer build's value. The three columns:
- `tls_mode`: the sslmode the run's connections asked for (`verify-full`, `require`, …);
- `tls_ca`: the trust root's label (the `--pg-ca` name, such as `rds-global`; `system`,
  `dsn` or `default` for a DSN's own `verify-*` setting), NULL unless the mode verifies
  the server, and never a path;
- `tls_in_use`: whether every PostgreSQL connection the run opened negotiated TLS
  (`prefer` can fall back to plaintext silently), NULL if it opened none.

NULL means unknown: a build from before these columns, or (in `audit`) an action that
never connects to PostgreSQL. A source's current TLS state is its newest `ingest_runs`
row (it ages out with `ingest_runs`' 7 days, so a source with no ingest run in that time
shows none); never infer it from `audit`. Preflight has no run table: its mode is only in its
`postgres tls=` log line.

### Current as of

How current the data is, by the **source's clock**: the PostgreSQL commit timestamp of
the newest commit at or below a checkpoint. Exactly: the last commit of the complete
unit that ends at that checkpoint (units are contiguous, so one checkpoint has one
time). Heartbeat commits count, so an idle source still advances every ingest run.

- **Ingest:** `ingest_status.durable_through_commit_ts`, for the durable checkpoint
  `checkpoint_lsn` (always equal to `confirmed_end`). The run takes it from its
  own durable chunks in memory, so it costs no statement.
- **Apply:** `apply_status.applied_through_commit_ts`, for the table's `applied_lsn`. Apply
  takes it from the units its reads checked this run. A table that read nothing (apply's
  idle shortcut, already at the checkpoint) keeps its stored time, or on its first report
  matches an `ingest_runs` row with the same `epoch` and `confirmed_end`. A table with no
  events in a range still advances to the checkpoint, so its time tracks the heartbeat; a
  held table's time stops at the unit before the hold.
- **Each time is stored with the position it belongs to** (`*_through_epoch`,
  `*_through_lsn`). Read it only when that pair equals the row's own `(epoch,
  checkpoint_lsn)` or `(epoch, applied_lsn)`; otherwise it's unknown. An older build
  (a Flight not yet redeployed, a rollback) moves the checkpoint without touching these
  columns, and the pair check keeps its stale time from reading as current.
- **Exact or NULL**, never an older time. It's NULL (unknown) until the position next
  advances for a table held since before this build, for a table at a position this run's
  reads didn't cover and no ingest run ended at, and on the first apply report after a
  deploy when ingest's report for that checkpoint hasn't landed yet (the chain starts
  apply before ingest writes its report). Both folds see each unit's commits (the SQL
  fold's page plan, the Python fold's frame reads).
- **Caught up** is a position test: a table's `(epoch, applied_lsn)` equals the source's
  `(epoch, checkpoint_lsn)`. The two times are then equal too, but they're for display;
  don't decide on them.
- **Caught up means every logged change is applied, not that the mirror equals the
  source.** DDL that writes no logical changes for existing rows isn't in the log.
  Ingest's catalog checks hold most of it at the last verified cut:
  - ADD COLUMN with a DEFAULT (constant or volatile);
  - ATTACH or DETACH PARTITION;
  - a primary key replaced between two ingest runs.

  A source type change under the same mirror type holds at its first event. What stays
  unseen, a table reads caught up and still differs:
  - a same-type `ALTER COLUMN … TYPE … USING` rewrite;
  - a leaf detached and re-attached between runs;
  - an append table's new-column fill.

  After such DDL, use the "Resync" action on the table; see the DDL matrix in
  [tables.md](tables.md#source-ddl).
- **Before deploying the release with source-type checks,** run `cdc-flight-tables types`
  (read-only). For each table it lists as `holds`, either use the "Resync" action or, when its retype
  changed no value, run `cdc-flight-tables accept-types --table T --dry-run`, then the same
  with `--confirm` set to the text the dry run printed.
- **A `catalog check` warning** in an ingest run's log means a table's file was rewritten
  (VACUUM FULL, CLUSTER, TRUNCATE or a same-type rewrite). It holds nothing. Use the "Resync" action if
  that rewrite changed values (a same-type `USING`).
- **Each table is caught up on its own.** A source transaction that wrote two tables can
  be visible in one mirror before the other, so a join across two mirror tables may see
  them at different positions. There's no cross-table atomicity.
- The source's clock, not MotherDuck's: lag is `now()` minus the time only as far as the
  two clocks agree.

### Source label

An owner-set display name for a source (`orders-prod`), with an optional description or
contact (`RDS us-east-1, data-platform`), so the Dive can say which database a source is
without showing connection details.

- **Set it with the owner's token:** `cdc-flight-label set --label NAME [--description
  TEXT]` (`show` prints the current one), with `CDC_SOURCE_ID` and `CDC_DATABASE` set. It
  appends a revision to `<change-log database>.main.source_label`; history is kept. No
  Flight reads a label from config, so a RUN grantee can't set one, and a rename needs
  no rebuild or redeploy.
- **Rules:** a label is 1–40 letters, digits, spaces, `.`, `_` or `-`; a description is at
  most 120 printable characters without `@ : / = ? # \ " '`. Either is refused if it looks
  like connection details: an IPv4 address, a dotted host name, `amazonaws`, `rds.`,
  `localhost`, or the words `password`, `sslmode`, `dbname`, `user` or `host`.
- **Ingest publishes it** to `sources` on its next run: one read, plus a write only when
  the published row differs (a relabel, or an edit made in `cdc_ops`). If the label or
  description matches the connection ingest just opened, as libpq resolved it (the
  password or any listed host, anywhere in the text, including a host's DNS labels of 4
  or more characters; the user or database name of 4 or more characters, as whole
  words), it publishes `label` NULL with `label_withheld = 'matches source connection'`.
  If it can't read those values, `'connection values unreadable'`. The value stays only
  in the change-log database. A failed read or write keeps the published row and never
  changes the run's result.
- **Unset or withheld,** the Dive shows `source_id`. A source whose change log has no
  label row is published with `label` NULL.
- **It never names a database.** `set` prints `mirror_suggestion_for_setup`
  (`<slug>_mirror`), for the owner to accept as `CDC_MIRROR_DATABASE` when setting up a
  new source. Nothing applies it, and after setup a relabel leaves the mirror alone:
  apply, compaction, expiry, backfill and the action Flights' `OWNER` all name the mirror,
  so renaming it is a migration of its own.

`error` is always an exception **type**. `SystemExit` means the run refused or stopped
on purpose (bad config, a held table, a stalled backfill): see the run's own log line
for which. Anything else is an unexpected failure.

## How the rows stay truthful

- **One writer per table**, and each write touches only its source's rows. The exception is
  `backfill_requests`, a copy of the queue that whatever changes the queue writes for its source.
- **Newer wins.** Each part of a row carries the server time its data was read
  (`*_as_of`, epoch microseconds) and is replaced only by a newer read. A part a run
  didn't read keeps its value, so a late report from an older run, or a run that
  failed early, never blanks or rewinds it.
- **Busy runs** write only `last_busy_*`; **failures before a lease** only
  `last_failure_*`. A run that failed before reading its slot reads it once more on
  a fresh connection, so a lost or missing slot shows as it is.
- **Snapshots** (apply, backfill, the registry's holds) are read inside the write
  itself, so they are as fresh as the write.
- **Staleness is visible:** every row has `written_at` (server time) and a run id.
- **No user data:** no row values, payloads, keys, hosts, users or DSNs.

A guarded compaction conflict ends the ingest
run as busy if it collected no new progress, or conflict if it kept a durable
complete-unit boundary. The result reports only that run's collected boundary;
a later run resumes there. Lease release tries the statement up to four times
(three retries), with about 1.3 seconds of total backoff. If compaction still owns the
guard, the run fails and the lease expires (up to 900 seconds by default, about
five skipped runs on the default `*/3` schedule, or at most one hourly run depending on
timing).
The next run then continues. Retried releases log
the attempt count and error type. Repeated conflicts or exhausted retries warrant
checking overlapping schedules; this retry window has not been measured in-region.

`ingest_runs.cleanup_release_attempts` records how many autocommit statements the
cleanup release issued, including an attempt that failed for a non-conflict reason.
It is not a retry count and excludes the transactional release inside `finish`:
`0` means cleanup found the token already released; `1`–`4` count cleanup attempts.
`NULL` means this invocation did not reach cleanup release (or the writer predates
this field), including a pre-acquisition refusal or cleanup interrupted before that
step. The value is reset per invocation, including when a client reuses its log.

This is history-only, best-effort telemetry. Busy runs do not write history, even
when a no-progress conflict performed cleanup, so their counts are not persisted.
An older ops database gains one nullable history column on the next ingest report;
existing rows remain NULL. Once the column exists, reporting adds no SQL statements.

## Hold codes

`apply_status.hold_code` says why a table is held, as a stable code. The Dive matches on it,
not on `detail`'s wording. The set is closed: `src/cdc_flight/core/ops/hold_codes.py`, `HOLD_CODES`.
The states these codes belong to, and what moves a table between them, are in
[tables.md](tables.md#table-states).

**Reading it:**
- **non-NULL:** the current reason;
- **NULL while `state` is `live`:** not held;
- **NULL while `state` is held:** unknown. An older build set the state, or changed it last. Read `detail`.

A code is written only together with the state it explains. Apply's snapshot reports it only when the same
mirror statement set both, so a later state change by an older build never shows a stale code.

**Precedence:**
1. A registry hold (the log's `held_reason`) wins: the table isn't being ingested.
2. Otherwise, a not-started row's `not_started`.
3. Otherwise, the mirror's code.

| code | state | meaning; next step |
|---|---|---|
| `append_update`, `append_delete` | needs_action | an UPDATE or DELETE on an insert-only table; the "Resync" action, the "Quarantine" action for its unit, the "Start from log" action, or the "Remove" action |
| `append_keyed_frames` | needs_action | an insert-only table's frames carry a key; the "Remove" action, then add the table again (ask the agent) |
| `type_changed` | needs_action | a column's PostgreSQL type changed under the same mirror type; the detail names the type before and after, and `apply_status.schema_diff` lists every retyped column (`changed`: column, `old`, `new`, `mirror_type`). If no value changed, the "Confirm type change" action, then the "Retry" action; if values changed, the "Resync" action |
| `schema_changed` | needs_action | a column was renamed or retyped in the mirror, dropped together with another column change (or dropped at all before dropped-column handling is active, below), the replica identity is missing, NOTHING or differs, a reserved prefix, or duplicate names; for a missing column, the "Resolve missing columns" action (`apply_status.schema_diff` lists the missing and added columns) then the "Retry" action; otherwise repair the mirror and use the "Retry" action, or the "Resync" action |
| `source_mismatch` | needs_action | the reader refused the stored binding or protocol; repair it and use the "Retry" action, the "Quarantine" action for the unit, or the "Resync" action |
| `poison` | needs_action | one unit's data error; the "Quarantine" action for the unit, or repair and use the "Retry" action |
| `missing_baseline` | needs_action | an update of a row absent from the mirror without a full image; repair and use the "Retry" action, or the "Resync" action |
| `incomplete_insert` | needs_action | an insert without a complete new image; repair it and use the "Retry" action, the "Quarantine" action for the unit, or the "Resync" action |
| `unsupported_change` | needs_action | a change kind apply doesn't support; repair it and use the "Retry" action, the "Quarantine" action for the unit, or the "Resync" action |
| `key_cell` | needs_action | a replica identity cell isn't a value; repair it and use the "Retry" action, the "Quarantine" action for the unit, or the "Resync" action |
| `key_change_ambiguous` | needs_action | a key change with unchanged columns and no full old image; repair it and use the "Retry" action, the "Quarantine" action for the unit, or the "Resync" action |
| `drop_failed` | needs_action | a column dropped at the source can't be removed from the mirror (the table's dropped columns are `remove`, and something depends on the column, such as an index); drop what depends on it, or change the table's dropped-columns setting to `retire` (ask the agent), then use the "Retry" action. Also a column the table now excludes that can't be removed: drop what depends on it, then the "Retry" action |
| `retype_failed` | needs_action | a column's type widened at the source, and the mirror couldn't change it in place (something depends on the column, such as an index, or a stored value doesn't fit; the table's type widening is `in_place`); remove what depends on the column, or change the table's type widening to `hold` (ask the agent), then the "Retry" action; or the "Resync" action |
| `pin_invariant` | needs_action | completing the table's retention pin transfer found the registry inconsistent (an InvariantViolation, rolled back): inspect `_cdc.tables` and `retention_pins` for the table, repair, then use the "Retry" action; the other tables keep applying |
| `key_changed` | needs_resync | the source's replica identity key changed; the "Resync" action |
| `epoch_changed` | needs_resync | the source's position was reset (a new epoch); the "Resync" action |
| `history_lost` | needs_resync | the retention pin is missing or the history was dropped |
| `retention_expired` | needs_resync | the table's pin expired (compaction) |
| `truncate` | needs_resync | a TRUNCATE in the table's history |
| `zero_date` | needs_resync | a zero or incomplete date, time or year at the source (MySQL, which isn't a supported source yet); the table stops capturing changes until it's resynced; fix the value, then the "Resync" action. For an insert-only table, the "Start from log" action also clears it, accepting that the change with that value is missing from the table. |
| `undecodable_text` | needs_resync | a text value whose bytes aren't valid in its column's character set (MySQL, which isn't a supported source yet); the table stops capturing changes until it's resynced; fix the value, then the "Resync" action. For an insert-only table, the "Start from log" action also clears it, accepting that the change with that value is missing from the table. |
| `column_unexcluded` | needs_resync | a column the table excludes arrives with values again (it was removed from the table's excluded columns), and the mirror has no values for it; the "Resync" action |
| `pk_replaced`, `partitions_changed`, `column_default_fill`, `column_rewrite` | needs_resync (keyed); `partitions_changed` is needs_action for append | a catalog check ([tables.md](tables.md#source-ddl)); the "Resync" action, or the "Start from log" action for append |
| `unverified_schema_change` | needs_resync (keyed); needs_action for append | the table's columns changed in a way that can't be matched to its excluded columns, so every column except the key is hidden from then on ([tables.md](tables.md#excluded-columns)); the "Change excluded columns" action, which confirms the list and resyncs the table |
| `paused` | paused | an operator paused the table |
| `not_started` | not_started | registered, with no generation and none running (a running one shows in `backfill_status`); the "Start first copy" action, or see `backfill_runs` for a refused first backfill |
| `dropped`, `renamed`, `replaced`, `unpublished`, `unmanaged`, `removed`, `invalid_kind`, `no_select`, `no_key`, `identity_not_full`, `leaf_invalid`, `publication_filter`, `append_identity`, `append_partitioned` | the registry's | the log's `held_reason`, verbatim (preflight's table checks and membership) |

**Followed schema changes.** Once every stamped Flight runs a release that follows schema changes, a type
widening the mirror can take in place and a table renamed within its schema onto a free name are applied without
a hold ([tables.md](tables.md#source-ddl)). Each change is a row in `cdc_ops.schema_changes` (the table, the
column, the change's code and its History texts), which the operations Dive's table History and the daily digest's
`schema_followed` lines read. The deploy file's `[apply] type_widening` (`in_place`, the default, or `hold`) and
`[apply] table_renames` (`follow`, the default, or `hold`) set the source's defaults; a table's own setting (the
"Change schema policy" action, `set-schema-policy`; ask the agent) overrides them.

**Dropped columns.** A column dropped at the source, with nothing else renamed or added between
the same two writes, is applied without a hold ([tables.md](tables.md#source-ddl)): it stays in the
mirror with its values at the drop, and `apply_status.retired_columns` lists it (JSON:
`[name, mirror type, type oid, typmod, the dropping commit's LSN, its commit time]` per column, the time
in ISO UTC when known; NULL when none). `apply_status.dropped_columns` is the table's setting (`retire` or
`remove`), `dropped_columns_source` says whether it's the table's own (`table`) or the source's default
(`source`), and `dropped_columns_active` whether dropped-column handling is on for the source. This
is active only once every stamped Flight (apply, backfill, table-action, table-membership, quarantine)
runs a release that has it. `deploy_flights.py --apply` records each deployed Flight's release after
a clean read-back, and each Flight records its own on every run (`cdc-flight-tables releases` lists
them; a command with no Flight is declared with `--not-deployed`). So a full deploy activates it at once.
A run of an older build records its lower release, which turns it off again until that Flight next runs
the new one. A run already in progress during a deploy finishes on the old code: if it ends after the
deploy, it can turn handling off again (redeploy, even with nothing changed, to record the levels again),
and until it ends, the old run and the new release overlap, as during any rollout. Until then a drop holds `schema_changed`, and the hold says to redeploy, then use the "Retry" action, or to use
the "Resync" action. A Flight
reads the source's default (retire or remove) from its stub; `cdc-flight apply` run by hand
retires unless given `--dropped-columns remove`. Rolling back one of those Flights to an
older release after a column was retired is safe for retired columns, except that a retired column
added back at the source then fails the older apply on every run (it adds a column that exists):
roll forward.

**Soft deletes.** `apply_status.deletes` is what a source delete does to the table's rows (`hard` or `soft`),
and `deletes_source` says whether that's the table's own setting (`table`) or the source's default (`source`)
([tables.md](tables.md#soft-deletes)). A Flight reads the source's default from its stub; `cdc-flight apply`
run by hand uses `hard` unless given `--deletes soft`. When the deploy file's default changes from soft to
hard, the plan's apply line says "source default for deletes changes soft → hard: rows marked deleted will be
removed from the tables that follow it", and the next apply run removes those rows and both
columns from every table that follows the default. When it changes from hard to soft, the line says
"source default for deletes changes hard → soft: tables that follow it keep deleted rows from the next apply
run on; this is one-way for the source: once a table keeps deleted rows, older releases without soft delete
can no longer run this source".

**Renamed columns (the "Resolve missing columns" action).** A column renamed at the source, or
dropped together with another change, holds the table `schema_changed`. `apply_status.schema_diff` (JSON:
`schema_version`, `missing` and `added`, each `[name, mirror type, PostgreSQL type]`) shows what changed. The
"Resolve missing columns" action (the table action `map-columns`) takes the owner's answer: `CDC_RENAMES=old:new[,...]` for each column that was
renamed, and `CDC_DROPS=name[,...]` for each that was dropped. A drop can name its own mode
(`CDC_DROPS=a:retire,b:remove`); one that doesn't takes `CDC_DROP_MODE` (`retire` or `remove`), else the
table's setting. Its dry run checks the answer against the held change exactly as the next
`retry` applies it, and returns the `MAP COLUMNS <table> <digest>` confirmation; the real run records
it (`_cdc.column_maps`). Then use the "Retry" action. A rename keeps the column's values under the new name: choose
it only for a `RENAME COLUMN`. A column dropped and a new one added is a drop and an add; mapping it as
a rename would carry the old values into the new column (the "Resync" action undoes it). A key column
can't be mapped; use the "Resync" action.

**Stale rows.** `apply_status` is upserted, never deleted. A row whose `as_of` is older than the newest full
snapshot's `as_of` for the source wasn't rewritten by it, so its table is no longer reported. The newest full
snapshot is the rows written by the latest `apply_runs` run row's `run_id`. For example, a table removed after
it was `not_started` keeps its last row; readers hide stale rows.

## Backfill catch-up

Each backfill run prints its result line with `fold`, the catch-up batches it ran by
path: `sql` (folded on MotherDuck, no frames read into the Flight) and
`fallback:<reason>` (the Python fold: `truncate`, `layouts`, `key_layout`,
`key_change`, `reconcile`, `deferred` (a key waits for its delete; see below), or a blocking event's
reason). `sql` and `fallback:*`
add up to the batches. `redo:<error>` counts SQL batches whose MERGE refused a data
error (or its baseline check) and that were redone once on the Python fold, reading
their frames into the Flight. `backfill_runs` keeps the totals as `sql_batches`,
`fallback_batches` and `redo_batches`. A resync that should have run on SQL
but shows only fallbacks has pages the SQL fold can't take, for example several
schema versions in one page.

A resync of a table under the default identity can meet an update of a row that the snapshot
never saw, because the row was deleted before its chunk was read. Catch-up then waits for that
row's delete, which settles it. Such a page is redone on a slower path limited to 128 MiB of
change-log bytes; a larger page fails the resync, and starting it again normally succeeds.

**A catch-up page ran out of memory on MotherDuck.** The generation fails with
`OutOfMemoryException in catch-up (SQL fold) units <start>..<end>`. It is not retried,
because the same page would fail again: a unit is never split, and the page holds at
least one whole unit. Next steps, either one:
- use the "Resync" action again on a larger MotherDuck instance;
- run it when the source's write load is lower, so the catch-up range holds smaller
  units.

## Run logs

Each Flight run can keep its structured log lines in `run_logs`, for the Dive's log view.
The deploy file's `[logs]` turns this on (the default) or off, and sets how many days
rows are kept (`days`, 1-30, default 7). The setting is baked into each Flight's stub,
never a Flight config key, so whoever runs a Flight can't turn logs off or shorten the
retention. A Flight deployed before this setting, or a command run by hand, writes none.

**What a row holds.** Only structured records, built from their fields, never the text a
run prints:
- `event`: an `@flight-run` line (the Explainer's node, status and fields);
- `timing`: an `@flight-log timing` line (durations and counts);
- `note`: a fixed `@flight-log` note (`append_durable`, `held`, `resume`);
- `warning`: a warning or error the code logged: the logger, the level, the message
  *template* as written in the code, its values only when they are numbers or an
  exception's type name (any other value is `?`), and the exception's type name;
- `result`: the run's outcome (status, exception type, failed step, counts; for an action
  Flight its action, status, table, dry run, exit code and, for a refusal, `refused`);
- `meta`: how many lines were dropped (over 5,000 in a run) or values redacted.

`fields` is JSON text of the rest. `run_id` is the id the run's other `cdc_ops` rows
carry (`ingest_runs`, `apply_runs`, `backfill_runs`, `audit`); `flight_run_id` is the
Flight's own run id, for its full log in MotherDuck.

**What it never holds:** exception messages, tracebacks, printed output (result JSON,
the TLS line), the stub's install lines, DSNs, passwords, tokens or hosts. Every captured
string also passes a redaction step: the run's own secret values (its DSN and that DSN's
passwords, the MotherDuck token, `PGPASSWORD`, any `*_DSN`, `*_TOKEN`, `*_PASSWORD` or
`*_SECRET` variable), credential patterns (URI user info, `password=`-style keys,
JWT-shaped tokens) and the DSN's hosts become `[redacted]`. A `meta` row with
`redacted` above 0 means a code path logged a secret: report it. The full text of a run,
messages included, stays in the Flight's own run log, unchanged.

**When rows arrive:** in one batch at the end of each run, after its status write, best
effort (it never changes the run's result). A run that is still going has none yet; a
run killed before it finishes (its time limit, out of memory) and a run that fails
before connecting to MotherDuck have none. A source that isn't set up yet writes none.

**Retention:** each Flight deletes its own source's rows older than `logs_days`, on runs
that start 00:00-01:00 UTC, like `ingest_runs`. Deleting a source removes its rows
([the delete-source Flight](#the-delete-source-flight)).

## Cost

One attach plus a few statements per run: apply and backfill write 4
MotherDuck statements once the tables exist (5 on a run that prunes history, which only runs starting
00:00–01:00 UTC do), compaction and preflight 3. Ingest writes 5: the same 4 plus the source
label's read, and a sixth (its write) only on a run where the published label changes. Each
count includes one read of `deleted_sources` just before the write (a deleted source's
runs write nothing; see [the delete-source Flight](#the-delete-source-flight)).
The label read added 16 ms per run (median of 30, from an AWS host to MotherDuck), and
the write 18 ms more. The write is skipped when less than 15 s of
the run's budget remains, and interrupted after 5 s. A fresh database adds one
`CREATE TABLE IF NOT EXISTS` statement per table on the first report; these share that
watchdog rather than receiving extra time.

With [run logs](#run-logs) on, each run adds one INSERT of its lines (one statement, in its
own five-second watchdog), plus a DELETE on runs in the prune window. A source writes about
15-25 lines per ingest run and 2 + 4 per table per apply run: about 130k rows over 7 days
at the `*/3` ingest schedule with 5 tables, about 800k with 50.

## Checking a source: `cdc-flight-doctor`

One source's state, read from MotherDuck with the owner's token. It changes nothing and needs no
PostgreSQL connection or DSN.

```sh
cdc-flight-doctor --source <source id>      # --json for scripts
```

The token goes in `MOTHERDUCK_TOKEN`; there is no browser login. `--database` names the change-log
database (default `CDC_DATABASE`, then `cdc_internal`) and `--ops-database` the status database (default
`CDC_OPS_DATABASE`, then `cdc_ops`).

Each line is one check:

- **alerts**: the open rows of the `alerts` view, with their next steps ([alerting.md](alerting.md)),
  and the rules you muted or disabled.
- **deployed Flights**: each Flight the last deploy recorded, and the notifier, against what MotherDuck
  reports now: whether it is there and active, was changed since, or has another schedule or source; and
  whether it uses the databases this report read. It never reads a Flight's source code, and from its
  config it prints only a source or database name that differs.
- **notifier Flight**: whether it evaluated the alerts recently: within 15 minutes, or three intervals
  of its schedule if that is longer.
- **last runs**: the newest ingest, apply, backfill, compaction and preflight runs, with why a backfill
  run failed.
- **tables**: those not live, and those being rebuilt.
- **rebuild queue**: the queued, running, waiting and blocked table rebuilds, or that the source doesn't
  use the queue. For a running one, when its Flight run was last heard from and from when another run can
  take it over, read from the source's mirror database (`CDC_MIRROR_DATABASE`, else `<source id>_mirror`).
- **release levels**: Flights whose recorded level is behind the release they're deployed at, and
  what waits for an upgrade ([upgrading.md](upgrading.md)).

A line reads `problem`, `note`, `unchecked` (it couldn't be read) or `ok`. The exit code is 0 when
there is no `problem` and nothing `unchecked`, 2 with any `problem`, 3 when something is `unchecked`
and nothing is a `problem`, and 1 when the command couldn't run.

It doesn't look at PostgreSQL, so its report is as old as each Flight's last run. It doesn't compare
your deploy file (`cdc-flight-deploy` without `--apply` does) or check that alert channels receive
messages.

### Several sources at once: `--installation`

```sh
cdc-flight-doctor --installation installation.toml      # --json for scripts
```

The file, kept on your machine, says which sources you run together and who runs them:

```toml
[installation]
org = "example"                  # your MotherDuck organization's name
owner = "owner@example.com"      # the MotherDuck user who owns the Flights
sources = ["orders", "billing"]
```

`SELECT org_name, username FROM md_user_info()` shows what to put for `org` and `owner`. Optional keys are `region`, `database` and `ops_database`. Leave `ops_database`
at its default, `cdc_ops`: this release's source commands record there only, so with another one the doctor
and the preview check no source. The file holds names only, never a password or
token; [the installation file's keys](../dev-docs/installation.md#the-descriptor) are all listed there.
You can also say what there is besides the sources, in `[setup]`, `[notifier]` and `[dive]` tables:

```toml
[dive]
mode = "inspect-only"            # or "absent" (there is none), or "managed"
title = "CDC operations"         # the Dive's title and share, as you deploy it with
share = "md:_share/cdc_ops/<id>"
# remove_buttons = ["orders:delete-source"]   # managed only: see below

[notifier]
mode = "managed"
file = "notifier.toml"           # your notifier file, beside this one
```

The command first checks that the token's user, organization and databases are the ones the file
names, and stops if they aren't. It then runs the checks above for each source, says for each whether
it is `present`, `absent`, `deleted` or `unknown` (it couldn't be read), and says next to each problem
what kind of step it needs: `retry` (it may clear on another run), `verification` (check something),
`incompatible` (releases or versions don't match) or `decision` (you choose what to do).

For each source it also compares the live Flights with what was last deployed (the saved deploy file,
or the `file` you give under `[source.<id>]` when none was saved), so a change made by hand shows.
It looks at the "Setup" Flight, the notifier and the Dive when the file marks them `managed` or
`inspect-only` (for the notifier, give `file` to compare the Flight with it; for the Dive, its `title`
and `share`): one that isn't there is a problem. An [upgrade of the installation](#upgrade-the-installation)
that isn't finished is a problem too. It changes nothing. Its
`--json` output has its own version (`"installation": 1`); the `--source` output is unchanged.

### Upgrade the installation

```sh
cdc-flight-deploy upgrade installation.toml      # preview; --json for scripts
cdc-flight-deploy upgrade installation.toml --apply --expect <digest>
cdc-flight-deploy upgrade installation.toml --resume <id> --expect <digest>
cdc-flight-deploy upgrade installation.toml --abandon <id>
```

This takes the same file and upgrades to the release you run it from: each source, and the "Setup"
Flight, the notifier and the Dive that the file marks `managed`. Run it from the installed release, not a
checkout. Without `--apply`, `--resume` or `--abandon` it only reads.

A complete plan ends with an `installation digest`, which stays the same while nothing it covers
changes; a short fingerprint per part, and one for the installation itself (identity, databases, release,
what is managed), shows which moved between two plans. Exit
codes of the preview: 0 complete, 2 something is blocked, 3 something couldn't be determined, 1 an error. A blocked or
unknown plan has no digest and names each cause. Fix them, or take sources out of the file and set the
shared components you leave for later to `mode = "inspect-only"`.

A source's plan says what its upgrade switches on. A 0.5.3 source's plan is still shown, with a note to
upgrade it by hand ([the 0.6.0 steps](upgrading.md#upgrading-to-060)); a release the tool doesn't know is
blocked. The
"Setup" step lists the operations tables and columns it adds, and is blocked, naming the command to run, when
something only `setup bootstrap` makes is missing. The notifier's step says when it writes the alert settings,
and that it leaves a switched-off schedule off. An upgrade creates no Flight: the preview shows a missing one as
blocked. While the operations database lacks a column the Dive reads and `[setup]` isn't `managed`, the Dive is
blocked.

The plan also names the sources with records that your file doesn't list, and, for each shared part it
would change, which of them that part serves. They aren't planned, and one added after your review
changes the digest.

A plan that would take an action button away from the Dive is blocked and names it, such as
`orders:delete-source`; to accept the loss, set `remove_buttons = ["orders:delete-source"]` in `[dive]`.

#### Apply, resume and abandon

`--apply` carries out the plan you previewed: `--expect` is its digest, and a plan that has changed since
is refused. It upgrades the sources in the file's order, then the "Setup" Flight, the notifier and the Dive,
and stops at the first it can't, writing nothing after it. Before writing anything it refuses a plan that is
blocked or unknown, one that would create something, a source that is upgraded by hand (0.5.3), and sources
in an installation whose `ops_database` isn't `cdc_ops`. It records the approved upgrade in the database
`cdc_deploy`, which must exist ([setup-manual.md](setup-manual.md#7-the-flights), step 7). A source
deployed from a `[source.<id>]` file has that file saved by the upgrade: remove the entry afterwards, as
the command says.

It can sit and wait, and says why:

- **Runs of the old code,** where the upgrade switches a feature on: up to 15 minutes, then it stops.
- **A write an earlier attempt may still deliver:** 5 minutes before it writes anything there.
- **An upgrade whose last process didn't say it had ended:** 2 minutes, to see that nothing is working
  on it.

**When it stops,** it prints why and the command to resume or abandon. The preview lists every unfinished
upgrade, with what it covers, what is confirmed done and both commands; `cdc-flight-doctor --installation`
lists them too. A source left part way can show as blocked in the preview until the upgrade is resumed: don't
deploy it by hand meanwhile.

- **`--resume <id>`** finishes the approved upgrade. It takes the digest that was approved, not a new one,
  and the same installation file and override files, from any directory or computer. It checks what is
  already done and does the rest, or stops if something was changed since. If you disable a schedule while
  an upgrade is stopped, check it after resuming.
- **`--abandon <id>`** closes the upgrade. **It undoes nothing**, so it can leave the installation partly
  upgraded. It lists what is confirmed done; a write that was under way may also have arrived. A source left part way can then
  show as blocked in the preview: upgrade it by hand
  ([upgrading](upgrading.md#upgrading-to-a-new-release)), then preview again. One that shows as an update
  is finished by a new `--apply`.

Exit codes of `--apply` and `--resume`: 0 finished or nothing to do, 2 a conflict or a block, 3 something
couldn't be determined, 1 a usage or other error. `--abandon`: 0 closed, 2 refused, 3 unknown, 1 an error.

## Deploying

Create the database once, as the Flights' owner (`CREATE DATABASE cdc_ops`, or the
name in `CDC_OPS_DATABASE`). The first status report, including preflight, creates
every missing table from the shared writer DDL before inserting its own status.
The Dive can bind every query before the first compaction, apply or backfill.
This bootstrap inserts no rows into the other writers' tables and does not alter
existing unrelated tables; each writer retains its own additive column healing. A run never
creates the database itself: until it exists, each run skips its status write
(`skipped:no_database`). Schema creation shares the report's five-second watchdog
and remaining-budget check; it is best effort, so successful source registration
does not guarantee that the ops schema is ready. A later report retries missing
tables. Dive deployment also initializes the schema before its column precheck.
Then create a share of `cdc_ops` and share it with the Dive's
viewers. Freshness is about a minute; the action Flights run `CREATE SNAPSHOT` after
each run. The operations Dive over this share is in [dive.md](dive.md); the runbooks it
supports are in [runbooks.md](runbooks.md).

Create the MotherDuck database `cdc_deploy` once too (`CREATE DATABASE IF NOT EXISTS
cdc_deploy`), and never share it. Its one table, `cdc_deploy.deploy_files`, is written by
`cdc-flight-deploy flights --apply` (`scripts/deploy_flights.py --apply`); the delete-source
Flight removes a deleted source's rows. `cdc-flight-deploy file` reads it: one row per
revision of each source's deploy file (`source_id`, `revision`), with the deploy file's exact text and its sha256, the CA
certificate files it names (`ca_files`, JSON), the approved `plan_digest`, `package`,
`package_version`, `applied_at` and `applied_by`. Every revision is kept until the
delete-source Flight removes the source's rows. See
[flights.md](flights.md#the-deploy-file-in-motherduck).

## Read replica sources

A source captured from a **read replica (standby)** has its own diagnostics (`ingest_status.standby`,
advisory only), runbooks (`waiting_for_primary`, a slot invalidated by a recovery conflict,
failover, a stopped heartbeat job, delete-source's cleanup on the primary) and requirements (the
backfill Flight must be a package Flight): see [read-replica.md](read-replica.md).

## Source lifecycle

```mermaid
flowchart LR
    START(( )) -->|preflight registers the source| REG["Registered"]
    REG -->|slot lost, missing, or unable to decode| LOST["Slot unavailable"]
    LOST -->|Recover slot| REC["Recovering"]
    REG -->|Skip to LSN| REC
    REC -->|every table rebuilt: Resync tables that need it| REG
    REG & LOST -->|Delete source| DEL["Deleting"]
    DEL -->|slot, publication and heartbeat dropped| GONE["Deleted"]
```

| State | What the Dive shows on the source | What to do |
| --- | --- | --- |
| Registered | Healthy, or Warning, Needs action, In progress or Not enabled, from its tables and its sync | Normal operation. |
| Slot lost, missing, or unable to decode | Needs action: "Replication slot invalidated" | Use the "Recover slot" action ([The epoch Flight](#the-epoch-flight), [recovery runbook](runbooks.md#r1-slot-lost-missing-or-unable-to-decode)). |
| Recovering | Recovering; its tables show Rebuild pending, then Rebuilding | Use the "Resync tables that need it" action (with the rebuild queue, one use queues every table that needs a resync, except insert-only ones; without it, use it again until only insert-only tables are left), and the "Resync" action on each insert-only table. Each table's mirror stays queryable at its old data until its rebuild publishes. |
| Deleting | Needs action: "Source being deleted · N tables" ("Source deleting or deleted" when the Dive can't tell which) | Use the "Delete source" action again. It finishes what's left. |
| Deleted | Needs action: "Source deleted · N tables" ("Source deleting or deleted" when the Dive can't tell which) | Nothing. The source id is final: to capture the database again, register it under a new id. The mirrors and the change log are kept. |

**The "Recover slot" action** starts a new *epoch*: a new slot (`<slot>_e<n>`), from the source's current
position. Changes made between the old slot's last confirmed position and the new slot can't be
read, so every table needs a resync ([Table states](tables.md#table-states)). Its typed
confirmation is `RECOVER <source> EPOCH <n>`.

**The "Skip to LSN" action** moves the slot past a range of WAL that can't be read. It also starts a
new epoch.

**The "Delete source" action** drops only the objects this system created: the slot, the publication and the
heartbeat. Anything the DBA created is printed as DDL for the DBA to run. Its typed confirmation is
`DELETE <source>`.

## Action Flights

Action Flights let the Flights' owner operate a source from the Dive: the "Pause", "Resume",
"Retry", "Resync", "Resync tables that need it", "Compact now", "Enable", "Remove", "Quarantine",
"Recover slot", "Skip to LSN", "Delete source" and "Cancel queued rebuilds" actions, and the ones the agent runs. **Only
the owner may run them:** they have no RUN grants, and the Dive is read-only for every
other viewer ([dive.md](dive.md#actions)). The guards stop mis-clicks, stale screens and
wrong targets, not an owner who means the action. The authoritative record is in the database each action
changes.

To run them from a script or an AI agent, use the [action Flights API](actions-api.md): one
reference for every input, confirmation, preview and result, with a machine-readable copy in
`flights/actions.json`. This section covers each action's effect and guards in depth.

### The table-action Flight

One per source, built with the owner's settings baked in:

```sh
uv run python scripts/build_flight.py table-action out/table_action.py --package <SHA> \
  --source <source_id> --backfill-flight <uuid> --compact-flight <uuid> \
  [--database cdc_internal] [--mirror <source_id>_mirror] [--ops-database cdc_ops]
```

| `CDC_ACTION` | Inputs (every other input must be blank) | Effect |
| --- | --- | --- |
| `pause` | `CDC_TABLE`, `CDC_EXPECTED_STATE` | `live` → `paused`: apply skips it, and its pin stays (retention may expire it) |
| `resume` | `CDC_TABLE`, `CDC_EXPECTED_STATE` | `paused` → `live`; a `needs_resync` table is refused with "resync" |
| `retry` | `CDC_TABLE`, `CDC_EXPECTED_BLOCKED_LSN` (`X/Y`, or `none` for a hold with no blocked commit) | `needs_action` → `live`, after a repair |
| `resync` | `CDC_TABLE`, `CDC_EXPECTED_STATE` | Starts the backfill Flight for the table; with the [rebuild queue](#the-rebuild-queue), stores its rebuild and starts a backfill run to work the queue. Allowed from `needs_resync`, `needs_action`, `paused` and `live` (a full reload; from `paused` it ends the pause); refused while the source table is held, while a backfill of this table is running, or (with the queue) while its rebuild is being cancelled. A backfill that stopped unfinished also refuses it without the [rebuild queue](#the-rebuild-queue); with the queue the action queues it again. For an append table it is an exact re-snapshot (below): the current mirror is kept aside as `<table>__gen_<generation>`, refused while an older kept-aside table exists (the refusal gives its `DROP TABLE`) and for a paused table. Under `ignore_deletes` the preview says that rows the source has purged leave the mirror and remain only in the kept table |
| `start-from-log` | `CDC_TABLE` | An append (insert-only) table's first mirror generation, from the log at the current durable position S (any epoch). Rows already in the table are **not** copied: the dry run says so, and the confirmed preview accepts it. The result reports the epoch and S. It replaces a generation that can't apply: held, keyed (the table was added again in append mode), or with its pins released (removed and added again). The old mirror table is renamed to `<table>__gen_<generation>` and its rows are kept. A healthy live generation is never replaced (`already`). Refused for a keyed table (resync instead) and while the source table is held |
| `start-snapshot` | `CDC_TABLE` | A registered table's **first** snapshot (keyed or append; it has no mirror generation yet): starts the backfill Flight with that table and start, as a backfill run does (with the [rebuild queue](#the-rebuild-queue), stores the rebuild and starts a run to work the queue). `already` when the table has a generation (resync instead). Refused while the source table is held, while a backfill of this table is running (without the [rebuild queue](#the-rebuild-queue), also while one stopped unfinished), and for an append table while the backfill Flight predates append snapshots. The backfill run's own refusals (such as an append table over `CDC_APPEND_SNAPSHOT_MAX_BYTES`: start-from-log, or raise the limit) are in its `backfill_runs.detail`; with the queue, the rebuild is also blocked, with its reason in `backfill_requests` |
| `accept-types` | `CDC_TABLE`; the real run also `CDC_CONFIRM` | For a table held `needs_action` on a source type change under the same mirror type (hold code `type_changed`): rewrites the changed columns' stored source type (OID, typmod) to the blocked commit's own schema version, so the next `retry` reconciles. The dry run lists the columns and returns `confirm`, the exact `ACCEPT TYPES <schema.table> <digest>` (the digest names the change, its schema version and the blocked unit); the real run needs it. Accept only if every existing value was kept: a value-changing `USING` rewrite needs a resync. The table stays `needs_action` until `retry` |
| `resync-all` | none | Starts **one** backfill, for the `needs_resync` table held longest that has no backfill running, and reports `remaining`. Run it again for the next. Once the source uses the rebuild queue, it queues every such table at once instead, except insert-only and source-held ones |
| `cancel-rebuilds` | `CDC_TABLE` (blank: every table in the queue) | Cancels the source's [rebuilds](#the-rebuild-queue) that are queued, waiting, blocked or running. Refused for a source that doesn't use the queue |
| `compact-now` | none | Starts the compaction Flight with the owner's settings |

Each run prints one JSON line. Every action Flight's line has `status` (`done`, `already`,
`would`, `refused`, `busy` or `failed`; the epoch and delete-source Flights also report
`waiting`), `action`, `table`, `detail`, `next_steps`, `observed` and `run_id`, empty when they
don't apply. A dry run's `would` adds `preview_id` and `confirm` (the exact `CDC_CONFIRM` its
real run needs, or null); table-action adds `triggered` (a started Flight) and `remaining`
(resync-all). Exit codes: 0 for done, already, would and waiting; 2 refused; 3 busy; 1 failed.
See the [action Flights API](actions-api.md#results) for every Flight's fields.
`cdc-flight-tables pause|resume|retry` runs the same library functions, so the CLI and
the Flight give the same answer for the same state.

### The rebuild queue

A source uses the rebuild queue once its backfill and apply Flights both run a release that
has it. Until then every rebuild starts its own backfill run, as the table above says.

**Asking.** "Resync", "Start first copy" and adding a table store a rebuild in the queue and
start one backfill Flight run; "Resync tables that need it" stores one for every table that
needs a resync, except insert-only and source-held ones. The Setup Flight's `start` stores
the first copies the same way ([flights.md](flights.md)). The action answers `done` as soon
as the rebuild is stored; a worker does it when one of the source's slots is free (two at a
time unless `[backfill] concurrency` in the deploy file says otherwise, and one insert-only
copy at a time). A table you ask for by name goes before a batch. Within each, resyncs asked
for with the table actions go smallest replica table first; first copies and other rebuilds
count as the smallest and go in the order asked.

**Asking again.** The answer depends on the table's rebuild:

| Its rebuild is | Asking again |
| --- | --- |
| queued, or waiting to retry | `done`, "already queued"; a wait ends at once |
| running | `refused`, "a backfill is already running for this table". To rebuild it with `CDC_TYPES=text`, cancel it and ask again |
| being cancelled | `refused`: run the action again when it has stopped |
| blocked after a failure | `done`, "queued again" |

**Waiting and blocked.** A run that stops for a reason that may pass (a lost connection, a
busy table) leaves its rebuild waiting: 1 minute, then 5, 15 and 60 while nothing advances. A
failure that would repeat blocks the rebuild, as do 5 lost or unexplained runs without
progress. Two failures get one more try first: an insert-only table's copy that lost its
connection or was interrupted, and a copy that found no free replication slot or
walsender, which waits 5 minutes. [`backfill_requests`](#tables) says why (`reason_code`, `reason`). Fix the cause,
then ask again. A blocked rebuild that no longer applies closes by itself after the next apply
Flight run: its table was removed, the source moved to a new epoch, or the table was copied
another way since (such as "Start from log").

**If a backfill run is lost** (killed, or out of memory), its rebuild still reads `running`.
The run's hold on the rebuild lasts 15 minutes past its last renewal; after that, the next
apply Flight run (or another backfill run that is already working) starts a replacement, which
takes it over. So expect about 15 minutes plus the time to the next apply run, or longer while
another rebuild is running and hasn't reached the end of a run.

**If the backfill Flight doesn't start,** the action still says `done`, adds that the Flight
didn't start, and the rebuild waits in the queue until an apply Flight run starts one.

**After each apply run**, the apply Flight starts one backfill run if a rebuild is waiting and
none is running, so a lost or failed start is made up. While no rebuild moves (for example,
the source can't be reached), it waits longer before each new start: 3, 6, 12, 24 and 48
minutes, then every hour. The wait starts over once a rebuild copies rows or completes. To try
sooner, ask for the table again.

**If adding a table can't queue its rebuild,** the table change has happened and the result
is `failed`. Run "Resync" on a table that already has a replica table, or "Start first copy"
on one that doesn't; `next_steps` names it.

**Watching it.** [`backfill_requests`](#tables) has a row per rebuild with its state and
reason; `cdc-flight-doctor` and the operations Dive show the same. Three alerts cover it
([alerting.md](alerting.md)): `backfill_blocked` for a rebuild that waits for you,
`backfill_not_progressing` for one without progress for 3 hours, which includes one that
keeps waiting for a lost connection to come back, and `backfill_queue_stuck` when rebuilds
have been ready for an hour and none moves.

**Cancelling.** "Cancel queued rebuilds" (`cancel-rebuilds` on the table-action Flight) takes
one table, or every table in the queue, after a dry run
([actions-api.md](actions-api.md#table-action)). It also cancels a newly added table's first copy
that was approved but isn't queued yet. While a table's rebuild is running or stopped
partway, "Remove" is refused until you cancel it.

**A first copy that wasn't queued.** If "add" registers a table but its rebuild can't be stored,
apply runs retry it for 7 days, unless you cancel it, remove the table or add it again. The Dive
shows no button for a copy that isn't queued: to cancel it, run `cancel-rebuilds` on the
table-action Flight, or ask the agent. A table
that a Flight's `CDC_TABLES` leaves out waits until it's listed. After 7 days, use the
"Start first copy" action. The retry needs the apply, table-action and table-membership Flights
on a release that has it.

### The quarantine Flight

`cdc-<src>-quarantine` is the repair action: a held table is held before one whole unit, and
quarantine skips that **whole unit** for the table's generation. It runs the library's
quarantine (`cdc-flight-tables quarantine`) as a Flight.

```sh
uv run python scripts/build_flight.py quarantine out/quarantine.py --package <SHA> \
  --source <source_id> \
  [--database cdc_internal] [--mirror <source_id>_mirror] [--ops-database cdc_ops]
```

- **Inputs:**
  - `CDC_TABLE`;
  - `CDC_EXPECTED_EPOCH`;
  - `CDC_CONFIRM`, which must be exactly `QUARANTINE <schema.table> UNIT <epoch> <X/Y>..<X/Y>`,
    the unit's start and end in PostgreSQL's uppercase form, as the dry run prints it;
  - the usual `CDC_DRY_RUN` and `CDC_PREVIEW_ID`.

  A refused dry run prints the literal to type.
- **Only a poison unit can be quarantined.** Any other hold is refused with its way out:
  retry after a repair, or resync.
- **The dry run** shows the unit's first and last original commits and its commit and event
  counts. The preview also covers the unit's identity (its bounds, member count and digest),
  the generation, the epoch and the configuration revision. If any of them changes, the
  real run is refused: run a new dry run.
- **The real run** spends the preview in the same mirror transaction as the quarantine row
  (its own audit) and the return to `live`.
- **It has no secret and no free-text input.** The quarantine row's reason is generated,
  never typed by an operator. Any future reason input must be labelled **"no row data"**,
  because audit rows are visible to the whole org.
- **The rows the unit touched may diverge until a resync,** so the result's next step is
  `resync <table>` on the table-action Flight.
- Retry (table-action) likewise replays the whole blocked unit.

### The epoch Flight

`cdc-<src>-epoch` is the destructive way past a gap in the change log. It's
`cdc-flight new-epoch` as a Flight.

```sh
uv run python scripts/build_flight.py epoch out/epoch.py --package <SHA> --source <source_id> \
  [--slot …] [--publication …] [--heartbeat …] [--dsn-env CDC_PG_DSN] \
  [--database cdc_internal] [--ops-database cdc_ops]
```

| `CDC_ACTION` | Inputs | Confirmation (exact) | Effect |
| --- | --- | --- | --- |
| `recover-slot` | `CDC_EXPECTED_EPOCH` | `RECOVER <source_id> EPOCH <n+1>` | The slot is lost, missing, ahead of the durable checkpoint, or unable to decode. Creates `<slot>_e<n+1>` and begins epoch n+1 at its consistent point. WAL the old slot lost is gone |
| `skip-to-lsn` | `CDC_EXPECTED_EPOCH`, `CDC_TO_LSN` | `SKIP <source_id> TO <X/Y>` | Advances the slot to the target and begins epoch n+1. `[checkpoint, target)` is never ingested, and the result states its size |

Either way, **every mirror then needs a resync**: run `resync-all` on the table-action
Flight until only insert-only tables need a resync (with the [rebuild queue](#the-rebuild-queue),
once), then `resync` on each of them. Nothing here starts another Flight.

- **The dry run** is read only: no lease and no PostgreSQL change. It reports what would
  happen and records the preview in `cdc_internal`'s `<source_id>.previews`.
  - A refused dry run prints the literal to type.
  - The preview covers the epoch, the slot and the checkpoint, the slot's state, and the
    target. A run of ingest in between changes the checkpoint, so the next click needs a
    new dry run.
- **The real run:**
  1. waits up to 2 minutes for the ingest lease;
  2. re-reads, read only;
  3. **spends the preview first**, in its own guarded transaction, because the next step
     changes PostgreSQL slots;
  4. creates or advances the slot;
  5. records the epoch, including who started the run.

  **A spent preview stays spent even if the transition then stops,** so a re-click needs a
  new dry run. The transition itself is idempotent: a repeat reports `already`.
- **`waiting`, exit 0:** ingest held the lease past the wait, a reader is attached to the
  slot, or a bounded PostgreSQL wait ran out. Set `max_runtime_sec` to 600.
  - **Slot creation** waits for every running source transaction, for up to 4 minutes. If
    the wait runs out, nothing changed, and the cancelled creation leaves no slot behind.
  - **A skip advances the slot in steps** (32 MB each), and every finished step's progress is
    kept.
    - A step that's cancelled loses only its own progress.
    - When the run's budget (about 7 minutes) is spent, it reports how far it got. A new dry
      run, which shows the remaining bytes, and a click continue from there.
- **Repeating a click that already succeeded** (the same epoch and literal) reports
  `already` and needs no new preview. It also finishes the old slot's cleanup.
- **A slot this run created never stays to hold WAL by accident.**
  - If the run gives up before the epoch is recorded, it drops the slot, but only after
    re-reading that the epoch really wasn't recorded.
  - If it can't tell (MotherDuck unreachable), it keeps the slot and names it. The next run
    finishes or reuses it.
- **The old slot is dropped only after the new epoch is recorded,** and that drop is best
  effort.
  - If a reader is attached, the result reports `leftover_slot` with its retained WAL.
    Repeating the same click reports `already` and drops it.
  - Only an inactive `pgoutput` slot of this database is dropped. A same-named slot another
    tool created is left alone and reported.
  - Until then, ingest's status lists it with the role `leftover`.
- **The secret:** this Flight needs a role that can create, advance and drop replication
  slots (`REPLICATION`). `--dsn-env` bakes only the variable's name.
- **Before deploying,** update every Flight of the source from the same commit: this
  Flight adds a column to `source_epochs`.

- **Whole units:** a new epoch abandons the **whole** open
  unit, never part of it.
  - The result and its audit row record the abandoned unit: its start, the frames and
    chunks written, its first, last and active original commits, and the epoch it was
    abandoned into.
  - **A skip only moves forward,** past the last complete unit and the open unit's durable
    members: the target must be beyond the checkpoint, beyond an active member's commit,
    and at or after the last member's end. Otherwise it's refused, and the refusal says
    why. There's no rewind.
  - **A target beyond the source's current WAL is clamped to it.** It skips all the WAL
    that exists, never more; later changes are ingested by the new epoch. The result says
    `clamped: true`, with the `requested_to_lsn` beside the actual `start_lsn`. The anchor is
    the source's WAL at the click, which can be later than at the dry run, but never past
    the typed target.
  - The preview also covers the unit position, the durable prefix included. If ingest adds
    to the open unit between the dry run and the click, run a new dry run.

### The delete-source Flight

`cdc-<src>-delete-source` stops capturing a source for good. The mirrors, the change log and
the registry are kept. A deleted source id is final: register the source again under a new id.

```sh
uv run python scripts/build_flight.py delete-source out/delete_source.py --package <SHA> \
  --source <source_id> [--slot …] [--publication …] [--heartbeat …] [--dsn-env CDC_PG_DSN] \
  [--database cdc_internal] [--ops-database cdc_ops]
```

- **Inputs:** `CDC_ACTION=delete-source`, `CDC_EXPECTED_EPOCH`, and `CDC_CONFIRM` =
  `DELETE <source_id>`, exactly. All three are required on every run, including the one
  that finishes a delete; plus the usual `CDC_DRY_RUN` and `CDC_PREVIEW_ID`.
- **The dry run** is read only. It lists what would be dropped and the DDL left for the DBA.
- **The real run** spends the preview in the transaction that marks the source `deleting`.
  It then drops what this code created, and marks the source `deleted`.
- **Only what this code created is dropped:**
  - the slot, publication and heartbeat that preflight created (`create_objects`), or a
    recover's new slot;
  - any pending `<slot>_e<n>` slot an interrupted recover left behind: exactly that name,
    `pgoutput`, in the source's database, with no reader attached.

  A source registered before this version drops nothing; the result prints the DDL for the
  DBA. So do objects this role can't drop (no `REPLICATION`, which on RDS is membership in
  `rds_replication`; or it doesn't own the publication or the heartbeat), and a slot an
  earlier recover replaced but couldn't drop.
  The dry run finds those first, and `retained_bytes` sums the WAL that this source's slots
  still hold.
- **A heartbeat table another source uses is never dropped.** Sources in one database share the table
  `public.md_cdc_heartbeat` by default. The action deletes only this source's rows in it (ids `<source>` and
  `external:<source>`), and drops the table only when no other publication includes it and no other source's
  rows remain, checked under a lock in the same transaction as the drop. The SQL it prints for a DBA is that same
  guarded statement, so a DBA can run it safely even if another source uses the table. If another session holds
  a lock on the table during the check, the table is kept (`kept: busy`), and a DBA runs the printed statement
  again later.
- **From the first step, every Flight of the source refuses it,** older builds included. The
  source's slot name is replaced by `deleted:<source_id>`, which older builds reject before
  they connect to PostgreSQL.
- **`waiting`** means an ingest reader is still attached to the slot (it's refused from then
  on), or ingest held the lease past the wait. The source stays `deleting`, and running the
  Flight again finishes it, with no new preview.
- **Its `cdc_ops` rows go too.** The dry run counts them per table (`ops_rows`; shown,
  not part of the preview's promise: every ingest run moves them). Once the source is
  `deleted`, the real run:
  1. records the source in `deleted_sources`, the tombstone. From then on every writer skips
     it (status writes, run logs, the notifier's alerts), checked just before each write, so
     a run that started before the deletion can't bring its rows back;
  2. removes its rows from every per-source table: the status and run tables, `sources`,
     `flights`, the alerting tables (`alert_settings`, `alert_observations`, `alert_state`,
     `alert_outbox`) and `run_logs` (last). Each table is one statement, so progress survives
     a cut. It keeps `audit` (the action history, this deletion's record included), the
     tombstone, and every `*` row (defaults and the notifier's own).

  The result says `ops_cleanup` (`done`, `partial:<Type>`, or `skipped:<why>`) and
  `ops_rows_removed` per table. A `partial` cleanup leaves the source deleted; running the
  Flight again (`already`) continues it. The source disappears from the Dive; its deletion
  stays in the audit. The deletion's own run writes no log lines (the tombstone is in by
  then): its audit row has the result.
- **Its rows in the MotherDuck database `cdc_deploy` go too,** after its `cdc_ops` rows: every
  saved revision of the source's deploy file (the table `cdc_deploy.deploy_files`) and setup's
  records of the source (the tables `cdc_deploy.setup` and `cdc_deploy.setup_runs`). To keep
  a copy of the deploy file, run `cdc-flight-deploy file <source> --out <folder>` before the
  real run ([flights.md](flights.md#the-deploy-file-in-motherduck)). The dry run counts the
  rows per table (`deploy_rows`). The real run's result says `deploy_cleanup` (`done`,
  `partial:<Type>`, or `skipped:<why>`, such as `skipped:no_database` when the database
  `cdc_deploy` doesn't exist) and `deploy_rows_removed` per table. Each table is one
  statement; a `partial` cleanup leaves the source deleted, and running the Flight again
  (`already`) continues it.
- **The secret:** a role with `REPLICATION` that owns the publication and the heartbeat. Use
  `max_runtime_sec` 600 (the deploy's default). `deploy_flights.py` refuses less than 300: the
  run waits up to 120 s for the ingest lease, turns off its Flights' schedules (up to 40 s), then removes the
  `cdc_ops` rows (up to 60 s for the run logs) before its audit row is written. Afterwards, remove the source from your deploy files. The Flights
  stay deployed with their schedules off: see [Removing leftover Flights](#removing-leftover-flights).
- **Its Flights' schedules are turned off,** after the source reads `deleted` and before its `cdc_ops` rows go. The
  Flights themselves are kept. For each of the source's rows in `cdc_ops.flights`, other than the running "Delete
  source" Flight, the run checks with `MD_GET_FLIGHT` that the Flight exists, has the row's name and is owned by the
  Flight's owner (`current_user`: the identity the Flight runs as, not whoever started the run). It then turns an active schedule off with
  `MD_UPDATE_FLIGHT(schedule_cron := '')`. A turned-off schedule reads `DISABLED` and keeps its cron. The result's
  `flights` lists each Flight with `unscheduled`, `was_unscheduled`, `skipped:<why>` (`self`, `missing`, `renamed`,
  `owner`) or `failed:<Type>`; the dry run lists the ones it would turn off in `would_unschedule` (shown, not part of
  the preview's promise). This is best effort: it never changes the deletion's status. A Flight whose schedule
  couldn't be turned off keeps the source's `cdc_ops.flights` rows, so running the Flight again (`already`) retries
  it; `next_steps` names it. The step has a 40-second budget, a hard cap: a Flight starts only if its lookup and
  update fit, and the ones left are `failed:Deadline`, for a re-run. A deploy that started before the deletion may restore a schedule: running the Flight
  again turns it off.
- **Reusing the id** (not recommended: a deleted source id is final): `deploy_flights.py`
  refuses a deleted source. Drop the source's store schema and recreate it (preflight
  registers it again) first. Then `--reuse-deleted-source <id>` clears the tombstone with the
  deploy's `cdc_ops.flights` write, after the plan shows `clear deleted-source record for
  <id>` (in its digest too). The deploy refuses while the store still reads `deleted`, or
  when it can't read the store.

- **The change log is kept:** the drop list is unchanged, PostgreSQL
  objects only; the change log and every mirror are kept. The preview also covers the
  source's epoch and whether a unit is open (a unit opening or closing in between needs a
  new dry run), but not its checkpoint: an ingest run in between doesn't stale it.


### Removing leftover Flights

The "Delete source" action turns off the schedules of a deleted source's Flights and keeps them. To delete them as
well:

1. Check that `cdc_ops.main.deleted_sources` lists the source.
2. List its Flights: the union of `result.flights` (command, name, id) over the source's real-run delete-source rows in
   `cdc_ops.main.audit` (`action = 'delete-source'`, `dry_run = false`). A re-run after a clean deletion lists none,
   so take every row. Add the source's rows in `cdc_ops.main.flights` while they remain.
3. Delete each one by id with `MD_DELETE_FLIGHT`, after checking its name with `MD_GET_FLIGHT`. Delete the "Delete
   source" Flight last.
4. Deleting a Flight also deletes its versions, runs and logs, and they can't be recovered. The `cdc_ops` audit keeps
   the actions' results.
5. Never delete the "Notifier" Flight or the "Setup" Flight (each serves the whole org) or another source's Flights.

The agent beside the Dive follows these steps when the user asks: its Agent guide's "Removing leftover Flights" row,
on the Overview and in each source's guide, is the one exception to its rule against changing a Flight.

### The table-membership Flight

Adding and removing a table is its own Flight, `cdc-<src>-table-membership`, because
it needs the source's PostgreSQL secret (as the epoch and delete-source Flights do). The
table-action and quarantine Flights never hold it.

```sh
uv run python scripts/build_flight.py table-membership out/table_membership.py --package <SHA> \
  --source <source_id> --backfill-flight <uuid> \
  [--slot …] [--publication …] [--heartbeat …] [--dsn-env CDC_PG_DSN] \
  [--database cdc_internal] [--mirror <source_id>_mirror] [--ops-database cdc_ops]
```

| `CDC_ACTION` | Inputs (every other input must be blank) | Effect |
| --- | --- | --- |
| `add` | `CDC_TABLE` | Registers a table that's in the publication (or adopts, re-activates or relabels it; see `cdc-flight-tables add`), then starts its backfill. A relabel keeps its mirror and starts nothing. It never alters the publication |
| `add`, append mode | `CDC_TABLE`, `CDC_MODE=append`; `CDC_IGNORE_DELETES=1` optional | Registers a keyless table for insert-only capture (below), then starts its exact snapshot backfill, when the backfill Flight runs a release that takes one. Otherwise, or for a table over the size limit, the next step is the table action `start-from-log` |
| `remove` | `CDC_TABLE`; `CDC_FORCE=1` and `CDC_CONFIRM=REMOVE <table>` for a table that still exists | Stops capturing the table and releases its pins. The mirror table is kept |

Append mode (`CDC_MODE=append`, CLI `--mode append [--ignore-deletes]`) is for a table
with no primary key or replica identity index. Its checks, in the order the owner fixes
them:
1. The table has a key → add it keyed instead. The key is read from PostgreSQL.
2. It has a unique index that PostgreSQL accepts as a replica identity: unique, valid, not
   deferrable, not partial, plain columns only, every column `NOT NULL`. Then capture it
   keyed instead. The refusal gives `ALTER TABLE … REPLICA IDENTITY USING INDEX …`, smallest
   index first.
3. It's partitioned (refused), unreadable, or its identity isn't `FULL`. Run
   `ALTER TABLE … REPLICA IDENTITY FULL` **before** `ALTER PUBLICATION … ADD TABLE`. A keyless
   table published without FULL makes its own UPDATE and DELETE fail on the source.
4. It isn't in the publication.
5. It's registered and captured or held. Only an unmanaged row (published, seen by ingest),
   a removed row or no row qualifies.
6. **Version stamps.** Every Flight that runs a keyed path (apply, backfill,
   table-action, table-membership, quarantine) must run this release or a later one.
   Each records it on every run in its Flight. A command this source has no Flight for is
   declared once: `cdc-flight-tables releases --not-deployed <command>`. A later Flight
   run of that command replaces the declaration. `cdc-flight-tables releases` lists each
   command as stamped, not deployed or missing. A Flight created later from a release
   older than the guard isn't detected, the same as any rollback to one.

What an append table does:
- Every INSERT becomes one mirror row, and duplicate rows stay duplicates. The mirror has
  no primary key. `_cdc_commit_lsn` and `_cdc_event_ordinal` name each row.
- An UPDATE holds the table `needs_action` before its whole unit (`append_update`).
  So does a DELETE (`append_delete`), unless the table was added with
  `CDC_IGNORE_DELETES=1`. Then DELETEs are skipped and counted in `cdc_ops.apply_status`
  as `deletes_ignored`, and the mirror means "every row inserted".
- To clear such a hold, use the "Resync" action: an exact re-snapshot (below), which holds again if
  the table keeps changing rows. Or the "Quarantine" action for the unit (a recorded gap until a resync:
  the unit's inserts go with it), or the "Start from log" action again (a new generation at the
  current position). The old mirror is kept under another name, at most one per table.
- A TRUNCATE empties the mirror in place, under `ignore_deletes` too. Only the rows
  inserted after it remain. `last_truncate_lsn` shows the last one.
- ADD COLUMN works, with earlier rows NULL. A drop, rename or type change holds, as for a
  keyed table.
- A key that appears later changes nothing: the table stays insert-only. To capture it
  keyed, use the "Remove" action, then the "Enable" action.
- Identity changed away from `FULL` holds the source table (`append_identity`) until it
  is `FULL` again. That clear needs no resync, because every insert carried every column.

**The exact snapshot backfill.** A keyless table has no key to chunk
by, so its backfill reads **one** PostgreSQL snapshot in **one** run:
- It creates a temporary logical replication slot with an exported snapshot. The
  snapshot holds every transaction that committed before the slot's consistent point C;
  catch-up appends the table's logged changes from C on. Nothing is read twice and
  nothing is missed. The slot's connection closes as soon as the snapshot is imported,
  which drops the slot.
- **Size limit:** `CDC_APPEND_SNAPSHOT_MAX_BYTES` (backfill Flight config), compared with
  `pg_table_size` (heap and TOAST). The default, **1 GiB, is provisional** until the copy
  rate is measured. A larger table is refused with "use start-from-log, or raise the
  limit". A run that can't finish the copy fails the generation, and the next attempt
  starts over.
- **What the source owner provides:**
  - the backfill Flight's role needs replication capability (as ingest's does; on RDS,
    the `rds_replication` role), since it creates the slot;
  - one free replication slot and one free walsender while the copy starts;
  - a direct connection, or a session-mode pooler: transaction-mode PgBouncer breaks
    `SET TRANSACTION SNAPSHOT` and drops the connection's settings;
  - `old_snapshot_threshold = -1` on PostgreSQL 13–16 (the default).
- **What it costs the source:**
  - The copy's transaction holds the database's xmin horizon for the whole copy, so
    VACUUM can't remove dead rows anywhere in that database meanwhile.
  - A TRUNCATE of the table waits behind the copy (it needs ACCESS EXCLUSIVE), and later
    queries on the table queue behind it. Schedule the backfill away from truncates, or
    give the source's TRUNCATE a `lock_timeout`.
  - Creating the slot waits for transactions already running. After 300 s the
    generation fails; `pg_stat_activity` and `pg_prepared_xacts` show what held it.
- Snapshot rows have a NULL `_cdc_commit_lsn` and `_cdc_updated_at`, and their row
  number as `_cdc_event_ordinal`. `cdc_ops.backfill_status` shows L (`pin_lsn`), C
  (`snapshot_lsn`) and H (`marker_lsn`); a refused run's reason is in
  `cdc_ops.backfill_runs.detail`.
- An UPDATE, or a DELETE without `ignore_deletes`, after C fails the generation, as do a
  schema change apply would hold on, a catalog hold recorded during the backfill, and a
  held source table. A catalog change that ingest only detects after the backfill's end
  marker passes it: apply then holds the new mirror at once, and a resync clears it.
- The add starts the snapshot only when the backfill Flight's release stamp says it can
  take one; with an older backfill Flight the next step stays the "Start from log" action.

`CDC_IGNORE_DELETES=1` is only for append mode. Preflight's `no_key` message gives the same
advice: the unique-index statement first, otherwise the FULL statement.

- **The secret.** `--dsn-env` bakes the *name* of the variable that holds the DSN,
  never the DSN itself. Attach that secret to this Flight only.
  - Only `add` reads PostgreSQL, through the catalog: is the table there, valid and in
    the publication? `remove` never connects.
  - **One role by default:** the same secret as preflight, ingest and backfill (pass
    their variable to `--dsn-env`; with no flag it is `CDC_PG_DSN`, ingest's default
    too). `add` checks that the role it connects as can `SELECT` the new table, so grant
    the replication role `SELECT` on a table before adding it: the same grant backfill
    needs to read it. With one role, a passing `add` also proves backfill can read the
    table. This is safe because, like every action Flight, only its owner runs it (no
    `RUN` grants).
  - **Optional hardening, two roles:** give this Flight a read-only role's secret instead
    (`SELECT` on the tables it may add, nothing else, never the replication role), so a
    leaked membership secret can't open a replication stream. It costs one more role
    and one more MotherDuck secret, and `add`'s check then tests the read-only role, not
    the one backfill reads with: grant `SELECT` on the new table to both roles.
- **A forced remove needs the typed confirmation** `REMOVE <schema.table>`, matched
  exactly. It stops capturing a live table, and only a re-add plus a full backfill
  undoes it.
- **It waits for the ingest lease.** Add and remove run under the ingest lease, which a
  scheduled ingest run holds for most of its runtime. A real run waits up to 2 minutes
  for it, then reports `busy` without spending its preview. Set this Flight's
  `max_runtime_sec` well above that wait plus the action (300, for example), so the
  runtime never cuts the wait short.
- **Previews live in `cdc_internal`** (`<source_id>.previews`), the database these
  actions change. This Flight creates the table on first use, and never creates the
  source's schema: before preflight, it refuses.
- **Before any write**, a real run checks its preview read-only. A stale click therefore
  changes nothing, not even the apply fence or a relabel's mirror rename. It then spends
  the preview in the same transaction as the registry change.
- **If the backfill doesn't start after an add,** the table *is* added, so don't add it again:
  use the "Start first copy" action (`start-snapshot`) on the table, or "Resync" if it already
  has a replica table. Without the [rebuild queue](#the-rebuild-queue) the run reports
  `failed`. With it, a failed start is `done` and the rebuild waits in the queue, so there's
  nothing to run; the run reports `failed` only if the rebuild can't be queued.

- **Unit boundaries:** a change takes effect only at a
  complete-unit boundary.
  - While an open unit holds durable frames, `add` and `remove` report `busy` (result
    `drain_required`, exit 3) and change nothing: no preview is recorded on a dry run, and
    none is spent on a real one. Let ingest drain the unit, then run a new dry run.
  - The preview covers the source's epoch and its configuration revision, not its
    checkpoint: ingest runs completing units between the dry run and the real run (every
    run on a syncing source) don't stale it. The real run checks the boundary itself, under
    the ingest lease, and registers at it.

### Config is input, and owner settings aren't config

`MD_RUN_FLIGHT` and the Dive can override any key a Flight declares. So an action Flight
declares **only its action's inputs**, each with a `""` default, which means unset:
- table-action: `CDC_ACTION`, `CDC_TABLE`, `CDC_EXPECTED_STATE`,
  `CDC_EXPECTED_BLOCKED_LSN`, `CDC_CONFIRM`, `CDC_DRY_RUN` and `CDC_PREVIEW_ID`;
- table-membership: `CDC_ACTION`, `CDC_TABLE`, `CDC_FORCE`, `CDC_CONFIRM`, `CDC_MODE`,
  `CDC_IGNORE_DELETES`, `CDC_DRY_RUN` and `CDC_PREVIEW_ID`. A table-membership Flight
  deployed before `CDC_MODE` existed lacks those two keys, and `deploy_dive.py` reports it
  as an older build until it is redeployed;
- every action Flight (table-action, table-membership, quarantine, epoch,
  delete-source) also declares the optional `CDC_REQUEST_ID` (see [Audit](#audit)).

- **The owner's settings are in the stub,** as the `OWNER` literal, never in config:
  - the source and its databases;
  - the operations database;
  - the backfill and compaction Flights it may start.

  No run can name another database, table list, threshold or Flight.
- **Every input is checked before any connection.**
  - A table is `schema.table` and must be registered. It's matched by name and bound
    as a parameter, never interpolated.
  - States, LSNs, flags and ids each have a fixed format.
  - A key the action doesn't use must be blank.
  - A refusal names the key, never the value.
- **Config is visible to the whole org.** Put nothing secret in it; table names and
  LSNs are fine.
- **A started Flight gets config this Flight builds:**
  - for a resync: exactly `CDC_BACKFILL_TABLE` (the registered name) and
    `CDC_BACKFILL_START=1`;
  - for compact-now: nothing;
  - once the source uses the [rebuild queue](#the-rebuild-queue), for a rebuild: exactly
    `CDC_BACKFILL_WORKER=1`. The table is in the queue, not in the config.

  The backfill and compaction Flights' own owner settings stay in force; their
  compaction thresholds are never passed through.

### How an action runs

```mermaid
flowchart LR
    A["Owner chooses an action in the Dive<br/>(types the confirmation first, if it needs one)"] --> B["Dry run"]
    B --> C["Preview: what would change<br/>(expires after 15 minutes)"]
    C -->|Owner confirms| D["Real run"]
    D -->|another run holds the lease| W["Busy or waiting:<br/>run it again"]
    D --> E{"Preview still valid?<br/>unused, under 15 minutes old,<br/>nothing it depends on changed"}
    E -->|yes| F["Change applied"]
    E -->|no| G["Refused: run the dry run again"]
    F & G --> H["Result in the Dive,<br/>audit row in cdc_ops"]
```

**Destructive actions need a typed confirmation**, compared exactly: the "Quarantine", "Recover
slot", "Skip to LSN" and "Delete source" actions, and a forced "Remove" action.

**A run is refused if anything its preview depended on has changed**: the table's state, its
generation, the epoch, or the blocked change. Run the dry run again.

**Busy** means another run holds the table's lease, so try again. **Waiting** (epoch and
delete-source) means it couldn't finish yet and changed nothing it can't finish later:
delete-source while an ingest reader is still attached, epoch when a PostgreSQL wait (such as a read
replica's new slot waiting for the primary) ran out. Run it again.

### Dry run first

Every real run needs a preview: first run the action with `CDC_DRY_RUN=1`, then run it
again with `CDC_PREVIEW_ID` set to the dry run's run id.

**The dry run** reads and validates, and records a row in the `previews` table of the
database the action changes: the mirror's `_cdc.previews` for table-action, and
`cdc_internal`'s `<source_id>.previews` for table-membership.
It takes no lease, and the preview row is its only write, apart from creating any
missing `_cdc` tables on first use (every run initializes the mirror, so an older mirror
gains `previews`). After that commit, a separate best-effort statement deletes previews
older than a day.

The preview is a hash over:
- the action;
- the table;
- the parsed inputs (LSNs as numbers, so `0/5a` and `0/5A` match), except accept-types'
  `CDC_CONFIRM`: its dry run returns the literal and only the real run sends it. The
  literal's digest and the `type_digest` decision field bind the change. Every other
  confirmation is hashed, so a real run repeats its dry run's text exactly;
- the action's **decision fields** as read:

| Action | Decision fields |
| --- | --- |
| pause, resume | state, generation, epoch |
| retry | state, generation, epoch, blocked commit |
| resync | state, generation, active backfill |
| resync-all | the eligible `needs_resync` tables, and whether the source uses the rebuild queue |
| cancel-rebuilds | the table (or all), the newest ask it covers, and the first copies not yet queued |
| compact-now | none |

This table summarizes; `flights/actions.json` lists every action's decision fields, for all
five Flights, as the code hashes them.

The lease token and the applied checkpoint are shown but not hashed, so an apply run
between the dry run and the click doesn't invalidate the preview.

**The real run** spends the preview with one compare-and-set:

```sql
UPDATE previews SET used_at = now()
WHERE id = ? AND action = ? AND inputs_hash = ? AND used_at IS NULL
  AND created_at > now() - INTERVAL 15 MINUTE
```

That runs against the hash of what the real run reads now. No matching row means
`refused`, with "no matching unused preview from the last 15 minutes; run a dry run
again (<reason>)": no such preview, another action's, already spent, older than 15
minutes, or what changed since the dry run, from the decision the preview stored
([actions-api.md](actions-api.md#the-preview-dry-run-then-real-run)). Each kind of action spends it differently:

- **pause, resume and retry** spend it inside the action's own transaction: guard,
  spend, state change, audit row. A failure rolls all four back, so the preview stays
  unspent. So does a busy table.
- **resync, start-snapshot, resync-all and compact-now** spend it and write their audit row
  in one transaction, commit, and then start the other Flight. If starting fails, the run
  reports "trigger failed; the preview is spent; run a new dry run". With the
  [rebuild queue](#the-rebuild-queue), the three rebuild actions store the rebuild in that
  same transaction, so a failed start is `done` and the rebuild waits in the queue.
- **cancel-rebuilds** spends it in the transaction that records the cancel.

### Audit

- **pause, resume and retry** write a row to the mirror's `_cdc.runs`
  (`<action> by <actor>`), in the action's transaction.
- **resync, start-snapshot and resync-all** write that row with the preview. Without the
  [rebuild queue](#the-rebuild-queue), their `done` means the backfill was **started**: the
  backfill Flight can still refuse the table (for example when its owner set `CDC_TABLES`
  without it), so check the started run. With the queue, `done` means the rebuild was
  **stored**: check `backfill_requests`.
- **The spent preview** itself records `used_by` (the run id) and `actor`. For
  compact-now, which changes no table, that's its record.
- **`cdc_ops.audit`** then gets a best-effort copy of every run's inputs and result.

**Request id.** Every action Flight accepts an optional `CDC_REQUEST_ID`: 1–64 characters
of `A-Z`, `a-z`, `0-9`, `_` and `-`, checked with the other inputs before any connection.
It's copied to `cdc_ops.audit.request_id` on every run that reaches the audit copy, dry
run and real run alike, whatever the result (`would`, `done`, `refused`, `busy`, …). It
isn't part of the preview: a real run may carry a different request id from its dry run.
The Dive uses it to match a click to its preview and result rather than assuming its run
id. It isn't a security control (actions are owner-only). A run refused for an invalid
input, including an invalid request id, exits before connecting and writes **no** audit
row: the Dive sees a failed run and no audit row for its request id.

**Who ran it.** Inside a Flight run, `current_user` is the Flight's **owner**, not whoever
started the run.
- **The lookup:** before acting, each action Flight looks up its own run in
  `MD_LIST_FLIGHT_RUNS` (`started_by_name`), using the owner's token.
- **Where it's written:** the actor is then `flight:<owner> (started by <name>)`. That actor is
  written **in the action's own transaction**, in the `runs` row, `previews.actor` and the
  quarantine row. `cdc_ops.audit.started_by` gets a copy.
- **Its bounds:** the lookup is best effort and bounded to 5 seconds, by interrupting the query.
  If it fails, the actor is just `flight:<owner>`. The `whois` progress line says so, and the
  run id, recorded with every row, still joins to the Flight's run list.

### After an action

After every run whose audit copy was written, whatever its status, the Flight runs
`CREATE SNAPSHOT OF cdc_ops` once. The Dive's next `REFRESH DATABASE` then shows the
result: a `done`, a dry run's preview id, or a `refused`/`busy` answer. It never runs on a
timer. It's skipped when the audit copy wasn't written, for example when `cdc_ops`
doesn't exist yet.

### Concurrency

- **Two actions on one table:** they serialize on the apply lease and the preview
  compare-and-set. The second is `busy`, or refused because the state moved.
- **An action during an apply run:** apply takes every table's lease at the start of
  its run and steps the tables a page at a time. So an action on a table that the run is
  still applying reports `busy` until that table finishes in the run, not only while
  one table is being applied. A table that is caught up or held releases its lease at
  once. Backlogged tables share each run's budget, so more of them end a run `capped`
  in `apply_runs` and the Dive: each advances every run instead of one table draining
  first.
- **compact-now during a scheduled compaction:** the second run exits `busy` (exit 0)
  before it expires or drops anything. It writes only a `busy` row to the compactions
  ledger and `last_busy_*` in `cdc_ops.compaction_status`. A lease that expired is taken
  over.
- **resync on a table with a running backfill:** refused. Without the queue, two resyncs that race
  past that check both start a backfill, but a backfill start claims the table's one
  active generation (`_cdc.backfills` is keyed by table), so only one generation runs.

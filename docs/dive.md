# The operations Dive

`dive/` is a MotherDuck Dive that shows Postgres → MotherDuck replication from the status the
Flights write to `cdc_ops` ([operations.md](operations.md)). It is organized around sources and
tables, not Flights: the Overview lists every source with its tables, problems first; a source
opens its Source page; a table opens its drawer. The runbooks in [runbooks.md](runbooks.md) start
from its screens.

Only the Flights' owner can act, through the action panel (see [Actions](#actions)); every
other viewer sees it read-only. The Dive never writes: the action Flights do.

## Data access

- **The Dive reads a share of `cdc_ops`, and one public URL (below).** Its `REQUIRED_DATABASES` names that share
  under the alias `ops`, and every query reads `"ops"."main".<table>`. It never reads
  `cdc_internal`, the stores or the mirrors. `tests/test_dive_queries.py` runs every query
  with only `ops` attached and checks every table reference.
- **One read outside the share: PyPI's latest release.** To flag a newer release (see
  [Package version](#package-version)), one query reads the package's public JSON from PyPI,
  `https://pypi.org/pypi/motherduck-cdc-flight/json`, with `read_json`. It runs on the
  viewer's Duckling, because the Dive's sandbox blocks browser requests outside MotherDuck. It
  sends PyPI nothing but that request, runs once each time the Overview or a Source page opens
  (not on the minute's refresh), and when it fails the Dive shows no flag and nothing else
  changes. No other URL is read; the same test checks this query reads only that one.
  - **A 5 s give-up, in the browser.** A screen that has no answer after 5 s shows no flag, and
    an answer that arrives later doesn't turn it on until the screen is opened again. The
    Duckling's request isn't cut short: when PyPI never answers, it waits for DuckDB's own HTTP
    timeout and retries (minutes, at the defaults) as one idle request. It blocks nothing: the
    screens' other queries run beside it at their usual speed. The Dive changes no session
    setting such as `http_timeout`, because DuckDB can't scope one to a single query.
- **The share must be `UPDATE AUTOMATIC`.**
  - Otherwise viewers see the snapshot taken when it was created, and every Flight turns
    stale.
  - Even with automatic updates, viewers lag the Flights by about a minute. Every staleness
    threshold is well above that.
- **Who sees what:**
  - The Dive and the share are viewable by the whole org.
  - Viewers see source ids, table, slot and generation names, LSNs, exception types and
    action inputs, but no row data.
  - `audit.token_user` is the Flight owner's MotherDuck user name, an email address, and is
    visible to the whole org.

A fresh `cdc_ops` gets every table on the first status report (including
preflight), so no compaction run is needed before its queries can bind. Reporting
is best effort; deployment also creates missing tables and columns before its
precheck. See [operations setup](operations.md#deploying).

## Screens

The view (screen, source, open table, filters) is kept in the Dive's state, so a copied link
reopens it. The tabs are Overview, Sources and Help; Tables and Activity are hidden until
they're designed (an old link to either opens the Overview). When the Dive is narrow (a
MotherDuck sidebar or the AI Chat panel open), each table row stacks: status, table and
action, then the details, then Last updated. On a phone (from 320 px wide) nothing scrolls
sideways: the gutters narrow, a table row puts its status and action above the table, and
the Source page's rows of fixed columns (slots, pins, the drawer's History) stack.

| Screen | Shows | Reads |
| --- | --- | --- |
| **Overview** | "Status as of" (the newest status any Flight wrote); one card per source, problems first: its status and headline, last sync and its usual interval (and a newer release, when there is one), WAL limit used; its tables, problems first, with status, details, Last updated, 28 sync marks of 6 h and changes over 7 days. Filters: one source, only issues. Above them, a card per source being set up (a failed setup stays until it's done or deleted; a done one until its first sync), linked to its Setup page. | `tableStatus`, `sourceStatus`, `syncMarks`, `statusAsOf`, `sourcePackages`, `latestRelease`, `setupStatus` |
| **Setup page** | One source's setup, from the Setup Flight's public progress (`cdc_ops.setup`): the four steps (1 the answers, 2 the server, 3 the database and the secret, 4 the approval and start), where it stands, who acts next and the next step; the connection test's and the database check's results (never a host, database or user); for the owner, the buttons for that step: "Test the connection" (one run), "Check the database" and "Plan and start" (each a preview, then a run; the plan's preview lists what the start will do); the setup guide. At done, it links to the Source page. | `setupStatus` |
| **Sources** | The same cards, collapsed. With one source, its Source page. | the same |
| **Source page** | The registered packages and any newer release (see [Package version](#package-version)); the pipeline (Postgres, Ingest, Change log, Apply, MotherDuck replica); WAL limit and slot, with every slot (current, pending, leftover: the last two keep retaining WAL) and 7 days of retained WAL; recovery progress while a recovery runs; the tables, then those not enabled; the Queued rebuilds card while any rebuild is left to do or blocked; change log retention and its pins; the setup check (preflight, TLS); the danger zone's context. A read replica source (see [Read replica sources](#read-replica-sources)) also shows the Read replica card. | the above, `sourcePipeline`, `sourceSlots`, `walHistory`, `sourcePins`, `sourceSetup`, `tls`, `sourceStandby`, `sourcePackages`, `latestRelease` |
| **Help** | How actions work; operating through the agent, with the Agent guide's eight rules for every viewer and each source's full guide (its Flights, actions and placeholders) for the owner; a runbook per table status (what it means, from the drawer's help text, the first step and the other options); source problems and their runbooks. Text in `dive/src/runbook.ts`. | the agent guide query per source |
| **Logs** | One source's log lines (`run_logs`), grouped by run, with filters; see [Logs](#logs). Linked from the Source page, its Pipeline card, and the table drawer. | `runLogs`, `logsSetting`, `lastRuns` |
| **Table drawer** | The table's status, details and fixed help text; its fix options (read-only); backfill progress; sync marks; gaps and quarantines over 30 days; its retention pin; its action history, each run linked to its log lines; technical details (epoch, generation, LSNs). | `tableStatus`, `syncMarks`, `tableGaps`, `tableHistory` |

### Logs

Each Flight run's structured log lines, from `cdc_ops.main.run_logs` (written when a Flight's
stub was built with logs on: the deploy file's `[logs]`, [operations.md](operations.md)). A run
writes its lines in one batch when it finishes, so a run still going has none yet, and a killed
run has none at all. The screen says so under its heading.

- **Where:** a Logs screen per source, kept in the Dive's state like the other views. It's
  opened from "Logs" on the Source page's line under the name; "Last run’s log lines" on the
  Pipeline card's Ingest and Apply boxes (the newest run of each); "Log lines for this table,
  last 24 h" in the table drawer; and "This run’s lines" on each action in the drawer's History.
  A run opened from elsewhere is found whatever its age, within the source's retention: the
  window doesn't apply to a run.
- **Filters:** Window (1 h, 24 h by default, or 7 d, capped at the source's retention),
  Command (All, ingest, apply, backfill, compact, actions, preflight), Show (Events, Warnings,
  Results, Notes; Timings off by default), "Failed runs only", and a removable chip for the
  table or run it was opened on. With a run chip set, Window isn't shown: it doesn't apply.
- **Rows:** grouped by run, newest run first, each run's lines in order, 500 lines a page, then
  "Older lines", and "Newest lines" back to the first page once paged (also after a failed
  read). A run's header has its command, time, status (from its result line), line count, and
  the Flight's name with the Flight run id to copy (MotherDuck has no documented link to one
  run). Each run's lines sit under the heads Time, Kind, Step (the run_logs `node`), Status,
  Table and Details (the line's fields); on a narrow screen each line, and the heads, stack
  Table and Details under the other four. A warning shows its message template with `?` for
  each value the capture dropped, its error type, and "Details are in the Flight’s run log."
- **States:** Loading; "Logs are off for this source…" when the deployed setting is off
  (`flights.logs_enabled`); "No log lines in this window." when it's on. When the setting is
  unknown (a source not redeployed since the setting was added, or a `flights` table without
  the column), the empty line also says logs may be off. A failed run opened from elsewhere
  that wrote nothing says it was killed or failed before it connected, but only when logs are
  known to be on; otherwise the off or unknown line shows. A run whose meta line
  counts a redacted value gets a **Redacted** badge asking for a report to MotherDuck support,
  since it means a code path logged something it shouldn't; dropped lines (over the per-run
  limit) are counted under the header.

### Package version

Each source's registered packages come from `cdc_ops.flights`, one row per Flight
(`package_version`, and `package`, a release or a commit;
[deploy_flights.py](flights.md#deploy-a-sources-flights) writes them).

The Source page shows **Registered package** and its version when every Flight records the
same one, **Mixed packages** with each package's Flights when they differ, and **Registered
package unknown** when none records a version. When a newer release is available, the version
link opens that release’s PyPI page; ‘How to upgrade’ opens the [upgrade guide](upgrading.md)
then, and whenever the packages are mixed. The Overview card shows only "mixed packages" and the newer release.

Above the cards, the Overview says **Sources are registered with different packages**, with the
sources on each, when they don't all record the same one (a rollout that is only partly done).
Sources whose own Flights are mixed count as one group, "mixed": if every source is mixed there
is no line, and each card says "mixed packages". Both
pages say **Couldn’t read the registered packages** when the read fails: that isn't the same as a
source with no package.

- This is the deployment's record, not a check of the live Flights: an upgrade interrupted
  before it was recorded still shows the old packages.
- **Newer** means a greater X.Y.Z than a registered `package_version`, so a commit that already
  carries the next version isn't flagged. When PyPI can't be read, the version shows without a
  flag. A source with no `flights` rows (deployed before the table existed) shows no package.

**Wording on screen:** "replica", never "mirror"; "Blocked", not "held"; "WAL limit", not
"slot", on the Overview, which also keeps LSNs, `wal_status` and epochs off. Sources show
"Last sync" (the newest ingest run); tables show "Last updated".

**Times** read `YYYY-MM-DD HH:MM:SS TZ` in the viewer's time zone. Queries return epoch
seconds and the browser formats them. Last updated is a commit time on the source database's
clock (its tooltip says so).

### Table status

Each table's status is decided in SQL (`tableStatus` in `dive/src/queries.ts`), first match
wins; `dive/src/model.ts` fills the fixed details text. The states behind these statuses, and
what moves a table between them, are in [tables.md](tables.md#table-states).

| Status | When | Details |
| --- | --- | --- |
| (left out) | the registry removed it | |
| Not enabled | in the publication, never added (registry `unmanaged`) | In publication, not enabled · First seen {ts} |
| Needs action | registry hold `append_identity` or `append_partitioned` | Can’t capture as insert-only: its replica identity isn’t FULL / the table is partitioned |
| Needs action | any other registry hold (dropped, renamed, no key, …) | Blocked by the source: {reason}: {detail} |
| Rebuilding | `needs_action` with a resync running (a keyed table's backfill, or an insert-only table's re-snapshot), beside its held replica; if it fails, the table reads Needs action again | as Rebuilding below |
| Needs action | `needs_action`, detail `append_update: …` / `append_delete: …` | A row was changed / deleted in an insert-only table · Blocked since {ts} ({age}) |
| Needs action | `needs_action`, detail `column '<c>' changed type …` | A column changed type: {c} · Blocked since {ts} ({age}) |
| Needs action | `needs_action`, an insert-only table's catalog-check detail | Source table changed: {reason} |
| Needs action | apply stopped on a failed batch (`needs_action`) | Sync failed: {apply_status.detail} · Blocked since {ts} ({age}) |
| Rebuilding | `needs_resync`, or an add or resync, with a generation snapshotting or catching up | Backfill · {done} of ~{total} chunks · Started {ts} by {who} ({action}) |
| Needs action | `needs_resync` and its newest generation failed | Rebuild failed: {error} · Newest backfill run {ts} |
| Rebuild pending | During a recovery: `needs_resync`, or still `live` before apply marks it, on an epoch behind the source's (the larger of ingest's and the one the last done "Recover slot" or "Skip to LSN" began, from its audit row); never an insert-only table, which needs its own Resync | Waiting for a rebuild |
| Rebuild pending | its queued rebuild (`cdc_ops.backfill_requests`) is `queued`; a queued rebuild's state decides the line, over apply's state and the generation | Queued ({n} ahead) |
| Rebuilding | its rebuild is `running`, waiting to retry (`retry_wait`) or `cancelling` | Backfill · {done} of ~{total} chunks, Waiting to retry, or Stopping the rebuild |
| Needs action | its rebuild is `blocked` | Rebuild blocked: {fixed text for its reason code} |
| OK | `needs_resync` or `needs_action` on a row apply wrote before the table's newest generation was published: the rebuild is done and apply hasn't run since | — |
| Needs action | `needs_resync`, a keyed table's catalog-check detail | Source table changed: {reason} · or "Resync waits for the next ingest run" |
| Needs action | `needs_resync` otherwise | Needs resync: {detail} |
| Paused | paused (Needs action within 24 h of its pin's estimated expiry) | Paused · retention expires in {left} · Paused by {who} {ts} · est. expiry {ts} |
| Needs action | no replica yet: its first copy failed | Rebuild failed: {detail} |
| Rebuilding | no replica yet: registered, no generation and no refused first snapshot, within 30 minutes of its first `apply_runs` `awaiting_generation` row (setup's start starts the backfills right after its first apply) | Waiting for its first copy |
| Needs action | no replica yet otherwise: a refused first snapshot, or registered with no generation past those 30 minutes (`apply_runs` `awaiting_generation`, or a current `not_started` row) | Not started: {refusal} |
| Unknown | an apply state the Dive doesn't know | Unknown state: {state} |
| Waiting | its source's sync stopped: ingest or apply failed or stale ([Health](#health)), slot lost or missing, or source deleted | Source sync stopped |
| Stale | not caught up for longer than apply's own staleness limit (Needs action past 24 h) | Stale over {age} |
| OK | otherwise | — |

- **Caught up:** the table's `(epoch, applied_lsn)` reached ingest's `(epoch, checkpoint_lsn)`.
  It means every logged change is applied, not that the replica table equals the source table:
  Most DDL that writes no logical changes (ADD COLUMN with a DEFAULT, ATTACH or DETACH
  PARTITION, a replaced primary key, a source type change) holds the table. A same-type
  `USING` rewrite still leaves a table that reads OK and differs until a resync. Each table is caught up on its own, with no atomicity across tables.
  See [operations.md](operations.md#current-as-of).
- **Why a table is held** is `apply_status.hold_code` ([operations.md](operations.md#hold-codes)), each
  code mapped to a state by `HOLD_CODE_KIND` in queries.ts (`test_every_hold_code_has_a_dive_state`).
  A registry code there counts as a hold even before ingest's holds list carries it. A NULL code
  on a held table (an older writer, or a code its writer found stale) falls back to the stored
  text (`apply_status.detail` and the registry hold's reason), the writers' contract with the Dive: `append_update: ` and `append_delete: `,
  `catalog_checks.REASONS` and `APPEND_REASONS` (the codes stay in `cdc_internal`), and
  `column '<c>' changed type`. `test_the_dives_hold_texts_are_the_writers` checks each against
  the source.
- **Insert-only (append mode) tables** carry a tag on the Source page, and the drawer lists:
  DELETEs skipped (`deletes_ignored`, under `ignore_deletes`); emptied by a source TRUNCATE
  (`last_truncate_lsn`); started from the log at S (the table's own `log_incomplete`
  generation's `pin_lsn`): rows inserted before it aren't in the replica; and the previous
  replica kept aside as `<table>__gen_<first 8 hex of the replaced generation>`, with its DROP
  (fully qualified; cdc_ops doesn't name the replica database, so the owner fills it in). cdc_ops can't tell whether it was dropped since.
- **A failed rebuild beside a live replica** (an insert-only re-snapshot) shows in the drawer
  as "Rebuild failed: {backfill_runs.detail}"; a resync refused since the newest generation
  shows as "Last resync refused", or "Resync waits for the next ingest run" for the refusal
  that clears by itself.
- **Behind by** is ingest's `durable_through_commit_ts` minus the table's
  `applied_through_commit_ts`. Each counts only when its `(epoch, lsn)` pair is the row's own
  position; otherwise it is unknown, which never reads stale, and Last updated reads "unknown"
  ("after the first copy" for a table with no replica yet, while its first copy waits or runs).
- **Who** paused a table or started a rebuild comes from the newest real-run `audit` row of
  that action (a recovery's rebuilds: `recover-slot` or `resync-all`), shown as the user name
  before the @.
- **A source's pill** is its own problem first (slot lost, sync failing), then a recovery,
  then the worst of its tables and its WAL limit (Warning from 50 %).
- **A recovery** runs while a counted table's epoch is behind ingest's. Its buckets: rebuilt
  (live at the current epoch), rebuilding, failed and pending. Removed and unmanaged tables
  don't count.
- **WAL limit used** is `retained_bytes / (retained_bytes + safe_wal_size)` of the current
  slot: `safe_wal_size` is what Postgres can still retain before it invalidates the slot. NULL
  `safe_wal_size` is no cap ("disk is the limit"); `wal_status` `lost` or `missing` reads Lost,
  `unreserved` an alarm. It is read once per ingest run; the card shows its age.
  On a read replica (standby) source, `safe_wal_size` and `retained_bytes` are measured from
  the replay position: PostgreSQL's own `safe_wal_size` there is the absolute LSN of the
  limit, because a standby's WAL write position reads 0 ([read-replica.md](read-replica.md#diagnostics)).
- **Sync marks:** per table, 28 marks of 6 h: ok (only ok apply results), some failed, all
  failed, or nothing synced. A failed apply run reached no table, so it counts for every table
  of its source.

### Health

The Flights' health feeds the Source page's pipeline strip and decides when a source's
tables read Waiting.
Each Flight's health comes from its own run rows, never from a snapshot's `written_at`: apply
refreshes `apply_status` even on a run that failed.

| Flight | Read from |
| --- | --- |
| ingest | `ingest_status.status_as_of` (the last leased run) and `last_failure_*`; the cadence comes from `ingest_runs` |
| apply | the newest `apply_runs` row with `table_name` NULL (the run's own row) |
| backfill | the newest `backfill_runs` row (it has no cadence: it runs only while a backfill does) |
| compaction | `compaction_status.run_as_of` and `status` |

Each Flight's run statuses map to health through an explicit list (`STATUS_HEALTH` in
`dive/src/queries.ts`). A status not on the list reads **unknown**, never ok. A change that adds a run status to a Flight adds it to that list. The health
values:
- **failed:** the newest run failed (for compaction, also `invariant`).
- **attention:** apply stopped on held tables (`needs_operator`; the tables show why), or
  compaction is `held` (a published table lost its pin, so nothing more drops).
- **stale:** the newest run is older than `max(floor, 2 × the upper-quartile interval of the
  last 20 runs)`. With fewer than 5 runs, the floor alone applies. The floors are 10 min for
  ingest, 30 min for apply and 26 h for compaction.
  - **Why the upper quartile:** manual runs only ever add short intervals. A burst of them
    (a test, an incident) would pull a median below the schedule, and every scheduled gap
    would then read stale. The upper quartile holds while more than a quarter of the last
    20 intervals are the schedule's.
  - **Apply is never stale sooner than its source's ingest**, because ingest starts apply
    (apply's own schedule, every 10 minutes, is only a fallback). With hourly ingest, apply's
    limit is therefore ingest's 2 h, not apply's 30 min floor.
  - **Needs action when no run succeeds for long:** a stale ingest or apply whose last
    successful run is older than `max(1 h, 6 × the same interval)` (1 h with fewer than 5
    runs) turns the source to Needs action: "No successful ingest for {age}" (or apply). Apply
    is never urgent sooner than its ingest. The Ingest or Apply stage reads "Last successful
    run {age} ago (usually every …)" ("No successful run recorded" when no ingest has ever
    succeeded; the headline then reads "No successful ingest recorded"), and a hint under the pipeline says that runs failing
    before the pipeline starts (installing the package, reading a secret) leave no record
    here, so the Flight's run log has the cause. Compaction stays stale.
- **ok:** none of the above.
- **Busy runs** never set the status or reset staleness: the newest non-busy run does, and
  `busy since` notes a newer busy run. So a crash followed by busy runs, while its leases
  expire, still reads failed.

### Read replica sources

A source captured from a read replica (standby) is one whose `ingest_status.standby` is set
(`sourceStandby`; [read-replica.md](read-replica.md) has the fields and their clocks). The sources
list tags it `Read replica`, and its Source page adds a Read replica card: replay lag, the last
replayed commit (the primary's clock), the upstream connection, the heartbeat and the last run's
end (`drained`: reached the replay position; `capped`: stopped at its runtime cap; other ends show on the pipeline). Every age is
taken at the run's observation, on the read replica's clock.

All of it is advisory: no status but the card's own reads it. The heartbeat is stale when it is
older than 3 × its declared interval, or missing, and reads "stale or upstream unreachable"
(the card warns; the source's status doesn't change). When no WAL receiver is visible (it isn't
running, or the role lacks `pg_read_all_stats`) the upstream reads "unknown", never "unreachable". A slot invalidated by a recovery conflict
(`invalidated_by_conflict`) names its reason in the banner and leads to the "Recover slot" action. The read
replica's backfill waits are `waiting_for_replay` and `waiting_past_replay` (ok) and
`waiting_for_primary` (attention: the primary's DBA may need to act); a table shows each wait
with its fix, and the setup check shows preflight's `waiting_for_primary`.

The card also reads the heartbeat job from the source's last 3 ingest runs (`ingest_runs.standby`).
When all 3 ended `capped` with the same replicated marker, it reads "heartbeat job not running" if
the WAL receiver streamed in each run and its last contact moved forward from the oldest run to
the newest. If any run's upstream contact was unknown, it says it can't tell a stopped job from a
read replica that isn't receiving. Either warns on the card only and replaces the stale heartbeat
line. The marker is compared for equality only, contact against its own clock, and the span uses
the runs' own write times, so no clock is compared with another. A drain, a new marker, fewer
runs, or replay standing still with WAL waiting (paused, or held by a recovery conflict: the
marker can't move then) reads nothing. A heartbeat table shared by several sources can let another source's heartbeat
drain this one's runs, so the signal may not fire there.

### PostgreSQL TLS

The Source page's setup check shows TLS, with a warning when a source is short of
`verify-full` (the target: [flights.md](flights.md), PostgreSQL TLS). It reads the run-row
columns `tls_mode`, `tls_ca` and `tls_in_use` ([operations.md](operations.md#tables)).

- **Every PostgreSQL-connecting writer counts.** TLS is baked per Flight
  (`--pg-ca`), so a backfill or a connecting action built without it can be weaker than
  ingest. The writers are:
  - ingest (`ingest_runs`);
  - backfill (`backfill_runs`);
  - the connecting actions (`audit` rows of `add`, `remove`, `recover-slot`, `skip-to-lsn`
    and `delete-source` that recorded a value).
  - Other actions never connect: their NULLs are left out, not read as unknown.
- **A writer's TLS state is that of its last observed run in its window:** ingest 7 days (its
  retention); backfill and actions 30 days (`backfill_runs` and `audit` are never pruned,
  so an old one-off run can't mark a source forever).
  - The requested mode is the writer's newest row's.
  - The negotiated value is its newest row's that has one, so a run that opened no
    connection doesn't blank it.
- **The states,** weakest first; a source shows its weakest known writer, and the notice
  lists every writer with its time:

  | State | Meaning | Notice |
  | --- | --- | --- |
  | `PLAINTEXT` | a connection opened without TLS (`disable`, or `prefer` falling back) | yes |
  | `encrypted, not verified` | TLS, but requested `require`, `prefer` or `verify-ca` | yes |
  | `requested only` | a mode short of `verify-full`, no connection observed yet | yes |
  | `not yet connected` | `verify-full` requested, no verified connection observed yet (it fails closed) | no |
  | `verify-full (<ca>)` | requested `verify-full` and that run negotiated TLS | no |
  | `unknown` | no TLS-aware run in the window (a pre-TLS build) | no |

- **What a build records** (`preflight.connection_options`): built with `--pg-ca`,
  `verify-full`; without it, the DSN's `sslmode`, else `require` (`disable` for a local test
  DSN). A TLS-aware build never records NULL, so an unverified Flight can't read as
  `unknown`.
- **Audit** shows each action's `tls_mode` and `tls_in_use`, NULL for actions that never
  connect.

### Gaps

The drawer's **Gaps and quarantines** lists the table's quarantined batches and its
expirations over 30 days.
- **A quarantined batch** is listed from two places: the table's own record of its current generation
  (`apply_status.quarantines`, which a rebuild clears), and the "Quarantine" action's real run in the
  `audit` (its unit, kept). A batch the action quarantined is open until a backfill generation created
  after it publishes, then closed, so the resync that rebuilds the table doesn't hide it. A batch with no
  audit row (quarantined from the CLI) is listed without open or closed, while its generation is current.
- **An expiration** is open while the table still serves the expired generation or isn't
  `live`; a resync closes it.

### Queued rebuilds

While any batch of queued rebuilds has one left to do or blocked, the source reads "{R} of {N}
rebuilt · {B} rebuilding · {Q} queued · {X} blocked", counted over those batches. Cancelled ones
aren't counted, and a batch leaves the count once it is finished.

## Actions

The owner acts from the screens, through the **action panel** (`dive/src/action.tsx`, the
design's Action panel): Preview → Confirm → Run → Result, on the source's action Flights
([operations.md](operations.md#action-flights)).

**Where the actions are:**

| Where | Actions |
| --- | --- |
| Table drawer → options | "Retry", "Quarantine", "Resync", "Resume", "Pause", "Remove", and, while the table's rebuild is queued, waiting to retry, running or blocked, "Cancel queued rebuilds" (for a table the source holds, only the source page offers it); for a table not enabled, "Enable", whose form has an optional "Columns to exclude (optional)" field (`CDC_EXCLUDE`). A table held `unverified_schema_change` offers the "Change excluded columns" action instead of "Resync". An option that doesn't apply says why. |
| Table drawer → an insert-only or catalog hold | The "Resync" action first (for an insert-only table an exact re-snapshot; the current replica is kept aside), then the "Quarantine" action (a changed row's batch), the "Start from log" action (no snapshot, rows before it are missing), the "Remove" action. Never the "Retry" action on an insert-only hold. A changed column type suggests no option, because the fix depends on the change: its line names each column's old and new source type when `apply_status.schema_diff` has them. It offers the "Resync" action, the "Confirm type change" action (the table-action Flight takes it, but the panel doesn't send it yet, so the card shows the owner's `cdc-flight-tables` commands), then the "Retry" action. Its agent cue names no action: it suggests asking the agent which fix fits this type change. A not-started table's first copy (the "Start first copy" action) isn't sent from the panel either; meanwhile an insert-only table's card offers the "Start from log" action, and a keyed one waits for the backfill Flight. |
| Table drawer → a column dropped or renamed at the source | The hold line names the missing and new columns (`apply_status.schema_diff`). The "Resolve missing columns" action opens a form before the preview: for each missing column, renamed to a new column of the same type, dropped keeping its old values in MotherDuck (new rows get NULL), or dropped and removed with its values. A new column dropped earlier is marked: a rename onto it discards its kept values. A column whose name has a comma or a colon, or starts or ends with a space, can't be sent to the Flight: the form says so and points to the "Resync" action. The dry run checks the mapping exactly as the next "Retry" action applies it and returns the confirmation the real run sends. Then the "Retry", "Resync" and "Remove" actions; nothing suggested. |
| Table drawer → Excluded columns | The columns excluded at ingest (`apply_status.excluded_columns`), as `'email', 'phone'`, with "Never stored in MotherDuck; the mirror has no such columns." Shown only when the table has any. The owner gets the "Change excluded columns" action here on every registered table, enabled or not: a "Columns to exclude" field prefilled with the current list (blank excludes none), then Preview and Run. Its preview, refusals and results are the Flight's own text, unchanged ([tables.md](tables.md#excluded-columns)). |
| Table drawer → Dropped columns | The columns dropped at the source whose old values the replica keeps (`apply_status.retired_columns`), and the table's setting for the next drop: keep old values or remove them from MotherDuck, set for the table or the source's default. The "Change dropped-columns setting" action offers: keep old values, remove from MotherDuck, or use the source default. |
| Table drawer → Deletes | What a source delete does to the table's replica rows (`apply_status.deletes`): "kept and marked" or "removed", set for the table or the source's default (`deletes_source`). For kept rows: "Deleted rows stay in the replica with `_cdc_deleted` set; filter with `WHERE NOT _cdc_deleted`." Not shown for an insert-only table. The owner's "Change delete handling" action offers "Keep deleted rows", "Remove deleted rows" or "Use the source default". Its preview, refusals and results are the Flight's own text, unchanged ([tables.md](tables.md#soft-deletes)). |
| Overview and Source page rows | Fix / Resume / Enable / Progress open the table's drawer; Source page → Not enabled → Enable opens the panel for the "Enable" action. |
| Source page → Queued rebuilds | "Cancel queued rebuilds", for every queued rebuild of the source; shown while any rebuild is left to do or blocked. |
| Source page → Change log retention | "Compact now" |
| Source page → Recovery | "Resync tables that need it" (with the rebuild queue, one use queues every table that needs a resync, except insert-only ones; without it, one rebuild per use, and it says how many remain) |
| Source page → WAL limit and slot → a leftover slot | Finish recovery: the newest completed transition again, exactly (`lastTransition`), which drops the old slot and never begins another epoch. With no recorded transition (the audit copy is best effort), the "Recover slot" action that began the current epoch E (expected E − 1, `RECOVER <source> EPOCH E`); if E began with a skip instead, the run is refused (nothing changes), and the skip is repeated with the epoch Flight and its original LSN |
| Source page → Danger zone | "Recover slot" (while the slot is lost or missing), "Skip to LSN", "Delete source" |

**What the panel does:**
1. **Preview:** a dry run (`CDC_DRY_RUN=1`). It starts when the panel opens, except for the
   actions whose exact confirmation the Flight checks on every run: the "Quarantine" action
   (`QUARANTINE <schema.table> UNIT <epoch> <X/Y>..<X/Y>`, from the drawer's blocked batch), the
   "Recover slot" action (`RECOVER <source> EPOCH <n+1>`), the "Skip to LSN" action (`SKIP
   <source> TO <X/Y>`, after the LSN is typed) and the "Delete source" action (`DELETE
   <source>`). For those it is typed first.
   Finish recovery carries the earlier transition's literal, so nothing is typed.
   The "Resolve missing columns", "Change excluded columns" and "Enable" actions wait for
   their forms. The first two, the "Change dropped-columns
   setting" action and the "Change delete handling" action take their confirmation on the real run only: the dry run returns it
   (`audit.result.confirm`), and Run sends it back. Nothing is typed.
2. **Preview result, then Confirm:** the finished preview stays on the Preview step, showing what it would do, the Flight's own detail and what the
   preview saw (`audit.result.observed`). The "Delete source" action also lists what it drops itself
   (`result.drop`, and after a real run what it dropped, `result.dropped`; nothing, for a
   source set up before the pipeline recorded what it created) and the statements it leaves
   for a DBA (`result.dba`), shown once, and the source's Flights whose schedules it turns off
   (`result.would_unschedule`, under "It turns off the schedule of", each named by its role, for
   example the "Ingest" Flight, with "The source’s Flights stay deployed and refuse to act on this
   source. Delete them in MotherDuck when you no longer need their run history, or ask the agent
   beside this Dive."). After a real run it lists "Schedule turned off" (`result.flights`). Its
   result adds "Its Flights no longer run on a schedule. To delete them, which also deletes their run
   history, ask the agent beside this Dive." only when none can still run, "No Flights were recorded
   for this source; turn off their schedules in MotherDuck." when it had none, and one line per
   Flight whose schedule may still run. **Continue to confirm** opens the Confirm step (Back
   returns to the preview). Run unlocks 3 s after reaching Confirm. No countdown is shown: after
   14 of the preview's 15 minutes, Continue to confirm and Run give way to **Re-run Preview** (a
   fresh dry run), with "Preview expired, re-run preview to continue.", so a stale preview is
   never run. A forced "Remove" action needs `REMOVE <schema.table>` typed, and a "Resync"
   action on a table that serves data (live, paused, blocked) its name.
3. **Run:** the real run, with `CDC_PREVIEW_ID` the dry run's run id and exactly the inputs the
   preview covered. The Flight spends the preview only if nothing it decided on changed.
4. **Result:** done (with the rebuild queue, a rebuild is queued, and the result says so), started
   (a backfill or compaction Flight), busy, refused (the table
   changed: preview again), waiting (run again later), an open batch to drain first
   (membership), or failed. Then `REFRESH DATABASE` once, and every screen re-reads the share.

**Periodic refresh:** every minute while the tab is visible, the Dive re-reads the share
(`REFRESH DATABASE`, then every screen re-reads), the same path as after an action. It pauses
while the tab is hidden, and on return refreshes once if a minute has passed. It never runs
while an action previews, runs or reads its audit row. A refresh with no answer after 30 s is
given up ("Updated" stays), and the next one comes a minute after it started. Rows already on screen stay until the
re-read answers (`useRows`), so a refresh never blanks a screen to Loading. The header reads
"Updated <HH:MM> · Refresh", in the viewer's time; Refresh re-reads now. The rules are
`dive/src/refresh.ts`.

**How the panel reads a run:**
- **The exit code** (from `useFlightRun`) is authoritative: 0 done, already or would; 2 refused;
  3 busy; 1 failed.
- **The run's `audit` row** adds the detail. Each launch sends its own `CDC_REQUEST_ID`, and the
  panel reads the row with that `request_id`. The share lags about a minute, so after the run
  finishes the panel refreshes and re-reads every 5 s for up to 3 min ("Waiting for the result",
  with Stop waiting) before it reads a missing row as not recorded. A run whose inputs the Flight rejects exits 2
  within seconds and writes none: the panel says the Flight rejected its inputs and points at
  the run's log (the run is in Run details). A dry run still unfinished after 3 minutes is
  reported too.
- **Run details** list the Flight, every input sent, the run number and the request id.
- **The preview notice** in the drawer shows the newest dry run that would act on the table,
  while it can still be confirmed.

**Only the owner can act.** The deploy injects `--expect-user` as the owner
(`dive/src/owner.ts`), and the Dive compares it with `SELECT current_user`: its queries run as
the viewer.
- **Everyone else** sees "Read-only: actions are run by <owner>", no action buttons, and Copy
  link instead. So does a viewer the Dive can't identify (the query failed or is still
  loading), and everyone when the Dive was deployed without an owner.
- **Where the Flight ids come from:** each source's rows in `cdc_ops.flights`, which
  `deploy_flights.py --apply` writes after a clean read-back ([flights.md](flights.md)). The
  Dive reads them for the owner, once per page load, so a Flights redeploy needs no Dive
  redeploy, only a reload. A source with
  no rows there (deployed before the table existed) uses the ids `deploy_dive.py --flights`
  injected. While the lookup runs, the buttons say "Looking up this source’s action Flights."
- **A source without an action Flight** (no row for it, or for a source without rows,
  `--flights` without that kind) shows the button disabled, saying so. So does a deleting or
  deleted source, except the "Delete source" action, to finish.
- **The enforcement is MotherDuck's RUN permission,** not the Dive: the action Flights have no
  RUN grants, so only their owner can start them. The deploy refuses any action Flight the
  Dive would run (from `cdc_ops.flights` or `--flights`) with a RUN grant to anyone else, and
  `deploy_flights.py` refuses a Flight with grantees.

## Agent guide

MotherDuck's in-app agent can work beside a Dive. It acts as the chatting user, so for the
owner it can run the action Flights too. The Dive tells it how, in a place the agent reads: its
queries and their data.

- **The guide is a query** (`dive/src/agent.ts`): constant SQL that reads no table. Its rows are
  eight rules, the source's action Flight ids, one row per action of those Flights, the source
  id and where results are written.
  - **The rules:** act only through the action Flights, never by writing `cdc_ops` or the replica
    databases and never by changing a Flight. Every action is a dry run, then a real run with
    the same inputs within 15 minutes. Show the user the dry run's `detail`, `next_steps` and
    confirmation text. Start the real run, or send a confirmation, only after the user
    approves it in the chat. Read `status`, not the exit code. Never ask for or accept a password,
    token or connection string ([actions-api.md](actions-api.md#operating-a-source-as-an-agent) has
    the rule's exact text).
  - **The action rows** come from [`flights/actions.json`](../flights/actions.json), the spec
    the Flights are tested against: each action's Flight, required and optional inputs, its
    confirmation (none, on both runs, on the real run only, or only when forced) with the
    literal's template, and the Flight it starts. The actions the Dive has no button for, the
    "Start first copy" action (`start-snapshot`), the "Confirm type change" action
    (`accept-types`) and the "Change schema policy" action (`set-schema-policy`), say
    "(no Dive button; ask the agent)". `add` notes that its mode keys need a membership Flight
    built with insert-only support, `cancel-rebuilds` that a blank `CDC_TABLE` cancels every
    unfinished rebuild of the source, and `remove` that an active rebuild is cancelled first. Each placeholder those templates use
    (`{next_epoch}`, `{unit_start_lsn}`, `{digest}`, …) gets a row saying where its value comes
    from.
  - **Each action row names the owner's label** ("the owner sees it as the "Retry" action"), and a
    **Naming actions** row tells the agent to name actions that way in its replies, never by
    their API name (DEVELOPING.md "Docs rules"). The Dive renders a quoted action name in a hold
    detail or a result as a chip that opens that action, where the table offers it.
  - **A column type change** has its own row, with a table-action Flight: no default fix. The
    agent names each column's old and new source type (from `apply_status.schema_diff`, or the
    hold's detail), recommends the "Confirm type change" action, then the "Retry" action, when the
    change can't have changed a value, and the "Resync" action when it can or it can't tell. It says it can't
    see whether the ALTER used a USING expression, and asks the owner to confirm before any dry run.
    A `retype_failed` hold has its own fix there, since "Confirm type change" is refused for it.
  - **A Table rebuilds row**, with a table-action or membership Flight: with the rebuild queue,
    `done` means stored, not finished; how to tell the source uses the queue, where to follow a rebuild
    (`cdc_ops.main.backfill_requests`),
    what each state means and what asking again does. Context rows name that table and the
    `alerts` view.
  - **A Package version** row says where the deployed package and PyPI's latest release are, then
    "When a newer release is available, see docs/upgrading.md for upgrade instructions"
    ([upgrading.md](upgrading.md)).
  - **A log lines row** names `cdc_ops.main.run_logs`, one row per line, keyed by
    `(source_id, run_id)`, with `fields` as JSON.
  - **Removing leftover Flights:** with a "Delete source" Flight, a row tells the agent how to delete a
    deleted source's Flights when the user asks (from the deletion's audit rows; the "Delete source"
    Flight last; never the "Notifier" Flight, the "Setup" Flight or another source's), the one exception rule 1 makes
    ([operations.md](operations.md#removing-leftover-flights)).
  - **The full protocol** is [actions-api.md](actions-api.md), which the last rule links to. A Dive
    built at a release's tag links that release's docs (`v<version>`); any other build links `main`.
- **The Help tab shows it** in full for each source with action Flights, and **the Source
  page** as a collapsed **Agent guide** panel, with the same rows, so
  people see exactly what the agent is told. The query runs while the page is open, whether
  the panel is open or not.
- **The Overview's Agent guide** (owner only): a collapsed panel, "What the agent beside this Dive is
  told about removing leftover Flights", with only that row and its context, so the agent still finds
  it once a deleted source has left the Dive.
- **The setup guide** (owner only): on a source's Setup page, and on the Overview while any setup is
  open, a collapsed panel, "What the agent beside this Dive is told about setting up a source". Its rows:
  act only by running the "Setup" Flight's actions and never create, edit, schedule or delete a Flight
  (the "Setup" Flight already exists wherever this Dive does: its bootstrap created the Dive), the
  password rule above, the four steps and who acts at each, the checks the agent makes on the
  setup answers before it drafts, the "Setup" Flight's id, and where the setup rows and results are.
- **The Overview's note:** under the heading, every viewer sees "Use AI Chat to trigger
  maintenance operations. Instruct the AI agent to follow this Dive’s Agent guide."
- **Cues:** under the table drawer's options, the Recovery panel's button and the Danger zone's
  recommended card, one line suggests the same request to the agent, for example *You can also
  ask the agent beside this Dive: "Preview the "Resync" action on public.orders."* It always asks for a
  preview, so the agent starts with the dry run, and it's hidden whenever its button is
  disabled (another run, a deleting source).
- **Owner only.** The guide and the cues follow the buttons: only the owner sees them, and
  only for a source with action Flights. Anyone else, or a read-only build, gets neither, and
  the query isn't run.
- **Pointers for an agent:** the Dive's description (`dive/src/meta.ts` `DESCRIPTION`, which
  `deploy_dive.py` writes on every deploy) says to open the Help tab and read the Agent guide
  first, and the bundle starts with a `/*! … */` comment saying the same, for an agent that
  reads the Dive's code.
- **It isn't a guard.** The Flights still check the preview, the expected state and every
  confirmation, whoever runs them.

## Deploy

Run this as the owner of `cdc_ops` and its Flights, only with approval:

1. Create the share of `cdc_ops`, named after it, with `UPDATE AUTOMATIC`: for the org,
   `CREATE SHARE cdc_ops FROM cdc_ops (ACCESS ORGANIZATION, VISIBILITY DISCOVERABLE, UPDATE AUTOMATIC)`;
   for the owner only, `(ACCESS RESTRICTED, UPDATE AUTOMATIC)`. It returns the share URL.
2. Dry run: `cdc-flight-deploy dive --share md:_share/cdc_ops/<id>`, run as
   `uvx --env-file .env --from motherduck-cdc-flight==X.Y.Z cdc-flight-deploy dive …` (or after
   `pip install`). The release ships the bundled Dive. It prints the plan and connects to nothing.
   From a checkout, bundle first (`cd dive && npm ci && npm run bundle`, Node.js 22, or a `node:22`
   container, [setup-manual.md](setup-manual.md#tools)) and run `uv run python scripts/deploy_dive.py` instead.
3. Deploy: `cdc-flight-deploy dive --share … --expect-user <owner> --apply`.
   - **The action Flights need no flag** when `deploy_flights.py --apply` has written the
     source's rows to `cdc_ops.flights`: the Dive reads them at runtime.
   - **A source deployed before `cdc_ops.flights` existed** has no rows until its next
     `deploy_flights.py --apply` (an all-`unchanged` one writes them too). Until then, pass
     `--flights flights.json`: `{"<source>": {"table_action": "<uuid>", "table_membership": "<uuid>",
     "quarantine": "<uuid>", "epoch": "<uuid>", "delete_source": "<uuid>"}}`. A kind left out
     shows its buttons disabled. A source with rows ignores its `--flights` entry.
   - Every action Flight the Dive would run must be the owner's, declare exactly its inputs
     and have no RUN grant to anyone else, or the deploy refuses. So **redeploy the action
     Flights before the Dive** when their inputs change: the deploy compares them with this
     checkout's.
   - With neither rows nor `--flights`, every action button is disabled, and the RUN grant
     check is skipped ("no action Flights").
   - `--expect-user` is injected as the owner, the only viewer the Dive lets act.
   - It checks that the token is set and that the connection is `--expect-user`.
   - It refuses a share whose name isn't `--database` (default `cdc_ops`): its DDL must reach
     the database the Dive reads, and the share URL names only the share. So name the share
     after its database (step 1). For a status database named `sales_ops`, share it as `sales_ops` and pass
     `--database sales_ops`.
   - It creates every status table and column the Dive reads (add-only, the writers' own
     DDL), so the Dive never names a missing table, even before the first Flight run.
   - It then creates the Dive titled "CDC operations", or updates the one with that title.
5. Make the Dive viewable by the whole org, if that was approved: in the MotherDuck UI (or
   the MCP tool `grant_access`, where it accepts Dives: `resource_type` `dive`, grantee
   `organization`, permission `read`). An org share from step 1 is already visible.

**Updating:** re-run steps 2–4. The same title updates the Dive in place.

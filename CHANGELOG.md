# Changelog

Each release of `motherduck-cdc-flight` on PyPI (up to 0.3.0, `motherduck-pg-cdc-flight`), newest first. A release's version is
`pyproject.toml`'s, and its tag is `v<version>` ([DEVELOPING.md](DEVELOPING.md#releasing)).

## Unreleased

- **`cdc-flight-deploy upgrade` can carry out the upgrade it previews.** `--apply --expect <digest>` upgrades
  the sources in your installation file, then the "Setup" Flight, the notifier and the Dive it marks
  `managed`, and records what you approved in `cdc_deploy`. An upgrade that stops can be finished with
  `--resume`, or closed with `--abandon`, which undoes nothing. The preview and
  `cdc-flight-doctor --installation` list unfinished upgrades. A source on 0.5.3 is still upgraded by hand
  ([docs/operations.md](docs/operations.md#upgrade-the-installation)).
- **The upgrade preview (`cdc-flight-deploy upgrade`) says more about what an upgrade would do.** For each
  source it names what the upgrade switches on. It lists the operations columns the "Setup" step adds and when
  the notifier's alert settings are written. For a source on 0.5.3 it still shows the plan and notes
  that the upgrade is done by hand. It now blocks a missing notifier Flight, a "Setup" step that needs
  something only `setup bootstrap` makes, and a Dive that would read a missing column. It still only reads.
  A digest from 0.7.0 doesn't match one from this release: preview again.
- **On a source that uses the rebuild queue, a newly added table's first copy isn't lost when storing it fails.**
  The "add" action records the approval with the table, and apply runs retry it for 7 days. "Cancel queued
  rebuilds" cancels such a copy too. This raises the release level: it needs the apply, table-action and
  table-membership Flights on this release, so plan and apply each source, and redeploy the operations Dive
  ([docs/upgrading.md](docs/upgrading.md#retried-first-copies-and-rolling-back)).
- **The operations Dive says when sources are on different packages**, above the Overview's cards, and when it
  couldn't read the registered packages instead of showing none. Redeploy the Dive to get it
  ([docs/dive.md](docs/dive.md#package-version)).
- **Fixed: an installation file naming another `ops_database` got the wrong advice.**
  `cdc-flight-doctor --installation` said to deploy sources that were already deployed, and
  `cdc-flight-deploy upgrade` blamed Flights the registry doesn't name. Both now say that source commands
  record in `cdc_ops` only, and to remove the key.

## 0.7.0

A minor release for owners with several sources: one command checks them all, another previews their
upgrade, and the deploy tool can still deploy sources that stay on 0.6.x. There is no new release level, and nothing
changes on the source database. To upgrade, plan and apply each source, upgrade the org's "Setup" Flight if it
has one, and redeploy the operations Dive ([docs/upgrading.md](docs/upgrading.md)). The notifier doesn't need a
redeploy.

- **`cdc-flight-doctor --installation <file>` checks several sources at once.** The installation file is one you
  write and keep on your machine: your organization, the Flights' owner and the sources you run together, names only,
  and optionally the "Setup" Flight, the notifier and the Dive. `upgrade` (below) reads the same file. The command
  checks you're connected as that owner, in that organization, then reports each source and the next step of each
  problem. It reads only. It compares each source's Flights with what was last
  deployed, and checks the "Setup" Flight, the notifier and the Dive ([docs/operations.md](docs/operations.md#several-sources-at-once---installation)).
- **`cdc-flight-deploy upgrade <file>` previews an upgrade of a whole installation.** It shows what this
  release would change for each source, and for the "Setup" Flight, the notifier and the Dive that the file marks
  `managed`, with one digest over a complete plan.
  It also names the sources with records that your file leaves out. A plan that would take an action button away
  from the Dive is blocked and names it, unless the file's `[dive] remove_buttons` accepts that loss. It changes
  nothing; there is no apply or resume yet
  ([docs/operations.md](docs/operations.md#upgrade-the-installation)).
- **`cdc-flight-deploy` can deploy a source that stays on 0.6.0 or 0.6.1.** You no longer need that release's own
  command to change such a source's deploy file. The Flights get that release's settings, defaults and charts
  ([docs/upgrading.md](docs/upgrading.md#what-a-deploy-command-can-deploy)). `cdc-flight-doctor` now compares a
  source's release levels with the release it is deployed at.
- **The operations Dive shows mixed packages.** It compares the package recorded for each of a source's Flights
  and says **Mixed packages**, with the Flights on each, instead of showing only the highest version. Redeploy the
  Dive to get it ([docs/dive.md](docs/dive.md#package-version)).
- **The "Setup" Flight's `start` no longer deploys a draft made for another release.** A draft checked before the
  Flight was upgraded or rolled back pinned the old release in Flights that expect the new one, so none of them
  would run. `start` now refuses and says to run `draft` and `check` again.

## 0.6.1

A patch release for 0.6.0's rebuild queue. To upgrade from 0.6.0, plan and apply each source, upgrade the org's
"Setup" Flight if it has one, and redeploy the operations Dive ([docs/upgrading.md](docs/upgrading.md)). Nothing
changes on the source database, and the notifier doesn't need a redeploy.

- **The operations Dive's Agent guide and Help tab cover the rebuild queue.** The agent is told that `done` on a
  rebuild means it is queued and where to follow it, that the "Cancel queued rebuilds" action with no table cancels
  every unfinished rebuild of the source, and what to do about a `retype_failed` hold. The Help tab has a row for a
  blocked rebuild. Redeploy the Dive to get it.
- **Fixed: the next step after "add" adds a table but its backfill doesn't start** (a source not yet on the rebuild
  queue). `table-membership` advised a resync, which refuses a table with no replica table. It now says to use the
  "Start first copy" action on the table, and "Resync" for a table that has a replica table.
- **The Flight charts show the rebuild queue**: claiming and settling requests in the "backfill" chart, apply's wake,
  storing and cancelling requests in the action charts, and the "Setup" Flight's "draft" step and "Plan and start"
  action, which its chart didn't have. Charts only: no Flight behaves differently. A deploy plan shows `update: chart`
  for the Flights whose chart changed.

## 0.6.0

This release helps keep a source's replication slot from being lost to its WAL limit, follows some schema changes
without a resync, and queues table rebuilds, so a failed start or a lost run doesn't drop one. It requires duckdb
2.0.1. To upgrade, plan and apply each source, upgrade the org's "Setup" Flight (`cdc-flight-deploy setup bootstrap`),
then redeploy the notifier and the operations Dive ([docs/upgrading.md](docs/upgrading.md)).

- **Setup's status no longer suggests "Resync" where it is refused.** A backfill that never started, or a failed
  first copy, has no replica table: the status and the Dive now name the "Start first copy" action for those.
- **The apply Flight's config gains two Flight ids** (`CDC_BACKFILL_FLIGHT_ID`, `CDC_MEMBERSHIP_FLIGHT_ID`),
  which the next plan shows as an update. To follow a rename it now uses the baked "table-membership" id
  instead of reading it from `cdc_ops.flights`.
- **Why a backfill run failed.** `cdc_ops.backfill_runs` has a new `reason` column, NULL unless the run failed,
  that separates failures a later run may get past (such as `stalled` or `infra`) from ones it would meet again
  (such as `generation_failed` or `refused`). The values are in [docs/operations.md](docs/operations.md).
- **New alerts:**
  - `wal_time_to_loss` (notify, under 24 h) and `wal_time_to_loss_page` (page, under 4 h): retained WAL is
    growing while ingest runs, at a rate that reaches the slot's WAL limit in that time;
  - `replica_feedback_off` (notify): `hot_standby_feedback` is off on the read replica.
  - `ingest_absent` now says when the slot would reach its WAL limit, at the peak WAL rate of the last 7 days.
- **Alerts that could be missed or late:**
  - a recovery now raises `new_epoch` when the "Recover slot" or "Skip to LSN" action finishes, not only once
    ingest next reports, and `recovery_stuck` pages after 6 h even if ingest never reports;
  - `backfill_failed` now covers a backfill run that stopped on an error, and for a backfill that is still
    active its next step is to resume it, not the "Resync" action, which is refused then;
  - `flight_stuck` now looks at a Flight's newest runs (about 100), not 5;
  - a failed delivery is due again after about 4 minutes instead of 5, so the next 5-minute scheduled run
    normally retries it.
- **Alerts for repeated failures arrive sooner.** The ingest Flight now starts the notifier on the failed run
  that raises `ingest_failing`. The apply Flight does the same for `apply_failing` at your source's own
  threshold, not always at the third failed run.
- **The Dive's WAL limit card** shows how long an ingest outage the slot survives at that peak rate.
- **PostgreSQL 18's `idle_replication_slot_timeout`:** preflight and setup's check refuse a timeout no longer
  than the gap between ingest runs, and warn about one up to five times the ingest schedule's interval.
- **Ingest records the source's WAL position on each run** (`ingest_runs.wal_lsn`; a read replica's received
  position), and a read replica's report includes `hot_standby_feedback`.
- **Schema changes without a resync.** Once every Flight of a source runs 0.6.0, a column type change the replica
  table can make in place (a wider numeric, an integer to numeric, date to timestamp, and several types to text:
  [docs/tables.md](docs/tables.md#source-ddl) lists them) changes the replica column's type, values kept, and a table
  renamed within its schema onto a free name has its replica table renamed to match. Both held the table before. The
  deploy file's `[apply] type_widening = "hold"` and `[apply] table_renames = "hold"` keep that for a source, and a
  table's own setting overrides it (the "Change schema policy" action; ask the agent).
- **Kept with no hold:** a time or timestamp to a larger precision, an integer array to a wider one, and a retype to
  text of a column the replica table already keeps as text.
- **The operations Dive's table History** shows the schema changes the Flights followed, and a source's page counts
  the last 7 days'.
- **A new digest alert, `schema_followed`:** one line per followed schema change.
- **Redeploy the notifier after upgrading the Flights** (`cdc-flight-deploy notifier <file>`; its plan shows
  `update: source_code` once). It reads three new `cdc_ops` columns (`ingest_runs.wal_lsn`, `backfill_runs.reason`,
  `apply_runs.rebuild_queue`) and two new tables (`schema_changes`, `backfill_requests`). The new alert rules `wal_time_to_loss`,
  `wal_time_to_loss_page`, `replica_feedback_off`, `schema_followed`, `backfill_blocked`, `backfill_not_progressing`
  and `backfill_queue_stuck` start with their defaults; set them in a source's `[alerts]` section for other
  thresholds.
- **duckdb 2.0.1.** The package now requires duckdb 2.0.1 (it pinned 1.5.6), and the notifier pins it too. Plan and
  apply each source with this release's `cdc-flight-deploy`, redeploy the notifier, and upgrade the org's "Setup"
  Flight (`cdc-flight-deploy setup bootstrap`). Sources can be upgraded one at a time, with nothing paused; see
  [docs/upgrading.md](docs/upgrading.md#upgrading-to-060-duckdb-201).
- **New command: `cdc-flight-doctor`.** It prints one source's state from MotherDuck (open alerts, latest
  runs, tables that aren't live, rebuilds, why a backfill run failed, release levels, and deployed Flights that changed since their
  deploy) and says what it couldn't check. It changes
  nothing and needs no PostgreSQL connection ([docs/operations.md](docs/operations.md)).
- **`cdc-flight-doctor` says when a running rebuild's Flight run was last heard from,** and from when another run
  can take it over, so a lost run doesn't just read "running".
- **A rebuild queue, on for every source you upgrade.** "Resync", "Start first copy" and adding a table store the
  rebuild before anything starts, so a failed start or a lost run doesn't drop it: a few tables rebuild at a
  time, the apply Flight restarts waiting work, and a rebuild that fails in a way that would repeat waits for
  you with the reason ([docs/operations.md](docs/operations.md#the-rebuild-queue)). Backfills running while you
  upgrade are covered in [docs/upgrading.md](docs/upgrading.md#upgrading-to-060-the-rebuild-queue).
- **The rebuild queue in the status database and alerts.** `cdc_ops.backfill_requests` holds each rebuild of a
  source that uses the queue, `cdc-flight-doctor` and the Dive show them, and three new alerts cover them:
  `backfill_blocked`, `backfill_not_progressing` and `backfill_queue_stuck` ([docs/alerting.md](docs/alerting.md)).
- **A new action, "Cancel queued rebuilds"**, cancels the table rebuilds in a source's rebuild queue, including
  one that is running, which stops within a chunk. A source uses the queue only once its backfill and apply
  Flights run a release that has it; until then the action says so and changes nothing.
- **With the rebuild queue, "Resync tables that need it" queues every table that needs a resync** (except
  insert-only ones) at once, and a few rebuild at a time. Without the queue it resyncs one table per use, as
  before.
- **With the rebuild queue, the Setup Flight's start queues the first copies** instead of splitting the tables
  into two lanes. A backfill run that doesn't start loses nothing, and a source can have more tables than the
  lanes could hold.
- **The "Resync next queued table" action is now called "Resync tables that need it".** It does the same, and
  `resync-all` is unchanged.
- **The Dive's table status "Queued" is now "Rebuild pending".** Only the label changed.
- **Breaking, for source adapter authors: `kind` is required.** `core.adapter.mapping` and the frozen 0.4.0 fold
  functions ([dev-docs/sources.md](dev-docs/sources.md)) raise `TypeError` when it is omitted or None, where they
  took it as PostgreSQL. To keep that behaviour, pass `kind="postgres"`. Stores are unaffected: one that records no
  source kind is still PostgreSQL.

## 0.5.3

0.5.3 fixes a table's initial copy, and each resync, which stored `inet`, `character(n)` and `xml` values, and values
of domains over them or over `boolean`, as different text from the change log, so a change keyed on such a value could
miss the copied row. To upgrade, with 0.5.3's `cdc-flight-deploy`, plan and apply each source, then upgrade the org's
"Setup" Flight (`cdc-flight-deploy setup bootstrap`). Rows already stored aren't repaired:
[docs/upgrading.md](docs/upgrading.md#upgrading-to-053-text-from-the-initial-copy) has a query that finds the tables
to resync once every Flight of the source runs 0.5.3.

- **Fixed: a table's initial copy (and each resync) stored some PostgreSQL values as different text from the change
  log, so a change keyed on such a value could miss the copied row.** The copy read `inet`, `character(n)` and `xml`
  columns, and columns of a domain over `boolean`, `inet`, `character(n)` or `xml`, in another form than the change
  log: `192.168.1.5/32` for `192.168.1.5`, `ab` for `ab  `, `true` for `t`, and an XML value with its `<?xml …?>`
  declaration. When such a column is in the table's primary key or replica identity, an update to a copied row added
  a second row, and a delete left the row in place. The copy now reads every column in the change log's form. Rows
  already stored aren't repaired: [docs/upgrading.md](docs/upgrading.md#upgrading-to-053-text-from-the-initial-copy)
  has a query that finds the tables to resync.

## 0.5.2

0.5.2 stores BC dates and timestamps from PostgreSQL as BC values, keeps a run's SSH tunnel and replication
connections working when it holds more than 1024 open files, and no longer fails an ingest run at its end when the
network has dropped the connection to the source database that a long change stream left idle. Setup now lists the
Flight addresses of MotherDuck's Azure regions, and `setup status` shows each of start's tables' backfill. To
upgrade, with 0.5.2's `cdc-flight-deploy`, plan and apply each source, then upgrade the org's "Setup" Flight
(`cdc-flight-deploy setup bootstrap`) and redeploy the operations Dive ([docs/upgrading.md](docs/upgrading.md)). If
a mirrored table may hold BC values, read
[docs/upgrading.md](docs/upgrading.md#upgrading-to-052-bc-dates-and-timestamps) before you upgrade: it says which
tables need a resync once every Flight of the source runs 0.5.2, and what a rollback does.

- The operations Dive says what to do when setup's check finds that the host answered isn't the read replica
  instance's own endpoint.
- **`setup status` with a source id shows each of start's tables' backfill:** waiting to start, copying (with its
  chunks), applying the changes made since it started, copied, or failed.
- Setup lists the Flight addresses of MotherDuck's Azure regions, East US (`eastus`) and UK South (`uksouth`), and
  accepts their names as the answers' `region`, so an Azure org's server checklist names its addresses. When setup
  can't read the org's region, the checklist says how to find it, instead of naming the region "None".
- A BC date or timestamp from PostgreSQL is now stored as that BC value. Before, depending on its type and on
  whether it came from the initial copy or from the change log, a BC value was stored as the AD value with the same
  number (4713 BC became 4713 AD) without an error, failed the backfill, or held the table. If a mirrored table may
  hold BC values, see [docs/upgrading.md](docs/upgrading.md#upgrading-to-052-bc-dates-and-timestamps) after you
  upgrade: it lists each case.
- A run that holds more than 1024 open files no longer drops its connections through an SSH tunnel or fails its
  replication connection. The Flights waited on those connections with `select()`, which can't watch a file
  numbered 1024 or higher, and now use `poll()`.
- **Fixed: an ingest run whose change stream ran for several minutes could fail at its end with "server closed the
  connection unexpectedly".** The network between the Flight and the source database had dropped the connection that
  the run left idle during the stream. Its changes were already stored, and the next run caught up. Every connection
  to the source, backfill's included, now sends TCP keepalives, and ingest opens a fresh connection for the check it
  makes at the end of the run.

## 0.5.1

0.5.1 lets setup take a source from an Amazon RDS for PostgreSQL read replica
([docs/setup.md](docs/setup.md#a-read-replica-source)), and the "Delete source" action's DBA lines now drop the
source's database role `cdc_<source>` when the source connects as it. Setup's steps and texts are clearer too. It
includes the changes of 0.5.1rc1, listed again here for an upgrade from 0.5.0. To upgrade, upgrade the org's
"Setup" Flight (`cdc-flight-deploy setup bootstrap`) and redeploy the operations Dive, whose Setup view has the
read replica's texts ([docs/upgrading.md](docs/upgrading.md)). Then plan and apply each source as usual, so that
its "Delete source" action prints the role's lines.

- **Setup covers an Amazon RDS for PostgreSQL read replica (PostgreSQL 16 or later).** The server checklist covers
  both instances, the DBA script runs on the primary and schedules the heartbeat job, and setup's start creates the
  slot on the read replica.
- **The "Delete source" action's DBA lines now drop the database role `cdc_<source>` when the source connects as
  it.** The role's lines come last, after the publication and the heartbeat table, with the same guard as setup's
  discard: they stop if the role still owns anything. A source that connects as another role gets no role lines,
  since another source may use that role. For a read replica source, the line that stops the heartbeat job now
  runs as the admin that scheduled the job, and does nothing if pg_cron or the job is gone.
- Setup's steps are numbered 1 to 4 (they were stops 0, A, B and C). The actions' inputs are unchanged.
- docs/setup.md describes the answers file, with a full example, and says to run `bootstrap` and `draft` first and
  work from their checklist and script.
- The operations Dive shows a table waiting for its first copy, right after setup's start, as In progress, not Needs
  action.
- Setup's plan shows the check's items in words (for example, "slots 20 of 20 free"), and no longer asks to set the
  secret the check already used.
- An RDS server checklist says to create the custom parameter group in the instance's family: RDS can't copy a
  default group.
- `draft` fills in the org's MotherDuck region when the answers don't give it, so the server checklist's network item lists that region's Flight addresses.

## 0.5.1rc1

A release candidate for 0.5.1. Setup can now take a source from an Amazon RDS for PostgreSQL read replica
([docs/setup.md](docs/setup.md#a-read-replica-source)), and the "Delete source" action's DBA lines drop the
source's database role `cdc_<source>` when the source connects as it. To use it, upgrade the org's "Setup" Flight
(`cdc-flight-deploy setup bootstrap`) and redeploy the operations Dive, whose Setup view has the read replica's
texts ([docs/upgrading.md](docs/upgrading.md)).

- **Setup covers an Amazon RDS for PostgreSQL read replica (PostgreSQL 16 or later).** The server checklist covers
  both instances, the DBA script runs on the primary and schedules the heartbeat job, and setup's start creates the
  slot on the read replica.
- **The "Delete source" action's DBA lines now drop the database role `cdc_<source>` when the source connects as
  it.** The role's lines come last, after the publication and the heartbeat table, with the same guard as setup's
  discard: they stop if the role still owns anything. A source that connects as another role gets no role lines,
  since another source may use that role. For a read replica source, the line that stops the heartbeat job now
  runs as the admin that scheduled the job, and does nothing if pg_cron or the job is gone.

## 0.5.0

0.5.0 adds the "Setup" Flight, which takes a new PostgreSQL source from a few answers to running Flights
([docs/setup.md](docs/setup.md)), and each `--apply` now saves the deploy file in MotherDuck. It includes the
changes of 0.5.0rc1 and 0.5.0rc2, listed again here for an upgrade from 0.4.x. Read
[docs/upgrading.md](docs/upgrading.md#notes-for-specific-releases) before upgrading: create the MotherDuck
database `cdc_deploy`, and redeploy the notifier with 0.5.0's tool after the Flights.

- **Redeploy the notifier after upgrading.** Its alert rules now know two new hold codes, `zero_date` and
  `undecodable_text`: a value that can't be stored exactly, so the table needs a resync. They're for MySQL, which a
  later release adds as a source, so a PostgreSQL source's alerts don't change. Deploy it with 0.5.0's
  `cdc-flight-deploy`: an older tool's notifier deploy deletes the "Setup" Flight's registration
  ([docs/upgrading.md](docs/upgrading.md#upgrading-to-050-the-notifier-and-the-setup-flight) says how to restore it).
- **A guided first-time setup for a PostgreSQL source.** The org's "Setup" Flight takes a new source from a few
  answers to running Flights in four stops: the owner's answers, the server settings, the DBA's setup script and
  the password typed into MotherDuck's secret form, then one approval. It stores the answers, generates the
  server checklist and the DBA script, tests the connection, checks the database, then deploys the source's
  Flights, runs preflight, turns ingest on and starts the backfills. No step needs a file on your machine, and no
  setup tool sees the database role's password. An agent drives it: the agent beside the operations Dive,
  claude.ai with the MotherDuck connector, or `cdc-flight-deploy setup` from a shell. See
  [docs/setup.md](docs/setup.md).
- **Setup covers Amazon RDS, Aurora and Supabase.** A self-managed server with its own CA, a bastion host, and a
  read replica source are set up by hand, with [docs/setup-manual.md](docs/setup-manual.md) and
  [docs/read-replica.md](docs/read-replica.md).
- **Setup's start runs at most two backfills at once.** It splits a new source's tables into two lanes. Each
  backfill starts its lane's next table when it ends, so the rest wait their turn, and a table that fails doesn't
  hold up the tables behind it. The Setup Flight's `status` names a lane's next table if its lane stops. The
  backfill Flight declares a new config key, `CDC_BACKFILL_QUEUE` ([docs/flights.md](docs/flights.md)), so plan and
  apply each source once after upgrading: the plan shows `update: config` for its backfill Flight.
- **The operations Dive's Setup view shows the backfills' progress after setup's `start`.** Once setup is done and
  while `start`'s backfills are still copying its tables, the view reads "Setup is done. The backfills are copying
  the tables: {n} of {m} copied." The line goes away once no table is left to copy: every table is copied, or each
  one that isn't has a failed backfill or was dropped, and no other backfill is running. The source's page shows
  each such table and what it needs; a resync of one brings the line back until it's copied, and a resync of a
  table already copied doesn't. A backfill that hasn't started still shows its own line instead.
- **`cdc-flight-deploy setup` takes `--expect-user`.** With it, the client refuses to run unless the MotherDuck token
  belongs to that user, as the deploy tools already do.
- **`cdc-flight-deploy setup bootstrap` never downgrades the "Setup" Flight.** It brings the org's "Setup" Flight
  to the client's release, whether the Flight is already registered or found by its name, and prints one line when
  it does. A Flight on a newer release, or on one the client can't compare, is refused and left unchanged: run
  `bootstrap` with a newer client, or delete `cdc-setup` and run `bootstrap` again. To upgrade an org's "Setup"
  Flight, run `cdc-flight-deploy setup bootstrap` with the new release's client: no other action changes the Flight.
- **Each `--apply` saves the deploy file in MotherDuck.** The deploy tool saves a copy of the source's deploy
  file, with its CA certificate files, in the table `cdc_deploy.deploy_files`: a new revision whenever the file
  changes. `cdc-flight-deploy file <source>` prints the latest revision (`--revision N` an older one), and
  `--out DIR` writes it to a folder ready to plan, so a lost deploy file can be recovered and a deploy rolled
  back. As the Flights' owner, create the MotherDuck database `cdc_deploy` once
  ([docs/upgrading.md](docs/upgrading.md#upgrading-to-050-the-deploy-file-in-motherduck)); until it exists, an
  `--apply` still deploys the Flights. The deploy file's comments are now scanned for credentials too.
- **The plan names what an update changes inside each Flight.** When a Flight's source code changes, the plan
  lists each setting the `--apply` changes with it (the package, run logs, CA certificate, SSH tunnel,
  dropped-column mode, owner settings), so a setting change can't pass as a package upgrade. Turning off a
  Flight's run logs or its SSH tunnel is a warning in the plan: approving the plan approves it.
- **The change log's key changes gain one nullable column, `key_changes.detail` (VARCHAR).** The 0.5.0 Flights add
  it the first time they set up the store (ingest, apply, backfill, compaction and the table actions). It stays
  empty for PostgreSQL sources; MySQL support, which uses it, comes in a later release. Rolling back to 0.4.x is
  safe, since earlier releases don't read the column. **Any update order works:** every 0.5.0 Flight adds the
  column before reading it.
- **The Flights secret can hold only the password.** A source's deploy file can name its connection
  (`[postgres] host`, `port`, `database` and `user`), and its Flights secret
  then holds only the database role's password (key `PASSWORD`). The deploy bakes the connection into each
  source Flight's source code. A deploy file without these keys deploys exactly as before (the whole DSN in the
  secret). Switching a deployed source between the forms is a warning in the plan.
- **The plan's SSH line no longer names the bastion's host or user:** it shows
  `ssh: through a bastion host, host key <fingerprint>`.
- **A blank `CDC_DSN_ENV` means the default variable `CDC_PG_DSN`,** as an unset one does; before, a blank
  value made the Flight report its Flights secret as missing.
- **Fixed: creating a replication slot could fail with `could not map filenode "…" to relation OID`**
  (`filenumber` on PostgreSQL 16 and later). When another session created or rewrote a table while a new slot was
  being made, PostgreSQL could leave the slot unable to decode it, and the run failed. Now the new slot is
  dropped and created again, as for the race 0.4.0 already handles, up to three attempts. An existing slot that
  reports this error is handled as before.
- **Fixed: Flight runs setting up the same store at once could fail.** When two runs created a store's missing
  tables or columns together (the first runs after an upgrade that adds mirror columns, or a new source's first
  backfills), one failed with a catalog write-write conflict. Two first backfills of tables in the same schema
  could also fail with `<table> already has an active backfill` though no other backfill existed, leaving the
  table unbackfilled. Now each waits for the other's change (up to a minute) and goes on.
- **Fixed: the "Delete source" action could drop a heartbeat table another source uses.** If two sources in the
  same PostgreSQL database shared the heartbeat table public.md_cdc_heartbeat (the default), deleting one dropped
  the table, or told a DBA to, and that broke the other source's ingest Flight. Now it deletes only the deleted
  source's rows, and drops the table only when no other publication includes it and no other rows remain; the SQL
  lines it prints for a DBA keep the same check.
- **Code that imports `cdc_flight` itself:** `cdc_flight.bootstrap.source_binding` (the v0.4.0 name) is removed.
  Use `cdc_flight.sources.postgres.stream.source_binding`; a test that patches the binding read patches it there,
  as 0.4.1 noted.
- **Deprecated:** calling the fold functions (`cdc_flight.core.apply.mirror`, `mirror2`, `sql_fold`, `sql_path`) or
  `cdc_flight.core.adapter.mapping` without a source `kind` still uses PostgreSQL's mapping, now with a
  DeprecationWarning; 0.6.0 will require `kind`. Pass `kind="postgres"` for 0.4.0 behaviour.

### Since 0.5.0rc2

For an organization on a release candidate. These fix what 0.5.0rc1 and 0.5.0rc2 added, so they don't affect an
upgrade from 0.4.x.

- **Fixed: the operations Dive's Setup view no longer says a running or queued backfill hasn't started.** After
  setup's `start`, the view told the owner to use the "Resync" action on a table whose first copy was taking more
  than 30 minutes, and on every table waiting its turn behind another backfill. It now flags a table by the same rule
  as setup's `status`: only the next table of a backfill lane that has had no run in 30 minutes.
- **Fixed: discard's DBA lines now drop the role `cdc_<source>` when an admin that isn't a superuser runs them,**
  such as RDS's master user. Before, the role's drop stopped with "permission denied to drop objects" and left the
  role in place. The lines now first grant the role to the admin running them, which PostgreSQL allows the admin that
  created it. If you already hit this, run the new lines, or run `GRANT "cdc_<source>" TO <admin>;` and then the old
  ones.
- **Setup's texts match what it did and found.** `draft` without the org's URL slug says where to create the secret
  (Settings → Secrets → Flights) instead of a link with `<slug>` in it. The DBA script's check of existing objects
  shows a reason only for a row that doesn't fit. `start`'s plan names the replication slot it creates, and a failed
  `start` says "possibly the slot" when preflight may not have created one. Discarding a setup that never ran `check`
  no longer mentions a "Preflight" Flight; it also drops the empty mirror database a failed `start` left, as it does
  the empty change-log schema. A self-managed server's refusal says how to remove its setup records.

## 0.5.0rc2

A second release candidate for 0.5.0. In a new organization, 0.5.0rc1's "Setup" Flight couldn't get past its
`bootstrap` action; this release fixes that. Setup's start now also runs at most two backfills at once.

- **Fixed: setup's `bootstrap` now registers the "Setup" Flight** in `cdc_ops.flights`, where the operations Dive
  and `cdc-flight-deploy setup` find it. Before, in a new org, every action after `bootstrap` stopped with "No
  "Setup" Flight is registered", and the Dive's Setup view had no Flight to run. For an org set up with 0.5.0rc1,
  run `cdc-flight-deploy setup bootstrap` again: it brings the existing "Setup" Flight to the new release and
  registers it.
- **`cdc-flight-deploy setup` takes `--expect-user`.** With it, the client refuses to run unless the MotherDuck token
  belongs to that user, as the deploy tools already do.
- **Setup's start runs at most two backfills at once.** It splits a new source's tables into two lanes. Each
  backfill starts its lane's next table when it ends, so the rest wait their turn, and a table that fails doesn't
  hold up the tables behind it. The Setup Flight's `status` names a lane's next table if its lane stops. The
  backfill Flight declares a new config key, `CDC_BACKFILL_QUEUE` ([docs/flights.md](docs/flights.md)), so plan and
  apply each source once after upgrading: the plan shows `update: config` for its backfill Flight.

## 0.5.0rc1

A release candidate for 0.5.0. It adds the "Setup" Flight, which takes a new PostgreSQL source from its setup
answers to running Flights ([docs/setup.md](docs/setup.md)), and each `--apply` now saves the deploy file in
MotherDuck. Read [docs/upgrading.md](docs/upgrading.md#upgrading-to-050-the-deploy-file-in-motherduck) before
upgrading.

- **Redeploy the notifier after upgrading.** Its alert rules now know MySQL's two new hold codes, `zero_date` and
  `undecodable_text`: a value that can't be stored exactly, so the table needs a resync. A PostgreSQL-only
  organization's alerts don't change, so redeploy it when convenient. Redeploy it before adding a MySQL source.
- **A guided first-time setup for a PostgreSQL source.** The org's "Setup" Flight takes a new source from a few
  answers to running Flights in four stops: the owner's answers, the server settings, the DBA's setup script and
  the password typed into MotherDuck's secret form, then one approval. It stores the answers, generates the
  server checklist and the DBA script, tests the connection, checks the database, then deploys the source's
  Flights, runs preflight, turns ingest on and starts the backfills. No step needs a file on your machine, and no
  setup tool sees the database role's password. An agent drives it: the agent beside the operations Dive,
  claude.ai with the MotherDuck connector, or `cdc-flight-deploy setup` from a shell. See
  [docs/setup.md](docs/setup.md).
- **Setup covers Amazon RDS, Aurora and Supabase.** A self-managed server with its own CA, a bastion host, and a
  read replica source are set up by hand, with [docs/setup-manual.md](docs/setup-manual.md) and
  [docs/read-replica.md](docs/read-replica.md).
- **Each `--apply` saves the deploy file in MotherDuck.** The deploy tool saves a copy of the source's deploy
  file, with its CA certificate files, in the table `cdc_deploy.deploy_files`: a new revision whenever the file
  changes. `cdc-flight-deploy file <source>` prints the latest revision (`--revision N` an older one), and
  `--out DIR` writes it to a folder ready to plan, so a lost deploy file can be recovered and a deploy rolled
  back. As the Flights' owner, create the MotherDuck database `cdc_deploy` once
  ([docs/upgrading.md](docs/upgrading.md#upgrading-to-050-the-deploy-file-in-motherduck)); until it exists, an
  `--apply` still deploys the Flights. The deploy file's comments are now scanned for credentials too.
- **The plan names what an update changes inside each Flight.** When a Flight's source code changes, the plan
  lists each setting the `--apply` changes with it (the package, run logs, CA certificate, SSH tunnel,
  dropped-column mode, owner settings), so a setting change can't pass as a package upgrade. Turning off a
  Flight's run logs or its SSH tunnel is a warning in the plan: approving the plan approves it.
- **Fixed: creating a replication slot could fail with `could not map filenode "…" to relation OID`**
  (`filenumber` on PostgreSQL 16 and later). When another session created or rewrote a table while a new slot was
  being made, PostgreSQL could leave the slot unable to decode it, and the run failed. Now the new slot is
  dropped and created again, as for the race 0.4.0 already handles, up to three attempts. An existing slot that
  reports this error is handled as before.
- **The change log's key changes gain one nullable column.** Each Flight adds `key_changes.detail` (VARCHAR) to
  an existing store the first time it runs on 0.5.0. For PostgreSQL sources it stays empty: it holds the column
  name when a MySQL table is held for a value it can't store. Rolling back to 0.4.x is safe, since earlier
  releases don't read the column. **Any update order works:** every 0.5.0 Flight adds the column before reading
  it.
- **Fixed: Flight runs setting up the same store at once could fail.** When two runs created a store's missing
  tables or columns together (the first runs after an upgrade that adds mirror columns, or a new source's first
  backfills), one failed with a catalog write-write conflict. Two first backfills of tables in the same schema
  could also fail with `<table> already has an active backfill` though no other backfill existed, leaving the
  table unbackfilled. Now each waits for the other's change (up to a minute) and goes on.
- **Fixed: the "Delete source" action could drop a heartbeat table another source uses.** If two sources in the
  same PostgreSQL database shared the heartbeat table public.md_cdc_heartbeat (the default), deleting one dropped
  the table, or told a DBA to, and that broke the other source's ingest Flight. Now it deletes only the deleted
  source's rows, and drops the table only when no other publication includes it and no other rows remain; the SQL
  lines it prints for a DBA keep the same check.
- **The Flights secret can hold only the password.** A source's deploy file can name its connection
  (`[postgres] host`, `port`, `database` and `user`; MySQL: `host`, `port` and `user`), and its Flights secret
  then holds only the database role's password (key `PASSWORD`). The deploy bakes the connection into each
  source Flight's source code. A deploy file without these keys deploys exactly as before (the whole DSN in the
  secret). Switching a deployed source between the forms is a warning in the plan.
- **The plan's SSH line no longer names the bastion's host or user:** it shows
  `ssh: through a bastion host, host key <fingerprint>`.
- **A blank `CDC_DSN_ENV` means the default variable `CDC_PG_DSN`,** as an unset one does; before, a blank
  value made the Flight report its Flights secret as missing.

## 0.4.2

- **Fixed: a source with a CA certificate file (`pg_ca_file`) couldn't run its PostgreSQL Flights.** Since
  0.3.0, the deploy tool baked the CA certificate file's sha256 into those Flights where the package's commit
  belongs, so each one refused to start (`version_check failed`) and exited 1. Sources with a built-in CA
  certificate (`pg_ca`) and MySQL sources weren't affected. After upgrading, plan and apply each affected source
  once: the plan shows `update: source_code` for its PostgreSQL Flights (preflight, ingest, backfill,
  table-membership, epoch and delete-source).
- **Known issue:** if two sources in the same PostgreSQL database share the heartbeat table
  public.md_cdc_heartbeat (the default), the "Delete source" action drops it, or tells a DBA to, and that breaks
  the other source's ingest Flight. Until a fix ships, keep the table: delete only the deleted source's row
  (`DELETE FROM public.md_cdc_heartbeat WHERE id = '<source>'`).

## 0.4.1

A performance fix for every PostgreSQL source, and a configurable ingest Flight schedule. It also carries groundwork
for MySQL sources (planned for 0.5.0), which changes nothing for a PostgreSQL source apart from what's listed below.

- **The ingest Flight uses about 40% less CPU per transaction.** Before uploading, ingest checks each change-log
  chunk it writes. For the format-3 change log, which every source writes once all its Flights run 0.2.0 or later,
  that check took a slow row-by-row path, about 6 times the CPU of the format-2 check. It now takes the fast
  columnar path, as format 2 does. Nothing stored changes, and a chunk the check rejects is rejected with the same
  error as before. On a Flight, a TPC-C drain used about 40% less CPU per transaction and went from 147 to 203
  transactions a second.
- **The ingest Flight's schedule can be set.** `[ingest] schedule` in the source file sets the ingest Flight's
  cron, from every 2 minutes to hourly; the default stays `*/3 * * * *`, and it applies only while
  `[ingest] enabled = true`. `[flights.ingest] schedule` is still refused, and says to use the new key. A file
  without it deploys exactly as before.
- **The deploy file names the source's database type.** `source_database_type` (absent: `postgres`, the only type
  in this release) prepares for MySQL sources in 0.5.0. Existing files need no change. Each plan's first line now
  ends with `, source database type postgres:`, and a deployed source's type can't change
  ([docs/flights.md](docs/flights.md#deploy-a-sources-flights)).
- **The alerts view is now per source database type** (version 3). Applying a source's 0.4.1 deploy installs it.
  A 0.4.0 notifier reads it unchanged, and for a PostgreSQL-only organization its alerts are the same. Redeploy
  the notifier when convenient to keep it current.
- **A Flight whose cron runs unevenly** (such as `0 9-17 * * *`) now records its longest gap as `interval_s`, so
  absence alerts wait for that gap.
- **`cdc_ops.sources` records each source's database type** (`source_kind`). Ingest writes it, NULL for
  PostgreSQL, so existing rows don't change; the alerts view reads it.
- **Code that imports `cdc_flight` itself:** more modules moved into `cdc_flight.core`. Every 0.4.0 import path
  and name still works. A test that patches `cdc_flight.bootstrap.source_binding` should patch
  `cdc_flight.sources.postgres.stream.source_binding` instead.
- **Upgrading:** plan, check the ingest Flight's schedule line (a cron set in the MotherDuck UI shows as a change;
  keep it with `[ingest] schedule`), apply, then redeploy the notifier when convenient.

## 0.4.0

The code is restructured into a source-neutral core and a PostgreSQL adapter, the groundwork for more sources
(MySQL is planned for 0.5.0). Nothing changes for a PostgreSQL source: the change-log formats, the fold rules, the
SQL apply uses to update the mirror, and every Flight's behaviour are as in 0.3.1, apart from the fix below. Read
[docs/upgrading.md](docs/upgrading.md#upgrading-to-040-the-stores-source-kind) before upgrading.

- **A new replication slot is tested before it's used.** PostgreSQL can create a logical replication slot that
  fails its first decode when another session creates and alters tables at that moment. This is an unfixed
  PostgreSQL race, seen on every version tested, 13 to 18. The Flights now test-decode each new slot and recreate
  it if needed. A slot that still can't decode holds the source for the "Recover slot" action
  ([docs/limits.md](docs/limits.md)).
- **The Dive offers "Recover slot" for a slot that can't decode.** A slot that exists but can't decode now shows as
  Needs action, "Replication slot can't decode", and the Source page recommends the "Recover slot" action, as it
  does for a lost slot. Dives deployed before 0.4.0 don't show it; use the epoch Flight's `recover-slot` action
  through the action API there ([docs/runbooks.md](docs/runbooks.md)).
- **The change log records its source's kind.** Ingest adds one nullable column, `protocol_v2.source_kind`, to an
  existing store on its first 0.4.0 run. A PostgreSQL source keeps it empty, which means PostgreSQL, so nothing
  already stored changes.
  - **Any update order works:** apply, backfill, compaction and the actions read a store without the column
    as PostgreSQL.
  - **Rolling back to 0.3.x is safe:** earlier releases don't see the column.
- **Code that imports `cdc_flight` itself:** the modules moved into `cdc_flight.core` and
  `cdc_flight.sources.postgres`. Every old import path still works, as an alias of the moved module. Deployed
  Flights, the commands and the deploy tools are unaffected.
- **The `[ssh]` extra** pins `cryptography` 51.0.1.
- **Upgrading:** `uvx --from motherduck-cdc-flight==0.4.0 cdc-flight-deploy flights <source>.toml`, then `dive` and
  `notifier` as usual. Every Flight's plan shows its new package version.

## 0.4.0rc1

A release candidate for 0.4.0. The code is restructured into a source-neutral core and a PostgreSQL adapter, the
groundwork for more sources (MySQL is planned for 0.5.0). Nothing changes for a PostgreSQL source: the change-log
formats, the fold rules, the SQL apply uses to update the mirror, and every Flight's behaviour are as in 0.3.1,
apart from the fix below. Read [docs/upgrading.md](docs/upgrading.md#upgrading-to-040-the-stores-source-kind)
before upgrading.

- **A new replication slot is tested before it's used.** PostgreSQL can create a logical replication slot that
  fails its first decode when another session creates and alters tables at that moment. This is an unfixed
  PostgreSQL race, seen on every version tested, 13 to 18. The Flights now test-decode each new slot and recreate
  it if needed. A slot that still can't decode holds the source for the "Recover slot" action
  ([docs/limits.md](docs/limits.md)).
- **The change log records its source's kind.** Ingest adds one nullable column, `protocol_v2.source_kind`, to an
  existing store on its first 0.4.0 run. A PostgreSQL source keeps it empty, which means PostgreSQL, so nothing
  already stored changes.
  - **Any update order works:** apply, backfill, compaction and the actions read a store without the column
    as PostgreSQL.
  - **Rolling back to 0.3.x is safe:** earlier releases don't see the column.
- **Code that imports `cdc_flight` itself:** the modules moved into `cdc_flight.core` and
  `cdc_flight.sources.postgres`. Every old import path still works, as an alias of the moved module. Deployed
  Flights, the commands and the deploy tools are unaffected.
- **The `[ssh]` extra** pins `cryptography` 51.0.1.
- **Upgrading:** `uvx --from motherduck-cdc-flight==0.4.0rc1 cdc-flight-deploy flights <source>.toml`, then `dive` and
  `notifier` as usual. Every Flight's plan shows its new package version.

## 0.3.1

The package's new name. Nothing else changes.

- **The package is now `motherduck-cdc-flight`** on PyPI, and the repository is
  github.com/motherduckdb/motherduck-cdc-flight (the old address redirects). The `cdc_flight` module and the commands
  (`cdc-flight`, `cdc-flight-deploy`, …) keep their names. Releases up to 0.3.0 stay on PyPI as
  `motherduck-pg-cdc-flight`.
- **Upgrading:** `uvx --from motherduck-cdc-flight==0.3.1 cdc-flight-deploy flights <source>.toml`, then `dive` and
  `notifier` as usual. Every Flight's plan shows `update: source_code, requirements_txt`: they install the new name
  from then on ([docs/upgrading.md](docs/upgrading.md#upgrading-to-031-the-packages-new-name)).
- **A self-managed environment** that installed the old package with pip (not `uvx`, not the Flights) should remove
  it first: `pip uninstall motherduck-pg-cdc-flight`. Both packages contain `cdc_flight`, and with both installed the
  import is ambiguous.
## 0.3.0

Read [docs/upgrading.md](docs/upgrading.md) before upgrading: soft delete is one-way for a source.

- **The package is moving:** 0.3.0 is the last release published as `motherduck-pg-cdc-flight`. From 0.3.1 on it's
  `motherduck-cdc-flight` on PyPI and github.com/motherduckdb/motherduck-cdc-flight on GitHub; `cdc_flight` and the
  commands keep their names. Upgrading to 0.3.1 uses the new name:
  `uvx --from motherduck-cdc-flight==0.3.1 cdc-flight-deploy …`.
- Everything in 0.3.0rc1 (below), and since then:
- **SSH tunnels report their key exchange** in the run log (`kex=…`), and preflight warns when it isn't post-quantum;
  a bastion running OpenSSH 9.9 or later uses `mlkem768x25519-sha256`
  ([docs/setup-manual.md](docs/setup-manual.md#bastion-host-private-databases)).
- **Choosing the RDS CA, and TLS key exchange:** docs/flights.md recommends RDS's stronger CAs (`rds-ca-rsa4096-g1`
  or `rds-ca-ecc384-g1`; `rds-global` already includes their roots), and explains that the Flights offer the
  post-quantum group `X25519MLKEM768` first, which the server may choose
  ([docs/flights.md](docs/flights.md#postgresql-tls-verify-full)).
- **Preflight never re-creates a registered source's missing slot.** Re-creating it would silently skip every
  change since the old slot's confirmed position. Preflight now refuses, with or without `CDC_CREATE_OBJECTS`, and
  names the "Recover slot" action.
- **The Dive keeps a quarantine (those made with the Quarantine action) in "Gaps and quarantines"** after the
  resync that closes it, marked closed, instead of dropping it.
- **Tables read Queued in the Dive right after "Recover slot" or "Skip to LSN",** instead of looking healthy until
  the next apply run.

## 0.3.0rc1

A release candidate for 0.3.0. Read [docs/upgrading.md](docs/upgrading.md) before upgrading: soft delete is
one-way for a source.

- **Upgrade without a checkout**: the deploy tools ship as one command, `cdc-flight-deploy flights|dive|notifier`,
  with the scripts' flags and plans. An upgrade is
  `uvx --from motherduck-pg-cdc-flight==X.Y.Z cdc-flight-deploy …` per step, with no git, checkout or Node
  (the operations Dive's bundle ships in the package). An installed command deploys its own release only; a
  commit pin still needs a checkout and `scripts/` ([docs/upgrading.md](docs/upgrading.md)).
- **SSH tunnels**: a database without a public endpoint can be reached through an SSH bastion host
  (the deploy file's `[ssh]`). The bastion's host key is pinned, the private key lives in a Flights secret, and
  the tunnel's settings are baked into the PostgreSQL Flights like the CA. TLS stays end to end: with `pg_ca` or
  `pg_ca_file`, `verify-full` checks the database's own name ([docs/setup-manual.md](docs/setup-manual.md#bastion-host-private-databases),
  [docs/flights.md](docs/flights.md#ssh-tunnel), [docs/limits.md](docs/limits.md#ssh-tunnels)).
- **Soft deletes**: a table, or a source's default, can keep deleted rows in the mirror, marked
  `_cdc_deleted`, instead of removing them. Set it with the deploy file's `[apply] deletes` or the "Change delete
  handling" action. It's one-way for the source: once a table keeps deleted rows, an earlier release refuses the
  source ([docs/tables.md](docs/tables.md#soft-deletes)).
- **`REPLICA IDENTITY FULL` is optional** for tables with TOAST-capable columns, once every Flight of a source
  runs this release: unchanged large values are filled from the mirror. A table held for it clears and needs one
  resync ([docs/upgrading.md](docs/upgrading.md#upgrading-to-030s-optional-replica-identity-full)).
- **Row-level security can't make a mirror partial**: source connections read with `row_security = off`, so a
  read that a policy would filter fails instead of returning part of a table. Preflight and add-table refuse a
  table whose policies apply to the CDC role, unless the role is exempt or has its own read-all policy, and a
  backfill refuses to start on one ([docs/setup-manual.md](docs/setup-manual.md#3-the-dba-script-part-1-the-role-stop)).
- **delete-source turns off its source's Flights' schedules**, so they stop running and refusing. It deletes
  none: "Removing leftover Flights" says how ([docs/operations.md](docs/operations.md#removing-leftover-flights)).
- **Your own CA certificate** (`pg_ca_file = "<path>"` in the deploy file): any provider's database gets
  `verify-full` against the CA certificates you supply. The PostgreSQL Flights carry them pinned, the deploy plan
  shows their fingerprint and earliest expiry, and a database behind an SSH tunnel can use them
  ([docs/flights.md](docs/flights.md#a-ca-file---pg-ca-file)).
- **A pinned Supabase CA** (`pg_ca = "supabase"`) for `verify-full` to Supabase
  ([docs/flights.md](docs/flights.md#postgresql-tls-verify-full)). Supabase isn't qualified yet; its direct host
  needs the IPv4 add-on ([docs/setup.md](docs/setup.md)).
- **Preflight tells an IPv6-only database host from one that doesn't resolve**: Flights connect over IPv4 only,
  and each case gets its own message.
- **Release candidates** (`X.Y.ZrcN`) can be pinned like a release: `package = "0.3.0rc1"` installs that
  version from PyPI.
- **The operations Dive** adds the "Change delete handling" action, shows which schedules delete-source turned
  off, and has an "Agent guide" panel on the Overview; its docs links point to the deployed release.
- **The notifier's next deploy shows a change** to its source: the ops schema it carries adds the soft-delete
  columns (add-only), and a code comment moved. Alerting behaves the same.

## 0.2.0

Read [docs/upgrading.md](docs/upgrading.md) before upgrading: the format-3 change log and column
exclusion are one-way for a source.

- **Format 3 change log**: a source's change log moves to format 3 on its own, in place at a unit end, once
  every Flight of the source runs this release. No table is resynced, and a new source starts in format 3. It's
  one-way: after the switch, an earlier release refuses the source ([docs/upgrading.md](docs/upgrading.md)).
- **Column exclusion**: a table can exclude columns so their values never reach MotherDuck. Ingest stores an
  excluded column's cells with no value, and the mirror has no such column ([docs/tables.md](docs/tables.md#excluded-columns)).
  - Set the list with the "Change excluded columns" action (a dry-run preview, then a confirmed run), or when
    enabling a table (the "Enable" action's `CDC_EXCLUDE`). `apply_status.excluded_columns` lists a table's.
  - Adding an exclusion takes effect from the next ingest run; the mirror drops the column then. Values
    captured before then stay in the change log until compaction drops those days, after every mirror of the
    source has applied them, and in any database history (snapshots, point-in-time restore) until it expires.
    Removing an exclusion starts a resync.
  - Ingest checks the source catalog at every schema change of such a table. A change it can't match to the
    excluded columns (a rename of one of them) hides every column except the key and holds the table.
  - One-way: once an exclusion takes effect on a source, an earlier release refuses the source.
- **Native mirror types**: a table's mirror built after every Flight runs this release (a new table, or a
  resync) maps uuid to UUID, interval to INTERVAL, and one-dimensional arrays of common types to LISTs
  (interval and arrays outside key columns), instead of VARCHAR. Existing mirrors keep their types until resynced. The "Resync" action's `CDC_TYPES=text` keeps
  PostgreSQL's text form for a table whose values native types can't hold
  ([docs/how-it-works.md](docs/how-it-works.md)).
- **A resync that ingest hasn't caught up with waits** (`waiting_for_ingest`) and starts after the next
  ingest run, instead of failing the backfill run.
- **Aurora PostgreSQL qualified** on 17.11, capturing from the writer (cluster endpoint), including failover,
  fail-back and writer reboots ([docs/limits.md](docs/limits.md#tested-setups)). Aurora readers can't be a
  source; preflight refuses their endpoints ([docs/read-replica.md](docs/read-replica.md)).
- **Every Flight that reads the change log records its release level** (ingest, compact, epoch and
  delete-source too), so the format-3 switch and column exclusion wait until every Flight is updated. The deploy
  declares opted-out destructive Flights not deployed, and its summary names any Flight the switch waits for.
- **Alerting** ([docs/alerting.md](docs/alerting.md)):
  - **An `alerts` view in `cdc_ops`** with one row per active alert: severity (page, notify or daily digest),
    source, table, message, the next step (actions named by their Dive label), start time, value and threshold.
    It's computed from the `cdc_ops` tables when read, so any monitoring tool can read it through the `cdc_ops`
    share. The rules:
    - page: absent ingest, retained WAL past half its limit (or over 50 GiB with no limit), a lost slot, a table
      over 1 h behind, a stuck recovery;
    - notify: a recovery started, failing ingest or apply runs, held tables, backfills that failed or stalled, a
      read replica's heartbeat and lag, a paused table near its retention expiry, a deployed Flight gone or
      stuck;
    - daily digest: compaction problems, retention expiry, storage budget and growth, long source transactions.
  - **A notifier Flight** sends each new alert, each escalation and each resolve once, to Slack, a signed
    webhook, PagerDuty (Events v2) or email (SMTP on port 587, or the provider's HTTPS API through the webhook),
    plus a daily digest. Delivery is at least once, retried with backoff, and a failing channel raises an alert
    of its own. A flapping alert's notify messages are held, but pages are always sent. Messages can leave out
    labels, table names and texts (`CDC_ALERT_MESSAGE_DETAIL = ids`).
  - **Without a channel** (`routes = "none"`), the notifier records alerts without sending anything and needs no
    secret. A channel added later gets each alert that's still open, once
    ([docs/alerting.md](docs/alerting.md#without-a-channel)).
  - **Immediate kicks:** ingest (a newly lost slot), apply (a table newly held, or a third failed run in a row),
    backfill (a failed run) and the epoch Flight (a new epoch) start the notifier at once. Every 5 minutes the
    notifier also runs on its own schedule, which catches what a broken Flight can't report.
- **Per-source alert settings in the deploy file:** a new `[alerts]` section sets thresholds, disables a rule or
  mutes alerts until a time (`muted_until`), per rule or for the whole source. `deploy_flights.py --apply` writes
  them to `cdc_ops.alert_settings`, never to Flight config, so someone who can only run a Flight can't change or
  silence alerts. The plan shows them, and they're part of the plan digest.
- **Deploy the notifier with `scripts/deploy_notifier.py`** (plan, then `--apply --expect <digest>`), from a file
  like [docs/notifier.example.toml](docs/notifier.example.toml). Its `[alerts]` section sets every source's
  defaults. The channels' keys go in one Flights secret (`cdc_alerts` by default). **Deploy the notifier first,
  then redeploy each source,** so ingest, apply, backfill and the epoch Flight learn the notifier's id
  (`CDC_NOTIFY_FLIGHT_ID`). Until then, alerts arrive on the notifier's schedule only.
- **`cdc_ops.flights` records each Flight's schedule** (`schedule`: the cron or `none`; `interval_s`;
  `schedule_since`; `max_runtime_sec`), so an ingest deployed disabled during setup is never alerted as absent.
- **Run logs in MotherDuck**: each Flight run's structured log lines go to `cdc_ops.run_logs`, tagged with the
  source, command, Flight, run, table, slot, epoch and mirror, for the Dive's log view. Rows are written in one
  batch at the end of the run, best effort, and are pruned after the retention. They hold node ids, statuses,
  counts, names, warning templates and exception type names, never messages, DSNs, passwords, tokens or hosts,
  and every captured value passes a redaction step ([docs/operations.md](docs/operations.md#run-logs)).
- **The deploy file's `[logs]`**: `enabled` (default `true`) and `days` (1-30, default 7). The setting is baked
  into each Flight's stub, never a Flight config key, so whoever runs a Flight can't change it. `cdc_ops.flights`
  records it (`logs_enabled`, `logs_days`).
- **delete-source removes the source's `cdc_ops` rows**: its dry run counts them per table, and the real run
  removes them once the source is deleted: status and run tables, `sources`, `flights`, the alerting tables and
  `run_logs`. `audit` (including the deletion's own record) and shared `*` rows are kept. A tombstone,
  `cdc_ops.deleted_sources`, stops every writer from bringing the rows back. `deploy_flights.py` refuses a
  deleted source id unless `--reuse-deleted-source <id>` is passed after the source's store is recreated
  ([docs/operations.md](docs/operations.md#the-delete-source-flight)).

**Upgrade notes** ([docs/upgrading.md](docs/upgrading.md)):
- **The format-3 change log is one-way:** once every Flight of a source runs this release, the next ingest run
  switches its change log in place, and from then on an earlier release refuses the source. Check
  `protocol_v2.format_version` before deploying from an older checkout.
- **Column exclusion is one-way:** the first time an excluded column takes effect, an earlier release refuses
  the source (its `min_reader` becomes 4).
- **`[flights.delete-source] max_runtime_sec` must be at least 300:** a deploy file that sets less fails its
  next plan. Raise it, or remove it for the default, 600.
- **`[logs]` is on by default and baked into every stub,** so the first plan after upgrading shows `update:
  source_code` for every Flight. Add `[logs] enabled = false` to keep a source's logs off.
- **The schedule's start is recorded at the first deploy:** a source's `flights` rows from an earlier release
  have no recorded schedule, so `schedule_since` is set at that deploy, and an "absent ingest" alert already
  firing for that source restarts its clock then.
- **Known limit: the notifier installs a pinned `duckdb` from PyPI.** A PyPI outage (or a MotherDuck Flight
  scheduler outage) stops it along with the other Flights, and nothing inside MotherDuck can report that. Set an
  external dead-man's switch (`HEARTBEAT_URL` in the notifier's secret, pinged after every run), or monitor
  `cdc_ops.main.alerts_heartbeat` from outside ([docs/alerting.md](docs/alerting.md#when-the-notifier-itself-stops)).

## 0.1.0

The first PyPI release. An experimental release without official support.

- **PostgreSQL CDC Flights**: preflight, ingest, apply, backfill and compact, writing a durable change log
  (format 2) and typed mirror tables in MotherDuck.
- **Read replica (standby) sources** on PostgreSQL 16+, with an external heartbeat writer
  ([docs/read-replica.md](docs/read-replica.md)).
- **Action Flights and their API** ([docs/actions-api.md](docs/actions-api.md)): table-action,
  table-membership, quarantine, epoch and delete-source; owner-only, each a dry-run preview followed by a
  confirmed real run, with one result envelope.
- **Dropped and renamed columns**: an unambiguous dropped column is retired (old values kept, NULL for new
  rows) or removed, per source with a per-table override, without rebuilding the table; an ambiguous drop or
  rename holds and is answered with the "Resolve missing columns" action. A source type change under the same
  mirror type names both types and is cleared with the "Confirm type change" action.
- **Deploys record release levels**, so a feature that needs every Flight updated is active once the deploy
  finishes.
- **The operations database (`cdc_ops`)** and its Dive: every source and table, holds with their actions
  named by label, the agent guide, a 60-second refresh, and forms for the owner actions
  ([docs/dive.md](docs/dive.md)).
- **Flights install the package** from this repository at a pinned commit, or from PyPI by version.

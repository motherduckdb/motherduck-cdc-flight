# Project status

Updated 2026-12-27. What is built, the open work, and the constraints to preserve. This is an
experimental release without official support. How to work in the repository is in
[DEVELOPING.md](DEVELOPING.md).

## What is built

- **Ingest** ([dev-docs/log-format.md](dev-docs/log-format.md)): preflight, then bounded `pgoutput` ingest
  into the durable change log in whole units, with pipelined flush (collect, fence, acknowledge, submit) and
  replication feedback that follows only durable unit ends. Format 3 is written (a source switches in place,
  one-way, once every Flight runs 0.2.0; a new source starts in it); format 2 stays readable. Goldens freeze
  both encodings.
- **Column exclusion** ([docs/tables.md](docs/tables.md#excluded-columns),
  [dev-docs/apply.md](dev-docs/apply.md#excluded-columns)): a per-table list whose values never reach
  MotherDuck (EXCLUDED cells in format 3), set by the "Change excluded columns" action or the "Enable"
  action's `CDC_EXCLUDE`; the mirror drops the column when it takes effect; a strict catalog check at each
  schema change, failing closed; removing an exclusion resyncs. One-way per source (`min_reader` 4).
- **Native mirror types** ([docs/how-it-works.md](docs/how-it-works.md#types-in-the-mirror)): uuid, interval and
  one-dimensional arrays of mapped types map natively in a mirror built after every Flight runs 0.2.0;
  `CDC_TYPES=text` on "Resync" is the way out.
- **Apply** ([dev-docs/apply.md](dev-docs/apply.md)): typed mirrors per table, folded server-side in SQL,
  with the Python fold for the batches SQL can't take; the two folds are held equal by differential tests.
  Per-table holds, quarantine of whole units, catalog checks for DDL that writes no WAL.
  A dropped column is retired or removed without a rebuild; an ambiguous drop or rename is answered with the
  "Resolve missing columns" action. Gated features activate at deploy, which records each Flight's release level.
- **Backfill** ([dev-docs/backfill.md](dev-docs/backfill.md)): generations from a snapshot, caught up from
  the log and published atomically; resync and abandonment; log-only starts; the Flight re-triggers itself
  until published.
- **Table membership** ([docs/tables.md](docs/tables.md)): the registry is the table set; one bad table is
  held alone and ingest continues; `cdc-flight-tables add/remove`.
- **Keyless insert-only capture**: append mode for tables without a key (inserts only; see open work).
- **Retention** ([docs/retention.md](docs/retention.md)): consumer pins, daily compaction, ledger pruning,
  consumer expiry (report mode by default), source epoch transitions.
- **Operations**: every Flight writes its status to `cdc_ops` (best effort, never fails a run); the
  operations Dive reads it ([docs/dive.md](docs/dive.md)). Each run's structured log lines go to
  `cdc_ops.run_logs`, redacted ([docs/operations.md](docs/operations.md#run-logs)), and the Dive's Logs page
  shows them ([docs/dive.md](docs/dive.md)). Operator-action Flights are owner-only, with a
  15-minute dry-run preview and typed confirmations: table-action, quarantine, epoch, table-membership and
  delete-source ([docs/operations.md](docs/operations.md)).
- **Alerting** ([docs/alerting.md](docs/alerting.md)): the `cdc_ops` `alerts` view (page, notify, daily
  digest) and a notifier Flight that sends to Slack, a webhook, PagerDuty or email, or records alerts only
  (`routes = "none"`), with per-source settings in the deploy file and immediate kicks from the Flights.
- **Releases**: published to PyPI (`motherduck-cdc-flight`) from a `v*` tag by trusted publishing
  ([DEVELOPING.md](DEVELOPING.md#releasing)); 0.2.0 adds format 3, column exclusion, native types, alerting
  and run logs; the latest is 0.7.0, released 2026-12-28 ([CHANGELOG.md](CHANGELOG.md)).
- **Flights**: every Flight is a package stub pinned to a PyPI release or a merged commit; `deploy_flights.py` plans and
  applies a source's Flights; ingest chains apply, and backfill chains itself
  ([docs/flights.md](docs/flights.md)). Verify-full TLS with pinned RDS CAs (`--pg-ca`).
- **PostgreSQL**: 13 to 18 ([docs/limits.md](docs/limits.md)); a read replica (standby) can be the source,
  on PostgreSQL 16+, qualified on self-managed 16, 17 and 18 and on RDS for PostgreSQL 16.15 and 17.11
  ([docs/read-replica.md](docs/read-replica.md)).
- **Performance**: measured on F16 in us-east-1 ([docs/performance.md](docs/performance.md)). TPC-C on
  format 3 with 0.4.1 drains about 203 transactions a second (147 on 0.4.0) and, on a 2-minute schedule,
  sustains 4,500 tpmC and holds 5,000 at the edge. The default ingest schedule is `*/3`, and
  `[ingest] schedule` changes it.
- **Guards**: authority and budget registries checked against the code
  ([dev-docs/authority.md](dev-docs/authority.md)); typed state transitions with checked row counts; bounded
  invariant audits; `tests/test_docs.py` for links, doc paths cited from code and the frozen pins.

## Open work

**Planned for 0.3.0:**

- dropping the `REPLICA IDENTITY FULL` requirement for tables with TOAST-able columns (**done**, item 11);
- a CA-file option: a customer's own CA certificate baked into the Flights, so any database can use
  `verify-full` (item 1);
- SSH tunnels through a bastion host, for databases without a public endpoint (item 13);
- refusing tables with row-level security that would make a backfill read fewer rows than exist (**done**, item 14);
- delete-source turning off its own Flights' schedules (**done**, item 8);
- a soft-delete mode (**done**, item 12);
- upgrade commands that need no repository checkout (**done**, item 7).

**0.4.0, released 2026-12-05:** pluggable sources (item 19, **done**). The code is restructured into a
source-neutral core and per-source adapters, with no behaviour change for PostgreSQL. No new features: the
change-log formats, fold rules and Flights' behaviour stay exactly as in 0.3.0, with one fix: PostgreSQL can
create a replication slot that fails its first decode when another session creates and alters tables at that
moment. Each new slot is now test-decoded and recreated if needed, and a slot that still can't decode pages for
the "Recover slot" action and a resync of every table ([docs/limits.md](docs/limits.md)).

**0.4.1, released 2026-12-07:** a performance fix, a configurable ingest schedule and groundwork for MySQL
([CHANGELOG.md](CHANGELOG.md)):

- ingest checks each format-3 chunk on the fast columnar path, as format 2 does, so the ingest Flight uses about
  40% less CPU per transaction;
- `[ingest] schedule` sets the ingest Flight's cron, from every 2 minutes to hourly (default `*/3`);
- the deploy file names the source's database type (`source_database_type`, absent: `postgres`), the alerts view
  is per database type (version 3), and `cdc_ops.sources` records each source's type;
- a Flight whose cron runs unevenly records its longest gap as `interval_s`, so absence alerts wait for it.

**0.5.0, released 2026-12-15:** guided first-time setup and the deploy file in MotherDuck ([CHANGELOG.md](CHANGELOG.md)):

- the "Setup" Flight takes a new PostgreSQL source (Amazon RDS, Aurora, Supabase) from a few answers to running
  Flights, with one approval, at most two backfills at once, and the operations Dive's Setup view (item 18);
- each `--apply` saves the deploy file in the owner-only table `cdc_deploy.deploy_files`, every revision kept;
  `cdc-flight-deploy file` prints or writes one back
  ([docs/flights.md](docs/flights.md#the-deploy-file-in-motherduck));
- the plan names what an update changes inside each Flight; turning a Flight's run logs or SSH tunnel off is a
  warning;
- the Flights secret can hold only the database role's password;
- MySQL groundwork: the hold codes `zero_date` and `undecodable_text`, the nullable `key_changes.detail` column,
  and the password-only `[mysql]` keys. MySQL isn't a supported source yet (item 19).

**0.5.1, released 2026-12-16:** a read replica source and clearer setup ([CHANGELOG.md](CHANGELOG.md)):

- setup takes a source from an Amazon RDS for PostgreSQL read replica (PostgreSQL 16 or later): the DBA script runs
  on the primary and schedules the pg_cron heartbeat job, and setup's start creates the slot on the read replica
  (item 18);
- the "Delete source" action's DBA lines drop the database role `cdc_<source>` when the source connects as it;
- setup's steps are numbered 1 to 4, its plan shows the check's items in words, and `draft` fills in the org's
  MotherDuck region when the answers don't give it.

**0.5.2, released 2026-12-16:** BC dates and connection fixes ([CHANGELOG.md](CHANGELOG.md)):

- BC dates and timestamps from PostgreSQL are stored as BC values; docs/upgrading.md says which mirrored tables need
  a resync;
- a run holding more than 1024 open files keeps its SSH tunnel and replication connections: every wait uses
  `poll()`, not `select()`;
- an ingest run no longer fails at its end when the network has dropped the connection a long change stream left
  idle: every connection to the source sends TCP keepalives;
- setup lists the Flight addresses of MotherDuck's Azure regions (East US and UK South), and `setup status` shows
  each of start's tables' backfill.

**0.5.3, released 2026-12-21:** text from the initial copy ([CHANGELOG.md](CHANGELOG.md)):

- a table's initial copy, and each resync, reads `inet`, `character(n)` and `xml` columns, and domains over them
  or over `boolean`, in the change log's text form, so a change keyed on such a value finds the copied row;
  docs/upgrading.md has a query that finds the tables to resync.

**0.6.0, released 2026-12-27:** the rebuild queue, schema changes without a resync, and protection against losing
the replication slot to its WAL limit ([CHANGELOG.md](CHANGELOG.md), [docs/upgrading.md](docs/upgrading.md)):

- table rebuilds are stored in a queue per source and run two at a time by default; a lost run is replaced, a
  rebuild that can't succeed is blocked with its reason, and "Resync tables that need it" queues every table that
  needs a resync (item 18);
- some column type changes, and a table renamed within its schema, are followed without a resync once every
  Flight of a source runs 0.6.0;
- ingest records the source's WAL position on each run, the Dive's WAL limit card shows how long an ingest outage
  the slot survives, and new alerts warn before the slot is lost;
- a new command, `cdc-flight-doctor`, prints one source's state from MotherDuck;
- the package requires duckdb 2.0.1;
- breaking, for source adapter authors: a type-mapping lookup requires `kind`.

**0.6.1, released 2026-12-27:** a patch with no new release level; nothing changes on the source database
([docs/upgrading.md](docs/upgrading.md#upgrading-to-061)):

- the docs, the Flight charts, and the Dive's Agent guide and Help tab describe the rebuild queue;
- fixed: after "add" adds a table but its backfill doesn't start (a source not yet on the rebuild queue), the next
  step is "Start first copy" for a table with no replica table, and "Resync" for one that has a replica table.

**0.7.0, released 2026-12-28:** no new release level; nothing changes on the source database
([docs/upgrading.md](docs/upgrading.md#upgrading-to-070)):

- `cdc-flight-doctor --installation <file>` checks several sources, the "Setup" Flight, the notifier and the Dive
  at once, from an installation file, and changes nothing ([docs/operations.md](docs/operations.md));
- `cdc-flight-deploy upgrade <file>` previews an upgrade of the whole installation with one digest; it changes
  nothing, and there is no apply or resume yet;
- an installed `cdc-flight-deploy flights` deploys a source that stays on 0.6.0 or 0.6.1, from that release's
  manifest; each release now ships a manifest, and CI installs the older releases to check them;
- the operations Dive says when a source's Flights record mixed packages;
- fixed: the "Setup" Flight's `start` refuses a draft made for another release.

**Planned for a later release** (roadmap only: each needs a design first):

- MySQL as a source, on the 0.4.0 adapters (item 19);
- schema changes without holds: column renames settled automatically, and an opt-in policy for incompatible
  type changes (item 6);
- column hashing: a keyed hash of a column's values instead of excluding it (item 15);
- row filters on the publication (item 16);
- slot loss and failover: the rest of preventing slot loss, PostgreSQL 17 failover slots, and repairing keyed mirrors
  by comparison instead of a full rebuild (item 17).

A pre-production soak on realistic traffic follows 0.3.0. The items below keep their detail.

1. **Provider qualification**, in this order: Amazon Aurora PostgreSQL (**done** 2026-12-01: 17.11 from the writer;
   readers aren't supported), Supabase, Neon, Google Cloud SQL for PostgreSQL, Azure Database for
   PostgreSQL. **Supabase findings so far:** Flights have no IPv6 egress and Supabase's direct endpoint is
   IPv6-only, so a source needs a paid plan with the IPv4 add-on (the Free plan can't be a source); the
   projects checked share one self-signed CA root, which the CA-file option can bake. Each run checks
   enabling logical replication and the grants, TLS with `verify-full` (RDS CA bundles ship; other providers will
   use the CA-file option), whether a Flight can reach it
   (IPv4-only egress versus IPv6-only endpoints, private networking), poolers, what failover does to the slot,
   idle suspension (Neon), and a full ingest, backfill, apply and delete-source cycle. Results go
   into the qualification tables in [docs/read-replica.md](docs/read-replica.md) and [docs/limits.md](docs/limits.md).
2. **Raising the ingest ceiling.** The TPC-C log analysis is done: format-2 ingest is bound by MotherDuck
   appends (about 1.13 s per ~5.9k-frame batch, about 230 txn/s); a longer schedule, a native decoder and
   splitting slots each buy little or need a large design. Ingest logs per-append timing; the next step
   is deciding, from those logs under load, between configuration levers (DuckDB threads, larger batches, the
   checkpoint threshold) and a separate spool process. Not yet attributed: one ~2 s append COMMIT per batched run; a post-commit
   stall seen with many tables on one page. Sources over 50 tables are unprofiled. A format-3 finding: until
   0.4.1, ingest checked each format-3 chunk on a slow row-by-row path, about 6 times the CPU of the format-2
   check. It now takes the fast columnar path, and ingest uses about 40% less CPU per transaction
   ([CHANGELOG.md](CHANGELOG.md)).
3. **5,000 tpmC with the package install** (**measured**): on 0.4.1, on a `*/2` schedule, 5,000 tpmC holds at the
   edge of the run budget (one judged run took 105.7 of its 110 s), against about 3,000 on 0.4.0, after the
   format-3 fix in item 2. The `*/3` ceiling and apply lag are unmeasured. Dependency installs over 10 s happen in about 1 in 55 runs;
   caching or vendoring them is an option, not started, and waits for support in the Flights platform.
4. **Read replica follow-ups.** Ending an ingest run early when the heartbeat job has stopped (needs a design
   round; never when upstream contact is unknown). Failover and promotion are unsupported.
5. **UPDATE and DELETE on keyless tables** (needs a design). Append mode captures inserts only: an UPDATE
   holds the table, and a DELETE holds it unless `ignore_deletes` is set. Candidates under `REPLICA
   IDENTITY FULL`: a multiset delete/update matching one row equal to the old image, or recording each
   change as history. It changes append apply, not the frozen protocol files.
6. **Schema changes without holds, and automatic recovery** (a later release for the schema part; the rest needs a
   design). Done: an unambiguous drop is retired or removed without a
   rebuild, and an ambiguous one is answered with the "Resolve missing columns" action ([docs/tables.md](docs/tables.md)).
   0.6.0 follows a table rename within a schema and changes a column's type in place where the replica table can
   ([docs/tables.md](docs/tables.md#source-ddl)).
   Next:
   - settle renames automatically from the source catalog's column numbers (`pg_attribute.attnum`), which
     would also catch a same-name drop and re-add;
   - an opt-in, per-source policy for an incompatible type change: add a new mirror column for the new type
     instead of holding.

   **Automatic recovery** (needs a design). Today every recovery is an operator action, on purpose: nothing is
   guessed, and a person decides each fix from the hold. The design decides which holds can safely become
   automatic, under what policy, and how each automatic step is recorded and shown. Candidates:
   - a lost or invalidated slot: today the "Recover slot" action, then a resync of each queued table (item 17);
   - a poison or unreadable change holding a table: today the "Quarantine" action or a resync;
   - TRUNCATE and DROP TABLE: a truncated keyed table needs a resync, and a dropped table holds until the
     "Remove" action;
   - an automatic backfill when ingest or apply falls far behind, instead of waiting for retention to expire a
     table;
   - a type change held until the "Resync" or "Confirm type change" action (the widening and policy bullets
     above);
   - renames, settled automatically by the column-number plan above;
   - a new table in the publication, which waits for the "Enable" action.
7. **Upgrade experience.** **Done:** the deploy tools ship as `cdc-flight-deploy flights|dive|notifier`,
   so an upgrade is one `uvx --from motherduck-cdc-flight==X.Y.Z` command per step, without a
   repository checkout; an installed `cdc-flight-deploy flights` deploys its own release and the older
   ones `deploy/support.py` lists (0.6.0 and 0.6.1) from their manifests, while `dive` and `notifier`
   deploy its own release only, and a commit pin still uses a checkout's `scripts/`
   ([docs/upgrading.md](docs/upgrading.md#what-a-deploy-command-can-deploy)).
   **Done in 0.2.0:** the Dive shows each
   source's package version and flags a newer release on PyPI ([docs/dive.md](docs/dive.md#package-version)).
8. **delete-source stops its own Flights** (**done** in 0.3.0). delete-source turns off the schedules of its
   source's Flights, so they stop running, and keeps the Flights. The agent removes them afterwards when asked
   ([operations.md](docs/operations.md#removing-leftover-flights)).
9. **The operator drill** (**done**). Each destructive action ran for real on a test source, from the Dive and
   its agent: Quarantine, Recover slot and Skip to LSN on 0.3.0rc1; a forced Remove, Delete source and removing
   the leftover Flights on 0.4.1. Every scenario passed; the three findings were fixed before 0.3.0. Not planned: a separate source/mirror verifier.
10. **Small follow-ups:** consider
   mapping a registration conflict before lease acquisition to busy (today it fails loudly and can be
   retried); measure the named metadata projections in-region before claiming a gain; speed up the slowest
   remote md_suite nodes (31 nodes ran in 507 s of the 600 s cap); still unconverted to
   typed specs: the other `apply_state` writers, ingest's hot-path source writes and the registry's
   hold/key writes.
11. **Tables with TOAST-able columns without `REPLICA IDENTITY FULL`.** **Done:** once every Flight of a
   source runs release level 7 (`releases.IDENTITY_DEFAULT`), the default identity is enough; unchanged
   large values are filled from the mirror, and backfill catch-up defers a partial update of a row its
   snapshot never read ([dev-docs/backfill.md](dev-docs/backfill.md)). No log format or fold-rule change.
12. **Soft-delete mode.** **Done:** a table (or a source's default) can keep deleted rows, marked
   `_cdc_deleted`, at release level 8 (`releases.SOFT_DELETES`); it's one-way for the source (`min_reader`
   5), changes the frozen apply-protocol steps 4 and 5 in soft mode only, and a resync drops the tombstones
   ([dev-docs/apply.md](dev-docs/apply.md#soft-deletes), [docs/tables.md](docs/tables.md#soft-deletes)).
   **Change history** (needs a design): a per-table history (SCD type 2) mode, ideally keeping both the
   current-state mirror and a changelog table, with every change as a row and the period it was valid. It is
   likely a fold or apply change.
13. **SSH tunnels.** The PostgreSQL Flights connect through an SSH bastion host when the database has no
   public endpoint: a pinned host key, a private key in a Flights secret, the tunnel settings baked into the
   Flights like the CA, and `verify-full` through the tunnel wherever a CA option covers the database (an RDS
   database behind a tunnel must use the RDS CA).
   Flights can reach port 22 outbound. Transport only: no log format or fold-rule change.
14. **Row-level security** (**done**). A table whose policies would hide rows from the replication role reads
   as fewer rows (or as empty) without an error. Source connections turn that into an error, and preflight
   refuses such tables before a backfill (docs/setup-manual.md, Row-level security). A table still qualifies when the role is exempt (it owns the table
   without `FORCE ROW LEVEL SECURITY`, or has `BYPASSRLS`) or has its own policy that reads every row; a table
   already published is reported, not refused.

15. **Column hashing** (a later release). Beside excluding a column, a "hash" mode that stores a keyed HMAC of each
   value, so the column can still be joined and compared without its clear value. It needs its own key design
   (where the key lives, rotation) and is likely a change-log format change, so it needs a version and cutover
   plan.
16. **Row filters** (a later release). A table with a row filter (or a column list) in the publication (PostgreSQL 15+)
   is refused today (`publication_filter`, [docs/limits.md](docs/limits.md)). A row filter changes what
   pgoutput sends: an UPDATE that moves a row into or out of the filter arrives as an INSERT or a DELETE.
   Supporting row filters needs a design.
17. **Slot loss and failover** (a later release for prevention and failover slots; the rest needs
   a design). Today a lost or invalidated slot is recovered with the "Recover slot" action: a new slot and
   source epoch, every captured table queued for a resync, and each mirror rebuilt from a full snapshot. Each
   mirror stays queryable at its old data until its rebuild publishes
   ([docs/operations.md](docs/operations.md)). In order:
   - **Prevent the loss.** Released in 0.6.0: alerts before the slot reaches its WAL limit
     (`wal_time_to_loss`), the Dive's WAL limit card showing how long an ingest outage the slot survives, and
     a check of PostgreSQL 18's `idle_replication_slot_timeout`. Left: review the rest (WAL retention headroom,
     the read-replica protections against recovery conflicts) and close the gaps the review finds.
   - Released in 0.6.0: after a slot recovery, the "Resync tables that need it" action queues every table that
     needs a resync at once (not insert-only or source-held tables), where "Resync next queued table" took one
     table per run.
   - Medium: PostgreSQL 17 failover slots. Create the slot with `failover = true`; preflight checks
     `sync_replication_slots` and `synchronized_standby_slots`; ingest accepts a promoted server whose slot
     is already there. A synchronized slot lets ingest resume after a promotion without a new snapshot only
     if the slot's state and the WAL it needs survive, and promotion is unsupported today, so this needs a
     design and a real failover to qualify it, self-managed or on an RDS Multi-AZ DB cluster, not only the
     setting.
   - Optional: the `pg_failover_slots` extension for PostgreSQL 13 to 16.
   - **Repair keyed mirrors by comparison** (needs a design). Compare each keyed table's source and mirror by
     key range and apply only the differences, deletes included, keeping unchanged rows. It can cut the data
     transferred and the MotherDuck writes, though it may still scan every table. The design settles the
     boundary between the comparison's snapshot and the new slot's changes, concurrent writes, and the epoch
     and checkpoint transitions; the full rebuild stays as the fallback. It repairs current state only: the
     change history lost with the slot isn't recovered.
   - **Targeted backfills, only in qualified cases** (needs a design), such as a genuinely append-only table,
     or a source with reliable change tracking plus deletion tombstones. A filter on `xmin` or an
     `updated_at` column alone misses hard deletes, so it must never silently replace a resync of current
     state. A transaction-id cutoff must also handle in-flight transactions and wraparound, and a filtered
     read may not use an index.
18. **Easier first-time setup** (0.5.0: the Setup Flight; 0.6.0: the stored backfill queue below). Upgrades use one command, `cdc-flight-deploy`, since 0.3.0, run once per step (each source, the Setup Flight, the notifier, the Dive: [docs/upgrading.md](docs/upgrading.md)), but a
   first setup ([docs/setup-manual.md](docs/setup-manual.md)) still stops nine times for a person: server settings and a
   reboot, the DBA script's role part (and the `.env` line), the MotherDuck secrets, choosing the tables, the
   DBA script's second part, approving the Flights' plan, preflight and ingest, the backfills, and the
   Dive. The goal is a short form plus the database steps that only its admin can take. The design should
   settle:
   - **What can be generated or removed:** the DBA script (both parts) and the deploy file from a few
     answers (provider, database, schemas or tables, role name); merging the two DBA parts where the table
     choice can come first; links that open the secret form prefilled with everything but the password;
     reading the source checks of step 5 through the Flights instead of the person's own machine; one
     approval for the deploy, preflight and first backfills.
   - **What must stay with a person:** anything that needs the database's admin credentials (the DBA
     script, server settings, reboots); typing the passwords, which only the person enters (today into the
     database, the secret form and the agent's `.env`, never into the agent's chat; a goal is that no setup
     tool holds one); and the approvals that create or start things.
   - **The surface:** a setup wizard in the Dive, a hosted agent, or a guided command-line tool, compared on
     who can run it, where credentials are typed, and how it resumes after a STOP.
   - **What it needs from MotherDuck:** creating or prefilling Flights secrets from a link or an API, a
     way for the Dive (or a wizard) to start a deploy, and Flight egress addresses a setup tool can show.
   - **Built:** the Setup Flight's `start` action: one approval plans and applies the deploy with
     the ingest Flight held off, runs preflight, turns ingest on and starts the backfills, rolling forward
     on a failure; and discard's exit for a start that failed before registration.
   - **Released in 0.5.1: a read-replica source** on Amazon RDS ([docs/setup.md](docs/setup.md#a-read-replica-source)).
     The DBA script creates the publication, the heartbeat table and the pg_cron heartbeat job on the primary, and
     setup's start creates the replication slot on the read replica (PostgreSQL 16 or later,
     `hot_standby_feedback = on`). A self-managed read replica is still set up by hand
     ([docs/read-replica.md](docs/read-replica.md)).
   - **Released in 0.6.0: a stored backfill queue** ([docs/operations.md](docs/operations.md#the-rebuild-queue),
     [dev-docs/backfill.md](dev-docs/backfill.md)). One request row per rebuild, at most one live per table, in the source's mirror
     database (its `_cdc` schema, next to the generations, so a request is linked to its generation in the transaction
     that starts it), and one limit on running backfills per source (`[backfill] concurrency`, default 2) for
     Setup and every action. The backfill Flight's worker claims the next request and starts the next worker;
     the apply Flight restarts the queue after a lost run, once the lost run's claim has gone 15 minutes
     without renewal. A rebuild that can't succeed by retrying is blocked with its reason, and the Dive,
     `cdc-flight-doctor` and the alerts show it. A source uses the queue once its backfill and apply Flights
     record release level 10, which this build records; until the Setup Flight is upgraded too, its start still
     runs two lanes, each passing its waiting tables to the next run as a setting (`CDC_BACKFILL_QUEUE`).
     Upgrading with backfills running is in
     [docs/upgrading.md](docs/upgrading.md#upgrading-to-060-the-rebuild-queue).

19. **Pluggable sources** (0.4.0, released 2026-12-05), then **MySQL as a source** (a later release).
   - **0.4.0:** the code splits into a core and source adapters, with no behaviour change for PostgreSQL.
     The core is the change log, apply and the fold rules, backfill generations, the actions, the Dive,
     deploy, alerting and compaction. Each adapter covers capture, snapshot reads, preflight and catalog
     checks, and the type mapping and value encoding.
   - **How 0.4.0 lands:** a sequence of small PRs. The interfaces come first, then one mechanical file move.
     Then the source kind is recorded in each store, with a reference adapter and a conformance suite that
     every adapter must pass.
   - **Done:**
     - the interfaces and the capability modules;
     - the file move: the code is in `core/` and `sources/postgres/`, with an alias at each old path
       ([dev-docs/sources.md](dev-docs/sources.md), "The layout");
     - backfill behind the adapter (the chunk reader, its sessions and catalog reads, the append snapshot copy),
       then its move into `core/backfill/`;
     - the source kind in each store: `protocol_v2.source_kind`, NULL for PostgreSQL, so no stored value changes
       and an older release still reads the store ([docs/upgrading.md](docs/upgrading.md));
     - the adapter conformance suite (`tests/test_conformance.py`), run on PostgreSQL 13, 16 and 18, with an
       in-memory reference adapter as a model of every method.

     The modules still flat wait for seams that come after 0.4.0, each with its reason
     (`tests/test_layout.py`): 12 after the module cleanup below.
   - **Next:** the remaining seams, planned with the MySQL adapter's needs in mind, then the MySQL adapter (below).
   - **Safety:** PostgreSQL's change-log formats 2 and 3, their goldens and the fold rules don't change,
     and each PR keeps the existing tests' assertions and the SQL apply generates byte-identical.
   - **Later: a MySQL adapter** on that seam:
     - its own change-log format line and binding;
     - binlog capture with `binlog_row_image=FULL` and GTIDs first;
     - MySQL 8.0 and 8.4.
     A MySQL store sets a `min_reader` that every build without source kinds refuses.
   - **Released in 0.4.1: deploy by source database type.** The deploy file's top-level
     `source_database_type` (absent: postgres) picks a per-type deploy spec. Done so far:
     - MySQL's `[mysql]` section, with a required, baked `server_id`;
     - the one `mysql://` acceptance gate, which refuses any TLS weaker than VERIFY_IDENTITY;
     - per-type alert rules, with ingest recording each source's type in `cdc_ops.sources`.
     MySQL isn't registered yet: its adapter is next.
   - **Module cleanup after 0.4.0** (no behaviour change): modules that mixed PostgreSQL and core code are
     split along the capability modules and moved into `core/`, each with an alias at its old path. Every
     v0.4.0 import path and public name still resolves (`tests/test_v040_names.py`).
     - **In 0.4.1:** the logging chain, the source label and the action modules, then ingest and its
       backend, then bootstrap.
     - **In 0.5.0:** membership, then delete_source (the slot, publication and heartbeat drops are
       `sources/postgres/capture_objects.py`), then tables_cli. The type identity report moves to
       `core/apply/type_identity.py`, and its one source read is `catalog.source_types`, so accept-types
       reaches the source through the catalog capability.
20. **Refresh modes per table** (needs a design). Each table could use CDC, a scheduled full refresh, or a
   scheduled incremental refresh by a cursor column (such as an `updated_at`). Every table is CDC today. A
   refresh mode is also one answer for a keyless table that gets UPDATE or DELETE, which append mode holds
   today (item 5).

## Constraints

- **Frozen protocols.** Format 2's encoding, digests, chunk boundaries and the fold rules are frozen
  (DEVELOPING.md, "Frozen protocols"). Before changing the canonical event encoding again, implement the
  documented fenced non-resync format migration. Never bypass a source binding or edit checkpoints to
  proceed.
- **Ingest can't be rolled back to a version from before the compaction tables**
  ([docs/upgrading.md](docs/upgrading.md)): older ingest
  writes positionally into `log_partitions`, which has since gained a column. Every INSERT names its
  columns (`tests/test_insert_columns.py`).
- One database per correctness-critical write transaction. Lease takeover and guarded mutations update the
  **same guard column**, with an ordinary UPDATE and an affected-row check; stale workers must not commit.
- DuckDB (1.5.6 and 2.0.1) skips write-write conflict detection for a `DELETE` against a concurrent
  `UPDATE`, and detects conflicts per column. A fence is always a plain UPDATE of the guard column, never a
  `DELETE`; a `DELETE` is safe only after its transaction's guard UPDATE.
- **No statement that writes a fenced row uses `RETURNING`.** When exactly one of two concurrent updates of
  a row uses it, DuckDB 2.0.1 (the same locally and on MotherDuck) commits both and the plain writer's
  update is lost, in either order; two `RETURNING` updates conflict, as two plain ones do. So the rule
  covers every writer of a guard, lease, request or generation row, not only the one taking the fence
  (`tests/test_claim_guard.py`; a source scan in `tests/test_backfill_queue.py` enforces it).
- DuckDB treats an UPDATE that writes the stored value as no write: every fence writes a value that always
  changes (`uuid()`, `token+1`) ([dev-docs/invariants.md](dev-docs/invariants.md)).
- `COMMIT` of a transaction that hit a conflict returns silently after rolling back: a COMMIT's return is
  no proof that writes landed after a caught conflict error.
- PostgreSQL feedback follows durable complete units, never server WAL alone. Preserve retry identity
  across restarts, midnight and ambiguous commit responses.
- A deleting or deleted source is refused by every entry point; a deleted source id is final.
- New MotherDuck test variants run locally unless added to `tests/md_allowlist.json` with a reason; the
  suite is capped at ten minutes ([dev-docs/testing.md](dev-docs/testing.md)).
- Don't claim the 20,000 events/s design target.
- Keep the repository free of secrets and of internal working notes.

# Upgrading

## Upgrading to a new release

Each source's Flights are pinned to one release of `motherduck-cdc-flight` (the `package` in its
source file). To move a source to a new release:

1. **Read what changed:** the release's section in [CHANGELOG.md](../CHANGELOG.md), and the sections
   below for any step a release needs before or after it.
2. **Use the release's deploy command.** Each release ships its own `cdc-flight-deploy`; which other
   releases' Flights it can also deploy is in [What a deploy command can deploy](#what-a-deploy-command-can-deploy).
   The Dive, the notifier and the "Setup" Flight it deploys are always its own. No checkout is needed: run it with
   `uvx --env-file .env --from motherduck-cdc-flight==X.Y.Z cdc-flight-deploy …`
   (the token, `motherduck_token`, comes from `.env`), or install it (`pip install -U
   motherduck-cdc-flight==X.Y.Z`) and run `cdc-flight-deploy …`. Below, `cdc-flight-deploy` is either
   form.
3. **Pin the release** in the source file: `package = "X.Y.Z"`.
4. **Plan, then apply** ([flights.md](flights.md#deploy-a-sources-flights)):
   `cdc-flight-deploy flights <source>.toml` prints the change for each Flight and a digest; then
   `cdc-flight-deploy flights <source>.toml --apply --expect <digest>`. The deploy refuses a release PyPI
   doesn't serve, reads every Flight back, and records each Flight's release, so a feature that needs
   every Flight updated is active once the apply finishes. Before applying, check the ingest
   Flight's line: if the plan changes its schedule from a live cron, someone may have set that
   cron in the MotherDuck UI. Ask the human which to keep, never reset it silently
   ([setup-manual.md](setup-manual.md#7-the-flights), step 7).
5. **Redeploy the operations Dive** if the release changed it, after the Flights:
   `cdc-flight-deploy dive --share md:_share/cdc_ops/<id> --expect-user <owner> --apply`
   ([dive.md](dive.md)). The notifier, if the release changed it: `cdc-flight-deploy notifier`
   ([alerting.md](alerting.md#deploy-the-notifier)).
6. **Upgrade the "Setup" Flight,** if the org has one: run `cdc-flight-deploy setup bootstrap` with the
   new release's client, with the same `--visibility` and `--confirm` as before. It brings the Flight to
   that release and never downgrades it. No other `setup` action changes the Flight; an upgrade of the
   installation with `[setup]` marked `managed` (below) updates it too. It's one per org, outside any source's
   deploy file.
7. **Check the next scheduled run:** its log shows `+ motherduck-cdc-flight==X.Y.Z` and
   `version_check ok version=X.Y.Z`, and the Dive shows the source healthy.

**Several sources at once.** With the new release, `cdc-flight-deploy upgrade installation.toml` shows
what it would change for the whole installation, and `--apply --expect <digest>` carries that out: the
sources, then the "Setup" Flight, the notifier and the Dive that the file marks `managed`. It takes the
place of steps 3 to 6 for them. Follow a release's own section below too, for what the upgrade
doesn't do. It needs the
database `cdc_deploy`, and doesn't upgrade a source from 0.5.3. If it stops, resume or abandon it as
[operations.md](operations.md#upgrade-the-installation) says.

**Rolling back** is the same steps with the earlier release, within the limits below: stores only gain
tables and columns, so earlier code keeps working except where a section says otherwise. A release
before 0.3.0 has no `cdc-flight-deploy`: deploy it from a checkout of its tag
(`git switch --detach vX.Y.Z`) with `scripts/deploy_flights.py`, which takes the same flags. Releases
up to 0.3.0 are named `motherduck-pg-cdc-flight`: roll back to one with
`uvx --from motherduck-pg-cdc-flight==X.Y.Z cdc-flight-deploy …`.

**A commit pin** (`package = "<SHA>"`) always needs a checkout of that commit and the `scripts/`
form; `cdc-flight-deploy` refuses it.

## What a deploy command can deploy

`cdc-flight-deploy flights` looks at the `package` your source file pins:

| `package` | What the command does |
| --- | --- |
| its own release | deploys it |
| `0.6.1` or `0.6.0` | deploys that release's Flights, with that release's settings, defaults and Flight charts, and records that release's level. A setting the release doesn't have is refused by name |
| `0.5.3` | refuses to deploy it: set `package` to the command's own release to upgrade, or run 0.5.3's command to change its Flights as they are |
| any other release, older or newer | refuses: run that release's command |

Each refusal prints the command to run.

## Notes for specific releases

Steps that a store or a source created by an earlier version needs before or after an upgrade.

### Retried first copies, and rolling back

The release after 0.7.0 records a newly added table's first copy and retries it ([operations.md](operations.md#the-rebuild-queue)).
Deploying an earlier release for a source lowers the level it records: apply stops retrying, and the records stay in
the source's change log. After you upgrade again, apply queues a copy that is still waiting and was approved in the
last 7 days, unless the table was removed or added again, or a rebuild of it was asked for meanwhile.

### Upgrading to 0.7.0

From 0.6.0 or 0.6.1. Sources can be upgraded one at a time, in any order and with nothing paused: there is no new
release level, and nothing changes on the source database. You don't have to upgrade every source: 0.7.0's
`cdc-flight-deploy` still deploys one that stays on 0.6.x ([what it can deploy](#what-a-deploy-command-can-deploy)).
From 0.5.3, follow the 0.6.0 steps below with this release's `cdc-flight-deploy`.

1. **Plan and apply each source** with this release's `cdc-flight-deploy`.
2. **Upgrade the org's "Setup" Flight,** if it has one, with `cdc-flight-deploy setup bootstrap`. It now refuses to
   start a draft made for another release: after the upgrade, run `draft` and `check` again for a source you
   haven't started.
3. **Redeploy the operations Dive** (`cdc-flight-deploy dive --share md:_share/cdc_ops/<id> --expect-user <owner>
   --apply`). It now says **Mixed packages** when a source's Flights don't all record the same release.

The notifier doesn't change: don't redeploy it.

### Upgrading to 0.6.1

From 0.6.0, in this order. Sources can be upgraded one at a time, with nothing paused. It changes the Flight charts,
one `next_steps` text of "add", and the operations Dive's Agent guide and Help tab; nothing on the source database.
From 0.5.3, follow the 0.6.0 steps below with this release's `cdc-flight-deploy`.

1. **Plan and apply each source** with this release's `cdc-flight-deploy`.
2. **Upgrade the org's "Setup" Flight,** if it has one, with `cdc-flight-deploy setup bootstrap`.
3. **Redeploy the operations Dive** (`cdc-flight-deploy dive --share md:_share/cdc_ops/<id> --expect-user <owner>
   --apply`).

The notifier doesn't change.

### Upgrading to 0.6.0

From 0.5.3, in this order. Sources can be upgraded one at a time, with nothing paused.

1. **Plan and apply each source** with this release's `cdc-flight-deploy`. Its Flights are updated, and the source
   uses the rebuild queue from then on.
2. **Upgrade the org's "Setup" Flight** with `cdc-flight-deploy setup bootstrap`.
3. **Redeploy the notifier** (`cdc-flight-deploy notifier <file>`). Its plan shows `update: source_code` once.
4. **Redeploy the operations Dive** (`cdc-flight-deploy dive --share md:_share/cdc_ops/<id> --expect-user <owner>
   --apply`) once every source's Flights run 0.6.0: its deploy refuses an older table-action Flight.

The sections below say what changes.

### Upgrading to 0.6.0: the notifier and the new cdc_ops tables

- **The new `cdc_ops` columns and tables** (`ingest_runs.wal_lsn`, `backfill_runs.reason`,
  `apply_runs.rebuild_queue`, `schema_changes`, `backfill_requests`) come with the next runs that write them. Until
  then, the Dive and the notifier read an ops database without them; without `wal_lsn` there is no outage tolerance
  yet ("measured after a day of runs").
- **The "Setup" Flight's check** now reports PostgreSQL 18's `idle_replication_slot_timeout`.
- **Schema changes are followed once every Flight of a source runs 0.6.0.** Until then, and again if a Flight is
  rolled back, a type widening or a table rename holds the table as before. Changes already followed stay: the
  replica column keeps its new type, and a renamed replica table its new name.
- **Rolling back a source's Flights:** roll back the operations Dive too, with the earlier release's
  `cdc-flight-deploy dive`: this release's Dive sends the table-action Flight a key an older one doesn't
  declare, so every table action from the Dive would fail. The Dive serves one release of the table-action
  Flight at a time.

### Upgrading to 0.6.0: the rebuild queue

A source uses the [rebuild queue](operations.md#the-rebuild-queue) as soon as you've applied 0.6.0 to it. There
is nothing to turn on.

- **What changes:** "Resync", "Start first copy" and adding a table store the rebuild and answer `done`; the
  backfill Flight does it when a slot is free, two at a time unless `[backfill] concurrency` in the deploy file says
  otherwise. "Resync tables that need it" queues every table that needs a resync at once, except insert-only and
  source-held ones. A rebuild that can't succeed by retrying is blocked, and the Dive, `cdc-flight-doctor` and an
  alert say why. A dry run of "Resync tables that need it" (or "Resync next queued table", its old name) made before
  the upgrade is refused when confirmed: run it again.
- **The "Setup" Flight** queues its first copies once you've upgraded it too. Until then its `start` runs two
  lanes of backfills, as before.
- **Backfills running while you upgrade** carry on, and join the queue when their current run ends. Until then they
  take none of the queue's slots, so all of them (the "Setup" Flight's two lanes and any you started) and up to the
  queue's limit more can copy at once, for at most the backfill Flight's max runtime. Each insert-only copy briefly
  needs its own temporary replication slot and walsender on the source: if too few are free for the copies running
  at once, one fails. If it's an earlier run's, that table's copy fails; if it's a queued one, it is tried again
  after a few minutes and blocked if that fails too; asking again then runs it. If your source can't take the extra
  load, set `[backfill] concurrency = 1` in the deploy file you apply, or upgrade while no first copy or resync is
  running.
- **Rolling back:** first let the running and waiting rebuilds finish, or use the "Cancel queued rebuilds"
  action and wait until none shows. An earlier release has no queue: nothing waiting runs on it, and it refuses
  "Resync" and "Start first copy" for a table left with an unfinished backfill. To finish such a table's
  backfill, run the "backfill" Flight with `CDC_BACKFILL_TABLE=<schema.table>` and `CDC_BACKFILL_START=0`. Then
  ask again for each other table that still needs a rebuild.

### Upgrading to 0.6.0: renamed labels

The "Resync next queued table" action is now called "Resync tables that need it". It does the same, and
`resync-all` is unchanged. The Dive's table status "Queued" is now "Rebuild pending". Only the labels changed.

### Upgrading to 0.6.0: duckdb 2.0.1

This release requires duckdb 2.0.1; the steps above bring it to each Flight, and to the notifier, whose only
dependency is the pinned duckdb. A MotherDuck database written through a duckdb 2.0.1 client is read and written
through a 1.5.6 one, and the reverse (tested on MotherDuck). If you install `cdc-flight-deploy` with pip into an
environment of your own, it brings duckdb 2.0.1 there; `uvx` keeps it apart. Rolling back to a release on duckdb 1.5.6
is the same plan and apply, while MotherDuck still supports duckdb 1.5.6 clients.

### Upgrading to 0.5.3: text from the initial copy

Releases before 0.5.3 stored some values from a table's initial copy, and from every resync, as different text from
the change log:
- `inet`: a host address got `/32` (or `/128` for IPv6): `192.168.1.5/32` where the change log stores `192.168.1.5`.
- `character(n)`: the trailing spaces were dropped: `ab` where the change log stores `ab` followed by two spaces.
- `xml`: a value kept its `<?xml …?>` declaration, which the change log leaves out.
- A domain over `boolean`: `true` and `false` where the change log stores `t` and `f`. A plain `boolean` column isn't
  affected: the replica table stores it as a boolean either way.
- A domain over `inet`, `character(n)` or `xml`: as that type.

In a column of the table's primary key or replica identity, a change from the change log didn't find the copied row:
an update added a second row beside it, and a delete left it in place. In other columns, a value copied and the same
value changed later have different text.

The fix doesn't repair rows already stored. To find the tables that need it, run this query on the source database,
with your publication's name in place of `<publication>`:

```sql
WITH RECURSIVE base(type_oid, base_oid) AS (
  SELECT oid, oid FROM pg_type
  UNION ALL
  SELECT b.type_oid, t.typbasetype FROM base b JOIN pg_type t ON t.oid = b.base_oid
  WHERE t.typtype = 'd'
)
SELECT p.schemaname AS schema_name, p.tablename AS table_name, a.attname AS column_name,
       format_type(a.atttypid, a.atttypmod) AS column_type,
       coalesce(a.attnum = ANY ((k.indkey::int2[])[0:k.indnkeyatts - 1]), false) AS in_key
FROM pg_publication_tables p
JOIN pg_namespace n ON n.nspname = p.schemaname
JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = p.tablename
JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
JOIN base b ON b.type_oid = a.atttypid
LEFT JOIN LATERAL (
  SELECT i.indkey, i.indnkeyatts FROM pg_index i
  WHERE i.indrelid = c.oid AND (i.indisreplident OR i.indisprimary)
  ORDER BY i.indisreplident DESC LIMIT 1) k ON true
WHERE p.pubname = '<publication>'
  AND b.base_oid IN ('inet'::regtype, 'character'::regtype, 'xml'::regtype, 'boolean'::regtype)
  AND a.atttypid <> 'boolean'::regtype
ORDER BY 1, 2, a.attnum;
```

It reads only the catalogs, so it's quick and needs no grant on the tables. It returns one row for each affected
column, and no rows means nothing to do. `in_key` is true for a column in the table's key.

Once every Flight of the source runs 0.5.3, use the "Resync" action on each table the query names with `in_key` true:
until then, changes keep missing the rows the copy stored. For any other table it names, and for an insert-only table
whatever `in_key` says, a resync is optional: it makes the copied text match the change log's. An insert-only table's
resync keeps its current replica table aside ([operations.md](operations.md)). A column that the table's excluded
columns or the publication's column list leave out isn't mirrored, so a table named only for such a column needs
nothing.

Rolling back below 0.5.3 brings back the old text for tables copied or resynced after the rollback. Rows already
stored stay as they are.

### Upgrading to 0.5.2: BC dates and timestamps

Releases before 0.5.2 couldn't store BC dates and timestamps in MotherDuck:
- A BC `date` was stored as the AD date with the same number, without an error, when the initial copy loaded it.
  One that arrived from the change log held the table (`poison`). In a primary key column, it was stored as AD on
  both paths.
- A BC `timestamp` failed the initial copy, and was stored as AD, without an error, when it arrived from the change
  log.
- A BC `timestamptz` failed the initial copy, and held the table (`poison`) when it arrived from the change log.

The fix doesn't repair rows already stored.

To find the tables that need it, run this query on the source database, as a role that can read the published
tables, with your publication's name in place of `<publication>`:

```sql
SELECT schemaname AS schema_name, tablename AS table_name, attname AS column_name, bc_rows
FROM (
  SELECT p.schemaname, p.tablename, a.attname,
    (xpath('/row/n/text()', query_to_xml(format(
      CASE WHEN t.typname LIKE '\_%'
        THEN 'SELECT count(*) AS n FROM %I.%I WHERE EXISTS (SELECT FROM unnest(%I) e WHERE isfinite(e) AND extract(year FROM e%s) < 1)'
        ELSE 'SELECT count(*) AS n FROM %I.%I WHERE isfinite(%3$I) AND extract(year FROM %3$I%4$s) < 1' END,
      p.schemaname, p.tablename, a.attname,
      CASE WHEN t.typname IN ('timestamptz', '_timestamptz') THEN ' AT TIME ZONE ''UTC''' ELSE '' END),
      false, true, '')))[1]::text::bigint AS bc_rows
  FROM pg_publication_tables p
  JOIN pg_namespace n ON n.nspname = p.schemaname
  JOIN pg_class r ON r.relnamespace = n.oid AND r.relname = p.tablename
  JOIN pg_attribute a ON a.attrelid = r.oid
  JOIN pg_type t ON t.oid = a.atttypid
  WHERE p.pubname = '<publication>' AND a.attnum > 0 AND NOT a.attisdropped
    AND t.typname IN ('date', 'timestamp', 'timestamptz', '_date', '_timestamp', '_timestamptz')
) c
WHERE bc_rows > 0
ORDER BY 1, 2, 3;
```

It only reads. It returns one row for each column that holds BC values, and no rows means nothing to do. It scans
every date and timestamp column of every published table, so on a large source database run it at a quiet time or
on a read replica of it.

Once every Flight of the source runs 0.5.2, use the "Resync" action on each table it names: a table keyed by a
date otherwise keeps its old rows beside the corrected ones. One case needs less: a column that the table's
excluded columns or the publication's column list leave out isn't mirrored, so a table named only for such a column
needs nothing.

Rolling back below 0.5.2 brings back the behaviour above: in MotherDuck, BC values are stored as AD again, or fail
the initial copy or hold the table, depending on the type and the path. Rows that 0.5.2 already stored stay correct until a later change rewrites them, so if a table has BC
values, don't roll back, or resync that table after the rollback.

### Upgrading to 0.5.0: the deploy file in MotherDuck

From 0.5.0, each `--apply` saves a copy of the deploy file in the table
`cdc_deploy.deploy_files` ([flights.md](flights.md#the-deploy-file-in-motherduck)). As the
Flights' owner, create the MotherDuck database `cdc_deploy` once
(`CREATE DATABASE IF NOT EXISTS cdc_deploy`), and never share it. The source's next
`--apply` after the upgrade saves its deploy file as revision 1, even when every Flight is
`unchanged`. Until the database exists, the `--apply` still deploys the Flights and
says `deploy_file` `skipped:no_database`. The deploy file's comments are now scanned for
credentials too: a line that looks like one is refused, and names its line number.

### Upgrading to 0.5.0: the notifier and the "Setup" Flight

Redeploy the notifier with 0.5.0's `cdc-flight-deploy notifier`, after the Flights. Its alert rules now know
two new hold codes, `zero_date` and `undecodable_text`, for MySQL, which a later release adds as a source; a
PostgreSQL source's alerts don't change. Don't deploy the notifier with a tool older than 0.5.0rc2 once
the org has a "Setup" Flight: that tool's notifier deploy deletes the "Setup" Flight's row in `cdc_ops.flights`,
and every setup action then stops with "No "Setup" Flight is registered". If that happened, run
`cdc-flight-deploy setup bootstrap` with the 0.5.0 client: it registers the "Setup" Flight again.

### Upgrading to 0.4.0: the store's source kind

0.4.0 adds the nullable `source_kind` column to the change log’s `protocol_v2` table.
Ingest adds the column under its lease. Existing and new PostgreSQL stores can leave it NULL;
an absent column, NULL, or `postgres` is read as PostgreSQL. This build refuses any other kind.
The column alone does not prevent rollback to 0.3.x. Existing format and reader-level rollback
restrictions still apply.

### Upgrading to 0.3.1: the package's new name

From 0.3.1 on, the package is `motherduck-cdc-flight` (until 0.3.0, `motherduck-pg-cdc-flight`). Upgrade as usual,
with the new name: `uvx --from motherduck-cdc-flight==0.3.1 cdc-flight-deploy flights <source>.toml`, then the
Dive and the notifier. Every Flight's plan shows `update: source_code, requirements_txt`, because each Flight now
installs the new name; nothing else changes. The source file's `package = "0.3.1"` is the only edit.
- **Self-managed environments:** if you installed the old package with pip, run
  `pip uninstall motherduck-pg-cdc-flight` first. Both contain `cdc_flight`.
- **The Dive's release flag** follows the Dive you deploy: one from 0.3.1 reads the new project on PyPI, so redeploy
  it with the Flights.

### Upgrading to the format-3 change log (0.2.0)

A source's change log moves to format 3 on its own, once every Flight of the source runs
this release: the first ingest run after that switches it in place, at a unit end. Nothing
else changes for the source, and no table is resynced. A new source starts in format 3.

- **It can't be undone.** After the switch, a Flight running an earlier release refuses the
  source: ingest stops, and the replication slot keeps WAL until ingest runs again, which is
  a risk to the source database (see `max_slot_wal_keep_size` in [setup-manual.md](setup-manual.md), and the
  `ingest_failing` and `wal_retained` alerts in [alerting.md](alerting.md)). The way back is
  to deploy this release again, not an earlier one.
- **Before deploying from an older checkout,** check whether the source has switched. Once
  `SELECT format_version FROM cdc_internal."<source>".protocol_v2` returns 3 (`cdc_internal` is
  the default `CDC_DATABASE`), only this release or a later one can run the source.
- **A destructive Flight that still exists** but was opted out (`[destructive] enabled = false`
  after an earlier deploy created it) keeps the switch waiting: the deploy's summary names it
  (`format3_gate`). Redeploy it with this release, or delete it.
- **A source that opted out of the destructive Flights** (`[destructive] enabled = false`):
  the deploy declares them not deployed, so the switch doesn't wait for them.
- **The switch waits** while any Flight of the source still runs an earlier release, for
  example one left out of a deploy. Its next run records the new level.

### Column exclusion is one-way too

The first time an excluded column takes effect on a source, the source's change log
starts requiring a release with column exclusion (its `min_reader` becomes 4). An earlier
release, which would capture the excluded column in clear, refuses the source from then
on: ingest stops and the slot keeps WAL until a current release is deployed again. An
exclusion that has taken effect keeps applying even if a Flight later runs an earlier
release.

### Soft delete is one-way too

The first time a table keeps deleted rows, the source's change log starts requiring a release with soft
delete (its `min_reader` becomes 5). An earlier release would mishandle those rows, removing them or reviving a row without clearing its mark, so it refuses the source from then on: ingest stops and the slot keeps WAL until a
current release is deployed again. Turning soft delete off again doesn't lift it.

### Upgrading to 0.3.0's optional REPLICA IDENTITY FULL

Once every Flight of a source runs 0.3.0 (or a 0.3.0 release candidate), tables with TOAST-capable columns no longer need
`REPLICA IDENTITY FULL`. A table held `identity_not_full` clears at the next ingest run and then
needs one resync (the "Resync" action), as with any cleared table check. Tables already using
FULL are unchanged. You may switch one to the default identity (`ALTER TABLE <t> REPLICA IDENTITY
DEFAULT`), which takes effect without a resync, unless its primary keys are updated.

### Upgrading to the alerting version (0.2.0)

- **Deploy the notifier first, then redeploy each source**
  ([alerting.md](alerting.md#deploy-the-notifier)), so ingest, apply, backfill and the epoch
  Flight learn the notifier's id. Until then, alerts arrive on the notifier's own schedule.
- **The schedule's start is recorded at the first deploy.** A source's `flights` rows from an
  earlier release have no recorded schedule, so `schedule_since` is set at that deploy. An
  "absent ingest" alert already firing for that source restarts its clock then.
- **The notifier installs a pinned `duckdb` from PyPI.** A PyPI or Flight scheduler outage
  stops it along with the other Flights, and nothing inside MotherDuck can report that: set
  an external check ([alerting.md](alerting.md#when-the-notifier-itself-stops)).

### Upgrading to the delete-source cleanup version

`deploy_flights.py` now refuses `[flights.delete-source] max_runtime_sec` below 300, the room
the Flight needs for its lease wait and the `cdc_ops` cleanup before its audit row. A deploy
file that sets less fails its next plan: raise it (or remove it for the default, 600).

### Upgrading to the run logs version

The deploy file's `[logs]` ([operations.md](operations.md#run-logs)) is on by default, and it
is baked into every Flight's stub. So the first `deploy_flights.py` plan after this upgrade
shows `update: source_code` for **every** Flight of the source, even with no `[logs]`
section in the file. Add `[logs] enabled = false` to keep a source's logs off. Rolling
back to an earlier release removes the setting from the stubs: the `run_logs` rows stay
until you delete them.

### Upgrading a store, and rolling back

The current code upgrades a store created by earlier code as it runs, add-only. It creates
the compaction tables, adds `log_partitions.bytes` and `tables.pin_state`, and marks every
table that already has a table pin `pinned`. The first compaction then drops only the sealed
days at or below the lowest pin.

**Ingest can't be rolled back to a version from before the compaction tables once the new
code has run.** Earlier ingest inserts into `log_partitions` positionally and fails on the added
`bytes` column. Recover by rolling forward. Apply, backfill and preflight from before it still run
on an upgraded store.

### Upgrading to the delete-source version

The delete-source version adds columns to the change log's `source` table (`lifecycle`,
`created_*`, `deleted_*`).
- **Update ingest first,** so its own initialize adds them.
- **If apply or backfill is updated first,** their initialize adds `lifecycle` instead. That
  ALTER can conflict once with a concurrent ingest transaction. It's retried once; the apply
  run may then fail, and the next run is fine.

### Upgrading to the canonical float-key fold

Releases before it folded a float key's `-0` and `0` as two keys: a transaction that deleted `0`
and inserted `-0` (or the reverse) left the mirror row deleted. The fix doesn't repair rows already
lost that way: a float-key table that hit it needs a resync.

### Upgrading to the catalog checks

A column added, or a partition attached, before the release that checks it isn't caught: the first
read after the upgrade adopts what it finds. If such DDL filled existing rows, use the "Resync"
action on the table.

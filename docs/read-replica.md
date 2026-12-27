# Capturing from a read replica

CDC can read from a **read replica (standby)** instead of the primary: a physical streaming
replica running PostgreSQL 16 or newer. The Flights connect only to that read replica. The
primary is touched once, by the DBA, to create the heartbeat table, the publication and a
scheduled heartbeat job. This page is the read replica's part of [setup-manual.md](setup-manual.md) (steps 2,
3, 5, 6, 7 and 8 differ), its diagnostics, its runbooks and the providers it has been qualified on.

On Amazon RDS, set a read replica source up with the "Setup" Flight ([A read replica source](setup.md#a-read-replica-source)),
and use the checklist and the script its `draft` generates, not the steps below. This page's setup by hand is the
fallback for what setup doesn't cover (a self-managed server, pg_cron already serving another database, another
scheduler). The rest of the page, the diagnostics and runbooks, is for every read replica source.

The mode is `CDC_HEARTBEAT_WRITER=external` (`[postgres] heartbeat_writer = "external"` in the
deploy file). It is recorded when the source registers; changing it later is refused.

## Setup by hand (the fallback)

Follow [setup-manual.md](setup-manual.md) in order. These steps change:

| Step | What changes for a read replica |
|---|---|
| 2. Server | On **both** instances: `rds.logical_replication = 1` (elsewhere `wal_level = logical`). On the **read replica**, which holds the slot: `max_slot_wal_keep_size`, free slots and senders, and `hot_standby_feedback = on`. On the **primary**, for the pg_cron heartbeat: `pg_cron` in `shared_preload_libraries` and `cron.database_name = <database>`. Make every static change in **one** parameter change, so each instance reboots once. On RDS one custom parameter group serves both instances ([below](#amazon-rds-for-postgresql)). The network rule admits the read replica's endpoint. |
| 3. Role | Part 1 runs on the **primary**. The DSN names the read replica's own endpoint. |
| 5. Checks | `pg_is_in_recovery()` must be **true** (setup-manual.md's "not a replica" is for a primary), PostgreSQL 16+, `hot_standby_feedback = on`. The CDC role can't read `shared_preload_libraries` or `cron.database_name`: check them through the provider or the DBA. |
| 6. Part 2 | On the **primary**: [the complete script below](#the-dba-script-on-the-primary). The heartbeat grant is `SELECT` only, and part 2 also schedules the heartbeat job. |
| 7. Flights | `[postgres] heartbeat_writer = "external"`, and `heartbeat_interval_seconds` if the job's interval isn't 60 s. |
| 8. Preflight | It may report [`waiting_for_primary`](#slot-creation-and-waiting_for_primary): run it again. Its failover warning says promotion and failover aren't supported. |

The other steps are the same as for a primary.

## Requirements

On the read replica (preflight checks each one, on the read replica only):
- PostgreSQL 16 or newer, `wal_level = logical`, and `hot_standby_feedback = on`. Without
  feedback the primary can remove catalog rows the slot needs, and the slot is invalidated.
- `primary_slot_name` set (a physical slot upstream). Recommended, not required: preflight warns
  without it.
- A free replication slot and WAL sender (`max_replication_slots`, `max_wal_senders`).
- The read replica instance's **own endpoint**. Preflight refuses RDS/Aurora cluster, reader,
  custom-cluster and proxy endpoints: they may move to another instance.
- Not an Aurora reader. Aurora readers don't support logical decoding, so preflight refuses
  an Aurora reader's instance endpoint too. Capture from the cluster (writer) endpoint in
  primary mode instead.

The CDC role needs `REPLICATION` (on RDS: `GRANT rds_replication TO <role>;`) and `SELECT` on the
captured tables and the heartbeat table. It needs no `INSERT` or `UPDATE` anywhere. Optionally,
`GRANT pg_read_all_stats TO <role>;` (or `pg_monitor`) lets the diagnostics show the read
replica's upstream connection. Without it they show "unknown". Grants are made **on the
primary**; the read replica receives them.

## The DBA script, on the primary

The read replica can't be written, so preflight never creates the heartbeat table or the
publication there. If either is missing, it refuses and prints the statements to run on the
primary. The DBA script does it all up front. Run it on the **primary**, in the source
database, as the master user (`rds_superuser` on RDS) or another admin; see
[setup-manual.md](setup-manual.md#running-the-dba-script) for how to run it.

This is the complete script for the common RDS case: the captured tables belong to an
application role (`<owner>`), not to the master user. The master user must be able to
`SET ROLE` to `<owner>` and inherit its privileges. Membership alone isn't enough on
PostgreSQL 16+: a role created by a `CREATEROLE` user (such as the RDS master user) gives its
creator only the `ADMIN` option. Check as the master user:
`SELECT pg_has_role('<owner>', 'SET'), pg_has_role('<owner>', 'USAGE');`. Unless both are
true, the master user first runs `GRANT <owner> TO <master user>;`. If the master user owns
the tables, leave out `SET ROLE` and `RESET ROLE`. Both parts are shown together; the human
runs part 1 at setup-manual.md step 3 and part 2 at step 6, after the tables are chosen.

```sql
\set ON_ERROR_STOP on
\connect <database>
SELECT current_database();

-- Part 1: the CDC role.
CREATE ROLE <role> LOGIN;
\password <role>                          -- or, in a separate session: ALTER ROLE <role> PASSWORD '...'
GRANT rds_replication TO <role>;          -- elsewhere: ALTER ROLE <role> REPLICATION;
GRANT CONNECT ON DATABASE <database> TO <role>;
GRANT USAGE ON SCHEMA <schema> TO <role>;
GRANT SELECT ON <schema>.<table>, ... TO <role>;
GRANT pg_read_all_stats TO <role>;        -- optional: the diagnostics' upstream status

-- Part 2.
CREATE EXTENSION IF NOT EXISTS pg_cron;   -- as rds_superuser; needs pg_cron preloaded (step 2)
SET ROLE <owner>;                         -- identity and publication need the tables' owner;
                                          -- the heartbeat too: a publication's owner must own every table in it
ALTER TABLE <schema>.<table> REPLICA IDENTITY FULL;   -- each table setup-manual.md step 5 marked
CREATE TABLE public.md_cdc_heartbeat (id text PRIMARY KEY, marker text NOT NULL);
GRANT SELECT ON public.md_cdc_heartbeat TO <role>;    -- SELECT only: the job writes it
CREATE PUBLICATION md_cdc_<source>_pub
  FOR TABLE <the keyed tables>, public.md_cdc_heartbeat
  WITH (publish_via_partition_root = true);
RESET ROLE;                               -- schedule the job as the master user
SELECT cron.schedule('md_cdc_heartbeat_<source>', '* * * * *', $$
  INSERT INTO public.md_cdc_heartbeat (id, marker)
  VALUES ('external:<source>', to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'))
  ON CONFLICT (id) DO UPDATE SET marker = excluded.marker $$);
```

`<owner>` also needs `CREATE` on the database (the publication) and on schema `public` (the
heartbeat), as in setup-manual.md step 6.

## The heartbeat job

The job does that upsert and nothing else. Its marker is the time in UTC, in ISO 8601, the form setup's job writes. It is liveness only: it guarantees that a quiet
source still produces a commit, so ingest runs and backfills can finish. Set
`[postgres] heartbeat_interval_seconds` to the job's interval (default 60). It is used only to
display the heartbeat's freshness.

**pg_cron is the recommended scheduler.** It runs inside the primary, so the job lives and
dies with the database it writes to.
- **Preload it** (step 2): `shared_preload_libraries` includes `pg_cron`, and
  `cron.database_name = <database>` (static, default `postgres`; on RDS, in the parameter group): `CREATE EXTENSION pg_cron`
  works only in that database. Put both in the same parameter change as the other static
  settings, so one reboot covers them.
- **Create the extension** as `rds_superuser` (or a superuser): `CREATE EXTENSION pg_cron;`.
- **The job runs as the role that scheduled it,** so that role needs `SELECT`, `INSERT` and
  `UPDATE` on the heartbeat (the upsert reads the row it updates). In the script above it's
  the master user, inheriting them from `<owner>`. Otherwise:
  `GRANT SELECT, INSERT, UPDATE ON public.md_cdc_heartbeat TO <that role>;`.
- **pg_cron already serves another database** (`cron.database_name` names it): don't change
  it. Leave `CREATE EXTENSION` and `cron.schedule` out of part 2, connect to that
  database and schedule the job in this one:
  `SELECT cron.schedule_in_database('md_cdc_heartbeat_<source>', '* * * * *', $$ <the upsert> $$, '<database>');`.
  The job's role still needs the grant above, in `<database>`.
- **Its run history** grows by one row per run in `cron.job_run_details` (1,440 a day at one
  minute). Purge it with a daily job, for example
  `SELECT cron.schedule('purge_cron_history', '0 4 * * *', $$DELETE FROM cron.job_run_details WHERE end_time < now() - interval '7 days'$$);`,
  or turn the history off with `cron.log_run = off` (static: a restart; on RDS, the parameter
  group and a reboot).
- **Check it** on the primary: `SELECT jobid, jobname, schedule, active FROM cron.job;`, and
  that `SELECT marker FROM public.md_cdc_heartbeat` advances every interval (also on the read
  replica).

**Another scheduler** (an external cron host, a cloud scheduler) works too. It connects to
the **primary**, as a role with `SELECT`, `INSERT` and `UPDATE` on the heartbeat, and runs this one
statement every interval:

```sql
INSERT INTO public.md_cdc_heartbeat (id, marker) VALUES ('external:<source>', to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'))
  ON CONFLICT (id) DO UPDATE SET marker = excluded.marker;
```

Its credentials are the scheduler's to keep; never the CDC role's (it has no write rights).

## Slot creation and `waiting_for_primary`

Preflight with `CDC_CREATE_OBJECTS=1` creates only the replication slot, on the read replica.
Creating a slot on a read replica waits until the primary logs a standby snapshot. The wait is
bounded (`CDC_SLOT_WAIT_SECONDS`, default 90 s). When it runs out:
- preflight reports `waiting_for_primary` and exits 3 (the run shows FAILED); nothing is
  registered, so retrying is safe;
- an append table's snapshot and the epoch Flight report `waiting_for_primary` too, and retry.

The fix is on the primary: make sure the heartbeat job runs, or ask the DBA to run
`SELECT pg_log_standby_snapshot();`. **It helps only once no transaction is open on the
primary**: an open transaction keeps the wait going until it ends.

## Backfill from a read replica

- A keyed table is read in chunks. Each chunk records the read replica's replay position, and the
  backfill finishes at the first change-log unit past the highest one. A chunk cancelled by a
  recovery conflict is retried up to 3 times in a run, with half the rows each time.
- An append table's snapshot is copied in one exported snapshot. A recovery conflict during the
  copy fails the backfill (the snapshot can't be resumed): use the "Resync" action. With the
  [rebuild queue](operations.md#the-rebuild-queue) it is tried once more by itself first.
- Recovery conflicts come from the primary's activity: locks (DDL, `VACUUM` truncation) and, with
  `hot_standby_feedback` off, vacuumed rows. Raise `max_standby_streaming_delay` on the read
  replica if long backfills are cancelled often.
- A backfill **fails** (it doesn't wait) if the read replica's replay position goes backwards or
  its identity or timeline changes: another or a rewound instance. Use the "Resync" action.

## Diagnostics

Each ingest run of a read replica source records, in `cdc_ops.ingest_status.standby` (and per
run in `ingest_runs.standby`), a JSON object (`"v": 1`, then):

| Field | Meaning | Clock |
|---|---|---|
| `replay_lsn` | the read replica's replay position (the run's B) | |
| `receive_lsn` | the WAL it has received and flushed | |
| `replay_lag_bytes` | `receive_lsn − replay_lsn` | |
| `last_replay_commit_ts` | the commit time of the last replayed transaction | primary |
| `receiver_status` | the WAL receiver's status, or `unknown` without `pg_read_all_stats` | |
| `upstream_contact_ts` | the last message from the primary, or null (unknown) | read replica |
| `heartbeat_marker`, `heartbeat_ts` | the DBA job's last value (text, and parsed) | primary |
| `heartbeat_interval_s` | the declared job interval | |
| `observed_ts` | when the run read these | read replica |

The slot's own entry in `slots` is measured from `replay_lsn` too: `retained_bytes` and
`safe_wal_size`. PostgreSQL computes `safe_wal_size` against the server's WAL write position,
which reads 0 on a read replica (standby), so `pg_replication_slots` there shows the absolute
LSN of the limit (about the LSN plus `max_slot_wal_keep_size`); ingest subtracts the replay
position, which is where a read replica removes WAL from. Builds before this fix recorded
PostgreSQL's value.

`standby_as_of` is when the record was read: a run that fails before reading it keeps the previous
record, so show its age with it. **All of it is advisory.** No run reads these values to decide anything. A heartbeat older than 3 ×
its interval is shown as "stale or upstream unreachable", never as "down": without primary
access the two can't be told apart. The heartbeat and last-commit times come from the primary's
clock and the observation time from the read replica's, so clock skew shows up as staleness. Without
`pg_read_all_stats`, the upstream status and contact are "unknown", not "unreachable".

## Runbooks

- **`waiting_for_primary`** (preflight, an append snapshot, epoch): see above.
- **`hot_standby_feedback` turned off later:** ingest reports the read replica's setting on every
  run, and the `replica_feedback_off` alert notifies while it's off
  ([alerting.md](alerting.md#rules-and-default-thresholds)). Turn it back on in the read replica's
  parameter group; it applies without a reboot.
- **The slot was invalidated by a recovery conflict** (`invalidated_by_conflict` in the slot
  detail; `wal_status` `lost`): turn `hot_standby_feedback` back on if it was off, then use the
  **"Recover slot" action** (the epoch Flight). It recreates the slot on the read replica (under the
  same bounded wait) and starts a new epoch; tables then need a resync ([runbooks.md](runbooks.md) R1).
- **Promotion, failover, a timeline change or another instance:** not supported. Ingest refuses
  (the source's recorded timeline no longer matches) and backfills fail. Recreate the source
  against the new read replica and backfill it.
- **The heartbeat job stopped:** a busy source keeps working. A quiet one ends each ingest run at
  its runtime cap (`capped`) and backfills wait (`waiting_past_replay`) until a commit arrives.
  Restart the job.
- **The "Delete source" action:** drops the slot on the read replica and prints the cleanup to run on the
  primary: first a block that unschedules the heartbeat job `md_cdc_heartbeat_<source>`, to run as the admin
  that scheduled it (pg_cron unschedules only the caller's own job, and the block does nothing if pg_cron or the
  job is gone); then the publication, and the heartbeat table only if nothing else uses it; and last the
  database role `cdc_<source>`, if the source connects as it.

## Amazon RDS for PostgreSQL

Found while qualifying RDS for PostgreSQL 16.15 (2026-11-15), 17.11 (2026-11-28) and 17.12 (2026-12-15):
- **A read replica can't be created from a source that uses the RDS-managed master password**
  (`ManageMasterUserPassword`). Use an unmanaged master password on a source you replicate.
- **Parameter group:** a new read replica takes its source's parameter group (one can't be
  given at creation), but only **at creation**. An existing read replica keeps its own group
  (often `default.postgres<N>`) when the primary moves to another. So attach the custom group
  to **both** instances and reboot both. One group then sets the same values on each: one
  `max_slot_wal_keep_size` covers the read replica, where the slot lives, and on the primary
  it also caps the physical slot RDS keeps for the read replica. Size it for both.
- **A default parameter group can't be copied:** `copy-db-parameter-group` from `default.postgres<N>` fails with
  "not a valid identifier". Create a group in the family instead ([below](#the-parameter-group-with-the-aws-cli)).
- **A shared security group:** if the primary and the read replica share one, give the read replica its own group
  for the MotherDuck rule, so the primary isn't opened to MotherDuck.
- **After the read replica's reboot,** RDS shows its replication as `error` ("Replication has
  stopped") for about 3 minutes, then "Replication for the Read Replica resumed". Wait for
  that before step 5.
- The master user (`rds_superuser`) has no `REPLICATION`: `GRANT rds_replication TO <role>;` on the
  primary. `pg_log_standby_snapshot()` is allowed for `rds_superuser`.
- The read replica has `primary_slot_name` set by RDS.
- The RDS primary is never idle, yet a slot's creation still waited past 120 s without the
  heartbeat job or `pg_log_standby_snapshot()`.
- `pg_read_all_stats`: `rds_superuser` can grant it, on the primary (done in the 17.11 setup).
- **Settings the CDC role can't read** (`shared_preload_libraries`, `cron.database_name`):
  check them in the parameter group (`describe-db-parameters`, below) or ask the DBA.

### The parameter group with the AWS CLI

The human makes these changes, or asks the agent to run them (setup-manual.md's
[Tools](setup-manual.md#tools)). Each instance reboots once, so plan a maintenance window.
`<group>` is the custom group; `max_slot_wal_keep_size` is in MB. Size it for the longest pause you want capture to
survive: the WAL the primary writes in that time at its busiest, and well below each instance's free storage.
After the first day of runs, the Dive shows the outage it covers.

**If the primary already uses a custom group, modify that group** (skip the first command):
a new group would drop its other settings. Otherwise create one in the instances' parameter group family
(`postgres<N>`, such as `postgres17`): RDS can't copy a default group, and a new group starts from the default
values. Keep the libraries `shared_preload_libraries` already lists (`describe-db-parameters` on the current group)
and add `pg_cron`:

```sh
aws rds create-db-parameter-group --db-parameter-group-name <group> \
  --db-parameter-group-family postgres<N> --description "CDC from a read replica"
aws rds modify-db-parameter-group --db-parameter-group-name <group> --parameters \
  "ParameterName=rds.logical_replication,ParameterValue=1,ApplyMethod=pending-reboot" \
  "ParameterName=shared_preload_libraries,ParameterValue='<current list>,pg_cron',ApplyMethod=pending-reboot" \
  "ParameterName=cron.database_name,ParameterValue=<database>,ApplyMethod=pending-reboot" \
  "ParameterName=hot_standby_feedback,ParameterValue=1,ApplyMethod=immediate" \
  "ParameterName=max_slot_wal_keep_size,ParameterValue=<MB>,ApplyMethod=immediate"
aws rds describe-db-parameters --db-parameter-group-name <group> --source user \
  --query 'Parameters[].[ParameterName,ParameterValue]' --output text
# attach it to both instances
aws rds modify-db-instance --db-instance-identifier <primary> --db-parameter-group-name <group> --apply-immediately
aws rds modify-db-instance --db-instance-identifier <replica> --db-parameter-group-name <group> --apply-immediately
# when both show ParameterApplyStatus pending-reboot: the primary first, then the replica
aws rds reboot-db-instance --db-instance-identifier <primary>
aws rds reboot-db-instance --db-instance-identifier <replica>
```

Between steps, poll
`aws rds describe-db-instances --db-instance-identifier <id> --query 'DBInstances[0].[DBInstanceStatus,DBParameterGroups[0].ParameterApplyStatus,StatusInfos]'`
until it shows `available` and `in-sync` (and, for the read replica, `replicating`). Use
the profile and region the human names (`AWS_PROFILE=... AWS_REGION=...`).

## Provider qualification

| Provider | Versions | Qualified | How |
|---|---|---|---|
| Self-managed PostgreSQL (streaming replica) | 16.15, 17.12, 18.6 | Yes (2026-11-16) | the compose `replica` fixture: every replica test; CI runs 16 |
| Amazon RDS for PostgreSQL (read replica) | 16.15 | Yes (2026-11-15) | the slot, snapshot and exactly-once tests, on RDS |
| Amazon RDS for PostgreSQL (read replica) | 17.11 | Yes (2026-11-28) | a fresh end-to-end setup following [setup-manual.md](setup-manual.md) and this page: preflight `ready`, backfill, ingest and apply under a background write load, the pg_cron heartbeat, and the Dive |
| Amazon RDS for PostgreSQL (read replica) | 17.12 | Yes (2026-12-15) | a fresh setup with the "Setup" Flight (0.5.1rc1), following [setup.md](setup.md): reach, check and start, the backfills, ingest and apply, the pg_cron heartbeat, and the Dive; the mirror matched the read replica |
| Amazon RDS for PostgreSQL | 18 | Not qualified | untested |
| Aurora PostgreSQL (reader) | 17.11 | Not supported (2026-12-01) | Aurora readers don't do logical decoding: Aurora turns `rds.logical_replication` off on every reader, so a reader reports `wal_level = replica`. Preflight refuses a reader's instance endpoint and its cluster and reader endpoints. Capture from the cluster (writer) endpoint instead, as a primary: qualified on 17.11 ([limits.md](limits.md#tested-setups)) |
| Google Cloud SQL, Azure Database for PostgreSQL, Supabase, Neon, Crunchy Bridge, others | — | Not qualified | untested |

"Not qualified" means not tested, not known not to work.

## Limits

- Failover and promotion are not supported (above).
- `external` is for a read replica only; a primary keeps the default `self` mode.
- A stale heartbeat never stops ingest; on a quiet source it costs each run its full runtime (an
  early exit isn't in this release).

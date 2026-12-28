# Manual setup

The step-by-step setup without the "Setup" Flight. Most sources are set up with it instead:
see [setup.md](setup.md). This page is for what that path doesn't cover: a self-managed server
with its own CA (the `pg_ca_file` setting), a read replica source setup doesn't cover
([read-replica.md](read-replica.md)), and a bastion host.

This is a runbook for an **agent** setting up CDC from one PostgreSQL database (the
*source*) into MotherDuck. The agent runs every step it can. At each **STOP**, a human
acts or approves, and the agent waits for their answer before going on. Never skip a STOP,
never guess an answer, and never print a DSN, password or token.

**The agent never uses admin credentials.** Every statement that needs more than the CDC
role's own rights (creating the role, grants, replica identity, the heartbeat table and
the publication) goes into one SQL file, the **DBA script**. The agent writes it; a human
runs it with their own client and their own credentials. The agent never asks for,
fetches or stores a master or superuser password, even if one is within reach.

**The agent never handles the CDC role's password or a DSN.** The human chooses the
password, sets it (step 3) and writes the `CDC_PG_DSN` line into `.env` themselves. The
agent never generates the password, writes it to a file, or builds the DSN line in a
command (`printf`, `echo`, `cat >>`): a command line shows up in the transcript and in
process lists. It never displays the line either, even with the password masked: to check
that it's there, use `grep -c '^CDC_PG_DSN=' .env`, and to check that it works, run step 5's
TLS check. The same goes for SQL: never pass a password in `psql -c` or `PGPASSWORD=`.
`check_pg_tls.py` reads the DSN from the variable and prints neither it nor its host.

The details live in the reference docs; this page only sets the order:
[flights.md](flights.md) (building and creating Flights),
[operations.md](operations.md) (running them, the table actions and their limits),
[running.md](running.md) (preflight and the source contract) and [dive.md](dive.md) (the Dive).

Names used below:
- `<source>` is the source id (lowercase letters, digits, `_`).
- `<role>` is the CDC role in PostgreSQL, for example `cdc_repl`.
- The slot is `md_cdc_<source>`, the publication `md_cdc_<source>_pub`, and the heartbeat
  `public.md_cdc_heartbeat`. These are the defaults; keep them unless the source already
  has its own (see "Objects that already exist", step 6).
- The stores are `cdc_internal` (the change log) and `<source>_mirror` (the mirror tables).
  `cdc_ops` is the operations database the Dive reads.

## Tools

- **MotherDuck reads:** prefer the MotherDuck MCP tools, once step 1 has confirmed they
  are signed in to the right org. Otherwise use local DuckDB with the `.env` token:
  `uv run --env-file .env python -c "import duckdb; ..."`. Both paths must point at the
  same org. A local query that returns a timestamp fails with "Required module 'pytz'"
  (the project leaves pytz out on purpose): cast it to text (`updated_at::varchar`), or run
  that one command with `uv run --with pytz --env-file .env python ...`.
- **MotherDuck writes**, never before step 1: the Flights through
  `scripts/deploy_flights.py` (step 7), `cdc_ops` and the share through SQL or the MCP
  tools. The human creates the secrets in the UI (step 4).
- **PostgreSQL:** the agent connects only as `<role>`, with the DSN in its local `.env`
  (git-ignored), read from the variable and never printed.
- **Repo scripts** run in the repo's environment: `uv run python scripts/<script>.py ...`.
  Plain `python3` lacks the package's dependencies, and the action-Flight builds fail with
  `ModuleNotFoundError`.
- **AWS CLI**, if the human wants the agent to read the instance's settings: ask which
  profile to use (don't try each one), and pass it as an environment variable:
  `AWS_PROFILE=<profile> aws rds describe-db-instances --region <region> --db-instance-identifier <id>`.
  Read-only calls by default, and never `secretsmanager get-secret-value`. The agent changes
  a parameter group or reboots an instance only when the human explicitly asks it to, for
  that change, after showing the exact commands
  ([read-replica.md](read-replica.md#the-parameter-group-with-the-aws-cli) lists them).
  Step 2 stays a STOP either way.
- **Running a Flight:** the MCP tool `run_flight` (with `config`, every value a string), then
  `get_flight_run` until the run is terminal (`SUCCEEDED`, `FAILED` or `CANCELLED`), then
  `get_flight_logs`: its last line is the run's JSON result. Without the MCP tools, the
  same in SQL with the `.env` token: `MD_RUN_FLIGHT`, `MD_GET_FLIGHT_RUN` and
  `MD_GET_FLIGHT_LOGS` ([actions-api.md](actions-api.md#running-a-flight-and-reading-its-result)).
  A Flight's id comes from `deploy_flights.py`'s `read_back` rows or `md_list_flights()`.
- **Waiting** for a run: poll its status every minute or so, rather than one long sleep.
  An ingest run can take up to 15 min, a backfill run up to 30.
- **Node.js 22** bundles the Dive (step 10). Without it, bundle in a container:
  `docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -v "$PWD/dive:/w" -w /w node:22 sh -c "npm ci && npm run bundle"`.

## 0. Before you start

Ask the human for, and record (never in a tracked file):
- the source id, and the PostgreSQL host name (a **host name**, not an IP: TLS checks it);
- the database name;
- the MotherDuck account that will own every Flight (one owner for all of them), and its
  org;
- which tables to capture, if they already know.

**The primary, or a read replica (standby).** By default CDC reads from the primary server:
the slot, the publication and the heartbeat writes all live there, and preflight refuses a
read replica. To capture from a read replica instead (PostgreSQL 16+), follow
[read-replica.md](read-replica.md#setup-by-hand-the-fallback): its setup differs at steps 2, 3, 5,
6, 7 and 8, and each of those steps below says how. Use a
**direct** endpoint: on RDS the instance endpoint, on Aurora the cluster
(writer) endpoint. RDS Proxy, PgBouncer and other poolers don't carry replication
connections. Preflight's own pooler check only catches a host name containing `pooler`
or ports 6432/6543. A proxy endpoint it doesn't catch fails later, at the replication
capability check.

**On a production database, expect nothing to exist yet:** no publication, no heartbeat
table, the default replica identity on every table, and logical replication off. On RDS and
Aurora, turning it on is a static parameter: it needs a reboot (step 2).

## 1. Confirm the MotherDuck org

Before any MotherDuck write, check that every path the agent uses is signed in to the
human's org, as the Flights' owner:
- **MCP:** `get_connection_info` names the org and user.
- **The `.env` token:** `FROM md_user_info()` returns `username`, `org_name` and `region`
  ([MotherDuck docs](https://motherduck.com/docs/sql-reference/motherduck-sql-reference/md-user-info/)).

Show the human both, and stop if either names another org or user. A person who belongs
to several orgs can easily have the MCP tools signed in to one and the token for another.
Record the org's `region`: step 2 needs it. Also record the org's URL slug
(`https://app.motherduck.com/org/<slug>/...`, from the human or `get_connection_info`)
for step 4's links.

## 2. The human prepares the PostgreSQL server (STOP)

**STOP.** Send the human this list and wait until they confirm each item:

1. **Logical replication.** On RDS, set `rds.logical_replication = 1` in the instance's
   parameter group (a custom one: the default group can't be changed) and **reboot**. It's
   a static parameter, so plan the reboot for a maintenance window. This sets
   `wal_level = logical`. Elsewhere, set `wal_level = logical` and restart.
   **On Aurora,** set it in a custom **cluster** parameter group (not an instance
   group), associate the group with the cluster, and reboot the **writer**. Associating it
   leaves every instance `pending-reboot`; each reader picks the group up only at its own
   reboot, so reboot the readers too, so that every failover target is `in-sync` (a failover
   to a reader still `pending-reboot` hasn't been tested). Aurora keeps logical replication
   off on readers (they report `wal_level = replica`): expected, since capture uses the
   writer. Leave Aurora's logical WAL cache (`rds.logical_wal_cache`) at its default; if
   ingest reports walsender or decoding errors, setting it to `0` (static: a writer reboot)
   is the workaround other CDC tools use, and capture works with it off too.
2. **WAL retention cap.** Set `max_slot_wal_keep_size` to a size comfortably below the
   instance's allocated storage, so that a stalled slot hits this cap before it fills the
   disk. Size it for the longest pause you want capture to survive: the WAL the server writes in that time at its
   busiest, and well below the server's free storage. After the first day of runs, the Dive shows the outage it covers. (Unlimited is the default; preflight warns about it.) Also check that
   `max_replication_slots` leaves room for two more slots (ingest's, plus an append table's
   temporary snapshot slot) and `max_wal_senders` for about three more senders (ingest, the
   snapshot copy, and the brief capability probes).
3. **Network.** The security group (or firewall) admits connections on 5432, to the
   direct endpoint, from MotherDuck's Flight egress addresses for the org's region. These
   are fixed IPs per region (two in an AWS region, four in an Azure region), listed in MotherDuck's docs:
   [Connecting to external systems](https://motherduck.com/docs/concepts/compute/flights/#connecting-to-external-systems).
   Flights connect over IPv4 only: an endpoint with only an IPv6 address can't be reached.
   Also admit the agent's own machine for step 5's read-only checks, or skip those and
   let preflight be the first network test. Either way, preflight (step 8) is the first
   connection from MotherDuck itself.

**Supabase** (not qualified yet: [limits.md](limits.md#tested-setups)):
- **Reachability needs the IPv4 add-on (a paid plan).** Flights connect over IPv4 only, and a
  Supabase project's direct host (`db.<ref>.supabase.co`) has only an IPv6 address unless the
  project has the IPv4 add-on. The connection poolers (Supavisor, `*.pooler.supabase.com`)
  have IPv4 addresses but can't carry logical replication, and preflight refuses them. So a
  project on the Free plan can't be a source.
- **Logical replication is already on** (`wal_level = logical`), so item 1 needs no change.
- **WAL retention cap (item 2):** `max_slot_wal_keep_size` is unlimited by default. Supabase
  lets you set it with its CLI (`supabase postgres-config update --config
  max_slot_wal_keep_size=<size> --remote=<project-ref> --experimental`); size it below the
  project's disk.
- **Slots:** smaller computes allow 5 replication slots, and Supabase Realtime can use up to 2
  of them. Check that two are free (item 2).
- **Major version upgrades drop logical replication slots.** After one, use the "Recover slot"
  action, then the "Resync tables that need it" action.
- **TLS:** build the Flights with `--pg-ca supabase` ([flights.md](flights.md#postgresql-tls-verify-full));
  that root hasn't been checked against a Supabase server yet.

**Read replica:** item 1 applies to both instances, item 2 to the read replica (it holds
the slot), and the network rule admits the read replica's endpoint. Add `hot_standby_feedback = on` and, for the
recommended pg_cron heartbeat, `pg_cron` in `shared_preload_libraries` and
`cron.database_name = <database>`, all in the **same** change, so one reboot covers them.
On RDS the primary and the read replica both need the custom parameter group and a
reboot. See [read-replica.md](read-replica.md#setup-by-hand-the-fallback), step 2.

## Running the DBA script

Steps 3 and 6 give the human SQL to run as an admin. The agent writes it to one file that
starts with:

```sql
\set ON_ERROR_STOP on
\connect <database>
SELECT current_database();   -- shows where it runs
```

`ON_ERROR_STOP` stops at the first error, rather than running the rest. `\connect` puts it
in the right database whatever the client defaulted to (often `postgres`, where the grants
would land in the wrong database). Don't add a separate `-d <database>` to a psql call that
already takes a connection string: psql's `-d` replaces the whole connection string.

The human runs it with their own client, for example `psql "<their admin connection>" -f
dba_<source>.sql`. If their psql runs in Docker, a local path given to `-f` doesn't exist
inside the container, and stdin reaches it only with `docker run -i`. Mount the file's
folder (`-v "$PWD:/w"`, then `-f /w/dba_<source>.sql`), or paste the file into an
interactive psql session. Never pass the SQL with `-c` when it contains a password.

## 3. The DBA script, part 1: the role (STOP)

The agent writes `dba_<source>.sql` (outside the repo, or under the git-ignored
`artifacts/`) and gives it to the human. It contains no password: the human sets it
themselves.

```sql
-- Part 1: the CDC role. Run as an admin (on RDS, the master user).
\set ON_ERROR_STOP on
\connect <database>
CREATE ROLE <role> LOGIN;
\password <role>                          -- psql; other clients: ALTER ROLE <role> PASSWORD '...'
GRANT rds_replication TO <role>;          -- RDS and Aurora; elsewhere: ALTER ROLE <role> REPLICATION;
GRANT CONNECT ON DATABASE <database> TO <role>;
GRANT USAGE ON SCHEMA <schema> TO <role>;  -- each schema with captured tables
GRANT SELECT ON <schema>.<table>, ... TO <role>;  -- every table that may be captured
```

`\password` prompts on a terminal. A client without one (a script, psql in Docker without
`-t`) sets the password in a separate interactive session.

**One role does everything:** preflight, ingest, backfill and the table-membership Flight
all connect as `<role>`, through one MotherDuck secret.

**Read replica:** run part 1 **on the primary**; the read replica receives the role and its
grants. Optionally add `GRANT pg_read_all_stats TO <role>;` for the diagnostics. The
complete script for this mode is in [read-replica.md](read-replica.md#the-dba-script-on-the-primary).

*Optional hardening:* a second, read-only role (`LOGIN`, `CONNECT`, `USAGE`, `SELECT` on the
tables it may add, never replication) used only by the table-membership Flight, with its
own secret. It narrows what that Flight's credentials can do, at the cost of a second
password and secret, and every table's `SELECT` grant goes to both roles. `deploy_flights.py`
takes it as `membership_secret` (step 7). Steps 4, 7 and 9 note where it changes things.

**Row-level security.** If a table that may be captured has row-level security (RLS)
enabled, the CDC role must be able to read every row of it. Otherwise PostgreSQL gives a
backfill only the rows its policies allow, with no error, and the mirror would be partial.
Preflight and add-table refuse such a table, and a backfill refuses to start. Changes are
captured from the WAL, which RLS doesn't filter. A table passes in one of two ways:

- **RLS doesn't apply to the role:** the role has `BYPASSRLS`, or owns the table, and the
  table isn't `FORCE ROW LEVEL SECURITY`. A non-superuser admin can give `BYPASSRLS` only if
  their own role has it. Where the CDC role has the `REPLICATION` attribute (outside RDS and
  Aurora), they can give it only when creating the role or before giving it
  `REPLICATION`: `CREATE ROLE <role> LOGIN REPLICATION BYPASSRLS;`. **On RDS the master user
  doesn't have `BYPASSRLS`, so it can't give it** (Aurora is probably the same): use the
  policy below.
- **A read-all policy for the role:** a policy that names the role itself (not `PUBLIC`,
  not a group it belongs to), with no restrictive policy that applies to the role:

  ```sql
  CREATE POLICY cdc_read ON <schema>.<table> FOR SELECT TO <role> USING (true);
  ```

  The Flights check this before and after every read of such a table, and stop rather than
  copy part of it if it changed. One change can't be detected: a group with a restrictive
  policy granted to the role and revoked again within a single read. While a backfill reads
  such a table it holds a lock that makes `CREATE`/`ALTER`/`DROP POLICY` on it wait, and
  application queries on the table queue behind that waiting statement. Change policies on
  captured tables when no backfill is running, or with a `lock_timeout`.

Every other read of source tables uses `row_security = off`, as pg_dump does: a read that RLS
would filter fails instead of returning part of a table. A captured table whose RLS later
stops the role reading every row isn't held: its changes still apply, preflight reports it,
and a resync is refused until it's fixed.

**STOP.** Wait until the human has run part 1. Then the human puts the role's DSN in the
agent's `.env` as `CDC_PG_DSN` (see step 4 for its form), without pasting it into the
chat. The agent may give the form with placeholders; it never fills in the password, and
never writes the line itself. (Read replica: the DSN names the read replica's endpoint.)

## 4. MotherDuck secrets (STOP)

The human creates each secret in the MotherDuck UI. The agent gives one prefilled link per
secret, with the org slug from step 1. The link carries only the name and the key names,
never a value (MotherDuck's Flight guide, "Creating Flight secrets in external MCP
clients"):

- the role's DSN:
  `https://app.motherduck.com/org/<slug>/settings/secrets?action=create&type=flights&name=cdc_pg&params=DSN`.
  A Flight reads it as `cdc_pg_DSN`. With the optional read-only role, a second secret
  (for example `cdc_pg_ro`, key `DSN`) holds that role's DSN.
- or, in the password-only form ([flights.md](flights.md#the-two-forms-of-the-connection)), only the
  role's password:
  `https://app.motherduck.com/org/<slug>/settings/secrets?action=create&type=flights&name=cdc_pg&params=PASSWORD`.
  The deploy file then names the host, port, database and user (step 7). Use the host name the
  server's certificate names (setup refuses an IP address).

The Flights install the package anonymously, from PyPI (a release) or GitHub (a commit),
so no install token is needed.
Only a private copy of the repository needs one: a fine-grained GitHub token with
Contents: read on that repository only, in the secret from
`https://app.motherduck.com/org/<slug>/settings/secrets?action=create&type=flights&name=cdc_flight_pkg&params=CDC_FLIGHT_GITHUB_TOKEN`
(see [flights.md](flights.md#installing-from-a-private-copy)).

**The DSN value** is a libpq keyword string, one line:

```
host=<endpoint host name> port=5432 dbname=<database> user=<role> password=<password> sslmode=require
```

`host` is the endpoint's **name** (the server certificate's name, never an IP). The
PostgreSQL Flights raise `sslmode` to `verify-full` themselves, against the CA built in
(step 7). Choose a password without spaces, quotes or backslashes.

In `.env`, **single-quote** the value: `CDC_PG_DSN='host=... sslmode=require'`. Unquoted,
`uv run --env-file` fails to parse the line ("Failed to parse environment file") and
drops it and every line after it. Treat that warning as a stop. In the MotherDuck secret,
the value goes in without the quotes. To copy it from `.env` without displaying it:
- macOS: `grep '^CDC_PG_DSN=' .env | cut -d= -f2- | sed "s/^'//; s/'\$//" | tr -d '\n' | pbcopy`
- Linux: the same, ending in `xclip -selection clipboard` (X11) or `wl-copy` (Wayland)
- Windows PowerShell: `(Select-String -Path .env -Pattern '^CDC_PG_DSN=').Line.Substring(11).Trim("'") | Set-Clipboard`

**STOP.** Wait for the human to say they're created. Then check that they exist, by name
only (the values are redacted):

```sql
SELECT name FROM duckdb_secrets() WHERE type = 'flights' AND storage = 'motherduck';
```

## 5. Read-only source checks, then choose the tables (STOP)

The agent runs these as `<role>`, with `CDC_PG_DSN` from its `.env`, never printing it:

1. **TLS:** `uv run --env-file .env python scripts/check_pg_tls.py CDC_PG_DSN rds-global`
   (`rds-global`: any RDS region; the default. For another server, see
   [flights.md](flights.md#postgresql-tls-verify-full)). The
   host name must pass verify-full and the IP address must fail. If it doesn't, stop and
   report.
2. **Server:** PostgreSQL 13 or later, `wal_level = logical`, `server_encoding = UTF8`, not
   a replica (`pg_is_in_recovery()` false), free slots and senders, and
   `max_slot_wal_keep_size` not `-1`. Report each value.

   **Read replica:** the opposite of "not a replica": `pg_is_in_recovery()` must be **true**.
   Also PostgreSQL 16 or later and `hot_standby_feedback = on`. The CDC role can't read
   `shared_preload_libraries` or `cron.database_name` (InsufficientPrivilege), so check
   the pg_cron setting through the provider (on RDS:
   `aws rds describe-db-parameters --db-parameter-group-name <group> --source user`) or ask
   the DBA.
3. **Privileges:** the role can open a replication connection, and has `SELECT` on each
   candidate table.
4. **Candidate tables.** For each table the human named (or every table in the schemas
   they named), report:
   - its key: primary key, replica identity index, or none;
   - its replica identity (`d`, `i`, `f`, `n`) and whether it is partitioned;
   - whether it has TOAST-capable columns (any column whose `attstorage` isn't `p`: text,
     varchar, jsonb, numeric, bytea, arrays and the like);
   - for a keyless table, whether it has a unique index that qualifies as a replica
     identity (unique, valid, not deferrable, not partial, plain `NOT NULL` columns).
5. **Objects that already exist:** any publication, a table named like the heartbeat, and
   any replication slot. On a production database there are usually none.

**STOP.** Show the human the candidate tables, with one recommendation each:
- **Has a key, no TOAST-capable column:** capture it keyed; the default identity is
  enough.
- **Has a key and TOAST-capable columns** (most tables): capture it keyed. The default identity is enough once
  every Flight of the source runs 0.3.0 or later. Unchanged large values are then filled from the replica. Use
  `ALTER TABLE <t> REPLICA IDENTITY FULL` instead only if the table's primary key values are updated: under the
  default identity, a primary-key update on a row whose large value didn't change holds the table (the
  "Resync" action rebuilds it), and a resync running at that moment fails and must be started again. FULL also
  costs more: each update logs the whole old row, so the source writes more WAL and the change log grows
  faster.
- **Keyless, with a qualifying unique index:** make that index its key:
  `ALTER TABLE <t> ADD PRIMARY KEY USING INDEX <index>`, then `REPLICA IDENTITY FULL` if it
  has TOAST-capable columns. (`REPLICA IDENTITY USING INDEX <index>` works only for a
  table with no TOAST-capable column: with FULL identity the index is no longer its key.
  Preflight's hint names the index statement; prefer the primary key.) `ADD PRIMARY KEY
  USING INDEX` takes an ACCESS EXCLUSIVE lock briefly, and refuses an index with a
  non-default sort order. In that case the DBA first creates a plain unique index
  `CONCURRENTLY` on the same columns.
- **Keyless, no such index:** capture it **insert-only (append mode)**, added after the
  others (step 9):
  - it needs `REPLICA IDENTITY FULL` **before** it joins the publication. Published
    without FULL, its own UPDATE and DELETE fail on the source;
  - an UPDATE holds the table; a DELETE holds it too, unless it's added with
    `ignore_deletes` (then DELETEs are skipped and counted);
  - its first mirror is an exact snapshot when the table is under the snapshot limit
    (1 GiB by default, provisional), otherwise rows from the moment it starts on.
  - A keyless partitioned table can't be captured: it needs a key.

So FULL is needed only for keyless tables and tables with TOAST-capable columns. Tell the
human that FULL logs every column of the old row on UPDATE and DELETE, which adds WAL on
busy tables. The change itself takes a brief exclusive lock on the table and doesn't
rewrite it.

Wait for the human's list: keyed tables, append tables (each with or without
`ignore_deletes`).

## 6. The DBA script, part 2: identity, heartbeat, publication (STOP)

The agent appends part 2 to the same file. It runs as the **owner of the captured
tables** (on RDS the master user owns them only if it created them; otherwise
`SET ROLE <owner>;` first, as a member of that role; on PostgreSQL 16+ check
`pg_has_role('<owner>', 'SET')`, see [read-replica.md](read-replica.md#the-dba-script-on-the-primary)). Only a table's owner can change its
replica identity or put it in a publication: `<role>` can't, which is why this is the
DBA's step. That role also needs `CREATE` on the database (for the publication) and on
schema `public` (for the heartbeat: PostgreSQL 15 and later no longer grant it to
everyone). If it lacks either, an admin grants it first.

```sql
-- Part 2. Run as the tables' owner.
ALTER TABLE <schema>.<table> REPLICA IDENTITY FULL;   -- each table step 5 marked for FULL
-- (any ADD PRIMARY KEY USING INDEX from step 5)
CREATE TABLE public.md_cdc_heartbeat (id text PRIMARY KEY, marker text NOT NULL);
GRANT SELECT, INSERT, UPDATE ON public.md_cdc_heartbeat TO <role>;
CREATE PUBLICATION md_cdc_<source>_pub
  FOR TABLE <the keyed tables>, public.md_cdc_heartbeat
  WITH (publish_via_partition_root = true);
```

- The publication lists exactly the **keyed** tables plus the heartbeat: no
  `FOR ALL TABLES`, no row filters, no column lists. Append tables join later (step 9),
  and a keyless table in it fails the first registration.
- Part 3 comes later, one statement per append table or table added later:
  `ALTER PUBLICATION md_cdc_<source>_pub ADD TABLE <t>;`, after `REPLICA IDENTITY FULL`
  for an append table, or a keyed table step 5 marked for FULL (step 5's rules).
- Preflight creates only the slot (step 8), since the slot should start retaining WAL only
  when ingest is about to run.

**Read replica:** part 2 runs on the primary, and it differs: the heartbeat grant is
`SELECT` only (the primary's scheduled job writes it, not `<role>`), and part 2 also creates
that job. Use the complete script in
[read-replica.md](read-replica.md#the-dba-script-on-the-primary) instead of the one above.
It covers the usual RDS case where the tables' owner isn't the master user.

**Objects that already exist.** If the source already has a publication or heartbeat
table for CDC, reuse it under its own name only if it fits:
- the publication lists exactly the keyed tables and the heartbeat, and publishes
  insert, update, delete and truncate through partition roots. Otherwise part 2 adjusts it
  (`ALTER PUBLICATION ... ADD/DROP TABLE`, as the owner), or creates a new one;
- the heartbeat is exactly `id text PRIMARY KEY, marker text NOT NULL`, and `<role>` has
  `SELECT, INSERT, UPDATE` on it (read replica: `SELECT`; part 2 then holds only that
  `GRANT`);
- step 7 passes the names to every Flight that uses them.

**STOP.** Wait until the human has run part 2. The agent re-checks it read-only: each
table's identity, that the heartbeat exists with `<role>`'s grants, and that the
publication exists with exactly the keyed tables and the heartbeat. **This re-check is the
gate:** go on to step 7 only when it passes. Otherwise preflight (with
`CDC_CREATE_OBJECTS=1`) is refused before creating anything (step 8).

## 7. The Flights

1. **The MotherDuck databases `cdc_ops` and `cdc_deploy`.** As the Flights' owner, create
   both once: `CREATE DATABASE IF NOT EXISTS cdc_ops` and
   `CREATE DATABASE IF NOT EXISTS cdc_deploy`. A run never creates them. The database
   `cdc_ops` gets its share in step 10. Never share the database `cdc_deploy`: each `--apply`
   saves a copy of the deploy file in its table `cdc_deploy.deploy_files`
   ([flights.md](flights.md#the-deploy-file-in-motherduck)), and only the owner reads it. An upgrade of
   the installation keeps what was approved there too, and `--apply` refuses without that database
   ([operations.md](operations.md#upgrade-the-installation)).
2. **Write the source file** outside the repository (it names the org), from
   [deploy_flights.example.toml](deploy_flights.example.toml):
   - `org`: the org name step 1 confirmed; `source`; `package`: a PyPI release `X.Y.Z`
     (installed from PyPI), or the full SHA of a commit merged to `main` (installed from
     GitHub); `pg_ca = "rds-global"` (any RDS region), or `pg_ca_file = "<path>"` for another
     provider's CA file ([flights.md](flights.md#a-ca-file---pg-ca-file));
   - `[postgres]`: `secret = "cdc_pg"`, `key = "DSN"` (the role's secret from step 4); or, in the
     password-only form, `secret = "cdc_pg"` with `host`, `port`, `database` and `user` (the
     secret's key is then `PASSWORD`),
     `membership_secret` only for the optional read-only role (7.5), and
     `publication`, `heartbeat` or `slot` only if step 6 kept other names;
   - leave `[secrets]` commented out (the anonymous install), unless the Flights install
     from a private copy of the repository;
   - `[preflight]`: `tables`, the **keyed** tables only (the same as the publication's),
     and `create_objects = true` (preflight then creates only the slot);
   - `[ingest] enabled = false` (step 8 turns it on);
   - read replica: `[postgres] heartbeat_writer = "external"`, and
     `heartbeat_interval_seconds` if the job doesn't run every minute;
   - `[destructive] enabled`: `true` creates the epoch and delete-source Flights (the Dive's
     Danger zone, owner-only like the rest); `false` leaves them out;
   - optional, `[apply] dropped_columns`: what the replica does with a column dropped at the
     source. `"retire"` (the default) keeps it with each row's value at the drop; `"remove"`
     drops it from the replica table. One table can differ (`set-dropped-columns`,
     [tables.md](tables.md#source-ddl)).
   - optional, `[backfill] concurrency`: how many tables the rebuild queue copies at once (1 to 4,
     default 2);
   - optional, `[apply] deletes`: what the replica does with a row deleted at the source. `"hard"` (the
     default) removes it; `"soft"` keeps it, marked `_cdc_deleted` ([tables.md](tables.md#soft-deletes)).
     One table can differ (`set-deletes`).
3. **The plan.** For a release, with that release's command (the token comes from `.env`):

   ```sh
   uvx --env-file .env --from motherduck-cdc-flight==X.Y.Z cdc-flight-deploy flights <source file>
   ```

   For a commit pin, from a clean checkout of that commit:
   `git switch --detach <package SHA>`, then
   `uv run --env-file .env python scripts/deploy_flights.py <source file>` (the same flags and output).

   It prints each Flight with its action (`create` for all on a new source), then
   `plan digest: <digest>`, and changes nothing. It refuses a token signed in to another org
   than the file's, a missing secret, and a same-named Flight it doesn't own.
4. **STOP: approval to create the Flights.** Show the human the plan: up to 10 Flights
   ([flights.md](flights.md#deploy-a-sources-flights) lists their schedules, runtimes and
   sizes), every one owner-only with no RUN grants, the PostgreSQL ones with the `cdc_pg`
   secret (table-membership: `membership_secret`, if set) and the CA, all with the package
   secret. Creating them starts two schedules at once: apply every 10 minutes
   (`*/10 * * * *`, its safety cron) and compact daily (`0 3 * * *`). Until preflight (step 8)
   creates the store, their runs finish idle: `{"status": "idle", "detail": "this source isn't
   set up yet: run the preflight Flight, ..."}`, exit 0, no `cdc_ops` row. After that they
   find nothing to do until ingest runs. Ingest has no schedule yet. Wait for approval.
   - **Never reset a schedule someone chose.** On every plan before an `--apply` (here, at
     upgrades and at any later redeploy), read the ingest Flight's line.
     `update: schedule (schedule A -> B)` with A a cron (not `none`) means the ingest Flight's
     live schedule in MotherDuck differs from the source file's: `[ingest] schedule`, or
     `*/3 * * * *` when it isn't set. Someone may have changed it in the MotherDuck UI. STOP:
     show the human both crons and ask which to keep. To keep the live one, set
     `[ingest] schedule` to it and plan again. To keep the file's, apply the plan as shown. If
     the live cron isn't between every 2 minutes and hourly, the file can't keep it: say so,
     and let the human choose one in that range. Never apply a schedule change the human
     didn't choose.
   - **Read each Flight's changes.** A change the human didn't ask for, such as
     `dropped-column mode retire -> remove`, means the deploy file differs from what's
     deployed: STOP and ask, as for a schedule. Never apply a warning (a Flight's run logs or
     SSH tunnel turned off) without the human's explicit yes to that warning.
5. **Apply exactly the approved plan:**
   the same command with `--apply --expect <digest>`. If
   anything changed since the plan, its digest differs and nothing is changed: show the new
   plan instead. It creates the Flights in dependency order, then reads every one back
   (source, requirements, config, secrets, size, runtime, schedule, chart, owner, no
   grantees) and ends with `"result": "ok"`, `"deploy_file": "written:revision 1"` and
   `"registry": "written"`: the deploy file is saved in the table `cdc_deploy.deploy_files`,
   and the ids are in `cdc_ops.flights` too. Check all three: `deploy_file` or `registry`
   `skipped:no_database` still ends `ok` (the Flights are deployed), but means the database
   `cdc_deploy` or `cdc_ops` is missing: create it (item 1 above), then plan and apply again.
   An agent with no disk of its own keeps the deploy file in the conversation until
   `deploy_file` says `written:revision 1`; after that, `cdc-flight-deploy file <source>`
   prints it again. Its `read_back` rows carry each Flight's id
   (step 10 needs the action Flights'). A second plan run must show `unchanged` for all.
   - **Two roles** (optional hardening, step 3): add `[postgres] membership_secret =
     "<the read-only role's secret>"` (`membership_key` defaults to `DSN`). Only
     table-membership reads it; every other PostgreSQL Flight keeps `[postgres] secret`.
     Grant `SELECT` on each new table to both roles. The script never moves
     table-membership to another secret: if its current secret differs from the file's, the
     plan refuses it (even with `--adopt`), so name the secret it already uses. Switching
     an existing source between one and two roles is a hand change to that Flight's
     secrets first, then the matching file.
   - The ids later: an `--apply --expect` of an all-`unchanged` plan changes nothing and prints the
     `read_back` rows again, a safe way to get the ids later.
   - The MCP tools stay useful for reads (`get_flight`, `list_flight_runs`); the script
     makes every change.

## 8. Preflight and ingest (STOP)

**STOP: one approval for both.** Preflight creates the slot, and from then on the slot
retains WAL until ingest reads it, so the two go together. Tell the human: preflight checks
everything, creates the slot, and registers the tables; ingest then reads the slot every
3 minutes and hands each batch to apply. If a tool permission prompt is declined after the
human approved, ask again: don't leave a new slot unread.

1. **Run the preflight Flight** (see "Running a Flight" under [Tools](#tools); its deployed
   config needs no overrides). It checks before it creates anything. Its result is
   `{"status": "ready", ...}` with a list of warnings.
   - One warning is always there: it names what to do after a failover (on a primary; on
     Aurora PostgreSQL 17 it says a failover within the cluster needs nothing) or says that promotion and
     failover aren't supported (on a read replica). Report it; nothing needs doing now.
   - "this role can't create the heartbeat table and publication; ask the tables' owner
     (the DBA) to run: …": part 2 of the DBA script didn't run, or used other names. The
     refusal lists the owner's statements; take them to the human, then go back to step 6's
     re-check. Nothing was created, so preflight simply runs again.
   - "grant SELECT,INSERT,UPDATE on the heartbeat table": the heartbeat's grant is
     missing (step 6). A read replica asks for `SELECT` only.
   - Read replica: `waiting_for_primary` (exit 3, the run shows FAILED) means the slot's
     creation is waiting for the primary; nothing was registered, so run it again
     ([read-replica.md](read-replica.md#slot-creation-and-waiting_for_primary)).
   - "publication membership differs from the configured tables and heartbeat": the
     publication and `CDC_TABLES` don't list the same keyed tables.
   - A `no_key` table fails the first registration. Its message carries the statement to
     run; take it back to the human (step 5), and leave the table out of `CDC_TABLES` and
     the publication until it's fixed, or add it later (step 9).
   - "<table>: set REPLICA IDENTITY FULL for TOAST-capable columns" on a table left at the
     default identity: preflight accepts that only once every Flight of the source is
     deployed at this release. Run it as the deployed "Preflight" Flight after step 7, not
     from a local checkout.
   - When creating a slot, the Flight checks it with a read-only decode that does not advance
     the slot. For the known concurrent-DDL race, it drops and recreates the new slot, with
     three attempts total. If all three fail, provisioning refuses. Retry when fewer tables
     are being created or altered, and follow the incomplete-bootstrap instructions if the
     store marker remains. If an already registered slot can’t decode, use the
     [recovery procedure](runbooks.md#r1-slot-lost-missing-or-unable-to-decode).
   - **If the first preflight fails during provisioning** (rare: a DDL error from a race,
     a lost connection, a crash before registering), it has already created this source's
     empty store schema, `<CDC_DATABASE>.<source>` (nothing is registered there). Its retry
     refuses with "incomplete bootstrap: recreate only after
     inspecting slot …". **STOP.** Drop that schema only when all four hold:
     1. the refusal is exactly that "incomplete bootstrap" message, for this source;
     2. `SELECT count(*) FROM <CDC_DATABASE>.<source>.source` is 0;
     3. the slot doesn't exist in PostgreSQL. If it does, hand it to the human or the DBA
        (an unused slot retains WAL), and drop nothing;
     4. the human approves the drop.

     Then `DROP SCHEMA <CDC_DATABASE>.<source> CASCADE` (only that schema: the database may
     hold other sources), fix the cause, and run preflight again.
   - Report every warning, `max_slot_wal_keep_size` included.
2. **Turn on the ingest Flight's schedule** right after preflight is `ready`: set
   `[ingest] enabled = true` in the source file and run the plan again. It shows only
   `schedule none -> <cron>` for ingest (`*/3 * * * *`, unless `[ingest] schedule` sets
   another); then `--apply --expect <digest>` (this step's
   approval covers it). After two runs, check:
   - each ingest run reports `drained` (or `capped`: more to read, the next run continues),
     and apply runs follow it;
   - `cdc_ops.ingest_status` shows the slot's retained and lag bytes falling or steady.

## 9. Backfill each table (STOP)

**STOP: approval of the backfills** (they read each table in full; schedule large ones
away from busy hours).
- **Keyed tables** that preflight registered: run the backfill Flight once per table with
  `CDC_BACKFILL_TABLE=<schema.table>`. It re-triggers itself until the table is published.
  With the [rebuild queue](operations.md#the-rebuild-queue), the run queues the table first and
  copies it when its turn comes.
- **Append tables** need every keyed-path Flight to have recorded its release stamp first.
  A Flight records it on any run that gets past input validation:
  - table-action: a dry run, `CDC_ACTION=compact-now`, `CDC_DRY_RUN=1`;
  - quarantine: a dry run with a captured table and the source's epoch
    (`CDC_ACTION=quarantine`, `CDC_TABLE`, `CDC_EXPECTED_EPOCH`, `CDC_CONFIRM=<any short
    text>`, `CDC_DRY_RUN=1`: the input check requires a confirmation even on a dry run, which
    doesn't compare it). It is refused after stamping (nothing is held, or the table has
    no mirror yet), so the run shows as failed with exit 2: expected;
  - backfill: any run. If no keyed table was backfilled, run it once with
    `CDC_BACKFILL_TABLE=<a captured table>` and `CDC_BACKFILL_START=0` (it reports idle).
    Its stamp must be at least 2 for the add to start an append table's snapshot;
  - apply has run by now; table-membership stamps on the add's dry run below.

  After that dry run, check that `cdc-flight-tables releases` lists all five as stamped. (`--not-deployed` is
  only for a command this source has no Flight for; this runbook creates them all.)
  It runs locally, with the source id set and the `.env` token:
  `CDC_SOURCE_ID=<source> uv run --env-file .env cdc-flight-tables releases`.
  Then the human runs part 3 of the DBA script for each append table (after `REPLICA
  IDENTITY FULL`), and the next ingest run sees it (unmanaged). Add each with the
  table-membership Flight: `CDC_ACTION=add`, `CDC_MODE=append` (and `CDC_IGNORE_DELETES=1`
  if chosen), a dry run first (it stamps table-membership; check `releases` now), then the
  real add. The add starts its snapshot backfill. A table over the snapshot limit is
  refused: that backfill run ends `refused` (exit 2, expected; with the rebuild queue, the
  rebuild is also blocked), and the next step is the table action `start-from-log`. The backfill's `CDC_RUNTIME_SECONDS` (default 540) must
  leave room for the slot wait (up to 300 s) and the copy. It can go up to about 840 s (it
  must stay below the 900 s lease); `max_runtime_sec` 1800 is only the kill limit.
- **Tables added later:** the human grants `<role>` `SELECT` on the table (`add` checks it,
  and the backfill needs it; with the optional read-only role, grant it to both roles),
  sets `REPLICA IDENTITY FULL` if step 5's rules call for it, then runs part 3 for it. Then the table-membership Flight's `add` registers it and starts
  its backfill.

A table is applied once its backfill publishes; apply needs no separate step.

## 10. The Dive (STOP)

1. **STOP: approval to share,** and whether the Dive and the share should be visible to
   the org or private to the owner. Ask before creating either. Create the share, named
   after its database:
   - visible to the org:
     `CREATE SHARE cdc_ops FROM cdc_ops (ACCESS ORGANIZATION, VISIBILITY DISCOVERABLE, UPDATE AUTOMATIC)`;
   - private to the owner: `CREATE SHARE cdc_ops FROM cdc_ops (ACCESS RESTRICTED, UPDATE AUTOMATIC)`.

   Always give `UPDATE AUTOMATIC`: some clients default to `MANUAL`. The statement returns
   the share's URL (`md:_share/cdc_ops/<id>`); `LIST SHARES` shows it again later.
2. Preview: `uvx --env-file .env --from motherduck-cdc-flight==X.Y.Z cdc-flight-deploy dive --share
   md:_share/cdc_ops/<id> --expect-user <owner>` (a dry run, connecting to nothing; the release ships the
   bundled Dive). Then the same with `--apply`. From a checkout instead: bundle it first
   (`cd dive && npm ci && npm run bundle`, Node.js 22, or the container under [Tools](#tools)), then
   `uv run python scripts/deploy_dive.py` with the same flags. The Dive finds the
   action Flights in `cdc_ops.flights`, which step 7's apply wrote (its JSON line's
   `registry` says `written`), so it needs no list of ids.
   - **Only if `registry` didn't say `written`** (or for a source deployed before
     `cdc_ops.flights` existed), add `--flights flights.json` with the action Flights' ids
     from step 7's `read_back` rows:
     `{"<source>": {"table_action": "<id>", "table_membership": "<id>", "quarantine": "<id>", "epoch": "<id>", "delete_source": "<id>"}}`.
     A kind left out shows its buttons disabled (with `[destructive] enabled = false`, leave
     out `epoch` and `delete_source`). Better: fix the registry and apply step 7 again.
3. If the human approved sharing with the org, make the Dive viewable by the org: in the
   MotherDuck UI (the Dive's share settings). The MCP tool `grant_access` also does it where
   it accepts Dives (`resource_type` `dive`, the Dive's id, grantee `organization`,
   permission `read`). The
   share is already org-visible from step 1.

## 11. Final checks

Report each to the human:
- **Builds (the fingerprints):** a plan run of `deploy_flights.py` shows `unchanged` for
  every Flight: each pins the approved SHA, the PostgreSQL ones carry the CA, the action
  Flights their `OWNER`, and none has a RUN grant. `cdc-flight-tables releases` (step 9)
  lists apply and backfill as stamped. Table-action, table-membership and quarantine stay
  `missing` until they first run: expected for a source with only keyed tables. To stamp
  them anyway, run step 9's dry runs.
- **Slot:** retained and lag bytes are steady and well under `max_slot_wal_keep_size`.
- **Tables:** each captured table is `live` and caught up in the Dive, and its mirror's
  row count matches the source within the lag.
- **The Dive** shows the source, its tables and the action buttons, for the owner.

## Bastion host (private databases)

If your database has no public endpoint, the PostgreSQL Flights can reach it through an SSH bastion
host that you run. The Flight opens an SSH tunnel to the bastion and connects to the database
through it. TLS still runs end to end between the Flight and the database: with `pg_ca` or
`pg_ca_file`, `verify-full` checks the database's own name, not the bastion's.

**The bastion is a security boundary.** Every MotherDuck customer's Flights in a region share
the same egress addresses, so allowing only those addresses narrows who can reach the bastion
but doesn't identify you. The key and the forwarding restrictions below are what protect it.

1. **A dedicated user with no shell:**
   `sudo useradd --create-home --shell /usr/sbin/nologin cdc_tunnel`.
2. **The key.** Generate it on your own machine. It has no passphrase, because the Flight
   can't type one:
   ```sh
   ssh-keygen -t ed25519 -N '' -C cdc-tunnel -f cdc_tunnel
   ```
   Ed25519 is the default. If your policy requires another type, ECDSA P-384
   (`ssh-keygen -t ecdsa -b 384 -N ''`) or RSA 3072 or larger (`ssh-keygen -t rsa -b 3072 -N ''`)
   also work. Post-quantum signature keys aren't supported yet.
   Put the public half on the bastion, in `/home/cdc_tunnel/.ssh/authorized_keys`, restricted to
   forwarding to your database only:
   ```
   restrict,port-forwarding,permitopen="<db-host>:5432" ssh-ed25519 AAAA... cdc-tunnel
   ```
   Store the private half in a Flights secret (the MotherDuck UI). Name the secret `cdc_ssh`,
   with the key `SSH_PRIVATE_KEY` and this value, the base64 of the key file on one line:
   `base64 -w0 cdc_tunnel` (macOS: `base64 -i cdc_tunnel`). Then delete the local copy.
3. **sshd.** Add this to `/etc/ssh/sshd_config` (OpenSSH 7.4 or newer), then reload sshd:
   ```
   PasswordAuthentication no
   KbdInteractiveAuthentication no
   AuthenticationMethods publickey

   Match User cdc_tunnel
       AllowTcpForwarding local
       PermitOpen <db-host>:5432
       PermitListen none
       X11Forwarding no
       AllowAgentForwarding no
       PermitTTY no
       GatewayPorts no
       PermitTunnel no
       ForceCommand /bin/false
   ```
   If you use `AllowUsers` or `AllowGroups`, add `cdc_tunnel` to it.
   - **OpenSSH 9.9 or later** (10.x preferred) makes the tunnel's key exchange post-quantum
     (`mlkem768x25519-sha256`). That protects the internet path between the Flight and the bastion
     against traffic recorded now and decrypted later. Older versions work, and preflight warns.
     TLS to the database inside the tunnel uses what the database offers. A distribution's stock
     OpenSSH may be older; `ssh -V` on the bastion shows its version.
4. **The network.**
   - The bastion's security group admits port 22 (or the port you choose) from MotherDuck's
     Flight egress addresses for your region ([Connecting to external systems](https://motherduck.com/docs/concepts/compute/flights/#connecting-to-external-systems)).
   - The database's security group admits 5432 from the bastion's security group only.
5. **The host key.** Read the bastion's host key fingerprint from a channel an attacker can't
   touch. For EC2 that's the instance's console output (the "BEGIN SSH HOST KEY FINGERPRINTS"
   block), or `ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub` run on the bastion through
   SSM or the console. Then copy the public key line (`/etc/ssh/ssh_host_ed25519_key.pub`,
   without its comment) into the deploy file. Don't trust `ssh-keyscan` alone: it reads the
   key over the network. Use it only if its fingerprint matches the one you read.
6. **The deploy file:**
   ```toml
   pg_ca = "rds-global"   # an RDS or Supabase database behind a tunnel must use its CA (or pg_ca_file)
   [ssh]
   host = "bastion.example.com"
   port = 22
   user = "cdc_tunnel"
   host_key = "ssh-ed25519 AAAAC3Nz..."
   secret = "cdc_ssh"
   ```
   The DSN in the PostgreSQL secret keeps the database's own host name, which the bastion
   resolves, so a private VPC name works. The plan shows
   `ssh: cdc_tunnel@bastion.example.com:22, host key SHA256:...`. Compare that fingerprint with
   the one from step 5 before you approve.

**Without a CA option** (a database whose provider has none yet), the connection stays at
`sslmode=require`. Add `channel_binding=require` to the DSN if the server uses SCRAM
authentication. A machine in the middle that terminates TLS, such as a compromised bastion,
then can't complete authentication.

**Rotating the key:** add the new public key to `authorized_keys`, replace the secret's value,
check a run, then remove the old key.

**If the bastion's host key changes,** for example after a rebuild, the Flights refuse to connect
and show both fingerprints. Confirm the new one with the bastion's administrator, update
`host_key`, and redeploy.

**Also:** the Flight notices a silent bastion within about 45 seconds. A silent network between
the bastion and the database is noticed only when the bastion's TCP stops retransmitting (about
15 minutes by default on Linux; lowering `net.ipv4.tcp_retries2` shortens that) or at the run's
runtime limit ([limits.md](limits.md)).

## What the human should know

- **Aurora PostgreSQL 17:** a failover or a reboot within the cluster keeps the
  replication slot at its position, so ingest continues with nothing to do. An ingest run
  that connects while the writer is restarting fails once, and the next run catches up. A
  major version upgrade or a move to another cluster needs the epoch Flight's recover-slot
  and a resync of every table.
- **Caught up means every logged change is applied, not that the mirror equals the source.**
  Some DDL changes rows without writing WAL (for example `ADD COLUMN ... DEFAULT` filling
  existing rows). See [operations.md](operations.md#current-as-of) and
  [how-it-works.md](how-it-works.md#what-the-log-cant-capture). Catalog checks hold the tables they can detect; use the "Resync" action after such DDL.
- **Each table is caught up on its own.** A transaction touching two tables can be visible
  in one mirror before the other: there's no cross-table atomicity.
- An append table's snapshot holds the source's xmin horizon for the whole copy, and a
  TRUNCATE of that table waits behind it ([operations.md](operations.md), "The exact snapshot
  backfill").

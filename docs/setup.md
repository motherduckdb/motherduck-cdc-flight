# Setting up a new source

Setting up a PostgreSQL source takes four steps. The org's "Setup" Flight does the work in MotherDuck: it stores
the answers, generates the server checklist and the DBA script, tests the connection, checks the database, and
at the end deploys and starts the source's Flights. Setup's work runs in MotherDuck: no step needs a file kept on
your machine, and no setup tool ever sees the database role's password.

| Step | Who | What |
| --- | --- | --- |
| [1. The answers](#step-1-the-answers) | the owner, with an agent | answer the setup questions; create the "Setup" Flight, the databases and the Dive |
| [2. The server](#step-2-the-server) | a server admin | the server settings, one restart, and the inbound rule; then test the connection |
| [3. The database and the secret](#step-3-the-database-and-the-secret) | the DBA | run the setup script; type the role's password into MotherDuck's secret form; then check the database |
| [4. Approval and start](#step-4-approval-and-start) | the owner | read the plan and approve it once |

When the server is already set (a second source on the same server, or a provider whose settings are already
right), step 2 is skipped.

An agent drives these steps: the agent beside the operations Dive, claude.ai with the MotherDuck connector, or
an agent with a shell and [`cdc-flight-deploy setup`](#the-command-line-client). [For agents](#for-agents) has its
rules.

**Before you start:**
- Run `bootstrap` and `draft` first, and work from their results: the server checklist and the DBA script `draft`
  generates are made for this source and this release. Don't set the server up from
  [setup-manual.md](setup-manual.md) or [read-replica.md](read-replica.md) first: those are the fallback for what
  setup doesn't cover.
- The server checklist may need a reboot (on RDS, turning on logical replication or preloading pg_cron does), so ask
  the server admin for a maintenance window early.
- The DBA runs the setup script with `psql`, as the master user or another admin.

**Not covered here:** a self-managed server (setup verifies every connection against Amazon RDS's or Supabase's
CA) and a bastion host: set those up by hand with the [manual setup guide](setup-manual.md). A read replica
source on Amazon RDS is covered: see [A read replica source](#a-read-replica-source).

## Step 1. The answers

The owner answers seven questions. None of them is secret.

| Question | Example |
| --- | --- |
| The provider | `rds`, `aurora` or `supabase` |
| The server's host name and port | `shop.abc123.us-east-1.rds.amazonaws.com`, `5432` (a host name, never an IP address) |
| The database | `shop` |
| Which schemas or tables | `public` (all its tables), or `public.orders, public.customers` |
| Primary or read replica | `primary`, or `replica` with the read replica instance's own endpoint as the host ([A read replica source](#a-read-replica-source)) |
| The source id | `shop` |
| Who sees the operations Dive | you only, or your org |

The agent then says what setup creates:

> To set up <source>, I'll create a "Setup" Flight that only you can run, the MotherDuck databases `cdc_ops`
> and `cdc_deploy`, and an operations Dive visible to <you only | your org>. Nothing connects to your database
> yet. Create them?

After the owner says yes, the agent:
1. creates the "Setup" Flight, if the org doesn't have one yet ([below](#the-setup-flight));
2. runs its `bootstrap` action, which creates `cdc_ops`, `cdc_deploy`, the `cdc_ops` share and the empty
   operations Dive, and registers the "Setup" Flight in `cdc_ops.flights`;
3. runs `draft` with the answers: it stores them in `cdc_deploy` and generates the server checklist, the DBA
   script and the secret link. It connects to nothing. With `cdc-flight-deploy setup draft`, both runs happen in one
   command: the owner's yes to the list above approves them.

`draft`'s result goes to the owner: the checklist is for step 2, the script and the secret link for step 3.

### The answers file

`draft` takes the answers as one JSON object: `CDC_ANSWERS`, or the file `cdc-flight-deploy setup draft --answers`
names. For a read replica source on RDS with two tables:

```json
{
  "provider": "rds",
  "host": "shop-replica.abc123.us-east-1.rds.amazonaws.com",
  "port": 5432,
  "database": "shop",
  "tables": [["public", "orders"], ["public", "customers"]],
  "mode": "replica",
  "source_id": "shop",
  "dive_visibility": "owner",
  "org_slug": "acme"
}
```

| Key | Value |
| --- | --- |
| `provider` | `rds`, `aurora` or `supabase` |
| `host` | the server's host name, never an IP address |
| `port` | optional: the port (default 5432) |
| `database` | the database |
| `tables` | `[schema, table]` pairs; `["public", "*"]` is every table in `public` |
| `mode` | optional: `primary` (the default) or `replica` |
| `source_id` | lowercase letters, digits and `_`, starting with a letter |
| `dive_visibility` | optional: `owner` (the default) or `org` |
| `region` | optional: the org's MotherDuck region, such as `us-east-1` or `eastus` (default: the org's own region, which `draft` reads from MotherDuck). The server checklist's network rule lists that region's Flight addresses. |
| `org_slug` | optional: the org's name in its MotherDuck URLs (`https://app.motherduck.com/org/<org_slug>/…`). With it, `draft` returns a link that opens the secret form; without it, `draft` says where to create the secret. |
| `role`, `secret` | optional: the database role (default `cdc_<source_id>`) and the MotherDuck secret (default `cdc_<source_id>_pg`) |
| `rls_opt_in` | optional: `[schema, table]` pairs whose row-level security you choose to read past (every row is mirrored) |

Any other key is refused.

### The "Setup" Flight

The "Setup" Flight needs release 0.5.0 or later (0.5.1 or later for a read replica source, 0.5.2 or later for an org in an Azure region).

There's one per org, named `cdc-setup`. Only its owner can run it, and it has no schedule and no secret. Its
source is the stub below, for this release (0.7.0); copy it exactly.

```python
# cdc_flight Flight stub. The code is the motherduck-cdc-flight package, which this
# Flight's requirements_txt installs from PyPI at EXPECTED_VERSION, anonymously.
# Built by scripts/build_flight.py --package.
import importlib.metadata, json, os, sys, urllib.parse
from pathlib import Path

COMMAND = 'setup'
EXPECTED_SHA = None
EXPECTED_VERSION = '0.7.0'



def installed():
    """True if the installed package is EXPECTED_VERSION and is what imports: from the
    expected GitHub repository at EXPECTED_SHA (its PEP 610 direct_url.json), or, with no
    EXPECTED_SHA (a PyPI release), from a package index (no direct_url.json)."""
    try:
        dist = importlib.metadata.distribution('motherduck-cdc-flight')
        info = json.loads(dist.read_text("direct_url.json") or "{}")
    except (importlib.metadata.PackageNotFoundError, ValueError):
        dist, info = None, {}
    info = info if isinstance(info, dict) else {}
    vcs = info["vcs_info"] if isinstance(info.get("vcs_info"), dict) else {}
    url = urllib.parse.urlsplit(str(info.get("url", "")))
    # Compared without any userinfo (it may hold the token), and never printed.
    source = (url.scheme, url.netloc.rpartition("@")[2], url.path) == ('https', 'github.com', '/motherduckdb/motherduck-cdc-flight')
    found = dict(version=dist and dist.version, commit=vcs.get("commit_id"), vcs=vcs.get("vcs"))
    if EXPECTED_SHA is None:  # a PyPI release: any direct URL (VCS, file, local) isn't it
        source = dist is not None and not info
        ok = found["version"] == EXPECTED_VERSION and source
    else:
        ok = found == dict(version=EXPECTED_VERSION, commit=EXPECTED_SHA, vcs="git") and source
    if ok:
        import cdc_flight

        init = Path(dist.locate_file("cdc_flight/__init__.py")).resolve()
        ok = Path(cdc_flight.__file__).resolve() == init
    status = "ok" if ok else "failed"
    fields = [f"{k}={v}" for k, v in found.items()] + [f"source={'ok' if source else 'mismatch'}"]
    if not ok:
        where = f"expected_commit={EXPECTED_SHA}" if EXPECTED_SHA else "expected_source=index"
        fields += [f"expected_version={EXPECTED_VERSION}", where]
    print(" ".join(["pg-cdc-flight-stub version_check", status, *fields]), flush=True)
    return ok


if not installed():
    raise SystemExit(1)
sys.argv = ["main.py", COMMAND]
from cdc_flight.cli import main

main()
```

- **From an agent with the MotherDuck connector:** `create_flight` with that source, then check it with
  `MD_GET_FLIGHT`.
- **From a terminal:** `cdc-flight-deploy setup bootstrap` creates it from the installed release, or brings an
  existing one to that release, and runs `bootstrap` ([below](#the-command-line-client)).
- **To upgrade it,** run `cdc-flight-deploy setup bootstrap` with the new release's client: it never downgrades
  the Flight. See [upgrading.md](upgrading.md).

## Step 2. The server

A server admin applies the checklist `draft` generated, usually in a maintenance window:

> Your PostgreSQL server needs these settings, then one restart: <checklist>. Allow connections on port <port>
> from MotherDuck's Flight addresses for the region <region>: <the addresses>. Tell me when it's done, and I'll
> test the connection from MotherDuck.

If this release doesn't list the region's addresses:

> This release doesn't list MotherDuck's Flight addresses for the region <region>. Find them on MotherDuck's page
> "Connecting to external systems" (<link>), and allow connections on port <port> from those addresses. When
> you're done, I'll test the connection from MotherDuck.

If setup couldn't read the org's region:

> Setup couldn't read the org's MotherDuck region. Find it with SELECT region FROM md_user_info(), and its Flight
> addresses on MotherDuck's page "Connecting to external systems" (<link>), and allow connections on port <port>
> from those addresses. When you're done, I'll test the connection from MotherDuck.

Then `reach` tests the connection from MotherDuck, with no login: TCP, TLS verified against the provider's CA,
and the host name. When it passes:

> MotherDuck reached the PostgreSQL server for source <source>, and its certificate matches the host name.

## Step 3. The database and the secret

> Run this SQL script as an admin on the database (it's safe to run again). It shows what it will do and asks
> first. When it asks, set the password for the database role <role>. Then open this MotherDuck secret form:
> <link>, and enter the same password. Don't paste the password here. If the script stops with 'the server isn't
> ready', do the server checklist first, then run the script again.

- The secret holds only the password; the deploy file names the host, port, database and user
  ([flights.md](flights.md#the-two-forms-of-the-connection)).
- When the secret exists, `check` creates the source's "Preflight" Flight with it and checks the database as the
  role: the server settings, the privileges, and each table's key, identity, TOAST and row-level security. It
  creates nothing on PostgreSQL.
- If the script stopped with "the server isn't ready", setup goes back to step 2 with the failing items.

## Step 4. Approval and start

`start`'s dry run is the plan: every Flight by role with its schedule, the slot, the backfills in order, each
row-level-security opt-in, and the check's report. The owner reads it whole:

> Ready to start capturing <source>. This will: create 10 Flights; create the slot <slot> (it holds WAL until the
> ingest Flight reads it); run the ingest Flight every 3 minutes; copy <n> tables (largest: <table>, ≈<rows>
> rows); share the Dive with <whom>. Approve with: `cdc-flight-deploy setup start --source <source> --preview <run id> --confirm <digest>`

The real run deploys the Flights, runs the "Preflight" Flight, turns on the ingest Flight and starts the backfills
in order (with the [rebuild queue](operations.md#the-rebuild-queue), it queues each table's first
copy, and a few copy at a time). A plan's approval lasts 15 minutes and is used once; after that, show the plan again.

If the "Setup" Flight was upgraded or rolled back since your last `check`, `start` refuses and says so: run `draft` and `check`
again with the same answers, then `start`'s dry run.

If `start` stops partway, it says what's already done:

> Setup stopped at <step>: <reason>. <If anything was done: Already done: <the Flights | the slot, or before
> preflight has registered the source: possibly the slot md_cdc_<source> | the ingest Flight on | backfills of
> <tables>>.> <If the first of start's two applies was saved and the ingest Flight is off: The deploy file saved as
> revision <n> is setup's held step, with the ingest Flight off; running the "Setup" Flight's start action again
> applies your file.> <If the slot may exist and the ingest Flight is off: once preflight has registered the source:
> The slot holds WAL on your server until the ingest Flight reads it, so don't leave it long. Before that: If the
> slot exists, it holds WAL on your server until the ingest Flight reads it, so don't leave it long.> Fix the cause,
> then I'll show you the plan again to approve; what's already done shows as unchanged. <Once preflight has
> registered the source: To stop instead, use the "Delete source" action. Before that: To stop instead, discard the
> setup.>

Then the source appears on the operations Dive's Overview, and its tables fill as the backfills finish.
To follow the backfills, run `status` with the source id. For each of start's tables, it says whether the
backfill is waiting to start, copying (with its chunks), applying the changes made since it started, copied,
failed or cancelled.

## A read replica source

Setup can capture from an Amazon RDS for PostgreSQL read replica (PostgreSQL 16 or later) instead of the
primary. Answer `replica`, and give the read replica instance's own endpoint as the host, not a cluster, reader
or proxy endpoint: those may move to another instance. Aurora readers don't support logical decoding, so set up
an Aurora source from its cluster (writer) endpoint, as a primary. RDS can't create a read replica from a primary that
uses the RDS-managed master password.

The Flights connect only to the read replica. Only the DBA works on the primary:
- **Step 2.** The server checklist covers both instances. One custom parameter group, attached to both, turns on
  logical replication, preloads `pg_cron` on the primary for the heartbeat job, and turns on
  `hot_standby_feedback` for the read replica. Reboot the primary, then the read replica, and wait until RDS shows
  that the read replica's replication resumed (about 3 minutes). The network rule admits the Flights to the read
  replica. If the primary and the read replica share a security group, give the read replica a security group of
  its own for that rule, so the primary isn't opened to MotherDuck.
- **Step 3.** The DBA runs the setup script on the **primary**: the read replica can't be written, and it receives
  what the script creates. Besides the role, its grants, the heartbeat table and the publication, the script
  schedules the pg_cron job `md_cdc_heartbeat_<source>`, which writes the heartbeat table once a minute. Setup's
  check then reads the read replica's settings and checks that the heartbeat arrives there.
- **Step 4.** `start` creates the replication slot on the read replica. A slot on a read replica waits for the
  primary to log a standby snapshot. The heartbeat job keeps the primary active so it logs one, but a transaction
  left open on the primary makes the slot wait until it ends.

A read replica's promotion or replacement isn't supported: delete the source, then set it up again against the new
read replica. If recovery conflicts cancel backfills, raise `max_standby_streaming_delay` on the read replica
([read-replica.md](read-replica.md#backfill-from-a-read-replica)). Diagnostics and runbooks for a read replica
source are in [read-replica.md](read-replica.md), and so is the setup by hand for what setup doesn't cover: pg_cron
already serving another database, another scheduler, or a self-managed server.

## When setup can't continue

Setup verifies every connection against the CA of Amazon RDS and Aurora, or of Supabase. A self-managed server,
or a server whose certificate doesn't verify against its provider's CA, stops setup:

> Setup can't continue for the PostgreSQL server <host> of source <source>: <why>. Setup verifies every connection
> against the CA of Amazon RDS and Aurora, or of Supabase. To capture this server, set the source up by hand with
> your server's CA file: follow the manual setup guide (docs/setup-manual.md), and give the source's Flights your CA file
> with the pg_ca_file setting (docs/flights.md, "A CA file (--pg-ca-file)"). No Flight was created for this source.

## Discarding a setup

Until preflight has registered the source, the agent's `discard` removes the setup, including after a `start`
that stopped partway. It's a dry run, then a real run, each with `DISCARD <source>`. It deletes:
- the Flights setup deployed for the source (the "Preflight" Flight, and any `start` deployed), with their run
  history;
- the source's setup records in `cdc_deploy`;
- the empty change-log schema, if `start` created one;
- the empty MotherDuck database `<source>_mirror`, if a `start` that stopped partway left one.

It never deletes a Flight setup didn't record. The table `cdc_ops.audit` keeps a record. On PostgreSQL, what the
setup script created stays until a DBA drops it, and so does the replication slot `md_cdc_<source>` if `start`
reached preflight; the result prints the DBA's statements. Once the source is registered, `discard` is refused:
use the operations Dive's "Delete source" action instead.

## For agents

- **Act on setup only by running the "Setup" Flight's actions:** bootstrap, draft, reach, check, start, status
  and discard. Never create, edit, schedule or delete any other Flight.
- **Creating the "Setup" Flight is the one exception,** and only for an agent outside the operations Dive: exactly
  one Flight, only after the owner's yes to step 1's list, from the stub above copied exactly, then checked with
  `MD_GET_FLIGHT`. If the org already has one, use it: look in `cdc_ops.flights` (source `*`, command
  `setup`), or, before `bootstrap` has created `cdc_ops`, for a Flight named `cdc-setup` (`MD_LIST_FLIGHTS`).
- **Check whose token it is before any run.** With `cdc-flight-deploy setup`, pass `--expect-user` with the owner's
  MotherDuck user. Through SQL or the MotherDuck connector, check that `md_user_info()` names the owner and the
  organization step 1 confirmed.
- **Passwords:** Never ask for a password, token or connection string, and never accept one. If someone pastes one
  in the chat or a field, don't repeat it, and don't pass it to any tool or Flight. Tell them: "That looks like a
  password. I won't use it. Because it's now in this chat, set a new one: run `\password <role>` again as an
  admin, then update the secret <secret> with the new password." Never show a password, token or connection
  string in your replies.
- **Never use the DBA's admin login.** The DBA runs the setup script in their own `psql` session. If you check the
  database yourself, connect as a read-only login the DBA gives you, and never write to the database.
- **Check the answers before `draft`.** Refuse a field that contains `://`, `password=`, `sslpassword=`, a
  `user:…@` form, or several `key=value` pairs separated by spaces, and a host with any `@`, `/` or space. Name the
  field and say it looks like a connection string; never repeat the value.
- **How each action runs** ([actions-api.md](actions-api.md#setup)):
  - `bootstrap`: one real run, with `CDC_CONFIRM` set to `BOOTSTRAP <org>`; it refuses a dry run.
  - `reach` and `status`: one run each.
  - `draft`, `check`, `start` and `discard`: a dry run, then a real run (the command-line client runs `draft`'s two
    in one command) with `CDC_PREVIEW_ID` set to the dry run's run id and the same inputs, within 15 minutes.
    `start`'s real run also sends `CDC_CONFIRM` set to the digest its dry run returned; `discard` sends
    `CDC_CONFIRM` set to `DISCARD <source>` on both runs.

  Show the owner each dry run whole, and run the real run only after the owner says yes in the chat. Never replay
  an approval from an earlier chat.
- **If the setup script stopped with "the server isn't ready",** run `status` with `CDC_BACK_TO` set to `A` (the server step) and
  `CDC_ITEMS` set to the checklist ids of the settings it named (for example `wal_level,slots`), then give the
  admin the server checklist again.
- **Use `discard` only when the owner asks to stop,** and only before preflight has registered the source; after
  that, the operations Dive's "Delete source" action removes the source.
- **When unsure where setup stands,** run `status` with no source id: it lists every source's step (its `stop`
  field) and who acts next.

## The command-line client

`cdc-flight-deploy setup` runs the same Flight from a terminal, with the owner's token in the environment
(`motherduck_token`). It prints each run's full result and never writes a file.

```sh
cdc-flight-deploy setup bootstrap --visibility owner --confirm "BOOTSTRAP <org>"
cdc-flight-deploy setup draft --source shop --answers shop-answers.json
cdc-flight-deploy setup reach --source shop
cdc-flight-deploy setup check --source shop                     # the dry run, then:
cdc-flight-deploy setup check --source shop --preview <run id>
cdc-flight-deploy setup start --source shop                     # the plan, then:
cdc-flight-deploy setup start --source shop --preview <run id> --confirm <digest>
cdc-flight-deploy setup status
```

- `draft` checks the answers file before any run, so a refused field never reaches the Flight's run history.
- After each dry run, the client prints the exact command that runs it.
- No password, token or connection string is ever an argument.
- Pass `--expect-user <your MotherDuck user>`: the client then refuses to run unless the token is that user's, so a
  token for another user or organization can't set up a source in the wrong place.

## Manual setup

The [manual setup guide](setup-manual.md) is the step-by-step path without the "Setup" Flight: for a self-managed
server with its own CA, a bastion host, or a read replica setup doesn't cover ([read-replica.md](read-replica.md)).

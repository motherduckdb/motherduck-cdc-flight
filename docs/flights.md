# Flights: build, create, schedule and chain

This page covers deploying the pipeline Flights (preflight, ingest, apply and
backfill), their schedules, and how they chain. Nothing here is deployed
automatically. Creating, scheduling and running a Flight are actions in your
MotherDuck account, and they cost compute.

## Build

Every Flight is a **package Flight**. Its `requirements_txt` installs the
`motherduck-cdc-flight` package, and its source is a short stub. `--package` names what
it installs:
- **a PyPI release, `X.Y.Z`:** `motherduck-cdc-flight==X.Y.Z` from PyPI. Build from a
  clean checkout of its tag `vX.Y.Z`, which must be on `main`;
- **a commit, `<SHA>`:** from GitHub at that commit. Build from a clean checkout of a
  commit merged into `main`.

For a published release, check out its tag and build with the same version. For example,
`git fetch origin --tags && git switch --detach v0.7.0`, then `uv sync --dev` and use
`--package 0.7.0`.

```sh
git fetch origin --tags && git switch --detach v0.7.0
uv sync --dev
for c in preflight ingest apply backfill; do
  uv run python scripts/build_flight.py $c artifacts/${c}_flight.py --package 0.7.0
done
```

PostgreSQL Flights also take `--pg-ca` (below). `--package` is required; `--token-secret`
is only for a [private copy](#installing-from-a-private-copy) of the repository. This writes four
files per command:
- `artifacts/<command>_flight.py`, the Flight source (the stub);
- `artifacts/<command>_flight.requirements.txt`, its `requirements_txt`;
- `artifacts/<command>_flight.config.json`, every config key that Flight declares;
- `artifacts/<command>_flight.chart.mmd`, its Flight Explainer chart (below).

`scripts/deploy_flights.py` builds and deploys the same stubs for a whole source.

The build refuses a pin that is neither a full 40-character commit SHA nor a published
release version such as `0.3.1`. For a release, check out its matching tag and pass the
version without `v`.

The build also refuses:
- a commit that isn't merged into `origin/main`;
- a checkout whose `HEAD` isn't that commit, or with uncommitted changes under `src/`,
  `scripts/` or `flights/`, or in `pyproject.toml` (the stub, its owner settings, config
  template, chart and version all come from the checkout);
- a Flight config that declares the install token's variable (used only for a private
  copy, [below](#installing-from-a-private-copy)).

**Action Flights** (`table-action` and the others) are built per source, with the owner's
settings as flags (`--source`, `--backfill-flight`, `--compact-flight`, ...), which the
stub carries as an `OWNER` literal instead of config. See
[operations.md](operations.md#action-flights). PostgreSQL Flights carry `--pg-ca` as a
`PG_CA` literal. Nothing in the stub is encoded: read it directly.

## Package install

**requirements_txt**, one line, the same for every command:

```
motherduck-cdc-flight==X.Y.Z
```

for a release, or for a commit:

```
motherduck-cdc-flight @ git+https://github.com/motherduckdb/motherduck-cdc-flight@<SHA>
```

- A release pins the version only, not a hash: pip's hash checking would need a hash for
  every dependency too. The stub checks the installed version (below). The trade-off: "from
  an index" means whichever index the Flights' installer uses; if it ever gained an extra
  index, a same-versioned package there could satisfy `==X.Y.Z`.
- The install is anonymous: the repository is public, so no token or secret is needed.
  A private copy of the repository needs one ([Installing from a private
  copy](#installing-from-a-private-copy)).
- The package's own exact pins (`pyproject.toml`) bring the dependencies, the same ones
  as `flights/requirements.txt`. The build backend's version is pinned too
  (`hatchling==1.33.0`); its own dependencies are not.

**The stub, at start, before any work:**
1. It checks the install: the package version is the stub's `EXPECTED_VERSION`, and
   - for a commit, its PEP 610 `direct_url.json` says a git install from
     `https://github.com/motherduckdb/motherduck-cdc-flight` (compared without userinfo)
     at `EXPECTED_SHA`;
   - for a release (`EXPECTED_SHA = None`), there is no `direct_url.json`: it came from a
     package index, not from a URL, a file or a directory.

   The `cdc_flight` that imports must be that installed package.
2. It logs `pg-cdc-flight-stub version_check ok version=... commit=... vcs=... source=ok`, or
   `failed` with the expected values (`expected_commit`, or `expected_source=index` for a
   release), then exits 1. It never prints the URL or the
   environment. It's a plain log line, not an `@flight-run` line: it isn't in the charts.
3. It runs the command, with `--owner OWNER` and `pg_ca.bake(PG_CA)` when the stub carries them.

**Version numbers.** `pyproject.toml`'s version is bumped on each release merge. The
stub's `EXPECTED_VERSION` is read from the pinned commit's `pyproject.toml` (for a release,
its tag's, which must equal X.Y.Z). For a commit, the SHA is the integrity anchor; for a
release, the version on PyPI. PyPI never replaces a file; only release.yml publishes, from a
protected tag, after approval ([DEVELOPING.md](../DEVELOPING.md)). The build and the deploy
plan refuse a release PyPI doesn't serve (not published yet, no files, or yanked).

**Install time.** Each run builds a fresh environment, downloading the dependencies, before the
stub runs. The package install adds about **1.0–1.3 s per run** at the median, measured on idle
sources.
- **Dependency downloads from PyPI occasionally stall:** about 1 in 55 measured runs took 10–53 s
  to install. On a heavily loaded source, a stall can make an ingest run miss its schedule.
- **The default ingest schedule is `*/3`** for headroom: each run's fixed setup (install, connect,
  attach) is spread over 180 s. See [performance.md](performance.md) for what a schedule sustains.

**Pinning and rollback.** A Flight version maps to one release or one commit: the version
or SHA in its `requirements_txt` and the stub's `EXPECTED_VERSION` / `EXPECTED_SHA` must
match (check both when reading a version back). **Rolling back is deploying the previous
release (or merged commit):** run `deploy_flights.py` with the older `package` (or update a
Flight to an older Flight version). A release stays installable as long as PyPI serves it;
a commit only while it can still be fetched, so `main` must be protected against
force-pushes, deletion and history rewrites.

**When installs fail.** A GitHub outage, a rate limit, a network failure or a commit
GitHub no longer serves all fail the install before any code runs: the run is FAILED with
no `@flight-run` lines. uv's error line names the cause (a timeout, 5xx or DNS error:
GitHub or the network; 429: a rate limit; 404 or "not found": the repository or commit
isn't reachable, for example a private copy without a token). Ingest stops, so the slot's
WAL grows toward `max_slot_wal_keep_size`.
- **In the Dive,** a failed install never reaches the code, so it writes no `cdc_ops` run
  row. The Flight's status turns **stale** once its newest run is older than the stale
  limit ([dive.md](dive.md)), not failed. There's no separate install-failure alert; a
  Flight's run list or logs show the FAILED runs and uv's error line.
- **A commit and a release install from different hosts** (GitHub, PyPI): when one fails,
  a `package` of the other kind may still install. A rollback to an older package of the
  same kind fails the same way. Fix the cause (wait out the
  outage; with a token, rotate it) and watch the Dive's time since the last successful
  ingest run.

### Installing from a private copy

A private copy of the repository (a fork, or a mirror) needs a read-only GitHub token at
install time. Set `[secrets] package` in the source file
([deploy_flights.example.toml](deploy_flights.example.toml)), or pass
`--token-secret <name>` to `build_flight.py`. `requirements_txt` then carries the token's
variable:

```
motherduck-cdc-flight @ git+https://x-access-token:${CDC_FLIGHT_GITHUB_TOKEN}@github.com/motherduckdb/motherduck-cdc-flight@<SHA>
```

- The Flight runtime installs requirements with uv. uv expands `${CDC_FLIGHT_GITHUB_TOKEN}`
  from the Flight's environment, where Flight secrets are injected. It expands only
  upper-case names, so the `cdc_flight_pkg_...` alias can't be used.
- **The token is the password, under a fixed user name.** When authentication fails,
  git prints the URL's user name in its error (uv masks its own line, not git's): a
  token in the user-name slot would be in the run's log. A password never is.
- The repository path in the URL and in the stub's install check is this repository's.
  A copy at another path needs both changed in `scripts/build_flight.py` (`REPOSITORY`).

**The secret.** A fine-grained GitHub token with access to that repository only and
permission Contents: read. The owner creates it, and stores it in the MotherDuck UI as a
Flights secret, for example `cdc_flight_pkg`, with one key, `CDC_FLIGHT_GITHUB_TOKEN`.
`deploy_flights.py` adds it to every Flight's `flight_secret_names`, next to its
PostgreSQL secret, if any, and refuses to run while it's missing.
- Attach exactly one secret with that key to a Flight. If two did, the bare variable
  might not be injected: the install would then fail on a literal `${...}`, before any
  code runs.
- Never declare `CDC_FLIGHT_GITHUB_TOKEN` (or its prefixed alias) as config; the build
  refuses it.
- The stub removes both token variables (`CDC_FLIGHT_GITHUB_TOKEN` and
  `<secret>_CDC_FLIGHT_GITHUB_TOKEN`) from its environment before its install check, so
  `cdc_flight` code never sees the token. An anonymous stub has no such step.
- An expired or revoked token fails the install like an outage does; uv's error line
  shows 401 or 403.

**Known risks of the install token.** Two risks are known and haven't been fully checked:
- **Config override.** The token sits in the URL's userinfo, so a value containing `@`
  or `/` could point the install at another server, whose build would run code with the
  Flight owner's MotherDuck token. Whether a run's config can set
  `CDC_FLIGHT_GITHUB_TOKEN` (an undeclared key) before the install is unverified. The
  defences are the distinctive key name, the build refusing a config that declares it,
  and the stub's install check (which catches mistakes, not build-time code).
- **Redaction on MotherDuck.** Locally (uv 0.13.5, git 2.53), the token appeared in no
  log line, no file in the environment and no file in uv's cache, on success or on
  failure, with the password form above. The Flight runtime's uv and git versions
  weren't checked.

**Token rotation, without downtime:**
1. create the new token, and set the dated rotation reminder (below) at the same time;
2. replace the value of the secret in place (same name, same key);
3. check that the next run of each Flight passes `version_check`;
4. revoke the old token.

Secrets are read at each run's start, so no Flight version changes.

**Expiry.** Give the token a long expiry, and keep a dated reminder to rotate it before
then. There's no automatic expiry warning.

**Moving to the anonymous install.** Remove `[secrets]` from the source file and run
`deploy_flights.py`: the plan shows `update: source_code, requirements_txt, secrets` for
every Flight, and the token's secret is detached. A secret named anything other than
`cdc_flight_pkg` makes the plan refuse `table-membership` (it can't tell that secret from a
PostgreSQL one): detach it from that Flight by hand first.

## Flight Explainer

Each Flight prints `@flight-run <node> <status> ...` lines while it runs, so
MotherDuck's Flight Explainer shows a live, step-by-step view of the run: per-step
status, timing, rows, the tables it wrote, branches taken, and the Flights it
triggered.
- The lines join to a Mermaid chart by node id. The charts are
  `src/cdc_flight/deploy/charts/<command>.mmd`; the build copies one next to each stub.
- **Pass the chart as the Flight's `metadata.chart`** when you create it, and again on
  every update. The field is a full replacement, so send the whole file each time.
  It is never part of the source.
  - With the MotherDuck MCP flight tools, set it in the create or update call.
  - With the MotherDuck CLI, keep it as `chart.mmd` next to `main.py`.
- **What the lines carry:** node ids, statuses, counts, table names, run numbers, and
  exception *type* names. They never carry error messages, hosts, DSNs or tokens.
  Emitting never fails a run: errors are swallowed, and a broken stdout turns it off.
- **The charts:**
  - **preflight:** each check group in turn, then the objects check, which branches
    `present`, `created` or `missing`.
  - **ingest:** the lease and slot checks (each can branch `busy`), streaming,
    appends (one line per durable batch), then one step that records keys and
    progress and releases the lease (with the run's transaction count), and the apply
    trigger. The trigger carries the triggered
    run's number.
  - **apply:** one fan-out row per table, with its events and mirror table, then
    the table's state as a branch: `current`, `awaiting_generation`, `needs_resync`
    or `needs_action`.
  - **backfill:** a new or resumed generation (resuming at the scan, the marker or
    catch-up), the snapshot as a `done / total` fraction, the marker wait, catch-up,
    publication and the re-trigger. `total` is the planner's row estimate over
    `chunk_rows`, omitted when the table was never analyzed. The resume path
    describes keyed backfill.
- **Run logs:** with the deploy file's `[logs]` on, the same lines (from their fields, never
  their text) also go to `cdc_ops.run_logs` at the end of each run
  ([operations.md](operations.md#run-logs)). `build_flight.py --logs-days N` bakes it into a
  stub built by hand.
- `tests/test_explainer.py` lints the charts and checks the lines of real ingest,
  apply and backfill runs against them.

## Adding and removing tables

From the Dive, the table-membership Flight does this; see
[operations.md](operations.md#the-table-membership-flight).

`cdc-flight-tables` changes which tables a source captures. It runs outside a Flight,
with the Flights' environment (`CDC_SOURCE_ID`, the DSN secret, `MOTHERDUCK_TOKEN`,
and `CDC_TABLES` if your Flights set it):

```sh
uv run --env-file .env cdc-flight-tables add --table public.orders     # then backfill it
uv run --env-file .env cdc-flight-tables remove --table public.legacy  # a held table
uv run --env-file .env cdc-flight-tables remove --table public.x --force
```

- It never alters the publication. `add` refuses a table that isn't in it, and prints
  the `ALTER PUBLICATION … ADD TABLE` for the DBA.
- With `CDC_TABLES` unset, nothing else changes: apply and backfill read the
  registry, so an added table is applied once its backfill publishes, and a removed one
  drops out.
- If your Flights set `CDC_TABLES`, update it on every one of them. Until then a removed
  or former name is ignored and reported, and an added table is captured but neither
  applied nor backfilled. Apply reports it as `not_configured`, and its pin holds the
  log.
- See [Table membership](tables.md#table-membership) for holds, renames and drop/recreate.

## Pausing, retrying and quarantining a table

The same command acts on one mirror table. These actions touch only the mirror database,
so they need no DSN. `CDC_MIRROR_DATABASE` names the mirror if it isn't the default.

```sh
uv run --env-file .env cdc-flight-tables pause  --table public.orders [--expected-state live]
uv run --env-file .env cdc-flight-tables resume --table public.orders [--expected-state paused]
uv run --env-file .env cdc-flight-tables retry  --table public.orders --blocked-lsn 0/5A3B2C10
uv run --env-file .env cdc-flight-tables quarantine --table public.orders \
    --epoch 1 --confirm "QUARANTINE public.orders UNIT 1 0/5A3B2C10..0/5A3B4F88"
```

- **pause and resume:** `pause` moves a `live` table to `paused`, and apply skips it until
  `resume`. Ingest keeps logging, and the table's pin keeps the log.
  - A paused table is subject to retention expiry, like any stalled pin. After it expires,
    the table is `needs_resync`, so `resume` is refused: run a backfill.
- **retry:** returns a `needs_action` table to `live` after you've repaired the mirror or the
  data. Apply re-reads from its checkpoint, and a transaction that still fails is isolated
  again.
  - `--blocked-lsn` is the table's `blocked_commit_lsn`. For a hold without one, such as an
    update to a row missing from the mirror (insert the row, then retry), pass
    `--blocked-lsn none`.
- **quarantine:** a table held on a value the mirror rejected is held before one whole
  unit; quarantine skips that **whole unit** for the table's current generation.
  - The rows that unit touched may diverge until a resync. A backfill rebuilds the table
    from the source and ignores the quarantine.
  - It's refused for a schema block: repair the mirror and retry, or resync.
  - `--confirm` must equal the literal the dry run prints exactly,
    `QUARANTINE <schema.table> UNIT <epoch> <X/Y>..<X/Y>`, with the LSNs in uppercase hex.
    See [operations.md](operations.md#the-quarantine-flight).
  - Retry likewise replays the whole blocked unit.
- **Every action:**
  - It's idempotent: a repeat reports `already`.
  - `--dry-run` validates and reports with no lease and no write.
  - A stale expected value is refused.
  - Each action writes an audit row to the mirror's `_cdc.runs`. Quarantine also writes a
    `_cdc.quarantine` row.
  - Exit codes: 2 when refused, 3 when an apply run holds the table.

## Secret

Preflight, ingest and backfill read PostgreSQL, and so does the table-membership
Flight (its `--dsn-env`, the same secret by default). Apply never does and needs no
secret.

1. Create a Flights secret in the MotherDuck UI, for example `cdc_pg` with one key,
   `DSN`, holding a libpq connection string with `sslmode=require`. Its value is
   injected as `cdc_pg_DSN`. A prefilled link opens the form with the name and key
   filled in, never the value:
   `https://app.motherduck.com/org/<org slug>/settings/secrets?action=create&type=flights&name=cdc_pg&params=DSN`
   ([setup-manual.md](setup-manual.md#4-motherduck-secrets-stop) has the DSN's form).
2. Reference the secret from the Flights that read PostgreSQL (`flight_secret_names`).
3. Set config `CDC_DSN_ENV` to `cdc_pg_DSN`, the variable that holds the DSN.

Never put the DSN in config. Config is visible to everyone who can run the Flight.

### The two forms of the connection

The deploy file names a source's connection in one of two forms:

- **A whole DSN in the Flights secret:** `[postgres] secret` with `key = "DSN"` (the default). The
  secret's one key, `DSN`, holds a libpq connection string with the host, database, user and password.
- **Only the password in the Flights secret:** `[postgres] host`, `port` (default 5432), `database` and
  `user` in the deploy file, and `key = "PASSWORD"` (the default in this form). The secret's one key,
  `PASSWORD`, holds only the database role's password, and its prefilled link ends `&params=PASSWORD`.
  - The deploy bakes the host, port, database, user and `sslmode` into each PostgreSQL Flight's source
    code (`SOURCE_CONNECT`), and the Flight reads only the password from the Flights secret.
  - `sslmode` is `verify-full` with a CA certificate (`pg_ca` or `pg_ca_file`). Otherwise it's the deploy
    file's `sslmode` (`verify-full`, `verify-ca` or `require`), default `require`.
  - The optional read-only database role (`membership_secret`) takes its own `membership_user`, and its
    Flights secret holds only its password.
  - For MySQL, which isn't a supported source yet, the deploy file takes the same keys without `database`:
    `[mysql] host`, `port` (default 3306) and `user`.

In the password-only form, `CDC_DSN_ENV` must stay blank: a run that sets it is refused, so nobody who can
only run a Flight can point it at another variable. Switching a deployed source between the two forms is a
warning in the plan, and so is a new source in the password-only form: set the Flights secret's key first.
The plan names a changed host, port, database, user or `sslmode`, never their values.

## Deploy a source's Flights

`cdc-flight-deploy flights` creates or updates all of a source's Flights from one source
file, through MotherDuck's SQL functions (`MD_CREATE_FLIGHT`, `MD_UPDATE_FLIGHT`, …) with
the owner's token (`motherduck_token`). Run the release the file pins; it refuses any other:

```sh
uvx --env-file .env --from motherduck-cdc-flight==X.Y.Z cdc-flight-deploy flights ~/cdc/shop.toml   # the plan and its digest
uvx --env-file .env --from motherduck-cdc-flight==X.Y.Z cdc-flight-deploy flights ~/cdc/shop.toml --apply --expect <digest>
```

A commit pin needs a checkout of that commit and `scripts/deploy_flights.py`, which takes the
same flags (`git switch --detach <SHA>`, then `uv run --env-file .env python
scripts/deploy_flights.py ~/cdc/shop.toml`). The plan's first line says which code built it:
`release X.Y.Z (installed package)`, or the checkout's commit.

- **The source file** (TOML, [`deploy_flights.example.toml`](deploy_flights.example.toml)
  shows every key) names the organization, the source, the package commit, the CA and
  the Flights secrets. It holds names only; a value that looks like a credential is
  refused, and so is any line that looks like one, comments included, because each
  `--apply` saves a copy of the file in MotherDuck ([below](#the-deploy-file-in-motherduck)).
  Keep real files outside the repository: they name your organization.
- **`source_database_type`** (a top-level key) is the source's database type. `"postgres"` is
  the only type this release supports. Leave it out for PostgreSQL: an absent key means
  `postgres`, so existing files work unchanged. The type sets the file's connection section
  (`[postgres]` for PostgreSQL), and which Flights and alert rules the source has. A source's
  type never changes: once its Flights are deployed, a file naming another type is refused.
  To switch, deploy it under a new source id; delete-source removes the old one.
- **The plan** lists each Flight as `create`, `update: <fields>`, `unchanged`, `opted out`
  or `REFUSE: <why>`, a schedule change as `old -> new`, then `plan digest: <digest>` and
  one JSON line. Nothing changes without `--apply --expect <digest>`: the plan is computed
  again and its digest (each Flight's action, fields, id and desired content) must equal
  the approved one, so a plan that changed after approval (a new package, a Flight that
  appeared) changes nothing. The Flights are created in
  dependency order: apply before ingest (whose `CDC_APPLY_FLIGHT_ID` it is), backfill and
  compact before the action Flights (whose `OWNER` bakes their ids). The notifier's id, when
  a notifier is deployed (source `*` in `cdc_ops.flights`), goes into ingest's, apply's and
  backfill's config and the epoch Flight's `OWNER`, so deploy the notifier first. Then every Flight is
  read back: source, requirements, config, secrets, size, runtime, schedule, chart, owner,
  no grantees. A second run plans `unchanged` for all.
  When a Flight's source code changes, the plan names each baked setting this --apply changes
  with it (the package, run logs, CA certificate, SSH tunnel, dropped-column mode, owner
  settings), so a setting change can't pass as a package upgrade. Turning off a Flight's run
  logs or its SSH tunnel is a warning in the plan's digest: approving the plan approves it.
  The JSON line's steps list them as `changes` and `warnings`.
- **The deploy file's copy:** after a clean read-back, and before `cdc_ops.flights`, the
  `--apply` saves the deploy file in the table `cdc_deploy.deploy_files`
  ([below](#the-deploy-file-in-motherduck)).
- **`cdc_ops.flights`:** after a clean read-back, the source's rows there are replaced with
  each Flight's id, name, version and package, in one transaction, so the Dive and agents
  find the Flights by source and command ([operations.md](operations.md#tables)). The JSON
  line's `registry` says `written`, `skipped:no_database` (`cdc_ops` doesn't exist: create
  it, then plan and apply again; the script never creates it), `skipped:read_back_failed`,
  `skipped:deploy_file_failed` (the deploy file's copy couldn't be saved:
  [below](#the-deploy-file-in-motherduck)), or `failed:<exception type>` (then `result` is
  `registry_failed` and the exit code 1; the Flights themselves are deployed, so apply
  again). An all-`unchanged` apply writes it too.
- **Release levels:** after a clean read-back, each deployed Flight's release is recorded in
  the source's change log (`cdc_internal.<source>.releases`), as that Flight's own run would
  record it, so a feature gated on every Flight's release (such as dropped-column handling)
  activates with the deploy instead of waiting for each on-demand Flight to run. The JSON
  line's `releases` says `written`, `skipped:no_store` (the source has no change log yet:
  its first preflight creates it), `skipped:read_back_failed`, `skipped:deploy_file_failed`,
  `skipped:registry_failed` (an earlier step failed: apply again), or
  `failed:<exception type>` (then `result` is `releases_failed` and the exit code 1; apply
  again).
- **Refusals:** a token signed in to another organization than the file's `org`
  (checked with `md_user_info()` before anything else); a missing Flights secret (by
  name); a same-named Flight someone else owns; a Flight with grantees; a same-named
  Flight that isn't this source's package stub of that command (`--adopt` takes it over,
  but never another source's Flight or a stub of another command).
- **A deleted source** (delete-source's tombstone in `cdc_ops.deleted_sources`) is refused.
  `--reuse-deleted-source <id>` clears it, once the source's store has been recreated
  ([operations.md](operations.md#the-delete-source-flight)): the plan shows `clear
  deleted-source record for <id>`, in its digest too, and `--apply` clears it with the
  `cdc_ops.flights` write.
- **Never:** a grant, a run, a deleted Flight, or a change to another source's Flights or
  `cdc_ops.flights` rows.
  Updates send only the changed fields; the chart goes with every source change.
- **The ingest Flight's schedule** is `*/3 * * * *` unless `[ingest] schedule` sets another cron, from
  every 2 minutes to hourly. It's set only with `[ingest] enabled = true`. A slower schedule
  costs less, but data is staler and the source keeps more WAL between runs. A faster one
  costs more, and each ingest run also starts apply. An uneven cron is judged by its longest
  gap: alerting reports the ingest Flight absent only after five times that wait. Ingest is
  enabled after the approval in
  setup.md. A file with `enabled = false` refuses to clear a live
  schedule unless `--disable-ingest` is passed. Clearing sends `schedule_cron := ''`,
  which MotherDuck applies by disabling the schedule (`schedule_status` `DISABLED`; the
  cron stays): the script reads only an `ACTIVE` schedule as one. So a schedule someone
  disabled in the UI is turned on again by the next approved run whose file wants a cron;
  the plan shows it as `schedule none -> <cron>`.
- **The destructive Flights** (epoch, delete-source: the Dive's Danger zone) are created
  by default. `[destructive] enabled = false` leaves them out; existing ones are left
  alone, never deleted.
- **`[backfill] concurrency`** (1 to 4, default 2): how many tables the rebuild queue copies at
  once, baked into the backfill stub. It isn't a Flight config key.
- **`[apply] dropped_columns`** (`"retire"`, the default, or `"remove"`): the source's
  default for a column dropped at the source, baked into the apply and table-action stubs
  (only when `"remove"`, so a default stub is unchanged). It isn't a Flight config key, so
  nobody who can only run the Flight can change it. A table's own setting
  (`set-dropped-columns`) overrides it.
- **`[apply] type_widening`** (`"in_place"`, the default, or `"hold"`) and **`[apply] table_renames`**
  (`"follow"`, the default, or `"hold"`): the source's defaults for a type widening the replica table can
  take in place and for a table renamed within its schema ([tables.md](tables.md#source-ddl)), baked into the
  apply, table-action and table-membership stubs (only when `"hold"`, so a default stub is unchanged). Like
  `dropped_columns`, they aren't Flight config keys. A table's own setting (`set-schema-policy`) overrides them.
- **Rollback:** run it again with the previous `package` (it must still install: the release on PyPI, or the commit reachable and the token valid if there is one).

The defaults (`[flights.<command>]` overrides `name`, `schedule`, `instance`,
`max_runtime_sec`; names default to `cdc-<source>-<command>`):

| Flight | Schedule (UTC) | `max_runtime_sec` | Size |
|---|---|---|---|
| `preflight` | none | 600 | default |
| `ingest` | `[ingest] enabled` | 900 | F16 |
| `apply` | `*/10 * * * *` | 900 | F16 |
| `backfill` | none | 1800 | default |
| `compact` | `0 3 * * *` | 900 | default |
| `table-action` | none | 300 | default |
| `table-membership` | none | 300 | default |
| `quarantine` | none | 300 | default |
| `epoch` | none | 600 | default |
| `delete-source` | none | 600 | default |

F4 costs about a quarter as much per hour as F16 ([pricing](https://motherduck.com/docs/about-motherduck/billing/pricing/)). In a
rough test on a different setup ([performance.md](performance.md#rough-figures-f4-flights-with-a-pulse-duckling-2026-12-16)),
F4 at its 0.5 CPU quota kept up with about 2,100 tpmC of a TPC-C mix on `*/2` and `*/3`. Use F16 above that.

The PostgreSQL Flights (preflight, ingest, backfill, table-membership, epoch,
delete-source) get the `[postgres]` secret and the CA; every Flight gets the package
secret. With the optional two-role hardening ([operations.md](operations.md),
table-membership), `[postgres] membership_secret` (and `membership_key`, default `DSN`)
gives table-membership alone the read-only role's secret and bakes its variable into
`OWNER`. A run never re-points table-membership to another secret, with or without
`--adopt`: if its current secret isn't the one the file names, the plan refuses it, so
a hardened Flight is never moved back to the replication secret.

Config is each Flight's declared template with `CDC_SOURCE_ID`, `CDC_DSN_ENV`,
`CDC_PUBLICATION`/`CDC_HEARTBEAT`/`CDC_SLOT` when set, `CDC_HEARTBEAT_WRITER=external` when
`[postgres] heartbeat_writer = "external"` (a read replica (standby) as the source), and for preflight `CDC_TABLES` and
`CDC_CREATE_OBJECTS`; the action Flights take theirs in `OWNER` (`heartbeat_writer` likewise,
only when external). Apply's config also names the backfill and table-membership Flights
(`CDC_BACKFILL_FLIGHT_ID`, `CDC_MEMBERSHIP_FLIGHT_ID`).

### The deploy file in MotherDuck

Each `--apply` saves a copy of the deploy file in MotherDuck, so an agent with no disk of its
own can fetch it, edit it, plan and apply it.

- **Where:** the table `cdc_deploy.deploy_files`, in the MotherDuck database `cdc_deploy`.
  Only the Flights' owner reads it: never share the database `cdc_deploy`. It isn't the
  database `cdc_ops`, which is shared to the Dive's readers, because the deploy file names
  hosts, secret names and your comments. The deploy tool never creates the database:
  [setup-manual.md](setup-manual.md#7-the-flights), step 7, creates it once.
- **What:** the deploy file's exact text, comments and layout kept, as revision 1, 2, … of
  the source's deploy file. Each revision also keeps the CA certificate files the deploy file
  names (`pg_ca_file`, or the source database type's CA file), the approved plan digest it
  was applied with, the package, the deploy tool's release, and when and by whom it was
  applied. Every revision is kept until the
  source is deleted: the delete-source Flight removes them
  ([operations.md](operations.md#the-delete-source-flight)), so export the deploy file first
  if you want to keep it.
- **When:** after every Flight reads back cleanly, and before the `cdc_ops.flights` rows. An
  `--apply` whose deploy file and CA files are identical to the latest revision saves no new
  revision. The JSON line's `deploy_file` says `written:revision N`, `unchanged:revision N`,
  `skipped:no_database` (the database `cdc_deploy` doesn't exist: the `--apply` still
  deploys the Flights and writes `cdc_ops.flights`), `skipped:read_back_failed`, or
  `failed:<exception type>`. With `failed:<exception type>`, `result` is
  `deploy_file_failed`, the exit code is 1, and
  `cdc_ops.flights` isn't written (`registry` `skipped:deploy_file_failed`): the Flights are
  deployed, so apply again.
- **The plan compares** the deploy file with the latest saved revision, in one line before
  the digest. The line isn't in the digest, so it never changes one. The JSON line's
  `deploy_file_drift` says `first`, `same:revision N`, `differs:revision N`, `no_database` or
  `unreadable:<exception type>`.
  - Identical: the line says so, and that the `--apply` saves no new revision. If the ingest
    Flight's live schedule then differs from the file's, a second line says the schedule was
    changed outside the deploy file (for example in the MotherDuck UI) and that this
    `--apply` sets it back.
  - Different: the line counts the changed lines and names the revision the `--apply` saves,
    then a unified diff of the saved revision and the deploy file follows (in the plan only,
    not with `--apply`). A changed CA certificate file is named by its path.
- **Fetching it:** `cdc-flight-deploy file <source>` prints the latest saved revision of the
  source's deploy file, unchanged; `--revision N` prints an older one. `--out DIR` writes
  `DIR/<source>.toml` and its CA certificate files at their saved paths, so the deploy file
  plans as it did; it writes nothing into a folder that already has those files. It only
  reads: plan and apply the exported deploy file as any other. Rolling back is exporting
  an older revision, then planning and applying it; an older revision keeps its own
  `package`: if the installed deploy tool can't deploy that release
  ([upgrading.md](upgrading.md#what-a-deploy-command-can-deploy)), run that release's tool or set `package` first.

  ```sh
  uvx --env-file .env --from motherduck-cdc-flight==X.Y.Z cdc-flight-deploy file shop --out ~/cdc
  ```

## PostgreSQL TLS (verify-full)

`sslmode=require` encrypts but doesn't authenticate the server. A Flight built with
`--pg-ca` authenticates it:

```sh
uv run python scripts/build_flight.py ingest artifacts/ingest_flight.py --package <SHA> --pg-ca rds-global
```

Three names: `rds-global` (every RDS region's roots), `rds-us-east-1` (that region's
roots) and `supabase` (Supabase's root). For RDS and Aurora, use `rds-global`.

- **What it forces.** Every PostgreSQL connection the Flight opens (preflight, ingest
  including its replication stream, backfill, and the table-membership, epoch and
  delete-source Flights) uses `sslmode=verify-full` against the named CA bundle,
  `sslrootcert` set to that bundle, and `ssl_min_protocol_version=TLSv1.2`. These are
  explicit connection keywords, so the DSN, the secret, `PGSSLMODE`/`PGSSLROOTCERT` and a
  service file can't change or lower them. Apply, compaction, table-action and quarantine
  never connect to PostgreSQL; `--pg-ca` is refused for them.
- **Not config.** The CA is a literal in the stub (`PG_CA = 'rds-global'`), baked
  before the CLI imports. Config is untrusted (anyone who can run a Flight can pass
  overrides), so no config key or environment variable can set or clear it.
- **Fail closed.** An untrusted certificate, a host name that doesn't match it, or a
  server without TLS fails the connection, and the run fails. There's no retry with
  weaker settings and no switch to turn it off. A bad CA name fails the build; a CA whose
  bytes don't match their pinned sha256 fails the run before it connects.
- **No secret change.** A secret's `sslmode=require` is overridden in code. The DSN's host
  must be the name on the server certificate (the RDS endpoint), not an IP address.
- **Before pushing a stub,** check that it's baked: it carries `PG_CA = '<name>'` in plain
  text. Each run then logs
  `postgres tls=verify-full ca=<name>` (never the DSN)
  and records `tls_mode`, `tls_ca` and `tls_in_use` in its `cdc_ops` run row
  ([operations.md](operations.md#tables)).
- **Without `--pg-ca`,** a Flight connects as before: the DSN's `sslmode` (default
  `require`) and its own `sslrootcert`, if any.
- **A live check** of a host's certificate, from a laptop with this checkout:
  `uv run python scripts/check_pg_tls.py <ENV_VAR_NAME> [CA name or CA file path, default rds-global]` reads
  the DSN from that variable, connects with the baked CA (must pass, printing the TLS version), then with the host's
  IP address in place of its name (must fail the name check). It never prints the DSN.

**The CA bundles** are pinned by sha256 in `src/cdc_flight/sources/postgres/ca.py`:
- `rds-global` (`src/cdc_flight/sources/postgres/rds_global_ca.py`): Amazon RDS's global bundle, from
  `https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem`. It holds 114
  roots, 38 regions (including AWS's "Beta us-east-1" and "Preview us-east-2" CAs) in
  three families each: RSA2048 G1 (valid to 2061-2066), RSA4096 G1 and ECC384 G1 (to
  2121-2126). At about 175 KB, its module is imported only for that name.
- `rds-us-east-1` (inline in `src/cdc_flight/sources/postgres/ca.py`): the us-east-1 bundle, from
  `https://truststore.pki.rds.amazonaws.com/us-east-1/us-east-1-bundle.pem`. Its three
  roots are also in the global bundle.
- `supabase` (inline in `src/cdc_flight/sources/postgres/ca.py`): Supabase's self-signed root, `Supabase Root 2021 CA`
  (serial `6CBC4CA1DEB63F692D0A2024C67289C2D13D54F6`, valid to 2031-04-26), from the
  project dashboard's SSL configuration download (`prod-ca-2021.crt`). Two projects in
  different regions served the same file, byte for byte. **Not yet verified against a
  Supabase server's certificate chain:** no connection from a Flight has completed a
  handshake with it (Flights reach a Supabase project only through the paid IPv4 add-on;
  see [setup-manual.md](setup-manual.md#2-the-human-prepares-the-postgresql-server-stop)). Run
  `scripts/check_pg_tls.py <ENV_VAR_NAME> supabase` against the project before relying
  on it.

**Rotation.** A server certificate renewed under the same CA family needs no change. When AWS
adds roots (a new region or CA generation), they ship in a new package release; rebuild and
redeploy **every PostgreSQL Flight** of the source from it (preflight, ingest, backfill,
table-membership, epoch, delete-source), under the usual update and rollback rules
([Updating and rolling back a Flight](#updating-and-rolling-back-a-flight)). A run whose CA
bytes don't match their pin fails before it connects. Supabase's root expires 2031-04-26; a replacement root
ships the same way, in a new package release.

**Choosing the RDS CA.** RDS gives new instances `rds-ca-rsa2048-g1` by default. Prefer
`rds-ca-rsa4096-g1` or `rds-ca-ecc384-g1` (RSA 4096 or ECC P-384 keys, SHA-384 signatures): the
`rds-global` bundle already holds those roots, so the Flights need no change. Set it in the
instance's settings (`--ca-certificate-identifier`); whether that restarts the instance depends
on the engine version (its `SupportsCertificateRotationWithoutRestart` flag). Choose
`rds-ca-ecc384-g1` only if the instance's `ssl_ciphers` isn't limited to RSA suites and every
client of the database accepts an ECDSA certificate. Neither CA is available in every region (AWS lists the exceptions). A stronger CA
strengthens how the server proves who it is; it doesn't change how the session key is agreed
(below).

**Key exchange (post-quantum).** The server chooses how the TLS session key is agreed, from the
groups the client offers. The Flights' client (libpq with OpenSSL 3.5) offers the hybrid
post-quantum group `X25519MLKEM768` first, and also the classic ones. What gets used depends on the
server:
- **RDS for PostgreSQL 18:** the `ssl_groups` parameter is modifiable (dynamic, no reboot), and its
  allowed values include `X25519MLKEM768`. Put it first in a custom parameter group, for example
  `X25519MLKEM768:X25519:prime256v1`, so other clients keep a classic fallback. ML-KEM needs
  TLS 1.3, which is the default maximum on RDS for PostgreSQL 16 and later; to require it, set
  `ssl_min_protocol_version = TLSv1.3`.
- **RDS for PostgreSQL 13 to 17:** the setting is `ssl_ecdh_curve`, `prime256v1` by default, and
  AWS documents no post-quantum option. Sessions use ECDH P-256.
- **Self-managed PostgreSQL 18** built with OpenSSL 3.5 or later: set `ssl_groups`, for example
  `X25519MLKEM768:X25519:prime256v1`, and reload.
- **Older self-managed versions** take one curve in `ssl_ecdh_curve`, which can't name a
  post-quantum group.

This matters for traffic recorded now and decrypted later, should large quantum computers arrive.
The certificate chain and its signatures aren't post-quantum either way; they need to hold only at
connection time.

- **Other providers:** the RDS bundles and Supabase's root ship by name. Any other provider
  (Cloud SQL, Azure, a private CA, a self-managed server) uses its own CA file (below). The
  alternative, the system trust store (`sslrootcert=system`), would trust any public CA for a
  name, so it isn't offered.

### A CA file (`--pg-ca-file`)

`--pg-ca-file <path>` (a deploy file's `pg_ca_file = "<path>"`, relative to the deploy file)
bakes your provider's CA certificates into the PostgreSQL Flights in place of a named CA. It
can't be combined with `--pg-ca` or `pg_ca`. Everything above applies: `verify-full`, the same
keywords, fail closed.

- **What the file may hold:** PEM `CERTIFICATE` blocks only, 1 to 16, at most 64 KB. Every one
  must be a CA certificate, and one must be a self-signed root: the root that signs the
  server's chain, with intermediates beside it if you like. A file of intermediates alone is
  refused, because PostgreSQL's client can't anchor a chain on one. A private key or any other
  PEM block refuses the file, as does a certificate that has expired or isn't valid yet. A
  certificate expiring within 90 days builds with a warning. Messages name a certificate by
  its position in the file, never its contents.
- **It's public material,** never a key. The deploy file names only its path.
- **Normalized and pinned.** Each certificate is re-encoded, so line endings don't matter, and
  exact duplicates are dropped. The stub carries the result as `PG_CA_PEM` and its sha256 as
  `PG_CA_SHA256`, and the Flight checks one against the other before it connects. Both sit in
  the same stub, so that check catches corruption, not tampering: the trust anchor is the
  reviewed deploy plan. The plan shows
  `pg_ca_file: file:<12 hex>, <n> certificates, earliest expiry <date>, sha256 <64 hex>`
  and its digest covers the stub. Compare that sha256 with the stub's `PG_CA_SHA256`, not
  with a sha256 of your own file (normalizing can change the bytes). A CA file changed
  between the plan and `--apply` changes the digest, so the apply is refused.
- **What runs report:** the run log line and run rows say `ca=file:<12 hex>`, never a path
  or a certificate's name.
- **Rotation:** a new root means a rebuild and redeploy of every PostgreSQL Flight. Add the
  new root next to the old one and deploy; once the server has switched, remove the old one
  and deploy again. A root that isn't valid yet is refused, so it can't be staged ahead of
  its start date. Once a certificate in the file has expired, every deploy plan for the
  source is refused until the file is updated.

## SSH tunnel

A source whose database has no public endpoint connects through an SSH bastion host
([setup-manual.md](setup-manual.md#bastion-host-private-databases) has the bastion's configuration). The deploy
file's `[ssh]` section:

- `host`, `port` (default 22) and `user`: the bastion and the tunnel's user.
- `host_key`: the bastion's public host key, pinned, as one known_hosts-style line
  (`ssh-ed25519`, `ecdsa-sha2-nistp256/384/521` or `ssh-rsa`, then the base64). Only that key
  type is negotiated, and a different key is refused before the Flight authenticates.
- `secret`: the Flights secret holding `SSH_PRIVATE_KEY`, the base64 of an unencrypted OpenSSH
  private key file on one line. It's attached to the PostgreSQL Flights only.

The settings are baked into the PostgreSQL Flights' sources, like `pg_ca`. A run's config can't
change them; changing them takes a redeploy. Those Flights install
`motherduck-cdc-flight[ssh]`, which adds pinned paramiko and cryptography. The DSN keeps the
database's own host name, which the bastion resolves, and TLS runs end to end: with `pg_ca`,
`verify-full` checks the database's name. An RDS or Supabase database behind a tunnel must set `pg_ca`
(or `pg_ca_file`).

The errors name the step that failed: the bastion unreachable on its port, a host key that
doesn't match `host_key` (both fingerprints shown), the key rejected, forwarding to the database
refused, a key that's passphrase-protected or unreadable, the tunnel closing during a run, a DSN
with more than one host, an RDS host without a CA option, and an install without the ssh extra.

## Config

Every key is declared on the Flight with a `""` default, which means "use the
built-in default". A run can override only declared keys, so declaring them all
lets an operator override any knob for one run. Fill in at least:

| Key | Value |
| --- | --- |
| `CDC_SOURCE_ID` | the source id, lowercase letters, digits and `_` |
| `CDC_TABLES` | JSON list of `"schema.table"`, for the first preflight. Optional afterwards (see below) |
| `CDC_DSN_ENV` | the secret variable, such as `cdc_pg_DSN` (not on apply) |
| `CDC_APPLY_FLIGHT_ID` | the apply Flight's id (ingest only) |
| `CDC_NOTIFY_FLIGHT_ID` | the notifier Flight's id (ingest, apply and backfill; empty for none): started at once on a transition ([alerting.md](alerting.md#immediate-kicks)) |

The other keys are optional:

- Shared: `CDC_DATABASE` (default `cdc_internal`), `CDC_MIRROR_DATABASE` (default
  `<source>_mirror`), `CDC_EPOCH` (unset follows the registered epoch; when set, it must match it), `CDC_RUNTIME_SECONDS` (default 540),
  `CDC_HEARTBEAT`, `CDC_SLOT`, `CDC_PUBLICATION`.
- PostgreSQL commands: `CDC_HEARTBEAT_WRITER` (`self`, the default, writes the heartbeat on
  a primary; `external` captures from a read replica whose primary runs the DBA's
  heartbeat job; see [read-replica.md](read-replica.md). Backfill (keyed and append), start-snapshot,
  resync and epoch run from the read replica: each generation records the source's mode, and
  finality is the first change-log unit past the read replica's replay position. A keyed scan
  retries a recovery conflict up to 3 times per run, halving the chunk; an append snapshot
  fails on one (use the "Resync" action). Epoch's skip
  clamps to the replay position) and `CDC_SLOT_WAIT_SECONDS` (default 90: how long
  preflight (and an append snapshot's or epoch's slot) waits for a read replica slot's creation
  before reporting `waiting_for_primary`
  with exit code 3, so the run shows FAILED until the primary's heartbeat job runs (or the
  DBA runs `pg_log_standby_snapshot()` with no transaction open there); nothing is
  registered and retrying is safe). The mode is recorded at registration; changing it is refused.
  `CDC_HEARTBEAT_INTERVAL_SECONDS` (default 60) declares the DBA job's interval, for the
  diagnostics' freshness display only. See [read-replica.md](read-replica.md).
- Ingest: `CDC_CHAIN_APPLY` (`0` disables chaining).
- Preflight: `CDC_CREATE_OBJECTS`, blank (or `0`), `1` or `report`; any other value is refused before any connection.
  `1` creates the slot, publication and heartbeat. `report` runs every check and creates nothing: no slot,
  publication or heartbeat, and no MotherDuck store or `cdc_ops` row. It prints one JSON line to the run's own
  log: public items (`version`, `encoding`, `wal_level`, `wal_cap`, `slots`, `senders`, `slot_leftover`, `tables`,
  `rehearsal`,
  each a setting or a count, never a name) and a full report for the owner (each table's key, identity, TOAST
  columns and row-level security, and the address the server sees the Flight connect from). It's for a source
  being set up. `slot_leftover` fails while the source's slot already exists (an earlier
  setup's): preflight would adopt it without recording that it created it. On a read replica
  (`CDC_HEARTBEAT_WRITER=external`) the items are read on the replica, which needs PostgreSQL 16 or later, and
  add `replica` (the host is a standby), `feedback` (`hot_standby_feedback`), `endpoint` (the replica
  instance's own endpoint), `upstream_slot` (`primary_slot_name`, a warning) and `heartbeat` (the primary's
  heartbeat job's row arrives on the replica, younger than three heartbeat intervals; a row too old, in
  the future or unreadable is read again one interval plus 15 seconds later, and passes if it changed).
  The rehearsal there skips creating the slot.
- Backfill: covered in the backfill section below.

Every value is validated as untrusted input. A bad value exits with a message naming
the key.

**`CDC_TABLES` is optional once the source is registered.** The registry (see
[Table membership](tables.md#table-membership)) is the table set:
- **Unset (or `""`):** apply covers every registered table, in name order, except
  removed and unmanaged ones. Backfill accepts any registered table. Ingest captures the
  registry, as it always does.
- **Set:** a non-empty list, the same on every Flight. It restricts apply and backfill to
  its tables, and ingest checks it against the registry: an unknown name is refused, and
  a removed or omitted one is reported. Apply reports a registered table the list leaves
  out as `not_configured`.
- **An explicit `[]` is refused**, so a list emptied by mistake never means "every
  table".
- **The first preflight needs `CDC_TABLES`,** because it creates the publication from
  it.

## The Flights

| Flight | Schedule | `max_runtime_sec` | Secret |
| --- | --- | --- | --- |
| preflight | none (on demand, once per source) | 600 | yes |
| ingest | `*/3 * * * *` | 900 | yes |
| apply | `*/10 * * * *` (the safety cron) | 900 | no |
| backfill | none (on demand, then self-chained; with the rebuild queue, apply starts it too) | 1800 | yes |
| compact | `0 3 * * *` | 900 | no |

Cron is UTC, five fields. Runs may overlap, because leases make a second run exit
`busy`.

**Size: create ingest and apply as F16.** Every throughput figure in
[performance.md](performance.md) was measured on F16 (2 vCPU by quota), and ingest is CPU-bound
there. Smaller sizes weren't measured. At F4 (0.5 vCPU), ingest is expected to fall well below
the published ceilings. This is a recommendation, not a measured number. The size of
preflight, backfill and compact wasn't studied.

Keep `RUN` on these Flights with their owner, and grant it on none of them. Anyone who
can run a Flight can override its config, including its databases and tables. The
action Flights have no RUN grants either: actions are owner-only, and the Dive is
read-only for everyone else ([operations.md](operations.md#action-flights)). Compact declares
`CDC_SOURCE_ID`, `CDC_DATABASE`, `CDC_RUNTIME_SECONDS`, `CDC_MIRROR_DATABASE` and its
expiry settings (`CDC_COMPACT_EXPIRE`, default `report`; `CDC_MAX_RETAINED_LAG_HOURS`,
default 168; `CDC_LOG_STORAGE_BUDGET_GB`, default off), and reads no PostgreSQL; see
[retention.md](retention.md).

Set `max_runtime_sec` well above `CDC_RUNTIME_SECONDS`. Ingest needs room for its
60-second destination grace. Backfill needs room for a chunk started just before the
deadline (bounded by 600 seconds), the marker wait and the re-trigger delay. A run
killed by the timeout shows as FAILED and leaves its lease to expire (900 seconds).

## Chaining

A Flight starts another with `MD_RUN_FLIGHT`. The call is asynchronous, and the run
uses the target owner's token and secrets. One user should own all four Flights.
If ingest and apply have different owners, the apply owner must grant RUN to the
ingest owner. The Flights' access token must not be a read-scaling token, which
cannot run Flights.

### Ingest to apply

After an ingest run whose status is `drained`, `capped` or `needs_action` and whose
durable checkpoint advanced, ingest starts the apply Flight. It never chains after
`busy` or a failed run. The trigger is best effort: if it fails, ingest logs the
error type and still succeeds, and the apply safety cron catches up.

The heartbeat marker advances the checkpoint on every ingest run, even on an idle
source, so an idle source runs apply after every ingest run (every 3 minutes on the
default schedule). Each apply run on an
idle log does no batch work, but it is a billed run. To trade freshness for cost,
set `CDC_CHAIN_APPLY=0` and rely on the apply cron alone.

**Do not grant RUN on the ingest Flight.** A run override can change
`CDC_APPLY_FLIGHT_ID`, and the trigger runs with the owner's token. Ingest is
meant to run from its cron only.

**RUN on the backfill Flight is full operator authority** over every source the
owner's token can reach. Every declared key is overridable, including
`CDC_SOURCE_ID`, `CDC_DATABASE` and `CDC_MIRROR_DATABASE`, and the run can create a
mirror database. Don't grant it: the owner operates through the action Flights,
which resolve their inputs from registered objects instead. `CDC_DSN_ENV` may only name a
variable ending in `_DSN`, never a `MOTHERDUCK_` one, so an override cannot make a
run echo another variable such as the MotherDuck token.

### Backfill re-triggers itself

A source uses the [rebuild queue](operations.md#the-rebuild-queue) once its backfill and apply
Flights both run a release that has it. Without the queue, starting a backfill is an operator
action: run the backfill Flight with `CDC_BACKFILL_TABLE=<schema.table>`. With it, the actions,
adding a table and the "Setup" Flight store rebuilds and start a run, apply starts one when a
rebuild is waiting, and a run given `CDC_BACKFILL_TABLE` queues that table first and copies it
only when its turn comes. How a run continues one table's copy is the same either way. Each run advances the generation until its
deadline. Then, while the status is `snapshotting`, `catching_up`,
`waiting_for_marker`, `waiting_for_ingest`, `busy_publish`, or (a read replica source)
`waiting_for_replay`, `waiting_past_replay` or `waiting_for_primary`, the run starts the same Flight again (its
own `MOTHERDUCK_FLIGHT_ID`, never a config value).

- Without the queue, every re-triggered run passes `CDC_BACKFILL_START=0`; with it, the run
  passes `CDC_BACKFILL_REQUEST` and `CDC_BACKFILL_CLAIM`, which hand its rebuild on. It only resumes the active
  generation, so a retry never starts a second one. The exception is a resync that
  can't start yet because the "Ingest" Flight hasn't passed a source key change (after a
  catalog hold, say) or caught up with a change to the table's excluded columns: it
  returns `waiting_for_ingest` with no generation, and its re-triggered run starts again.
- The chain stops on `published`, `failed` (exit 2), `idle`, or `busy`. `busy`
  means another run or an unexpired lease holds the generation, and that run's
  chain continues. With the queue, a run that is done with one table starts another run if a
  rebuild is waiting and the queue can run another.
- The waiting statuses sleep `CDC_BACKFILL_RETRIGGER_DELAY_SECONDS` (default 30)
  before re-triggering, so the chain doesn't outrun the ingest cron.
- The operator's one-off overrides, such as `CDC_BACKFILL_CHUNK_ROWS` or
  `CDC_RUNTIME_SECONDS`, carry into every re-triggered run.
- A stale chain from an abandoned generation can resume a newly started generation
  of the same table. That is harmless: one chain gets `busy` and stops.

**No-progress bounds.** The generation moves when its status, chunks, rows or
marker change. `catching_up` always counts as moving. Two bounds stop the chain:

- `CDC_BACKFILL_MAX_STALLED_RUNS` (default 10): runs in a row where neither the
  generation nor the ingest checkpoint moved. This usually means ingest is down.
- `CDC_BACKFILL_MAX_WAITING_RUNS` (default 60, about 1.5 to 2 hours at the default
  delay): runs in a row where the generation didn't move, even though ingest did.
  This means the generation is stuck on something else, such as a long-held apply
  lease or this table's key check not advancing.

When a bound is hit, the run prints `{"status": "stalled", "bound": ...}` with a
detail line and exits 3, so the run shows FAILED. A failed re-trigger also exits
3, with `"status": "retrigger_failed"`. With the queue, both instead leave the rebuild
waiting to retry, and the run exits 0. The generation keeps its state in all
cases. Each re-trigger logs the new run's id and run number. The id joins to
`query_history.user_agent` as `md-flights(<flight_id>,run_id=...)`.

**Recovery.** Fix the cause, usually a stopped ingest. With the queue there's nothing to rerun:
a waiting rebuild retries after a back-off, a lost run is replaced after its 15-minute claim
runs out, and a blocked rebuild is queued again when you ask for it again. Without it, rerun the backfill
Flight with `CDC_BACKFILL_TABLE=<table>` and `CDC_BACKFILL_START=0`; it carries `CDC_BACKFILL_TYPES` (the
"Resync" action's text-types request) like every other declared key, though a resume-only run never reads it. A
first start that's refused fails the run, which doesn't re-trigger: repeat the action with `CDC_TYPES=text`. If the
previous run was killed, the rerun reports `busy` until its lease expires.

Backfill knobs: `CDC_BACKFILL_RETRIGGER` (`0` disables the chain),
`CDC_BACKFILL_MAX_STALLED_RUNS` (1..100), `CDC_BACKFILL_MAX_WAITING_RUNS`
(1..1000), `CDC_BACKFILL_RETRIGGER_DELAY_SECONDS` (0..600),
`CDC_BACKFILL_CHUNK_ROWS`, and `CDC_BACKFILL_ABANDON=1` to abandon the active
generation (with the queue, it cancels the table's rebuild). `CDC_BACKFILL_WORKER=1` starts a
run that takes the queue's next rebuild. `CDC_BACKFILL_STALLED_RUNS`, `CDC_BACKFILL_WAITING_RUNS` and
`CDC_BACKFILL_LAST_PROGRESS`, `CDC_BACKFILL_REQUEST` and `CDC_BACKFILL_CLAIM` are chain state,
set by the loop.

**Lanes** (sources without the rebuild queue, and a "Setup" Flight not yet upgraded).
`CDC_BACKFILL_QUEUE` is a comma-separated list of `schema.table` names to backfill after this
one, at most 64 KB in all; "" (the default) means none. The Setup Flight's `start` splits a new source's tables into
two lanes and starts each lane's first table with the rest as its queue, so at most two backfills run at
once; its dry run refuses a table set whose lane wouldn't fit. When a table's chain ends in any way (published, failed, refused, busy, stalled or waiting), its last
run starts the queue's next table as a new backfill and passes on the rest. If that start fails, the run
exits 3 with `"status": "handoff_failed"`, naming its table and the next one; its own table's result
stands. A re-trigger of the same table
carries the queue unchanged. The handoff skips names that aren't this source's managed tables, and tables that
already have a backfill generation. A run stopped for the whole source (deleted or being deleted, another
store, a lost fence, refused config) ends its lane. A run killed at its max runtime hands off nothing, and the
Setup Flight's `status` then names the lane's next table. A queue passed to a manual run starts one more lane,
the same as starting that backfill by hand.

Once a source uses the rebuild queue, there are no lanes. An upgraded Setup Flight's `start` stores one rebuild
request per table and starts one backfill run; two tables copy at a time unless `[backfill] concurrency` in the
deploy file says otherwise (1 to 4), and one insert-only table at a time. A run given `CDC_BACKFILL_QUEUE` (from an
older release's chain) stores those names as rebuild requests and hands nothing on. A table it was asked to copy before, or that has a copy
already, is left alone. `status` then shows each table: waiting, copying, copied, failed with why, or cancelled.

## Updating and rolling back a Flight

Each run creates any tables or columns its code needs. Columns are only ever added, so a
store a newer Flight has run on gains them for good.
- **A Flight can be rolled back only to code that knows every column the store now has.**
  Below that, recover by rolling forward to a fixed build, not back.
  - Ingest from before the `log_partitions.bytes` column can't append to a store that has
    it.
- **Every `INSERT` names its columns,** and `tests/test_insert_columns.py` enforces it for
  every module a Flight command imports. That keeps an older Flight that's still deployed working when
  a newer one adds a column.
- **Update all of a source's Flights from one commit.** Save each one's current source and
  config first. `MD_GET_FLIGHT_VERSION(flight_id, version_number)` returns a version's
  `source_code`, `config`, `requirements_txt`, `metadata` and `flight_secret_names`.
- **The keyless-capture guard has to be deployed before append mode.** Every keyed path
  refuses a table registered for keyless (append) capture (`tables.capture_mode`), and a
  table meant to be applied that has no key: apply reports it `needs_action` and writes
  nothing, and start-from-log, backfill, the table actions and add-table refuse it.
  Unmanaged keyless publication members behave as before.
  - The apply, backfill, table-action, table-membership and quarantine Flights each
    record, on every run, the guard their code carries (`releases` in the source schema).
    The release that adds append mode refuses it until all five are recorded at or past
    the guard. `deploy_flights.py --apply` records each Flight it deploys, so a full deploy
    satisfies it at once; a Flight updated some other way records it on its next run.
  - A rollback to a build from before the guard can't be detected. Don't roll a Flight
    back past the guard once append tables exist.
  - An ingest or preflight from before the guard holds an append table `no_key`. As for
    any validation hold, clearing it forces a resync of that table.

## Limits

- On the Lite plan with limits, only one run executes at a time, and the calling
  run is still running when it triggers. Chaining doesn't work there; the crons
  carry ingest and apply, and backfill must be rerun by hand.
- If MotherDuck rejects a chaining call (`MD_RUN_FLIGHT`), ingest logs `trigger_failed` and
  relies on the apply cron, and backfill exits 3 (with the rebuild queue, the rebuild waits
  instead, and apply starts a run).
- Scheduled ingest and apply have been exercised on F16. See the
  [performance guide](performance.md) for measured conditions.
- Not yet exercised on deployed Flights: the Lite plan.

Sources: [MD_RUN_FLIGHT](https://motherduck.com/docs/sql-reference/motherduck-sql-reference/flights/md-run-flight/),
[GRANT RUN ON FLIGHT](https://motherduck.com/docs/sql-reference/motherduck-sql-reference/flights/grant-run-on-flight),
[Flights concepts](https://motherduck.com/docs/concepts/compute/flights/).

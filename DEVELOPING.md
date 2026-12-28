# Developing

High-level guidance for changing or extending this repository. The customer documentation is in
[docs/](docs/); the contracts the code relies on are in [dev-docs/](dev-docs/); the open work is in
[STATUS.md](STATUS.md). Coding agents also follow [AGENTS.md](AGENTS.md).

## What this is

PostgreSQL logical replication into MotherDuck, run as MotherDuck Flights. Ingest streams `pgoutput` from a
replication slot into a durable change log (`cdc_internal`), in whole units of complete transactions. Apply
folds the log into typed mirror tables (`<source>_mirror`), and backfill builds each table's mirror as a
generation from a snapshot, caught up from the log. Compaction drops sealed log days nothing needs. Every
Flight writes its status to `cdc_ops`, and the operations Dive reads it. The architecture and the four
correctness protocols are in [dev-docs/design.md](dev-docs/design.md).

## Repository layout

- `src/cdc_flight/`: the package every Flight installs (module map below).
- `src/cdc_flight/deploy/`: the deploy tools (building and deploying Flights, the Dive and the
  notifier, and the Flight Explainer charts), shipped as the `cdc-flight-deploy` command. `origin.py`
  decides between a checkout (any merged commit or tag) and an installed release (that release, and the older ones `support.py` lists).
  `manifest.py`, `manifests/` and `support.py` record what each release needs from a deploy tool
  ([dev-docs/releases.md](dev-docs/releases.md)).
  `installation_file.py` (the installation descriptor), `installation_identity.py` (is this the
  connection it describes?) and `installation_doctor.py` (`cdc-flight-doctor --installation`, and
  that command's entry point): [installation.md](dev-docs/installation.md).
- `scripts/`: the deploy tools' checkout form (`build_flight.py`, `deploy_flights.py`,
  `deploy_dive.py`, `deploy_notifier.py`: shims over `cdc_flight.deploy`), `dive_preview.py`, package
  checks and performance tools (`scripts/perf/`).
- `flights/`: the Flights' authority and budget registries, chart, and on-demand benchmarks.
- `dive/`: the operations Dive (React), its tests and third-party notices.
- `tests/`: the suite; `tests/reference/` holds frozen reference copies used as oracles.
- `docs/`: customer documentation. `dev-docs/`: developer contracts and guidance.

## Source adapters (0.4.0)

The package has a source-neutral core and a PostgreSQL adapter. Backfill, ingest, preflight,
delete-source, table-membership and `cdc-flight-tables` call the source through the adapter, which
the command's cli entry (or the tables tool's `main`) builds from the source kind.
The other commands still call PostgreSQL capability modules directly, until each moves. The
conformance suite exercises the shared interface on every adapter. The nullable source-kind
column extends store metadata while preserving the PostgreSQL format-2 and format-3 encodings.
See the [adapter contract](dev-docs/sources.md).
The SQL-text recorder (`tests/test_sql_text.py`) pins the generated statements for changes
intended to preserve behavior.

## Frozen protocols

The format-2 encoding, received-wire digests, chunk boundaries and unit rules
([dev-docs/log-format.md](dev-docs/log-format.md)) and the fold rules
([dev-docs/apply.md](dev-docs/apply.md)) are versioned persisted protocols. Stored frames are read back by
both folds, and the differential tests hold the two folds equal; the format-2 golden freezes the encoding.

- Never edit a binding or a checkpoint to make a change fit.
- A protocol change needs an approved version and cutover plan, plus golden and recovery evidence.
- The folds in `src/cdc_flight/core/apply/mirror.py` and `src/cdc_flight/core/apply/sql_fold.py` change together.
- The frozen text itself is pinned: `tests/test_docs.py` holds the sha256 of each
  `<!-- frozen:... -->` region, so a change to it is a reviewed change to the pin.

## Invariants that bite

- A fence must change the value it guards; DuckDB can report an affected row for an unchanged-value
  UPDATE without a conflicting write ([dev-docs/invariants.md](dev-docs/invariants.md)).
- Each `cdc_ops` status table has one writer, except `backfill_requests` (a copy of the rebuild
  queue, written by whatever changes the queue); `audit` and `run_logs` take rows from several
  Flights. A status write is best effort: it never fails a run
  ([docs/operations.md](docs/operations.md)).
- Every INSERT names its columns (`tests/test_insert_columns.py`).
- Ingest can't be rolled back to a version from before the compaction tables once newer code has run on a store
  ([docs/upgrading.md](docs/upgrading.md)).

## Tests and CI

```sh
uv sync --dev
uv run pytest -q                       # local checks; the 44 remote cases skip

docker compose up -d --wait           # isolated Postgres 16, localhost:55432
export CDC_TEST_PG_DSN='host=127.0.0.1 port=55432 dbname=cdc_phase0 user=postgres password=phase0-local-only'
python3 scripts/md_suite.py artifacts/md-suite.log
```

For a local pytest run on an idle machine, use eight workers by default
(`uv run pytest -q -n 8`). Use fewer workers when the machine is shared or under load.

The full routine suite runs exactly 44 MotherDuck cases on four workers and, at the
same time, the local/PostgreSQL phase on six workers with MotherDuck disabled. That phase keeps
the nightly tests and excludes opt-in benchmarks. It runs without the PR shard or partial
selection. The suite has a hard ten-minute run budget: soft stop at nine
minutes, forced stop at 9m50s, failure by ten minutes. Setup and teardown count;
any external admission queue is outside the run. Preinstall dependencies with
`uv sync --dev`. A timeout, missing mandatory case or skipped mandatory remote
case fails the run. There is no `--full` tier or environment switch that restores
the old remote matrix. The testing policy, the fixed allowlist, diagnostic selection, coverage
tradeoffs and the cleanup journal are in [dev-docs/testing.md](dev-docs/testing.md); which tests prove
which claims is in [dev-docs/test-map.md](dev-docs/test-map.md).

MotherDuck tests load `MOTHERDUCK_TOKEN` or `motherduck_token` from the environment
or the repo's ignored `.env`. They fail without a token instead of invoking browser
authentication. Never commit `.env`. Credentials are never printed by the harness.

The tests create uniquely named `cdc_p0_*` databases in the token's MotherDuck
account, and uniquely named schemas, publications and slots in the supplied
Postgres database. They remove their own resources in fixture teardown. Use a
**disposable Postgres database** with a role that can create publications and slots.
An abruptly killed process may leave resources requiring cleanup; inspect ownership
before deleting them. The local Compose password is only a test fixture credential.

The same suite runs on PostgreSQL 13 and 18. Those servers are behind the `matrix` compose
profile on ports 55413 and 55418; see [the version matrix](dev-docs/test-map.md#postgresql-version-matrix).
The ordinary PR gate runs the regular local tier in six PG16 shards. PG13 and PG18 run
either compatibility jobs or their full PR shard sets. Eligible docs and Dive presentation
PRs run only the PG16 protocol floor and the docs and query readers, alongside compatibility
and specialist jobs. The `full-matrix` label selects the full PR matrix. Targeted PRs also run
the nightly tier. Pushes to `main` and release builds run the full matrix on all three majors.
See [CI](dev-docs/testing.md#ci-github-actions) for the required gate, path selection and
specialist jobs.

```sh
docker compose --profile matrix up -d --wait postgres13 postgres18
export CDC_TEST_PG_DSN='host=127.0.0.1 port=55413 dbname=cdc_phase0 user=postgres password=phase0-local-only'
CDC_TEST_PG_MAJOR=13 uv run pytest -q -rs -k 'not benchmark'   # 55418 for 18
```

Lint, and the opt-in client-side benchmark (a smoke measurement, **not a Flight performance
result**; `CDC_BENCHMARK_ROWS=100000` for the longer run):

```sh
uv run ruff check src tests
uv run ruff format --check src tests
CDC_BENCHMARK=1 uv run pytest tests/test_benchmark.py -q -s
docker compose --profile matrix down  # only this project's test containers
```

## Safety

`cdc_ops` is attached from MotherDuck only when the Flight's own store is a MotherDuck
database and a token is set: without a token, DuckDB would open a browser login. A
local store without `cdc_ops` attached skips the write.

## Authority and budgets

`flights/authority.json` and `flights/budgets.json` record what each Flight may do and every bound it runs
under; `tests/test_authority.py` checks both against the code. Update them in the same PR as the code
([dev-docs/authority.md](dev-docs/authority.md)).

## Building and deploying Flights

Every Flight is a package stub pinned to a merged commit: `scripts/build_flight.py <command> <output>
--package <SHA>`, then `scripts/deploy_flights.py` (plan, then apply). The customer steps are in
[docs/flights.md](docs/flights.md).

Chaining calls `SELECT run_id, run_number FROM MD_RUN_FLIGHT(flight_id := ?::UUID, config := map(?, ?))`
on the run's `attach_mode=single` connection, with every value bound as a parameter. That form was
verified end to end on MotherDuck (an ingest run triggering an apply run whose effective config equalled
the stored config).

## Release and rollback

Bump `pyproject.toml`'s version on each release merge; the stub's `EXPECTED_VERSION` is read from the
pinned commit. Rollback is deploying the previous merged commit. It works only while that commit still
installs: the commit is reachable (and a private copy's token is valid), so `main` stays protected against
force-pushes and history rewrites.

## Releasing

A release publishes the package to PyPI from a tag, through `.github/workflows/release.yml`.
It uses PyPI's trusted publishing (OIDC), so no token is stored anywhere.

1. **Bump and note.** In a PR: set `pyproject.toml`'s `version` (X.Y.Z) and add its section to
   [CHANGELOG.md](CHANGELOG.md). Merge it. A release candidate is `X.Y.ZrcN`, spelled exactly
   so (PEP 440's canonical form, as in `0.3.0rc1`, never `0.3.0-rc1` or `0.3.0RC1`): the
   workflow compares the tag with this string, and the deploy tools accept only that form.
   In the same PR, write the release's manifest with
   `.venv/bin/python scripts/release_manifest.py write X.Y.Z`, add its hash to `FROZEN` in
   `tests/test_release_manifest.py`, and add it to the tier table in
   `src/cdc_flight/deploy/support.py` ([dev-docs/releases.md](dev-docs/releases.md)), keeping the
   owners' table in `docs/upgrading.md` in step with it.
2. **Tag the merge commit** on `main` and push the tag:
   `git tag -a vX.Y.Z -m "vX.Y.Z" <merge commit>` then `git push origin vX.Y.Z`.
3. **The workflow builds** the wheel and sdist with uv, runs `twine check --strict`, and refuses a
   tag that isn't `v` + the version or isn't on a commit merged into `main`, or whose release
   manifest doesn't match the built wheel.
4. **Approve the publish.** The `pypi` job waits on the `pypi` environment's required reviewer.
   It publishes with attestations.
5. **Check** <https://pypi.org/project/motherduck-cdc-flight/> shows X.Y.Z.

A version is published once: PyPI never accepts the same version again, even after a delete,
so a bad release is fixed by the next version. To try the pipeline first, run the workflow by
hand with `testpypi` checked: it publishes the chosen ref's build to TestPyPI, where its
version must also be new.

**One-time setup (the PyPI owner, the MotherDuck account):**
- On PyPI, add a *pending publisher* for `motherduck-cdc-flight`: owner `motherduckdb`,
  repository `motherduck-cdc-flight`, workflow `release.yml`, environment `pypi`. Do the same
  on TestPyPI with environment `testpypi`.
- In the repository's settings, create the environments `pypi` and `testpypi`, each with
  required reviewers (the people who approve a publish) and, for `pypi`, deployment tags `v*`
  only.
- Already in place: the tag ruleset `release-tags-admin-only` lets only admins create, move
  or delete a `v*` tag, so pushing a release tag is itself an authorised act.
- After the first publish, check the project's owners on PyPI.

**Rotating the RDS CA bundle.** AWS adds roots to the global bundle when it opens a region or a CA
generation. To pick them up:
- fetch `https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem` again;
- check every block is a self-signed CA certificate (`openssl x509 -noout -text`);
- replace `PEM` in `src/cdc_flight/sources/postgres/rds_global_ca.py` and `RDS_GLOBAL_SHA256`
  in `src/cdc_flight/sources/postgres/ca.py` in one commit;
- release the package; every PostgreSQL Flight of each source is then rebuilt and redeployed from it
  ([docs/flights.md](docs/flights.md#postgresql-tls-verify-full)).

## The Dive

Developing, previewing and testing the Dive: [dev-docs/dive.md](dev-docs/dive.md). The package
ships the bundle (`npm run bundle`, dive/.build/index.tsx) for `cdc-flight-deploy dive`:
`hatch_build.py` adds it to the sdist and wheel when it's built, and the release workflow builds it
first and fails without it (`CDC_REQUIRE_DIVE_BUNDLE=1`). Third-party code in
`dive/` is listed in `dive/THIRD_PARTY.md`.

## Performance work

The ingest ceiling, the A/B harness, the ingest timing lines and the round-trip cost model are in
[dev-docs/performance.md](dev-docs/performance.md). Don't claim the 20,000 events/s design target; the
measured envelope is in [docs/performance.md](docs/performance.md).

## Module map

Paths are relative to `src/cdc_flight/`. Each module's docstring describes its role.

- **Entry points and configuration.** `cli.py`, `core/ops/tables_cli.py`, `core/ops/label_cli.py`,
  and `core/runtime/config.py`.
- **Source side.** In `sources/postgres/`: `preflight.py`, `connect.py`, `ca.py` and
  `rds_global_ca.py` (TLS roots), `replication.py` (the stream and its feedback),
  `pgoutput.py` (decoder), `text_settings.py`, `standby.py`, and `positions.py`. The type
  identity report is `core/apply/type_identity.py`; its source read is `catalog.source_types`.
- **Ingest and the change log.** In `core/log/`: `ingest.py` (the run loop), `ingest_backend.py`,
  `bootstrap.py` (a new store's setup), `ingest_common.py`, `ingest_log.py`, `ingest_log2.py`,
  `spool2.py`, `format2.py`, `unit_store.py`, and `unit_progress.py`. The store opener
  is `core/runtime/runtime.py`. See [the log contract](dev-docs/log-format.md).
- **Apply.** In `core/apply/`: `apply.py`, `apply_run.py`, `mirror.py`, `mirror2.py`,
  `sql_fold.py`, `sql_path.py`, `catalog_checks.py`, and `append_apply.py`.
  See [the fold contract](dev-docs/apply.md).
- **Backfill.** In `core/backfill/`: `backfill.py`, `generations.py`, `append_backfill.py`,
  `standby_backfill.py`, `table_set.py`, `generation_spec.py`, `generation_commands.py`,
  `generation_spec_text.py`, and `publication_commands.py`. The rebuild queue is `queue.py` and
  `queue_spec.py`, with `worker.py` (one run), `wake.py` (apply's wakeup), `concurrency.py`,
  `reasons.py` and `step.py`.
  See [backfill generations](dev-docs/backfill.md).
- **Retention and lifecycle.** `retention.py`, `retention2.py`, `retention_common.py`,
  `compact.py`, and `expiry.py` live in `core/log/`. The lifecycle specs and commands
  (`lifecycle_spec.py`, `lifecycle_spec_text.py`, `lifecycle_commands.py`) live in
  `core/backfill/`. See also `sources/postgres/epoch.py`, `core/ops/releases.py`,
  `core/actions/delete_source.py`, and [retention and epochs](dev-docs/retention.md).
- **Operator actions.** In `core/actions/`: `action_base.py`, `action_flight.py`,
  `quarantine_flight.py`, `membership.py` (add-table, remove-table and column exclusion),
  `action_types.py`, and `append_action.py`; see also `core/backfill/table_actions.py`. The
  flat Flight modules are `membership_flight.py`, `epoch_flight.py`, and
  `delete_source_flight.py`.
- **Operations status.** In `core/ops/`: `ops.py`, `ops_init.py`, `ops_apply.py`,
  `ops_compact.py`, `ops_queue.py`, `doctor.py`, `hold_codes.py`, and `audits.py`. The flat modules are
  `ops_schema.py` and `ops_ingest.py`. See also `sources/postgres/source_label.py`
  and `core/apply/attach.py`.
- **Flights.** `core/runtime/chain.py`, `explain.py`, and `flightlog.py`.
- **Compatibility aliases and test models.** `apply2.py` and `backfill2.py` are format-2
  aliases. `store.py` is the protocol model and `source.py` is a disposable PostgreSQL fixture.
  See [the package layout](dev-docs/sources.md#the-layout) for moved-module aliases.

## Docs rules

- `docs/` is customer-facing: no PR or commit numbers, no internal names, and "read replica (standby)" on
  first mention, then "read replica".
- Contracts and developer guidance go in `dev-docs/`; the open work goes in STATUS.md.
- History stays in git and in PR descriptions, not in tracked docs, and tracked docs never link to
  private notes.
- `tests/test_docs.py` checks every link and anchor, every doc path cited from code, and the frozen pins.
- **Naming actions in owner-facing text** (hold details, the Dive, the agent guide, CLI output, `docs/`):
  - Refer to an action by its exact user-facing label, in double quotes, followed by the word "action",
    e.g. use the "Resync" action, the "Retry" action, the "Confirm type change" action, the
    "Resolve missing columns" action. Say where to find it when it isn't obvious (the table's drawer).
  - Never describe an action in words that could be mistaken for it, and never use an internal or API name
    (`accept-types`, `map-columns`) as the label. API and CLI names appear only in API/CLI docs and commands.
  - In the Dive, a quoted action name in a message renders as a clickable action chip that opens that action.
  - Name a Flight the same way: its role, capitalized and in double quotes, followed by the word "Flight", e.g. the
    "Ingest" Flight, the "Apply" Flight, the "Backfill" Flight. Don't use a Flight's deployed name
    (`cdc-<source>-ingest`) or the bare word ("ingest") in owner-facing text.

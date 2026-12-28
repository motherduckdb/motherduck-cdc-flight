# Testing policy and ten-minute budget

The full routine suite is all local/unit/PostgreSQL tests plus exactly **44 mandatory
MotherDuck nodes**, tracked with one-line reasons in
[`tests/md_allowlist.json`](../tests/md_allowlist.json). New `stores` tests default
to local only. Adding a remote case requires replacing an entry in that fixed budget, or an approved raise
of the budget (31 to 32 for the Setup Flight's MotherDuck binding node, to 37 for the BC-era and type
widening nodes, to 39 for the
backfill queue's claim nodes, to 41 for the claim guard's two, to 42 for the worker leases' fence, to 44 for a source upgrade over the journal).
No `--full` tier, `CDC_TEST_MD_FULL`, gate flag or marker expression restores the old
remote matrix. `md_gate` marks are historical evidence labels, not another tier.

```sh
uv sync --dev                    # install before the timed command
uv run pytest -q                 # local; missing PG/MD explicitly skip
# Set CDC_TEST_PG_DSN for a disposable PostgreSQL server, then:
python3 scripts/md_suite.py artifacts/md-suite.log
```

The tracked runner uses `.venv/bin/python` and runs two phases at the same time, each a
pytest process with one-case scheduler chunks, under one supervisor and one deadline:

- **Remote:** the 44 allowlisted node ids on four xdist workers, with `--md-suite` to
  require that all 44 are collected and pass. It enables MotherDuck, loads token
  authentication from the environment or the ignored `.env`, and refuses browser
  authentication.
- **Local:** every other test on six xdist workers, with MotherDuck disabled. The runner
  removes the token variables and `CDC_TEST_MD` from its environment, the session refuses
  to start if any is present, `.env` is never read, and any `md:` connection fails. The
  allowlisted cases are deselected here, so the two phases partition the collection.
  The local phase includes the `nightly` tests and uses neither PR shard selection
  nor the partial docs and presentation selection.

A failure in either phase stops the other, as `-x` would, and the summary names the phase
that stopped the run; a phase stopped that way is reported incomplete, never as a pass.
Both exclude opt-in benchmarks. A missing token or PG DSN fails before tests run. A
missing/renamed allowlisted node or skipped mandatory case cannot be green.
Normal collection generates only selected remote variants; the two mixed secondary
parameter tables preserve just the selected remote fault/catalog variant. A future
explicit non-budget remote marker/parameter is deselected, not silently skipped.
The old gate-selection meta-tests are replaced with budget-selection tests; every
local functional/PG case is retained.

## Deadline and admission

The ten-minute timer starts when the run is admitted, after any external queue:

| Elapsed | Action |
| --- | --- |
| 0–9 min | All selected tests, fixture setup and ordinary teardown run |
| 9 min | Soft-stop both phases' pytest process groups; report budget exceeded |
| 9m50s | Force-stop remaining workers, including stuck teardown |
| 10 min | Outer OS watchdog exits with failure; it also bounds supervisor accounting |

A remote case has a 150-second setup/call/teardown watchdog. Workers never restart
or retry a crashed case; the suite stops on its first failure. Target normal runs
below seven minutes; hitting the cutoff is failure, not evidence the suite meets
its performance target. No remote service can guarantee cleanup after a forced kill.

A machine that runs several suites at once can put a queue in front of the runner. Queue
wait is reported separately and is outside the cap. A queue execs the same tracked
supervisor; it cannot extend the deadline. A direct invocation of the tracked runner is
already admitted and has no queue. Each run is up to ten workers (four remote and six
local, at the same time), so a queue admits one run at a time. Runs on one machine
still share MotherDuck and local infrastructure with anything else running there.
Timing under contention must be measured, not inferred by multiplying quiet-run
timings.

## Coverage that remains, and coverage deliberately reduced

The remote budget covers MVCC and independent-writer conflicts, database clocks,
unsigned LSNs, atomic MERGE and publication, index/view catalog behavior, durable
capture and feedback, replay, native type fidelity, backfill/source equality,
resync/publication faults, stale-catalog publish refusal, pins/drop rollback,
retention serialization, slot recovery, one held-table recovery, the rebuild queue's claims against a second
writer, an in-place type widening committing with its batch, compaction and
fresh-vs-cloned fixture equivalence, and column exclusion end to end (the action, redaction, the dropped mirror column, the one-way door, the unverified hold and the resync).

The full local phase runs the broad seeded live, backfill and slot-loss gates and
the DDL matrix with PostgreSQL. The seeded workloads also run on the nightly
schedule and targeted PRs. Ordinary PR shards retain the compact coverage below.
Most remote key-version, membership, batching, retention and compaction
permutations are no longer routine checks. In particular, exact adjacent-commit
bounds and key-change/revert regressions retain local/PG coverage but lose their
dedicated remote executions. This accepts reduced remote combination coverage.
Historical Phase 0/Phase 2 sign-off results remain historical, not claims about the
current suite. The evidence maps identify this change.

## Targeted diagnostics

One exact removed remote node can be generated explicitly for investigation:

```sh
CDC_TEST_MD=1 uv run pytest -q 'tests/test_phase2.py::test_adjacent_commit_lsn_is_applied[motherduck]'
```

Set the PG DSN too for PG-backed diagnostics. A file, directory, `-k`, gate marker
or environment flag cannot widen remote collection. A diagnostic is not an archive
or mandatory long sign-off tier. Run it for a specific suspected regression; it does
not satisfy the complete bounded suite's `--md-suite` contract.

With `CDC_TEST_MD=1` outside `scripts/md_suite.py`, a selection that would leave out
`[motherduck]` cases (a whole file, a class, several nodes, or `-k`, `-m` or `--deselect`
dropping a case whose local variant still runs) fails at collection and lists them, so a run
can't pass on local variants alone while claiming MotherDuck coverage. Name one
`[motherduck]` node, or pass `--md-local-only` when the run is local on purpose. Such a run
prints `motherduck cases: N collected, M passed` in its summary, counted from the final
selection and the passed reports; an evidence comment quotes that line.

## Results, resources and failures

The runner writes progress/summary to the requested log and failed node ids to
`<log>.results` as they happen. Each phase's pytest output goes to `<log>.remote` and
`<log>.local` while it runs, and is appended to the log, each under a header, when both
finish; the log's header names both files. After a forced exit by the outer watchdog,
they aren't appended: read them where they are. Then come one status line per phase and the exit line, which carries each
phase's exit code and `stopped_by` (the phase that failed first, `deadline`, or
`none`). Timing events carry `suite_phase`, since both phases' workers are named gw0,
gw1 and so on. A directory named `<log>.resources-<run-id>` holds
one JSONL journal per worker. It records MD database names before CREATE (an ambiguous
response may have created them), successful drops, and PG source namespaces before
allocation. Configured PG slots/publications carry those unique namespaces, including
epoch suffixes. Credentials and SQL payloads are not journaled. A green run requires
no unreleased journal entries; a forced stop preserves ownership evidence for
reconciliation. The supervisor never drops external resources. Inspect owner identity
before cleanup; do not delete other runs' or ambiguous objects.

A FAILED test or non-transient ERROR may be a correctness defect. Investigate it;
a later passing rerun does not clear it. Only setup/teardown infrastructure errors
matching the fixture's transient list are candidates for a targeted rerun.
Fixture-only idempotent admin DDL retries `DEADLINE_EXCEEDED`, `UNAVAILABLE`, connection
failure and server-timeout messages. Authentication/permission failures and other
errors are not retried; test bodies see MD errors unchanged. Soft-stop interrupts
retry an interrupted DROP once and continue teardown. Per-case/global watchdogs
bound even these paths.

PostgreSQL's walsender can hold a slot briefly after a client exits. Fixtures use
`wait_slot_released` before dropping/advancing slots. Keep isolated per-test resources
and keep WAL below the shared server budget; don't share mutable stores across tests.

## CI (GitHub Actions)

Ordinary PRs run the regular local tier on PG16 in six whole-file shards, with
two pytest workers per runner. The shards exclude `nightly`. Targeted PRs run
that tier separately, and the SSH job owns the two online dependency resolution
cases. The PG16 shards publish JUnit XML with node IDs and skip reasons. Use the
same selection on a standalone PG16 run when comparing outcomes. Eligible docs
and Dive presentation changes use the [partial gate](#docs-and-dive-presentation-changes).

A PR qualifies for the narrower PG13 and PG18 jobs only when all changed paths
are in the reviewed zones. These include `docs/`, the Dive app and gallery,
Python modules in R6's enforced core zone, and tests whose import closure
and collected fixtures and marks avoid PostgreSQL. The planner checks test
modules that depend on a changed test as well. The core zone excludes the
source capability interface, runtime and connection configuration, catalog
and replica-identity semantics, mirror type mapping and release gates, and
the modules that handle PostgreSQL protocol data and persisted wire bindings.
Non-Python source files, remaining flat modules, source adapters, harnesses,
workflow files, lockfiles and unknown paths require the full PR matrix.

The planner comes from the merge base. It compares both sides of renames and
deletions. An empty or unclassifiable diff, a missing base planner, or the
`full-matrix` label selects the full PR matrix. Adding the label starts a new
run. Full PR shards on PG13 and PG18 still omit the five DuckDB-only modules
that run on PG16: `test_sql_fold_e2e`, `test_sql_fold`, `test_float_keys`,
`test_format3_store` and `test_column_retire`.

Pushes to `main` and the release workflow always run every module on all
three majors, with four shards per major. The release maintainers watch
and triage red main-push matrix runs. Replica checks run on PG16 and PG18.
PostgreSQL 13 has no supported standby logical capture.

The compatibility jobs select the `pg_compat` families. They cover the
per-major SQL recorder for PostgreSQL, the hard- and soft-delete
ingest/backfill/epoch recorders, the PostgreSQL version features, real source
binding and slot bootstrap, a generation catch-up, native type rendering,
ingest and epoch recovery, the concurrent-DDL trial decode, the three-race
refusal, and recovery of a present but undecodable slot. Every family must
collect and pass. The allowed skips cover version-specific publication features
unavailable on PG13 and empty pgoutput transactions absent on PG18.
The replica jobs also fail on unexpected skips. The required `CI gate` verifies
the planned PostgreSQL jobs and the lint, SSH, MySQL, package and Dive jobs. For PRs it
also requires a successful nightly plan and the expected result from that tier:
success when selected and a skip when unselected.

### The MySQL lane

The `MySQL 8.4` and `MySQL 8.0` jobs run the tests marked `mysql` against the compose profile
`mysql`. The servers are pinned by tag and digest and configured as MySQL sources require: FULL row
images and metadata, no partial JSON, no binlog compression, GTIDs, and TLS required. The test CA
from `tests/mysql/make-certs.sh` lets clients verify the server's name (VERIFY_IDENTITY). The jobs
set `CDC_REQUIRE_MYSQL=1`, so a missing server fails instead of skipping; locally, MySQL tests skip
without `CDC_TEST_MYSQL_DSN`. `tests/test_mysql_lane.py` checks the server's settings, TLS, the
refusal of plaintext and a round trip. The SSH job also runs `tests/test_mysql_ssh.py`: through
the bastion, TLS verifies the DSN's host name, never the forward's address.

```sh
tests/mysql/make-certs.sh tests/mysql/.run
docker compose -p cdc-mysql --profile mysql up -d --wait mysql84
CDC_TEST_MYSQL_CA=tests/mysql/.run/ca.crt \
  CDC_TEST_MYSQL_DSN=mysql://root:phase0-local-only@127.0.0.1:33306/cdc_phase0 \
  uv run pytest -q -m 'mysql and not ssh'
```

```sh
CDC_TEST_PG_MAJOR=16 CDC_TEST_SHARD=2/6 uv run pytest -q -k 'not benchmark' -m 'not nightly' -n 2
```

- `tests/ci_shard.py` assigns whole files to the lightest shard, heaviest file
  first, using `tests/ci_weights.json`. An unweighted file gets the median.
  A stale table only unbalances the shards and never drops a test.
  Without `CDC_TEST_SHARD` the full collection runs.
- To regenerate the weights, use a complete three-major run from `main`.
  Concatenate the four logs from each major into one file per major. Shards
  report all test durations. Then run
  `python tests/ci_shard.py weights pg13.log pg16.log pg18.log > tests/ci_weights.json`.
  The six PG16 PR shards use PG16-only weights. Concatenate their logs into
  `pg16.log` and run
  `python tests/ci_shard.py weights pg16.log > tests/ci_weights_pg16.json`.
- Add a new test file to the weights table with its measured worker-seconds
  or the median for a light file. Every shard reports its CPU model so timing
  comparisons can account for hardware differences.

### Nightly PostgreSQL

The `Nightly PostgreSQL` workflow runs daily at 04:47 UTC on `main` and can
also be started manually. It runs the full three-major matrix and a separate
`nightly` tier on all three majors. GitHub can disable scheduled workflows
after 60 days of repository inactivity. Release maintainers own triage
and check the workflow history with `gh run list --workflow nightly.yml`.

The ordinary PR shards exclude `nightly`. The nightly tier is required on PRs
that touch `src/`, `tests/`, `scripts/perf/` or `.github/`, or change the test
supervisor, Compose file, project metadata, lockfile or nightly selector
(`scripts/ci_nightly.py`). The path
check accounts for deletions and both sides of renames. A path detection
failure runs the tier.

The tier includes the long seeded backfill, epoch and log-only workloads,
the real lease expiry after all four cleanup attempts fail, and the
expensive performance-harness subprocess cases. PR checks retain the
deterministic multi-chunk catch-up and source equality, real slot loss and
resync, stale worker takeover fencing, the B2 held-lease and immediate retry assertions, and
a real subprocess termination and cleanup smoke. The nightly job checks its exact
node manifest, including counts. Missing, additional or repeated IDs, a run with
no passes, and skips outside the explicit node-and-reason allowlist all fail the
check.

Under parallel tests on PostgreSQL 13/14, pgoutput sends other sessions' transactions in
the same database to every slot as empty members, at any point in the stream. Two kinds of
assumption break on that, so a real-PostgreSQL test that makes one says so with a fixture:

- **Where units or appends fall** (unit counts, "one unit per run", "the first append holds
  the seeded rows"): a slow read can close a unit early on `UnitConfig.max_commits` or
  `max_delay_ms`, holding only empty members. Use `drain_only_units`, so only a run's
  drain ends a unit. For append counts, also set `flush_seconds=60` and a large
  `batch_bytes`. A harness that routes "the first batch" somewhere should key on the first
  batch that carries an event.
- **What is in flight when a run stops on its time cap** (`partial_transaction`, a closed
  tail unit after `capped`): a foreign transaction can be mid-stream at the cap, and the run
  rightly keeps it as partial. Use `private_pg_database` (listed before `pg_phase1`). It
  gives the test a database of its own, which no other test's WAL reaches.

The original audit checked unit counts only, and missed the second kind until CI hit it.

On every major, a slow walsender (a loaded runner) breaks one more assumption: **that the
first collected append moves the checkpoint.** Once an open unit outgrows `chunk_bytes`,
the time flush (`flush_seconds`, 0.1 s in `pg_phase1`) can append one of its chunks before
any unit closes. A test that acts "after progress" on `after_append` must check that the
checkpoint moved (`World.progressed` in `test_ingest_compaction_conflict.py`). That file
runs those tests again with an eager flush, which makes the slow case deterministic.

Opt-in wider sweeps, not run in CI: `CDC_TEST_SQL_FOLD_SEEDS` (default 400),
`CDC_TEST_SQL_FOLD_E2E_SEEDS` (default 20), and `CDC_TEST_SQL_FOLD_E2E_FULL=1`, which runs
every fixed SQL fold scenario at all four (batch, unit) pairs (by default only the
boundary-sensitive scenarios do).

### Docs and Dive presentation changes

A pull request touching only Markdown directly under `docs/` or the explicitly
listed Dive presentation files may use the partial PR gate. The planner
classifies the merge-base diff, including old and new rename paths and
deletions. Missing paths, Python, query and shared runtime code, lockfiles,
workflow files and other unlisted files use the ordinary PR gate. The
`full-matrix` label overrides partial selection.

The same required `CI gate` verifies the six PG16 shards with the protocol floor
and known docs and query readers, the PG13 and PG18 compatibility families,
replica and SSH checks, and the packaging, Dive and lint jobs. The planner logs
`partial CI (docs/UI)` on an eligible PR. Use that evidence line for those PRs.
Main pushes and releases retain the full matrix.

## Timing evidence

Before this policy, a 128-MD-case full run took 28m28s and reported 6,433.58 remote
worker-seconds; other runs took 15m15s and the user observed roughly 35 minutes.
The original 20-case proposal accounted for 853.53 worker-seconds in that slow log;
eight cheap engine/fixture proofs were added to make the approved budget 28. Phase 3
added a 29th case (concurrent `cdc_ops` status writers; about 11 s). The format-3 cutover added a 30th (a real
ingest run cuts to format 3 on a MotherDuck day begun in format 2; about 11 s).
Those sums are not a measured runtime prediction. Record the bounded run's wall
time and slot/concurrency context when validating the change. The old multi-minute
`md_gate` tier timings no longer describe routine commands.

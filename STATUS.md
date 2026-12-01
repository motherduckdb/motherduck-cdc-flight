# Project status

Updated 2026-11-30. What is built, the open work, and the constraints to preserve. This is an
experimental release without official support. How to work in the repository is in
[DEVELOPING.md](DEVELOPING.md).

## What is built

- **Ingest** ([dev-docs/log-format.md](dev-docs/log-format.md)): preflight, then bounded `pgoutput` ingest
  into the durable format-2 change log in whole units, with pipelined flush (collect, fence, acknowledge,
  submit) and replication feedback that follows only durable unit ends. Format 2 is the only format; its
  golden freezes the encoding.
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
  operations Dive reads it ([docs/dive.md](docs/dive.md)). Operator-action Flights are owner-only, with a
  15-minute dry-run preview and typed confirmations: table-action, quarantine, epoch, table-membership and
  delete-source ([docs/operations.md](docs/operations.md)).
- **Releases**: 0.1.0 is on PyPI (`motherduck-pg-cdc-flight`), published from a `v*` tag by trusted
  publishing ([DEVELOPING.md](DEVELOPING.md#releasing), [CHANGELOG.md](CHANGELOG.md)).
- **Flights**: every Flight is a package stub pinned to a PyPI release or a merged commit; `deploy_flights.py` plans and
  applies a source's Flights; ingest chains apply, and backfill chains itself
  ([docs/flights.md](docs/flights.md)). Verify-full TLS with pinned RDS CAs (`--pg-ca`).
- **PostgreSQL**: 13 to 18 ([docs/limits.md](docs/limits.md)); a read replica (standby) can be the source,
  on PostgreSQL 16+, qualified on self-managed 16, 17 and 18 and on RDS for PostgreSQL 16.15 and 17.11
  ([docs/read-replica.md](docs/read-replica.md)).
- **Performance**: measured on F16 in us-east-1 ([docs/performance.md](docs/performance.md)). TPC-C on
  format 2 sustains 4,500 tpmC on a 2-minute schedule, and 5,000 with little margin. The default ingest
  schedule is `*/3`.
- **Guards**: authority and budget registries checked against the code
  ([dev-docs/authority.md](dev-docs/authority.md)); typed state transitions with checked row counts; bounded
  invariant audits; `tests/test_docs.py` for links, doc paths cited from code and the frozen pins.

## Open work

**Planned for 0.2.0:** CDC logs in MotherDuck; column exclusion at ingest and native mirror types, designed
together as one change-log format version so a store migrates once; alerting; and the package version shown
in the Dive (from the upgrade-experience item). The items below keep their detail.


1. **Provider qualification**, in this order: Amazon Aurora PostgreSQL (**done** 2026-12-01: 17.11 from the writer;
   readers aren't supported), Supabase (next), Neon, Google Cloud SQL for PostgreSQL, Azure Database for
   PostgreSQL. Each run checks enabling logical replication and the grants, TLS with `verify-full` (only RDS
   CA bundles ship today; Cloud SQL and Azure likely need another CA option), whether a Flight can reach it
   (IPv4-only egress versus IPv6-only endpoints, private networking), poolers, what failover does to the slot,
   idle suspension (Neon), and a full ingest, backfill, apply and delete-source cycle. Results go
   into the qualification tables in [docs/read-replica.md](docs/read-replica.md) and [docs/limits.md](docs/limits.md).
2. **CDC logs in MotherDuck.** Optionally write each Flight run's structured log lines to a table in the operations
   database, with a retention period (7 days by default), tagged with the run, the Flight, the source and, where
   they apply, the table, the replication slot, the epoch and the mirror database. The operations Dive gets a log
   view filtered by those tags. Install failures happen before the package runs, so they still show only in the
   Flight's own run log. **Server side done:** `run_logs` (capture, redaction, the write and the prune) and the
   deploy file's `[logs]` ([operations.md](docs/operations.md#run-logs)). Next: the Dive's log view. **Done with
   it:** delete-source removes a deleted source's rows from every `cdc_ops` table, `run_logs` and the alerting
   tables included, and a tombstone keeps every writer from bringing them back
   ([operations.md](docs/operations.md#the-delete-source-flight)).
3. **Column exclusion at ingest** (format 3). **Done:** ingest's side (the registry list, the strict attnum check,
   EXCLUDED cells, the history, min_reader 4), apply's ([dev-docs/apply.md](dev-docs/apply.md#excluded-columns):
   each generation's set, the DROP on activation, the `column_unexcluded` hold, snapshots without the column, both
   folds; log readers stamp level 6) and the owner surface ([docs/tables.md](docs/tables.md#excluded-columns): the
   table-membership Flight's `exclude-columns`, the "Change excluded columns" action, and the "Enable" action's
   `CDC_EXCLUDE`; `apply_status.excluded_columns`). **Next:** the Dive's "Change excluded columns" form and its
   display of `apply_status.excluded_columns` (the Flight keys are marked not yet sent in tests/test_dive_queries.py).
4. **Raising the ingest ceiling.** The TPC-C log analysis is done: format-2 ingest is bound by MotherDuck
   appends (about 1.13 s per ~5.9k-frame batch, about 230 txn/s); a longer schedule, a native decoder and
   splitting slots each buy little or need a large design. Ingest logs per-append timing; the next step
   is deciding, from those logs under load, between configuration levers (DuckDB threads, larger batches, the
   checkpoint threshold) and a separate spool process. Not yet attributed: one ~2 s append COMMIT per batched run; a post-commit
   stall seen with many tables on one page. Sources over 50 tables are unprofiled.
5. **5,000 tpmC with the package install** is untested and close (about 1.4 s of a 3.2 s margin); the
   `*/3` ceiling and apply lag are unmeasured. Dependency installs over 10 s happen in about 1 in 55 runs;
   caching or vendoring them is an option, not started.
6. **Read replica follow-ups.** Ending an ingest run early when the heartbeat job has stopped (needs a design
   round; never when upstream contact is unknown). Failover and promotion are unsupported.
7. **Native mirror types** (in progress). uuid maps to UUID, interval to INTERVAL, and one-dimensional arrays of
   mapped types to LIST ([docs/how-it-works.md](docs/how-it-works.md#types-in-the-mirror)). The type mapping is
   not part of the change-log format: the log keeps PostgreSQL's text, and apply casts it. So it needs no store
   migration. A mirror keeps the type mapping its generation was built with (`apply_state.type_mapping`); a new
   generation (a new table or a resync) takes the native mapping once every stamped Flight runs release level
   `NATIVE_TYPES`. Network types, enums and ranges stay text.
8. **UPDATE and DELETE on keyless tables** (needs a design). Append mode captures inserts only: an UPDATE
   holds the table, and a DELETE holds it unless `ignore_deletes` is set. Candidates under `REPLICA
   IDENTITY FULL`: a multiset delete/update matching one row equal to the old image, or recording each
   change as history. It changes append apply, not the frozen protocol files.
9. **Dropped and renamed columns, follow-up.** Done: an unambiguous drop is retired or removed without a
   rebuild, and an ambiguous one is answered with the "Resolve missing columns" action ([docs/tables.md](docs/tables.md)).
   Next: settle renames automatically from the source catalog's column numbers (`pg_attribute.attnum`), which
   would also catch a same-name drop and re-add.
10. **Alerting.** An `alerts` view in `cdc_ops` (one row per active alert: severity, source, table, message,
   since when), so any monitoring tool can read it, and a notifier Flight that sends new and resolved alerts to
   Slack, email or a webhook, once each. Baseline, with per-source thresholds:
   - **page:** no successful ingest run for 5× its schedule; retained WAL over half of `max_slot_wal_keep_size`
     (or of free disk); a lost or invalidated slot, or a new epoch; the mirror over 1 h behind the source;
   - **notify:** the mirror over 15 min behind; a table held over 15 min (one alert per table, with its action);
     apply failing three runs in a row; a backfill without progress for an hour; on a read replica, the
     heartbeat job not running or replay lag over its threshold;
   - **daily digest:** compaction failures, consumer expiry, storage growth, long-running source transactions
     holding the slot.
11. **Upgrade experience.** Ship the deploy tools as package commands (for example `cdc-flight-deploy` for
   `deploy_flights.py` and `deploy_dive.py`), so an upgrade is `pip install -U` plus one command without a
   repository checkout; and show each source's package version in the Dive, flagging a newer release on PyPI.
12. **delete-source stops its own Flights.** Today delete-source deletes the source but leaves its Flights deployed,
   so the scheduled ingest and apply keep running and refuse every time ("source … was deleted"). It could unschedule or
   delete the source's Flights itself (it knows their ids from `cdc_ops.flights`), or `deploy_flights.py` could offer a
   matching removal; until then, delete them by hand after delete-source ([operations.md](docs/operations.md)).
13. **Deferred:** the operator drill (the destructive Flights get dry runs only until
   then). Not planned: a separate source/mirror verifier.
14. **Small follow-ups:** recheck conflict-message matching when upgrading the pinned DuckDB 1.5.6; consider
   mapping a registration conflict before lease acquisition to busy (today it fails loudly and can be
   retried); measure the named metadata projections in-region before claiming a gain; still unconverted to
   typed specs: the other `apply_state` writers, ingest's hot-path source writes and the registry's
   hold/key writes.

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
- DuckDB 1.5.6 skips write-write conflict detection for `UPDATE ... RETURNING`, and for a `DELETE` against
  a concurrent `UPDATE`, and detects conflicts per column. A fence is always a plain UPDATE of the guard
  column, never `RETURNING` and never a `DELETE`; a `DELETE` is safe only after its transaction's guard
  UPDATE.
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

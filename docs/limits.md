# Limits

What the system doesn't do, or does only within a bound. Flight-platform limits (the Lite plan,
chaining) are in [flights.md](flights.md#limits), and what a source can sustain in
[performance.md](performance.md).

## Supported PostgreSQL versions

- PostgreSQL 13 is the minimum supported version. Preflight rejects older servers.
- Ingest uses pgoutput protocol version 1 on every supported version.
- The publication must list tables explicitly and publish through partition roots. On newer servers
  preflight also rejects publication features that change what pgoutput sends:

| Feature | Versions | Preflight result |
| --- | --- | --- |
| Row filters and column lists | 15+ | Rejected |
| `FOR TABLES IN SCHEMA` | 15+ | Rejected; it would publish tables created later |
| `publish_generated_columns` other than `none` | 18+ | Rejected; backfill reads only ordinary columns |

Generated columns are never published under these rules: STORED columns on every version, and
VIRTUAL columns on 18. A generated column is never sent, so it is never in the mirror.

A read replica (standby) can be the source on PostgreSQL 16 and later; see
[read-replica.md](read-replica.md) for the versions and providers qualified.

PostgreSQL can create a logical replication slot that fails its first decode, when another session
creates and alters tables at that moment (an unfixed PostgreSQL race, seen in every version tested, 13
to 18).

When creating a slot, the Flight checks it with a read-only decode that does not advance the slot.
For the known concurrent-DDL race, it drops and recreates the new slot, with three attempts total.
If all three fail, provisioning refuses. Retry when fewer tables are being created or altered,
and follow the incomplete-bootstrap instructions if the store marker remains. If an already
registered slot can’t decode, use the [recovery procedure](runbooks.md#r1-slot-lost-missing-or-unable-to-decode).

## Tested setups

Capturing from a primary. For a read replica as the source, see read-replica.md's
[provider qualification](read-replica.md#provider-qualification).

| Provider | Versions | Qualified | How |
|---|---|---|---|
| Self-managed PostgreSQL | 13, 16, 18 | Yes | tested against local DuckDB stores on the current minor release of the official image; for MotherDuck end to end, see the RDS row |
| Self-managed PostgreSQL | 14, 15, 17 | Not qualified as primary sources | accepted by preflight (17 is qualified as a read replica source) |
| Amazon RDS for PostgreSQL | 16.15 | Yes (2026-11-13) | a fresh end-to-end setup following [setup-manual.md](setup-manual.md), and the TPC-C runs in [performance.md](performance.md) (2026-11-09, on RDS for PostgreSQL 16) |
| Amazon RDS for PostgreSQL | 13–15, 17, 18 | Not qualified | untested |
| Aurora PostgreSQL | 17.11 | Yes (2026-12-01), from the writer | a fresh setup following [setup-manual.md](setup-manual.md) (cluster parameter group, writer reboot, cluster endpoint, `verify-full` TLS); backfill, ingest and apply under a background write load; a failover, a fail-back and a writer reboot (the slot survived each at the durable position: no recovery or resync); a 200 MB batch in two transactions; a resync while writing; with Aurora's logical WAL cache on and off. A quiesced row-count and digest comparison matched after each step. Then delete-source: the slot dropped, the operations rows removed, and later runs refused. Readers can't be the source ([read-replica.md](read-replica.md#provider-qualification)) |
| Aurora PostgreSQL | 13–16, 18 | Not qualified | untested |
| Supabase | — | Not qualified | Flights reach a project only through the paid IPv4 add-on (the direct host is IPv6-only and the poolers can't replicate); the `supabase` CA ships but hasn't been checked against a server ([setup-manual.md](setup-manual.md#2-the-human-prepares-the-postgresql-server-stop)) |
| Neon | — | Not qualified | untested |
| Google Cloud SQL, Azure Database for PostgreSQL | — | Not qualified | untested |
| Others | — | Not qualified | untested |

Continuous local-DuckDB coverage runs on PostgreSQL 13, 16 and 18. PR coverage varies by change,
and main and release run the full three-major matrix. PostgreSQL 14, 15 and 17 are outside the
routine primary qualification matrix. The targeted slot-creation regression covers all six versions.

"Not qualified" means not tested, not known not to work.

## Transaction size

The 1 GiB default transaction cap is a conservative resource limit, not a measured
promise of completion within 540 seconds. Replaying a prefix can exceed the runtime.
Two capped runs with the same partial commit and no new durable events set
`source.state='needs_action:large_transaction'` and a visible run status; progress
or a successful drain clears it. Size the runtime and transaction limits from the
source's own transactions.

A transaction beyond the 1 GiB cap stops that source at the same transaction on
every run until an operator changes the limits or uses the "Resync" action ([runbooks.md](runbooks.md)).
During remote rollback after a crash, lease-acquisition write conflicts return `busy`,
just like a still-active lease.

## Tables and schema changes

- **A held table keeps its change log retained** (its retention pin) until
  the "Remove" action or a relabel. The PostgreSQL slot still advances.
- **A table moved to another schema** can't be relabelled (a DuckDB rename keeps the
  schema): the "Remove" action, then the "Enable" action and a backfill.
- **ALTER COLUMN TYPE is resolved by the "Resync" action,** or, when the source type changed but
  no value did, by the "Confirm type change" action (a dry run, then its typed confirmation; no
  Dive button yet: ask the agent, or run `cdc-flight-tables accept-types`).
  Some type widenings need neither: the mirror column changes type in place (not a key column or
  an insert-only table; [tables.md](tables.md#source-ddl)).
- **Some DDL writes no logical changes for existing rows.** The catalog checks hold most of
  it ([tables.md](tables.md#source-ddl)). What they don't see, the table keeps reading caught
  up, and its mirror differs until a resync:
  - a same-type `ALTER COLUMN … TYPE … USING` rewrite: existing rows keep their old values;
  - a column dropped and added back under the same name and type, with no write to the table
    between the two: existing rows keep the old column's values;
  - a leaf detached and re-attached between two ingest runs;
  - on an append table, a new column's fill (existing rows stay NULL; a warning);
  - DDL between a resync's snapshot and the next ingest read is covered by the snapshot.
  After such DDL, use the "Resync" action on the table.
- **A dropped column is kept, not removed,** once dropped-column handling is active
  ([tables.md](tables.md#source-ddl)): it stays in the mirror with each row's value at the
  drop. A row deleted (before or after the drop) and inserted again after it may keep its
  old value or read NULL, depending on how apply batched the two. A resync builds the mirror without it.
- **A rename onto a just-dropped name can read as a drop.** pgoutput carries no column
  identity, so `DROP COLUMN a; RENAME COLUMN b TO a` with no write between them, `a` and
  `b` side by side and of the same mirror type, looks like "b dropped": the mirror's `a`
  then mixes `a`'s old values with `b`'s. The same holds for a shift of names along
  neighbouring columns ending in a drop. After such DDL, use the "Resync" action on the table.
- **Renaming an excluded column holds the table.** Column exclusion follows a column by its
  number in the source catalog. A rename of an excluded column, or any change ingest can't
  match against the catalog, hides every column except the key from then on and holds the
  table. One sequence can still slip past that check: several renames and a drop and re-add
  of an excluded column (at least five DDL statements) completed while ingest is behind,
  which can be hours after an outage. Don't rename excluded columns on a captured table.
- **`ADD COLUMN ... DEFAULT`** holds a keyed table at the catalog check (`needs_resync`)
  instead of leaving existing mirror rows NULL; an append table's rows stay NULL (a
  warning). The "Resync" action fixes it.
- **Neither table command alters the publication.** The DBA adds or removes tables
  there; a table missing from it is refused (by the "Enable" action) or held (`unpublished`).
- **Deletes are hard deletes** in the mirror unless the source or table uses soft deletes
  ([tables.md](tables.md#soft-deletes)).
- **Primary-key updates under the default replica identity:** an update that changes a row's primary key while
  leaving one of its large (TOASTed) values unchanged holds the table (`key_change_ambiguous`), and a resync
  running at that moment fails and has to be started again. Tables whose primary keys change should use
  `REPLICA IDENTITY FULL`.
- **Keyless tables are insert-only** (append mode): an UPDATE holds the table, and a DELETE
  holds it unless `ignore_deletes` is set.

## Backfill

- **Rebuilds run a few at a time.** On a source with the
  [rebuild queue](operations.md#the-rebuild-queue), two run at once unless `[backfill]
  concurrency` in the deploy file says otherwise (1 to 4), and only one of them can be the copy
  of an insert-only table. The rest wait in the queue.
- **DDL during a backfill.** Staging columns come from the catalog when the
  generation starts. A logged schema version during the backfill that lacks one of those
  columns fails the generation, because a column added before the start cannot
  be told apart from a drop. Run it again once ingest has passed the DDL.
  Columns added after the start arrive additively through catch-up, with the same
  `ADD COLUMN ... DEFAULT` caveat as apply.
- **Chunk reads** use a read-only transaction with a server-side cursor. They
  stop at `chunk_rows` or `max_chunk_bytes` of UTF-8 text (default 64 MiB), under
  `chunk_timeout_seconds` (default 600 s). A timed-out chunk read propagates and
  retries; it does not fail the generation.
- **A backfill's retention pin stays at its start until it publishes,** so the change log is
  retained for the whole backfill.
- **Catch-up can run out of MotherDuck memory.** Catch-up folds on MotherDuck, and units are
  never split, so a very large unit costs MotherDuck memory. An out-of-memory error fails the
  generation: use the "Resync" action on a larger MotherDuck instance, or when the source's write
  load is lower.

## Apply

- **Key tracking costs at most one ingest run of freshness.** Apply stops at the
  last boundary at which ingest confirmed the key, normally the end of the latest
  ingest run. If an ingest run dies after a flush but before its end-of-run key
  check, apply stalls at the previous confirmation until the next ingest run;
  that is safe, but visible as no progress. A key changed and changed back
  between two ingest key reads is not observable by sampling.
- **Some batches are folded in the Flight.** Most batches fold on MotherDuck. A batch with a
  key change, a malformed image, several schema versions or a quarantined unit is folded in
  the Flight, with memory proportional to its events and payload size, bounded by
  `max_batch_bytes` of payload text plus parsing overhead. A single unit larger than that is
  still read whole.
- **Many tables.** Each table reads its own units; sources with more than about 50 tables
  changing at once haven't been profiled.
- **Poison isolation cost.** Isolating a poison unit costs about
  log2(units in the batch) extra MERGEs of up to `max_batch_bytes`, all
  rolled back, before the clean prefix commits.
- **Batch runtime.** The soft runtime is checked between rounds (one page per open
  table, two for a lagging group). A round's MERGEs are not interrupted, so size
  `max_batch_events` so that a round fits well within the Flight's hard limit.
- **`key_changes` is never pruned.** That is fine at the expected rate of key changes.
- **Timestamps after 294247 AD.** PostgreSQL's `timestamp` and `timestamptz` reach 294276 AD; DuckDB's stop at
  294247-01-10. A later value holds the table (`poison`), or fails its backfill. BC values are stored as they are:
  DuckDB shows them as `0044-03-15 (BC)`.

## SSH tunnels

- **One bastion and one database per source**, with no jump chains. The bastion is a single
  point of failure: when it's down, runs fail and capture lags (the slot keeps the WAL) until
  it's back. A drop during a run fails that run, and the next run reconnects.
- **An RDS database in AWS China** (`*.amazonaws.com.cn`) behind a tunnel needs its region's CA
  bundle as `pg_ca_file`: `rds-global` doesn't include the China regions.
- **A silent link between the bastion and the database** (no reset, no FIN) is noticed only by
  the bastion's TCP stack. The Flight's keepalives cover its own link to the bastion. Until the
  bastion gives up, a run can wait up to its runtime limit.

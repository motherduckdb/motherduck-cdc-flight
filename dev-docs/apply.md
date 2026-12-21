# Apply: unit consumers, the folds and the mirror

How apply and backfill read format-2 and format-3 logs and fold them into typed mirrors. The fold rules are frozen: the
two folds (`src/cdc_flight/core/apply/mirror.py` and `src/cdc_flight/core/apply/sql_fold.py`)
change together, and the frozen regions are pinned by `tests/test_docs.py`.

The frozen section below uses the original flat paths for `unit_store.py` and `sql_fold.py`.
Their implementations now live in `src/cdc_flight/core/log/unit_store.py` and
`src/cdc_flight/core/apply/sql_fold.py`. See [the change-log contract](log-format.md)
for the current format documentation.

<!-- frozen:apply-consumers begin -->
## Format 2: unit consumers

Apply, ApplyRun and Backfill read the format-2 log: complete **units** of grouped
commits, through `UnitReader` (`src/cdc_flight/unit_store.py`). The fold's semantics,
the MERGE, generation and publication algorithms below are unchanged. What is read,
where a checkpoint may land, and (for apply) where the fold runs differ: see
**Where apply folds**. `apply2.Apply2` and `backfill2.Backfill2`
remain as aliases of ApplyRun and Backfill. The format itself is described in
[phase1.md](log-format.md).

**Format-1 stores are refused.** Every consumer checks the store's `protocol_v2`
record first (`Apply.check_format`, read-only). A store without it, or with an
unknown format, raises `SourceMismatch("unsupported source protocol; recreate and
re-backfill")` before any mirror DDL or write. Nothing migrates a format-1 store.

**Cuts.** A checkpoint (`applied_through_lsn`, a generation's `catchup_lsn`, a
retention pin) is only ever the recorded epoch start (`source_epochs.start_lsn`) or
the end of a complete unit. The retention layer refuses any other position, and any
position at or below the floor. A table's first position is its epoch's recorded
start (`Retention2.initial_cut`), never inferred from a unit inventory that
compaction may have pruned.

**Reads.** Each batch is a page of contiguous complete units after the table's
checkpoint, below the durable high read in the same statement as the retention
floor. A page stops at a unit boundary, at `max_batch_events`, at `max_batch_bytes`
of ledger bytes or at 512 units. One unit larger than the caps is still read whole.
A gap, overlap, incomplete unit or a unit straddling the high fails the read rather
than skipping. A read whose history went below the retention floor becomes a
`needs_resync` hold for apply, or a failed generation for backfill. Expiry holds
a mirror before releasing its pin. On the Python fold, frames are decoded to the
same event dicts that format 1 produced, so the fold sees identical input. A format-3
frame's EXCLUDED cells (exactly at its exclusion set's columns; anywhere else the image
is malformed) are read as excluded: they never set a value.

**Where apply folds.** `ApplyRun` decides per table and page, inside its read:
- **The SQL fold** (`src/cdc_flight/sql_fold.py`), the default. One plan statement
  over the page's frames returns `frames()`' checks (position, retention floor,
  per-unit counts and gaps over the whole page, unknown record kinds, in that order)
  and the decision inputs: event and commit counts, the schema versions, key
  layouts and exclusion sets, the first blocking event and the first key change. The MERGE's source then
  folds the frames in SQL where they are stored, so no frame reaches the Flight. The
  baseline precheck is the MERGE's own `WHEN NOT MATCHED ... THEN ERROR` clause, and for
  a soft-delete table its `WHEN MATCHED` clause on a row marked deleted, mapped
  to the same `needs_action` hold. Same round trips as the Python fold: the plan
  statement takes the frames read's place. A soft-delete table's page folds on the SQL
  fold too: its plan facts are unchanged, and the delete rows carry values.

  The plan is per page, not per table. The first table of a run to plan a page reads
  its descriptors and runs one batched statement (`page_plan_sql`): the page's checks
  plus one row of facts per run table that has events there. Every later table planning
  the identical page (the Python fold's page key: units, digests, high, binding, config
  revision) takes its row from the run's plan cache. Each table still runs its own
  `units()` (its floor check), and decides from its own state: quarantine skips,
  descriptor, key layout and `reconcile` against its own mirror columns. Relations that
  aren't the run's tables are never judged. Between the cached checks and a later
  table's MERGE, that table's retention pin (at its checkpoint, below the page) keeps
  compaction from dropping the page. A planner or engine-capacity error from the batched
  statement makes each table plan alone with the per-table statement (`plan_sql`).
  Each table's MERGE still scans the page for its own frames: frames are stored in
  commit order, so every row group spans every table and `relation_id` can't skip any.
- **The Python fold** (`mirror2`/`mirror.fold`, a staged MERGE), per batch, whenever
  the plan rules the page out of the common case: a quarantined unit in the page, a
  blocking event (non-value key cell, incomplete insert, TRUNCATE of the table,
  unsupported op), a malformed image, a key change (the whole page, not a unit cut),
  more than one schema version or key layout, a key layout other than the mirror's, an
  exclusion set other than the generation's (or one its frames haven't shown yet), or
  a `reconcile` refusal. It holds, bisects poison and quarantines exactly as before. A
  data error from the SQL MERGE is bisected on this path, so poison holds are identical.

Backfill catch-up folds the same two ways, per batch (Backfill generations, step 4).

The two folds implement one contract (the fold rules below). `tests/test_sql_fold.py`
(seeded event sequences, staged rows compared exactly, plus mutants) and
`tests/test_sql_fold_e2e.py` (the same wire applied both ways, mirrors and state
compared) hold them equal; `CDC_TEST_SQL_FOLD_SEEDS` and
`CDC_TEST_SQL_FOLD_E2E_SEEDS` lengthen them. Change `mirror.py` and `sql_fold.py`
together.

**Holds, poison and quarantine act on whole units.**
- A blocking event holds the table before its entire unit. `blocked_commit_lsn`
  still names the commit, as a diagnosis; `blocked_unit_start_lsn` (written in the
  same statement) is the hold's position, and the checkpoint and pin stay at the
  unit's start.
- Poison isolation bisects by units, so the poison unit is held whole and every
  unit before it commits.
- Quarantine skips one whole unit for one table and generation. The operator
  confirms `QUARANTINE <table> UNIT <epoch> <start>..<end>`. The guarded
  transaction checks that the unit's end, digest and member count still match what
  was previewed, then records the skip and returns the table to `live`. The
  checkpoint stays at the unit's start; the next apply skips the unit for this table
  and advances through its end. Other tables still apply the unit.

**Backfill: L and H.** L, the generation's pin and snapshot position, is the
durable unit cut when the generation starts. H is the end of the complete unit that
contains the generation's end marker, so the marker's unit-mates are part of
catch-up. Catch-up replays whole units in `[L, H)`. A block, a key change, a
dropped history or a missing pin during catch-up fails the generation; it never
skips.

**Key changes activate at unit boundaries.** Ingest queues a key observation in
`tables.pending_keys_v2` while a unit is open, and leaves `key_checked_lsn` frozen
at the prior verified cut. Apply stops at that frozen cut. When the unit closes,
the queue becomes key versions (`key_changes`), each with its cut, and the table
holds `needs_resync`. The Dive's pending-key holds show the queue (reason
`key_change_pending`, its count, the frozen cut and the first observation).
Reclaiming payloads may keep the endpoint metadata that proves a referenced key
cut, but that metadata grants no read or pin at or below the floor.

**`held_day`.** A pin's `held_day` (compaction status, the Dive's Tables and
Retention) is the first sealed day still holding data that the pin has not read.
It can differ from the physical day compaction keeps only so that a unit's end
stays a valid position.
<!-- frozen:apply-consumers end -->

## Catalog checks

Some DDL changes rows without writing WAL for them. Ingest catches it from the source
catalog, at each run's end read:
- **One statement per read for every table** (`preflight.catalog_facts`; the start read
  needs only the keys). It returns the key, the primary key constraint's OID, the leaf
  set (a count and digest), the relfilenode, the live columns and those with
  `atthasmissing` (a partitioned table's from its leaves). Locally (PG 13/16/18), the end
  read takes about 2 ms for 9 tables and 3–4 ms for 50, against 2.5 and 12–13 ms for the
  per-table reads it replaces. It grows with a managed partitioned table's leaf count: a
  200-leaf root adds about 10 ms on PG 13/16 (3 ms on PG 18).
- **The facts are compared with `tables.catalog_state`**, which is written only when it
  changes (one batched UPDATE): nothing is written in the steady state. The first read
  after the release adopts what it finds and holds nothing.
- **Hard signals hold the table at the last verified cut,** through the key-change
  queue: the same key columns are queued as a key observation, so it activates as a key
  change (`needs_resync`) and apply never passes the cut. Its reason
  (`key_changes.reason`) is the hold's detail. The signals:
  - the primary key constraint was replaced, on a table keyed by its primary key;
  - a partitioned table's leaves changed;
  - a new column whose existing rows read a stored default (`atthasmissing`);
  - a new column while the table's file changed (a volatile default rewrote it).
- **A relfilenode change alone is a warning** (VACUUM FULL, CLUSTER, TRUNCATE, a
  same-type rewrite): logged and counted (`catalog_warnings`), never held.
- **While a key change or hold is in flight,** the stored facts are refreshed, unjudged:
  its resync covers that DDL, and one DDL never holds twice.
- **Append tables** have no key gate. A partition change writes a reasoned key change at
  the run's durable boundary, and apply holds the table `needs_action`; start-from-log
  starts past every hold cut at or before its start (`passed_catalog_version`). A new
  column's fill is a warning only.
- **Type identity** is checked by reconcile, not here: see the DDL matrix. Before
  deploying the release that adds it, `cdc-flight-tables types` lists every mirror column
  whose stored source type differs from the source's current one; resync each table it
  lists as `holds`, or `accept-types` it.

## Page-major schedule

One apply run steps its tables a page at a time, in rounds, rather than draining one
table before the next. Before, a first table with a backlog could use the whole run.

- Each table opens first: the head shortcuts that need no lease (missing, needs action,
  awaiting a generation, not live, busy, idle), then its apply lease, taken once for the
  run (lease 900 s, runtime 540 s). A table that finishes (caught up, held, busy, capped)
  writes its runs row and releases its lease at once.
- In a round, the open tables are grouped by checkpoint and stepped top-down. The top
  group pages up to the round's confirmed position, read once per round by its first
  table, so a commit mid-round never splits a page. Each lower group pages up to the
  next group's checkpoint as it stands after that group's step, with up to two steps.
  It gains a page a round on the group above and never passes it. Once it lands, the
  two groups are one, and every page they share is planned and read once per run. A
  table's own key limit (a pending replica identity change) still caps its pages.
- Every group below the confirmed position steps each round, so no table waits for a
  laggard. A page key includes its high, so groups share pages only once merged.
- A round starts only if the previous round's length still fits before the deadline
  (the first round always runs, unless the deadline has passed), and a round once begun
  is finished. A run overruns its runtime by at most one round, bounded by the Flight's
  `max_runtime_sec`. The run logs its round count and longest round.
- An unexpected error closes every open table (its committed pages kept, `capped`, the
  lease released) and is raised. The failing table writes no runs row, as before.

The page plans (SQL fold) are kept for the run, one per checkpoint group. They hold no
frames. The Python fold's frame cache below still holds one page.

## Mirror contract

Everything apply writes is in the source's mirror database, except retention
pins. Each MERGE, any additive ALTER, the checkpoint and the table's fencing guard
commit in one transaction there. The change log in `cdc_internal` is only read;
pins are written there in separate transactions (see Retention).

| Object | Contents |
| :---- | :---- |
| `<mirror>.<schema>.<table>` | Typed columns in source order with appended additions, `_cdc_commit_lsn UBIGINT`, `_cdc_updated_at TIMESTAMPTZ` (source commit time) and `PRIMARY KEY` on the registered replica identity. A soft-delete table adds `_cdc_deleted` and `_cdc_deleted_at` (Soft deletes). |
| `<mirror>._cdc.apply_state` | One row per relation: generation, epoch, `applied_through_lsn` (transaction-end LSN), mirror column list, state, held reason and blocking commit, and the apply lease (`token`, `holder`, `expires_at`, `guard`). |
| `<mirror>._cdc.generations` | One row per generation: mode (`log`, `log_incomplete` or `snapshot`), pin LSN L, marker end LSN H, state, and for snapshots the staging table, columns, resume key, chunk and row counts, catch-up checkpoint and lease. |
| `<mirror>._cdc.backfills` | The active snapshot generation per relation (at most one). |
| `<mirror>._cdc.runs` | Diagnostic outcome per run and table. Safe text only. |

The mirror table is created from the first applied schema version, in the same
transaction as its first MERGE. Source columns beginning with `_cdc_` are held as
`needs_action`.

Types follow the design's type mapping ([design.md](design.md#type-mapping)). Values remain PostgreSQL text in the log and are
cast inside the MERGE, so a value the mirror type rejects fails the transaction.
In detail:

- **Type mapping revisions.** Each generation records its revision
  (`generations.type_mapping`, copied to `apply_state.type_mapping`; NULL is 1), fixed when
  it starts (`apply.types_for`): revision 2 (native) once every stamped Flight records
  `NATIVE_TYPES`, unless the owner's resync asked for text (`CDC_TYPES=text`); else 1. A
  mirror never changes revision: reconcile, the SQL path, backfill's catalog and
  `type_identity` all map under the mirror's own revision, and a column keeps a stored
  revision-1 type (`mirror.kept_dtype`: one an older build added, or a source retype to a
  natively mapped type, which goes through `type_kept` as in revision 1).
- **Revision 1 (text):** arrays, `uuid`, `interval`, network types, enums, domains, ranges
  and unknown types are stored as their PostgreSQL text form. Arrays are not converted to
  JSON.
- **Revision 2 (native):** `uuid` is `UUID`, key or not (PostgreSQL prints one canonical
  text per value, so the folds' text grouping still matches the typed key). Outside the
  key, `interval` is `INTERVAL` and one-dimensional arrays of mapped element types are
  LISTs; in the key they stay text (interval equality normalizes, as float `-0` does).
  `cast_sql` parses PostgreSQL's interval output (IntervalStyle `postgres`, pinned by the
  binding) and array output strictly in SQL, the same expression in both folds, backfill
  and append: months, days and microseconds stay apart; a bare `NULL` element is NULL and a
  quoted `"NULL"` is the string. A value that doesn't fit (a multi-dimensional array,
  non-default bounds, an infinite interval) fails the cast: a hold, whose detail names the
  "Resync" action with text types. Everything else is as revision 1.
- `numeric` without a typmod, or with precision above 38 or a negative scale, is
  `VARCHAR` text. Inference from observed values (DECIMAL(38,s)) is not
  implemented.
- Preflight checks the regular **and** the replication session, because DSN
  options can differ between them. It requires `DateStyle` ISO, `bytea_output=hex`
  and `extra_float_digits >= 1`; below 1, float output is lossy. Casts never guess
  another style.

<!-- frozen:apply-float-keys begin -->
- **Float keys fold by canonical value.** PostgreSQL prints float `-0` as `-0`, but its
  unique index, like the mirror's typed MERGE, treats it as equal to `0`. Both folds
  (`mirror.fold` and `sql_fold.fold_sql`) group a key column of mirror type `DOUBLE`
  (`float4`, `float8`) by its canonical text, `-0` → `0`, and write that value. So a
  `-0` key is stored as `0`: equal under every comparison, without the sign bit. Every
  other text is its own key (one text per value under the bound `extra_float_digits`;
  `NaN` is one key), a non-key float keeps its `-0`, and a text key `'-0'` stays a
  distinct string. The plan statements still compare key texts, so an update from `0`
  to `-0` counts as a key change there and that batch takes the Python fold, which
  applies it in place. The stored frames keep the source text.
<!-- frozen:apply-float-keys end -->

- Values PostgreSQL accepts but the mirror type cannot hold are poison: they hold
  the table rather than coerce. Examples are `NaN` or `±Infinity` in
  `numeric(p,s)`, and timestamps after DuckDB's 294247-01-10. A BC date or timestamp
  is stored as its astronomical year (`cast_sql` rewrites PostgreSQL's `… BC` text,
  Y BC → 1 − Y).

<!-- frozen:apply-protocol begin -->
## Apply protocol

For each configured table with state `live`, apply takes the table's lease. It
updates the same guard column as every later guarded write, so a stale worker
cannot commit. Then it repeats:

1. Read the source epoch and durable ingest checkpoint `H` from `cdc_internal`. The
   log below `H` is immutable. An epoch change holds the table as `needs_resync`.
2. Read the page of complete units starting at `applied_through_lsn`, which is
   the epoch start or a unit end (see Format 2: unit consumers). Units are
   contiguous, so nothing is read twice and nothing is skipped; within a unit,
   commits keep their order, including a commit whose LSN equals the previous
   commit's end.

   The page is capped at unit boundaries by `max_batch_events` (default 100,000),
   by ledger bytes (`max_batch_bytes`, default 256 MiB) and at 512 units. One
   larger unit is still applied whole. Every unit must be complete, with its end at
   or below H.
3. Reconcile each step in event order: a schema version and its frames' exclusion
   set. First the step's excluded columns: a live column the step newly excludes is
   dropped from the mirror whatever the dropped-columns setting (so is a retired
   column of that name), and joins the generation's set; a column of the set that the
   generation's frames have shown excluded and that comes back with values holds the
   table as `needs_resync`. The generation's excluded columns are then left out of the
   step, and are never mirror columns. Identical columns and appended
   columns are accepted. Varchar widening is accepted because the mirror type is
   unchanged. A renamed or retyped column, or a changed replica identity, holds the
   table. A dropped column holds it too, unless dropped-column handling is active
   (the release level, see Dropped columns) and the step is an unambiguous drop: the
   dropped columns are then retired, or removed under the table's remove mode. With it
   active, a retired or removed column back in a step that drops nothing is a new
   column, and a step the owner mapped (map-columns, for that schema version) is
   accepted as mapped: each missing column renamed to a new one or dropped.
4. Fold events in `(commit_lsn, event_ordinal)` order into one image per key.
   SQL NULL, unchanged TOAST and a column absent from the event's schema version
   are distinct; an excluded cell sets nothing. Unchanged cells inherit from an earlier image in the batch, then
   the FULL old image, then the existing mirror row. A changed key deletes the old
   key and upserts the new one; a TOASTed key unchanged on the new tuple is
   recovered from the FULL old image. A key-only old tuple is used only for its
   key cells, because pgoutput sends NULL placeholders for its other columns.
   A column retired in this batch folds like any cell, but is known only where an
   event of a version before its drop set it; completeness is over the live columns
   only. A retired column re-added in this batch is absent from the events of the
   versions before its return; a column the owner mapped as renamed is read under its
   new name in the events of the versions before the mapped one.

   **Soft deletes** (a table with the flag columns, see Soft deletes): a delete image
   keeps the row's last known values: an earlier image's in the batch, each cell replaced
   where the FULL old image has one; unknown cells stay unknown. A changed key's old key is such a delete image,
   carrying the values before the change.
5. Stage images as Parquet (the Python fold), or fold in the MERGE's source (the SQL
   fold, format 2's default; see Where apply folds), then in one mirror transaction:
   guard, DROP each column the batch excludes or removes (remove mode), RENAME each column a
   mapping renames (dropping a retired column of the new name first), create the table,
   or ADD each column not in the stored list (by name; a re-added retired column is
   dropped and added again), verify every partial
   image has a mirror row, MERGE (delete, update known columns, insert complete
   images; a column retired in this batch is written only where known), and advance
   the checkpoint by compare-and-set on generation, epoch and the previous checkpoint.

   **Soft deletes:** a table turning hard first loses its rows marked deleted, in a
   guarded transaction of its own; then the flag columns are added or dropped after the
   table's other DDL. The MERGE updates a matched delete's known columns and sets
   `_cdc_deleted` true, `_cdc_deleted_at` to the delete's commit time, `_cdc_commit_lsn`
   and `_cdc_updated_at`; it inserts an unmatched delete as a tombstone, unknown columns
   NULL (the one insert of an image that isn't complete); a complete upsert onto a
   tombstone writes every column and clears both flags. The precheck verifies every
   partial image has a **live** mirror row: a row marked deleted fails it as a missing
   one does.

A table with no events in the range still advances to `H`. Rerunning any range
yields the same mirror: a crash before commit changes nothing, and a lost commit
response leaves a checkpoint that makes the retry a no-op. The one exception is
a retired column's value on a key inserted again after the column was retired,
having been deleted earlier (before or after the retirement): it depends on
whether the delete and the insert fold in one batch.
<!-- frozen:apply-protocol end -->

## Dropped columns

From release level `COLUMN_RETIRE` (`src/cdc_flight/core/ops/releases.py`), apply handles a dropped column
without a resync. It is active only once every stamped Flight command (apply,
backfill, table-action, table-membership, quarantine) runs that level or later, or
is declared not deployed; below it every dropped column holds as before. Apply reads
the level each step (`Apply.head`). `deploy_flights.py --apply` records each deployed
command's level after a clean read-back (`releases.record_deployed`), as that Flight's
first run would; each run records its own. A run of an older build (one that started
before the deploy, or a rollback) records its lower level and closes the gate again until
that command's next run at the new level (fails closed). A run already executing when the
deploy records its level keeps running the old code until it ends, so the gate can be
open while it finishes; that overlap is the same as any rollout's, and each command's
old code holds or errors on a change it doesn't know rather than writing it.
Below the level, a lost column's hold names the way out (redeploy, then the "Retry"
action; or the "Resync" action).

- **An unambiguous drop** (`mirror.reconcile`, per step, in event order): columns
  are lost, no column name is new in the same step, the survivors keep their relative
  order, mirror type and kept source type, and no key column is lost. Several columns
  in one step count as one drop. A drop together with a new name may be a rename, so
  it holds `schema_changed`.
- **Retired:** the column leaves `apply_state.columns` for
  `apply_state.retired_columns` (JSON, scoped to the generation, so a new generation
  starts with none), and stays in the mirror table. No later update writes it. A key
  first inserted after the drop gets NULL. The page holding the drop writes each key's
  last pre-drop value, so the frozen value is the source's at the drop.
- **Not page-cut invariant for one case:** a key inserted again after the drop,
  having been deleted earlier (before or after the drop), gets NULL when the delete
  and the insert fold in different batches, and keeps the mirror row's value when they
  fold in one (both folds net them to an update of the row still in the mirror). This
  is the carve-out in the rerun rule above. Every other cell is the same under any
  page cuts (`tests/test_column_retire.py`).
- **Order:** every ALTER of the mirror table (ADD, and the DROP of a re-added
  column) runs before any write to it in the batch's transaction. Local DuckDB
  refuses to commit an ALTER after a write to the same table; MotherDuck accepts it,
  but apply never relies on that.
- **An untracked mirror column:** a new source column whose name is already a
  physical mirror column that is neither live nor retired (added by hand) holds
  `schema_changed`; apply never adopts it.
- **Below the level after activation** (a stamp fell back): a retired column back at
  the source holds `schema_changed` instead of being folded into the frozen column.
- **Remove mode:** what a dropped column becomes is the table's setting
  (`apply_state.dropped_columns`, set by the table-action `set-dropped-columns`), else
  the source's default (the deploy file's `[apply] dropped_columns`, baked into the
  apply and table-action stubs: `src/cdc_flight/core/apply/drop_mode.py`), else retire. Under `remove`, an
  unambiguous drop runs `ALTER TABLE ... DROP COLUMN` in the batch's transaction,
  before any write; the page holding it folds over the live columns only, so a pre-drop
  value in that page goes with the column. If the mirror refuses the DROP (an index
  depends on the column), the batch rolls back and the table holds `drop_failed`. The
  column is recorded under `retired_columns`' `removed` list. Remove mode has no
  carve-out. Changing a table's setting affects later drops only.
- **An owner's mapping (`map-columns`):** a step that loses a column and isn't an
  unambiguous drop holds `schema_changed`; `apply_status.schema_diff` shows its missing
  and added columns. The table-action `map-columns` records the owner's answer in
  `_cdc.column_maps` for that step (its generation, schema version and first commit: a
  later change that lands on the same content-addressed version is never answered by
  it, and holds again): each missing column
  renamed to a new one, or dropped (retired or removed: its mode, else the table's).
  The action writes nothing else; its dry run folds the blocked unit with the mapping
  exactly as apply will, so a mapping that doesn't fit is refused there. On the next
  Retry, reconcile accepts the mapped step (`mirror.ColumnMap`): a renamed column keeps
  its place and values under the new name (`ALTER TABLE ... RENAME COLUMN` in the
  batch's transaction, before any write), and the blocked unit's events of earlier
  versions are read under the new name. A rename onto a retired column's name drops
  that column first. A key column can't be renamed or dropped, and a rename never
  changes the type. Each rename gets a `column_renamed` runs row. An older build ignores
  `column_maps` and holds as before.
- **Back alone:** a retired name reappearing in a step that loses nothing is a fresh
  ADD COLUMN: the physical column is dropped and added again (existing rows NULL), and
  it leaves `retired_columns`. Back together with another column's loss, it holds, and
  `map-columns` answers it.
- **Which fold:** a page that changes the column set (a column lost, or a retired
  one back) folds in Python (`sql_path.decide` falls back as `column_set`), even a
  single-version page that starts at the drop; later pages take the SQL fold, which
  never writes a retired column.
- **Append (insert-only) tables:** a drop holds as before (`append_batch` reconciles
  without dropped-column handling); not in this release.
- **Backfill catch-up** doesn't retire: a drop during a resync's catch-up fails the
  generation, as before, and the retried resync snapshots the new schema.
- **Residual misdetection** (no attnum in pgoutput): a shift of names along
  consecutive columns of the same mirror type ending in a drop (`DROP a; RENAME b TO
  a` between two writes) reads as a drop of the last name. See limits.md.

## Type widening

A column retyped at the source can change its mirror column in place, values kept, instead of
holding the table (`core/apply/schema_policy.py`, `TypeMapping.widen`).
- **Which changes:** only where the mirror type changes and the old values' cast into the new
  type equals what the source now holds, under any session settings of the `ALTER`. For
  PostgreSQL (`sources/postgres/types.py`, `type_widens`, probed on both type mapping
  revisions):
  - a numeric with no fewer digits before or after the point;
  - an integer to a numeric that holds it;
  - a numeric or integer to unconstrained numeric (a `VARCHAR` mirror column);
  - date to timestamp;
  - integer, numeric, boolean, time, uuid, json, jsonb and inet to text or unlimited varchar.
  - Everything else holds as before: dates, timestamps, intervals, floats, bytea and
    revision-2 arrays to text (their text depends on the session or differs), narrowings,
    and any key column (DuckDB refuses to retype one).
  - A change under the same mirror type (a varchar or integer widening, a precision increase)
    isn't a widening: `type_kept` decides it, as before.
- **When:** only once every log reader runs `SCHEMA_FOLLOW` (`releases.schema_follow_ready`,
  read by `head()`) and the table's effective `type_widening` is `in_place`. Otherwise
  reconcile holds `schema_changed` ("changed type"), as before.
- **How:** reconcile (`widen=`) accepts the column with its new type. The write
  (`Apply._columns_ddl`) runs `ALTER TABLE … ALTER COLUMN … SET DATA TYPE` before any write,
  in the batch's transaction with the MERGE and the checkpoint, so a crash before the commit
  leaves the old type and the old checkpoint. Every cell of the page, the old version's
  included, is cast into the new type. If the mirror refuses (a dependency, such as an index),
  the batch rolls back and the table holds `retype_failed`, its detail naming the error by its
  class only.
- **Which fold:** a page across the widening folds in Python (`sql_path.decide` falls back:
  two layouts, or reconcile refusing without `widen`); later pages take the SQL fold.
- **Recorded:** a `column_retyped` row in the mirror's `runs`, and with today's
  `column_renamed`, `column_readded` and `column_removed` rows in `cdc_ops.schema_changes`
  (`Apply.schema_changes`, written by `ops_apply.report_apply` once the batch commits).
- **Backfill catch-up** never widens: the generation fails (its source check sees the
  column's type change, and a page that got further would refuse it too), and the retried
  resync snapshots the new schema.
- **Insert-only (append) tables** never widen: their write has no `ALTER` (`append_batch`
  reconciles without `widen`), so a widening holds as before, whatever the gate and setting.
- **When the History rows land:** `cdc_ops.schema_changes` is written with the run's own rows
  at the run's end, so a run killed before its report leaves them only in the mirror's `runs`.

## Table renames

A table renamed at the source, within its schema and onto a name no other table holds, can be
followed: the existing relabel (`membership._relabel`) renames the mirror table and the registry
row, with no resync, instead of leaving the table held `renamed` for the owner's "Enable" action.
- **Who:** apply decides and asks; the table-membership Flight does it. Apply has no PostgreSQL
  connection and no ingest identity, so it can't take the ingest lease the registry write
  needs; the table-membership Flight has both.
  - Apply (`ApplyRun._follows_rename`), for a table held `renamed`: every log reader at
    `SCHEMA_FOLLOW`, the table's effective `table_renames` `follow`, a keyed table, apply's
    own table list unset (it would still name the old table), and not already asked for this
    hold. The CLI then starts the table-membership Flight (`follow-rename`, its id from
    `cdc_ops.flights`, best effort) and records a `follow_rename_requested` row in the mirror's
    `runs` with the hold's detail. That row stops apply asking again for the same hold for
    an hour (`FOLLOW_RETRY_MINUTES`): a run that ended busy or failed is retried then, and a
    hold with a new detail (another name) is asked at once.
  - The table-membership Flight (`membership.follow_rename`) re-reads every precondition
    itself, never from the request: the registry row held `renamed` with exactly preflight's
    hold text (`core.adapter.RENAMED_DETAIL`) for the OID's live name in PostgreSQL, the gate,
    and the table's setting (its own, else the source default baked into its stub). Then
    `_relabel`, as the "Enable" action runs it: another schema or a name the mirror holds
    refuses. Any refusal leaves the hold; apply asks again once the hour has passed, or at
    once if the hold changes. A relabel ends it: the table is no longer held.
- **Recorded:** a `table_relabelled` row in `cdc_ops.schema_changes` with the old name, written
  with the run's audit copy.
- **Afterwards:** the deploy file's table list (preflight's `CDC_TABLES`) still names the old
  table until the owner updates it: ingest reports the old name as stale and the new one as
  undeclared, as after the owner's own relabel.

## Excluded columns

Column exclusion at ingest (format 3; [log-format.md](log-format.md)) stores an excluded
column's cells as EXCLUDED and keys each frame by its relation's exclusion set
(`exclusion_hash`). Apply's side (`mirror.ExclusionState`, `mirror.exclusion_step`):
- **Each generation records its set** (`generations.excluded_columns`, copied to
  `apply_state.excluded_columns` at publication; generation-scoped JSON with the names and
  the ones its frames have shown excluded). A snapshot's `SELECT` lists the generation's
  columns, which never include an excluded one; a start from the log takes the registry's
  list. Apply never writes a column of its generation's set, whatever the frames hold, so
  frames from before ingest activated a name still carry values that are ignored.
- **A step that newly excludes a live column drops it** before any write of the batch,
  whatever the table's dropped-columns setting: a retired column keeps values, so a
  retired copy of the name is dropped too. The name joins the set, and each drop gets a
  `column_excluded` runs row. A DROP the mirror refuses holds `drop_failed`.
- **A name the frames have shown excluded, back with values,** was removed from the list:
  the mirror has no values for it, so the step holds `needs_resync` (`column_unexcluded`).
  A resync's snapshot waits until ingest's last recorded set no longer excludes it, or
  its catch-up would replay EXCLUDED cells for a column the snapshot captured: until then
  `run_table` returns `waiting_for_ingest` with no generation, and the chain re-triggers
  the start (`CDC_BACKFILL_START=1`; `chain.after_backfill`).
- **Only the Python fold changes a set.** The SQL fold takes a page only when its one
  exclusion set is the generation's and the generation has seen all of it excluded; it
  checks EXCLUDED cells exactly at that set's columns (any other placement is malformed),
  and its layout never names an excluded column. Catch-up folds the same way and records
  a changed set on the generation row (`progress_catchup`).
- Append (insert-only) tables follow the same rules (`append_batch`). An unverified
  widening there excludes every column, and an insert-only mirror is history a resync
  can't rebuild: ingest writes its hold (a `key_changes` row with the reason, cut at the
  widening unit's start) in the same transaction as the widened frames, so apply stops
  before them whether or not the run reached its end read.
- While an unverified widening stands (the registry's `exclusion_widened`), no new
  generation starts (resync, start from the log): the owner confirms the list first.

## Soft deletes

In soft mode a source DELETE keeps the mirror row and marks it deleted (a tombstone)
instead of removing it (`src/cdc_flight/core/apply/deletes_mode.py`).

- **Columns.** `_cdc_deleted BOOLEAN DEFAULT false` and `_cdc_deleted_at TIMESTAMPTZ` (the
  delete's commit time, NULL on live rows), physical after the mirror columns and never in
  `apply_state.columns`, like `_cdc_commit_lsn`, so reconcile never sees them. DuckDB
  can't ALTER-add a NOT NULL column, so `_cdc_deleted` has no constraint; every write
  sets it. A table is soft exactly when its mirror has the columns: head reads them with
  its one statement.
- **Setting.** `apply_state.deletes` (`hard`, `soft`, NULL: the source's default), set by
  the table-action `set-deletes`; the source's default is the deploy file's
  `[apply] deletes`, baked into the apply, backfill and table-action stubs (the
  dropped-columns pattern; backfill resolves the setting for a new generation's staging). An append table is never soft.
- **The gate.** The setting takes effect only once every log reader records
  `releases.SOFT_DELETES` (8) or is declared not deployed (`releases.deletes_ready`). Below
  it a table keeps what it has: no columns are added or dropped.
- **One-way.** Before a table first gets the columns, apply (or backfill) raises the
  store's `min_reader` to `SOFT_READER` (5) in a log-store transaction of its own, so an
  older build, which would delete tombstones and revive rows without clearing the flags,
  refuses the store. It's never lowered.
- **Switching.** Hard to soft: apply adds the columns in its next write transaction,
  before the MERGE; rows deleted earlier are gone. Soft to hard: the rows marked deleted
  are removed in one guarded transaction, then the columns dropped in the next (DuckDB
  can't ALTER a table a transaction has already written). The action does both at once;
  apply finishes a switch the source's default made, or one interrupted between the two.
- **Folds.** Step 4's and step 5's soft paragraphs above. The SQL fold's delete row
  inherits only since the batch's previous delete of its key (`prev_del`), as the Python
  fold's delete image takes the previous upsert's values; a key change falls back to the
  Python fold as always. One live-row predicate (`deletes_mode.LIVE`) serves the Python
  precheck, the SQL MERGE's refusal and backfill catch-up's deferral. Tombstones don't
  depend on batching: the differential tests compare one batch against many.
- **Resync.** A new generation starts with no tombstones (the snapshot can't contain
  deleted rows). Its staging gets the columns when the table is soft at the start
  (`generations.deletes`); deletes in catch-up mark rows there, and a key deleted before
  its chunk was read leaves a tombstone with only the values its delete carried (just the
  key under the default replica identity). Publish checks the setting again and adds, or
  purges and drops, the columns on staging before the rename.
- **Interactions.** Excluded columns are never mirror columns, so tombstones never carry
  them. A retired column keeps its frozen value in a tombstone; a removed one leaves every
  row. TRUNCATE still holds `needs_resync`. A quarantined unit's deletes leave no
  tombstones.

## Key changes

A REPLICA IDENTITY FULL Relation message flags every column as part of the
identity, so a primary-key change can't be seen in the log. A DEFAULT or INDEX
identity change is caught by `reconcile`. Ingest tracks keys outside the frozen
event encoding, as a monotonic **key version** per table in
`cdc_internal.<source>.tables` (`catalog_key`, `key_version`, `key_checked_lsn`),
plus an append-only `key_changes` history. The key is the one preflight derives:
the replica identity index, else the primary key.

Registration seeds version 0, confirmed at the registered start. Every ingest run
reads the catalog key under its lease, at the start and again after its last
flush:

- **Same key as the current version:** `key_checked_lsn` advances to the
  checkpoint whose captured WAL the read covered.
- **Different key:** a new version is appended. It records `cut_lsn`, the last
  boundary confirmed for the previous version, and `new_from_lsn`, a WAL position
  after the change. A change that is later reverted (A, B, A) is two new
  versions, so it can't masquerade as "no change".

Every mirror records the version it was built under (`apply_state.key_version`).

- **Apply, same version:** apply never passes that version's `key_checked_lsn`,
  and doesn't advance while it's unconfirmed.
- **Apply, newer version:** apply stops at the next version's `cut_lsn` and holds
  the table `needs_resync`.
- **Backfill:** builds under the current version and catalog key, refuses to
  start until ingest has recorded that key and passed its `new_from_lsn`, and
  before using H requires the version unchanged and confirmed through H.
  Otherwise it waits (`waiting_for_ingest`) or fails.
- **`start-from-log`:** refuses once any key change exists, because part of the
  log is under another key.

The registered key that ingest projects into `old_key`/`new_key` stays fixed, as
Phase 1 requires. On format 2, a key observed while a unit is open is queued and
becomes a version only at the unit's end (see Format 2: unit consumers), so every
`cut_lsn` is a unit end.

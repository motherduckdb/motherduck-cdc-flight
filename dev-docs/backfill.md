# Backfill generations (DESIGN Protocol 2)

A generation never merges into an existing mirror. It builds
`<schema>.<table>__gen_<id>` from scratch, so a resync also removes rows the source
deleted while they went unobserved. The `generations` row holds its state and
progress, under its own lease (the same guard-column pattern as apply). A
`backfills` row per relation, inserted in the start transaction, allows at most
one active generation per table.

1. **Start:** in one mirror transaction, record the generation at the durable
   ingest checkpoint L (`pin_lsn`), with the staging columns and the current key
   read from the PostgreSQL catalog. Create the empty staging table with that
   PRIMARY KEY and no secondary indexes. Start is refused until ingest has
   recorded the current key (see Key changes).
2. **Snapshot:** read `chunk_rows` rows at a time in replica-identity key order
   (`WHERE ROW(keys) > ROW(last key) ORDER BY keys`). Each chunk's rows and its
   resume key commit in one transaction, with a compare-and-set on the chunk
   count. A kill redoes at most one chunk. Snapshot rows carry
   `_cdc_commit_lsn = L`. Before every chunk, the source columns and key are
   checked against the generation. A dropped, renamed or retyped column, a key
   change, or a renamed table fails the generation instead of retrying forever.
3. **Marker:** after the last chunk, record `pg_current_wal_lsn()` and move to
   `catching_up`. Then write the generation id into the heartbeat table (row
   `backfill:<relation_id>`). Once ingest commits that transaction, H is the end
   of the complete unit containing it. Every chunk was read before the marker, so
   H follows every read. The source is checked again after H is durable.
4. **Catch-up:** fold the logged changes in the whole units of `[L, H)` into
   staging with apply's fold and MERGE, in bounded batches with a `catchup_lsn`
   checkpoint at unit ends. Snapshot reads happened between L and H, so replaying every change
   in that range gives the source state at H. Rows untouched in the range keep
   their snapshot values, and the last change wins for every other key.

   Each batch takes apply's SQL fold (Where apply folds): the per-table plan
   statement (`plan_sql`), then one MERGE into staging whose source folds the
   frames where they are stored, so no frame reaches the Flight. The decision is
   apply's (`sql_path.decide`), against the staging columns and the generation's
   key. In place of the Python path's key check, a row-free check on the page's
   descriptors sends any page with a descriptor of another key layout to the
   Python fold. The Python fold takes every batch the plan rules out (TRUNCATE in
   `[L, H)`, several schema versions or key layouts, a key change, a blocking
   event, a `reconcile` refusal) and fails the generation exactly as before.
   - A data error from the SQL MERGE, or its baseline clause, rolls the batch back,
     and the same page is redone once on the Python fold, whose outcome stands. So
     a failed generation's `detail` is the Python fold's. The redo runs only for a
     page of at most 128 MiB of ledger bytes (apply's page cache bound). A larger
     page fails the generation with `<error> in catch-up (SQL fold) units L..H`
     instead, since reading it into the Flight could run out of memory there,
     which no generation state would record.
   - A MotherDuck out-of-memory error on the plan or the MERGE fails the generation
     (operations.md, Backfill catch-up).
   - **Under the default replica identity** (past `releases.IDENTITY_DEFAULT`): snapshot chunks are separate
     transactions, so a row updated with an unchanged TOASTed value and then deleted before its chunk was read
     gives catch-up a partial image for a key staging lacks. Such a key implies a later DELETE in [L, H). The
     Python fold defers it (`Apply._merge`'s `defer`, catch-up only): the image isn't written, its key joins
     the generation's `deferred_keys`, and a later DELETE of the key, or a key change away from it, removes it.
     A deferred key is one the staging table lacks as a live row (`deletes_mode.LIVE`): a soft-delete table's
     tombstone doesn't count. While the set isn't empty, every page takes the Python fold (`fallback:deferred`), since only it clears
     the set. At H, a non-empty set fails the generation with the missing-baseline reason: fail closed. The SQL
     fold is unchanged: its baseline clause refuses such a page, which the Python redo then takes. Apply's
     live path keeps the `missing_baseline` hold.
   - Fencing (`FenceLost`), transaction conflicts, I/O errors and interrupts
     propagate, as on the Python fold; nothing is redone under a lease that may be
     lost.

   Each batch is one mirror transaction either way: the generation guard, the
   MERGE into staging and the `catchup_lsn` compare-and-set.
   `tests/test_backfill_sql_fold.py` runs each catch-up scenario on both folds and
   compares the staging rows, the generation row and the failure reason.
5. **Publish:** take the table's apply lease (if a mirror exists), then in one
   mirror transaction:
   - `DROP TABLE` the current mirror and `RENAME` staging to its name;
   - set `apply_state` to the new generation with `applied_through_lsn = H`;
   - mark the old generation `replaced` and this one `published`.

   Apply then continues from H. If apply holds the lease, the run reports
   `busy_publish` and retries later.

`tests/test_publish.py` proves the publication primitive on local DuckDB and
MotherDuck:
- the PRIMARY KEY survives DROP plus RENAME;
- a concurrent reader sees the old generation until commit;
- an injected failure after the rename rolls back to the old table and state;
- a stale compare-and-set changes nothing, and a concurrent guard write
  conflicts;
- a later MERGE works.

DuckDB refuses to rename a table that has an index, so staging tables never get
secondary indexes. User views over a mirror bind by name and follow the
published table.

| Generation outcome | Effect |
| :---- | :---- |
| `published` | Mirror replaced; the old generation is `replaced`. Fenced writers of the old generation fail their compare-and-set. |
| `failed` | Staging dropped, mirror untouched, reason in `detail` and `failure_code`. Causes: TRUNCATE in `[L, H)`, a schema transition apply would hold, source columns or key changed during the backfill, a value the mirror type rejects, an unmanaged table already holding the mirror's name, or a source epoch change. Run backfill again to start a new generation. |
| `abandoned` | Operator abandonment (`--abandon`), a cancelled request, or a generation the queue replaces. Staging dropped, and the lease is required, so a running worker isn't cut off mid-chunk. |

## The backfill queue

A queue in the mirror database records which tables are to be rebuilt, so work outlives the
run that asked for it. A source uses it once its backfill and apply Flights both run a release
at `releases.QUEUE`; below that, a backfill run handles the one table it's given, and nothing
here applies. The code is `core/backfill/queue.py` (the store), `queue_spec.py` (the request
states as data) and `worker.py` (one run).

### Tables

All in `<source>_mirror._cdc`, created by `queue.initialize`:

- `backfill_requests`: one row per rebuild; asking again reuses a relation's live row, and it
  has at most one.
- `backfill_queue`: one guard row. Every transaction that writes a request updates it first, so
  two writers conflict and one retries. No writer of a guard, request or generation row uses
  `RETURNING`: a `RETURNING` update can lose a concurrent plain update of the same row
  (`tests/test_backfill_queue.py` scans the source).
- `backfill_batches`: what each enqueue call stored, so a repeat returns the same answer.
- `backfill_wake`: when apply last started a worker (Wakeup, below).
- `generations.request_id`, `failure_code` and `cancel_requested`.

### Request states

| State | Meaning |
| :---- | :---- |
| `queued` | Waiting for a worker. |
| `running` | A worker holds its claim. |
| `retry_wait` | A run stopped for a reason that may clear; eligible again after a back-off. |
| `cancelling` | Cancel asked while a worker holds it. |
| `blocked` | A failure or refusal that repeats. Asking again queues it afresh; a blocked request that is over is closed (below). |
| `complete`, `cancelled` | Closed; deleted after 30 days. |

### Claims and slots

A worker claims one request: it takes over an active generation if a new one would be the same
(key version, excluded columns, delete mode and types), and otherwise abandons it and starts
its own. The claim has a token and expires after 15 minutes unless renewed. A slot is a
`running` or `cancelling` request whose claim or generation lease is live;
`[backfill] concurrency` (1 to 4, default 2) limits them, and one append snapshot runs at a
time. A claim also closes what no longer needs a rebuild, and adopts an active generation that
has had no request and no writes for 30 minutes. The generation records its request in the
transaction that creates it, so a cancel that wins first leaves nothing behind. A generation
that can't be ended (its staging table won't drop) records why on its request and is skipped, so
the other tables are still claimed; a run with nothing else to claim fails with that error.

### Blocked requests that are over

A blocked request is closed by the queue, whatever the owner did (`queue._over`): its table is
no longer replicated or it is from an earlier epoch (`cancelled`), or another action has copied
the table since it was asked ("Start from log", a run by hand): `complete` when that copy has the
asked types, else `cancelled` as superseded, its `reason` saying to ask again. A held table's request stays. A claim applies this,
and so does apply after each run, which needs no worker unless a generation is still to be ended.

### Workers

A backfill run takes one request. A run that chains on hands its claim to the next run
(`CDC_BACKFILL_REQUEST`, `CDC_BACKFILL_CLAIM`); a spent token does nothing. A table named by
hand is enqueued first. A run with no table is a chain's
successor (`CDC_BACKFILL_REQUEST`) or a new worker (`queue_spec.WORKER_CONFIG`, which a caller
that has enqueued passes); any other is refused. A worker starts
another when a slot is free and a request is waiting, once it has connected to the source: one
that can't starts nothing. A copy that then fails or is refused still starts one. `CDC_BACKFILL_QUEUE` from an older
release's run is imported as requests.

### Outcomes

A published generation completes its request. A failed one blocks it, with these exceptions:
a generation from an earlier epoch or of a table no longer replicated cancels it, and an
append or read-replica copy that lost its connection or was interrupted is retried once; a copy
refused for want of a free replication slot (`no_free_slot`) waits 5 minutes once before it blocks. A
run that stops without ending its generation (lease busy, stopped chain, a transient error)
leaves the request in `retry_wait`: 1 minute, then 5, 15 and 60 while nothing advances. After
5 lost or unexplained runs with no progress the request is blocked.

### Wakeup

After an apply run (`core/backfill/wake.py`), one worker is started when a claim would find
something to do (a due request, a dead worker's cancel, an orphan generation) and no slot is
in use. `backfill_wake` records each start and doubles the wait from 3 minutes to 1 hour. It
resets only when a backfill moves (chunks land or a request completes), not on a claim: a
claim reads only the mirror, so a run that can't reach the source claims all the same.

### First-copy intents

`core/backfill/intents.py` and `wake.replay_intents`. The registry and the
queue are in different databases, so a membership change can commit and its request can be lost. The intent is a
row in the registry's database (`cdc_internal.<source>.first_copy_intents`), written in the registry
transaction; its `operation_id` is the queue's batch id.

- **Gate:** `releases.FIRST_COPY_INTENT`, for apply, table-action (or declared not deployed) and
  table-membership (`releases.STAMP`). A rolled-back Flight records its lower level on its next run, which
  stops replay.
- **Ended by a change:** every `remove_table`, and every `add_table` that registers, adopts or re-activates
  (the CLI's included), sets the relation's pending intents `obsolete` in its own registry transaction. A relabel
  of a renamed table does not; replay's name check ends that one. A source without the table has nothing to end.
- **Recorded** by the membership Flight's keyed add when the source uses the queue; `batch_id` of its own
  enqueue. A lost or refused enqueue leaves it pending.
- **Replayed** by apply (`wake.after_apply`, before it reads the queue), for pending intents only, in this
  order: gate; source deleting; older than 7 days (`expired`, event `first_copy_expired`); epoch changed; the
  registration changed (removed, renamed, append, another `key_version`); already asked for (a generation or a
  request since the approval: `satisfied`); held or left out of `CDC_TABLES` (wait); else enqueue.
- **Cancel** (`cancel-rebuilds`): the preview lists the intents' operation ids (`intents`). The real run
  consumes each as an empty batch (`queue.cancel(operations=)`), so no later ask stores a request, and cancels
  what the id already asked for, whenever. A preview with intents and no request means "no request by time".
- **`keep_refused=False`** (`queue.enqueue`): a call in which no ask was accepted stores no batch, so the same
  id can ask again. Every other caller keeps the default: a repeated batch id gets the first answer.

### Setup's start

With the queue, `start` stores one request per planned table that has neither a request nor a
published copy, then starts one worker; a table asked for or copied before is left alone, and one
whose only generations failed or were abandoned is queued. It uses no lanes.

### What cdc_ops shows

`core/ops/ops_queue.py` copies the requests to `cdc_ops.backfill_requests`, where the alerts
view, the Dive and `cdc-flight-doctor` read them. The worker, the actions and
table membership copy their changes at once, best effort (Setup's are copied by the worker or
apply); a row never goes back to an older `updated_at`, and apply copies again
whenever the live rows differ, so a lost write is repaired. Alerts use `reason_code`, never
the free-text `reason`.

### Cancel

A request no run holds is cancelled at once, its generation abandoned first. Otherwise it
becomes `cancelling`, the generation is flagged, and the worker abandons it at its next check:
between chunks and catch-up pages, and before publication. The existing mirror is untouched.

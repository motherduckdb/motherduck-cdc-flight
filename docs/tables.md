# Tables: states, membership, held states and source DDL

The states a table moves through, which tables a source mirrors, what holds a table, and what each source DDL change does to its mirror.

## Table states

Each table you replicate is in one of the states below. The diagrams show what moves it between them,
and the table after them shows what the Dive displays in each state and what to do.

### The normal path

```mermaid
flowchart LR
    NE["Not enabled"] -->|Enable| NS["Not started"]
    NS -->|Enable starts a backfill| RB["Rebuilding"]
    NS -.->|Start from log, insert-only tables| LV["Live"]
    RB -->|the backfill publishes| LV
    LV -->|Remove: forced, typed confirmation| RM["Removed"]
    RM -->|Enable again| NS
```

A table the DBA has put in the publication shows as **Not enabled** until the "Enable" action adds
it. That starts it at **Not started**. The "Enable" action needs the table in the publication first.

### When something needs attention

```mermaid
flowchart LR
    LV["Live"] -->|Pause| PA["Paused"]
    PA -->|Resume| LV
    LV -->|apply can't apply a change| NA["Needs action"]
    NA -->|Retry, Confirm type change or Resolve missing columns then Retry, or Quarantine| LV
    LV -->|key or partition change, TRUNCATE,<br/>lost history, new epoch| NR["Needs resync"]
    LV & PA & NA -->|retention expired, when expiry is on| NR
    LV & PA & NA -->|Resync| RB["Rebuilding"]
    NR -->|Resync, or Resync tables that need it| RB
    RB -->|the backfill publishes| LV
```

### With the rebuild queue

A source uses the [rebuild queue](operations.md#the-rebuild-queue) once its backfill and apply
Flights both run a release that has it. Then "Resync", "Start first copy" and adding a table don't
start a backfill at once: the rebuild waits for a free slot, and each arrow into Rebuilding above
passes through this:

```mermaid
flowchart LR
    ASK(["a rebuild is asked for"]) --> P["Rebuild pending"]
    P -->|a slot is free| RB["Rebuilding<br/>(or waiting to retry)"]
    RB -->|the backfill publishes| LV["Live"]
    RB -->|a failure that would repeat| BL["Needs action:<br/>Rebuild blocked"]
    BL -->|ask again| P
    P & RB & BL -->|Cancel queued rebuilds| CX["the table's own state"]
```

A table that was live, paused or held keeps that state underneath until the rebuild publishes. A
cancelled rebuild throws away the rows it copied: a table in its first copy is left with no replica
table, and a table that needs a resync still needs one.

**Your mirror table stays queryable in every state.** While a table is held, paused or rebuilding,
the mirror keeps the rows it had at its last applied change. A rebuild builds a new copy alongside
the old one, and replaces the old one in a single step when it publishes.

| State | What the Dive shows | What it means | What to do |
| --- | --- | --- | --- |
| Not enabled | Not enabled | The table is in the publication, but it was never added. | Use the "Enable" action to start replicating it ([Table membership](#table-membership)). |
| Not started | Needs action (Rebuild pending while its rebuild is queued, Rebuilding once it runs) | The table was added, and its first load hasn't run yet or was refused. | Let the backfill Flight start its first copy, or use the "Start first copy" action (no Dive button yet: ask the agent), or the "Start from log" action for an insert-only table. |
| Rebuilding | Rebuilding | A backfill is loading the table from a snapshot, then catching it up from the change log. | Nothing. If it fails, the table keeps the state it had before, and the Dive shows the error. |
| Live | OK, Stale or Waiting | Apply is keeping the mirror current. **OK:** caught up. **Stale:** further behind than the apply staleness limit. **Waiting:** the source's sync has stopped, and the cause shows on the source. | Nothing for OK. For Stale or Waiting, look at the source. Stale turns into Needs action after 24 hours behind. |
| Paused | Paused | The owner paused apply for this table. The change log keeps its changes, up to the retention limit. | Use the "Resume" action. The Dive shows Needs action when the pause's retention runs out within 24 hours ([retention.md](retention.md#consumer-expiry)). |
| Needs action | Needs action (Rebuilding while its resync runs) | Apply stopped at a change it can't apply safely. The hold code says why ([operations.md](operations.md#hold-codes)). | The hold code's fix, in the table's drawer: the "Retry" action after a repair; the "Confirm type change" or "Resolve missing columns" action, then the "Retry" action; the "Quarantine" action for a poison unit; or the "Resync" action. |
| Needs resync | Needs action, or Rebuild pending after a slot recovery or while its rebuild is queued, or Rebuilding while its resync runs | The mirror can't be caught up from the log any more: its key or partitions changed, the table was truncated, history was lost, the source moved to a new epoch, or retention expired. | Use the "Resync" action on this table, or the "Resync tables that need it" action after a slot recovery. |
| Removed | Not shown | The table was removed. Its mirror and its logged changes are kept. | Use the "Enable" action again to replicate it (it reloads). The "Enable" action adds a table keyed; to add an insert-only table again, ask the agent. |

Retention expires a table only when expiry is on ([retention.md](retention.md#consumer-expiry)).

**Source-table holds.** When the source table is dropped, renamed, replaced or leaves the
publication, or stops being valid for capture, ingest holds it, whatever its state. The Dive shows
Needs action with the reason. These codes are: `dropped`, `renamed`, `replaced`, `unpublished`,
`invalid_kind`, `no_select`, `no_key`, `identity_not_full`, `leaf_invalid`, `publication_filter`,
`append_identity` and `append_partitioned`.

These holds clear by themselves once the source table is valid again. One exception: when a
validation hold clears on a table with a key (`invalid_kind`, `no_select`, `no_key`,
`identity_not_full`, `leaf_invalid`, `publication_filter`), the table moves to Needs resync, because
changes made while it was invalid can't be trusted. A table with a source-table hold can also be
removed with the "Remove" action, without force.

**Hold codes by state** (the full list, with each code's fix, is in
[operations.md](operations.md#hold-codes)):
- **Needs action:**
  - `schema_changed`, `type_changed`, `source_mismatch`, `poison`, `missing_baseline`,
    `incomplete_insert`, `unsupported_change`, `key_cell`, `key_change_ambiguous`,
    `pin_invariant`, `drop_failed` and `retype_failed`;
  - for insert-only tables, `append_update`, `append_delete`, `append_keyed_frames` and
    `partitions_changed`.
- **Needs resync:**
  - `key_changed`, `epoch_changed`, `history_lost`, `truncate`, `retention_expired` and
    `column_unexcluded` (a column the table excludes is back with values);
  - for a MySQL source (not a supported source yet), `zero_date` and `undecodable_text` (a captured value that can't be stored
    exactly: the table stops capturing changes until it's resynced);
  - from the catalog check, `pk_replaced`, `partitions_changed`, `column_default_fill`,
    `column_rewrite` and `unverified_schema_change` (column exclusion's check).
- **Paused:** `paused`.
- **Not started:** `not_started`.
- **Not enabled:** `unmanaged`.
- **Removed:** `removed`.
- **Source-table holds** (any state): `dropped`, `renamed`, `replaced`, `unpublished`, `invalid_kind`,
  `no_select`, `no_key`, `identity_not_full`, `leaf_invalid`, `publication_filter`, `append_identity`
  and `append_partitioned`.

**Insert-only (keyless) tables differ:**
- **They can start from the log**, with no snapshot: the "Start from log" action takes Not started
  straight to Live. Or they can start from a snapshot.
- **An UPDATE holds the table as Needs action** (`append_update`). So does a DELETE
  (`append_delete`), unless `ignore_deletes` is set.
- **A TRUNCATE is applied, not held.**
- **A partition change is Needs action** (`partitions_changed`), fixed by the "Start from log" or
  "Resync" action.
- **The "Resync tables that need it" action skips them, and a slot recovery doesn't show them as Rebuild pending.** Each one needs its own "Resync"
  action (with the rebuild queue, it shows Rebuild pending until it starts).
- **The Dive shows Rebuilding during a re-snapshot**, which runs alongside the held mirror.

## Table membership

The registry (`cdc_internal.<source>.tables`, keyed by OID) says which tables a source
captures, and which tables apply and backfill cover. `CDC_TABLES` is optional after the
first registration: when set, it's a declaration checked against the registry
that also restricts apply and backfill to its tables.

**Each run classifies every registered table by OID:**

| Found | Held reason | Effect |
| -- | -- | -- |
| its OID, under its name | none | captured |
| no OID | `dropped` (or `replaced`, if another table has the name) | held |
| its OID, another name | `renamed` | held, unless the rename is followed ([source DDL](#source-ddl)); its changes keep being logged and its key tracked |
| its OID, not in the publication | `unpublished` | held |
| its OID, failing a per-table check | see below | held; after the DBA's fix, a resync |

**Row-level security.** Preflight and add-table refuse a new table that row-level security
keeps the CDC role from reading in full (`row_security`; see
[setup-manual.md](setup-manual.md#3-the-dba-script-part-1-the-role-stop)). It isn't a hold: a captured
table in that state keeps applying its changes, preflight reports it as a warning, and its
backfill or resync is refused until it's fixed.

**Per-table checks** (preflight's checks about one table) hold that table and never
the source:

| Held reason | Check |
| -- | -- |
| `invalid_kind` | not an ordinary or partitioned table |
| `no_select` | the replication role lost `SELECT` |
| `no_key` | no primary key and no replica identity index, or `REPLICA IDENTITY NOTHING` |
| `identity_not_full` | TOAST-capable columns without `REPLICA IDENTITY FULL`, only until every Flight of the source runs 0.3.0 or later |
| `leaf_invalid` | a partition leaf without a key, or a TOAST leaf without FULL identity (the detail names the leaf) |
| `publication_filter` | a row filter or column list on that table, PostgreSQL 15+ (the detail names the kind, never its SQL) |

- While held, the table's changes keep being logged, but under a broken identity they
  may be incomplete.
- **Refused at registration, held afterwards:** a table failing a check when the source
  is first registered refuses the whole preflight. After that, the check runs at the start
  of every ingest run and holds only that table.
- **The detection window.** A DBA change made during a run (for example REPLICA
  IDENTITY FULL to DEFAULT) is seen at the next run's start. The table's
  `key_checked_lsn` then freezes at its last verified unit end, which can be the end of
  the run during which the change happened. Changes logged up to that cut may carry
  DEFAULT-identity images; the fold handles them as it does any partial image
  (inheriting unchanged cells from the mirror row, or holding `needs_action` when the
  row is missing).
- **When the check passes again,** the hold clears and a new key version cuts at that
  frozen unit end. Apply may finish the units up to the cut, never
  one logged during the hold, then holds `needs_resync`. A backfill then rebuilds the
  mirror from a snapshot, replacing everything applied in the window.
- **A backfill running when its table is held fails** before catch-up and
  publication (and while waiting for ingest's key confirmation, which a held table
  never gets).
- **Source-wide checks still stop the source:** the endpoint, the connection, server
  version, `wal_level` and encoding, session value formats, the replication
  capability, primary (not a read replica (standby)), the heartbeat (shape, privileges, membership),
  the publication's own settings, the slot, the registration's identity and binding,
  and an unknown `CDC_TABLES` name.
- **A first registration** still refuses any invalid table: nothing is captured yet.

- **A hold is reported, never a failure:**
  - ingest lists it in its JSON line (`held`, with reason and detail) and in the Flight
    Explainer's `held` check, and exits normally;
  - apply reports the table as `source_missing` and exits 0 for it (any other
    `needs_action`/`needs_resync` still exits 2);
  - backfill refuses to start a generation for it.
- **The hold is durable:** `held_reason`, `held_detail`, `held_since` (first seen) and
  `held_checked_at`. It clears if the table returns under its name with its OID (a
  rename reverted).
- **A publication member nobody registered** (a recreated table, a DBA's addition) is
  registered `unmanaged`: logged, never applied, and reported with the next step: use the
  "Enable" action, or remove it from the publication. It never stops the source.
- **`CDC_TABLES`:**
  - a removed or former name is ignored and reported (`stale`);
  - an unknown name is refused ("run add-table");
  - an active table it omits is captured and reported (`undeclared`).

**Operator commands** (`cdc-flight-tables`, run outside a Flight; see
[flights.md](flights.md)):
- **`remove --table s.t [--force]`:** a held table, or with `--force` one that still
  exists. It refuses while a backfill generation is active; with the
  [rebuild queue](operations.md#the-rebuild-queue), cancel the table's rebuild first.
  - It fences the table's apply runs (its apply lease), then marks the row `removed`
    and releases its retention pins in one guarded transaction.
  - The row stays, so changes still in the WAL decode (logged, never applied). The
    mirror table is kept.
- **`add --table s.t`:** the table must pass preflight's per-table checks and already be
  in the publication; otherwise it refuses with the `ALTER PUBLICATION … ADD TABLE`
  fix. Then, by OID:
  - **new:** registered, and a backfill builds its mirror;
  - **`unmanaged`:** adopted, its logged changes kept. Its tracked key stays the one
    registered then; if the table gained or changed a key since, ingest records that
    as a key version before a backfill can start ("run ingest, then retry");
  - **`removed`:** re-activated with a new key version (a backfill);
  - **a `renamed` hold:** relabelled in place. The mirror's apply state and table are
    renamed first, under its apply lease, then the registry. The OID's log never
    broke, so the mirror resumes from its checkpoint with no resync.
  - **Another OID holding the name** (`dropped`/`replaced`) is retired in the same
    transaction. The new table's generation then replaces that mirror under the same
    name, under the retired relation's apply lease, and the old mirror stays queryable
    until then.
- Both are idempotent: a retry reports `already`, or finishes a relabel interrupted
  between its two steps.

## Excluded columns

A table can exclude columns so their values never reach MotherDuck. The change log stores
an excluded column's cells with no value, and the mirror has no such column.
`apply_status.excluded_columns` lists the names the mirror excludes (JSON; NULL when none).

- **Setting the list:**
  - The "Enable" action's optional `CDC_EXCLUDE` (comma-separated names) sets it with the
    registration, so no value of those columns is ever captured.
  - The "Change excluded columns" action (`exclude-columns`, `CDC_EXCLUDED_COLUMNS`; blank
    for none) changes it on any registered table, including a not-yet-enabled
    (`unmanaged`) one. Its dry run shows what happens and the exact confirmation the real
    run needs (`EXCLUDE COLUMNS <table> <digest>`).
  - Key columns and the heartbeat table's columns can't be excluded.
- **The safe order for a new table:** set the exclusion first (on the `unmanaged` row, or
  with the "Enable" action), then add the table to the publication. A publication member
  is logged even before it's enabled.
- **Adding an exclusion** takes effect from the "Ingest" Flight's next run onward. The
  mirror drops the column when apply reaches that point, whatever the table's
  dropped-columns setting (a retired column of the same name goes too). Values captured
  before then stay in the change log until compaction drops those days, after every
  mirror of the source has applied them, and in any database history (snapshots,
  point-in-time restore) until it expires. A hard purge is the "Delete source" action
  and a new source.
- **Removing an exclusion** needs a resync, because the mirror has no values for the
  column: the action starts it, and it waits for the "Ingest" Flight's next run
  (`waiting_for_ingest`). Until the new mirror is published, a change that carries the
  column holds the table `needs_resync` (`column_unexcluded`).
- **One-way for the source:** once an exclusion takes effect, older releases without
  column exclusion can no longer run the source ([upgrading.md](upgrading.md)).
- **Don't rename an excluded column on a captured table.** At every schema change of a
  table with exclusions, ingest checks the source's catalog. A change it can't match to
  the excluded columns (a rename of one among them) hides every column except the key
  from then on and holds the table (`unverified_schema_change`). The "Change excluded
  columns" action confirms the list and resyncs the table; no new generation starts
  until then.

## Soft deletes

By default a row deleted at the source is removed from the replica. With soft deletes it stays, marked deleted:
`_cdc_deleted` is true and `_cdc_deleted_at` holds the delete's commit time (on other rows, false and NULL).

- **Turning it on:** the deploy file's `[apply] deletes = "soft"` sets it for every table of the source; the
  "Change delete handling" action sets it for one table (`hard`, `soft`, or the source's default). It takes
  effect once every Flight of the source runs a release with soft delete, at the next apply run. Rows deleted
  before then are already gone.
- **Reading only current rows:** filter with `WHERE NOT _cdc_deleted`, or create a view, for example
  `CREATE VIEW orders_current AS SELECT * FROM orders WHERE NOT _cdc_deleted`.
- **A row inserted again** at the source is current again, with both columns cleared.
- **A deleted row's values** are its last known ones. A row deleted while a resync was copying the table may
  keep only the values its delete carried: under the default replica identity, only its key, with the other
  columns NULL.
- **A resync removes rows marked deleted.** It rebuilds the replica from the source, which no longer has
  them, so after a resync the table holds only rows the source has. Deletes after the resync are marked
  again.
- **Turning it off** (`hard`) removes the rows marked deleted and both columns right away.
- **One-way for the source:** once a table keeps deleted rows, older releases without soft delete can no
  longer run this source ([upgrading.md](upgrading.md)).
- Insert-only (append) tables don't have it: their deletes are held or skipped.

## Held states

A held table keeps its checkpoint, and later runs do not touch it. Raw capture
continues in the log. Nothing is skipped silently.

| Cause | State | What is applied |
| :---- | :---- | :---- |
| Unsupported schema transition, absent or non-value identity cell, replica identity NOTHING | `needs_action` | Every unit before the blocking commit's unit (`blocked_unit_start_lsn`); `blocked_commit_lsn` names the commit |
| Value rejected by the mirror type or constraint (poison) | `needs_action` | Every unit before the poison unit. Bisection by units with rolled-back probes finds it; `blocked_commit_lsn` names the table's first commit in that unit |
| Partial image (unchanged columns) for a row the mirror lacks | `needs_action` | Nothing from that batch |
| TRUNCATE, or source epoch change | `needs_resync` | Every unit before the TRUNCATE's unit |
| Source key changed after the mirror's key version (any identity, including FULL, and including a change that was later reverted) | `needs_resync` | Every unit up to the cut: the last unit end at which ingest confirmed the mirror's key |

The "Quarantine" action (skipping the one whole unit of transactions the table is held before) and
the "Pause", "Resume", "Retry" and "Resync" actions are operator actions ([operations.md](operations.md#action-flights),
[runbooks.md](runbooks.md)). A resync generation replaces
a held table. Only the error class is recorded for poison batches, never
values.

## Source DDL

What each kind of source DDL does to the table, as tested:

| Source DDL | What happens, and what to do |
| -- | -- |
| ADD COLUMN | mirror column added, values carried |
| ADD COLUMN … DEFAULT on existing rows | `needs_resync` at the last verified cut, before the ALTER (the catalog check sees `atthasmissing`; a volatile default rewrites the table, also held); the "Resync" action. An append table: a warning only, its existing rows stay NULL |
| ALTER COLUMN TYPE, mirror type changes (other than an in-place widening, below) | `needs_action` exactly at the first transaction after the ALTER; the "Resync" action |
| ALTER COLUMN TYPE, an in-place widening | once every Flight runs a release that follows schema changes, and with type widening `in_place` (the default; the deploy file's `[apply] type_widening`, or the table's own setting, which the agent can change): the mirror column's type changes in place, values kept. In-place widenings: a numeric with no fewer digits before or after the point, an integer to numeric, an integer or a numeric the mirror keeps as DECIMAL to unconstrained numeric, date to timestamp, an integer, a numeric the mirror keeps as DECIMAL, a boolean, time, json or jsonb column to text, and a uuid to text under type revision 2. If the mirror can't change it in place (something depends on the column, such as an index, or a stored value doesn't fit the new type), the table holds `retype_failed`. A key column, or any column of an insert-only table, still holds; the "Resync" action. With `hold`, or before that release: `needs_action` at the first transaction after the ALTER; the "Resync" action. |
| ALTER COLUMN TYPE, mirror type unchanged, source type changed (`text` → `varchar(n)`, `char(n)` → `text`, a `USING` into another type) | `needs_action` at the first transaction after the ALTER (reconcile compares the source type OID and typmod); the hold names the column's PostgreSQL type before and after. If no value changed, the "Confirm type change" action, then the "Retry" action; otherwise the "Resync" action. A widening that keeps every value (a longer or unlimited `varchar`, `varchar` → `text`, a wider integer) is kept, with no hold |
| ALTER COLUMN TYPE, a precision increase (timestamp, timestamp with time zone or time to a larger precision; an integer array to a wider integer array) | kept, with no hold. |
| ALTER COLUMN TYPE to text or unlimited varchar, from a column the mirror already keeps as text: an `integer[]` or `text[]` array or a uuid under type revision 1, or a numeric the mirror keeps as text (unconstrained, more than 38 digits, or a negative scale) | kept, with no hold. |
| ALTER COLUMN TYPE to text from a date, a timestamp (with or without time zone), an interval, a floating-point, bytea or inet column, or an array under type revision 2 (or, under type revision 1, one other than `integer[]` or `text[]`) | `type_changed` or `schema_changed`, as today: its text depends on the settings of the session that ran the ALTER. If no value changed, the "Confirm type change" action; otherwise the "Resync" action. |
| ALTER COLUMN TYPE to the same type with `USING` (a same-type rewrite) | **not detected**: existing mirror rows keep their old values; the "Resync" action corrects it |
| `ALTER COLUMN … SET NOT NULL`, `… SET DEFAULT` on an existing column | no hold and no mirror change: the table stays live and the next write applies |
| DROP COLUMN (only columns removed: nothing renamed or added between the same two writes, the rest unchanged) | once every Flight runs a release with dropped-column handling: applied with no hold. By default (`retire`) the column stays in the mirror with each row's value at the drop; rows inserted after it get NULL, and no later update changes it (a row deleted and inserted again around the drop may keep its old value). With `remove` (the deploy file's `[apply] dropped_columns`, or the table's own dropped-columns setting, which the agent can change) it is dropped from the mirror table; if something depends on it, the table holds `drop_failed`. Before that release: held as RENAME COLUMN below |
| RENAME COLUMN, or DROP COLUMN together with another column change between the same two writes | `needs_action` (`schema_changed`) at the first transaction that writes the table after the DDL, whether in the DDL's transaction or a later one; the table holds before that transaction's unit (see the hold table); the "Resolve missing columns" action (say which column was renamed to which, and which were dropped), then the "Retry" action; or the "Resync" action |
| ADD COLUMN under the name of a column dropped earlier (applied as above), with nothing else removed | a new column: the old values are discarded and existing rows are NULL, as for any ADD COLUMN |
| DROP COLUMN, then ADD COLUMN under the same name and type (or a widening the mirror keeps), with no write to the table between them | **not detected**: mirror rows the source doesn't rewrite keep the old column's values; the "Resync" action corrects it |
| ADD PRIMARY KEY, or DROP PRIMARY KEY with another key left (a replica identity index), seen by an ingest run | `needs_resync` (`key_changed`) at the key's last confirmed boundary; the "Resync" action re-keys |
| DROP PRIMARY KEY with no key left (no replica identity index) | the source-table hold `no_key` (the Dive shows Needs action; `apply_status.hold_code` is `no_key` while the mirror's state stays as it was) until a key is added again; the table then moves to Needs resync: the "Resync" action |
| PRIMARY KEY changed and restored between two ingest runs, REPLICA IDENTITY FULL | `needs_resync` at the last verified cut: the catalog check sees a new primary key constraint (REINDEX, VACUUM FULL and CLUSTER keep it); the "Resync" action |
| ATTACH / DETACH PARTITION (publish_via_partition_root) | `needs_resync` at the last verified cut (the catalog check compares the leaf set); the "Resync" action. An append table: `needs_action`; the "Start from log" action. A leaf detached and re-attached between two runs isn't seen |
| TRUNCATE | `needs_resync`; the "Resync" action |
| DROP TABLE | that table holds (`dropped`), the rest of the source runs and the slot advances; the "Remove" action releases it |
| RENAME TABLE | once every Flight runs a release that follows schema changes, and with table renames `follow` (the default; the deploy file's `[apply] table_renames`, or the table's own setting, which the agent can change): a table renamed within its schema onto a free name has its mirror renamed to match, with no resync. Across schemas, onto a name another table holds, for an insert-only table, with `hold`, or before that release: held (`renamed`); the "Enable" action under the new name relabels it in place. After a rename is followed, the deploy file's `[preflight] tables` still lists the old name: change it to the new one there. Until you do, the "Preflight" Flight reports the old name as `stale` and the new one as `undeclared`, as after the "Enable" action. |
| DROP + CREATE under the same name | the old table holds (`replaced`); once published, the new one is logged as `unmanaged`; the "Enable" action adopts it, and its backfill replaces the old mirror under the same name |
| New table | logged as `unmanaged` once published; the "Enable" action, then its backfill |

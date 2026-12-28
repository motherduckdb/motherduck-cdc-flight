# Action Flights API

This page is the single reference for operating a source through its action Flights: pausing,
resyncing, adding or removing tables, repairing a held table, recovering a lost slot, and
deleting a source. It's written for anything that runs the Flights directly, whether a script,
an AI agent, or another MCP client. The Dive's buttons use the same API
([dive.md](dive.md#actions)).

- **Machine-readable spec:** [`flights/actions.json`](../flights/actions.json) has the inputs,
  formats, actions, confirmations, decision fields, statuses and result fields.
  `tests/test_actions_spec.py` checks it against the code.
- **Background:** [operations.md](operations.md#action-flights) covers each action's effect
  and its guards in depth.

## Contents

- [Operating a source as an agent](#operating-a-source-as-an-agent)
- [Finding a source's action Flights](#finding-a-sources-action-flights)
- [Running a Flight and reading its result](#running-a-flight-and-reading-its-result)
- [Inputs every action Flight takes](#inputs-every-action-flight-takes)
- [The action Flights and their actions](#the-action-flights-and-their-actions)
- [Confirmations](#confirmations)
- [The preview: dry run, then real run](#the-preview-dry-run-then-real-run)
- [Results](#results)
- [Where the expected inputs come from](#where-the-expected-inputs-come-from)

## Operating a source as an agent

Action Flights change production data paths. Some of them, such as quarantine, recover-slot,
skip-to-lsn, delete-source and a forced remove, lose data or stop capture for good. An agent
follows these steps every time:

1. **Read the current state** from `cdc_ops` ([below](#where-the-expected-inputs-come-from)).
   The expected values you send come from it. (`cdc_ops` is the default operations database;
   if the owner configured another one, use that name wherever this page says `cdc_ops`.)
2. **Dry run first**, with `CDC_DRY_RUN=1` and a fresh `CDC_REQUEST_ID`. A dry run changes
   nothing but its own preview row.
3. **Show the user the preview** before anything else: `detail`, `next_steps`, the relevant
   `observed` values, and for delete-source the `drop`, `dba` and `would_unschedule` lists. For an action with a
   confirmation, show the exact literal: the result's `confirm`.
4. **Get the user's explicit confirmation.** For an action with a typed confirmation, the user
   approves that literal. Never confirm on the user's behalf, and never run a real run the user
   didn't approve.
5. **Run the real run** within 15 minutes, with `CDC_PREVIEW_ID` set to the dry run's run id,
   the **same inputs** (`CDC_CONFIRM` included, byte for byte, where the dry run had it), and
   a new `CDC_REQUEST_ID`.
6. **Read the result** by its request id ([Results](#results)). Read `status`, never the exit
   code alone.
7. **React to the status:**
   - `refused`: tell the user why (`detail`). If the state moved or the preview expired, start
     again at step 1. Never retry the same preview.
   - On `busy` or `waiting`, read the result’s `detail` and `next_steps` before retrying. A waiting
     ‘Delete source’ run may already have marked the source deleting or removed some objects.
     Follow its finish instructions.
   - `failed`: the preview is spent. Follow `next_steps`. Never rerun the same preview.
   - `done` or `already`: follow `next_steps` (for example, resync a table after a quarantine).
8. **A `done` that starts another Flight** means it **started**: follow `triggered.run_id` to
   that run, or read `cdc_ops.backfill_status`. **A rebuild is different on a source that uses
   the [rebuild queue](operations.md#the-rebuild-queue)** (`resync`, `start-snapshot`,
   `resync-all`, `add`, `exclude-columns`): `done` means the rebuild is **stored**, not started.
   Read the table's row in `cdc_ops.backfill_requests` for its state. `triggered` may be absent,
   and the run it names takes whichever rebuild is next, not necessarily yours.

**Never change a Flight**, with one exception: when the user asks to remove the Flights a deleted source left behind,
follow [Removing leftover Flights](operations.md#removing-leftover-flights). The Dive's Agent guide says the same.

**Passwords, tokens and connection strings.** The Dive's Agent guide carries this rule for every source, and for setup:

> Never ask for a password, token or connection string, and never accept one. If someone pastes one in the chat or a field, don't repeat it, and don't pass it to any tool or Flight. Tell them: "That looks like a password. I won't use it. Because it's now in this chat, set a new one: run `\password <role>` again as an admin, then update the secret <secret> with the new password." Never show a password, token or connection string in your replies.

## Finding a source's action Flights

- **Only the Flights' owner can run them.** They have no RUN grants, so an agent runs SQL
  with the owner's token.
- **Names:** `cdc-<source>-<command>` by default, where the command is `table-action`,
  `quarantine`, `table-membership`, `epoch` or `delete-source`. The deploy file can override a
  name (`[flights.<command>] name`), so check the deploy file if a lookup finds nothing.
- **Ids:** `cdc_ops.flights` has one row per source and command, written by each deploy, so
  a renamed Flight is found too:

  ```sql
  SELECT command, flight_id, flight_name FROM cdc_ops.main.flights WHERE source_id = 'shop';
  ```

  A source deployed before this table existed has no rows until its next deploy (an
  all-`unchanged` apply writes them). Then look up the name:

  ```sql
  SELECT flight_id, flight_name FROM md_list_flights() WHERE flight_name = 'cdc-shop-table-action';
  ```

## Running a Flight and reading its result

Start a run with every value as a string. Keys you don't set may be left out or sent as `""`:

```sql
SELECT run_id, run_number
FROM MD_RUN_FLIGHT(flight_id := ?::UUID,
                   config := map(['CDC_ACTION', 'CDC_TABLE', 'CDC_EXPECTED_STATE', 'CDC_DRY_RUN', 'CDC_REQUEST_ID'],
                                 ['pause', 'public.orders', 'live', '1', 'agent-7f3a']));
```

Wait until the run is terminal (`SUCCEEDED`, `FAILED` or `CANCELLED`):

```sql
SELECT status, exit_code FROM MD_GET_FLIGHT_RUN(flight_id := ?::UUID, run_number := ?);
```

Then read the result. There are two places:

1. **`cdc_ops.audit`**, by the request id you sent: `SELECT * FROM cdc_ops.main.audit WHERE request_id = ?`.
   - `result` is the JSON result ([Results](#results)).
   - `run_id` is the run's id. For a dry run, it's the preview id.
   - The row also has `action`, `inputs` (JSON, LSNs as text), `dry_run`, `started_by` and
     `written_at`.
   - The Flight runs `CREATE SNAPSHOT OF cdc_ops` after writing it. A reader on a share runs
     `REFRESH DATABASE` to see it. The snapshot is best effort: if the row doesn't show,
     use the log.
2. **The run's log:** the last line of the run's log is the same JSON result:
   `MD_GET_FLIGHT_LOGS(flight_id := ?::UUID, run_number := ?, "limit" := 1, "order" := 'desc')`.
   If that line isn't JSON, the run crashed. Lines starting `@flight-run` are progress, not results.

**No audit row is written** in four cases, so the log is the only record:
- an input was refused before the Flight connected (exit 2; `action` is null when it wasn't one
  of the Flight's actions, `table` is null even if `CDC_TABLE` was valid, and `observed` is
  empty);
- the run crashed (exit 1, a traceback, no result line);
- `cdc_ops` doesn't exist yet;
- writing the audit row itself failed. It's best effort: the run's status is unaffected.

## Inputs every action Flight takes

| Key | Format | Rule |
| --- | --- | --- |
| `CDC_ACTION` | one of the Flight's actions | Required. |
| `CDC_DRY_RUN` | `0` or `1` (blank: `0`) | `1` for the dry run. |
| `CDC_PREVIEW_ID` | a UUID | Required on every real run: the dry run's run id. Must be blank on a dry run. |
| `CDC_REQUEST_ID` | 1–64 of `A-Z a-z 0-9 _ -` | Optional. Copied to `cdc_ops.audit.request_id` on every run that writes an audit row. Not part of the preview. Use a fresh one per run. |

- **A key the action doesn't use must be blank.**
- **Every input is checked before the Flight connects.** A refusal names the key, never the
  value.
- **Config is visible to the whole org.** Table names and LSNs are fine; nothing secret goes in
  config.

## The action Flights and their actions

Formats: a table is `schema.table`. A state is `live`, `paused`, `needs_action` or
`needs_resync`. An LSN is `X/Y` in hex, in any case. An epoch is an integer from 1.

### `table-action`

A source uses the [rebuild queue](operations.md#the-rebuild-queue) once its backfill and apply
Flights both run a release that has it. `rebuild_queue` on the newest `cdc_ops.apply_runs` row
whose `table_name` is NULL says whether it did at that apply run. With the queue, the rebuild
actions below store the rebuild and start one backfill run to work the queue. A rebuild that
is already queued or waiting answers `done` ("already queued"), a blocked one is queued again, and
one that is running or being cancelled is refused (`resync-all` passes over those).

Keys: `CDC_ACTION`, `CDC_TABLE`, `CDC_EXPECTED_STATE`, `CDC_EXPECTED_BLOCKED_LSN`,
`CDC_DROPPED_COLUMNS`, `CDC_DELETES`, `CDC_SCHEMA_POLICY`, `CDC_RENAMES`, `CDC_DROPS`, `CDC_DROP_MODE`, `CDC_TYPES`,
`CDC_CONFIRM`, `CDC_DRY_RUN`, `CDC_PREVIEW_ID`, `CDC_REQUEST_ID`. No PostgreSQL connection.

| Action | Inputs | Confirmation | Starts | Effect |
| --- | --- | --- | --- | --- |
| `pause` | `CDC_TABLE`, `CDC_EXPECTED_STATE` | – | – | `live` → `paused` |
| `resume` | `CDC_TABLE`, `CDC_EXPECTED_STATE` | – | – | `paused` → `live` |
| `retry` | `CDC_TABLE`, `CDC_EXPECTED_BLOCKED_LSN` (`X/Y`, or `none`) | – | – | `needs_action` → `live` after a repair; replays the whole blocked unit |
| `resync` | `CDC_TABLE`, `CDC_EXPECTED_STATE`; `CDC_TYPES` (`native` or `text`; blank: native once every Flight supports it) | – | backfill | a full reload of the table; `text` builds its mirror with PostgreSQL's text form for uuid, interval and arrays (the way out for values native types can't hold). With the rebuild queue, it queues the reload |
| `start-from-log` | `CDC_TABLE` | – | – | an append table's first mirror generation, from the log |
| `start-snapshot` | `CDC_TABLE`; `CDC_TYPES` as `resync` | – | backfill | a registered table's first snapshot (with the rebuild queue, queued) |
| `accept-types` | `CDC_TABLE`; `CDC_CONFIRM` on the real run | from the dry run | – | accepts a held source type change under the same mirror type; `retry` next |
| `set-dropped-columns` | `CDC_TABLE`, `CDC_DROPPED_COLUMNS` (`retire`, `remove` or `default`); `CDC_CONFIRM` on the real run | from the dry run | – | what apply does from now on with the table's columns dropped at the source: keep them with their values frozen (`retire`), drop them from the mirror (`remove`), or the source's default; columns already retired stay; the table's state is unchanged |
| `set-deletes` | `CDC_TABLE`, `CDC_DELETES` (`hard`, `soft` or `default`); `CDC_CONFIRM` on the real run | from the dry run | – | what a source delete does to the table's rows from now on: remove them (`hard`), keep them marked `_cdc_deleted` (`soft`), or the source's default. Hard to soft takes effect at the next apply run; soft to hard removes the rows marked deleted now. Refused for an insert-only table, and until every Flight runs a release with soft delete |
| `set-schema-policy` | `CDC_TABLE`, `CDC_SCHEMA_POLICY` (`type_widening=` `in_place`, `hold` or `default`, or `table_renames=` `follow`, `hold` or `default`); `CDC_CONFIRM` on the real run | from the dry run | – | one of the table's schema policies from now on: whether a type widening the mirror can take in place changes the mirror column's type (`in_place`; a key column still holds) or holds the table (`hold`), whether a table renamed at the source within its schema and onto a free name renames the mirror (`follow`) or holds it (`hold`), or the source's default. The table's state and mirror are unchanged; it takes effect at the next apply run, once every Flight runs a release that follows schema changes. No Dive button; ask the agent |
| `map-columns` | `CDC_TABLE`; `CDC_RENAMES` (`old:new[,old:new]`), `CDC_DROPS` (`name[:retire|remove][,...]`: each dropped column, optionally with its own mode), `CDC_DROP_MODE` (`retire` or `remove`: the mode of a drop that names none; blank: the table's setting); `CDC_CONFIRM` on the real run | from the dry run | – | answers a hold on a dropped or renamed column (`schema_changed`): every missing column is either renamed to a new one or dropped. The dry run checks the mapping against the blocked unit exactly as the next `retry` applies it, and shows the missing and added columns (and any retired column a rename replaces). The table stays `needs_action`; `retry` next. Choose rename only for a `RENAME COLUMN`: a drop followed by an add is a drop |
| `resync-all` | none | – | backfill | resyncs one `needs_resync` table, the one held longest, and reports `remaining`. Once the source uses the rebuild queue, it queues every such table as one batch instead, except insert-only and source-held ones (a few rebuild at a time) and reports the counts: it passes over tables whose rebuild is running or being cancelled, asks again for a blocked one, and answers `already` when no table can be queued |
| `cancel-rebuilds` | `CDC_TABLE` (blank: every table in the rebuild queue) | – | – | cancels the source's table rebuilds that are queued, waiting to retry, blocked or running (a running one stops within a chunk). Rows a cancelled rebuild has copied are thrown away. Replica tables that already exist keep their data, a table in its first copy is left with no replica table, and a table that needs a resync still needs one. A rebuild asked for after the dry run is not cancelled. It also cancels a newly added table's approved first copy that isn't queued yet. Refused for a source that doesn't use the rebuild queue yet. |
| `compact-now` | none | – | compact | compaction with the owner's settings |

### `quarantine`

Keys: `CDC_ACTION`, `CDC_TABLE`, `CDC_EXPECTED_EPOCH`, `CDC_CONFIRM`, plus the framework keys.
No PostgreSQL connection.

| Action | Inputs | Confirmation | Effect |
| --- | --- | --- | --- |
| `quarantine` | `CDC_TABLE`, `CDC_EXPECTED_EPOCH`, `CDC_CONFIRM` | `QUARANTINE <schema.table> UNIT <epoch> <start>..<end>`, on both runs | Skips the whole unit a table is held before (a poison unit only). The rows it touched may diverge until a `resync`. |

### `table-membership`

Keys: `CDC_ACTION`, `CDC_TABLE`, `CDC_FORCE`, `CDC_CONFIRM`, `CDC_MODE`,
`CDC_IGNORE_DELETES`, `CDC_EXCLUDE`, `CDC_EXCLUDED_COLUMNS`, `CDC_RELATION_ID`, plus the
framework keys. `add`, `exclude-columns` and `follow-rename` read PostgreSQL.

| Action | Inputs | Confirmation | Starts | Effect |
| --- | --- | --- | --- | --- |
| `add` | `CDC_TABLE`; optional `CDC_MODE` (`keyed` or `append`), `CDC_IGNORE_DELETES` (`0` or `1`, append only) and `CDC_EXCLUDE` (comma-separated column names) | – | backfill | Registers a published table, then starts its backfill (with the rebuild queue, queues it). An append add starts the snapshot only when the backfill Flight can take one; otherwise the next step is `start-from-log`. `CDC_EXCLUDE` sets the table's excluded columns with the registration ([tables.md](tables.md#excluded-columns)). |
| `exclude-columns` | `CDC_TABLE`; `CDC_EXCLUDED_COLUMNS` (comma-separated names, blank for none); `CDC_CONFIRM` on the real run | `EXCLUDE COLUMNS <schema.table> <digest>`, from the dry run | backfill, when a column is no longer excluded or after an unverified widening | The "Change excluded columns" action: sets the table's excluded columns, from the "Ingest" Flight's next run onward ([tables.md](tables.md#excluded-columns)). |
| `remove` | `CDC_TABLE`; for a table that still exists, `CDC_FORCE=1` and `CDC_CONFIRM` | `REMOVE <schema.table>`, on both runs | – | Stops capturing the table. The mirror table is kept. Refused while a backfill of the table is running or stopped partway; with the rebuild queue, cancel its rebuild first (`cancel-rebuilds` with `CDC_TABLE`; blank cancels every rebuild). |
| `follow-rename` | `CDC_RELATION_ID`; no dry run and no preview | – | – | Started by the "Apply" Flight; not for the owner or the agent to run. It renames a table held as renamed to its new name in the same schema, in the mirror and the registry, with no resync. It re-checks everything first and otherwise refuses, leaving the hold. |

### `epoch`

Keys: `CDC_ACTION`, `CDC_EXPECTED_EPOCH`, `CDC_TO_LSN`, `CDC_CONFIRM`, plus the framework keys.
Changes PostgreSQL replication slots.

| Action | Inputs | Confirmation (both runs) | Effect |
| --- | --- | --- | --- |
| `recover-slot` | `CDC_EXPECTED_EPOCH`, `CDC_CONFIRM` | `RECOVER <source> EPOCH <epoch+1>` | Creates a new slot and begins the next epoch. WAL the old slot lost is gone. |
| `skip-to-lsn` | `CDC_EXPECTED_EPOCH`, `CDC_TO_LSN`, `CDC_CONFIRM` | `SKIP <source> TO <X/Y>` | Advances the slot and begins the next epoch. WAL before the target is never ingested. |

Afterwards every mirror needs a resync: run `resync-all` on `table-action` until `remaining`
is 0 (once, when the source uses the rebuild queue), then `resync` each insert-only table:
`resync-all` leaves them out.

### `delete-source`

Keys: `CDC_ACTION`, `CDC_EXPECTED_EPOCH`, `CDC_CONFIRM`, plus the framework keys. Changes
PostgreSQL.

| Action | Inputs | Confirmation (both runs) | Effect |
| --- | --- | --- | --- |
| `delete-source` | `CDC_EXPECTED_EPOCH`, `CDC_CONFIRM` | `DELETE <source>` | Stops capturing the source for good and drops the PostgreSQL objects this code created. The mirrors and the change log are kept. The result lists what was dropped and the DDL left for the DBA. |

### `setup`

The Setup Flight: one per org (`cdc-setup`), not per source, owner-only, with no schedule and
no PostgreSQL secret. Keys: `CDC_ACTION`, `CDC_SOURCE_ID`, `CDC_CONFIRM`, `CDC_ANSWERS`,
`CDC_VISIBILITY`, `CDC_DRAFT_SHA256`, `CDC_BACK_TO`, `CDC_ITEMS`, plus the framework keys.
Its previews live in `cdc_deploy`, which only the owner reads; each run's full result goes there
too, and only a redacted copy (codes and states, never a host, database or user) reaches
`cdc_ops`. Each action has its own preview rule.

| Action | Inputs | Preview | Confirmation | Effect |
| --- | --- | --- | --- | --- |
| `bootstrap` | `CDC_CONFIRM`, `CDC_VISIBILITY` (`owner` or `org`) | none: one real run | `BOOTSTRAP <org>` | Creates `cdc_ops`, `cdc_deploy`, the `cdc_ops` share and the empty operations Dive, each only if missing, and registers this Flight in `cdc_ops.flights` (source `*`, command `setup`). Refused unless the run's user owns the Flight. |
| `draft` | `CDC_SOURCE_ID`, `CDC_ANSWERS` (the setup answers, as a JSON object: [setup.md](setup.md#the-answers-file)) | dry run, then real run | – | Stores the answers and the generated checklist, DBA script and deploy file. |
| `reach` | `CDC_SOURCE_ID` | none: one run | – | Tests that MotherDuck reaches the PostgreSQL server: TCP, then a TLS handshake checked against the provider's CA. No login. |
| `check` | `CDC_SOURCE_ID` | dry run, then real run | – | Creates (or updates) the source's "Preflight" Flight and runs it in report mode, which creates nothing; reports what the first preflight would find. An item with no value (such as `replica`) has `value` null: its `ok` is the whole result. `slots` and `senders` are free out of total. |
| `status` | optional `CDC_SOURCE_ID`; `CDC_BACK_TO` (`2` or `A`) with `CDC_ITEMS` (checklist ids) | none: one run | – | Where setup stands, for one source or all; for one source whose setup is done, each of start's tables' backfill. With `CDC_BACK_TO`, sends the source back to the server step with those checklist items. |
| `discard` | `CDC_SOURCE_ID`, `CDC_CONFIRM` | dry run, then real run | `DISCARD <source>`, on both runs | Before the source is registered: deletes the Flights setup deployed for it (`check`'s "Preflight" Flight and, after a failed `start`, every Flight `start` deployed) and its setup records, and after a failed `start` drops the empty change-log schema and the empty MotherDuck database `<source>_mirror`. Once the source is registered, "Delete source" is the exit instead. |
| `start` | `CDC_SOURCE_ID`; optional `CDC_DRAFT_SHA256` (blank: the latest draft) | dry run (the plan), then real run | the dry run's confirm digest (`observed.confirm`), on the real run only | The dry run plans the source's deploy file and returns the plan lines and the digest that approves them. The real run deploys the source's Flights, runs preflight, turns the ingest Flight's schedule on, and starts the tables' backfills (with the [rebuild queue](operations.md#the-rebuild-queue), queues each table's first copy and starts one backfill run), in that order; a failure stops there and says what's already done. |

Statuses: `would`, `done`, `already`, `refused`, `busy` (another setup run holds the source's
lease), `waiting` (the "Preflight" Flight's report isn't in yet) and `failed`.

## Confirmations

Each confirmation is compared exactly. There are three kinds:

- **Typed first** (`quarantine`, `recover-slot`, `skip-to-lsn`, `delete-source`, and a
  `remove` with `CDC_FORCE=1`): the literal goes on the **dry run and the real run**, identical.
  It's part of the preview, so a real run with different text is refused.
  - Build it from the current state ([below](#where-the-expected-inputs-come-from)). LSNs are
    written in canonical form: uppercase hex, no leading zeros (`0/5a` is written `0/5A`).
  - A wrong literal is refused with `type the confirmation exactly: "…"`, which shows the
    right one. That happens only after the epoch (and, for quarantine, the blocked unit) are
    checked: if those have moved, the refusal says "state changed" instead.
  - A blank `CDC_CONFIRM` is refused before the Flight connects, with no literal.
- **From the dry run** (`accept-types`, `set-dropped-columns`, `set-deletes`, `set-schema-policy`, `map-columns`): the dry run
  takes no `CDC_CONFIRM` and returns the literal in `confirm` (also in `observed.confirm` and
  `next_steps`): `ACCEPT TYPES <schema.table> <digest>`, `SET DROPPED COLUMNS <schema.table>
  <value>`, `SET DELETES <schema.table> <value>`, `SET SCHEMA POLICY <schema.table> <setting>=<mode>`,
  or `MAP COLUMNS <schema.table> <digest>`.
  Only the real run sends it. Its digest names the exact change, so a moved state needs a new
  dry run.
- **None:** every other action. `CDC_CONFIRM` stays blank.

Every `would` result has `confirm`: the exact literal its real run sends, or null for an action
without one. For a typed-first action it's the literal the dry run checked.

## The preview: dry run, then real run

1. **The dry run** reads and decides. On `would`, it records a preview, its only write, and
   returns `preview_id`, which is its own run id.
   - It takes no lease and changes no data.
   - It can also answer `already`, `refused`, `busy` (membership, while an open unit drains) or
     `waiting` (epoch, while ingest holds the lease). Those record no preview.
2. **The real run** names the preview in `CDC_PREVIEW_ID`, with the same inputs. It spends the
   preview once, only if all of these hold:
   - the preview is unused and under **15 minutes** old;
   - the action, the table, the inputs and the action's **decision fields** hash the same as
     what the real run reads now. Decision fields are the state the decision rests on, such as
     the table's state, generation, epoch and blocked unit (per action in the spec).

   Otherwise it's `refused`: "no matching unused preview from the last 15 minutes; run a dry
   run again (<reason>)". That prefix is unchanged from earlier builds; the text in parentheses says why: `there is no preview <id>`, `preview <id> is for
   <action>, not <action>`, `preview <id> was already spent by run <run>`, `preview <id> is
   older than 15 minutes`, or `the inputs or the state changed since the dry run: <what>`,
   where `<what>` names a changed table or input and each changed decision field with its
   preview and current values (for example `generation "a1..." -> "b2..."`). A preview
   recorded by an older build has no stored decision, so it gets the reason without `<what>`.
3. **When a preview is spent:**
   - Actions that change one database (`pause`, `resume`, `retry`, `quarantine`, `accept-types`,
     `set-dropped-columns`, `set-deletes`, `set-schema-policy`, `map-columns`, `start-from-log`, `add`, `remove`) spend it in the
     change's own transaction. A `busy` or a
     refusal leaves it unspent. (Without the rebuild queue, an `add` whose backfill then fails to
     start is `failed`. With it, a failed start is still `done` and the rebuild waits in the
     queue; the result is `failed` only if the rebuild can't be queued. Either way the
     registration is committed and the preview is spent.)
   - Actions that start another Flight (`resync`, `start-snapshot`, `resync-all`,
     `compact-now`) spend it, then start the Flight. If the start fails, it's spent. With the
     rebuild queue, the three rebuild actions store the rebuild in the same transaction as the
     spend, so a failed start is still `done`; a `refused` or `busy` answer leaves the preview
     unspent.
   - `cancel-rebuilds` spends it in the transaction that records the cancel.
   - `recover-slot`, `skip-to-lsn` and `delete-source` spend it before changing PostgreSQL. If
     the run then stops, it's spent.
4. **Two paths finish earlier work without a new preview.**
   - A `delete-source` of a source already `deleting` continues the delete.
   - A repeat of a committed epoch transition sends the previous epoch with that transition's
     literal; it reports `already` and drops a leftover slot.

   Both still need `CDC_PREVIEW_ID`: send the dry run's run id. It isn't checked on these
   paths.

## Results

Each run prints one JSON line, which is also `cdc_ops.audit.result`. Every result has these
fields, whichever Flight and however the run ended; an empty one is `null`, `[]` or `{}`:

| Field | Meaning |
| --- | --- |
| `status` | `would`, `done`, `already`, `waiting`, `refused`, `busy` or `failed` |
| `action` | the action |
| `table` | the table; `null` for `epoch` and `delete-source`, and for actions without one |
| `detail` | what happened or would happen, in words |
| `next_steps` | what to do next, in words |
| `observed` | what the run read: the preview's facts. LSNs here are raw integers ([LSNs](#lsns)). |
| `run_id` | this run's id (`null` for an input refusal outside a Flight run) |

A `would` also has:

| Field | Meaning |
| --- | --- |
| `preview_id` | the id the real run sends as `CDC_PREVIEW_ID` |
| `confirm` | the exact `CDC_CONFIRM` the real run sends, or `null` ([Confirmations](#confirmations)) |

Per Flight:
- **`table-action`:** `triggered` (`flight`, `run_id`, `run_number` of the started run; absent
  when no run started), and `remaining` (`resync-all` without the rebuild queue; with it,
  `observed.queued` is true and `detail` says how many were queued).
- **`table-membership`:** `result`, the core's own word (`added`, `adopted`, `reactivated`,
  `relabelled`, `removed`, `excluded`, `excluded_resync`, `drain_required`, …), and
  `triggered`.
- **`epoch`:** `epoch`, `slot`, `start_lsn`, `abandoned`, `clamped`, `requested_to_lsn`,
  `leftover_slot`, `pending_slot`, and the abandoned unit (`abandoned_unit_start_lsn`, …).
  These LSNs are `X/Y` text.
- **`delete-source`:** `lifecycle`, and `drop`, `dba`, `retained_bytes` on a dry run, or
  `dropped`, `dba`, `retained_bytes` on a real run. Its `observed` is empty: the lists are
  top-level. Also, best effort and never reflected in `status`: `would_unschedule` on a dry run
  (the source's Flights whose schedule it would turn off: `command`, `name`, `id`), and `flights` on
  a real run that finds the source deleted (each Flight with `status` `unscheduled`,
  `was_unscheduled`, `skipped:<why>` or `failed:<Type>`; [operations.md](operations.md#the-delete-source-flight)).

### Statuses and exit codes

| `status` | Exit code | Meaning |
| --- | --- | --- |
| `would` | 0 | The dry run decided. A preview was recorded. |
| `done` | 0 | The change was made. For an action that starts a Flight, it was started; for a rebuild on a source with the rebuild queue, the rebuild was stored (step 8). |
| `already` | 0 | Nothing to do. |
| `waiting` | 0 | `epoch`, `delete-source`: nothing (more) changed yet. Run again. |
| `refused` | 2 | Invalid, stale or not allowed. `detail` says why. |
| `busy` | 3 | Another run holds the table or source, or (membership) an open unit must drain first (`result: drain_required`). Run again later. |
| `failed` | 1 | A step after the run began acting failed: starting the next Flight, queuing a rebuild after a table change, or `cancel-rebuilds` not finishing. Read `detail`, which says what did happen, and follow `next_steps`. Treat the preview as spent. |
| (none) | 1 | The run crashed: there's no result line and no audit row. See the log. A membership Flight without its PostgreSQL secret fails this way. |

**Read `status`, not the exit code.** Exit 0 covers four statuses.

## Where the expected inputs come from

| Input | Read |
| --- | --- |
| `CDC_EXPECTED_STATE` | `cdc_ops.apply_status.state` for the table |
| `CDC_EXPECTED_BLOCKED_LSN` | `apply_status.blocked_commit_lsn` as `X/Y`; `none` when it's NULL |
| `CDC_EXPECTED_EPOCH` (quarantine) | `apply_status.epoch` |
| quarantine's unit | `apply_status.blocked_unit_start_lsn` and `blocked_unit_end_lsn`, as `X/Y` |
| `CDC_EXPECTED_EPOCH` (epoch, delete-source) | `cdc_ops.ingest_status.epoch` |

On a source that uses the rebuild queue, `cdc_ops.backfill_requests` has a row per rebuild (`state`,
`reason_code`, `reason`; closed rows are kept 30 days), and
[`cdc-flight-doctor`](operations.md#checking-a-source-cdc-flight-doctor) shows the same.

### LSNs

`cdc_ops` stores LSNs as `UBIGINT`, and so does a result's `observed`. Inputs and literals
take `X/Y` text. To convert:

```sql
SELECT printf('%X/%X', blocked_commit_lsn >> 32, blocked_commit_lsn & 4294967295) AS lsn
FROM cdc_ops.main.apply_status WHERE source_id = ? AND schema_name = ? AND table_name = ?;
```

For example, a quarantine literal for one held table:

```sql
SELECT 'QUARANTINE ' || schema_name || '.' || table_name || ' UNIT ' || epoch || ' '
       || printf('%X/%X', blocked_unit_start_lsn >> 32, blocked_unit_start_lsn & 4294967295) || '..'
       || printf('%X/%X', blocked_unit_end_lsn >> 32, blocked_unit_end_lsn & 4294967295) AS confirm
FROM cdc_ops.main.apply_status WHERE source_id = ? AND schema_name = ? AND table_name = ?;
```

# Developing the operations Dive

The customer guide is [docs/dive.md](../docs/dive.md).

## Develop

```sh
uv run python scripts/dive_preview.py          # .dive-preview/cdc_ops.duckdb: the test scenario plus one source per state
cd dive && npm ci
CDC_OPS_DB=../.dive-preview/cdc_ops.duckdb npm run dev   # http://127.0.0.1:5173
CDC_DIVE_OWNER=duckdb CDC_OPS_DB=… npm run dev           # as the owner (the preview's current_user is duckdb)
# with action Flights, against simulated runs (a table name containing refuse/busy/fail exits 2/3/1):
CDC_DIVE_OWNER=duckdb CDC_DIVE_FLIGHTS='{"tpcc":{"table_action":"<uuid>","table_membership":"<uuid>","quarantine":"<uuid>","epoch":"<uuid>","delete_source":"<uuid>"}}' \
  CDC_OPS_DB=../.dive-preview/cdc_ops.duckdb npm run dev
npm run typecheck && npm test && npm run bundle
npm run dump-queries                           # after changing src/queries.ts
```

- **The preview** reads a local `cdc_ops` read-only through Node DuckDB. It needs no
  MotherDuck and no token.
- **The queries are data:**
  - `npm run dump-queries` renders every one into `queries.snapshot.json`.
  - `npm test` fails if that file is stale.
  - `tests/test_dive_queries.py` runs exactly those strings, against a `cdc_ops` filled by
    the Flights' own writers. Python CI needs no Node.
- **Where the code comes from:** the layout and runtime follow
  `motherduckdb/md-migration-assessment` (see `dive/THIRD_PARTY.md`).
- **What the code may use:**
  - only the Dive runtime's libraries: React, Recharts, d3, lucide-react and
    `@motherduck/react-sql-query`;
  - inline styles only, except the class rules in `src/theme.ts` `CSS`: hover, focus and the
    table lists' container queries, which inline styles can't express;
  - times as epoch seconds from SQL, formatted in the browser in the viewer's zone.

## Design decisions

The reasons behind choices the code alone doesn't explain. What each screen shows is in
[docs/dive.md](../docs/dive.md).

- **Status is decided in SQL.** `tableStatus` in `src/queries.ts` decides each table's
  status, so `tests/test_dive_queries.py` can check every rule against a real `cdc_ops`.
  `model.ts` only fills in fixed text. Insert-only and catalog holds match on
  `apply_status.hold_code`, and fall back to the writers' stored texts for older writers.
- **Show only what `cdc_ops` records.** Where the screen would need data `cdc_ops` doesn't
  keep, the Dive says so instead of guessing:
  - an apply state it doesn't know reads "Unknown state: …";
  - "Behind by" reads unknown, never stale, when a commit time isn't at its row's own
    position;
  - the Recovery panel's start reads "not recorded yet", because no audit row records it.
- **No answer is not no rows.** A query that hasn't answered (still running, or not
  started) reads as Loading, and a failed one shows its error; a count or an empty text
  ("0 tables", "No pins reported.") shows only after the query answered with no rows.
  `useRows` in `src/kit.tsx` returns that answer, and `waitFor` holds a screen until every
  query it counts from is in. `src/loading.test.ts` renders the screens in each state.

  Removed tables are left off every screen.
- **Some fields read narrower than they look.**
  - A `key_change_pending` hold is left out of a table's holds, because apply clears it
    when its unit closes.
  - A pin shows when it "last moved", not when it was set ("pinned since"), because
    `pin_updated_at` changes on every apply run.
  - A quarantined batch reads open or closed only when the "Quarantine" action's audit row
    records it ([docs/dive.md](../docs/dive.md#gaps)). `apply_status.quarantines` lists only the
    current generation's batches, with no such state.
- **Times are viewer-local.** Queries return epoch seconds, and the browser formats them as
  `YYYY-MM-DD HH:MM:SS TZ` in the viewer's zone.
- **Actions are owner-only, and they fail closed.**
  - The Dive compares `SELECT current_user` (its queries run as the viewer) with the owner
    `deploy_dive.py --expect-user` writes into the bundle (`src/owner.ts`). If the viewer
    is unknown, the query fails or no owner was injected, the Dive is read-only.
  - Other viewers see the buttons disabled, with the reason, rather than hidden, so they can
    tell what the owner can do.
  - The real enforcement is the Flights' RUN grant. The deploy refuses an action Flight that
    grants RUN to anyone but its owner.
- **Flight ids come from `cdc_ops.flights` first.** The Dive reads them at runtime
  (`Q.actionFlights`, merged in `src/flights.ts`), once per page and without the refresh
  tick (an open panel's Flight never changes under it), so a Flights redeploy reaches the
  buttons on the next reload, without a Dive redeploy. A source with any row there uses its rows only: a deploy replaces
  all of a source's rows, so a missing command means that Flight isn't deployed, and an
  injected id may be stale. A source without rows falls back to the injected ids.
  `deploy_dive.py --apply` checks the same merged set, before it writes anything. The lookup runs
  once the viewer is known to be the owner. Until it answers, the buttons are disabled and
  the agent guides are hidden (the injected ids may be stale); if the query fails (an ops db without the
  table), the injected ids stand.
- **A deployed Dive can be inspected without changing it.** `deploy_dive.inspect` returns, as
  fields, the Dive of a title (its id, owner, whether that is the expected one, description and share), fingerprints of its
  source and of what this release would deploy, and every action Flight it can run for every
  source of the status database, the org-wide Setup Flight included: the registry's ids, else
  the ids injected into the live source and the ones a deploy was given (`--flights`), each
  with the inputs that Flight declares and how they differ from this release's. It only runs SELECTs, on an already attached database.
  A Flight id that isn't a UUID reaches no
  statement. What couldn't be read is unknown, not absent (a live source that can't be read
  leaves every source's mappings unknown, since it may inject some): an inspection made as anyone but the expected
  owner doesn't list that owner's Dive. `deploy_dive.problems` turns the result into report lines (`inspection.Problem`, codes starting `dive:`),
  which name sources and commands, never a share, Flight id or user. `deploy_dive.planned` is the Dive's
  step of an installation upgrade (`inspection.PlannedStep`): unchanged, update (naming source,
  description or share), blocked where the deploy would refuse, or unknown. It compares the
  action buttons shown now with those shown after the upgrade (a source upgraded first shows
  only what its step registers), blocks on any lost one unless the installation file's
  `[dive] remove_buttons` names it, and names each in `changes`.
  The sources the same plan upgrades first don't block on their inputs. `cdc-flight-deploy upgrade` prints them; the Dive command's
  `--apply` keeps its own
  checks, which cover the source Flights' rows and `--flights`.
- **Packages are what the deployment recorded.** `queries.sourcePackages` returns a row per
  source and command; `release.sourcePackage` compares a source's rows as a set of
  (package, version): registered, mixed or unknown. A package is never paired with another
  row's version. A failed read is said (the `opsColumns` probe tells it from an ops db with no
  `flights` table), and sources on different packages get one Overview line. Nothing is shown as verified: that needs a projection of a live check, with
  its time, that the owner authorizes, and none exists. The query reads only columns
  `cdc_ops.flights` has always had; without the table there is no package line. Live checks
  and upgrades belong to the owner's CLI, never to a Dive button.
- **The Setup view reads only public progress.** The Setup Flight is one per org, so its
  registry row in `cdc_ops.flights` has `source_id = '*'`, like the Notifier's. `flightIn`
  finds it there for the `setup` kind, and every list of sources skips `'*'` (`sourceIds`,
  and the queries over `flights`). The page reads `cdc_ops.setup`'s public body and the audit
  row of a run it started; the owner-only setup store isn't shared, and `src/setup.test.ts`
  fails if any Dive code names it. An ops db from before the Setup Flight has no
  `cdc_ops.setup`: the query fails, and the Overview shows no setup rather than an error.
  The next step's words are the Dive's (`src/setup/text.ts`), keyed by stop, state and code;
  the Flight stores none.
- **A read-only build carries no Flights placeholder.** `deploy_dive.py` then refuses
  `--flights`. The deploy also refuses a share of any database other than the one the Dive
  reads, because the share's DDL has to reach that database.
- **Every action previews first.**
  - The panel steps through Preview, Confirm, Run and Result. Each step's text is in
    `src/panel.ts`, with tests.
  - Run unlocks 3 s after Confirm, and only within 14 of the preview's 15 minutes
    (`PREVIEW_MINUTES`). After that, Re-run Preview starts a fresh dry run, so a stale
    preview can never run. No countdown is shown.
  - Opening an option always previews again, rather than reusing an older dry run. A
    preview is cheap and never out of date.
  - Actions that need typed input (quarantine, recover slot, skip to LSN, delete source)
    show the literal to type before the preview, because the Flights require it on the dry
    run.
  - Insert-only holds offer Resync first and never Retry.
- **A finished run waits for its audit row.** The share lags by about a minute. The panel
  re-reads the row every 5 s for up to 3 minutes (`AUDIT_POLL_MS`, `AUDIT_WAIT_MS`) before
  it reports a missing row. The preview simulates that lag (`runtime/query-provider.tsx`).
- **Runtime errors stay on screen.** Error boundaries and window listeners feed a fixed
  panel with Copy and Dismiss. It's kept in sessionStorage where the browser allows it, so
  a reload doesn't lose a stack trace.
- **The agent guide is a query, not a Guide.** The in-app agent is documented to see a Dive's
  queries and their data, so the guide's rules and Flight ids are rows of a constant query
  (`src/agent.ts`). It's versioned with the bundle and can't drift from it. The rules follow
  `docs/actions-api.md`; changing them changes what the agent is told. The per-action rows
  are generated from `flights/actions.json` at build time, so they follow the spec (and
  `npm test` pins a few of them). A MotherDuck Guide
  owned by the Dive's owner is the fallback, if the agent turns out not to read Dive queries.
- **The description and the agent pointer come from the source.** `deploy_dive.py` reads
  `src/meta.ts` `DESCRIPTION` (one double-quoted line, parsed as JSON) rather than keeping
  its own text, and `scripts/bundle-dive.ts` puts `AGENT_POINTER` first in the bundle as a
  `/*! */` comment, which esbuild keeps. The in-app agent answered from the code and the
  visible screens, so both point it to the Help tab and the guide.
- **The table lists stack when narrow.** The Overview's source cards and the Source page's
  tables are grids whose columns all have a real minimum (Details at least 260px), so Details
  never collapses to a word per line. When a list is narrower than its wide layout (a
  MotherDuck sidebar or the AI Chat panel open), a container query stacks each row: status,
  table and action; then the details; then Last updated (with the sync marks and changes on
  the Overview). `theme.test.ts` keeps the thresholds equal to the columns' sums.
- **Copy link moves the view first.** The view lives in the Dive's state, so Copy link opens
  the page or drawer it names and then copies the address.

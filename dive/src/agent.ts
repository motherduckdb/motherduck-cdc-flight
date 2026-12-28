// The agent guide: what the in-app agent beside this Dive is told about acting on a source
// (docs/dive.md §Agent guide). The agent reads the Dive's queries and their data, so the
// guide is a query: constant SQL whose rows are the rules, the source's action Flight ids
// and where to read more. The source screen shows the same rows to people.
//
// Pure: the screen issues the query only for the owner, and only for a source with action
// Flights (docs/actions-api.md: only the Flights' owner can run them).
import type { ActionName, FlightKind } from './actions.ts';
import { ACTIONS, PREVIEW_MINUTES } from './actions.ts';
import { COMMANDS, type SourceFlights } from './flights.ts';
import { PYPI_JSON } from './release.ts';
import { docsUrl } from './docs.ts';

export { COMMANDS };
import SPEC from '../../flights/actions.json';

export const REFERENCE_URL = docsUrl('actions-api.md');
/** docs/operations.md's steps for removing a deleted source's Flights (rule 1's exception). */
export const LEFTOVER_URL = docsUrl('operations.md#removing-leftover-flights');

/** Under the Overview's heading, for every viewer (approved text). */
export const AI_CHAT_NOTE = 'Use AI Chat to trigger maintenance operations. Instruct the AI agent to follow this Dive’s Agent guide.';

/** The pasted-secret rule (approved, user 2026-12-10, verbatim): never take a password, token or connection
 * string. In every source's rules and in the setup guide (setupRows). */
export const PASTED_SECRET_RULE =
  'Never ask for a password, token or connection string, and never accept one. If someone pastes one in the chat or a '
  + 'field, don\'t repeat it, and don\'t pass it to any tool or Flight. Tell them: "That looks like a password. I won\'t use '
  + 'it. Because it\'s now in this chat, set a new one: run `\\password <role>` again as an admin, then update the secret '
  + '<secret> with the new password." Never show a password, token or connection string in your replies.';

/** The rules, as approved. Changing them changes what the agent is told: keep them in step
 * with docs/actions-api.md §Operating a source as an agent. */
export const RULES: readonly string[] = [
  // approved (user, 2026-12-03): the one exception, removing a deleted source's leftover Flights
  `Act on this source only by running the action Flights listed here. Never write to the ops database or to the replica databases yourself, and never create, edit, schedule or delete a Flight, except when the user asks you to remove the Flights a deleted source left behind: then follow the "Removing leftover Flights" row in this guide ([steps](${LEFTOVER_URL})).`,
  `Every action is two runs: a dry run with CDC_DRY_RUN=1, then a real run with CDC_PREVIEW_ID set to the dry run's run id and the same inputs, within ${PREVIEW_MINUTES} minutes. Use a fresh CDC_REQUEST_ID on each run. One exception: for an action whose row says "confirmation on the real run only", only the real run sends CDC_CONFIRM, set to the text the dry run returned.`,
  'Take the expected values (state, blocked LSN, epoch) from the ops database just before the dry run, not from memory or from an earlier answer.',
  "After the dry run, show the user detail and next_steps, and the exact confirmation text when the action has one. Start the real run only after the user says to in this chat. Never decide a confirmation on the user's behalf: show it, and send it only after the user approves it in this chat.",
  'Read the result from the run\'s last log line, or from the audit table by your request id (it can take about a minute to appear). Read status, not the exit code.',
  'On refused, tell the user why; if the state changed or the preview expired, start over with a new dry run. On busy or waiting, read the result’s detail and next_steps before retrying. A waiting ‘Delete source’ run may already have marked the source deleting or removed some objects. Follow its finish instructions. On failed, the preview is used up: follow next_steps.',
  // approved (user, 2026-12-10): the pasted-secret rule
  PASTED_SECRET_RULE,
  `Full reference: ${REFERENCE_URL}`,
];

export type GuideRow = { n: number; kind: 'rule' | 'flight' | 'action' | 'advice' | 'placeholder' | 'context'; name: string; value: string };

/** What to do about a column type change (approved): no default fix; the owner confirms.
 * "Confirm type change" is the owner-facing name of the accept-types action. The safe
 * examples and the retype_failed hold were added after that approval (2026-12-27). */
export const TYPE_CHANGED_ADVICE = (db: string): string =>
  'A table held because a source column changed type has no default fix. First, read each changed column with its old '
  + `and new source types from the "changed" list in ${db}.main.apply_status.schema_diff (when that is NULL, the hold's `
  + 'detail names them as "(from <old> to <new>)") and tell the user plainly, for example "full_name changed from text to '
  + 'character varying(10000)". If neither names the types, say so, and treat the change as one you can\'t tell. Then judge '
  + 'whether the change can have changed any value. If it can\'t (for example a length or precision limit set where every '
  + 'value already fits; a widening that keeps every value, such as a longer varchar or integer to bigint, is normally '
  + 'kept with no hold), recommend the "Confirm type change" '
  + 'action, then the "Retry" action. If it can (a precision or scale cut, timestamp to timestamptz or back, a cast to or '
  + 'from an enum, any other type change), or you can\'t tell, recommend the "Resync" action. Say why. Also say that you can\'t see '
  + 'whether the ALTER used a USING expression, which can rewrite values even when the types are compatible. Ask the '
  + 'owner to confirm the choice before any dry run, then follow the rules above. '
  // the other type hold: the mirror couldn't change the column in place
  + `A hold whose ${db}.main.apply_status.hold_code is retype_failed is different: the source column was widened and `
  + 'the replica table couldn\'t be changed to match, and the "Confirm type change" action is refused there. Fix it by '
  + 'removing what depends on the column (such as an index), or by setting the table\'s type widening to hold with the '
  + '"Change schema policy" action, then use the "Retry" action; or use the "Resync" action.';

/** The rebuild queue, for the agent. */
export const REBUILDS_ADVICE = (db: string): string =>
  'A source uses the rebuild queue once its backfill and apply Flights both run a release that has it: rebuild_queue '
  + `on the newest ${db}.main.apply_runs row whose table_name is NULL says whether it did at that apply run. Without `
  + 'it, the backfill Flight a rebuild action starts is that table\'s own run. With it, done on a "Resync", "Start first '
  + 'copy", "Resync tables that need it" or "Enable" action, or a "Change excluded columns" action that rebuilds the '
  + 'table, means the rebuild is stored, not finished: a backfill run takes it when one is free, so say it is queued. If the result '
  + 'says the backfill Flight didn\'t start, the rebuild still waits and an apply run starts one. Check '
  + `${db}.main.backfill_requests before saying a table is rebuilt: state, reason_code, reason and not_before. States: `
  + 'queued (waiting for a run); running; retry_wait (stopped for a reason that may pass, tried again after '
  + 'not_before); cancelling; blocked (waits for the owner: tell them the reason, have the cause fixed, then ask for '
  + 'the rebuild again); complete and cancelled (finished). Asking again: queued or retry_wait answers "already '
  + 'queued" and ends a wait; running is refused; cancelling is refused until it has stopped; blocked is queued again.';

/** Where the deployed package and the latest release are, then the user's sentence, exactly
 * (USER-APPROVED 2026-11-30). */
export const PACKAGE_ADVICE = (db: string): string =>
  `The source's registered package is package_version (and package, a release or a commit) in ${db}.main.flights, `
  + 'one row per command: compare all of the source\'s rows, and call them mixed when they differ. It is what the '
  + 'deployment recorded, not a check of the live Flights, so never call it verified. '
  + `The latest release is info.version at ${PYPI_JSON}. `
  + 'For an upgrade, identify the installation owner and point them to How to upgrade: a package version does not '
  + 'authorize a deployment, and never change schedules, grants, bindings or release records to clear a warning. '
  + 'When a newer release is available, see docs/upgrading.md for upgrade instructions';

type SpecAction = {
  required: string[]; optional: string[]; confirm: string; literal?: string; triggers: string | null;
  /** Started by another Flight, never by the owner or the agent (membership's follow-rename). */
  started_by?: string;
};

const CONFIRM: Record<string, (literal: string) => string> = {
  none: () => 'no confirmation',
  both_runs: (l) => `confirmation on both runs, exactly: ${l}`,
  real_run_only: (l) => `confirmation on the real run only, as the dry run returns it: ${l}`,
  forced_only: (l) => `with CDC_FORCE=1, confirmation on both runs, exactly: ${l}`,
};

/** What each placeholder in a confirmation template stands for (docs/actions-api.md
 * §Where the expected inputs come from). `db` is the status database. LSNs are written X/Y
 * in uppercase hex with no leading zeros. */
export const PLACEHOLDERS = (db: string): Record<string, string> => ({
  table: 'the table, as schema.table',
  source: 'this source id',
  epoch: `the table's ${db}.main.apply_status.epoch (the CDC_EXPECTED_EPOCH you send)`,
  unit_start_lsn: `the table's ${db}.main.apply_status.blocked_unit_start_lsn (a UBIGINT) as X/Y: printf('%X/%X', v >> 32, v & 4294967295)`,
  unit_end_lsn: `the table's ${db}.main.apply_status.blocked_unit_end_lsn (a UBIGINT) as X/Y: printf('%X/%X', v >> 32, v & 4294967295)`,
  next_epoch: `${db}.main.ingest_status.epoch + 1 (CDC_EXPECTED_EPOCH is ingest_status.epoch)`,
  to_lsn: 'the CDC_TO_LSN you send, as X/Y in uppercase hex with no leading zeros (0/5a is written 0/5A)',
  digest: "returned by the dry run: send the dry run's whole confirm text, never build it",
  dropped_columns: 'the CDC_DROPPED_COLUMNS value sent (retire, remove or default); the dry run returns the whole confirm text',
  deletes: 'the CDC_DELETES value sent (hard, soft or default); the dry run returns the whole confirm text',
  schema_policy: 'the CDC_SCHEMA_POLICY value sent (type_widening=in_place, hold or default, or table_renames=follow, hold or default); the dry run returns the whole confirm text',
});

/** The {placeholders} a template uses. */
export const placeholdersOf = (template: string): string[] => [...template.matchAll(/\{([a-z_]+)\}/g)].map((m) => m[1]);

/** What an action's row adds to the spec. */
/** How the owner sees each action (DEVELOPING.md "Docs rules"): its label in this Dive, which
 * the agent names in double quotes plus "action". An action without a Dive button keeps the
 * label the owner reads in the Dive's text. */
export const OWNER_LABEL: Record<string, string> = {
  ...Object.fromEntries(Object.entries(ACTIONS).map(([a, x]) => [a, x.label])),
  'accept-types': 'Confirm type change',
  'start-snapshot': 'Start first copy',
  'set-schema-policy': 'Change schema policy',
};

/** Naming actions to the user (DEVELOPING.md "Docs rules"). */
export const NAMING_ACTIONS =
  'When you name an action to the user, use its label in this Dive, in double quotes, followed by the word "action", '
  + 'for example the "Retry" action; each action row gives the label. Never name an action by its API name '
  + '(CDC_ACTION) in a reply, and never describe it in words that could be mistaken for another action.';

/** What an action row's "starts the … Flight" leaves out for a backfill: with the rebuild
 * queue the action queues the rebuild (the "Table rebuilds" row). */
const QUEUES = ' (with the rebuild queue it queues the rebuild: see the "Table rebuilds" row)';

const NOTES: Record<string, string> = {
  'cancel-rebuilds': 'with no CDC_TABLE it cancels every unfinished rebuild of the source, running ones included, and every approved first copy not yet queued: send CDC_TABLE unless the user asked to cancel them all',
  remove: 'with the rebuild queue, refused while the table\'s rebuild is running or stopped partway: use the "Cancel queued rebuilds" action first, then "Remove" once it has stopped',
  add: 'CDC_MODE and CDC_IGNORE_DELETES need a table-membership Flight built with insert-only support, and CDC_EXCLUDE one built with column exclusion (an older one refuses them)',
};

/** One row per action of each Flight the source has, from flights/actions.json (the spec
 * the Flights are tested against): its inputs, its confirmation and what it starts. */
export function actionRows(flights: SourceFlights): Omit<GuideRow, 'n'>[] {
  const rows: Omit<GuideRow, 'n'>[] = [];
  for (const [kind, command] of Object.entries(COMMANDS) as [FlightKind, string][]) {
    if (!flights[kind]) continue;
    // the org-wide Setup Flight has its own guide (setupRows), never a source's
    if (kind === 'setup') continue;
    const actions = (SPEC.flights as Record<string, { actions: Record<string, SpecAction> }>)[command]?.actions;
    if (!actions) continue;
    for (const [action, a] of Object.entries(actions)) {
      if (a.started_by) continue; // another Flight starts it: not an action the agent offers
      const parts = [
        `${command} Flight`,
        `CDC_ACTION=${action}`,
        ...(a.required.length ? [`needs ${a.required.join(', ')}`] : a.optional.length ? [] : ['no other inputs']),
        ...(a.optional.length ? [`optional ${a.optional.join(', ')}`] : []),
        CONFIRM[a.confirm](a.literal ?? ''),
        ...(a.triggers ? [`starts the ${a.triggers} Flight${a.triggers === 'backfill' ? QUEUES : ''}`] : []),
        ...(NOTES[action] ? [NOTES[action]] : []),
        ...(OWNER_LABEL[action] ? [`the owner sees it as the "${OWNER_LABEL[action]}" action`] : []),
      ];
      const button = action in ACTIONS ? '' : ' (no Dive button; ask the agent)';
      rows.push({ kind: 'action', name: action, value: parts.join('; ') + button });
    }
  }
  return rows;
}

/** The status database's name, from the share path the Dive declares
 * (md:_share/<database>/<id>; deploy_dive.py writes it, named after --database). */
export function opsDatabase(sharePath: string): string {
  const m = /^md:_share\/([^/]+)\//.exec(sharePath);
  return m ? m[1] : 'cdc_ops';
}

/** The guide's rows for one source: the rules, its Flights, then where things are. */
export function guideRows(source: string, flights: SourceFlights, db = 'cdc_ops'): GuideRow[] {
  const rows: GuideRow[] = RULES.map((value, i) => ({ n: i + 1, kind: 'rule', name: `rule ${i + 1}`, value }));
  for (const [kind, command] of Object.entries(COMMANDS) as [FlightKind, string][]) {
    const id = flights[kind];
    // the org-wide Setup Flight is in the setup guide (setupRows), never a source's
    if (id && kind !== 'setup') rows.push({ n: rows.length + 1, kind: 'flight', name: command, value: id });
  }
  for (const r of actionRows(flights)) rows.push({ n: rows.length + 1, ...r });
  // the Flights whose actions rebuild tables
  if (flights.table_action || flights.table_membership) rows.push({ n: rows.length + 1, kind: 'advice', name: 'Table rebuilds', value: REBUILDS_ADVICE(db) });
  // accept-types and retry are table-action actions: the advice needs that Flight
  if (flights.table_action) rows.push({ n: rows.length + 1, kind: 'advice', name: 'If a column changed type', value: TYPE_CHANGED_ADVICE(db) });
  rows.push({ n: rows.length + 1, kind: 'advice', name: 'Naming actions', value: NAMING_ACTIONS });
  rows.push({ n: rows.length + 1, kind: 'advice', name: 'Package version', value: PACKAGE_ADVICE(db) });
  if (flights.delete_source) rows.push({ n: rows.length + 1, kind: 'advice', name: LEFTOVER_NAME, value: LEFTOVER_ADVICE(db) });
  const used = new Set(actionRows(flights).flatMap((r) => placeholdersOf(r.value)));
  for (const [name, value] of Object.entries(PLACEHOLDERS(db))) {
    if (used.has(name)) rows.push({ n: rows.length + 1, kind: 'placeholder', name: `{${name}}`, value });
  }
  rows.push({ n: rows.length + 1, kind: 'context', name: 'source', value: source });
  rows.push({ n: rows.length + 1, kind: 'context', name: 'ops database', value: `${db} (this Dive reads its share as "ops"); results are in ${db}.main.audit` });
  rows.push({ n: rows.length + 1, kind: 'context', name: 'rebuilds', value: `Table rebuilds: ${db}.main.backfill_requests, one row per rebuild, by (source_id, table_name)` });
  rows.push({ n: rows.length + 1, kind: 'context', name: 'alerts', value: `Open problems and their next steps: ${db}.main.alerts` });
  // approved (log view copy, 2026-11-30)
  rows.push({ n: rows.length + 1, kind: 'context', name: 'log lines', value: `Log lines: ${db}.main.run_logs, one row per line, by (source_id, run_id); fields is JSON.` });
  return rows;
}

/** Removing a deleted source's Flights (approved, user 2026-12-03): rule 1's one exception.
 * In every guide of a source with a "Delete source" Flight, and alone on the Overview, where
 * the agent still finds it once the source has left the Dive (leftoverRows). */
export const LEFTOVER_NAME = 'Removing leftover Flights';
export const LEFTOVER_ADVICE = (db: string): string =>
  `Only when the user asks to delete the Flights of a source that the "Delete source" action deleted. That action turns off their schedules and keeps them. First check that ${db}.main.deleted_sources lists the source. Take the Flights from every ${db}.main.audit row with action = 'delete-source', dry_run = false and this source_id: the union of their result.flights (command, name, id), one entry per id. A later re-run can list none. Also take ${db}.main.flights for the source, if its rows are still there. Show the user the list, naming each Flight by its role (for example the "Ingest" Flight). Say that deleting a Flight also deletes its run history and logs, and that this can't be undone. Delete only after the user says to in this chat. Delete one Flight at a time, by id, with MotherDuck's delete-Flight call (MD_DELETE_FLIGHT), after checking that MD_GET_FLIGHT shows that name. Delete the "Delete source" Flight last. Never delete a Flight that isn't in that list, another source's Flight, or the "Notifier" Flight or the "Setup" Flight.`;

/** The Overview's guide: only the leftover-Flights row and the context it needs (not the
 * per-source rules, which speak of "this source" and its listed Flights). */
export function leftoverRows(db = 'cdc_ops'): GuideRow[] {
  return [
    { n: 1, kind: 'advice', name: LEFTOVER_NAME, value: LEFTOVER_ADVICE(db) },
    { n: 2, kind: 'context', name: 'ops database', value: `${db} (this Dive reads its share as "ops"); results are in ${db}.main.audit` },
    { n: 3, kind: 'context', name: 'reference', value: `Full reference: ${REFERENCE_URL}` },
  ];
}

const lit = (s: string) => `'${s.replace(/'/g, "''")}'`;

/** The guide as one constant query (reads no table). */
export function guideSql(rows: GuideRow[], about = 'how to act on this source. Follow these rules.'): string {
  const values = rows.map((r) => `  (${r.n}, ${lit(r.kind)}, ${lit(r.name)}, ${lit(r.value)})`).join(',\n');
  return `-- Agent guide: ${about}\nSELECT * FROM (VALUES\n${values}\n) AS guide(n, kind, name, value)\nORDER BY n`;
}

/** The Overview guide's query (leftoverRows). */
export const leftoverSql = (db = 'cdc_ops'): string => guideSql(leftoverRows(db), 'removing the Flights a deleted source left behind. Follow this row.');

/** The Overview guide's summary line (approved, user 2026-12-03). */
export const LEFTOVER_SUMMARY = 'What the agent beside this Dive is told about removing leftover Flights';

/** What each action's cue asks the agent to preview, in words. */
const ASK: Record<ActionName, (target: string, source: string) => string> = {
  pause: (t) => `the "Pause" action on ${t}`,
  resume: (t) => `the "Resume" action on ${t}`,
  retry: (t) => `the "Retry" action on ${t}`,
  resync: (t) => `the "Resync" action on ${t}`,
  'start-from-log': (t) => `the "Start from log" action on ${t}`,
  // approved (D): the rule's form, the action's label in quotes
  'map-columns': (t) => `the "Resolve missing columns" action on ${t}`,
  'set-dropped-columns': (t) => `the "Change dropped-columns setting" action on ${t}`,
  'set-deletes': (t) => `the "Change delete handling" action on ${t}`,
  'resync-all': (_, s) => `the "Resync tables that need it" action on ${s}`,
  // the target is a table, or the source for every queued rebuild of it
  'cancel-rebuilds': (t) => `the "Cancel queued rebuilds" action on ${t}`,
  'compact-now': (_, s) => `the "Compact now" action on ${s}`,
  add: (t) => `the "Enable" action on ${t}`,
  remove: (t) => `the "Remove" action on ${t}`,
  'exclude-columns': (t) => `the "Change excluded columns" action on ${t}`,
  quarantine: (t) => `the "Quarantine" action on ${t}`,
  'recover-slot': (_, s) => `the "Recover slot" action on ${s}`,
  'skip-to-lsn': (_, s) => `the "Skip to LSN" action on ${s}`,
  'delete-source': (_, s) => `the "Delete source" action on ${s}`,
  check: (_, s) => `the "Check the database" action on ${s}`,
  start: (_, s) => `the "Plan and start" action on ${s}`,
};

/** The cue under an action. It always asks for a preview, so the agent's first step is the
 * dry run. */
export const askAgent = (spec: { action: ActionName; source: string; target: string }) =>
  `You can also ask the agent beside this Dive: “Preview ${ASK[spec.action](spec.target, spec.source)}.”`;

/** The cue for a type change (approved): no action named, since the fix depends on the change. */
export const askTypeChange = (table: string) =>
  `You can also ask the agent beside this Dive: “Which fix fits this type change on ${table}?”`;

/** The cue for a schema change that loses columns (approved, D): only the owner knows which. */
export const askLostColumns = (table: string) =>
  `You can also ask the agent beside this Dive: “Which columns of ${table} were renamed or dropped?”`;

// ── Setup ─────────────────────────────────────────────────────────────────────

/** The setup guide's walkthrough (steps 1 to 4, approved 2026-12-16): which actions,
 * and who acts. The agent delivers what this Dive can't show (the checklist, the script and
 * the secret link are owner-only); the Dive's Setup page runs "Test the connection", "Check
 * the database" and "Plan and start". */
export const SETUP_WALKTHROUGH =
  'Setting up a source takes four steps, driven by the org\'s "Setup" Flight (one per org, owned by the owner; its '
  + 'actions take CDC_SOURCE_ID). Step 1, the owner: ask the setup questions in this chat and show what setup will '
  + 'store. If the "Setup" Flight is registered, after the owner says yes, run bootstrap, then '
  + 'draft (a dry run, then the real run). If it isn\'t registered, create nothing: tell the owner it\'s missing, and '
  + 'that docs/setup.md\'s step 1 recreates it from the published stub, with an agent using the MotherDuck connector or '
  + 'the CLI. Give the owner draft\'s checklist, script and secret link from the run\'s own result. Step 2, a server admin: the server '
  + 'checklist and one restart; then run reach. Step 3, the DBA: the script, then the password typed into the secret '
  + 'form; then check (a dry run, then the real run). Step 4, the owner: start\'s dry run is the plan; show its plan '
  + 'lines whole, and run start only after the owner says yes in this chat. When unsure where a setup stands, run '
  + 'status with no CDC_SOURCE_ID.';

/** Rule 1's scope for setup (DRAFT, for the user): the Dive's agent never creates a Flight,
 * the "Setup" Flight included (bootstrap creates this Dive, so the Flight already exists). */
export const SETUP_SCOPE =
  'Act on setup only by running the "Setup" Flight\'s actions: bootstrap, draft, reach, check, start, status and '
  + 'discard. Never create, edit, schedule or delete a Flight.';

/** The agent's field checks before draft (DRAFT, for the user). */
export const SETUP_FIELD_CHECKS =
  'Before draft, check each answer\'s shape. Refuse a field that contains ://, password=, sslpassword=, a user:…@ form, '
  + 'or several key=value pairs separated by spaces, and a host with any @, / or space. Name the field and say it looks '
  + 'like a connection string; never repeat the value. A plain name such as passwordless-db is fine.';

/** The setup guide's rows: its scope, the pasted-secret rule, the walkthrough, the field checks, the
 * "Setup" Flight's id when known, and where to read. On the Setup page, and on the Overview
 * while any setup is open. */
export function setupRows(db = 'cdc_ops', setupFlight: string | null = null): GuideRow[] {
  const rows: Omit<GuideRow, 'n'>[] = [
    { kind: 'rule', name: 'scope', value: SETUP_SCOPE },
    { kind: 'rule', name: 'secrets', value: PASTED_SECRET_RULE },
    { kind: 'advice', name: 'Setting up a source', value: SETUP_WALKTHROUGH },
    { kind: 'advice', name: 'Checking the answers', value: SETUP_FIELD_CHECKS },
    ...(setupFlight ? [{ kind: 'flight' as const, name: 'setup', value: setupFlight }] : []),
    { kind: 'context', name: 'ops database', value: `${db} (this Dive reads its share as "ops"); each source's setup is in ${db}.main.setup, results in ${db}.main.audit` },
    { kind: 'context', name: 'reference', value: `Full reference: ${docsUrl('setup.md')}` },
  ];
  return rows.map((r, i) => ({ n: i + 1, ...r }));
}

/** The setup guide's query (setupRows). */
export const setupSql = (db = 'cdc_ops', setupFlight: string | null = null): string =>
  guideSql(setupRows(db, setupFlight), 'setting up a source with the "Setup" Flight. Follow these rows.');

/** The setup guide's summary line (DRAFT, for the user). */
export const SETUP_SUMMARY = 'What the agent beside this Dive is told about setting up a source';

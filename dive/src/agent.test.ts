import { test } from 'node:test';
import assert from 'node:assert/strict';
import { actionRows, AI_CHAT_NOTE, askAgent, askTypeChange, PLACEHOLDERS, placeholdersOf, COMMANDS, guideRows, guideSql, opsDatabase, REFERENCE_URL, RULES, TYPE_CHANGED_ADVICE, PACKAGE_ADVICE, REBUILDS_ADVICE } from './agent.ts';
import { PLACEHOLDER } from './share.ts';
import { FLIGHT_KEYS, PREVIEW_MINUTES } from './actions.ts';

const ids = { table_action: '00000000-0000-0000-0000-000000000001', epoch: '00000000-0000-0000-0000-000000000004' };

test('the guide holds the eight rules, then only the Flights the source has and their actions, then where things are', () => {
  const rows = guideRows('shop', ids);
  assert.deepEqual(rows.map((r) => r.n), rows.map((_, i) => i + 1));
  assert.deepEqual(rows.filter((r) => r.kind === 'rule').map((r) => r.value), [...RULES]);
  assert.deepEqual(rows.filter((r) => r.kind === 'flight').map((r) => [r.name, r.value]), [['table-action', ids.table_action], ['epoch', ids.epoch]]);
  assert.deepEqual(rows.filter((r) => r.kind === 'context').map((r) => r.name), ['source', 'ops database', 'rebuilds', 'alerts', 'log lines']);
  assert.deepEqual(rows.map((r) => r.kind), [...RULES.map(() => 'rule'), 'flight', 'flight', ...Array(14).fill('action'), 'action', 'action', 'advice', 'advice', 'advice', 'advice', ...Array(8).fill('placeholder'), 'context', 'context', 'context', 'context', 'context']);
  assert.deepEqual(rows.filter((r) => r.kind === 'placeholder').map((r) => r.name), ['{table}', '{source}', '{next_epoch}', '{to_lsn}', '{digest}', '{dropped_columns}', '{deletes}', '{schema_policy}']);
  assert.equal(rows.find((r) => r.name === 'source')?.value, 'shop');
});

test('every Flight kind has a command name', () => {
  assert.deepEqual(Object.keys(COMMANDS).sort(), Object.keys(FLIGHT_KEYS).sort());
});

test('the rules carry the approved protocol', () => {
  assert.equal(RULES.length, 8);
  assert.match(RULES[0], /only by running the action Flights/);
  assert.match(RULES[1], new RegExp(`within ${PREVIEW_MINUTES} minutes`));
  assert.match(RULES[1], /for an action whose row says "confirmation on the real run only", only the real run sends CDC_CONFIRM/);
  // Every action the rule covers says exactly that in its row.
  const realRunOnly = actionRows({ table_action: 'a' }).filter((r) => r.value.includes('confirmation on the real run only'));
  assert.deepEqual(realRunOnly.map((r) => r.name), ['accept-types', 'set-dropped-columns', 'set-deletes', 'set-schema-policy', 'map-columns']);
  assert.equal(RULES[3], "After the dry run, show the user detail and next_steps, and the exact confirmation text when the action has one. Start the real run only after the user says to in this chat. Never decide a confirmation on the user's behalf: show it, and send it only after the user approves it in this chat.");
  assert.match(RULES[4], /Read status, not the exit code/);
  assert.ok(RULES[5].includes(
    'On busy or waiting, read the result’s detail and next_steps before retrying. A waiting ‘Delete source’ run may already have marked the source deleting or removed some objects. Follow its finish instructions.',
  ));
  // the pasted-secret rule, verbatim as approved (user, 2026-12-10)
  assert.equal(RULES[6], 'Never ask for a password, token or connection string, and never accept one. If someone pastes one in the chat or a field, don\'t repeat it, and don\'t pass it to any tool or Flight. Tell them: "That looks like a password. I won\'t use it. Because it\'s now in this chat, set a new one: run `\\password <role>` again as an admin, then update the secret <secret> with the new password." Never show a password, token or connection string in your replies.');
  assert.ok(RULES[7].endsWith(REFERENCE_URL));
});

test('the query quotes every value and reads no table', () => {
  const sql = guideSql(guideRows("o'brien", ids));
  assert.match(sql, /'o''brien'/);
  assert.match(sql, /'After the dry run[^']*user''s behalf/);
  assert.doesNotMatch(sql, /"ops"\./);
  assert.match(sql, /AS guide\(n, kind, name, value\)\nORDER BY n$/);
});

test('the guide names the status database the deploy shared', () => {
  assert.equal(opsDatabase(PLACEHOLDER), 'cdc_ops');
  assert.equal(opsDatabase('md:_share/ops_prod/0f1e2d3c'), 'ops_prod');
  assert.equal(opsDatabase('not a share'), 'cdc_ops');
  const ctx = guideRows('shop', ids, 'ops_prod').find((r) => r.name === 'ops database')?.value ?? '';
  assert.match(ctx, /^ops_prod \(this Dive reads its share as "ops"\); results are in ops_prod\.main\.audit$/);
});

test('a cue always asks for a preview, naming the action by its label', () => {
  const cue = (action: Parameters<typeof askAgent>[0]['action'], target: string) => askAgent({ action, source: 'shop', target });
  assert.equal(cue('pause', 'public.orders'), 'You can also ask the agent beside this Dive: “Preview the "Pause" action on public.orders.”');
  assert.equal(cue('resync-all', 'shop'), 'You can also ask the agent beside this Dive: “Preview the "Resync tables that need it" action on shop.”');
  assert.equal(cue('skip-to-lsn', 'shop'), 'You can also ask the agent beside this Dive: “Preview the "Skip to LSN" action on shop.”');
  assert.equal(cue('recover-slot', 'shop'), 'You can also ask the agent beside this Dive: “Preview the "Recover slot" action on shop.”');
});

test('each action row comes from flights/actions.json, for the Flights the source has', () => {
  const all = actionRows({ table_action: 'a', quarantine: 'b', table_membership: 'c', epoch: 'd', delete_source: 'e' });
  assert.deepEqual(all.map((r) => r.name), ['pause', 'resume', 'retry', 'resync', 'start-from-log', 'start-snapshot', 'accept-types', 'set-dropped-columns', 'set-deletes', 'set-schema-policy', 'map-columns', 'resync-all', 'cancel-rebuilds', 'compact-now', 'quarantine', 'add', 'remove', 'exclude-columns', 'recover-slot', 'skip-to-lsn', 'delete-source']);
  const row = (name: string) => all.find((r) => r.name === name)?.value;
  assert.equal(row('pause'), 'table-action Flight; CDC_ACTION=pause; needs CDC_TABLE, CDC_EXPECTED_STATE; no confirmation; the owner sees it as the "Pause" action');
  assert.equal(row('resync-all'), 'table-action Flight; CDC_ACTION=resync-all; no other inputs; no confirmation; starts the backfill Flight (with the rebuild queue it queues the rebuild: see the "Table rebuilds" row); the owner sees it as the "Resync tables that need it" action');
  assert.equal(row('quarantine'), 'quarantine Flight; CDC_ACTION=quarantine; needs CDC_TABLE, CDC_EXPECTED_EPOCH, CDC_CONFIRM; confirmation on both runs, exactly: QUARANTINE {table} UNIT {epoch} {unit_start_lsn}..{unit_end_lsn}; the owner sees it as the "Quarantine" action');
  assert.equal(row('accept-types'), 'table-action Flight; CDC_ACTION=accept-types; needs CDC_TABLE; optional CDC_CONFIRM; confirmation on the real run only, as the dry run returns it: ACCEPT TYPES {table} {digest}; the owner sees it as the "Confirm type change" action (no Dive button; ask the agent)');
  assert.equal(row('start-snapshot'), 'table-action Flight; CDC_ACTION=start-snapshot; needs CDC_TABLE; optional CDC_TYPES; no confirmation; starts the backfill Flight (with the rebuild queue it queues the rebuild: see the "Table rebuilds" row); the owner sees it as the "Start first copy" action (no Dive button; ask the agent)');
  // a blank table cancels every rebuild: the agent is told before it sends one
  assert.match(row('cancel-rebuilds') ?? '', /with no CDC_TABLE it cancels every unfinished rebuild of the source, running ones included/);
  assert.deepEqual(all.filter((r) => r.value.endsWith('(no Dive button; ask the agent)')).map((r) => r.name), ['start-snapshot', 'accept-types', 'set-schema-policy']);
  assert.equal(row('add'), 'table-membership Flight; CDC_ACTION=add; needs CDC_TABLE; optional CDC_MODE, CDC_IGNORE_DELETES, CDC_EXCLUDE; no confirmation; starts the backfill Flight (with the rebuild queue it queues the rebuild: see the "Table rebuilds" row); CDC_MODE and CDC_IGNORE_DELETES need a table-membership Flight built with insert-only support, and CDC_EXCLUDE one built with column exclusion (an older one refuses them); the owner sees it as the "Enable" action');
  assert.equal(row('remove'), 'table-membership Flight; CDC_ACTION=remove; needs CDC_TABLE; optional CDC_FORCE, CDC_CONFIRM; with CDC_FORCE=1, confirmation on both runs, exactly: REMOVE {table}; with the rebuild queue, refused while the table\'s rebuild is running or stopped partway: use the "Cancel queued rebuilds" action first, then "Remove" once it has stopped; the owner sees it as the "Remove" action');
  assert.deepEqual(actionRows({ epoch: 'd' }).map((r) => r.name), ['recover-slot', 'skip-to-lsn']);
  assert.deepEqual(actionRows({}), []);
});

test('every placeholder in a confirmation template is defined for the agent', () => {
  const all = actionRows({ table_action: 'a', quarantine: 'b', table_membership: 'c', epoch: 'd', delete_source: 'e' });
  const used = new Set(all.flatMap((r) => placeholdersOf(r.value)));
  assert.deepEqual([...used].sort(), Object.keys(PLACEHOLDERS('cdc_ops')).sort());
  assert.match(PLACEHOLDERS('ops_prod').next_epoch, /^ops_prod\.main\.ingest_status\.epoch \+ 1/);
  assert.deepEqual(guideRows('shop', { table_action: 'a' }).filter((r) => r.kind === 'placeholder').map((r) => r.name), ['{table}', '{digest}', '{dropped_columns}', '{deletes}', '{schema_policy}']);
});

test('the Overview note is the approved text', () => {
  assert.equal(AI_CHAT_NOTE, 'Use AI Chat to trigger maintenance operations. Instruct the AI agent to follow this Dive’s Agent guide.');
});

test('a column type change: an advice row after the actions, only with a table-action Flight', () => {
  const rows = guideRows('shop', { table_action: 'ta', table_membership: 'tm' }, 'ops_db');
  const i = rows.findIndex((r) => r.name === 'If a column changed type');
  assert.equal(rows[i].name, 'If a column changed type');
  assert.equal(rows[i].value, TYPE_CHANGED_ADVICE('ops_db'));
  assert.equal(rows[i - 1].name, 'Table rebuilds');
  assert.equal(rows[i - 2].kind, 'action');
  assert.equal(rows[i + 1].name, 'Naming actions');
  assert.equal(rows[i + 2].name, 'Package version');
  assert.ok(rows.slice(i + 3).every((r) => r.kind === 'placeholder' || r.kind === 'context'));
  // the owner-facing name, mapped once to the action the agent runs; no default fix
  assert.match(rows[i].value, /recommend the "Confirm type change" action, then the "Retry" action\. .* recommend the "Resync" action\./);
  assert.match(rows[i].value, /ops_db\.main\.apply_status\.schema_diff/);
  assert.match(rows[i].value, /no default fix/);
  assert.match(rows[i].value, /Ask the owner to confirm the choice before any dry run/);
  assert.doesNotMatch(rows[i].value, /Accept types/);
  assert.match(rows[i].value, /hold_code is retype_failed .* "Confirm type change" action is refused there/);
  assert.deepEqual(placeholdersOf(rows[i].value), []);
  assert.equal(guideRows('shop', { table_membership: 'tm' }).some((r) => r.name === 'If a column changed type'), false);
});

test('a type change’s cue names no action (approved text)', () => {
  assert.equal(askTypeChange('public.ck_add'), 'You can also ask the agent beside this Dive: “Which fix fits this type change on public.ck_add?”');
});

test('the package row: where the version and the latest release are, then the approved sentence', () => {
  const rows = guideRows('shop', {}, 'ops_db');
  const row = rows.find((r) => r.name === 'Package version')!;
  assert.equal(row.kind, 'advice');
  assert.equal(row.value, PACKAGE_ADVICE('ops_db'));
  assert.match(row.value, /ops_db\.main\.flights/);
  assert.match(row.value, /https:\/\/pypi\.org\/pypi\/motherduck-cdc-flight\/json/);
  assert.ok(row.value.endsWith('. When a newer release is available, see docs/upgrading.md for upgrade instructions'));
});

test('the log lines row (approved): where run_logs is and how to read it', () => {
  const row = guideRows('shop', {}, 'ops_db').find((r) => r.name === 'log lines')!;
  assert.equal(row.kind, 'context');
  assert.equal(row.value, 'Log lines: ops_db.main.run_logs, one row per line, by (source_id, run_id); fields is JSON.');
});

test('table rebuilds: done means queued on a queue source, and where to follow it', () => {
  const row = guideRows('shop', { table_membership: 'tm' }, 'ops_db').find((r) => r.name === 'Table rebuilds')!;
  assert.equal(row.value, REBUILDS_ADVICE('ops_db'));
  assert.match(row.value, /"Change excluded columns" action that rebuilds the table, means the rebuild is stored, not finished/);
  assert.match(row.value, /rebuild_queue on the newest ops_db\.main\.apply_runs row whose table_name is NULL/);
  assert.match(row.value, /ops_db\.main\.backfill_requests .*state, reason_code, reason and not_before/);
  assert.match(row.value, /blocked \(waits for the owner: .* then ask for the rebuild again\)/);
  assert.equal(guideRows('shop', { epoch: 'e' }).some((r) => r.name === 'Table rebuilds'), false);
});

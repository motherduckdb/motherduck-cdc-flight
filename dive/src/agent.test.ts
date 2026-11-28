import { test } from 'node:test';
import assert from 'node:assert/strict';
import { askAgent, COMMANDS, guideRows, guideSql, REFERENCE_URL, RULES } from './agent.ts';
import { FLIGHT_KEYS, PREVIEW_MINUTES } from './actions.ts';

const ids = { table_action: '00000000-0000-0000-0000-000000000001', epoch: '00000000-0000-0000-0000-000000000004' };

test('the guide holds the seven rules, then only the Flights the source has, then where things are', () => {
  const rows = guideRows('shop', ids);
  assert.deepEqual(rows.map((r) => r.n), rows.map((_, i) => i + 1));
  assert.deepEqual(rows.filter((r) => r.kind === 'rule').map((r) => r.value), [...RULES]);
  assert.deepEqual(rows.filter((r) => r.kind === 'flight').map((r) => [r.name, r.value]), [['table-action', ids.table_action], ['epoch', ids.epoch]]);
  assert.deepEqual(rows.filter((r) => r.kind === 'context').map((r) => r.name), ['source', 'ops database']);
  assert.equal(rows.find((r) => r.name === 'source')?.value, 'shop');
});

test('every Flight kind has a command name', () => {
  assert.deepEqual(Object.keys(COMMANDS).sort(), Object.keys(FLIGHT_KEYS).sort());
});

test('the rules carry the approved protocol', () => {
  assert.equal(RULES.length, 7);
  assert.match(RULES[0], /only by running the action Flights/);
  assert.match(RULES[1], new RegExp(`within ${PREVIEW_MINUTES} minutes`));
  assert.match(RULES[1], /for accept-types, only the real run sends CDC_CONFIRM/);
  assert.equal(RULES[3], "After the dry run, show the user detail and next_steps, and the exact confirmation text when the action has one. Start the real run only after the user says to in this chat. Never decide a confirmation on the user's behalf: show it, and send it only after the user approves it in this chat.");
  assert.match(RULES[4], /Read status, not the exit code/);
  assert.ok(RULES[6].endsWith(REFERENCE_URL));
});

test('the query quotes every value and reads no table', () => {
  const sql = guideSql(guideRows("o'brien", ids));
  assert.match(sql, /'o''brien'/);
  assert.match(sql, /'After the dry run[^']*user''s behalf/);
  assert.doesNotMatch(sql, /"ops"\./);
  assert.match(sql, /AS guide\(n, kind, name, value\)\nORDER BY n$/);
});

test('a cue always asks for a preview', () => {
  assert.equal(askAgent({ verb: 'resync', target: 'public.orders' }), 'You can also ask the agent beside this Dive: “Preview resync on public.orders.”');
});

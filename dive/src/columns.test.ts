// Dropped and renamed columns (map-columns, set-dropped-columns): the hold line, the Map columns
// form's inputs, the real run's confirmation, the drawer's options and its cue.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { lostColumns, lostColumnsText, mapsColumns, retiredColumns, type MapColumns, type TableRow } from './model.ts';
import { defaultChoices, mapInputs, panelInputs, renameTargets, sendable, textParts, unsendableText } from './panel.ts';
import { buildConfig, realRunInputs, REAL_RUN_CONFIRM } from './actions.ts';
import { cueSpec, fixOptions } from './fixes.ts';
import { askAgent, askLostColumns } from './agent.ts';

const diff = (missing: unknown[], added: unknown[]) => JSON.stringify({ schema_version: 3, missing, added });
const row = (o: Partial<TableRow>): TableRow => ({
  source_id: 'shop', table_name: 'public.ck_add', status: 'needs_action', kind: 'blocked', state: 'needs_action', detail: null, behind_s: null,
  expires_in_s: null, expires_at_s: null, since_at_s: null, held_for_s: null, actor: null, actor_action: null,
  chunks: null, chunks_total: null, generation_id: null, gen_state: null, updated_at_s: null, durable_at_s: null,
  epoch: 1, source_epoch: 1, applied_lsn: null, checkpoint_lsn: null, blocked_commit_lsn: '0/5A', blocked_unit: null,
  pin_lsn: null, pin_moved_at_s: null, quarantines: 0, changes_7d: 0, gen_run_status: null, relation_id: 1,
  reason: 'schema_changed', capture_mode: null, ignore_deletes: null, deletes_ignored: null, last_truncate_lsn: null,
  log_start_lsn: null, kept_aside: null, rebuild_error: null, refused_detail: null, waits_for_ingest: null, ...o,
} as TableRow);

test('the hold line names the missing and new columns (approved)', () => {
  const one = diff([['name', 'VARCHAR', 'text']], [['full_name', 'VARCHAR', 'text']]);
  assert.equal(lostColumnsText({ schema_diff: one }), 'Column `name` no longer exists in PostgreSQL. New column `full_name` detected.');
  const two = diff([['a', 'INTEGER', 'integer'], ['b', 'VARCHAR', 'text']], [['c', 'INTEGER', 'integer'], ['d', 'VARCHAR', 'text']]);
  assert.equal(lostColumnsText({ schema_diff: two }), 'Columns `a`, `b` no longer exist in PostgreSQL. New columns `c`, `d` detected.');
  // only the sentence that applies
  assert.equal(lostColumnsText({ schema_diff: diff([['a', 'INTEGER', 'integer']], []) }), 'Column `a` no longer exists in PostgreSQL.');
  assert.deepEqual(lostColumns(one).missing, [{ name: 'name', type: 'VARCHAR', pgType: 'text' }]);
  // an older entry without its PostgreSQL type
  assert.deepEqual(lostColumns(diff([['a', 'INTEGER']], [])).missing, [{ name: 'a', type: 'INTEGER', pgType: null }]);
});

test('only a schema change that loses columns is a map-columns hold', () => {
  const lost = diff([['name', 'VARCHAR', 'text']], []);
  assert.equal(mapsColumns(row({ schema_diff: lost })), true);
  assert.equal(mapsColumns(row({ schema_diff: null })), false); // an older writer
  assert.equal(mapsColumns(row({ schema_diff: diff([], [['x', 'VARCHAR', 'text']]) })), false);
  assert.equal(mapsColumns(row({ schema_diff: lost, reason: 'poison' })), false);
  assert.equal(mapsColumns(row({ schema_diff: 'not json' })), false);
});

test('dropped columns: the drop time only where the entry has one', () => {
  const json = JSON.stringify([['note', 'VARCHAR', 25, -1, 4294967296, '2026-11-30T16:00:00+00:00'], ['tag', 'VARCHAR', 25, -1, 90]]);
  assert.deepEqual(retiredColumns(json), [
    { name: 'note', type: 'VARCHAR', at: '2026-11-30T16:00:00+00:00' },
    { name: 'tag', type: 'VARCHAR', at: null },
  ]);
  assert.deepEqual(retiredColumns(null), []);
  assert.deepEqual(retiredColumns('nope'), []);
});

const cols: MapColumns = {
  missing: [{ name: 'name', type: 'VARCHAR', pgType: 'text' }, { name: 'qty', type: 'INTEGER', pgType: 'integer' }, { name: 'note', type: 'VARCHAR', pgType: 'text' }],
  added: [{ name: 'full_name', type: 'VARCHAR', pgType: 'text' }, { name: 'tag', type: 'VARCHAR', pgType: 'text' }, { name: 'n', type: 'BIGINT', pgType: 'bigint' }],
  retired: ['tag'],
  defaultDrop: 'retire',
};

test('the form: each missing column renamed, dropped keeping old values, or removed', () => {
  // starts with every column dropped per the table's setting
  assert.deepEqual(mapInputs(cols, defaultChoices(cols)), { inputs: { drops: 'name:retire,qty:retire,note:retire' }, ok: true });
  assert.deepEqual(defaultChoices({ ...cols, defaultDrop: 'remove' }).qty, { kind: 'drop', mode: 'remove' });
  // rename targets have the same mirror type (the dry run checks the source types)
  assert.deepEqual(renameTargets(cols, 'name').map((c) => c.name), ['full_name', 'tag']);
  assert.deepEqual(renameTargets(cols, 'qty'), []);
  // each row's own choice goes straight through
  const m = mapInputs(cols, { name: { kind: 'rename', to: 'full_name' }, qty: { kind: 'drop', mode: 'remove' }, note: { kind: 'drop', mode: 'retire' } });
  assert.deepEqual(m, { inputs: { renames: 'name:full_name', drops: 'qty:remove,note:retire' }, ok: true });
  // not ok: no target picked, a target of another type, or one target twice
  assert.equal(mapInputs(cols, { name: { kind: 'rename', to: '' } }).ok, false);
  assert.equal(mapInputs(cols, { qty: { kind: 'rename', to: 'n' } }).ok, false);
  assert.equal(mapInputs(cols, { name: { kind: 'rename', to: 'tag' }, note: { kind: 'rename', to: 'tag' } }).ok, false);
  // the panel waits for the form; its preview sends these inputs
  const spec = { action: 'map-columns' as const, inputs: { table: 'public.ck_add' }, source: 'shop', columns: cols };
  const p = panelInputs(spec, '', '', { name: { kind: 'rename', to: 'full_name' } });
  assert.equal(p.formFirst, true);
  assert.equal(p.literalOk, true);
  assert.deepEqual(p.inputs, { table: 'public.ck_add', renames: 'name:full_name', drops: 'qty:retire,note:retire' });
  const c = buildConfig('map-columns', p.inputs, { dryRun: true });
  assert.deepEqual([c.CDC_ACTION, c.CDC_TABLE, c.CDC_RENAMES, c.CDC_DROPS, c.CDC_DROP_MODE, c.CDC_CONFIRM, c.CDC_DRY_RUN],
    ['map-columns', 'public.ck_add', 'name:full_name', 'qty:retire,note:retire', '', '', '1']);
});

test('a real_run_only action sends the confirmation its dry run returned, else nothing', () => {
  assert.deepEqual(REAL_RUN_CONFIRM, ['map-columns', 'set-dropped-columns', 'set-deletes', 'exclude-columns', 'start']);
  const previewed = { table: 'public.ck_add', droppedColumns: 'remove' };
  assert.deepEqual(realRunInputs('set-dropped-columns', previewed, { status: 'would', confirm: 'SET DROPPED COLUMNS public.ck_add remove' }),
    { ...previewed, confirm: 'SET DROPPED COLUMNS public.ck_add remove' });
  assert.equal(realRunInputs('map-columns', { table: 'public.ck_add' }, { status: 'would' }), null);
  assert.deepEqual(realRunInputs('retry', { table: 'x' }, null), { table: 'x' });
  const real = buildConfig('set-dropped-columns', { ...previewed, confirm: 'SET DROPPED COLUMNS public.ck_add remove' }, { previewId: 'p1' });
  assert.deepEqual([real.CDC_DROPPED_COLUMNS, real.CDC_CONFIRM, real.CDC_PREVIEW_ID, real.CDC_DRY_RUN], ['remove', 'SET DROPPED COLUMNS public.ck_add remove', 'p1', '']);
});

test('the drawer offers Map columns, Retry, Resync and Remove, nothing suggested, and asks the agent', () => {
  const t = row({ schema_diff: diff([['name', 'VARCHAR', 'text']], [['full_name', 'VARCHAR', 'text']]), retired_columns: JSON.stringify([['full_name', 'VARCHAR', 25, -1, 9]]), dropped_columns: 'remove' });
  const opts = fixOptions(t);
  assert.deepEqual(opts.map((o) => o.name), ['Resolve missing columns', 'Retry', 'Resync', 'Remove']);
  assert.ok(!opts.some((o) => o.suggested));
  assert.deepEqual(opts[0].spec?.columns, {
    missing: [{ name: 'name', type: 'VARCHAR', pgType: 'text' }], added: [{ name: 'full_name', type: 'VARCHAR', pgType: 'text' }], retired: ['full_name'], defaultDrop: 'remove',
  });
  assert.equal(cueSpec(t, opts), undefined);
  assert.equal(askLostColumns('public.ck_add'), 'You can also ask the agent beside this Dive: “Which columns of public.ck_add were renamed or dropped?”');
  // a schema_changed hold from an older writer (no schema_diff) keeps the blocked options
  assert.deepEqual(fixOptions(row({})).map((o) => o.name), ['Retry', 'Quarantine', 'Resync', 'Remove']);
});

test('action names in text: "Retry" action is a chip, `name` code style, the rest plain', () => {
  assert.deepEqual(textParts('Use the "Retry" action to apply the mapping.'), [
    { kind: 'text', text: 'Use the ' }, { kind: 'action', text: 'Retry' }, { kind: 'text', text: ' to apply the mapping.' },
  ]);
  assert.deepEqual(textParts('Column `name` no longer exists; use the “Resolve missing columns” action.'), [
    { kind: 'text', text: 'Column ' }, { kind: 'code', text: 'name' }, { kind: 'text', text: ' no longer exists; use the ' },
    { kind: 'action', text: 'Resolve missing columns' }, { kind: 'text', text: '.' },
  ]);
  // a quoted word not followed by "action" stays text
  assert.deepEqual(textParts('the "changed" list'), [{ kind: 'text', text: 'the "changed" list' }]);
  // the map-columns result names Retry, and its spec carries it for the chip
  const t = row({ schema_diff: diff([['name', 'VARCHAR', 'text']], []) });
  assert.equal(fixOptions(t)[0].spec?.next?.Retry?.action, 'retry');
});

test('a column name the Flight can’t carry (comma, colon, edge space) is never sent', () => {
  for (const bad of ['a,b', 'a:b', ' a', 'a ']) assert.equal(sendable(bad), false, bad);
  assert.equal(sendable('full_name'), true);
  const odd: MapColumns = { missing: [{ name: 'a,b', type: 'VARCHAR', pgType: 'text' }, { name: 'c', type: 'VARCHAR', pgType: 'text' }], added: [{ name: 'x:y', type: 'VARCHAR', pgType: 'text' }, { name: 'd', type: 'VARCHAR', pgType: 'text' }], retired: [], defaultDrop: 'retire' };
  // the form refuses the whole mapping, whatever the answers: "a,b" would read as two columns
  assert.equal(mapInputs(odd, defaultChoices(odd)).ok, false);
  assert.equal(mapInputs(odd, { 'a,b': { kind: 'rename', to: 'd' } }).ok, false);
  // a target the Flight can't carry is not offered
  assert.deepEqual(renameTargets(odd, 'c').map((t) => t.name), ['d']);
  assert.equal(unsendableText('a,b'), 'Column `a,b` can’t be resolved here: its name has a comma or a colon, or starts or ends with a space. Use the "Resync" action.');
});

test('the cues for the two actions name them by label (approved)', () => {
  assert.equal(askAgent({ action: 'map-columns', source: 'shop', target: 'public.ck_add' }),
    'You can also ask the agent beside this Dive: “Preview the "Resolve missing columns" action on public.ck_add.”');
  assert.equal(askAgent({ action: 'set-dropped-columns', source: 'shop', target: 'public.ck_add' }),
    'You can also ask the agent beside this Dive: “Preview the "Change dropped-columns setting" action on public.ck_add.”');
});

// Delete handling in the Dive (the "Change delete handling" action, set-deletes): the approved
// copy (2026-12-02), the config, and the Flight’s own preview and results.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { ACTIONS, buildConfig, FLIGHT_KEYS, realRunInputs, REAL_RUN_CONFIRM } from './actions.ts';
import { DELETES_CHOICES, DELETES_HINT, DELETES_LABEL, DELETES_SHOWN } from './model.ts';
import { resultView, VERBATIM } from './panel.ts';

test('the approved copy, exactly', () => {
  assert.equal(ACTIONS['set-deletes'].label, 'Change delete handling');
  assert.equal(ACTIONS['set-deletes'].flight, 'table_action');
  assert.equal(DELETES_LABEL, 'Deletes');
  assert.deepEqual(DELETES_SHOWN, { soft: 'kept and marked', hard: 'removed' });
  assert.equal(DELETES_HINT.join(''), 'Deleted rows stay in the replica with _cdc_deleted set; filter with WHERE NOT _cdc_deleted.');
  // the code spans are the odd parts
  assert.deepEqual(DELETES_HINT.filter((_, i) => i % 2), ['_cdc_deleted', 'WHERE NOT _cdc_deleted']);
  assert.deepEqual(DELETES_CHOICES, [['soft', 'Keep deleted rows'], ['hard', 'Remove deleted rows'], ['default', 'Use the source default']]);
});

test('the config: CDC_DELETES on every table-action run; the choice, then the dry run’s confirmation', () => {
  assert.ok(FLIGHT_KEYS.table_action.includes('CDC_DELETES'));
  assert.ok(REAL_RUN_CONFIRM.includes('set-deletes'));
  for (const v of ['hard', 'soft', 'default']) {
    const dry = buildConfig('set-deletes', { table: 'public.users', deletes: v }, { dryRun: true });
    assert.deepEqual([dry.CDC_ACTION, dry.CDC_TABLE, dry.CDC_DELETES, dry.CDC_CONFIRM, dry.CDC_DRY_RUN], ['set-deletes', 'public.users', v, '', '1'], v);
  }
  const literal = 'SET DELETES public.users soft';
  const sent = realRunInputs('set-deletes', { table: 'public.users', deletes: 'soft' }, { status: 'would', confirm: literal });
  assert.ok(sent);
  const real = buildConfig('set-deletes', sent, { previewId: 'p1' });
  assert.deepEqual([real.CDC_DELETES, real.CDC_CONFIRM, real.CDC_PREVIEW_ID, real.CDC_DRY_RUN], ['soft', literal, 'p1', '']);
  assert.equal(realRunInputs('set-deletes', { table: 'public.users', deletes: 'soft' }, { status: 'would' }), null);
  // other actions on the Flight send it blank
  assert.equal(buildConfig('set-dropped-columns', { table: 'public.users', droppedColumns: 'remove', deletes: 'soft' }, { dryRun: true }).CDC_DELETES, '');
});

test('the Flight’s preview, refusals and results, shown as it wrote them', () => {
  assert.ok(VERBATIM.includes('set-deletes'));
  const spec = { action: 'set-deletes' as const, verb: 'change delete handling', inputs: { table: 'public.users' } };
  const view = (step: 'preview' | 'run', status: string, detail: string, outcome: 'ok' | 'refused' = 'ok') =>
    resultView({ kind: 'finished', step, outcome, result: { status, detail }, message: '' }, spec);
  const append = "public.users is insert-only; its deletes are held or skipped, so delete handling doesn't apply";
  assert.equal(view('preview', 'refused', append, 'refused').text, `Reason: ${append}`);
  const release = 'public.users: delete handling can change once every Flight of this source runs a release with soft delete; deploy this release to all of them first';
  assert.equal(view('preview', 'refused', release, 'refused').text, `Reason: ${release}`);
  const already = "public.users's delete handling is already soft";
  assert.equal(view('preview', 'already', already).text, already);
  const toHard = 'public.users: deleted rows are removed from the next apply run on, and the rows already marked deleted are removed now';
  const done = view('run', 'done', toHard);
  assert.deepEqual([done.title, done.text], ['Change Delete Handling Completed', toHard]);
});

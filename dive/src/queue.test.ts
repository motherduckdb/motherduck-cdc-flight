// The queued rebuilds' lines, help, actions and the source's batch progress.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { observedFacts, resultView, VERBATIM } from './panel.ts';
import { fixOptions } from './fixes.ts';
import { batchLine, details, help, type TableRow } from './model.ts';

const row = (kind: string, over: Partial<TableRow> = {}) => ({ kind, ...over }) as TableRow;

test('a queued rebuild says where it stands', () => {
  assert.equal(details(row('queued', { req_state: 'queued', queue_ahead: 2 })).why, 'Queued (2 ahead)');
  assert.equal(details(row('queued')).why, 'Waiting for a rebuild');
  assert.equal(details(row('retry_wait')).why, 'Waiting to retry');
  assert.equal(details(row('cancelling')).why, 'Stopping the rebuild');
});

test('a blocked rebuild says why from its code, and what to do', () => {
  const t = row('rebuild_blocked', { req_reason_code: 'needs_full_image', req_kind: 'resync' });
  assert.equal(details(t).why, 'Rebuild blocked: an update needs the full old row');
  assert.match(help(t), /Set REPLICA IDENTITY FULL on the source table; then use the "Resync" action\./);
  const first = row('rebuild_blocked', { req_reason_code: 'from a later release', req_kind: 'first_copy' });
  assert.equal(details(first).why, 'Rebuild blocked: it failed');
  assert.match(help(first), /then ask the agent to run “Start first copy”\./);
});

test('the batches shown count while they have work left or blocked', () => {
  const t = (req_state: string, in_batch = true) => row('ok', { req_state, in_batch });
  const rows = [t('complete'), t('running'), t('queued'), t('retry_wait'), t('blocked'), t('cancelled'), t('complete', false)];
  assert.deepEqual(batchLine(rows), { line: '1 of 5 rebuilt · 1 rebuilding · 2 queued · 1 blocked', blocked: 1 });
  assert.equal(batchLine([t('complete'), t('cancelled')]), null);
});

test('a first copy is never promised old data', () => {
  for (const kind of ['rebuilding', 'retry_wait', 'cancelling', 'rebuild_blocked']) {
    const text = help(row(kind, { req_kind: 'first_copy', req_state: 'running', req_reason_code: 'other' }));
    assert.match(text, /first copy/);
    assert.doesNotMatch(text, /keeps|rebuil/);
  }
});

test('a closed first copy says nothing about a later rebuild', () => {
  assert.match(help(row('rebuilding', { req_kind: 'first_copy', req_state: 'complete' })), /keeps its old data/);
});

test('a queued, waiting, running or blocked rebuild offers cancel; a cancelling one says why not', () => {
  const cancel = (kind: string, req_state: string) =>
    fixOptions(row(kind, { req_state, source_id: 's', table_name: 'public.t', state: 'needs_resync' })).find((o) => o.name === 'Cancel queued rebuilds');
  for (const [kind, state] of [['queued', 'queued'], ['retry_wait', 'retry_wait'], ['rebuilding', 'running'], ['rebuild_blocked', 'blocked']])
    assert.deepEqual(cancel(kind, state)?.spec?.inputs, { table: 'public.t' }, kind);
  assert.equal(cancel('cancelling', 'cancelling')?.spec, undefined);
  assert.equal(cancel('cancelling', 'cancelling')?.na, 'This rebuild is already being cancelled.');
  assert.equal(cancel('rebuilding', 'complete'), undefined);
});

test('a cancel preview shows the counts by state and the tables, nothing internal', () => {
  const observed = { scope: 'public.a', asked_through: 1798000000000000, states: { retry_wait: 1, queued: 2 }, tables: ['public.a', 'public.b'] };
  assert.deepEqual(observedFacts(observed, 'cancel-rebuilds'), [['Rebuilds', '2 queued, 1 waiting to retry'], ['Tables', 'public.a, public.b']]);
});

test('resync-all shows the Flight’s own text, which says what this source’s release does', () => {
  assert.ok(VERBATIM.includes('resync-all'));
  assert.deepEqual(observedFacts({ needs_resync: [7, 9] }, 'resync-all'), [['Tables it can resync', '2']]);
  const phase = (detail: string, remaining: number | null) =>
    ({ kind: 'finished', step: 'run', outcome: 'done', result: { status: 'done', detail, remaining, triggered: 'backfill run 3' } }) as never;
  const spec = { action: 'resync-all' as const, verb: 'resync' };
  const one = resultView(phase('started: resync public.a (longest held)', 2), spec);
  assert.equal(one.text, 'started: resync public.a (longest held)');
  assert.equal(one.next, '2 more tables wait for a rebuild.');
  const batch = resultView(phase('rebuild queue: queued 3 tables', null), spec);
  assert.deepEqual([batch.text, batch.next], ['rebuild queue: queued 3 tables', '']);
});

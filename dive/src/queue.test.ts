// The queued rebuilds' lines, help, actions and the source's batch progress.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { batchLine, details, help, type TableRow } from './model.ts';

const row = (kind: string, over: Partial<TableRow> = {}) => ({ kind, ...over }) as TableRow;

test('a queued rebuild says where it stands', () => {
  assert.equal(details(row('queued', { req_state: 'queued', queue_ahead: 2 })).why, 'Queued (2 ahead)');
  assert.equal(details(row('queued')).why, 'Queued for rebuild');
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

test('the newest batch counts while it has work left or blocked', () => {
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

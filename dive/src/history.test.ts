// The History line of an audit row (the table drawer): an owner's action names its actor and
// verb; an action another Flight starts (follow-rename, started by apply) names that Flight,
// whatever the row's actor, and never shows its API name.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import SPEC from '../../flights/actions.json';
import { FLIGHT_STARTED, historyLine, SCHEMA_CHANGES_LABEL, schemaChangesValue, schemaHistoryLine } from './model.ts';

test('a followed rename names the "Apply" Flight, not the owner, by its result', () => {
  const done = 'The "Apply" Flight followed the source table\u2019s rename';
  const other = 'The "Apply" Flight tried to follow the source table\u2019s rename';
  const verb = 'used the "follow-rename" action';
  assert.equal(historyLine('follow-rename', 'owner@example.com', verb, 'done'), done);
  for (const status of ['refused', 'busy', 'failed']) {
    assert.equal(historyLine('follow-rename', 'owner@example.com', verb, status), other, status);
  }
  assert.ok(![done, other].some((line) => line.includes('follow-rename') || line.includes('owner')));
});

test('an owner action keeps its actor and verb', () => {
  assert.equal(historyLine('pause', 'owner@example.com', 'paused the table', 'done'), 'owner paused the table');
  assert.equal(historyLine('retry', '', 'used the "Retry" action', 'refused'), 'someone used the "Retry" action');
});

test('every action the spec marks as started by another Flight has its own History line', () => {
  const started = Object.values(SPEC.flights as Record<string, { actions: Record<string, { started_by?: string }> }>)
    .flatMap((f) => Object.entries(f.actions).filter(([, a]) => a.started_by).map(([name]) => name));
  assert.deepEqual(started.sort(), Object.keys(FLIGHT_STARTED).sort());
});

test('a followed schema change reads as its approved detail and effect, with no actor', () => {
  assert.equal(
    schemaHistoryLine(
      'amount',
      'type changed from numeric(10,2) to numeric(12,2) in the source table',
      "the replica table's column changed from DECIMAL(10,2) to DECIMAL(12,2) in place; its values are kept. No resync needed.",
    ),
    "Column 'amount': type changed from numeric(10,2) to numeric(12,2) in the source table; the replica table's column changed from DECIMAL(10,2) to DECIMAL(12,2) in place; its values are kept. No resync needed.",
  );
  // A table's own change: its first letter capitalised, nothing appended.
  assert.equal(
    schemaHistoryLine(null, "source table renamed from 's.old' to 's.new'", 'the replica table was renamed to match. No resync needed.'),
    "Source table renamed from 's.old' to 's.new'; the replica table was renamed to match. No resync needed.",
  );
});

test('the source page count: its approved label, the number, or "None"', () => {
  assert.equal(SCHEMA_CHANGES_LABEL, 'Schema changes (7 days)');
  assert.equal(schemaChangesValue(0), 'None');
  assert.equal(schemaChangesValue(3), '3');
});

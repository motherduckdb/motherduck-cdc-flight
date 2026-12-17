// The History line of an audit row (the table drawer): an owner's action names its actor and
// verb; an action another Flight starts (follow-rename, started by apply) names that Flight,
// whatever the row's actor, and never shows its API name.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import SPEC from '../../flights/actions.json';
import { FLIGHT_STARTED, historyLine } from './model.ts';

test('a followed rename names the "Apply" Flight, not the owner, by its result', () => {
  const done = 'The "Apply" Flight followed the source table\u2019s rename';
  const other = 'The "Apply" Flight tried to follow the source table\u2019s rename';
  const verb = 'used the "follow-rename" action';
  assert.equal(historyLine('follow-rename', 'carlin@motherduck.com', verb, 'done'), done);
  for (const status of ['refused', 'busy', 'failed']) {
    assert.equal(historyLine('follow-rename', 'carlin@motherduck.com', verb, status), other, status);
  }
  assert.ok(![done, other].some((line) => line.includes('follow-rename') || line.includes('carlin')));
});

test('an owner action keeps its actor and verb', () => {
  assert.equal(historyLine('pause', 'carlin@motherduck.com', 'paused the table', 'done'), 'carlin paused the table');
  assert.equal(historyLine('retry', '', 'used the "Retry" action', 'refused'), 'someone used the "Retry" action');
});

test('every action the spec marks as started by another Flight has its own History line', () => {
  const started = Object.values(SPEC.flights as Record<string, { actions: Record<string, { started_by?: string }> }>)
    .flatMap((f) => Object.entries(f.actions).filter(([, a]) => a.started_by).map(([name]) => name));
  assert.deepEqual(started.sort(), Object.keys(FLIGHT_STARTED).sort());
});

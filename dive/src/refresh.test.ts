import { test } from 'node:test';
import assert from 'node:assert/strict';
import { CHECK_MS, clock, GIVE_UP_MS, keepRows, manualAllowed, passStep, refreshDue, refreshGivenUp, REFRESH_MS } from './refresh.ts';

const at = 1_000_000;
const state = (o: Partial<Parameters<typeof refreshDue>[0]> = {}) => ({ visible: true, busy: false, inFlight: false, lastAt: at, now: at, ...o });

test('the timer: a refresh every minute while visible', () => {
  assert.equal(REFRESH_MS, 60_000);
  assert.ok(CHECK_MS < REFRESH_MS);
  assert.equal(refreshDue(state({ now: at + REFRESH_MS - 1 })), false);
  assert.equal(refreshDue(state({ now: at + REFRESH_MS })), true);
  // a refresh just finished (lastAt moves): the next one is a minute later
  assert.equal(refreshDue(state({ lastAt: at + REFRESH_MS, now: at + REFRESH_MS + 1 })), false);
});

test('paused while hidden; once on return if a minute has passed', () => {
  assert.equal(refreshDue(state({ visible: false, now: at + 10 * REFRESH_MS })), false);
  // back after ten minutes: due at once (the visibility check runs it)
  assert.equal(refreshDue(state({ visible: true, now: at + 10 * REFRESH_MS })), true);
  // back within the minute: not yet
  assert.equal(refreshDue(state({ visible: true, now: at + 20_000 })), false);
});

test('never over an action or another refresh', () => {
  assert.equal(refreshDue(state({ busy: true, now: at + 5 * REFRESH_MS })), false);
  assert.equal(refreshDue(state({ inFlight: true, now: at + 5 * REFRESH_MS })), false);
  assert.equal(manualAllowed({ busy: true, inFlight: false }), false);
  assert.equal(manualAllowed({ busy: false, inFlight: true }), false);
  assert.equal(manualAllowed({ busy: false, inFlight: false }), true);
});

test('rows already shown stay during the re-read; new rows or an error replace them', () => {
  const prev = { key: 'SELECT 1', data: [{ a: 1 }] };
  assert.deepEqual(keepRows(prev, 'SELECT 1', { data: undefined, isError: false }), [{ a: 1 }]);
  assert.deepEqual(keepRows(prev, 'SELECT 1', { data: [{ a: 2 }], isError: false }), [{ a: 2 }]);
  assert.deepEqual(keepRows(prev, 'SELECT 1', { data: [], isError: false }), []);
  assert.equal(keepRows(prev, 'SELECT 1', { data: undefined, isError: true }), undefined);
  // another query (another source's filter): nothing to keep, so it loads
  assert.equal(keepRows(prev, 'SELECT 2', { data: undefined, isError: false }), undefined);
  assert.equal(keepRows(null, 'SELECT 1', { data: undefined, isError: false }), undefined);
});

test('"Updated HH:MM" is the viewer’s clock, 24 h', () => {
  assert.equal(clock(Date.UTC(2026, 10, 30, 17, 5, 59), 'UTC'), '17:05');
  assert.equal(clock(Date.UTC(2026, 10, 30, 0, 0), 'UTC'), '00:00');
});

test('a refresh pass settles only after it was seen pending, never on the previous pass’s success', () => {
  const ok = { isLoading: false, isSuccess: true, isError: false };
  const loading = { isLoading: true, isSuccess: false, isError: false };
  const idle = { isLoading: false, isSuccess: false, isError: false };
  const failed = { isLoading: false, isSuccess: false, isError: true };
  // a provider that keeps the previous status on the first render after the SQL changes
  const run = (renders: (typeof ok)[]) => {
    let seen = false;
    return renders.map((r) => {
      const s = passStep(seen, r);
      seen = s.seen;
      return s.settled;
    });
  };
  assert.deepEqual(run([ok, loading, loading, ok]), [false, false, false, true]);
  assert.deepEqual(run([ok, ok]), [false, false]); // the stale success alone never settles it
  assert.deepEqual(run([idle, loading, failed]), [false, false, true]); // an error settles it too
  assert.deepEqual(run([loading, ok]), [false, true]); // a provider that starts pending
});

test('a re-run that reports the previous data as placeholder is pending, not settled', () => {
  const placeholder = { isLoading: false, isSuccess: true, isError: false, isPlaceholderData: true };
  const fetching = { isLoading: false, isSuccess: true, isError: false, isFetching: true };
  const ok = { isLoading: false, isSuccess: true, isError: false, isPlaceholderData: false, isFetching: false };
  let seen = false;
  const steps = [placeholder, placeholder, ok].map((r) => { const s = passStep(seen, r); seen = s.seen; return s.settled; });
  assert.deepEqual(steps, [false, false, true]);
  assert.deepEqual(passStep(false, fetching), { seen: true, settled: false });
});

test('a refresh with no answer is given up after 30 s; the next one waits a minute from its start', () => {
  assert.equal(GIVE_UP_MS, 30_000);
  assert.equal(refreshGivenUp(at, at + GIVE_UP_MS - 1), false);
  assert.equal(refreshGivenUp(at, at + GIVE_UP_MS), true);
  // given up: lastAt is its start (not a re-read), so the next is due a minute after it started
  assert.equal(refreshDue(state({ lastAt: at, now: at + GIVE_UP_MS + CHECK_MS })), false);
  assert.equal(refreshDue(state({ lastAt: at, now: at + REFRESH_MS })), true);
});

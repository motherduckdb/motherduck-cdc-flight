// delete-source and its source's Flights (approved copy, user 2026-12-02/03): the panel's
// lists and lines, the done text's conditional sentence, rule 1's one exception and the
// "Removing leftover Flights" row, and where the docs links point.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { guideRows, leftoverRows, leftoverSql, LEFTOVER_ADVICE, LEFTOVER_NAME, LEFTOVER_SUMMARY, LEFTOVER_URL, REFERENCE_URL, RULES } from './agent.ts';
import { DOCS_REF, docsUrl } from './docs.ts';
import { ALL_OFF, deleteDoneText, flightRole, NONE_RECORDED, resultView, SCHEDULE_HEADING, SCHEDULE_NOTE, SCHEDULE_STEP, scheduleFlights, scheduleLines, withoutScheduleSteps } from './panel.ts';

const BASE = 'This source has been deleted. The replica databases and the change log are kept.';

test('the approved copy, exactly', () => {
  assert.deepEqual(SCHEDULE_HEADING, { preview: 'It turns off the schedule of', real: 'Schedule turned off' });
  assert.equal(SCHEDULE_NOTE, 'The source’s Flights stay deployed and refuse to act on this source. Delete them in MotherDuck when you no longer need their run history, or ask the agent beside this Dive.');
  assert.equal(ALL_OFF, 'Its Flights no longer run on a schedule. To delete them, which also deletes their run history, ask the agent beside this Dive.');
  assert.equal(NONE_RECORDED, 'No Flights were recorded for this source; turn off their schedules in MotherDuck.');
  assert.equal(LEFTOVER_NAME, 'Removing leftover Flights');
  assert.equal(LEFTOVER_SUMMARY, 'What the agent beside this Dive is told about removing leftover Flights');
});

test('every Flight is named by its role; a command without one is never named', () => {
  const roles = ['preflight', 'ingest', 'apply', 'backfill', 'compact', 'table-action', 'table-membership', 'quarantine', 'epoch', 'delete-source'].map(flightRole);
  assert.deepEqual(roles, ['the "Preflight" Flight', 'the "Ingest" Flight', 'the "Apply" Flight', 'the "Backfill" Flight', 'the "Compact" Flight', 'the "Table action" Flight', 'the "Table membership" Flight', 'the "Quarantine" Flight', 'the "Epoch" Flight', 'the "Delete source" Flight']);
  assert.equal(flightRole('cdc-shop-mystery'), 'another of this source’s Flights');
});

test('the done text: the third sentence only when no schedule can still run', () => {
  const f = (command: string, status: string) => ({ command, status });
  assert.equal(deleteDoneText(undefined), BASE); // a Flight that predates the list says nothing more
  assert.equal(deleteDoneText(null), BASE);
  assert.equal(deleteDoneText([]), `${BASE} ${NONE_RECORDED}`);
  // an `already` re-run after a clean deletion finds no rows: the first run removed them
  assert.equal(deleteDoneText([], 'already'), BASE);
  const off = [f('ingest', 'unscheduled'), f('apply', 'was_unscheduled'), f('delete-source', 'skipped:self'), f('compact', 'skipped:missing')];
  assert.equal(deleteDoneText(off), `${BASE} ${ALL_OFF}`);
  for (const left of ['failed:IOException', 'skipped:renamed', 'skipped:owner'])
    assert.equal(deleteDoneText([...off, f('epoch', left)]), BASE, left);
});

test('one line per Flight that may still run, from result.flights', () => {
  const lines = scheduleLines([
    { command: 'ingest', status: 'failed:PermissionException' },
    { command: 'epoch', status: 'skipped:renamed' },
    { command: 'quarantine', status: 'skipped:owner' },
    { command: 'mystery', status: 'skipped:owner' },
    { command: 'apply', status: 'unscheduled' },
    { command: 'compact', status: 'skipped:missing' },
    { command: 'delete-source', status: 'skipped:self' },
  ]);
  assert.deepEqual(lines, [
    'Turn off the schedule of the "Ingest" Flight in MotherDuck.',
    'The "Epoch" Flight wasn’t changed: its name changed. Turn off its schedule in MotherDuck if it still runs.',
    'The "Quarantine" Flight wasn’t changed: it’s owned by someone else. Turn off its schedule in MotherDuck if it still runs.',
    'Another of this source’s Flights wasn’t changed: it’s owned by someone else. Turn off its schedule in MotherDuck if it still runs.',
  ]);
});

test('the Flight’s own schedule next steps are replaced by those lines; others stay', () => {
  for (const step of [
    'turn off the schedule of cdc-shop-ingest in MotherDuck, or run delete-source again',
    "cdc-shop-epoch wasn't changed (its name changed): turn off its schedule in MotherDuck if it still runs",
    'no Flights were recorded for this source: turn off their schedules in MotherDuck',
  ])
    assert.ok(SCHEDULE_STEP.test(step), step);
  // no list for it, so the panel keeps it as the Flight wrote it
  const unread = "the source's Flights couldn't be read: turn off their schedules in MotherDuck";
  for (const step of ['the DBA runs: DROP PUBLICATION x;', 'run delete-source again to finish removing its cdc_ops rows', unread])
    assert.ok(!SCHEDULE_STEP.test(step), step);
});

test('with no list (Flights it couldn’t read, or an older Flight), the Flight’s steps all stay', () => {
  const unread = "the source's Flights couldn't be read: turn off their schedules in MotherDuck";
  const ingest = 'turn off the schedule of cdc-shop-ingest in MotherDuck, or run delete-source again';
  assert.deepEqual(withoutScheduleSteps([unread], null), [unread]);
  assert.deepEqual(withoutScheduleSteps([ingest, 'the DBA runs: x'], null), [ingest, 'the DBA runs: x']);
  // with a list, the panel's own lines replace the schedule steps
  assert.deepEqual(withoutScheduleSteps([ingest, 'the DBA runs: x'], [{ command: 'ingest', status: 'failed:X' }]), ['the DBA runs: x']);
  const spec = { action: 'delete-source' as const, verb: 'delete', inputs: {} };
  const done = resultView({ kind: 'finished', step: 'run', outcome: 'ok', result: { status: 'done', flights: null, nextSteps: [unread] }, message: '' }, spec);
  assert.deepEqual([done.text, done.next], [BASE, '']); // the step shows under Next
  // an older Flight's `already` keeps today's empty text
  const old = resultView({ kind: 'finished', step: 'run', outcome: 'ok', result: { status: 'already', flights: null }, message: '' }, spec);
  assert.equal(old.text, '');
});

test('the lists parse; anything else is no list', () => {
  assert.deepEqual(scheduleFlights('[{"command":"ingest","id":"i","name":"n","status":"unscheduled"}]'), [{ command: 'ingest', id: 'i', name: 'n', status: 'unscheduled' }]);
  assert.equal(scheduleFlights(null), null);
  assert.equal(scheduleFlights('nope'), null);
  assert.deepEqual(scheduleFlights('[{"x":1}]'), []);
});

test('the result box: done and already carry the text and the lines', () => {
  const spec = { action: 'delete-source' as const, verb: 'delete', inputs: {} };
  const flights = [{ command: 'ingest', status: 'unscheduled' }, { command: 'apply', status: 'failed:IOException' }];
  const done = resultView({ kind: 'finished', step: 'run', outcome: 'ok', result: { status: 'done', flights }, message: '' }, spec);
  assert.deepEqual([done.text, done.next], [BASE, 'Turn off the schedule of the "Apply" Flight in MotherDuck.']);
  const already = resultView({ kind: 'finished', step: 'run', outcome: 'ok', result: { status: 'already', flights: [flights[0]] }, message: '' }, spec);
  assert.deepEqual([already.text, already.next], [`${BASE} ${ALL_OFF}`, '']);
  const rerun = resultView({ kind: 'finished', step: 'run', outcome: 'ok', result: { status: 'already', flights: [] }, message: '' }, spec);
  assert.equal(rerun.text, BASE); // not "No Flights were recorded": the first run removed the rows
});

test('rule 1’s one exception points at the row and its steps', () => {
  assert.equal(RULES[0], `Act on this source only by running the action Flights listed here. Never write to the ops database or to the replica databases yourself, and never create, edit, schedule or delete a Flight, except when the user asks you to remove the Flights a deleted source left behind: then follow the "Removing leftover Flights" row in this guide ([steps](${LEFTOVER_URL})).`);
  assert.equal(LEFTOVER_URL, docsUrl('operations.md#removing-leftover-flights'));
});

test('the row: in a guide with a "Delete source" Flight, and alone on the Overview', () => {
  const advice = (flights: Record<string, string>) => guideRows('shop', flights, 'ops_db').filter((r) => r.kind === 'advice').map((r) => r.name);
  assert.ok(advice({ table_action: 'a', delete_source: 'd' }).includes(LEFTOVER_NAME));
  assert.ok(!advice({ table_action: 'a' }).includes(LEFTOVER_NAME));
  const row = guideRows('shop', { delete_source: 'd' }, 'ops_db').find((r) => r.name === LEFTOVER_NAME)!;
  assert.equal(row.value, LEFTOVER_ADVICE('ops_db'));
  assert.match(row.value, /ops_db\.main\.deleted_sources .* every ops_db\.main\.audit row with action = 'delete-source', dry_run = false .* the union of their result\.flights/);
  assert.match(row.value, /Delete the "Delete source" Flight last\. Never delete a Flight that isn't in that list, another source's Flight, or the "Notifier" Flight or the "Setup" Flight\.$/);
  // the Overview: the row and its context, never the per-source rules
  const rows = leftoverRows('ops_db');
  assert.deepEqual(rows.map((r) => [r.kind, r.name]), [['advice', LEFTOVER_NAME], ['context', 'ops database'], ['context', 'reference']]);
  assert.equal(rows[2].value, `Full reference: ${REFERENCE_URL}`);
  assert.match(leftoverSql('ops_db'), /^-- Agent guide: removing the Flights a deleted source left behind\. Follow this row\./);
  assert.doesNotMatch(leftoverSql('ops_db'), /only by running the action Flights/);
});

test('docs links point at main outside a release bundle', () => {
  assert.equal(DOCS_REF, 'main');
  assert.equal(REFERENCE_URL, 'https://github.com/motherduckdb/motherduck-cdc-flight/blob/main/docs/actions-api.md');
});

import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  byRun, dropped, emptyText, fieldsText, LOG_DEFAULTS, logQuery, LOGS_NOTE, LOGS_OFF, NEWEST, NO_LINES, NO_LINES_UNKNOWN, PAGE_LINES, REDACTED,
  RUN_NO_LINES, runParts, WARNING_DETAILS, warningText, windowsFor, type LogRow,
} from './logs.ts';

test('the approved copy, exactly', () => {
  assert.equal(LOGS_NOTE, 'Lines are written when a run finishes; a run still going has none yet.');
  assert.equal(LOGS_OFF, 'Logs are off for this source. To turn them on, set [logs] enabled = true in its deploy file and redeploy its Flights.');
  assert.equal(NO_LINES, 'No log lines in this window.');
  assert.equal(NO_LINES_UNKNOWN, 'No log lines in this window. If logs are off for this source, its Flights write none: see [logs] in its deploy file.');
  assert.equal(RUN_NO_LINES, 'This run wrote no log lines: it was killed, or failed before it connected. Its run log in MotherDuck has the details.');
  assert.equal(REDACTED, 'A value was redacted from this run’s lines. Please report it to MotherDuck support: it means a code path logged something it shouldn’t.');
  assert.equal(WARNING_DETAILS, 'Details are in the Flight’s run log.');
  assert.equal(NEWEST, 'Newest lines');
  assert.equal(dropped(3), '3 lines were dropped (over the per-run limit).');
  assert.equal(dropped(1), '1 line was dropped (over the per-run limit).');
});

test('which empty state: off, unknown, a failed run, or simply none', () => {
  const run = (status: string | null) => ({ ...LOG_DEFAULTS, run: { id: 'r1', status } });
  assert.equal(emptyText(false, LOG_DEFAULTS), LOGS_OFF);
  assert.equal(emptyText(false, run('failed')), LOGS_OFF); // off explains it better
  assert.equal(emptyText(true, run('failed')), RUN_NO_LINES); // only when logs are known on
  assert.equal(emptyText(null, run('failed')), NO_LINES_UNKNOWN); // logs may be off: say so
  assert.equal(emptyText(true, run('done')), NO_LINES);
  assert.equal(emptyText(true, LOG_DEFAULTS), NO_LINES);
  assert.equal(emptyText(null, LOG_DEFAULTS), NO_LINES_UNKNOWN); // NULL or no column: unknown, never "off"
});

test('windows: 1 h, 24 h (the default), 7 d, capped at the retention', () => {
  assert.equal(LOG_DEFAULTS.window, '24h');
  assert.deepEqual(windowsFor(null).map((w) => w.label), ['1 h', '24 h', '7 d']); // unknown: the default 7 days
  assert.deepEqual(windowsFor(7).map((w) => w.label), ['1 h', '24 h', '7 d']);
  assert.deepEqual(windowsFor(3).map((w) => w.label), ['1 h', '24 h']);
  assert.deepEqual(windowsFor(1).map((w) => w.label), ['1 h', '24 h']);
});

test('the query: commands, kinds (timings off by default), one more line than a page', () => {
  const x = logQuery('shop', LOG_DEFAULTS);
  assert.deepEqual(x, { source: 'shop', hours: 24, commands: null, kinds: ['event', 'warning', 'result', 'note'], failedOnly: false, table: null, runId: null, offset: 0, limit: PAGE_LINES + 1 });
  assert.equal(PAGE_LINES, 500);
  const y = logQuery('shop', { ...LOG_DEFAULTS, window: '7d', command: 'actions', run: { id: 'r9', status: null }, table: 'public.orders', page: 2 });
  assert.equal(y.hours, 168);
  assert.deepEqual(y.commands, ['table-action', 'table-membership', 'quarantine', 'epoch', 'delete-source']);
  assert.equal(y.runId, 'r9');
  assert.equal(y.table, 'public.orders');
  assert.equal(y.offset, 1000);
});

const line = (o: Partial<LogRow>): LogRow => ({
  source_id: 'shop', run_id: 'r1', command: 'ingest', flight_name: 'cdc-shop-ingest', flight_run_id: '01a22e3b-1111-2222', run_at_s: 1, run_status: 'done',
  run_lines: 42, redacted: 0, dropped: 0, seq: 0, ts_s: 1, kind: 'event', node: 'apply_unit', status: 'ok', level: null, table_name: null, fields: '{}', ...o,
});

test('lines group by run, in the order given', () => {
  const runs = byRun([line({ seq: 0 }), line({ seq: 1 }), line({ run_id: 'r0', seq: 0, run_status: 'failed' })]);
  assert.deepEqual(runs.map((r) => [r.run_id, r.lines.map((l) => l.seq)]), [['r1', [0, 1]], ['r0', [0]]]);
});

test('the run header (approved form): status, lines, the Flight name and its run id', () => {
  const [r] = byRun([line({})]);
  assert.deepEqual(runParts(r), { status: 'done', lines: '42 lines', flight: 'cdc-shop-ingest run 01a22e3b' });
  // outside a Flight (no name, no Flight run id): the command and its own run id
  const [cli] = byRun([line({ flight_name: null, flight_run_id: null, run_id: '13b1e6ebcafe', run_lines: 1 })]);
  assert.deepEqual(runParts(cli), { status: 'done', lines: '1 line', flight: 'ingest run 13b1e6eb' });
});

test('a line: its fields as key=value, without the table it already shows', () => {
  assert.equal(fieldsText({ table_name: 'public.orders', fields: '{"effect":"insert","key":"public.orders","rows":120}' }), 'effect=insert rows=120');
  assert.equal(fieldsText({ table_name: null, fields: '{"counts":{"a":1},"key":"slot"}' }), 'counts={"a":1} key=slot');
  assert.equal(fieldsText({ table_name: null, fields: 'not json' }), '');
  // a result line's status is its own column: not repeated
  assert.equal(fieldsText({ table_name: null, status: 'failed', fields: '{"error":"OperationalError","status":"failed","step":"apply"}' }), 'error=OperationalError step=apply');
});

test('a warning: its template filled from args, "?" where dropped, then its error type', () => {
  assert.equal(
    warningText('{"args":["public.orders","?"],"error_type":"OperationalError","logger":"cdc","template":"retrying %s after %.1f s"}'),
    'retrying public.orders after ? s (OperationalError)',
  );
  assert.equal(warningText('{"template":"100%% done, %s left"}'), '100% done, ? left'); // no args at all
  assert.equal(warningText('{"args":[3],"template":"%d tables"}'), '3 tables');
});

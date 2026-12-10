// Column exclusion in the Dive (USER-APPROVED copy, 2026-12-01): the "Change excluded columns"
// form, the "Enable" form's optional field, the drawer row and the unverified hold's option.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { ACTIONS, buildConfig, FLIGHT_KEYS, realRunInputs, REAL_RUN_CONFIRM } from './actions.ts';
import { excludeSpec, fixOptions } from './fixes.ts';
import { EXCLUDED_HINT, EXCLUDED_LABEL, excludedColumns, quotedNames, type TableRow } from './model.ts';
import { consequence, ENABLE_EXCLUDE_FIELD, EXCLUDE_FIELD, FIELD_PREVIEW, panelInputs, resultView, VERBATIM } from './panel.ts';

test('the approved copy, exactly', () => {
  assert.equal(ACTIONS['exclude-columns'].label, 'Change excluded columns');
  assert.equal(EXCLUDED_LABEL, 'Excluded columns');
  assert.equal(EXCLUDED_HINT, 'Never stored in MotherDuck; the mirror has no such columns.');
  assert.deepEqual(EXCLUDE_FIELD, { label: 'Columns to exclude', help: 'Comma-separated column names. Leave blank to exclude none. Key columns can’t be excluded.' });
  assert.deepEqual(ENABLE_EXCLUDE_FIELD, { label: 'Columns to exclude (optional)', help: 'Excluded from the start, so their values are never captured.' });
  assert.equal(FIELD_PREVIEW, 'Preview');
});

test('the drawer row: the names quoted, from apply_status.excluded_columns', () => {
  assert.equal(quotedNames(excludedColumns('["email","phone"]')), "'email', 'phone'");
  assert.deepEqual(excludedColumns(null), []);
  assert.deepEqual(excludedColumns('not json'), []);
  assert.deepEqual(excludedColumns('{"names":["x"]}'), []);
});

test('the config: both keys on every table-membership run; the form’s list, then the dry run’s confirmation', () => {
  assert.deepEqual(FLIGHT_KEYS.table_membership, ['CDC_ACTION', 'CDC_TABLE', 'CDC_FORCE', 'CDC_CONFIRM', 'CDC_EXCLUDE', 'CDC_EXCLUDED_COLUMNS', 'CDC_DRY_RUN', 'CDC_PREVIEW_ID', 'CDC_REQUEST_ID']);
  assert.ok(REAL_RUN_CONFIRM.includes('exclude-columns'));
  const dry = buildConfig('exclude-columns', { table: 'public.users', excludedColumns: 'email, phone' }, { dryRun: true });
  assert.deepEqual([dry.CDC_ACTION, dry.CDC_TABLE, dry.CDC_EXCLUDED_COLUMNS, dry.CDC_EXCLUDE, dry.CDC_CONFIRM, dry.CDC_DRY_RUN], ['exclude-columns', 'public.users', 'email, phone', '', '', '1']);
  const literal = 'EXCLUDE COLUMNS public.users 0123456789ab';
  const sent = realRunInputs('exclude-columns', { table: 'public.users', excludedColumns: 'email, phone' }, { status: 'would', confirm: literal });
  assert.ok(sent);
  const real = buildConfig('exclude-columns', sent, { previewId: 'p1' });
  assert.deepEqual([real.CDC_EXCLUDED_COLUMNS, real.CDC_CONFIRM, real.CDC_PREVIEW_ID, real.CDC_DRY_RUN], ['email, phone', literal, 'p1', '']);
  // no confirmation from the dry run: nothing to send
  assert.equal(realRunInputs('exclude-columns', { table: 'public.users' }, { status: 'would' }), null);
  // Enable: the optional list as CDC_EXCLUDE; blank when none
  assert.equal(buildConfig('add', { table: 'public.users', exclude: 'ssn' }, { dryRun: true }).CDC_EXCLUDE, 'ssn');
  assert.equal(buildConfig('add', { table: 'public.users' }, { dryRun: true }).CDC_EXCLUDE, '');
  // other actions on the Flight send them blank
  assert.equal(buildConfig('remove', { table: 'public.users', excludedColumns: 'x', exclude: 'y' }, { dryRun: true }).CDC_EXCLUDED_COLUMNS, '');
});

const row = (o: Partial<TableRow>): TableRow => ({ source_id: 'shop', table_name: 'public.users', status: 'ok', kind: 'ok', state: 'live', reason: null, capture_mode: null, ...o } as TableRow);

test('the form: prefilled with the table’s list; the typed list is what the preview sends', () => {
  const spec = excludeSpec(row({ excluded_columns: '["email","phone"]' }));
  assert.equal(spec.action, 'exclude-columns');
  assert.deepEqual(spec.field, { input: 'excludedColumns', ...EXCLUDE_FIELD, value: 'email, phone' });
  const start = panelInputs(spec, '', '');
  assert.deepEqual([start.formFirst, start.literalOk, start.inputs.excludedColumns], [true, true, 'email, phone']);
  assert.equal(panelInputs(spec, '', '', {}, '  ssn,email ').inputs.excludedColumns, 'ssn,email');
  assert.equal(panelInputs(spec, '', '', {}, '').inputs.excludedColumns, ''); // blank: exclude none
  assert.equal(excludeSpec(row({})).field?.value, '');
  // the Enable form: the optional field, blank to start
  const enable = fixOptions(row({ kind: 'not_enabled', state: null })).find((o) => o.name === 'Enable')!.spec!;
  assert.deepEqual(enable.field, { input: 'exclude', ...ENABLE_EXCLUDE_FIELD, value: '' });
  assert.equal(panelInputs(enable, '', '', {}, 'ssn').inputs.exclude, 'ssn');
});

test('the unverified hold: "Change excluded columns" replaces Resync, for that code only', () => {
  const held = { status: 'needs_action', kind: 'catalog_changed', state: 'needs_action' };
  const opts = fixOptions(row({ ...held, reason: 'unverified_schema_change', excluded_columns: '["email"]' }));
  assert.deepEqual(opts.map((o) => o.name), ['Change excluded columns', 'Remove']);
  assert.equal(opts[0].suggested, true);
  assert.deepEqual(opts[0].spec, excludeSpec(row({ ...held, reason: 'unverified_schema_change', excluded_columns: '["email"]' })));
  const append = fixOptions(row({ ...held, reason: 'unverified_schema_change', capture_mode: 'append' }));
  assert.deepEqual(append.map((o) => o.name), ['Change excluded columns', 'Start from log', 'Remove']);
  for (const reason of ['pk_replaced', 'column_rewrite'])
    assert.equal(fixOptions(row({ ...held, reason }))[0].name, 'Resync', reason);
});

test('the Flight’s preview, refusals and results, shown as it wrote them', () => {
  assert.ok(VERBATIM.includes('exclude-columns'));
  const spec = { action: 'exclude-columns' as const, verb: 'change excluded columns', inputs: { table: 'public.users' } };
  const refused = "public.users: 'id' is a key column, so it can't be excluded";
  assert.equal(resultView({ kind: 'finished', step: 'preview', outcome: 'refused', result: { status: 'refused', detail: refused }, message: '' }, spec).text, `Reason: ${refused}`);
  const already = "public.users's excluded columns are already 'email'";
  assert.equal(resultView({ kind: 'finished', step: 'preview', outcome: 'ok', result: { status: 'already', detail: already }, message: '' }, spec).text, already);
  const done = 'public.users: column \'email\' is excluded from the "Ingest" Flight\'s next run onward';
  const v = resultView({ kind: 'finished', step: 'run', outcome: 'ok', result: { status: 'done', detail: done }, message: '' }, spec);
  assert.deepEqual([v.title, v.text], ['Change excluded columns completed', done]);
  const resync = resultView({ kind: 'finished', step: 'run', outcome: 'ok', result: { status: 'done', detail: `${done}; a resync started`, triggered: 'backfill run 7' }, message: '' }, spec);
  assert.deepEqual([resync.title, resync.text], ['Change excluded columns started', `${done}; a resync started`]);
  // the mirror stays "mirror": no rewording (other actions say "replica table")
  const failed = 'public.users: the excluded columns changed, but starting its resync failed (RuntimeError)';
  assert.equal(resultView({ kind: 'finished', step: 'run', outcome: 'failed', result: { status: 'failed', detail: failed }, message: '' }, spec).text, `Reason: ${failed}`);
});

test('the Enable preview: the Flight’s sentence for columns excluded from the start', () => {
  const detail = "register public.users; columns 'email', 'phone' are excluded from the start, so their values are never captured, then start its backfill";
  assert.equal(consequence('add', {}, detail), "Columns 'email', 'phone' are excluded from the start, so their values are never captured.");
  const waiting = "register public.users; column 'ssn' is excluded from the start, so its values are never captured; it takes effect once every Flight that reads the change log runs a release with column exclusion; until then the columns are still captured, then start its backfill";
  assert.equal(consequence('add', {}, waiting), "Column 'ssn' is excluded from the start, so its values are never captured; it takes effect once every Flight that reads the change log runs a release with column exclusion; until then the columns are still captured.");
  // the newer release's waiting form (no "never captured" until it takes effect)
  const newer = "register public.users; column 'ssn' is excluded from the start; it takes effect once every Flight that reads the change log runs a release with column exclusion; until then the columns are still captured, then start its backfill";
  assert.equal(consequence('add', {}, newer), "Column 'ssn' is excluded from the start; it takes effect once every Flight that reads the change log runs a release with column exclusion; until then the columns are still captured.");
  assert.equal(consequence('add', {}, 'register public.users, then start its backfill'), null);
});

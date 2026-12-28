// Loading, empty and failed queries render as three different things: a count or an empty
// list ("0 tables", "No actions") shows only after its query answered with no rows.
// The screens are bundled as the Dive is, with runtime/query-stub.tsx as the query hook,
// and rendered to HTML in one fixed query state.
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as esbuild from 'esbuild';
import { createRequire } from 'node:module';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import * as Q from './queries';
import { LOG_DEFAULTS, LOGS_OFF, logQuery, NO_LINES, NO_LINES_UNKNOWN, PAGE_LINES, REDACTED, RUN_NO_LINES, WARNING_DETAILS, type LogFilter } from './logs';
import type { StubAnswer } from '../runtime/query-stub';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const ENTRY = `
import { createElement as h } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { Overview } from './src/screens/overview';
import { SourcePage } from './src/screens/source';
import { Drawer } from './src/screens/drawer';
import { LogsPage } from './src/screens/logs';
import { ActionContext, ActionText } from './src/action';
const SCREENS = { overview: Overview, source: SourcePage, drawer: Drawer, logs: LogsPage };
export const render = (name) => renderToStaticMarkup(h(SCREENS[name]));
export const html = render;
// a text as the owner sees it: every action may be opened
const owner = { open: () => {}, blocked: () => null, readOnly: null, flights: {}, flightsLoading: false };
export const renderOwner = (name) => renderToStaticMarkup(h(ActionContext.Provider, { value: owner }, h(SCREENS[name])));
export const renderText = (text, actions) => renderToStaticMarkup(h(ActionContext.Provider, { value: owner }, h(ActionText, { text, actions })));
`;
const out = esbuild.buildSync({
  stdin: { contents: ENTRY, resolveDir: root, loader: 'tsx' },
  bundle: true, write: false, format: 'cjs', platform: 'node', jsx: 'automatic', logLevel: 'silent',
  alias: { '@motherduck/react-sql-query': resolve(root, 'runtime', 'query-stub.tsx') },
});
const mod = { exports: {} as { render: (name: string) => string; renderOwner: (name: string) => string; html: (name: string) => string; renderText: (text: string, actions: Record<string, unknown>) => string } };
new Function('module', 'exports', 'require', out.outputFiles[0].text)(mod, mod.exports, createRequire(import.meta.url));

type Name = 'opsColumns' | 'sourceStatus' | 'tableStatus' | 'tableHistory' | 'schemaChanges' | 'sourceSlots' | 'sourcePackages' | 'latestRelease' | 'runLogs' | 'logsSetting' | 'lastRuns' | 'other';
const SQL: [string, Name][] = [
  [Q.opsColumns(), 'opsColumns'],
  [Q.sourcePackages(Q.ALL), 'sourcePackages'],
  [Q.latestRelease(), 'latestRelease'],
  [Q.runLogs(logQuery('shop', LOG_DEFAULTS)), 'runLogs'],
  [Q.logsSetting(Q.ALL, new Set()), 'logsSetting'],
  [Q.lastRuns(Q.ALL), 'lastRuns'],
  [Q.sourceStatus(Q.ALL), 'sourceStatus'],
  [Q.tableStatus(Q.ALL, new Set()), 'tableStatus'],
  [Q.tableHistory(Q.ALL), 'tableHistory'],
  [Q.tableHistory(Q.ALL, new Set()), 'tableHistory'], // the probe answered nothing: audit rows only
  [Q.schemaChanges(Q.ALL, new Set()), 'schemaChanges'],
  [Q.sourceSlots(Q.ALL), 'sourceSlots'],
];
const nameOf = (sql: string): Name => SQL.find(([s]) => s === sql)?.[1] ?? 'other';

const SOURCE = { source_id: 'shop' };
const TABLE = { source_id: 'shop', table_name: 'public.orders', state: 'live' };
const PENDING: StubAnswer = { isLoading: true };
const NOT_STARTED: StubAnswer = {}; // before the first fetch: neither loading nor done

/** Render `screen` with each query answering `answers[name]` (any other query: no rows). */
function render(screen: 'overview' | 'source' | 'drawer', answers: Partial<Record<Name, StubAnswer>>): string {
  return renderHtml(screen, answers).replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ');
}
/** The same, as HTML (for a class or an attribute). */
function renderHtml(screen: 'overview' | 'source' | 'drawer', answers: Partial<Record<Name, StubAnswer>>): string {
  const g = globalThis as unknown as { __answer: (sql: string) => StubAnswer; __diveState: Record<string, unknown> };
  g.__answer = (sql) => answers[nameOf(sql)] ?? answers.other ?? { data: [] };
  g.__diveState = { view: screen === 'overview' ? 'overview' : 'source', source: 'shop', table: screen === 'drawer' ? 'public.orders' : null };
  return mod.exports.render(screen);
}

const COUNTS = /\b0 tables|0 enabled|0 of 0|No source has reported|No status for source|has no status in cdc_ops|No actions on this table/;

test('a slow load shows Loading, never a count or an empty list', () => {
  for (const pending of [PENDING, NOT_STARTED])
    for (const screen of ['overview', 'source', 'drawer'] as const) {
      const html = render(screen, { other: pending });
      assert.match(html, /Loading…/, screen);
      assert.doesNotMatch(html, COUNTS, screen);
    }
});

test('sources answered, tables still loading: Loading, not "0 tables"', () => {
  for (const screen of ['overview', 'source'] as const) {
    const html = render(screen, { sourceStatus: { data: [SOURCE] }, tableStatus: PENDING });
    assert.match(html, /Loading…/, screen);
    assert.doesNotMatch(html, COUNTS, screen);
  }
});

test('a source that really has no tables shows 0, with no Loading', () => {
  const overview = render('overview', { sourceStatus: { data: [SOURCE] }, tableStatus: { data: [] } });
  assert.match(overview, /0 tables replicating/);
  assert.doesNotMatch(overview, /Loading…/);
  const source = render('source', { sourceStatus: { data: [SOURCE] }, tableStatus: { data: [] } });
  assert.match(source, /Tables · 0 enabled/);
  assert.doesNotMatch(source, /Loading…/);
});

test('a failing query shows its error, not 0 and not Loading', () => {
  const boom = { error: new Error('Catalog Error: boom') };
  for (const screen of ['overview', 'source', 'drawer'] as const) {
    const html = render(screen, { sourceStatus: { data: [SOURCE] }, tableStatus: boom });
    assert.match(html, /Couldn’t read the status: Catalog Error: boom/, screen);
    assert.doesNotMatch(html, COUNTS, screen);
    assert.doesNotMatch(html, /Loading…/, screen);
  }
});

test('the drawer history: Loading, then its rows or "No actions", or the error', () => {
  const base = { sourceStatus: { data: [SOURCE] }, tableStatus: { data: [TABLE] } };
  const loading = render('drawer', { ...base, tableHistory: PENDING });
  assert.match(loading, /History Loading…/);
  assert.doesNotMatch(loading, /No actions on this table/);
  assert.match(render('drawer', { ...base, tableHistory: { data: [] } }), /History No actions on this table in the last 30 days\./);
  assert.match(render('drawer', { ...base, tableHistory: { error: new Error('boom') } }), /History Couldn’t read the status: boom/);
});

test('the WAL card has no OK pill until its slots are read', () => {
  const base = { sourceStatus: { data: [SOURCE] }, tableStatus: { data: [TABLE] } };
  const loading = render('source', { ...base, sourceSlots: PENDING });
  assert.match(loading, /WAL limit and slot WAL limit used/);
  assert.match(loading, /Slots Loading…/);
  assert.match(render('source', { ...base, sourceSlots: { data: [] } }), /WAL limit and slot OK/);
});

test('a lost-columns hold: its line in code style, and the dropped columns with the setting', () => {
  const held = {
    ...TABLE, status: 'needs_action', kind: 'blocked', state: 'needs_action', reason: 'schema_changed', blocked_commit_lsn: '0/5A',
    schema_diff: JSON.stringify({ schema_version: 3, missing: [['name', 'VARCHAR', 'text']], added: [['full_name', 'VARCHAR', 'text']] }),
    retired_columns: JSON.stringify([['note', 'VARCHAR', 25, -1, 90, '2026-11-30T16:00:00+00:00'], ['tag', 'VARCHAR', 25, -1, 80]]),
    dropped_columns: 'remove', dropped_columns_source: 'table',
  };
  const raw = (() => {
    const g = globalThis as unknown as { __answer: (sql: string) => StubAnswer; __diveState: Record<string, unknown> };
    const answers: Partial<Record<Name, StubAnswer>> = { sourceStatus: { data: [SOURCE] }, tableStatus: { data: [held] } };
    g.__answer = (sql) => answers[nameOf(sql)] ?? { data: [] };
    g.__diveState = { view: 'source', source: 'shop', table: 'public.orders' };
    return mod.exports.render('drawer');
  })();
  assert.match(raw, /Column <code[^>]*>name<\/code> no longer exists in PostgreSQL\. New column <code[^>]*>full_name<\/code> detected\./);
  const text = raw.replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ');
  assert.match(text, /Dropped columns note · dropped at the source 2026-11-30 16:00:00 UTC; old values kept/);
  assert.match(text, /tag · dropped at the source; old values kept/);
  assert.match(text, /Dropped columns: remove them from MotherDuck \(set for this table\)/);
  assert.match(text, /Resolve missing columns .* Retry .* Resync .* Remove/);
});

test('excluded columns: the row when the table has any, and the action for the owner on every registered table', () => {
  const drawer = (row: Record<string, unknown>, owner: boolean) => {
    const g = globalThis as unknown as { __answer: (sql: string) => StubAnswer; __diveState: Record<string, unknown> };
    const answers: Partial<Record<Name, StubAnswer>> = { sourceStatus: { data: [SOURCE] }, tableStatus: { data: [{ ...TABLE, ...row }] } };
    g.__answer = (sql) => answers[nameOf(sql)] ?? { data: [] };
    g.__diveState = { view: 'source', source: 'shop', table: 'public.orders' };
    return (owner ? mod.exports.renderOwner('drawer') : mod.exports.render('drawer')).replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').replace(/&#x27;/g, "'");
  };
  const some = { kind: 'ok', excluded_columns: '["email","phone"]' };
  // approved: label, the names quoted, the hint under them
  assert.match(drawer(some, false), /Excluded columns 'email', 'phone' Never stored in MotherDuck; the mirror has no such columns\./);
  assert.doesNotMatch(drawer(some, false), /Change excluded columns/); // a viewer can't run it
  assert.match(drawer(some, true), /the mirror has no such columns\. Change excluded columns/);
  // none: no row; the owner still has the action, also on a table not enabled yet
  for (const kind of ['ok', 'not_enabled']) {
    assert.doesNotMatch(drawer({ kind }, false), /Excluded columns|Never stored/, kind);
    assert.match(drawer({ kind }, true), /Excluded columns Change excluded columns/, kind);
    assert.doesNotMatch(drawer({ kind }, true), /Never stored/, kind);
  }
  assert.doesNotMatch(drawer({ kind: 'removed', excluded_columns: '["email"]' }, true), /Excluded columns|Change excluded columns/);
  // the unverified hold: its option replaces Resync, and its text's action opens it
  const held = drawer({ status: 'needs_action', kind: 'catalog_changed', state: 'needs_action', reason: 'unverified_schema_change' }, true);
  assert.match(held, /Change excluded columns Confirm which columns to exclude; this resyncs the table\. Change excluded columns /);
  assert.doesNotMatch(held, /Preview resync|Preview change excluded columns/);
});

test('delete handling: the row, its source, the hint for kept rows, and the action for the owner', () => {
  const drawer = (row: Record<string, unknown>, owner: boolean) => {
    const g = globalThis as unknown as { __answer: (sql: string) => StubAnswer; __diveState: Record<string, unknown> };
    const answers: Partial<Record<Name, StubAnswer>> = { sourceStatus: { data: [SOURCE] }, tableStatus: { data: [{ ...TABLE, kind: 'ok', ...row }] } };
    g.__answer = (sql) => answers[nameOf(sql)] ?? { data: [] };
    g.__diveState = { view: 'source', source: 'shop', table: 'public.orders' };
    return (owner ? mod.exports.renderOwner('drawer') : mod.exports.render('drawer')).replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ');
  };
  // approved: label "Deletes", the value, the hint under kept rows
  const soft = drawer({ deletes: 'soft', deletes_source: 'table' }, true);
  assert.match(soft, /Deletes Deletes: kept and marked \(set for this table\) Change delete handling Deleted rows stay in the replica with _cdc_deleted set; filter with WHERE NOT _cdc_deleted \./);
  const hard = drawer({ deletes: 'hard', deletes_source: 'source' }, true);
  assert.match(hard, /Deletes: removed \(this source’s default\) Change delete handling/);
  assert.doesNotMatch(hard, /_cdc_deleted/);
  // a viewer who can't run it sees the row only
  const viewer = drawer({ deletes: 'soft', deletes_source: 'table' }, false);
  assert.match(viewer, /Deletes: kept and marked \(set for this table\) Deleted rows stay/);
  assert.doesNotMatch(viewer, /Change delete handling/);
  // not reported (an older writer), insert-only, removed: no section
  for (const row of [{}, { deletes: 'hard', capture_mode: 'append' }, { deletes: 'soft', kind: 'removed' }])
    assert.doesNotMatch(drawer(row, true), /Deletes:|Change delete handling/, JSON.stringify(row));
});

test('the Overview’s Agent guide: only for the owner, only the leftover-Flights row', () => {
  const g = globalThis as unknown as { __answer: (sql: string) => StubAnswer; __diveState: Record<string, unknown> };
  g.__answer = (sql) => (sql.includes('-- Agent guide: removing the Flights')
    ? { data: [{ n: 1, kind: 'advice', name: 'Removing leftover Flights', value: 'Only when the user asks' }] }
    : { data: [] });
  g.__diveState = { view: 'overview' };
  const text = (html: string) => html.replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ');
  assert.match(text(mod.exports.renderOwner('overview')), /Agent guide What the agent beside this Dive is told about removing leftover Flights/);
  assert.doesNotMatch(text(mod.exports.render('overview')), /Agent guide|leftover Flights/);
});

test('the History names actions by their labels, never their API names', () => {
  const at = 1_764_000_000;
  const hist = [
    { source_id: 'shop', table_name: 'public.orders', at_s: at, actor: 'alice@example.com', action: 'map-columns', dry_run: true, status: 'would' },
    { source_id: 'shop', table_name: 'public.orders', at_s: at - 60, actor: 'alice@example.com', action: 'accept-types', dry_run: false, status: 'done' },
    { source_id: 'shop', table_name: 'public.orders', at_s: at - 120, actor: 'alice@example.com', action: 'retry', dry_run: false, status: 'done' },
    { source_id: 'shop', table_name: 'public.orders', at_s: at - 180, actor: 'alice@example.com', action: 'start-snapshot', dry_run: true, status: 'would' },
  ];
  const html = render('drawer', { sourceStatus: { data: [SOURCE] }, tableStatus: { data: [TABLE] }, tableHistory: { data: hist } }).replace(/&quot;/g, '"');
  assert.match(html, /alice previewed the "Resolve missing columns" action/);
  assert.match(html, /alice used the "Confirm type change" action/);
  assert.match(html, /alice used the "Retry" action/);
  assert.match(html, /alice previewed the "Start first copy" action/);
  assert.doesNotMatch(html, /map-columns|accept-types|start-snapshot/);
});

test('an action chip keeps the word "action" after it; a name the screen can’t open stays quoted', () => {
  const spec = { source: 'shop', action: 'retry', inputs: { table: 'public.orders' }, target: 'public.orders', verb: 'retry', would: '' };
  const html = mod.exports.renderText('then use the "Retry" action; or (2) use the "Resync" action.', { Retry: spec });
  const text = html.replace(/<[^>]+>/g, '');
  assert.equal(text, 'then use the Retry action; or (2) use the “Resync” action.');
  assert.match(html, /<button[^>]*title="Open the “Retry” action"[^>]*>Retry<\/button> action<\/span>;/);
});

/** The raw HTML of `screen`, each query answering `answers[name]` (any other: no rows). */
function html(screen: 'overview' | 'source', answers: Partial<Record<Name, StubAnswer>>): string {
  const g = globalThis as unknown as { __answer: (sql: string) => StubAnswer; __diveState: Record<string, unknown> };
  g.__answer = (sql) => answers[nameOf(sql)] ?? { data: [] };
  g.__diveState = { view: screen, source: 'shop', table: null };
  return mod.exports.html(screen);
}

test('"0.2.0 is available" links to that release on PyPI, in a new tab, beside "How to upgrade"', () => {
  const answers = {
    sourceStatus: { data: [SOURCE] },
    tableStatus: { data: [TABLE] },
    sourcePackages: { data: [{ source_id: 'shop', command: 'apply', package: '0.1.0', package_version: '0.1.0' }] },
    latestRelease: { data: [{ latest: '0.2.0' }] },
  } satisfies Partial<Record<Name, StubAnswer>>;
  const link = '<a href="https://pypi.org/project/motherduck-cdc-flight/0.2.0/" target="_blank" rel="noopener noreferrer"';
  const page = html('source', answers);
  assert.match(page, /Registered package 0\.1\.0/);
  assert.ok(page.includes(link), page);
  assert.match(page, />0\.2\.0 is available<\/a>/);
  assert.match(page, /<a href="https:\/\/github\.com\/motherduckdb\/motherduck-cdc-flight\/blob\/main\/docs\/upgrading\.md" target="_blank" rel="noopener noreferrer"[^>]*>How to upgrade<\/a>/);
  const overview = html('overview', answers);
  assert.ok(overview.includes(link), 'the Overview card links the same release');
  assert.match(overview, />0\.2\.0 is available<\/a>/);
  // up to date, or PyPI unreadable: no flag and no link on either screen
  for (const latest of [{ data: [{ latest: '0.1.0' }] }, { error: new Error('no egress') }]) {
    for (const screen of ['source', 'overview'] as const) {
      const out = html(screen, { ...answers, latestRelease: latest });
      assert.ok(!out.includes('pypi.org') && !out.includes('is available'), screen);
    }
  }
});

/** The Logs screen's text under filter `f`, each query answering `answers[name]` (any other:
 * no rows; runLogs is the query for `f`). */
function logsText(answers: Partial<Record<Name, StubAnswer>>, f: LogFilter = LOG_DEFAULTS): string {
  const g = globalThis as unknown as { __answer: (sql: string) => StubAnswer; __diveState: Record<string, unknown> };
  const mine = Q.runLogs(logQuery('shop', f));
  g.__answer = (sql) => (sql === mine ? answers.runLogs : answers[nameOf(sql)]) ?? { data: [] };
  g.__diveState = { view: 'logs', source: 'shop', table: null, logs: f };
  // a <wbr> is a place to wrap, not a space
  return mod.exports.render('logs').replace(/<wbr\/?>/g, '').replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ');
}
const LINE = { source_id: 'shop', run_id: 'r1', command: 'ingest', flight_name: 'cdc-shop-ingest', flight_run_id: '01a22e3b-aaaa', run_at_s: 1796076833, run_status: 'failed', run_lines: 2, redacted: 1, dropped: 3 };

test('Logs: loading, then the right empty state, never a guess', () => {
  assert.match(logsText({ runLogs: PENDING }), /Loading…/);
  assert.doesNotMatch(logsText({ runLogs: PENDING }), /No log lines/);
  // the setting still loading: Loading, not an empty state
  assert.match(logsText({ runLogs: { data: [] }, logsSetting: PENDING }), /Loading…/);
  // no flights.logs_enabled (or NULL): unknown, never "off"
  assert.ok(logsText({ runLogs: { data: [] }, logsSetting: { data: [{ source_id: 'shop', logs_enabled: null, logs_days: null }] } }).includes(NO_LINES_UNKNOWN));
  assert.ok(logsText({ runLogs: { data: [] }, logsSetting: { data: [{ source_id: 'shop', logs_enabled: false, logs_days: null }] } }).includes(LOGS_OFF));
  const on = logsText({ runLogs: { data: [] }, logsSetting: { data: [{ source_id: 'shop', logs_enabled: true, logs_days: 7 }] } });
  assert.ok(on.includes(NO_LINES) && !on.includes(NO_LINES_UNKNOWN));
  // a failed query shows its error
  assert.match(logsText({ runLogs: { error: new Error('boom') } }), /boom/);
});

test('Logs: runs with their header, lines, warning note, redacted badge and dropped count', () => {
  const text = logsText({
    logsSetting: { data: [{ source_id: 'shop', logs_enabled: true, logs_days: 7 }] },
    runLogs: { data: [
      { ...LINE, seq: 0, ts_s: 1796076834, kind: 'event', node: 'apply_unit', status: 'ok', level: null, table_name: 'public.orders', fields: '{"effect":"insert","key":"public.orders","rows":120}' },
      { ...LINE, seq: 1, ts_s: 1796076835, kind: 'warning', node: null, status: null, level: 'WARNING', table_name: null, fields: '{"args":["?"],"error_type":"OperationalError","template":"retry %s"}' },
    ] },
  });
  assert.match(text, /ingest · \S+ \S+ \S+ · failed · 2 lines · cdc-shop-ingest run 01a22e3b/);
  assert.match(text, /apply_unit ok public\.orders effect=insert rows=120/);
  assert.ok(text.includes('retry ? (OperationalError)') && text.includes(WARNING_DETAILS));
  assert.ok(text.includes('Redacted') && text.includes(REDACTED));
  assert.ok(text.includes('3 lines were dropped (over the per-run limit).'));
  assert.doesNotMatch(text, /Older lines/); // a page or less
  // the approved column heads, once per run, over its lines
  assert.match(text, /cdc-shop-ingest run 01a22e3b .*Time Kind Step Status Table Details \S+ event apply_unit ok public\.orders/i);
  assert.equal(text.split('Time Kind Step Status Table Details').length - 1, 1);
});

test('Logs: a snake_case step or status may wrap at its underscores, not mid-word', () => {
  const g = globalThis as unknown as { __answer: (sql: string) => StubAnswer; __diveState: Record<string, unknown> };
  g.__answer = (sql) => (nameOf(sql) === 'runLogs' ? { data: [{ ...LINE, seq: 0, ts_s: 1, kind: 'event', node: 'append_durable', status: 'not_started', level: null, table_name: null, fields: '{}' }] } : { data: [] });
  g.__diveState = { view: 'logs', source: 'shop', table: null };
  const out = mod.exports.render('logs');
  assert.ok(out.includes('append_<wbr/>durable') && out.includes('not_<wbr/>started'), out.slice(-600));
});

test('Logs: the column heads and the lines share one grid by area, so they line up at any width', () => {
  const g = globalThis as unknown as { __answer: (sql: string) => StubAnswer; __diveState: Record<string, unknown> };
  g.__answer = (sql) => (nameOf(sql) === 'runLogs' ? { data: [{ ...LINE, seq: 0, ts_s: 1, kind: 'event', node: 'n', status: 'ok', level: null, table_name: null, fields: '{}' }] } : { data: [] });
  g.__diveState = { view: 'logs', source: 'shop', table: null };
  const out = mod.exports.render('logs');
  assert.match(out, /role="list" class="loglines"/);
  const rows = out.split('class="lrow"').slice(1).map((r) => [...r.split('role="listitem"')[0].matchAll(/grid-area:([a-z]+)/g)].map((m) => m[1]));
  assert.equal(rows.length, 2); // the heads and the one line
  assert.deepEqual(rows[0], ['time', 'kind', 'step', 'status', 'table', 'details']);
  assert.deepEqual(rows[1].slice(0, 6), rows[0]);
});

test('Logs: a failed run with no lines says why only when logs are known on', () => {
  const failed: LogFilter = { ...LOG_DEFAULTS, run: { id: 'r1', status: 'failed' } };
  const setting = (logs_enabled: boolean | null) => ({ logsSetting: { data: [{ source_id: 'shop', logs_enabled, logs_days: 7 }] }, runLogs: { data: [] } });
  assert.ok(logsText(setting(true), failed).includes(RUN_NO_LINES));
  const unknown = logsText(setting(null), failed);
  assert.ok(unknown.includes(NO_LINES_UNKNOWN) && !unknown.includes(RUN_NO_LINES));
  assert.ok(logsText(setting(false), failed).includes(LOGS_OFF));
});

test('Logs: a run chip hides the Window buttons, which don’t apply to a run', () => {
  const runs = (f: LogFilter) => logsText({ runLogs: { data: [] } }, f);
  assert.match(runs(LOG_DEFAULTS), /Window 1 h 24 h 7 d/);
  const run = runs({ ...LOG_DEFAULTS, run: { id: '13b1e6ebcafe', status: null } });
  assert.doesNotMatch(run, /Window|24 h/);
  assert.match(run, /Run 13b1e6eb/);
  // a table chip keeps them
  assert.match(runs({ ...LOG_DEFAULTS, table: 'public.orders' }), /Window 1 h 24 h 7 d/);
});

test('Logs: "Older lines" past a page, "Newest lines" once paged back', () => {
  const many = (n: number) => ({ runLogs: { data: Array.from({ length: n }, (_, i) => ({ ...LINE, seq: i, ts_s: 1796076834, kind: 'event', node: 'n', status: 'ok', level: null, table_name: null, fields: '{}' })) } });
  const first = logsText(many(PAGE_LINES + 1));
  assert.ok(first.includes('Older lines') && !first.includes('Newest lines'));
  const middle = logsText(many(PAGE_LINES + 1), { ...LOG_DEFAULTS, page: 1 });
  assert.ok(middle.includes('Older lines') && middle.includes('Newest lines'));
  assert.ok(middle.indexOf('Older lines') < middle.indexOf('Newest lines'));
  const last = logsText(many(3), { ...LOG_DEFAULTS, page: 2 });
  assert.ok(!last.includes('Older lines') && last.includes('Newest lines'));
  // paged past the end (lines aged out): the empty state, and the way back
  const past = logsText({ runLogs: { data: [] }, logsSetting: { data: [{ source_id: 'shop', logs_enabled: true, logs_days: 7 }] } }, { ...LOG_DEFAULTS, page: 3 });
  assert.ok(past.includes(NO_LINES) && past.includes('Newest lines'));
  assert.doesNotMatch(logsText({ runLogs: PENDING }, { ...LOG_DEFAULTS, page: 1 }), /Newest lines/); // not while loading
  // a failed read past the first page: its error, and still the way back (never "Older")
  const failed = logsText({ runLogs: { error: new Error('boom') } }, { ...LOG_DEFAULTS, page: 1 });
  assert.ok(failed.includes('boom') && failed.includes('Newest lines') && !failed.includes('Older lines'));
  assert.doesNotMatch(logsText({ runLogs: { error: new Error('boom') } }), /Newest lines/); // the first page: nowhere to go back to
});

test('a phone: the rows of fixed columns and the fact lists carry the classes that reflow them', () => {
  const page = renderHtml('source', {
    sourceStatus: { data: [{ ...SOURCE, retained_bytes: 1000, safe_wal_size: 9000 }] }, tableStatus: { data: [TABLE] },
    sourceSlots: { data: [{ source_id: 'shop', slot_name: 'md_cdc_shop', is_current: true, retained_bytes: 1000, wal_status: 'reserved', epoch: 1 }] },
  });
  assert.match(page, /class="stack-sm"[^>]*>(?:(?!class="stack-sm").)*md_cdc_shop/); // the slot row
  assert.ok((page.match(/<dl class="facts"/g) ?? []).length >= 1);
  const drawer = renderHtml('drawer', {
    sourceStatus: { data: [SOURCE] }, tableStatus: { data: [TABLE] },
    tableHistory: { data: [{ source_id: 'shop', table_name: 'public.orders', at_s: 1, action: 'pause', dry_run: false, status: 'done', actor: 'alice@example.com', run_id: 'f1' }] },
  });
  assert.match(drawer, /<aside[^>]*class="drawer-pane"/);
  assert.match(drawer, /class="stack-sm"/); // the History entry
  // the page wrapper (index.tsx renders the screens inside it)
  assert.match(readFileSync(new URL('./index.tsx', import.meta.url), 'utf8'), /<div className="page" style=\{\{ maxWidth: 1360/);
});

test('a phone: a source card’s name line wraps, so the Read replica tag is never clipped', () => {
  const html = renderHtml('overview', { sourceStatus: { data: [SOURCE] }, tableStatus: { data: [TABLE] } });
  assert.match(html, /<span style="display:inline-flex;flex-wrap:wrap;align-items:center;gap:6px;min-width:0"><button[^>]*aria-label="Show or hide tables for shop"/);
});

test('the links into Logs: the Source page and its Pipeline runs, and the drawer', () => {
  const source = render('source', {
    sourceStatus: { data: [SOURCE] }, tableStatus: { data: [TABLE] },
    lastRuns: { data: [{ source_id: 'shop', ingest_run_id: 'i1', ingest_status: 'drained', apply_run_id: 'a1', apply_status: 'done' }] },
  });
  assert.match(source, / Logs /);
  assert.equal(source.split('Last run’s log lines').length - 1, 2); // Ingest and Apply
  const none = render('source', { sourceStatus: { data: [SOURCE] }, tableStatus: { data: [TABLE] } });
  assert.doesNotMatch(none, /Last run’s log lines/); // no run id known: no link
  const drawer = render('drawer', {
    sourceStatus: { data: [SOURCE] }, tableStatus: { data: [TABLE] },
    tableHistory: { data: [{ source_id: 'shop', table_name: 'public.orders', at_s: 1, action: 'pause', dry_run: false, status: 'done', actor: 'alice@example.com', run_id: 'f1' }] },
  });
  assert.match(drawer, /Log lines for this table, last 24 h/);
  assert.match(drawer, /This run’s lines/);
});

test('the History shows a followed schema change by its approved texts, with no actor', () => {
  const hist = [
    { source_id: 'shop', table_name: 'public.orders', at_s: 2, kind: 'schema', action: 'column_retyped', dry_run: false, status: 'done', actor: null, column_name: 'amount', detail: 'type changed from numeric(10,2) to numeric(12,2) in the source table', effect: "the replica table's column changed from DECIMAL(10,2) to DECIMAL(12,2) in place; its values are kept. No resync needed.", run_id: 'w1' },
    { source_id: 'shop', table_name: 'public.orders', at_s: 1, kind: 'schema', action: 'table_relabelled', dry_run: false, status: 'done', actor: null, column_name: null, detail: "source table renamed from 'public.old' to 'public.orders'", effect: 'the replica table was renamed to match. No resync needed.', run_id: 'r1' },
  ];
  const html = render('drawer', { sourceStatus: { data: [SOURCE] }, tableStatus: { data: [TABLE] }, tableHistory: { data: hist } }).replace(/&quot;/g, '"').replace(/&#x27;/g, "'");
  assert.match(html, /Column 'amount': type changed from numeric\(10,2\) to numeric\(12,2\) in the source table; the replica table's column changed/);
  assert.match(html, /Source table renamed from 'public\.old' to 'public\.orders'; the replica table was renamed to match\. No resync needed\./);
  assert.doesNotMatch(html, /someone|column_retyped|table_relabelled/);
});

test('the source page shows its schema change count only once the count answers', () => {
  const base = { sourceStatus: { data: [SOURCE] }, tableStatus: { data: [] } };
  const pending = render('source', { ...base, schemaChanges: PENDING });
  assert.doesNotMatch(pending, /Schema changes \(7 days\)/);
  assert.match(render('source', { ...base, schemaChanges: { data: [] } }), /Schema changes \(7 days\) None /);
  assert.match(render('source', { ...base, schemaChanges: { data: [{ source_id: 'shop', changes: 2 }] } }), /Schema changes \(7 days\) 2 /);
});

test('mixed packages say so on both screens, with How to upgrade', () => {
  const rows = [['apply', '0.1.0'], ['ingest', '0.2.0']].map(([command, v]) => ({ source_id: 'shop', command, package: v, package_version: v }));
  const answers = {
    sourceStatus: { data: [SOURCE] },
    tableStatus: { data: [TABLE] },
    sourcePackages: { data: rows },
    latestRelease: { data: [{ latest: '0.2.0' }] },
  } satisfies Partial<Record<Name, StubAnswer>>;
  const page = html('source', answers);
  assert.match(page, /Mixed packages: 0\.1\.0 \(apply\); 0\.2\.0 \(ingest\)/);
  assert.match(page, />How to upgrade<\/a>/);
  assert.match(html('overview', answers), /mixed packages/);
});

test('an older ops database: no flights table shows no package line and no error; no version reads unknown', () => {
  const answers = { sourceStatus: { data: [SOURCE] }, tableStatus: { data: [TABLE] }, latestRelease: { data: [{ latest: '0.2.0' }] } };
  const gone = { ...answers, sourcePackages: { error: new Error('Catalog Error: Table with name flights does not exist') } };
  for (const screen of ['source', 'overview'] as const) {
    const out = html(screen, gone);
    assert.doesNotMatch(out, /Registered package|mixed packages|is available|Catalog Error/);
    assert.match(out, /shop/);
  }
  const blank = { ...answers, sourcePackages: { data: [{ source_id: 'shop', command: 'apply', package: null, package_version: null }] } };
  assert.match(html('source', blank), /Registered package unknown/);
});

test('packages that could not be read are said, and a partial rollout is one Overview line', () => {
  const answers = { sourceStatus: { data: [SOURCE] }, tableStatus: { data: [TABLE] } };
  const has = { opsColumns: { data: [{ col: 'flights.package_version' }] } };
  const broken = { ...answers, ...has, sourcePackages: { error: new Error('IO Error: share') } };
  for (const screen of ['source', 'overview'] as const) {
    const out = html(screen, broken);
    assert.match(out, /Couldn’t read the registered packages/);
    assert.doesNotMatch(out, /IO Error/);
  }
  // no flights table: nothing to read, so nothing is said
  assert.doesNotMatch(html('overview', { ...broken, opsColumns: { data: [] } }), /registered packages/);
  const rows = [['shop', '0.6.1'], ['orders', '0.7.0']].map(([source_id, v]) => ({ source_id, command: 'apply', package: v, package_version: v }));
  const out = html('overview', { ...answers, ...has, sourcePackages: { data: rows } });
  assert.match(out, /Sources are registered with different packages: 0\.6\.1 \(shop\); 0\.7\.0 \(orders\)/);
  assert.match(out, />How to upgrade<\/a>/);
});

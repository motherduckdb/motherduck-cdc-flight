// The Setup view rendered (as src/loading.test.ts renders the screens): the Overview's cards
// and a source's Setup page, for the owner and for any other viewer, with cdc_ops.setup
// answering the preview's rows (scripts/dive_preview.py), failing (an ops db from before the
// Setup Flight) or still loading.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as esbuild from 'esbuild';
import { createRequire } from 'node:module';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import * as Q from './queries';
import { NEXT, REACH_LABEL, REACH_TIMED_OUT, WAL_WARNING_POSSIBLE } from './setup/text';
import type { StubAnswer } from '../runtime/query-stub';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const ENTRY = `
import { createElement as h } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { SetupCards, SetupPage } from './src/setup/view';
import { ActionContext } from './src/action';
const SCREENS = { cards: SetupCards, page: SetupPage };
export { REACH_TIMEOUT_MS as reachTimeout } from './src/setup/view';
export { PREVIEW_TIMEOUT_MS as previewTimeout } from './src/action';
const owner = { open: () => {}, blocked: () => null, readOnly: null, flights: { '*': { setup: 'setup-flight' } }, flightsLoading: false, holdBusy: () => {}, afterRun: () => {} };
const viewer = { ...owner, blocked: () => 'Read-only: you are not the owner.', readOnly: 'Read-only: you are not the owner.' };
export const render = (name, who) => renderToStaticMarkup(h(ActionContext.Provider, { value: who === 'owner' ? owner : viewer }, h(SCREENS[name])));
`;
const out = esbuild.buildSync({
  stdin: { contents: ENTRY, resolveDir: root, loader: 'tsx' },
  bundle: true, write: false, format: 'cjs', platform: 'node', jsx: 'automatic', logLevel: 'silent',
  alias: { '@motherduck/react-sql-query': resolve(root, 'runtime', 'query-stub.tsx') },
});
const mod = { exports: {} as { render: (name: string, who: string) => string; reachTimeout: number; previewTimeout: number } };
new Function('module', 'exports', 'require', out.outputFiles[0].text)(mod, mod.exports, createRequire(import.meta.url));

const row = (source: string, over: Record<string, unknown>) => ({
  source_id: source, stop: 's0_answers', state: 'waiting', code: null, at_s: 1765400000, updated_by: 'alice@example.com',
  next_actor: 'owner', next_cli: null, secret_name: null, secret_present: false, reach_tcp: null, reach_tls: null,
  reach_name_match: null, checks: null, failing_items: [], release: '0.5.0', progress: null, registered: false, ca_label: 'Amazon RDS', unconfirmed: [], ingest_seen: false, shown: true, ...over,
});
const ROWS = [
  row('setup_b_secret', { stop: 'b_database', code: 'reach_ok', secret_name: 'cdc_setup_b_secret_pg', secret_present: true, reach_tcp: true, reach_tls: true, reach_name_match: true }),
  row('setup_c', { stop: 'c_approval', code: 'check_ok', secret_present: true, checks: JSON.stringify([{ id: 'wal_level', ok: true, value: 'logical' }]) }),
  row('setup_failed_wal', { stop: 'failed', state: 'failed', code: 'start_failed_preflight', progress: JSON.stringify({ flights: true, slot: true, ingest_on: false, backfills: [] }) }),
  row('setup_done', { stop: 'done', state: 'ok', code: 'start_ok', ingest_seen: true, shown: false }),
  row('setup_unconfirmed', { stop: 'done', state: 'ok', code: 'backfill_unconfirmed', ingest_seen: true, shown: true, unconfirmed: ['public.orders'] }),
];

function render(name: 'cards' | 'page', who: 'owner' | 'viewer', setup: StubAnswer, source = 'setup_b_secret'): string {
  const g = globalThis as unknown as { __answer: (sql: string) => StubAnswer; __diveState: Record<string, unknown> };
  const setupSql = Q.setupStatus(Q.ALL, new Set()); // the stub's column probe finds none
  g.__answer = (sql) => (sql.startsWith(setupSql) ? setup : { data: [] });
  g.__diveState = { view: name === 'page' ? 'setup' : 'overview', source };
  return mod.exports.render(name, who).replace(/<[^>]+>/g, ' ').replace(/&quot;/g, '"').replace(/&#x27;/g, "'").replace(/&amp;/g, '&').replace(/\s+/g, ' ');
}

test('reach\'s wait for its run is bounded like the panel\'s preview', () => {
  assert.equal(mod.exports.reachTimeout, mod.exports.previewTimeout);
  assert.equal(mod.exports.reachTimeout, 3 * 60_000);
  assert.equal(REACH_TIMED_OUT, 'The connection test didn’t finish within 3 minutes. Test the connection again; the "Setup" Flight’s run log is in MotherDuck.');
});

test('the Overview: a card per open setup, a failed one too; none once done and synced', () => {
  const html = render('cards', 'viewer', { data: ROWS });
  for (const s of ['setup_b_secret', 'setup_c', 'setup_failed_wal']) assert.match(html, new RegExp(`Setting up ${s}`));
  assert.doesNotMatch(html, /Setting up setup_done/);
  assert.match(html, /Setting up setup_unconfirmed.*The backfill of the table public\.orders hasn’t started yet\./);
  // not registered: the slot may not exist ("possibly", and the WAL sentence's "if")
  assert.ok(html.includes(WAL_WARNING_POSSIBLE) && html.includes('possibly the slot md_cdc_setup_failed_wal'));
  assert.match(html, /Open setup/);
  // the setup guide only for the owner
  assert.doesNotMatch(html, /told about setting up a source/);
  assert.match(render('cards', 'owner', { data: ROWS }), /told about setting up a source/);
});

test('the Overview without cdc_ops.setup, or before it answers: no card and no error', () => {
  for (const answer of [{ error: new Error('Table with name setup does not exist') }, { isLoading: true }, {}] as StubAnswer[]) {
    const html = render('cards', 'owner', answer);
    assert.equal(html.trim(), '');
  }
});

test('the Setup page: the owner gets the stop\'s buttons; any other viewer sees progress only', () => {
  const owner = render('page', 'owner', { data: ROWS });
  assert.match(owner, /Setting up setup_b_secret/);
  assert.match(owner, /Step 1 · The answers.*Step 2 · The server.*Step 3 · The database and the secret.*Step 4 · Approval and start/);
  assert.ok(owner.includes(NEXT.b_secret.replace('{secret}', 'cdc_setup_b_secret_pg')));
  assert.match(owner, new RegExp(REACH_LABEL));
  assert.match(owner, /Check the database/);
  assert.doesNotMatch(owner, /Plan and start/);
  assert.match(owner, /MotherDuck reached the PostgreSQL server for source setup_b_secret/);
  const viewer = render('page', 'viewer', { data: ROWS });
  assert.ok(viewer.includes(NEXT.b_secret.replace('{secret}', 'cdc_setup_b_secret_pg')));
  // no button and no guide; the next step's text may still name the action
  assert.doesNotMatch(viewer, new RegExp(`${REACH_LABEL}|told about setting up`));
  assert.equal(viewer.split('Check the database').length, 2);
  assert.equal(owner.split('Check the database').length, 3);
  // at C: check again, or plan and start; the check's items show
  const c = render('page', 'owner', { data: ROWS }, 'setup_c');
  assert.match(c, /Plan and start/);
  assert.match(c, /wal_level ok · logical/);
  // a source with no setup row
  assert.match(render('page', 'viewer', { data: ROWS }, 'nope'), /No setup is recorded for this source\./);
  assert.match(render('page', 'viewer', { isLoading: true }), /Loading…/);
});

test('a queued first copy that is blocked keeps the card and says why', () => {
  const rows = [row('setup_blocked', { stop: 'done', state: 'ok', code: 'start_ok', ingest_seen: true, shown: true, blocked: ['public.orders'], blocked_codes: ['out_of_memory'] })];
  const html = render('cards', 'owner', { data: rows });
  assert.match(html, /The first copy of the table public\.orders is blocked: the copy ran out of memory\. Open the table to see what to do\./);
});

// The Setup view: the org-wide Setup Flight under '*', the setup rows at each state the
// Setup page shows, the next step and the failed-start text's WAL sentence, the plan lines, reach's
// one-run config, start's real-run confirmation, the setup guide, and no read of cdc_deploy.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { join } from 'node:path';
import { buildConfig, FLIGHT_KEYS, realRunInputs, REAL_RUN_CONFIRM, SETUP_ACTIONS } from './actions.ts';
import { guideRows, PASTED_SECRET_RULE, RULES, setupRows, setupSql } from './agent.ts';
import { flightIn, mergeFlights, ORG_WIDE, sourceIds } from './flights.ts';
import { resultView } from './panel.ts';
import * as Q from './queries.ts';
import { buttonsFor, doneList, nextStep, planGroups, reachConfig, reachFact, setupRow, stopIndex, walWarning } from './setup/model.ts';
import { backfillProgress, backfillUnconfirmed, checkValue, checkWould, STOP_LABELS, slotPossible, WAL_WARNING_POSSIBLE, failedText, NEXT, REACH_FAILED, reachFailed, reachPassed, STOP_REGISTERED, STOP_UNREGISTERED, WAL_WARNING } from './setup/text.ts';

/** A setupStatus row (src/queries.ts), as the query returns it. */
const row = (over: Record<string, unknown>) => ({
  source_id: 'shop', stop: 's0_answers', state: 'waiting', code: null, at_s: 1765400000, updated_by: 'owner@example.com',
  next_actor: 'owner', next_cli: null, secret_name: 'cdc_shop_pg', secret_present: false,
  reach_tcp: null, reach_tls: null, reach_name_match: null, checks: null, failing_items: [], release: '0.5.0',
  progress: null, registered: false, ca_label: 'Amazon RDS', unconfirmed: [], ingest_seen: false, backfilled: null, backfills: null, backfilling: false, shown: true, ...over,
});

/** The states the Setup page shows (scripts/dive_preview.py has the same). */
const STATES = {
  bootstrapped: row({}),
  a_waiting: row({ stop: 'a_server', next_actor: 'admin' }),
  a_name_mismatch: row({ stop: 'a_server', state: 'failed', code: 'reach_name_mismatch', reach_tcp: true, reach_tls: true, reach_name_match: false, next_actor: 'admin' }),
  b_no_secret: row({ stop: 'b_database', code: 'reach_ok', reach_tcp: true, reach_tls: true, reach_name_match: true, next_actor: 'dba' }),
  b_secret: row({ stop: 'b_database', code: 'reach_ok', secret_present: true, reach_tcp: true, reach_tls: true, reach_name_match: true, next_actor: 'owner' }),
  c_approval: row({ stop: 'c_approval', code: 'check_ok', secret_present: true, checks: JSON.stringify([{ id: 'wal_level', ok: true, value: 'logical' }, { id: 'slots', ok: true, value: '8/10 free' }, { id: 'egress', ok: true, value: 'match' }]) }),
  back_to_a: row({ stop: 'a_server', code: 'back_to_a', failing_items: ['slots'], next_actor: 'admin' }),
  c_running: row({ stop: 'c_running', state: 'running', code: 'plan_ready', secret_present: true }),
  done: row({ stop: 'done', state: 'ok', code: 'start_ok', secret_present: true, ingest_seen: true, shown: false, progress: JSON.stringify({ flights: true, slot: true, ingest_on: true, backfills: ['public.orders'] }) }),
  failed_backfill: row({ stop: 'failed', state: 'failed', code: 'start_failed_backfill', secret_present: true, registered: true, progress: JSON.stringify({ flights: true, slot: true, ingest_on: true, backfills: ['public.orders'] }) }),
  failed_preflight: row({ stop: 'failed', state: 'failed', code: 'start_failed_preflight', secret_present: true, progress: JSON.stringify({ flights: true, slot: true, ingest_on: false, backfills: [] }) }),
};

test('the Setup Flight is found under the org-wide row, never as a source', () => {
  const flights = mergeFlights({}, [
    { source_id: ORG_WIDE, command: 'notifier', flight_id: 'n' },
    { source_id: ORG_WIDE, command: 'setup', flight_id: 's' },
    { source_id: 'shop', command: 'table-action', flight_id: 'a' },
  ]);
  assert.equal(flightIn(flights, 'shop', 'setup'), 's');
  assert.equal(flightIn(flights, null, 'setup'), 's');
  assert.equal(flightIn(flights, 'shop', 'table_action'), 'a');
  // '*' is never a source: no source Flight under it, and every list of sources skips it
  assert.equal(flightIn(flights, ORG_WIDE, 'table_action'), null);
  assert.deepEqual(sourceIds(flights), ['shop']);
  // without its row, no Setup Flight
  assert.equal(flightIn(mergeFlights({}, [{ source_id: 'shop', command: 'table-action', flight_id: 'a' }]), 'shop', 'setup'), null);
});

test('the queries that list sources from cdc_ops.flights skip the org-wide row', () => {
  for (const sql of [Q.sourcePackages(Q.ALL), Q.logsSetting(Q.ALL), Q.setupStatus(Q.ALL)]) assert.match(sql, /source_id <> '\*'/);
});

test('no Dive code reads cdc_deploy (owner-only, never shared)', () => {
  const files: string[] = [];
  const walk = (dir: string) => {
    for (const name of readdirSync(dir)) {
      const path = join(dir, name);
      if (statSync(path).isDirectory()) walk(path);
      else if (/\.(ts|tsx)$/.test(name) && !name.endsWith('.test.ts')) files.push(path);
    }
  };
  for (const dir of ['src', 'runtime']) walk(new URL(`../${dir}`, import.meta.url).pathname);
  assert.ok(files.length > 20);
  for (const f of files) assert.doesNotMatch(readFileSync(f, 'utf8'), /cdc_deploy/, f);
  for (const [name, query] of Object.entries(Q.QUERIES)) {
    assert.doesNotMatch(query.sql(Q.ALL), /cdc_deploy/, name);
    assert.doesNotMatch(query.sql({ source: 'shop' }), /cdc_deploy/, name);
  }
  assert.doesNotMatch(setupSql('cdc_ops', 'id'), /cdc_deploy/);
});

test('each setup state: its stop, its buttons and its next step', () => {
  const r = Object.fromEntries(Object.entries(STATES).map(([k, v]) => [k, setupRow(v)]));
  assert.deepEqual(Object.values(r).map((x) => stopIndex(x.stop)), [0, 1, 1, 2, 2, 3, 1, 3, 4, 3, 3]);
  assert.deepEqual(buttonsFor(r.bootstrapped), []);
  assert.deepEqual(buttonsFor(r.a_waiting), ['reach']);
  assert.deepEqual(buttonsFor(r.b_no_secret), ['reach']);
  assert.deepEqual(buttonsFor(r.b_secret), ['reach', 'check']);
  assert.deepEqual(buttonsFor(r.c_approval), ['check', 'start']);
  assert.deepEqual(buttonsFor(r.c_running), []);
  assert.deepEqual(buttonsFor(r.done), []);
  assert.deepEqual(buttonsFor(r.failed_backfill), ['start']);
  assert.equal(nextStep(r.bootstrapped), NEXT.s0_answers);
  assert.equal(nextStep(r.a_waiting), NEXT.a_server);
  assert.match(nextStep(r.back_to_a), /^Back to the server checklist: slots\./);
  assert.match(nextStep(r.b_no_secret), /the MotherDuck secret cdc_shop_pg\./);
  assert.match(nextStep(r.b_secret), /^The secret cdc_shop_pg exists\./);
  assert.equal(nextStep(r.c_approval), NEXT.c_approval);
  const leftover = setupRow(row({ stop: 'b_database', code: 'slot_leftover', secret_present: true, next_actor: 'dba', checks: JSON.stringify([{ id: 'slot_leftover', ok: false, value: 'exists' }]) }));
  assert.match(nextStep(leftover), /^A replication slot left by an earlier setup of shop exists on the server\./);
  assert.deepEqual(buttonsFor(leftover), ['reach', 'check']);
  assert.equal(nextStep(r.c_running), NEXT.c_running);
  assert.equal(nextStep(r.done), NEXT.done);
  assert.equal(nextStep(setupRow(row({ stop: 'done', state: 'ok' }))), NEXT.done_waiting);
  assert.equal(nextStep(setupRow(row({ stop: 'somewhere_new' }))), NEXT.unknown);
  // the public body never names a host, database or user: neither does the row
  assert.deepEqual(r.c_approval.checks, [{ id: 'wal_level', ok: true, value: 'logical' }, { id: 'slots', ok: true, value: '8/10 free' }, { id: 'egress', ok: true, value: 'match' }]);
  assert.deepEqual(r.a_name_mismatch.reach, { tcp: true, tls: true, nameMatch: false });
});

test('a failed start: the failed-start text with what is done, and the WAL sentence exactly when the slot holds WAL', () => {
  const backfill = setupRow(STATES.failed_backfill);
  const preflight = setupRow(STATES.failed_preflight);
  assert.equal(walWarning(backfill.progress), false);
  assert.equal(walWarning(preflight.progress), true);
  assert.equal(walWarning(null), false);
  assert.equal(doneList(backfill.progress), 'the Flights, the slot, the ingest Flight on and backfills of public.orders');
  assert.equal(doneList(preflight.progress), 'the Flights and the slot');
  assert.equal(nextStep(backfill), failedText('the backfills', doneList(backfill.progress), false, true));
  // registered: "Delete source"; before preflight registered it: the agent's discard
  assert.ok(nextStep(backfill).endsWith(` ${STOP_REGISTERED}`));
  assert.ok(nextStep(preflight).endsWith(` ${STOP_UNREGISTERED}`));
  assert.equal(STOP_UNREGISTERED, 'To stop instead, ask the agent beside this Dive to discard the setup.');
  assert.ok(!nextStep(backfill).includes(WAL_WARNING));
  // before preflight registered the source, the slot may not exist: "possibly", and the WAL
  // sentence says "if" (APPROVED, user 2026-12-15)
  assert.equal(slotPossible('shop'), 'possibly the slot md_cdc_shop');
  assert.equal(WAL_WARNING_POSSIBLE, 'If the slot exists, it holds WAL on your server until the ingest Flight reads it, so don’t leave it long.');
  assert.equal(doneList(preflight.progress, preflight.source, false), 'the Flights and possibly the slot md_cdc_shop');
  assert.equal(nextStep(preflight), failedText('preflight', 'the Flights and possibly the slot md_cdc_shop', true, false));
  assert.ok(nextStep(preflight).includes(` ${WAL_WARNING_POSSIBLE} `) && !nextStep(preflight).includes(WAL_WARNING));
  assert.match(nextStep(preflight), /^Setup stopped at preflight\. Already done: the Flights and possibly the slot md_cdc_shop\. /);
  // registered (the slot exists): the plain item and the approved WAL sentence
  const held = setupRow({ ...STATES.failed_preflight, registered: true });
  assert.equal(nextStep(held), failedText('preflight', 'the Flights and the slot', true, true));
  assert.ok(nextStep(held).includes(` ${WAL_WARNING} `));
  // a failed row stays shown until done or deleted (the query decides; the row keeps it)
  assert.equal(backfill.shown, true);
});

test('the plan lines group by kind at the first ": "', () => {
  const groups = planGroups([
    'flight: "Ingest" Flight: create (schedule */3 * * * *, on after preflight)',
    'slot: creates the slot md_cdc_shop, which holds WAL until the ingest Flight reads it',
    'flight: "Apply" Flight: create',
    'check: wal_level logical; slots 8 of 10 free; egress match',
    'something new',
  ]);
  assert.deepEqual(groups.map((g) => [g.kind, g.label, g.lines.length]), [['flight', 'Flights', 2], ['slot', 'Replication slot', 1], ['check', 'Check', 1], ['', '', 1]]);
  assert.equal(groups[0].lines[0], '"Ingest" Flight: create (schedule */3 * * * *, on after preflight)');
  assert.deepEqual(planGroups(null), []);
});

test('reach is one run: every Setup key, blank but the action, the source and the request id', () => {
  const c = reachConfig('shop', 'req-1');
  assert.deepEqual(Object.keys(c), FLIGHT_KEYS.setup);
  assert.deepEqual(Object.fromEntries(Object.entries(c).filter(([, v]) => v !== '')), { CDC_ACTION: 'reach', CDC_REQUEST_ID: 'req-1', CDC_SOURCE_ID: 'shop' });
  assert.throws(() => reachConfig('shop', 'bad id'));
  assert.equal(reachPassed('shop'), 'MotherDuck reached the PostgreSQL server for source shop, and its certificate matches the host name.');
  assert.deepEqual(Object.keys(REACH_FAILED).sort(), ['reach_name_mismatch', 'reach_no_tls', 'reach_tcp_failed']);
  assert.equal(reachFailed('reach_untrusted', 'Supabase'), 'The server’s certificate isn’t signed by the Supabase CA, so setup can’t continue. To capture this server, set the source up by hand: the agent beside this Dive has the steps.');
  assert.equal(reachFailed('reach_ok', 'Supabase'), null);
  assert.match(reachFailed('reach_tcp_failed', null)!, /inbound firewall rule for MotherDuck’s Flight IP addresses/);
  assert.match(checkWould('cdc_shop_pg'), /^Creates this source’s "Preflight" Flight with the MotherDuck secret cdc_shop_pg, and runs it/);
});

test('check and start: the Setup Flight\'s keys; start sends its dry run\'s digest, its draft blank', () => {
  assert.deepEqual(SETUP_ACTIONS, ['check', 'start']);
  assert.ok(REAL_RUN_CONFIRM.includes('start') && !REAL_RUN_CONFIRM.includes('check'));
  const dry = buildConfig('start', { sourceId: 'shop' }, { dryRun: true, requestId: 'r1' });
  assert.deepEqual(Object.keys(dry), FLIGHT_KEYS.setup);
  assert.deepEqual(Object.fromEntries(Object.entries(dry).filter(([, v]) => v !== '')), { CDC_ACTION: 'start', CDC_DRY_RUN: '1', CDC_REQUEST_ID: 'r1', CDC_SOURCE_ID: 'shop' });
  const digest = 'a'.repeat(64);
  assert.equal(realRunInputs('start', { sourceId: 'shop' }, { status: 'would', confirm: null }), null);
  const sent = realRunInputs('start', { sourceId: 'shop' }, { status: 'would', confirm: digest })!;
  const real = buildConfig('start', sent, { previewId: 'p1', requestId: 'r2' });
  assert.equal(real.CDC_CONFIRM, digest);
  assert.equal(real.CDC_PREVIEW_ID, 'p1');
  assert.equal(real.CDC_DRAFT_SHA256, '');
  assert.equal(real.CDC_DRY_RUN, '');
  const check = buildConfig('check', { sourceId: 'shop' }, { dryRun: true, requestId: 'r3' });
  assert.deepEqual(Object.fromEntries(Object.entries(check).filter(([, v]) => v !== '')), { CDC_ACTION: 'check', CDC_DRY_RUN: '1', CDC_REQUEST_ID: 'r3', CDC_SOURCE_ID: 'shop' });
});

test('a setup result reads the Dive\'s line for its code', () => {
  const spec = { action: 'start' as const, verb: 'plan and start' };
  const v = resultView({ kind: 'finished', step: 'run', outcome: 'ok', result: { status: 'done', code: 'start_ok' }, message: '' }, spec);
  assert.equal(v.title, 'Plan and start completed');
  assert.equal(v.text, 'The source is set up and capturing. The backfills run in order.');
  const c = resultView({ kind: 'finished', step: 'run', outcome: 'ok', result: { status: 'done', code: 'check_failed' }, message: '' }, { action: 'check', verb: 'check' });
  assert.match(c.text, /items to fix/);
});

test('the setup guide: its scope and the pasted-secret rule first, the walkthrough, the Setup Flight when known; the rule in every source\'s rules', () => {
  const rows = setupRows('ops_db', 'flight-1');
  assert.deepEqual(rows.map((r) => [r.kind, r.name]), [['rule', 'scope'], ['rule', 'secrets'], ['advice', 'Setting up a source'], ['advice', 'Checking the answers'], ['flight', 'setup'], ['context', 'ops database'], ['context', 'reference']]);
  assert.equal(rows[1].value, PASTED_SECRET_RULE);
  // the Dive's agent never creates a Flight, the "Setup" Flight included
  assert.match(rows[0].value, /Never create, edit, schedule or delete a Flight\.$/);
  assert.doesNotMatch(rows[2].value, /create the "Setup" Flight/);
  assert.match(rows[2].value, /If it isn't registered, create nothing/);
  assert.ok(!setupRows('ops_db').some((r) => r.kind === 'flight'));
  assert.match(rows[5].value, /ops_db\.main\.setup/);
  assert.ok(RULES.includes(PASTED_SECRET_RULE));
  assert.ok(guideRows('shop', { table_action: 'a' }).some((r) => r.value === PASTED_SECRET_RULE));
  // a source's guide never lists the Setup Flight's actions (they're in the setup guide)
  assert.ok(!guideRows('shop', { table_action: 'a', setup: 's' }).some((r) => r.name === 'setup' || r.value.startsWith('setup Flight')));
});

test('the reach line: reach\'s own code, else the recorded booleans; a later code never mislabels them', () => {
  const fact = (over: Record<string, unknown>) => reachFact(setupRow(row(over)));
  const passed = { reach_tcp: true, reach_tls: true, reach_name_match: true };
  assert.equal(fact({}), null);
  assert.equal(fact({ code: 'check_ok', ...passed }), reachPassed('shop'));
  // a name failure under a later code reads as the name failure, never the firewall text
  assert.equal(fact({ stop: 'a_server', code: 'draft_ok', reach_tcp: true, reach_tls: true, reach_name_match: false }), REACH_FAILED.reach_name_mismatch);
  assert.equal(fact({ code: 'draft_ok', reach_tcp: false, reach_tls: null, reach_name_match: null }), REACH_FAILED.reach_tcp_failed);
  // TLS failed without reach's code: no TLS or an untrusted CA can't be told apart, so no line
  assert.equal(fact({ code: 'draft_ok', reach_tcp: true, reach_tls: false, reach_name_match: null }), null);
  // reach's own code decides when it is the row's last result
  assert.equal(fact({ code: 'reach_untrusted', reach_tcp: true, reach_tls: false, reach_name_match: null }), reachFailed('reach_untrusted', 'Amazon RDS'));
  assert.equal(fact({ code: 'reach_no_tls', reach_tcp: true, reach_tls: false, reach_name_match: null }), REACH_FAILED.reach_no_tls);
});

test('a done setup while start\'s backfills copy: the approved count line, until all are copied', () => {
  const done = (over: Record<string, unknown>) => nextStep(setupRow(row({ stop: 'done', state: 'ok', code: 'start_ok', ingest_seen: true, backfilling: true, ...over })));
  assert.equal(backfillProgress(1, 3), 'Setup is done. The backfills are copying the tables: 1 of 3 copied.');
  assert.equal(done({ backfilled: 1, backfills: 3 }), backfillProgress(1, 3));
  assert.equal(done({ backfilled: 0, backfills: 2, ingest_seen: false }), backfillProgress(0, 2));
  // all copied: the done text, and the line never comes back (the count never goes down)
  assert.equal(done({ backfilled: 3, backfills: 3 }), NEXT.done);
  assert.equal(done({ backfilled: 0, backfills: 0 }), NEXT.done);
  assert.equal(done({ backfilled: null, backfills: null }), NEXT.done);
  // a table that can't be copied (failed, abandoned) leaves no work ahead: settled
  assert.equal(done({ backfilled: 1, backfills: 2, backfilling: false }), NEXT.done);
  // a backfill that hasn't started wins: one line, never both
  assert.equal(done({ backfilled: 1, backfills: 3, unconfirmed: ['public.items'] }), backfillUnconfirmed('public.items'));
});

test('a done setup whose backfills haven\'t started: the approved line once per table', () => {
  const r = setupRow(row({ stop: 'done', state: 'ok', code: 'backfill_unconfirmed', ingest_seen: true, unconfirmed: ['public.orders', 'public.items'] }));
  assert.deepEqual(r.unconfirmed, ['public.orders', 'public.items']);
  assert.equal(nextStep(r), `${backfillUnconfirmed('public.orders')} ${backfillUnconfirmed('public.items')}`);
  assert.equal(backfillUnconfirmed('public.orders'), 'The backfill of the table public.orders hasn’t started yet. If it doesn’t start within the hour, ask the agent to run the "Start first copy" action on it.');
  // derived by the query with no status run: the code is still start_ok, the line is the same
  assert.equal(nextStep(setupRow(row({ stop: 'done', state: 'ok', code: 'start_ok', ingest_seen: true, unconfirmed: ['public.orders'] }))), backfillUnconfirmed('public.orders'));
  // once they've started, status sets start_ok again: the done text
  assert.equal(nextStep(setupRow(row({ stop: 'done', state: 'ok', code: 'start_ok', ingest_seen: true }))), NEXT.done);
});

test('a read replica setup: its next steps, its failed-start texts, and its waiting texts (APPROVED)', () => {
  const replica = (over: Record<string, unknown>) => setupRow(row({ mode: 'replica', ...over }));
  assert.equal(setupRow(row({})).replica, false); // a body from before the field
  assert.equal(nextStep(replica({ stop: 'a_server', next_actor: 'admin' })),
    'An admin makes the server checklist’s changes on both instances: the primary and the read replica. Then use "Test the connection".');
  assert.equal(nextStep(replica({ stop: 'b_database', code: 'reach_ok', next_actor: 'dba' })),
    'The DBA runs the setup script on the primary, then types the role’s password into the secret form for cdc_shop_pg. This page shows when the secret exists.');
  // a primary's are unchanged
  assert.equal(nextStep(setupRow(row({ stop: 'a_server', next_actor: 'admin' }))), NEXT.a_server);

  const failed = (code: string, progress: Record<string, unknown>) =>
    replica({ stop: 'failed', state: 'failed', code, registered: false, progress: JSON.stringify(progress) });
  const slot = { flights: true, slot: true, ingest_on: false, backfills: [] };
  const text = nextStep(failed('start_failed_preflight', slot));
  assert.ok(text.includes('possibly the slot md_cdc_shop on the read replica'), text);
  assert.ok(text.includes(' If the slot exists, it holds WAL on the read replica until the ingest Flight reads it, so don’t leave it long.'), text);

  const none = { flights: true, slot: false, ingest_on: false, backfills: [] };
  assert.equal(nextStep(failed('start_failed_waiting_for_primary', none)),
    'Setup stopped at preflight: the slot on the read replica waits for the primary to log a standby snapshot. Check that the heartbeat job runs on the primary, or have the DBA run SELECT pg_log_standby_snapshot(); there once no transaction is open, then use "Plan and start" again. Already done: the Flights. '
    + STOP_UNREGISTERED);
  assert.equal(nextStep(failed('start_failed_slot_wait_short', none)),
    'Setup stopped at preflight: this run had too little time left to wait for the slot on the read replica. Use "Plan and start" again. Already done: the Flights. '
    + STOP_UNREGISTERED);
});

test('the steps are numbered 1 to 4, and check counts read in words', () => {
  // the drill3 batch (approved wording, 2026-12-16)
  assert.deepEqual(Object.values(STOP_LABELS), [
    'Step 1 · The answers', 'Step 2 · The server', 'Step 3 · The database and the secret', 'Step 4 · Approval and start',
  ]);
  assert.equal(checkValue('slots', '20/20'), '20 of 20 free');
  assert.equal(checkValue('senders', '35/35'), '35 of 35 free');
  assert.equal(checkValue('tables', '2/2'), '2 of 2 ready');
  assert.equal(checkValue('wal_cap', '5GB'), '5GB');
});

test('a wrong host sends setup back to the answers, and the Dive says which (APPROVED, 2026-12-16)', () => {
  const fail = (id: string) => JSON.stringify([{ id: 'version', ok: true, value: '17' }, { id, ok: false, value: null }]);
  const primary = setupRow(row({ state: 'failed', code: 'check_wrong_host', checks: fail('replica') }));
  const endpoint = setupRow(row({ state: 'failed', code: 'check_wrong_host', checks: fail('endpoint') }));
  assert.equal(nextStep(primary), 'The check reached a primary, not a read replica. The owner drafts the setup again with the read replica instance’s own endpoint as the host (the agent beside this Dive does it).');
  assert.equal(nextStep(endpoint), 'The host in the answers isn’t one read replica instance’s own endpoint: a cluster, reader or proxy endpoint may move to another instance. The owner drafts the setup again with the read replica instance’s own endpoint as the host (the agent beside this Dive does it).');
  // an older Flight's check_failed at the answers reads as before
  assert.equal(nextStep(setupRow(row({ state: 'failed', code: 'check_failed', checks: fail('replica') }))), NEXT.s0_answers);
  const c = resultView({ kind: 'finished', step: 'run', outcome: 'ok', result: { status: 'done', code: 'check_wrong_host' }, message: '' }, { action: 'check', verb: 'check' });
  assert.match(JSON.stringify(c), /The host in the answers isn’t the read replica instance’s own endpoint\. This page says what to do\./);
});

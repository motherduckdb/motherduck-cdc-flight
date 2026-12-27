import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { HOW_ACTIONS_WORK, RUNBOOK, SOURCE_PROBLEMS, THROUGH_THE_AGENT, TYPE_CHANGED_FIRST, guideOwnerOnly } from './runbook.ts';
import { help, type TableRow } from './model.ts';
import { fixOptions } from './fixes.ts';
import { AGENT_POINTER, DESCRIPTION } from './meta.ts';

test('the runbook reads the Dive’s own per-status help', () => {
  assert.deepEqual(RUNBOOK.map((r) => r.status), [
    'Needs action (a failed batch)', 'Paused', 'Needs resync', 'Rebuilding / rebuild failed', 'Rebuild pending', 'Rebuild blocked', 'Stale / Waiting', 'Not enabled',
    'Insert-only table had a row changed or deleted', 'Source table changed (catalog)', 'Column type changed',
    'Source table changed; the pipeline won’t guess', 'Insert-only setup not valid',
  ]);
  assert.equal(RUNBOOK[0].means, help({ kind: 'blocked' } as TableRow));
  assert.equal(RUNBOOK[0].first, 'Retry');
  for (const r of RUNBOOK) assert.ok(r.means && !r.means.startsWith('This table’s Last updated time matches'), r.status); // never the default text
  assert.equal(SOURCE_PROBLEMS.length, 3);
});

test('the Help copy is the approved text', () => {
  assert.match(HOW_ACTIONS_WORK, /^Only the Flights’ owner can act\. Every action starts with a preview/);
  assert.match(THROUGH_THE_AGENT, /runs only after you approve in the chat\.$/);
  assert.equal(guideOwnerOnly('alice'), 'The full guide, with each source’s action Flights, is shown to alice, who can run actions.');
});

test('the description points agents to the Help tab and the guide, on one double-quoted line', () => {
  assert.match(DESCRIPTION, /open the Help tab and read the Agent guide first/);
  assert.doesNotMatch(DESCRIPTION, /come later/);
  const src = readFileSync(resolve(dirname(fileURLToPath(import.meta.url)), 'meta.ts'), 'utf-8');
  const line = src.split('\n').find((l) => l.startsWith('export const DESCRIPTION = '))!;
  assert.equal(JSON.parse(line.slice('export const DESCRIPTION = '.length, -1)), DESCRIPTION);
  assert.ok(!AGENT_POINTER.includes('*/'));
});

const row = (o: Partial<TableRow>): TableRow => ({
  source_id: 'demo', table_name: 'public.t', status: 'needs_action', kind: 'ok', state: 'needs_action', detail: null, behind_s: 0,
  expires_in_s: null, expires_at_s: null, since_at_s: null, held_for_s: null, actor: null, actor_action: null,
  chunks: null, chunks_total: null, generation_id: null, gen_state: null, updated_at_s: null, durable_at_s: null,
  epoch: 3, source_epoch: 3, applied_lsn: null, checkpoint_lsn: null, blocked_commit_lsn: null, blocked_unit: null,
  pin_lsn: null, pin_moved_at_s: null, quarantines: 0, changes_7d: 0,
  reason: null, capture_mode: null, ignore_deletes: null, deletes_ignored: null, last_truncate_lsn: null,
  log_start_lsn: null, kept_aside: null, rebuild_error: null, refused_detail: null, waits_for_ingest: null, ...o,
});

test('each runbook first step is the drawer’s suggested option, or its only one (fixes.ts)', () => {
  const pinned = RUNBOOK.filter((r) => r.kind);
  assert.deepEqual(pinned.map((r) => r.kind), ['blocked', 'paused', 'needs_resync', 'rebuild_blocked', 'not_enabled', 'append_changed', 'catalog_changed', 'type_changed', 'registry', 'append_invalid']);
  for (const r of pinned) {
    const opts = fixOptions(row({ kind: r.kind, capture_mode: r.append ? 'append' : 'keyed' }));
    if (r.kind === 'type_changed') {
      // the one exception: the fix depends on the change, so nothing is suggested
      assert.equal(r.first, TYPE_CHANGED_FIRST);
      assert.ok(!opts.some((o) => o.suggested), 'type_changed: the drawer suggests an option');
      assert.deepEqual(opts.map((o) => o.name).slice(0, 3), ['Resync', 'Confirm type change', 'Retry']);
      continue;
    }
    const first = opts.find((o) => o.suggested) ?? (opts.length === 1 ? opts[0] : undefined);
    assert.ok(first, `${r.kind}: the drawer suggests nothing`);
    assert.ok(r.first.startsWith(first.name), `${r.kind}: runbook says ${r.first}, drawer suggests ${first.name}`);
  }
});

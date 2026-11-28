import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { HOW_ACTIONS_WORK, RUNBOOK, SOURCE_PROBLEMS, THROUGH_THE_AGENT, guideOwnerOnly } from './runbook.ts';
import { help, type TableRow } from './model.ts';
import { AGENT_POINTER, DESCRIPTION } from './meta.ts';

test('the runbook reads the Dive’s own per-status help', () => {
  assert.deepEqual(RUNBOOK.map((r) => r.status), [
    'Needs action (a failed batch)', 'Paused', 'Needs resync', 'Rebuilding / rebuild failed', 'Queued', 'Stale / Waiting', 'Not enabled',
    'Held by a source change (catalog, type, insert-only)',
  ]);
  assert.equal(RUNBOOK[0].means, help({ kind: 'blocked' } as TableRow));
  assert.equal(RUNBOOK[0].first, 'Retry');
  for (const r of RUNBOOK) assert.ok(r.means && !r.means.startsWith('This table’s Last updated time matches'), r.status); // never the default text
  assert.equal(SOURCE_PROBLEMS.length, 3);
});

test('the Help copy is the approved text', () => {
  assert.match(HOW_ACTIONS_WORK, /^Only the Flights’ owner can act\. Every action starts with a preview/);
  assert.match(THROUGH_THE_AGENT, /runs only after you approve in the chat\.$/);
  assert.equal(guideOwnerOnly('carlin'), 'The full guide, with each source’s action Flights, is shown to carlin, who can run actions.');
});

test('the description points agents to the Help tab and the guide, on one double-quoted line', () => {
  assert.match(DESCRIPTION, /open the Help tab and read the Agent guide first/);
  assert.doesNotMatch(DESCRIPTION, /come later/);
  const src = readFileSync(resolve(dirname(fileURLToPath(import.meta.url)), 'meta.ts'), 'utf-8');
  const line = src.split('\n').find((l) => l.startsWith('export const DESCRIPTION = '))!;
  assert.equal(JSON.parse(line.slice('export const DESCRIPTION = '.length, -1)), DESCRIPTION);
  assert.ok(!AGENT_POINTER.includes('*/'));
});

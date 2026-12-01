import { test } from 'node:test';
import assert from 'node:assert/strict';
import { LOG_AREAS, LOG_CSS, LOG_WIDE_MIN, TABLE_COLUMNS, TABLE_CSS, TABLE_PADDING, TABLE_WIDE_MIN } from './theme.ts';

const GAP = 16;
/** A grid template's minimum width: each track's px, or a minmax()'s minimum. */
const minWidth = (template: string) => {
  const tracks = template.match(/minmax\([^)]*\)|\S+/g)!;
  const px = tracks.map((t) => Number((t.startsWith('minmax(') ? t.slice(7).split(',')[0] : t).replace('px', '')));
  return { sum: px.reduce((a, b) => a + b, 0) + GAP * (tracks.length - 1), details: px[2] };
};

test('each list stacks before its wide layout would squeeze Details below its minimum', () => {
  for (const k of ['overview', 'source'] as const) {
    const m = minWidth(TABLE_COLUMNS[k]);
    assert.equal(m.sum + TABLE_PADDING[k], TABLE_WIDE_MIN[k], k);
    assert.ok(m.details >= 260, `${k}: Details keeps at least 260px`);
  }
  // the container queries stack at or above the wide minimum
  const limits = [...TABLE_CSS.matchAll(/@container tbl-(ov|sp) \(max-width: (\d+)px\)/g)].map((x) => [x[1], Number(x[2])] as const);
  assert.deepEqual(limits.map(([k]) => k), ['ov', 'sp']);
  assert.ok(limits[0][1] >= TABLE_WIDE_MIN.overview && limits[1][1] >= TABLE_WIDE_MIN.source);
  assert.match(TABLE_CSS, /grid-template-areas: "status table action" "\. details details" "\. meta meta"/);
});

test('the Logs line grid: every area in both layouts, and the narrow one below LOG_WIDE_MIN', () => {
  const layouts = [...LOG_CSS.matchAll(/grid-template-areas: ((?:"[^"]+"\s*)+);/g)].map((m) => m[1]);
  assert.deepEqual(layouts.map((x) => x.trim()), [
    '"time kind step status table details"',
    '"time kind step status" ". table table table" ". details details details"', // stacked: under time
  ]);
  for (const areas of layouts) {
    const names = new Set(areas.replace(/"/g, ' ').split(/\s+/).filter((x) => x && x !== '.'));
    assert.deepEqual([...names].sort(), [...LOG_AREAS].sort());
  }
  const cols = [...LOG_CSS.matchAll(/grid-template-columns: ([^;]+);/g)].map((m) => m[1].split(/ (?![^(]*\))/).length);
  assert.deepEqual(cols, [6, 4]);
  // the classes screens/logs.tsx puts on the list and on each row (loading.test.ts renders them)
  assert.match(LOG_CSS, /\.ops \.loglines \{ container: loglines \/ inline-size;/);
  assert.match(LOG_CSS, /\.ops \.lrow \{ display: grid;/);
  assert.match(LOG_CSS, new RegExp(`@container loglines \\(max-width: ${LOG_WIDE_MIN}px\\)`));
});

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { CSS, LOG_AREAS, LOG_CSS, LOG_WIDE_MIN, NARROW_CSS, PAGE_NARROW_MAX, TABLE_COLUMNS, TABLE_CSS, TABLE_PADDING, TABLE_PHONE_MAX, TABLE_WIDE_MIN } from './theme.ts';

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
  const all = [...TABLE_CSS.matchAll(/@container tbl-(ov|sp) \(max-width: (\d+)px\)/g)].map((x) => [x[1], Number(x[2])] as const);
  assert.deepEqual(all.map(([k]) => k), ['ov', 'sp', 'ov', 'sp']); // stacked, then phone
  const limits = all.slice(0, 2);
  assert.ok(all.slice(2).every(([, w]) => w === TABLE_PHONE_MAX && w < limits[1][1]));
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

test('a phone: the lists drop the status column, every part full width, header included', () => {
  for (const k of ['ov', 'sp']) {
    assert.match(TABLE_CSS, new RegExp(`@container tbl-${k} \\(max-width: ${TABLE_PHONE_MAX}px\\) \\{ \\.ops \\.tbl-${k} \\.trow \\{ grid-template-columns: minmax\\(0, 1fr\\) auto; grid-template-areas: "status action" "table table" "details details" "meta meta"; \\} \\}`));
  }
  // after the stacked rules, so it wins where both match
  assert.ok(TABLE_CSS.lastIndexOf('"status table action"') < TABLE_CSS.indexOf('"status action"'));
});

test('a narrow page: 16px gutters, fixed-column rows stack, facts go two-up', () => {
  assert.match(NARROW_CSS, new RegExp(`@media \\(max-width: ${PAGE_NARROW_MAX}px\\)`));
  assert.match(NARROW_CSS, /\.ops \.page \{ padding: 20px 16px 56px !important; \}/);
  assert.match(NARROW_CSS, /\.ops \.drawer-pane \{ padding: 20px 16px 48px !important; \}/);
  assert.match(NARROW_CSS, /\.ops \.stack-sm \{ grid-template-columns: minmax\(0, 1fr\) !important;/);
  assert.match(NARROW_CSS, /\.ops \.facts \{ grid-template-columns: repeat\(2, minmax\(0, 1fr\)\) !important; \}/);
  // the Logs narrow grid keeps Step at least 40px, so its head never overlaps Status
  assert.match(LOG_CSS, /grid-template-columns: 60px 52px minmax\(40px, 1fr\) 58px;/);
});

test('the Dive’s stylesheet includes the list, Logs and narrow-page rules', () => {
  for (const [name, part] of [['TABLE_CSS', TABLE_CSS], ['LOG_CSS', LOG_CSS], ['NARROW_CSS', NARROW_CSS]] as const) assert.ok(CSS.includes(part), name);
});

import { strict as assert } from 'node:assert';
import { test } from 'node:test';
import { aheadOf, laneView, NO_LIMIT, NOT_MEASURED, outageText, queuedWhy, stoppedText, type LaneRow, type LaneTable } from './lanes.ts';

const lane = (id: string, tables: string[], running: string, idle_s: number | null): LaneRow => ({
  source_id: 's', lane_id: id, tables: JSON.stringify(tables), running, idle_s,
});
const t = (name: string, kind = 'queued', gen_state: string | null = null): LaneTable => ({ source_id: 's', table_name: name, kind, gen_state });

test('S8: tables ahead in a live lane count the one rebuilding', () => {
  const v = laneView([lane('r:0', ['a', 'b', 'c'], 'a', 4000)], [t('a', 'rebuilding', 'snapshotting'), t('b'), t('c')]);
  assert.equal(aheadOf(v, 's', 'b'), 1);
  assert.equal(aheadOf(v, 's', 'c'), 2);
  assert.equal(aheadOf(v, 's', 'a'), null);
  assert.equal(queuedWhy(1), 'Queued for rebuild: 1 table ahead of it');
  assert.equal(queuedWhy(2), 'Queued for rebuild: 2 tables ahead of it');
});

test('a lane just handed on is live by its progress, before its next run starts', () => {
  const v = laneView([lane('r:0', ['a', 'b', 'c'], 'b', 60)], [t('a', 'ok'), t('b'), t('c')]);
  assert.equal(aheadOf(v, 's', 'c'), 1);
  assert.equal(v.stopped.size, 0);
});

test('S16: an idle lane with no active backfill is stopped, counting the tables not started', () => {
  const v = laneView([lane('r:0', ['a', 'b', 'c', 'd'], 'b', 3600)], [t('a', 'ok'), t('b'), t('c'), t('d', 'ok')]);
  assert.deepEqual(v.stopped.get('s'), [2]);
  assert.equal(aheadOf(v, 's', 'c'), null);
  assert.equal(queuedWhy(null), 'Queued for rebuild');
  assert.equal(stoppedText(2), 'A rebuild queue stopped with 2 tables not started. The "Resync all queued tables" action starts them.');
  assert.equal(stoppedText(1), 'A rebuild queue stopped with 1 table not started. The "Resync all queued tables" action starts it.');
});

test('a stopped lane whose tables were all rebuilt since says nothing', () => {
  const v = laneView([lane('r:0', ['a', 'b'], 'a', 9000)], [t('a', 'ok'), t('b', 'ok')]);
  assert.equal(v.stopped.size, 0);
});

test('no lanes (or an ops db without the table): no counts, no stopped lines', () => {
  const v = laneView([], [t('a')]);
  assert.equal(aheadOf(v, 's', 'a'), null);
  assert.equal(v.stopped.size, 0);
});

test('S3: the outage tolerance at the 7-day peak, with its hour forms', () => {
  const at = (hours: number) => outageText({ limited: true, safe_wal_size: hours * 3600 * 1000, peak_bytes_per_s: 1000, history_s: 2 * 86400 });
  assert.equal(at(30.9), 'This slot survives an ingest outage of about 30 hours at the peak WAL rate of the last 7 days.');
  assert.equal(at(1.5), 'This slot survives an ingest outage of about 1 hour at the peak WAL rate of the last 7 days.');
  assert.equal(at(0.5), 'This slot survives an ingest outage of less than an hour at the peak WAL rate of the last 7 days.');
});

test('S3 before a day of runs, without a rate, and with no WAL limit', () => {
  const base = { limited: true, safe_wal_size: 10 ** 9, peak_bytes_per_s: 1000, history_s: 2 * 86400 };
  assert.equal(outageText({ ...base, history_s: 3600 }), NOT_MEASURED);
  assert.equal(outageText({ ...base, peak_bytes_per_s: null, history_s: null }), NOT_MEASURED);
  assert.equal(NOT_MEASURED, 'Outage tolerance: measured after a day of runs.');
  assert.equal(outageText({ ...base, limited: false }), NO_LIMIT);
  assert.equal(NO_LIMIT, 'No WAL limit is set, so a stalled slot keeps WAL until it fills the disk.');
});

test('a lane idle exactly 30 minutes is still live, as resync-all counts it', () => {
  const v = laneView([lane('r:0', ['a', 'b'], 'a', 1800)], [t('a'), t('b')]);
  assert.equal(aheadOf(v, 's', 'b'), 1);
  assert.equal(v.stopped.size, 0);
  assert.deepEqual(laneView([lane('r:0', ['a', 'b'], 'a', 1801)], [t('a'), t('b')]).stopped.get('s'), [2]);
});

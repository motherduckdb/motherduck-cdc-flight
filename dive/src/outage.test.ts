import { strict as assert } from 'node:assert';
import { test } from 'node:test';
import { NO_LIMIT, NOT_MEASURED, outageText } from './outage.ts';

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

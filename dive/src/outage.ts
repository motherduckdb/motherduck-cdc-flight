// The slot's outage tolerance, as the Source page shows it. Pure: queries.ts walPeak feeds it.
// The texts are the approved owner texts, with their hour forms.
import { WAL_PEAK_DAYS } from './queries';

/** The no-limit sentence (S3 on the page, so with its final period). */
export const NO_LIMIT = 'No WAL limit is set, so a stalled slot keeps WAL until it fills the disk.';
export const NOT_MEASURED = 'Outage tolerance: measured after a day of runs.';
/** Outage tolerance needs a day of WAL positions. */
export const TOLERANCE_HISTORY_S = 86400;

/**
 * S3: how long an ingest outage the slot survives at the peak WAL rate: its headroom
 * (safe_wal_size) over the peak. `limited`: the slot has a WAL limit. Hours round down: "of about
 * <N> hours", "of about 1 hour", "of less than an hour".
 */
export function outageText(o: { limited: boolean; safe_wal_size: number | null; peak_bytes_per_s: number | null; history_s: number | null }): string {
  if (!o.limited) return NO_LIMIT;
  if (o.peak_bytes_per_s == null || o.peak_bytes_per_s <= 0 || o.history_s == null || o.history_s < TOLERANCE_HISTORY_S || o.safe_wal_size == null) {
    return NOT_MEASURED;
  }
  const s = Math.max(0, o.safe_wal_size) / o.peak_bytes_per_s;
  const of = s < 3600 ? 'of less than an hour' : s < 7200 ? 'of about 1 hour' : `of about ${Math.floor(s / 3600)} hours`;
  return `This slot survives an ingest outage ${of} at the peak WAL rate of the last ${WAL_PEAK_DAYS} days.`;
}

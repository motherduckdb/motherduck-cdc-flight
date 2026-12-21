// resync-all's rebuild lanes and the slot's outage tolerance, as the Source page shows them.
// Pure: queries.ts backfillLanes and walPeak feed it, model.ts and the Source page read it.
// The texts are the approved owner texts (S3, S8, S16), with their singular and hour forms.
import { ACTIVE_GENERATION, WAL_PEAK_DAYS } from './queries';

/** One open lane (queries.ts backfillLanes). */
export type LaneRow = { source_id: string; lane_id: string; tables: string; running: string; idle_s: number | null };
/** What laneView needs of a table's row. */
export type LaneTable = { source_id: string; table_name: string; kind: string; gen_state: string | null };

/** setup's idle-lane rule: an open lane whose running table has no active backfill and that
 * hasn't moved for this long is stopped (core/backfill/lanes.py IDLE_MINUTES). */
export const LANE_IDLE_S = 30 * 60;
/** The kinds of a table still waiting for its rebuild. */
const WAITING = new Set(['queued', 'needs_resync']);

const key = (source: string, table: string) => `${source}|${table}`;

function order(lane: LaneRow): string[] {
  try {
    const t = JSON.parse(lane.tables);
    return Array.isArray(t) ? t.map(String) : [];
  } catch {
    return [];
  }
}

/**
 * Each queued table of a live lane, with how many tables are ahead of it (the one rebuilding
 * counted), and each source's stopped lanes, with how many of their tables never started. A
 * lane is live while its running table's generation is active, or it moved within LANE_IDLE_S.
 */
export function laneView(lanes: LaneRow[], tables: LaneTable[]): { ahead: Map<string, number>; stopped: Map<string, number[]> } {
  const rows = new Map(tables.map((t) => [key(t.source_id, t.table_name), t]));
  const active = (source: string, table: string) =>
    (ACTIVE_GENERATION as readonly string[]).includes(rows.get(key(source, table))?.gen_state ?? '');
  const ahead = new Map<string, number>();
  const stopped = new Map<string, number[]>();
  for (const lane of lanes) {
    const list = order(lane);
    const at = Math.max(0, list.indexOf(lane.running));
    // exactly LANE_IDLE_S is still live, as lanes.py counts it (resync-all and the Dive agree)
    const live = active(lane.source_id, lane.running) || (lane.idle_s != null && lane.idle_s <= LANE_IDLE_S);
    if (live) {
      list.forEach((t, j) => {
        if (j > at) ahead.set(key(lane.source_id, t), j - at);
      });
    } else {
      const left = list.slice(at).filter((t) => WAITING.has(rows.get(key(lane.source_id, t))?.kind ?? '')).length;
      if (left > 0) stopped.set(lane.source_id, [...(stopped.get(lane.source_id) ?? []), left]);
    }
  }
  return { ahead, stopped };
}

/** A table's tables-ahead count in a live lane, or null (in no lane, or no lanes table). */
export const aheadOf = (view: { ahead: Map<string, number> }, source: string, table: string): number | null =>
  view.ahead.get(key(source, table)) ?? null;

/** S8: a queued table's why. Without a count, the shipped "Queued for rebuild". */
export const queuedWhy = (k: number | null | undefined): string =>
  k == null ? 'Queued for rebuild' : k === 1 ? 'Queued for rebuild: 1 table ahead of it' : `Queued for rebuild: ${k} tables ahead of it`;

/** S16: a stopped lane, on the Recovery panel. */
export const stoppedText = (k: number): string =>
  k === 1
    ? 'A rebuild queue stopped with 1 table not started. The "Resync all queued tables" action starts it.'
    : `A rebuild queue stopped with ${k} tables not started. The "Resync all queued tables" action starts them.`;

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

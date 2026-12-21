// Building blocks of the redesign's screens: pills, cards, the read-only notice, links that
// change the view, and the loading / error / empty states every query shares.
import { createContext, useContext, useEffect, useRef, useState, type CSSProperties, type ReactNode } from 'react';
import { keepRows } from './refresh';
import { useDiveState, useSQLQuery } from '@motherduck/react-sql-query';
import { rowsOf } from './format';
import { OWNER, readOnlyReason, VIEWER_SQL } from './owner';
import * as Q from './queries';
import { standbyRow, type StandbyRow } from './model';
import { aheadOf, laneView, type LaneRow, type LaneTable } from './lanes';
import { LOG_DEFAULTS, type LogFilter } from './logs';
import { availableLabel, latchedLatest, latestOf, PYPI_GIVE_UP_MS, pypiStep, releaseUrl, sourcePackage, type PackageRow, type PypiLatch, type SourcePackage } from './release';
import { card, caps, CARD, INK, MONO, MUTED, pill, RULE, SOURCE_STATUS, STATUS, TICK, type SourceStatus, type Status, type Tick } from './theme';

/** Where the viewer is: kept in the Dive's state, so a copied link reopens the same view. */
export type View = 'overview' | 'sources' | 'source' | 'logs' | 'tables' | 'activity' | 'help' | 'setup';
export function useView() {
  const [view, setView] = useDiveState<View>('view', 'overview');
  const [source, setSource] = useDiveState<string | null>('source', null);
  const [table, setTable] = useDiveState<string | null>('table', null);
  return {
    view, source, table,
    go: (v: View, s: string | null = null) => { setView(v); setSource(s); setTable(null); },
    openTable: (s: string, t: string) => { setSource(s); setTable(t); },
    closeTable: () => setTable(null),
  };
}

/** The Logs screen's filters (src/logs.ts), in the Dive's state. */
export function useLogFilter() {
  return useDiveState<LogFilter>('logs', LOG_DEFAULTS);
}

/** Opens a source's Logs screen with a fresh filter: `patch` over the defaults. A run is
 * found whatever its age (the query skips the window for a run id). */
export function useOpenLogs() {
  const v = useView();
  const [, setFilter] = useLogFilter();
  return (source: string, patch: Partial<LogFilter> = {}) => {
    setFilter({ ...LOG_DEFAULTS, ...patch });
    v.go('logs', source);
  };
}

/** Each source's logs setting (flights.logs_enabled/logs_days, after the column probe):
 * enabled null and days null when unknown, or when the read fails (never an error on screen).
 * `loading` until it has answered, so an empty state never guesses. */
export function useLogsSettings(): { bySource: Map<string, { enabled: boolean | null; days: number | null }>; loading: boolean } {
  const probe = useSQLQuery(Q.opsColumns());
  const ready = probe.isSuccess || probe.isError;
  const has = new Set(rowsOf<{ col: unknown }>(probe.data).map((r) => String(r.col)));
  const t = useRows(Q.logsSetting(Q.ALL, has), { enabled: ready });
  const bySource = new Map<string, { enabled: boolean | null; days: number | null }>();
  if (!ready || t.error !== null) return { bySource, loading: !ready || (t.loading && t.error === null) };
  for (const r of t.rows) {
    bySource.set(String(r.source_id), { enabled: r.logs_enabled == null ? null : Boolean(r.logs_enabled), days: r.logs_days == null ? null : Number(r.logs_days) });
  }
  return { bySource, loading: t.loading };
}

/** Bumped after every action run: each query's text changes, so every screen re-reads the
 * refreshed share (src/action.tsx provides it). */
export const RefreshTick = createContext(0);

/**
 * What a query has answered so far. `loading` means no answer yet: still running, or not
 * started (a disabled query, or the first render before the fetch begins, report neither
 * loading nor done), so an empty `rows` never reads as "nothing there" until the query has
 * succeeded. `fallback` is what to render instead: the error, or Loading.
 */
export type Answer = { rows: Record<string, unknown>[]; loading: boolean; error: string | null; fallback: ReactNode };

export const Loading = () => <p role="status" style={{ margin: 0, color: MUTED, fontSize: 14 }}>Loading…</p>;
const QueryError = ({ message }: { message: string }) => (
  <p role="alert" style={{ margin: 0, color: '#B3261E', fontSize: 13 }}>Couldn’t read the status: {message}</p>
);

/** A useSQLQuery result as an Answer. Rows of a previous answer stay while a new one loads. */
export function answerOf(r: { data: unknown; isError: boolean; error?: unknown }): Answer {
  const error = r.isError ? String((r.error as { message?: unknown } | null)?.message ?? r.error) : null;
  const loading = !r.isError && r.data === undefined;
  return { rows: rowsOf(r.data), loading, error, fallback: error !== null ? <QueryError message={error} /> : loading ? <Loading /> : null };
}

const NOT_YET: Answer = answerOf({ data: undefined, isError: false });

/** What to render until every answer is in: the first error, else Loading; null when all are. */
export function waitFor(...answers: Answer[]): ReactNode {
  return answers.find((a) => a.error !== null)?.fallback ?? answers.find((a) => a.loading)?.fallback ?? null;
}

/** Rows of a query, with what to render instead while it loads or fails. */
export function useRows(sql: string, opts: { enabled?: boolean } = {}): Answer {
  const tick = useContext(RefreshTick);
  const r = useSQLQuery(tick ? `${sql}\n/* refresh ${tick} */` : sql, { enabled: opts.enabled ?? true });
  // a refresh changes the query's text: keep the rows on screen until the re-read answers
  const kept = useRef<{ key: string; data: unknown } | null>(null);
  const data = keepRows(kept.current, sql, r);
  if (r.data !== undefined && !r.isError) kept.current = { key: sql, data: r.data };
  return answerOf({ data, isError: r.isError, error: r.error });
}

/**
 * Every table's status, after probing which optional columns the ops db has (an older
 * writer's lacks some: queries.ts OPTIONAL_COLUMNS). A failed probe reads as none present,
 * which is always safe: the status then decides from the stored texts.
 */
export function useTableStatus(): Answer {
  // once per page, without the refresh tick: a schema doesn't change between refreshes
  const probe = useSQLQuery(Q.opsColumns());
  const ready = probe.isSuccess || probe.isError;
  const has = new Set(rowsOf<{ col: unknown }>(probe.data).map((r) => String(r.col)));
  const t = useRows(Q.tableStatus(Q.ALL, has), { enabled: ready });
  // each queued table's place in its rebuild lane (S8); without lanes, the rows as they are
  const l = useRows(Q.backfillLanes(Q.ALL, has), { enabled: ready });
  if (!ready) return NOT_YET;
  if (l.error !== null || l.rows.length === 0) return t;
  const view = laneView(l.rows as LaneRow[], t.rows as LaneTable[]);
  return { ...t, rows: t.rows.map((r) => ({ ...r, lane_ahead: aheadOf(view, String(r.source_id), String(r.table_name)) })) };
}

/** resync-all's open lanes (queries.ts backfillLanes), after the column probe: an ops db without
 * backfill_lanes has none. A failure reads as none (no stopped line). */
export function useLanes(): LaneRow[] {
  const probe = useSQLQuery(Q.opsColumns());
  const ready = probe.isSuccess || probe.isError;
  const has = new Set(rowsOf<{ col: unknown }>(probe.data).map((r) => String(r.col)));
  const l = useRows(Q.backfillLanes(Q.ALL, has), { enabled: ready });
  return ready && l.error === null ? (l.rows as LaneRow[]) : [];
}

/** Each source's WAL peak and history (queries.ts walPeak), after the column probe. Missing, a
 * failure or an ops db without wal_lsn: no row, which reads as not measured yet. */
export function useWalPeak(): Map<string, { peak_bytes_per_s: number | null; history_s: number | null }> {
  const probe = useSQLQuery(Q.opsColumns());
  const ready = probe.isSuccess || probe.isError;
  const has = new Set(rowsOf<{ col: unknown }>(probe.data).map((r) => String(r.col)));
  const w = useRows(Q.walPeak(Q.ALL, has), { enabled: ready });
  const out = new Map<string, { peak_bytes_per_s: number | null; history_s: number | null }>();
  if (!ready || w.error !== null) return out;
  for (const r of w.rows) {
    const n = (v: unknown) => (v == null ? null : Number(v));
    out.set(String(r.source_id), { peak_bytes_per_s: n(r.peak_bytes_per_s), history_s: n(r.history_s) });
  }
  return out;
}

/** The table drawer's History, after the same probe: on an ops db without cdc_ops.schema_changes
 * it reads the audit rows only (queries.ts tableHistory). */
export function useTableHistory(): Answer {
  const probe = useSQLQuery(Q.opsColumns());
  const ready = probe.isSuccess || probe.isError;
  const has = new Set(rowsOf<{ col: unknown }>(probe.data).map((r) => String(r.col)));
  const t = useRows(Q.tableHistory(Q.ALL, has), { enabled: ready });
  return ready ? t : NOT_YET;
}

/** Each source's schema changes in the last 7 days (the source page's count), after the probe;
 * never waited for: null until it answers (the page then shows no count, never "None"). */
export function useSchemaChanges(): Map<string, number> | null {
  const probe = useSQLQuery(Q.opsColumns());
  const ready = probe.isSuccess || probe.isError;
  const has = new Set(rowsOf<{ col: unknown }>(probe.data).map((r) => String(r.col)));
  const t = useRows(Q.schemaChanges(Q.ALL, has), { enabled: ready });
  if (!ready || t.loading || t.error !== null) return null;
  return new Map(t.rows.map((r) => [String(r.source_id), Number(r.changes)]));
}

/** A link out of the Dive, in a new tab (the sandbox forwards it as a navigation). */
export const OutLink = ({ href, children }: { href: string; children: ReactNode }) => (
  <a href={href} target="_blank" rel="noopener noreferrer" style={{ color: INK }}>{children}</a>
);

/** "0.2.0 is available", linked to that release's PyPI page (approved text). */
export const Available = ({ newer }: { newer: string }) => <OutLink href={releaseUrl(newer)}>{availableLabel(newer)}</OutLink>;

/** Each source's deployed package, with PyPI's newer release when there is one
 * (src/release.ts). Never part of a screen's wait or error: without the flights rows a
 * source shows no package, and without PyPI's answer no flag. PyPI is read once per page,
 * without the refresh tick. */
export function usePackages(): Map<string, SourcePackage> {
  const rows = useRows(Q.sourcePackages(Q.ALL));
  const pypi = useSQLQuery(Q.latestRelease());
  // the first of PyPI's answer and the give-up wins (src/release.ts pypiStep)
  const answered = pypi.isError || pypi.data !== undefined;
  const answer = pypi.isError ? null : latestOf(rowsOf<{ latest?: unknown }>(pypi.data));
  const [latch, setLatch] = useState<PypiLatch>({ state: 'waiting' });
  const now = answered ? pypiStep(latch, { kind: 'answer', latest: answer }) : latch;
  useEffect(() => {
    if (now !== latch) setLatch(now);
  }, [now, latch]);
  useEffect(() => {
    if (latch.state !== 'waiting' || answered) return;
    const t = setTimeout(() => setLatch((l) => pypiStep(l, { kind: 'give_up' })), PYPI_GIVE_UP_MS);
    return () => clearTimeout(t);
  }, [latch.state, answered]);
  const latest = latchedLatest(now);
  const out = new Map<string, SourcePackage>();
  if (rows.error !== null) return out;
  for (const r of rows.rows as PackageRow[]) {
    const p = sourcePackage(r, latest);
    if (p) out.set(r.source_id, p);
  }
  return out;
}

/** Read replica sources' diagnostics, by source (queries.ts sourceStandby), after the same
 * column probe: an ops db without `standby` has no read replica source. */
export function useSourceStandby(): Answer & { bySource: Map<string, StandbyRow> } {
  const probe = useSQLQuery(Q.opsColumns());
  const ready = probe.isSuccess || probe.isError;
  const has = new Set(rowsOf<{ col: unknown }>(probe.data).map((r) => String(r.col)));
  const t = useRows(Q.sourceStandby(Q.ALL, has), { enabled: ready });
  const a = ready ? t : NOT_YET;
  return { ...a, bySource: new Map(a.rows.map((r) => { const x = standbyRow(r); return [x.source_id, x]; })) };
}

/** Who may act: the owner injected at deploy, compared with the viewer (owner.ts). */
export function useReadOnly(): string | null {
  const r = useSQLQuery(VIEWER_SQL, { enabled: OWNER !== null });
  const name = rowsOf<{ viewer: string }>(r.data)[0]?.viewer ?? null;
  return readOnlyReason(OWNER, { loading: r.isLoading, error: r.isError, name });
}

export const StatusPill = ({ status }: { status: Status }) => <span style={pill(STATUS[status].bg)}>{STATUS[status].label}</span>;
export const SourcePill = ({ status, label }: { status: SourceStatus; label?: string }) => (
  <span style={pill(SOURCE_STATUS[status].bg)}>{label ?? SOURCE_STATUS[status].label}</span>
);

export function Card({ children, style, label }: { children: ReactNode; style?: CSSProperties; label?: string }) {
  return <section aria-label={label} style={{ ...card, ...style }}>{children}</section>;
}

export function SectionTitle({ children, id }: { children: ReactNode; id?: string }) {
  return <h3 id={id} style={{ margin: 0, fontWeight: 400, ...caps(13, 0.14) }}>{children}</h3>;
}

/** The read-only notice (every viewer but the owner). `what` is "row" or "section". */
export function ReadOnlyNotice({ reason, what }: { reason: string | null; what: string }) {
  if (!reason) return null;
  return (
    <div style={{ display: 'flex', flexWrap: 'wrap', gap: '8px 16px', alignItems: 'center', justifyContent: 'space-between', border: `2px solid ${INK}`, borderRadius: 14, background: CARD, padding: '12px 18px' }}>
      <p style={{ margin: 0, fontSize: 14 }}>
        <strong style={{ fontWeight: 600 }}>{reason.split(':')[0]}:</strong>{reason.slice(reason.indexOf(':') + 1)} To hand off a problem, copy the link to its {what}.
      </p>
    </div>
  );
}

/** Copies the Dive's address: the view state travels with it. `select` first moves the
 * view to what the link is about (a row's drawer, a section), so the link reopens it. */
export function CopyLink({ label = 'Copy link', button = false, select }: { label?: string; button?: boolean; select?: () => void }) {
  const copy = () => {
    select?.();
    setTimeout(() => { void navigator.clipboard?.writeText(window.location.href); }, 0);
  };
  return button
    ? <button type="button" onClick={copy} style={{ ...caps(12, 0.1), padding: '8px 14px', border: `2px solid ${INK}`, borderRadius: 999, background: CARD, color: INK }}>{label}</button>
    : <button type="button" className="linkish" onClick={copy}>{label}</button>;
}

/** A source or table name that opens its page or drawer. */
export function NameLink({ children, onClick, size = 13 }: { children: ReactNode; onClick: () => void; size?: number }) {
  return (
    <button type="button" onClick={onClick} style={{ background: 'none', border: 'none', padding: 0, color: INK, fontFamily: MONO, fontSize: size, borderBottom: `1px solid ${RULE}`, textAlign: 'left', maxWidth: '100%', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
      {children}
    </button>
  );
}

/** 28 marks, 6 h each, oldest first. */
export function Ticks({ ticks, label, tall = false }: { ticks: Tick[]; label: string; tall?: boolean }) {
  return (
    <span role="img" aria-label={label} style={{ display: 'flex', gap: tall ? 3 : 2, alignItems: 'center' }}>
      {ticks.map((t, i) => {
        const c = TICK[t];
        return (
          <span key={i} style={{
            display: 'inline-block', width: tall ? undefined : 5, flex: tall ? '1 1 0' : undefined, maxWidth: tall ? 16 : undefined,
            height: tall ? 28 : 16, borderRadius: tall ? 2 : 1, background: c.bg, boxSizing: 'border-box',
            border: 'border' in c ? `1px solid ${c.border}` : undefined,
          }} />
        );
      })}
    </span>
  );
}

export function TickLegend() {
  return (
    <span style={{ display: 'inline-flex', flexWrap: 'wrap', gap: '10px 22px', alignItems: 'center' }}>
      <span style={caps(12, 0.13)}>Sync history (6 h each)</span>
      {(Object.keys(TICK) as Tick[]).map((t) => (
        <span key={t} style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
          <Ticks ticks={[t]} label="" />
          {TICK[t].label}
        </span>
      ))}
    </span>
  );
}

/** Label over value, as the design's fact grids. */
export function Fact({ k, v, mono = true }: { k: ReactNode; v: ReactNode; mono?: boolean }) {
  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 3, minWidth: 0 }}>
      <dt style={{ ...caps(11, 0.12), color: MUTED }}>{k}</dt>
      <dd style={{ margin: 0, fontFamily: mono ? MONO : undefined, fontSize: mono ? 13 : 14, overflowWrap: 'anywhere' }}>{v}</dd>
    </div>
  );
}

export const LAG_NOTE = 'Status is read from operational logs that can lag or miss runs; actions always re-check before changing anything.';
export const SOURCE_CLOCK = 'Commit time on the source database.';

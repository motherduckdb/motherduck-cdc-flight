// The redesign's visual tokens (the 2026-11-10 design: cream page, ink borders, offset
// shadows, filled status pills). Inline styles only: the Dive runtime has no stylesheet
// besides the one <style> element in index.tsx.
import type { CSSProperties } from 'react';

export const PAGE = '#F4EFEA';
export const CARD = '#FFFFFF';
export const INK = '#383838';
export const MUTED = '#555555';
export const RULE = '#D6CDBE';
export const HOVER = '#ECE6DF';
export const DISABLED = '#A89F94';

export const SANS = "Inter, -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif";
export const LABEL = 'Cousine, ui-monospace, Menlo, monospace';
export const MONO = "'JetBrains Mono', ui-monospace, Menlo, monospace";

/** Filled status pills. Their order is the sort order: problems first. */
export const STATUS = {
  needs_action: { label: 'Needs action', bg: '#FF9A94' },
  stale: { label: 'Stale', bg: '#F9EE3E' },
  paused: { label: 'Paused', bg: '#F9EE3E' },
  rebuilding: { label: 'Rebuilding', bg: '#97D4FF' },
  not_enabled: { label: 'Not enabled', bg: '#E1D6CB' },
  queued: { label: 'Rebuild pending', bg: '#ECE6DF' },
  waiting: { label: 'Waiting', bg: '#ECE6DF' },
  ok: { label: 'OK', bg: '#50C7B7' },
} as const;
export type Status = keyof typeof STATUS;
export const STATUS_ORDER = Object.keys(STATUS) as Status[];

/** A source's own pill (its header): the worst of its tables, or its own problem. */
export const SOURCE_STATUS = {
  needs_action: { label: 'Needs action', bg: '#FF9A94' },
  warning: { label: 'Warning', bg: '#F9EE3E' },
  recovering: { label: 'Recovering', bg: '#97D4FF' },
  in_progress: { label: 'In progress', bg: '#97D4FF' },
  not_enabled: { label: 'Not enabled', bg: '#E1D6CB' },
  healthy: { label: 'Healthy', bg: '#50C7B7' },
} as const;
export type SourceStatus = keyof typeof SOURCE_STATUS;

/** Sync history marks (6 h each). */
export const TICK = {
  ok: { bg: '#16AA98', label: 'All runs ok' },
  some: { bg: '#FFDE00', border: '#BFA800', label: 'Some failed' },
  failed: { bg: '#E23F35', label: 'All failed' },
  none: { bg: '#E1D6CB', label: 'Nothing synced' },
} as const;
export type Tick = keyof typeof TICK;

/** WAL limit bar: green, yellow from 50 %, red from 80 %. */
export const walColor = (pct: number): string => (pct >= 80 ? '#E23F35' : pct >= 50 ? '#FFDE00' : '#16AA98');

export const card: CSSProperties = {
  background: CARD,
  border: `2px solid ${INK}`,
  borderRadius: 14,
  boxShadow: `-8px 8px 0 ${INK}`,
};

export const caps = (size = 11, spacing = 0.13): CSSProperties => ({
  fontFamily: LABEL,
  fontSize: size,
  letterSpacing: `${spacing}em`,
  textTransform: 'uppercase',
});

export const pill = (bg: string): CSSProperties => ({
  ...caps(11, 0.1),
  display: 'inline-flex',
  alignItems: 'center',
  gap: 6,
  padding: '3px 9px',
  borderRadius: 999,
  whiteSpace: 'nowrap',
  color: INK,
  background: bg,
  border: `1.5px solid ${INK}`,
});

export const toggle = (on: boolean): CSSProperties => ({
  fontFamily: LABEL,
  fontSize: 12,
  letterSpacing: '0.08em',
  padding: '6px 12px',
  border: `2px solid ${INK}`,
  borderRadius: 999,
  background: on ? INK : CARD,
  color: on ? CARD : INK,
});

export const navTab = (on: boolean): CSSProperties => ({
  ...caps(13, 0.1),
  padding: '9px 16px',
  border: `2px solid ${INK}`,
  borderRadius: 999,
  background: on ? INK : PAGE,
  color: on ? CARD : INK,
});

/**
 * The two table lists (the Overview's source cards, the Source page's tables). Wide, one
 * row per table, every column with a real minimum, so Details never collapses (the grid
 * overflows and scrolls instead). When the list itself is narrower than that (a sidebar or
 * the AI Chat panel open), a container query stacks each row: status, table and action,
 * then the details, then a line with Last updated (and the sync marks and changes). Class
 * rules, not inline styles, because only CSS can query a container's width.
 */
/** The wide layout's minimum width per list: its columns' minimums, the gaps and the row
 * padding (theme.test.ts checks the sums). Below it, plus a little slack, rows stack. */
export const TABLE_WIDE_MIN = { overview: 1276, source: 968 } as const;
export const TABLE_COLUMNS = {
  overview: '150px minmax(140px, 230px) minmax(260px, 1fr) 180px 190px 100px 120px',
  source: '150px minmax(140px, 220px) minmax(260px, 1fr) 190px 120px',
} as const;
export const TABLE_PADDING = { overview: 40, source: 44 } as const;
const STACKED = `grid-template-columns: 140px minmax(0, 1fr) auto; grid-template-areas: "status table action" ". details details" ". meta meta";`;
/** A phone (the list under TABLE_PHONE_MAX): no status column, every part the full width. */
export const TABLE_PHONE_MAX = 520;
const PHONE = `grid-template-columns: minmax(0, 1fr) auto; grid-template-areas: "status action" "table table" "details details" "meta meta";`;
export const TABLE_CSS = `
  .ops .tbl { container-type: inline-size; overflow-x: auto; }
  .ops .tbl-ov { container-name: tbl-ov; }
  .ops .tbl-sp { container-name: tbl-sp; }
  .ops .trow { display: grid; column-gap: 16px; row-gap: 4px; align-items: center; }
  .ops .tbl-ov .trow { grid-template-columns: ${TABLE_COLUMNS.overview}; grid-template-areas: "status table details updated syncs changes action"; }
  .ops .tbl-sp .trow { grid-template-columns: ${TABLE_COLUMNS.source}; grid-template-areas: "status table details updated action"; }
  .ops .tbl .stacked-only { display: none; }
  @container tbl-ov (max-width: ${TABLE_WIDE_MIN.overview + 23}px) {
    .ops .tbl-ov .trow { ${STACKED} }
    .ops .tbl-ov .wide-only { display: none; }
    .ops .tbl-ov .stacked-only { display: flex; }
  }
  @container tbl-sp (max-width: ${TABLE_WIDE_MIN.source + 21}px) {
    .ops .tbl-sp .trow { ${STACKED} }
    .ops .tbl-sp .wide-only { display: none; }
    .ops .tbl-sp .stacked-only { display: flex; }
  }
  @container tbl-ov (max-width: ${TABLE_PHONE_MAX}px) { .ops .tbl-ov .trow { ${PHONE} } }
  @container tbl-sp (max-width: ${TABLE_PHONE_MAX}px) { .ops .tbl-sp .trow { ${PHONE} } }
`;

/**
 * A narrow page (a phone): the page and the drawer keep a 16px gutter; a row of fixed
 * columns (.stack-sm: a slot, a pin, a History entry) stacks its parts; a three-up list of
 * facts (.facts) goes two-up. !important, because these grids set their columns inline.
 */
export const PAGE_NARROW_MAX = 600;
export const NARROW_CSS = `
  @media (max-width: ${PAGE_NARROW_MAX}px) {
    .ops .page { padding: 20px 16px 56px !important; }
    .ops .drawer-pane { padding: 20px 16px 48px !important; }
    .ops .stack-sm { grid-template-columns: minmax(0, 1fr) !important; row-gap: 2px !important; }
    .ops .stack-sm > * { text-align: left !important; }
    .ops .facts { grid-template-columns: repeat(2, minmax(0, 1fr)) !important; }
  }
`;

/**
 * The Logs screen's line table (screens/logs.tsx): its column heads and each line share one
 * grid by area, so the heads line up with the lines at every width. Wide, one row per line;
 * when the table is narrower than LOG_WIDE_MIN (a phone, or the AI Chat panel open), each
 * line stacks: time, kind, step and status, then the table, then the details, under heads
 * stacked the same way.
 */
export const LOG_WIDE_MIN = 760;
export const LOG_AREAS = ['time', 'kind', 'step', 'status', 'table', 'details'] as const;
export const LOG_CSS = `
  .ops .loglines { container: loglines / inline-size; display: flex; flex-direction: column; }
  .ops .lrow { display: grid; column-gap: 10px; row-gap: 2px; align-items: baseline;
    grid-template-columns: 72px 76px minmax(0, 0.9fr) 72px minmax(0, 1fr) minmax(0, 2.4fr);
    grid-template-areas: "time kind step status table details"; }
  @container loglines (max-width: ${LOG_WIDE_MIN}px) {
    .ops .lrow { column-gap: 8px; grid-template-columns: 60px 52px minmax(40px, 1fr) 58px;
      grid-template-areas: "time kind step status" ". table table table" ". details details details"; }
  }
`;

export const CSS = `
  @import url('https://fonts.googleapis.com/css2?family=Cousine:wght@400;700&family=Inter:wght@300;400;500;600&family=JetBrains+Mono:wght@400;500&display=swap');
  .ops { font-family: ${SANS}; color: ${INK}; font-size: 14px; line-height: 1.45; background: ${PAGE}; min-height: 100vh; }
  .ops a { color: ${INK}; }
  .ops a:hover { color: #000; }
  .ops button { font: inherit; cursor: pointer; }
  .ops button:focus-visible, .ops a:focus-visible { outline: 3px solid #2BA5FF; outline-offset: 2px; }
  .ops .rowhover:hover { background: ${HOVER}; }
  .ops .linkish { background: none; border: none; padding: 0; color: ${INK}; text-decoration: underline; font-size: 13px; }
  ${TABLE_CSS}
  ${LOG_CSS}
  ${NARROW_CSS}
`;

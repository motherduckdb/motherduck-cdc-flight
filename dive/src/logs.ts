// The Logs screen's pure core (docs/dive.md §Logs): its filters, the approved copy, and how a
// run_logs line reads. cdc_ops.main.run_logs holds each Flight run's structured log lines,
// written in one batch when the run finishes (src/cdc_flight/run_logs.py).

export type LogWindow = '1h' | '24h' | '7d';
export type LogCommand = 'all' | 'ingest' | 'apply' | 'backfill' | 'compact' | 'actions' | 'preflight';
export type LogKind = 'event' | 'warning' | 'result' | 'note' | 'timing';

/** The screen's filters, kept in the Dive's state (a copied link reopens them). */
export type LogFilter = {
  window: LogWindow;
  command: LogCommand;
  show: LogKind[];
  failedOnly: boolean;
  /** opened from a table's drawer */
  table: string | null;
  /** opened from a run: its run_id, and its status where the opener knew it */
  run: { id: string; status: string | null } | null;
  /** 0 = the newest lines; each "Older lines" adds one */
  page: number;
};

export const LOG_DEFAULTS: LogFilter = {
  window: '24h', command: 'all', show: ['event', 'warning', 'result', 'note'], failedOnly: false, table: null, run: null, page: 0,
};
export const PAGE_LINES = 500;

export const WINDOWS: { key: LogWindow; label: string; hours: number }[] = [
  { key: '1h', label: '1 h', hours: 1 },
  { key: '24h', label: '24 h', hours: 24 },
  { key: '7d', label: '7 d', hours: 168 },
];
/** The windows a source offers: capped at its retention (flights.logs_days, 7 when unknown). */
export function windowsFor(days: number | null): typeof WINDOWS {
  const keep = days ?? 7;
  return WINDOWS.filter((w) => w.hours <= keep * 24 || w.key === '1h');
}

/** The commands each Command choice covers (run_logs.command). "All" covers every one. */
export const COMMANDS: { key: LogCommand; label: string; commands: string[] | null }[] = [
  { key: 'all', label: 'All', commands: null },
  { key: 'ingest', label: 'ingest', commands: ['ingest'] },
  { key: 'apply', label: 'apply', commands: ['apply'] },
  { key: 'backfill', label: 'backfill', commands: ['backfill'] },
  { key: 'compact', label: 'compact', commands: ['compact'] },
  { key: 'actions', label: 'actions', commands: ['table-action', 'table-membership', 'quarantine', 'epoch', 'delete-source'] },
  { key: 'preflight', label: 'preflight', commands: ['preflight'] },
];
export const KINDS: { key: LogKind; label: string }[] = [
  { key: 'event', label: 'Events' },
  { key: 'warning', label: 'Warnings' },
  { key: 'result', label: 'Results' },
  { key: 'note', label: 'Notes' },
  { key: 'timing', label: 'Timings' },
];

/** What the query needs from the filter. */
export type LogQuery = {
  source: string | null; hours: number; commands: string[] | null; kinds: LogKind[];
  failedOnly: boolean; table: string | null; runId: string | null; offset: number; limit: number;
};
export function logQuery(source: string | null, f: LogFilter): LogQuery {
  return {
    source,
    hours: WINDOWS.find((w) => w.key === f.window)!.hours,
    commands: COMMANDS.find((c) => c.key === f.command)!.commands,
    kinds: f.show,
    failedOnly: f.failedOnly,
    table: f.table,
    runId: f.run?.id ?? null,
    offset: f.page * PAGE_LINES,
    // one more than a page: its presence means there are older lines
    limit: PAGE_LINES + 1,
  };
}

// Approved copy (USER-APPROVED 2026-11-30) ---------------------------------------------------

export const LOGS_NOTE = 'Lines are written when a run finishes; a run still going has none yet.';
export const LOGS_OFF = 'Logs are off for this source. To turn them on, set [logs] enabled = true in its deploy file and redeploy its Flights.';
export const NO_LINES = 'No log lines in this window.';
export const NO_LINES_UNKNOWN = 'No log lines in this window. If logs are off for this source, its Flights write none: see [logs] in its deploy file.';
export const RUN_NO_LINES = 'This run wrote no log lines: it was killed, or failed before it connected. Its run log in MotherDuck has the details.';
export const REDACTED = 'A value was redacted from this run’s lines. Please report it to MotherDuck support: it means a code path logged something it shouldn’t.';
export const WARNING_DETAILS = 'Details are in the Flight’s run log.';
export const dropped = (n: number) => `${n} line${n === 1 ? ' was' : 's were'} dropped (over the per-run limit).`;
export const OLDER = 'Older lines';
/** The line table's column heads (USER-APPROVED 2026-12-01). "Step" is run_logs.node. */
export const LINE_HEADS = ['Time', 'Kind', 'Step', 'Status', 'Table', 'Details'] as const;
export const NEWEST = 'Newest lines';

/** Which empty state shows when the query answered with no lines. `enabled`:
 * flights.logs_enabled (null: unknown, as before the column or before a redeploy). A failed
 * run's "killed, or failed before it connected" holds only when logs are known to be on;
 * otherwise logs being off explains it as well, so that state shows instead. */
export function emptyText(enabled: boolean | null, f: LogFilter): string {
  if (enabled === false) return LOGS_OFF;
  if (enabled === null) return NO_LINES_UNKNOWN;
  return f.run && f.run.status === 'failed' ? RUN_NO_LINES : NO_LINES;
}

// Lines ------------------------------------------------------------------------------------

export type LogRow = {
  source_id: string; run_id: string; command: string | null; flight_name: string | null; flight_run_id: string | null;
  run_at_s: number | null; run_status: string | null; run_lines: number; redacted: number; dropped: number;
  seq: number; ts_s: number | null; kind: string; node: string | null; status: string | null; level: string | null;
  table_name: string | null; fields: string | null;
};
export type LogRun = Pick<LogRow, 'run_id' | 'command' | 'flight_name' | 'flight_run_id' | 'run_at_s' | 'run_status' | 'run_lines' | 'redacted' | 'dropped'> & { lines: LogRow[] };

/** The query's rows (runs newest first, lines in seq order), grouped by run, in order. */
export function byRun(rows: LogRow[]): LogRun[] {
  const out: LogRun[] = [];
  for (const r of rows) {
    const last = out.at(-1);
    if (last && last.run_id === r.run_id) last.lines.push(r);
    else out.push({ run_id: r.run_id, command: r.command, flight_name: r.flight_name, flight_run_id: r.flight_run_id, run_at_s: r.run_at_s, run_status: r.run_status, run_lines: Number(r.run_lines) || 0, redacted: Number(r.redacted) || 0, dropped: Number(r.dropped) || 0, lines: [r] });
  }
  return out;
}

export const shortId = (id: string | null | undefined) => (id ? String(id).slice(0, 8) : '');

/** A run's header after its time (approved form): "done · 42 lines · cdc-shop-ingest run 01a22e3b".
 * The Flight's name and its run id (to copy); a run outside a Flight shows its own run id. */
export function runParts(r: LogRun): { status: string | null; lines: string; flight: string } {
  const name = r.flight_name ?? r.command ?? 'run';
  return {
    status: r.run_status,
    lines: `${r.run_lines} line${r.run_lines === 1 ? '' : 's'}`,
    flight: `${name} run ${shortId(r.flight_run_id ?? r.run_id)}`,
  };
}

function parse(fields: string | null): Record<string, unknown> {
  try {
    const v = JSON.parse(fields ?? '{}');
    return v && typeof v === 'object' && !Array.isArray(v) ? (v as Record<string, unknown>) : {};
  } catch {
    return {};
  }
}
const show = (v: unknown) => (typeof v === 'string' ? v : JSON.stringify(v));

/** A warning's text: its template with each placeholder filled from args ("?" where a value
 * was dropped), then its error type. Never a message: the capture keeps none. */
export function warningText(fields: string | null): string {
  const f = parse(fields);
  const args = Array.isArray(f.args) ? [...f.args] : [];
  const template = typeof f.template === 'string' ? f.template : '';
  const text = template.replace(/%%|%[-#0 +]*\d*(?:\.\d+)?[sdrfixXeEgG]/g, (m) => (m === '%%' ? '%' : args.length ? show(args.shift()) : '?'));
  return f.error_type ? `${text} (${show(f.error_type)})` : text;
}

/** A line's fields as key=value, in the stored (sorted) order, leaving out what the line
 * shows elsewhere: the table, a key that only repeats it, and a status that repeats the line's. */
export function fieldsText(row: Pick<LogRow, 'fields' | 'table_name'> & { status?: string | null }): string {
  const f = parse(row.fields);
  return Object.entries(f)
    .filter(([k, v]) => !(k === 'table' || (k === 'key' && v === row.table_name) || (k === 'status' && v === row.status)))
    .map(([k, v]) => `${k}=${show(v)}`)
    .join(' ');
}

/** The text after a line's kind, node, status and table. */
export const lineText = (row: Pick<LogRow, 'kind' | 'fields' | 'table_name' | 'status'>): string => (row.kind === 'warning' ? warningText(row.fields) : fieldsText(row));

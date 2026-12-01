// The Logs screen (docs/dive.md §Logs): one source's run_logs lines, grouped by run, with
// the approved filters and states (src/logs.ts). Every viewer sees it, like the rest of the
// cdc_ops share.
import { Fragment, type ReactNode } from 'react';
import { formatTs, S } from '../format';
import { Card, Loading, useLogFilter, useLogsSettings, useRows, useView, waitFor } from '../kit';
import { Sources } from './overview';
import {
  byRun, COMMANDS, dropped, emptyText, KINDS, LINE_HEADS, lineText, LOG_DEFAULTS, LOGS_NOTE, logQuery, NEWEST, OLDER, PAGE_LINES, REDACTED, runParts,
  shortId, WARNING_DETAILS, windowsFor, type LogFilter, type LogKind, type LogRow, type LogRun,
} from '../logs';
import * as Q from '../queries';
import { caps, CARD, INK, LOG_AREAS, MONO, MUTED, pill, RULE, STATUS, toggle } from '../theme';

/** A line's time of day, in the viewer's time zone (the Dive's usual format, time part). */
const timeOf = (s: unknown) => formatTs(s).split(' ')[1] ?? '';

export function LogsPage() {
  const v = useView();
  const [f, setF] = useLogFilter();
  const settings = useLogsSettings();
  const source = v.source;
  const lines = useRows(Q.runLogs(logQuery(source, f)), { enabled: source != null });
  const mine = source ? settings.bySource.get(source) ?? null : null;
  const set = (patch: Partial<LogFilter>) => setF({ ...f, ...patch, page: patch.page ?? 0 });
  const windows = windowsFor(mine?.days ?? null);
  if (!source) return <Sources />; // an old or hand-made link without a source
  const rows = lines.rows as unknown as LogRow[];
  const runs = byRun(rows.slice(0, PAGE_LINES));
  const older = rows.length > PAGE_LINES;
  // an empty answer waits for the setting too, so the empty state never guesses
  const body = waitFor(lines) ?? (!rows.length && settings.loading ? <Loading /> : null);
  return (
    <>
      <div style={{ display: 'flex', flexDirection: 'column', gap: 10 }}>
        <p style={{ margin: 0, fontSize: 13, color: MUTED }}>
          <button type="button" className="linkish" onClick={() => v.go('sources')}>Sources</button> /{' '}
          <button type="button" className="linkish" onClick={() => v.go('source', source)}>{source}</button> / Logs
        </p>
        <h2 style={{ margin: 0, fontFamily: 'Cousine, ui-monospace, Menlo, monospace', fontWeight: 400, fontSize: 30, letterSpacing: '0.02em' }}>Logs <span style={{ color: MUTED }}>{source}</span></h2>
        <p style={{ margin: 0, fontSize: 14, color: MUTED }}>{LOGS_NOTE}</p>
      </div>

      <div style={{ display: 'flex', flexWrap: 'wrap', gap: '10px 22px', alignItems: 'center' }}>
        {/* a run is found whatever its age: the window doesn't apply, so it isn't offered */}
        {f.run ? null : (
          <Group label="Window">
            {windows.map((w) => <button key={w.key} type="button" aria-pressed={f.window === w.key} onClick={() => set({ window: w.key })} style={toggle(f.window === w.key)}>{w.label}</button>)}
          </Group>
        )}
        <Group label="Command">
          {COMMANDS.map((c) => <button key={c.key} type="button" aria-pressed={f.command === c.key} onClick={() => set({ command: c.key })} style={toggle(f.command === c.key)}>{c.label}</button>)}
        </Group>
        <Group label="Show">
          {KINDS.map((k) => {
            const on = f.show.includes(k.key);
            const next: LogKind[] = on ? f.show.filter((x) => x !== k.key) : [...f.show, k.key];
            return <button key={k.key} type="button" aria-pressed={on} onClick={() => set({ show: next })} style={toggle(on)}>{k.label}</button>;
          })}
        </Group>
        <button type="button" aria-pressed={f.failedOnly} onClick={() => set({ failedOnly: !f.failedOnly })} style={toggle(f.failedOnly)}>Failed runs only</button>
        {f.table ? <Chip text={`Table ${f.table}`} onClear={() => set({ table: null })} /> : null}
        {f.run ? <Chip text={`Run ${shortId(f.run.id)}`} onClear={() => set({ run: null, window: LOG_DEFAULTS.window })} /> : null}
      </div>

      {body ?? (runs.length ? (
        <div style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
          {runs.map((r) => <RunBlock key={r.run_id} r={r} />)}
        </div>
      ) : <p style={{ margin: 0, color: MUTED }}>{emptyText(mine?.enabled ?? null, f)}</p>)}
      {/* a failed read past the first page keeps the way back to the newest lines */}
      {(!body && older) || (f.page > 0 && (!body || lines.error !== null)) ? (
        <div style={{ display: 'flex', flexWrap: 'wrap', gap: 8 }}>
          {!body && older ? <button type="button" onClick={() => set({ page: f.page + 1 })} style={toggle(false)}>{OLDER}</button> : null}
          {f.page > 0 ? <button type="button" onClick={() => set({ page: 0 })} style={toggle(false)}>{NEWEST}</button> : null}
        </div>
      ) : null}
    </>
  );
}

function Group({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div role="group" aria-label={label} style={{ display: 'flex', flexWrap: 'wrap', gap: 6, alignItems: 'center' }}>
      <span style={{ ...caps(11, 0.14), color: MUTED, marginRight: 4 }}>{label}</span>
      {children}
    </div>
  );
}

function Chip({ text, onClear }: { text: string; onClear: () => void }) {
  return (
    <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6, padding: '4px 6px 4px 12px', border: `2px solid ${INK}`, borderRadius: 999, fontFamily: MONO, fontSize: 12, background: CARD }}>
      {text}
      <button type="button" aria-label={`Clear ${text}`} onClick={onClear} style={{ border: 'none', background: 'none', padding: '0 4px', color: INK, fontSize: 14, lineHeight: 1 }}>×</button>
    </span>
  );
}

function RunBlock({ r }: { r: LogRun }) {
  const h = runParts(r);
  return (
    <Card label={`Run ${shortId(r.run_id)}`} style={{ padding: '14px 18px', display: 'flex', flexDirection: 'column', gap: 8 }}>
      <div style={{ display: 'flex', flexWrap: 'wrap', gap: '6px 12px', alignItems: 'center', fontSize: 14 }}>
        <strong style={{ fontWeight: 600 }}>{S(r.command)}</strong>
        <span>· {formatTs(r.run_at_s)}</span>
        {h.status ? <span>· {h.status}</span> : null}
        <span>· {h.lines}</span>
        <span>· <span title={S(r.flight_run_id ?? r.run_id)} style={{ fontFamily: MONO, fontSize: 12, userSelect: 'all' }}>{h.flight}</span></span>
        {r.redacted > 0 ? <span title={REDACTED} style={pill(STATUS.stale.bg)}>Redacted</span> : null}
      </div>
      {r.redacted > 0 ? <p style={{ margin: 0, fontSize: 13 }}>{REDACTED}</p> : null}
      {r.dropped > 0 ? <p style={{ margin: 0, fontSize: 13, color: MUTED }}>{dropped(r.dropped)}</p> : null}
      <div role="list" className="loglines">
        <div aria-hidden="true" className="lrow" style={{ padding: '2px 0 5px' }}>
          {LINE_HEADS.map((h, i) => <span key={h} style={{ gridArea: LOG_AREAS[i], ...caps(10, 0.1), color: MUTED }}>{h}</span>)}
        </div>
        {r.lines.map((l) => <Line key={l.seq} l={l} />)}
      </div>
    </Card>
  );
}

/** A snake_case name that may wrap after each underscore (not_/started), never mid-word
 * unless one part alone is wider than its column. <wbr> isn't copied with the text. */
function breakable(name: string): ReactNode {
  const parts = name.split('_');
  return parts.length < 2 ? name : parts.map((p, i) => (i < parts.length - 1 ? <Fragment key={i}>{p}_<wbr /></Fragment> : <Fragment key={i}>{p}</Fragment>));
}

function Line({ l }: { l: LogRow }) {
  const warn = l.kind === 'warning';
  return (
    <div role="listitem" className="lrow" style={{ padding: '5px 0', borderTop: `1px solid ${RULE}`, fontFamily: MONO, fontSize: 12 }}>
      <span style={{ gridArea: 'time' }}>{timeOf(l.ts_s)}</span>
      <span style={{ gridArea: 'kind', ...caps(10, 0.1), fontFamily: MONO, color: warn ? INK : MUTED, fontWeight: warn ? 700 : 400 }}>{S(l.kind)}</span>
      <span style={{ gridArea: 'step', overflowWrap: 'anywhere' }}>{breakable(S(l.node))}</span>
      <span style={{ gridArea: 'status', overflowWrap: 'anywhere' }}>{breakable(S(l.status))}</span>
      <span style={{ gridArea: 'table', overflowWrap: 'anywhere' }}>{S(l.table_name)}</span>
      <span style={{ gridArea: 'details', overflowWrap: 'anywhere' }}>
        {lineText(l)}
        {warn ? <span style={{ display: 'block', fontFamily: 'inherit', color: MUTED }}>{WARNING_DETAILS}</span> : null}
      </span>
    </div>
  );
}

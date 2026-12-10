// The agent guide panel and the cues (src/agent.ts): owner only, and only for a source
// with action Flights. Anyone else, or a read-only build, sees and issues nothing.
import { createContext, useContext, useState } from 'react';
import { AI_CHAT_NOTE, askAgent, guideRows, guideSql, LEFTOVER_SUMMARY, leftoverSql } from '../agent';
import { useActions, type ActionSpec } from '../action';
import { useRows } from '../kit';
import { caps, CARD, INK, MONO, MUTED, RULE } from '../theme';

/** The status database's name (src/index.tsx provides it from its share path). */
export const OpsDatabase = createContext('cdc_ops');

/** The collapsed "Agent guide" panel. Its query runs while the panel is on screen, open or
 * not, so the agent sees it with the rest of the Dive's queries. */
export function AgentGuide({ source, expanded = false }: { source: string; expanded?: boolean }) {
  const { readOnly, flights, flightsLoading } = useActions();
  const db = useContext(OpsDatabase);
  const mine = flights[source] ?? {};
  // not while the lookup runs: the injected ids it falls back on may be stale
  const show = readOnly === null && !flightsLoading && Object.values(mine).some(Boolean);
  const g = useRows(guideSql(guideRows(source, mine, db)), { enabled: show });
  if (!show) return null;
  return <GuidePanel id={source} summary={`${expanded ? `${source} · ` : ''}What the agent beside this Dive is told about acting on ${source}`} g={g} expanded={expanded} />;
}

/** The Overview's "Agent guide": only the row for removing a deleted source's leftover
 * Flights, so the agent still finds it once the source has left the Dive. Owner only. */
export function LeftoverGuide() {
  const { readOnly } = useActions();
  const db = useContext(OpsDatabase);
  const show = readOnly === null;
  const g = useRows(leftoverSql(db), { enabled: show });
  if (!show) return null;
  return <GuidePanel id="leftover" summary={LEFTOVER_SUMMARY} g={g} />;
}

export function GuidePanel({ id, summary, g, expanded = false }: { id: string; summary: string; g: ReturnType<typeof useRows>; expanded?: boolean }) {
  const [open, setOpen] = useState(expanded);
  return (
    <section aria-labelledby={`agent-h-${id}`} style={{ background: CARD, border: `2px solid ${INK}`, borderRadius: 14, overflow: 'hidden' }}>
      <h3 id={`agent-h-${id}`} style={{ margin: 0 }}>
        <button type="button" aria-expanded={open} aria-controls={`agent-body-${id}`} onClick={() => setOpen(!open)} style={{ width: '100%', display: 'flex', alignItems: 'center', gap: 12, padding: '16px 22px', background: CARD, border: 'none', color: INK, textAlign: 'left' }}>
          <svg width="16" height="16" viewBox="0 0 16 16" aria-hidden="true" style={{ transform: `rotate(${open ? 0 : -90}deg)` }}><path d="M4 6l4 4 4-4" fill="none" stroke={INK} strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" /></svg>
          <span style={{ ...caps(13, 0.14), fontWeight: 400 }}>Agent guide</span>
          <span style={{ fontSize: 13, color: MUTED }}>{summary}</span>
        </button>
      </h3>
      {open ? (
        <div id={`agent-body-${id}`} style={{ borderTop: `2px solid ${INK}`, padding: '16px 22px', display: 'flex', flexDirection: 'column' }}>
          {g.fallback ?? g.rows.map((r) => (
            <div key={String(r.n)} style={{ display: 'grid', gridTemplateColumns: '150px minmax(0, 1fr)', gap: 12, alignItems: 'baseline', padding: '8px 0', borderTop: Number(r.n) > 1 ? `1px solid ${RULE}` : undefined }}>
              <span style={{ fontSize: 12, color: MUTED }}>{String(r.name)}</span>
              <span style={{ fontSize: 13, fontFamily: r.kind === 'rule' || r.kind === 'advice' ? undefined : MONO, overflowWrap: 'anywhere' }}>{String(r.value)}</span>
            </div>
          ))}
        </div>
      ) : null}
    </section>
  );
}

/** The Overview's note under its heading, for every viewer. */
export function AiChatNote() {
  return <p style={{ margin: 0, fontSize: 14, color: MUTED }}>{AI_CHAT_NOTE}</p>;
}

/** One muted line under an action: the same request, asked of the agent. Hidden whenever
 * the action's button is (not the owner, no Flight, another run, a deleting source). */
export function AgentCue({ spec }: { spec: ActionSpec | null | undefined }) {
  const { readOnly, blocked } = useActions();
  if (readOnly !== null || !spec || blocked(spec)) return null;
  return <span style={{ fontSize: 12, color: MUTED }}>{askAgent(spec)}</span>;
}

/** A hold with no default fix: the cue asks the agent a question instead of naming an action
 * (a type change: which fix fits; lost columns: which were renamed or dropped). Shown when the
 * owner could act on the table (its table-action Flight is set up). */
export function QuestionCue({ source, text }: { source: string; text: string }) {
  const { readOnly, blocked } = useActions();
  if (readOnly !== null || blocked({ source, action: 'retry' })) return null;
  return <span style={{ fontSize: 12, color: MUTED }}>{text}</span>;
}

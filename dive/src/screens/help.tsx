// The Help tab: how actions work, operating through the agent (the rules for everyone; each
// source's full Agent guide for the owner), the runbook per table status and the source
// problems (src/runbook.ts). Approved copy; the guide is the same query as the Source page's.
import { RULES } from '../agent';
import { useActions } from '../action';
import { sourceIds } from '../flights';
import { Card, SectionTitle } from '../kit';
import { who } from '../model';
import { OWNER } from '../owner';
import { HOW_ACTIONS_WORK, NO_FLIGHTS, PACKAGES_HELP, RUNBOOK, SOURCE_PROBLEMS, THROUGH_THE_AGENT, guideOwnerOnly } from '../runbook';
import { MUTED, RULE } from '../theme';
import { AgentGuide } from './agent';

const PAD = { padding: '20px 22px', display: 'flex', flexDirection: 'column' as const, gap: 12 };
const ROW = (cols: string) => ({ display: 'grid', gridTemplateColumns: cols, gap: 12, alignItems: 'baseline', padding: '8px 0', borderTop: `1px solid ${RULE}` });

export function Help() {
  const { readOnly, flights, flightsLoading } = useActions();
  const sources = sourceIds(flights).filter((s) => Object.values(flights[s]).some(Boolean)).sort();
  return (
    <>
      <Card label="How actions work" style={PAD}>
        <SectionTitle>How actions work</SectionTitle>
        <p style={{ margin: 0 }}>{HOW_ACTIONS_WORK}</p>
      </Card>
      <Card label="Operating through the agent" style={PAD}>
        <SectionTitle>Operating through the agent</SectionTitle>
        <p style={{ margin: 0 }}>{THROUGH_THE_AGENT}</p>
        <ol style={{ margin: 0, paddingLeft: 20, display: 'flex', flexDirection: 'column', gap: 6 }}>
          {RULES.map((r) => <li key={r} style={{ fontSize: 14 }}>{r}</li>)}
        </ol>
      </Card>
      {readOnly === null
        ? flightsLoading ? null : sources.length ? sources.map((s) => <AgentGuide key={s} source={s} expanded />) : <p style={{ margin: 0, color: MUTED }}>{NO_FLIGHTS}</p>
        : <p style={{ margin: 0, color: MUTED }}>{guideOwnerOnly(OWNER ? who(OWNER) : 'the Flights’ owner')}</p>}
      <Card label="Runbook: table statuses" style={PAD}>
        <SectionTitle>Runbook: table statuses</SectionTitle>
        <div style={{ overflowX: 'auto' }}>
          <div style={{ minWidth: 760 }}>
            <div style={{ ...ROW('170px minmax(0, 1fr) 170px 220px'), borderTop: 'none', fontSize: 12, color: MUTED }}>
              <span>Status</span><span>What it means</span><span>First step</span><span>Other options</span>
            </div>
            {RUNBOOK.map((r) => (
              <div key={r.status} style={ROW('170px minmax(0, 1fr) 170px 220px')}>
                <strong style={{ fontWeight: 600 }}>{r.status}</strong>
                <span style={{ fontSize: 13 }}>{r.means}</span>
                <span style={{ fontSize: 13 }}>{r.first}</span>
                <span style={{ fontSize: 13, color: MUTED }}>{r.other || '—'}</span>
              </div>
            ))}
          </div>
        </div>
      </Card>
      <Card label="Packages" style={PAD}>
        <SectionTitle>Packages</SectionTitle>
        <p style={{ margin: 0 }}>{PACKAGES_HELP}</p>
      </Card>
      <Card label="Source problems" style={PAD}>
        <SectionTitle>Source problems</SectionTitle>
        {SOURCE_PROBLEMS.map((p) => (
          <div key={p.problem} style={ROW('260px minmax(0, 1fr)')}>
            <strong style={{ fontWeight: 600 }}>{p.problem}</strong>
            <span style={{ fontSize: 13 }}>{p.step}</span>
          </div>
        ))}
      </Card>
    </>
  );
}

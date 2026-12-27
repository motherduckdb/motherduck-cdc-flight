// The Setup view: an Overview card per open setup, and a per-source
// Setup page with the four stops, the last result, the owner's buttons and progress for every
// viewer. It reads only cdc_ops.setup (through the ops share) and the audit row of a run it
// started; never the owner-only setup store, which isn't shared.
import { useContext, useEffect, useRef, useState } from 'react';
import { useFlightRun, useRunFlight, useSQLQuery } from '@motherduck/react-sql-query';
import { ActionButton, AUDIT_POLL_MS, AUDIT_WAIT_MS, PREVIEW_TIMEOUT_MS, useActions, type ActionSpec } from '../action';
import { ACTIONS, MESSAGES, newRequestId, outcomeOf, type Outcome } from '../actions';
import { setupSql, SETUP_SUMMARY } from '../agent';
import { flightIn } from '../flights';
import { formatTs, rowsOf, S } from '../format';
import { Card, SectionTitle, useRows, useSetupStatus, useView, type Answer } from '../kit';
import { who } from '../model';
import * as Q from '../queries';
import { GuidePanel, OpsDatabase } from '../screens/agent';
import { auditNext } from '../panel';
import { caps, card, CARD, INK, MONO, MUTED, PAGE, pill, RULE, STATUS } from '../theme';
import { buttonsFor, nextStep, reachConfig, reachFact, setupRow, stopIndex, STOPS, type SetupRow } from './model';
import { ACTOR, checkWould, NEXT_ACTOR, NO_SETUP, OPEN_SETUP, OPEN_SOURCE, reachFailed, REACH_LABEL, REACH_RUNNING, REACH_TIMED_OUT, reachPassed, settingUp, STATE_LABEL, startWould, STOP_LABELS, checkValue } from './text';

/**
 * Every source's setup. An ops db from before the Setup Flight has no cdc_ops.setup: the
 * query fails, and that reads as no setup (`missing`), never an error on the Overview.
 */
export function useSetups(): { rows: SetupRow[]; answer: Answer; missing: boolean } {
  const answer = useSetupStatus();
  return { rows: answer.error !== null ? [] : answer.rows.map(setupRow), answer, missing: answer.error !== null };
}

/** The pill for a row's state. */
const statePill = (r: SetupRow) => (
  <span style={pill(r.state === 'failed' ? STATUS.needs_action.bg : r.state === 'ok' ? STATUS.ok.bg : r.state === 'running' ? STATUS.rebuilding.bg : STATUS.waiting.bg)}>
    {STATE_LABEL[r.state] ?? r.state}
  </span>
);

const stopLabel = (r: SetupRow) => {
  const i = stopIndex(r.stop);
  return i === null ? r.stop : i >= STOPS.length ? STATE_LABEL.ok : STOP_LABELS[STOPS[i]];
};

/** The Overview's cards: one per setup that's still shown (a failed one stays). */
export function SetupCards() {
  const { rows } = useSetups();
  const v = useView();
  const open = rows.filter((r) => r.shown);
  if (!open.length) return null;
  return (
    <>
      {open.map((r) => (
        <section key={r.source} aria-label={settingUp(r.source)} style={{ ...card, padding: '16px 20px', display: 'flex', flexDirection: 'column', gap: 8 }}>
          <div style={{ display: 'flex', flexWrap: 'wrap', gap: '10px 16px', alignItems: 'center', justifyContent: 'space-between' }}>
            <span style={{ display: 'inline-flex', flexWrap: 'wrap', gap: '8px 14px', alignItems: 'center' }}>
              <span style={{ ...caps(15, 0.1) }}>{settingUp(r.source)}</span>
              <span style={{ fontSize: 13, color: MUTED }}>{stopLabel(r)}</span>
              {statePill(r)}
            </span>
            <span style={{ display: 'inline-flex', gap: 8 }}>
              <button type="button" onClick={() => v.go('setup', r.source)} style={LINK_BUTTON}>{OPEN_SETUP}</button>
              {r.stop === 'done' && r.ingestSeen ? <button type="button" onClick={() => v.go('source', r.source)} style={LINK_BUTTON}>{OPEN_SOURCE}</button> : null}
            </span>
          </div>
          <p style={{ margin: 0, fontSize: 14 }}>{nextStep(r)}</p>
          {r.nextActor ? <p style={{ margin: 0, fontSize: 12, color: MUTED }}>{NEXT_ACTOR}: {ACTOR[r.nextActor] ?? r.nextActor}</p> : null}
        </section>
      ))}
      <SetupGuide />
    </>
  );
}

const LINK_BUTTON = { ...caps(12, 0.1), padding: '7px 14px', border: `2px solid ${INK}`, borderRadius: 999, background: CARD, color: INK } as const;

/** The setup guide (agent.ts setupRows): owner only, on the Setup page and on the Overview
 * while any setup is open. Its query runs while it's on screen, so the agent sees it. */
export function SetupGuide() {
  const { readOnly, flights, flightsLoading } = useActions();
  const db = useContext(OpsDatabase);
  const show = readOnly === null && !flightsLoading;
  const g = useRows(setupSql(db, flightIn(flights, null, 'setup')), { enabled: show });
  if (!show) return null;
  return <GuidePanel id="setup" summary={SETUP_SUMMARY} g={g} />;
}

/** The per-source Setup page. */
export function SetupPage() {
  const v = useView();
  const { rows, answer } = useSetups();
  const source = v.source ?? '';
  const r = rows.find((x) => x.source === source);
  if (answer.loading) return <>{answer.fallback}</>;
  if (!r) return (<><p style={{ margin: 0, color: MUTED }}>{NO_SETUP}</p><SetupGuide /></>);
  const at = stopIndex(r.stop);
  return (
    <>
      <Card label={settingUp(r.source)} style={{ padding: '20px 22px', display: 'flex', flexDirection: 'column', gap: 14 }}>
        <div style={{ display: 'flex', flexWrap: 'wrap', gap: '10px 16px', alignItems: 'center' }}>
          <h2 style={{ margin: 0, fontWeight: 400, ...caps(20, 0.08) }}>{settingUp(r.source)}</h2>
          {statePill(r)}
          {r.stop === 'done' ? <button type="button" onClick={() => v.go('source', r.source)} style={LINK_BUTTON}>{OPEN_SOURCE}</button> : null}
        </div>
        <ol aria-label="Steps" style={{ listStyle: 'none', margin: 0, padding: 0, display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(180px, 1fr))', gap: 8 }}>
          {STOPS.map((s, i) => {
            const state = at === null ? 'upcoming' : i < at ? 'past' : i === at ? (r.state === 'failed' ? 'failed' : 'current') : 'upcoming';
            return (
              <li key={s} aria-current={state === 'current' || state === 'failed' ? 'step' : undefined} style={{ ...caps(11, 0.1), padding: '8px 10px', borderRadius: 10, border: `2px solid ${state === 'upcoming' ? RULE : INK}`, background: state === 'failed' ? STATUS.needs_action.bg : state === 'current' ? INK : state === 'past' ? CARD : PAGE, color: state === 'current' ? CARD : INK }}>
                {STOP_LABELS[s]}
              </li>
            );
          })}
        </ol>
        <p style={{ margin: 0, fontSize: 15 }}>{nextStep(r)}</p>
        {r.nextActor ? <p style={{ margin: 0, fontSize: 13, color: MUTED }}>{NEXT_ACTOR}: {ACTOR[r.nextActor] ?? r.nextActor}</p> : null}
        <Facts r={r} />
        <Buttons r={r} />
      </Card>
      <SetupGuide />
    </>
  );
}

/** What the row records: reach's result, check's items, the last update. Non-identifying
 * values only (the public body never holds a host, database or user). */
function Facts({ r }: { r: SetupRow }) {
  const reach = reachFact(r);
  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 8, borderTop: `1px solid ${RULE}`, paddingTop: 12 }}>
      {reach ? <p style={{ margin: 0, fontSize: 13 }}>{reach}</p> : null}
      {r.checks?.length ? (
        <dl style={{ margin: 0, display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(200px, 1fr))', gap: '6px 18px' }}>
          {r.checks.map((c) => (
            <div key={c.id} style={{ display: 'flex', gap: 8, alignItems: 'baseline' }}>
              <dt style={{ fontFamily: MONO, fontSize: 12 }}>{c.id}</dt>
              <dd style={{ margin: 0, fontSize: 12, color: c.ok ? INK : '#B3261E' }}>{c.ok ? 'ok' : 'to fix'}{c.value ? ` · ${checkValue(c.id, c.value)}` : ''}</dd>
            </div>
          ))}
        </dl>
      ) : null}
      {r.atS ? <p style={{ margin: 0, fontSize: 12, color: MUTED }}>Updated {formatTs(r.atS)}{r.updatedBy ? ` by ${who(r.updatedBy)}` : ''}{r.release ? ` · release ${r.release}` : ''}</p> : null}
    </div>
  );
}

/** The owner's buttons at this stop (a viewer sees none: ActionButton and ReachButton hide). */
function Buttons({ r }: { r: SetupRow }) {
  const b = buttonsFor(r);
  if (!b.length) return null;
  const spec = (action: 'check' | 'start'): ActionSpec => ({
    source: r.source,
    action,
    // start's draft: blank, which is the source's latest
    inputs: { sourceId: r.source },
    target: r.source,
    verb: ACTIONS[action].label.toLowerCase(),
    would: action === 'check' ? checkWould(r.secretName) : startWould(r.source),
  });
  return (
    <div style={{ display: 'flex', flexWrap: 'wrap', gap: 12, alignItems: 'flex-start' }}>
      {b.includes('reach') ? <ReachButton source={r.source} caLabel={r.caLabel} /> : null}
      {b.includes('check') ? <ActionButton spec={spec('check')} label={ACTIONS.check.label} /> : null}
      {b.includes('start') ? <ActionButton spec={spec('start')} label={ACTIONS.start.label} /> : null}
    </div>
  );
}

/** reach's wait for its run to finish, like the panel's preview (PREVIEW_TIMEOUT_MS). */
export const REACH_TIMEOUT_MS = PREVIEW_TIMEOUT_MS;

/**
 * "Test the connection": reach is one run, with no preview. It runs the
 * Setup Flight once, waits for it, re-reads the share, and shows the run's audit row by its
 * request id (as the panel does), then every screen re-reads the setup row.
 */
export function ReachButton({ source, caLabel = null }: { source: string; caLabel?: string | null }) {
  const { readOnly, blocked, flights, holdBusy, afterRun } = useActions();
  const flightId = flightIn(flights, null, 'setup');
  const start = useRunFlight(flightId ?? '');
  const [run, setRun] = useState<{ runNumber: number; requestId: string } | null>(null);
  const [done, setDone] = useState<{ outcome: Outcome; at: number } | null>(null);
  const [attempt, setAttempt] = useState(0);
  const [text, setText] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const settled = useRef<string | null>(null);
  useFlightRun(flightId ?? '', run?.runNumber, {
    onFinished: (x: { status: string; exitCode: number | null; runNumber?: number }) => {
      if (!run || done || (x.runNumber !== undefined && x.runNumber !== run.runNumber)) return;
      setDone({ outcome: outcomeOf(x.status, x.exitCode) ?? 'failed', at: Date.now() });
    },
  });
  const pass = `/* reach ${run?.requestId ?? 'none'} read ${attempt} */`;
  const refresh = useSQLQuery(`REFRESH DATABASE "ops" ${pass}`, { enabled: done !== null });
  const audit = useSQLQuery(`${Q.auditRun(run?.requestId ?? Q.EXAMPLE_REQUEST)}\n${pass}`, { enabled: done !== null && (refresh.isSuccess || refresh.isError) });
  useEffect(() => {
    if (!run || !done || settled.current === run.requestId || !(audit.isSuccess || audit.isError)) return;
    const row = rowsOf(audit.data)[0];
    if (auditNext(!!row, Date.now() - done.at, false, AUDIT_WAIT_MS) === 'read_again') {
      const t = setTimeout(() => setAttempt((a) => a + 1), AUDIT_POLL_MS);
      return () => clearTimeout(t);
    }
    settled.current = run.requestId;
    const code = row?.code ? S(row.code) : null;
    setText(
      done.outcome === 'busy' ? MESSAGES.busy
      : code === 'reach_ok' ? reachPassed(source)
      : reachFailed(code, caLabel) ?? (row?.detail ? S(row.detail) : MESSAGES.noDetails)
    );
    holdBusy(false);
    afterRun();
  }, [run, done, audit.isSuccess, audit.isError, audit.data, attempt, source, caLabel, holdBusy, afterRun]);
  useEffect(() => () => holdBusy(false), [holdBusy]);
  // A run that never reports finished releases the page after REACH_TIMEOUT_MS (as the
  // panel's preview does); its audit wait (AUDIT_WAIT_MS) is bounded by auditNext.
  useEffect(() => {
    if (!run || done) return;
    const t = setTimeout(() => {
      settled.current = run.requestId;
      setText(REACH_TIMED_OUT);
      holdBusy(false);
    }, REACH_TIMEOUT_MS);
    return () => clearTimeout(t);
  }, [run, done, holdBusy]);

  if (readOnly) return null;
  // the Setup Flight's checks: owner, registered, nothing else running (as "Check the database")
  const running = run !== null && settled.current !== run.requestId;
  const why = running ? null : blocked({ source, action: 'check' });
  const go = async () => {
    setText(null);
    setError(null);
    setDone(null);
    setAttempt(0);
    const requestId = newRequestId();
    try {
      holdBusy(true);
      const data = await start.runAsync(reachConfig(source, requestId));
      setRun({ runNumber: data.runNumber, requestId });
    } catch (err) {
      holdBusy(false);
      setError(`Couldn't start the run: ${(err as Error)?.message ?? err}. Only the Flights' owner can run them.`);
    }
  };
  return (
    <span style={{ display: 'inline-flex', flexDirection: 'column', gap: 4, maxWidth: 520 }}>
      <button type="button" onClick={() => void go()} disabled={why !== null || running || start.isPending} title={why ?? undefined} style={{ ...LINK_BUTTON, background: why ? PAGE : CARD }}>{REACH_LABEL}</button>
      {why ? <span role="note" style={{ fontSize: 12, color: MUTED }}>{why}</span> : null}
      {running ? <span role="status" style={{ fontSize: 13 }}>{REACH_RUNNING}</span> : null}
      {text ? <span role="status" style={{ fontSize: 13 }}>{text}</span> : null}
      {error ? <span role="alert" style={{ fontSize: 13, color: '#B3261E' }}>{error}</span> : null}
    </span>
  );
}

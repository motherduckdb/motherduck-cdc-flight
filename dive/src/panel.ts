// The action panel's pure parts: the result box's words and the preview's observed facts
// (kept out of action.tsx so they test without a browser runtime).
import { ACTIONS, flightLiteral, needsNewPreview, SETUP_ACTIONS, TYPED_FIRST, type ActionInputs, type ActionName, type Phase, type ScheduleFlight } from './actions';
import { PAGE, STATUS } from './theme';
import { RESULT as SETUP_RESULT } from './setup/text';
import type { MapColumns } from './model';

/** A rebuild's state in words (action_flight.STATE_WORDS). */
const STATE_WORDS: Record<string, string> = { queued: 'queued', running: 'running', retry_wait: 'waiting to retry', cancelling: 'being cancelled', blocked: 'blocked' };

/** cancel-rebuilds' facts: how many in each state, and which tables; its scope and the preview's
 * newest ask are the real run's own business. */
function cancelFacts(observed: Record<string, unknown>): [string, string][] {
  const states = Object.entries((observed.states ?? {}) as Record<string, number>);
  const tables = (observed.tables ?? []) as string[];
  return [
    ...(states.length ? [['Rebuilds', states.sort().map(([s, n]) => `${n} ${STATE_WORDS[s] ?? s}`).join(', ')] as [string, string]] : []),
    ...(tables.length ? [['Tables', tables.join(', ')] as [string, string]] : []),
  ];
}

/** `observed` as label/value pairs: keys in words, LSN numbers as X/Y, nested values compact. */
export function observedFacts(observed: Record<string, unknown> | null, action?: ActionName): [string, string][] {
  if (!observed) return [];
  if (action === 'cancel-rebuilds') return cancelFacts(observed);
  // resync-all observes relation ids: the count says it (the preview's text names the tables)
  if (action === 'resync-all') return [['Tables it can resync', String(((observed.needs_resync ?? []) as unknown[]).length)]];
  return Object.entries(observed)
    .filter(([, v]) => v !== null && v !== undefined && v !== '')
    .map(([k, v]) => {
      const label = k.replace(/_/g, ' ').replace(/^./, (c) => c.toUpperCase());
      if (typeof v === 'number' && /lsn|checkpoint|anchor|_end$|_start$/.test(k) && Number.isInteger(v)) {
        const n = BigInt(v);
        return [label, `${(n >> 32n).toString(16).toUpperCase()}/${(n & 0xffffffffn).toString(16).toUpperCase()}`];
      }
      if (typeof v === 'boolean') return [label, v ? 'yes' : 'no'];
      if (typeof v === 'object') return [label, JSON.stringify(v)];
      return [label, String(v)];
    });
}

type ResultView = { title: string; text: string; next: string; bg: string; again: boolean };

/** delete-source's lists (`audit.result.drop` / `.dba`): what it drops itself, as
 * "kind name", and the statements it leaves for a DBA; null when the result has none. */
export function deleteLists(drops: unknown, dba: unknown): { drops: string[]; dba: string[] } | null {
  const parse = (v: unknown): unknown[] | null => {
    if (v == null || v === '') return null;
    try {
      const x = typeof v === 'string' ? JSON.parse(v) : v;
      return Array.isArray(x) ? x : null;
    } catch {
      return null;
    }
  };
  const d = parse(drops);
  const b = parse(dba);
  if (d === null && b === null) return null;
  return {
    drops: (d ?? []).map((x) => (x && typeof x === 'object' ? `${(x as { kind?: string }).kind ?? ''} ${(x as { name?: string }).name ?? ''}`.trim() : String(x))),
    dba: (b ?? []).map(String),
  };
}

/** The result box: the run's outcome in the design's words (Action.dc.html, "Result"). */
/**
 * The panel's words per action (the first copy round's themes, extended to every action). NAME is the action in title case ("Pause
 * Completed"); RUNNING the progressive title while it runs; DONE the past-tense restatement
 * of its Impact; STARTED what a run that started another Flight did; ALREADY a preview's
 * "nothing to do". The Flight's own text stays in Run details.
 */
export const NAME: Record<ActionName, string> = {
  pause: 'Pause', resume: 'Resume', retry: 'Retry', resync: 'Resync', 'start-from-log': 'Start From Log',
  'map-columns': 'Resolve Missing Columns', 'set-dropped-columns': 'Change Dropped-Columns Setting', 'set-deletes': 'Change Delete Handling', 'exclude-columns': 'Change Excluded Columns',
  'resync-all': 'Resync', 'cancel-rebuilds': 'Cancel Queued Rebuilds', 'compact-now': 'Compaction', add: 'Enable', remove: 'Remove', quarantine: 'Quarantine',
  'recover-slot': 'Recover Slot', 'skip-to-lsn': 'Skip To LSN', 'delete-source': 'Delete Source',
  check: 'Check the database', start: 'Plan and start',
};
export const nameOf = (spec: { action: ActionName; title?: string }) => (spec.title === 'Finish recovery' ? 'Finish Recovery' : NAME[spec.action]);
/** The action in the result box's title, in sentence case ("Pause completed"; user,
 * 2026-12-10). The panel's other lines keep NAME's title case ("Confirm Pause"). */
export const resultNameOf = (spec: { action: ActionName; title?: string }) => {
  const n = nameOf(spec);
  return n.charAt(0) + n.slice(1).replace(/\b[A-Z][a-z]/g, (w) => w.toLowerCase());
};

export const RUNNING: Record<ActionName, string> = {
  pause: 'Pausing table sync', resume: 'Resuming table sync', retry: 'Retrying table sync', resync: 'Resyncing table',
  'start-from-log': 'Starting table from the changelogs', 'map-columns': 'Resolving missing columns',
  'set-dropped-columns': 'Changing the dropped-columns setting', 'set-deletes': 'Changing delete handling', 'resync-all': 'Resyncing tables that need it', 'cancel-rebuilds': 'Cancelling queued rebuilds', 'compact-now': 'Compacting change log',
  'exclude-columns': 'Changing excluded columns',
  add: 'Enabling table', remove: 'Removing table', quarantine: 'Quarantining batch', 'recover-slot': 'Recovering slot',
  'skip-to-lsn': 'Skipping to LSN', 'delete-source': 'Deleting source',
  check: 'Checking the database', start: 'Starting the source',
};
export const runningTitle = (spec: { action: ActionName; title?: string }) => (spec.title === 'Finish recovery' ? 'Finishing recovery' : RUNNING[spec.action]);

const DONE: Partial<Record<ActionName, string>> = {
  pause: 'Updates to this table have been paused. Changelogs are still being ingested into MotherDuck, and will be applied to the replica table when you use the "Resume" action.',
  resume: 'Updates to this table have resumed. Changelogs ingested while it was paused are being applied to the replica table in order.',
  retry: 'The failed batch has been retried on the replica table.',
  remove: 'This table has been removed. Changelogs are no longer ingested for it; the replica table is kept as it is.',
  'cancel-rebuilds': 'Cancelled. A running rebuild stops within a chunk.',
  quarantine: 'The failed batch has been set aside, and newer changelogs are being applied to the replica table. The batch is a recorded gap until you use the "Resync" action.',
  'start-from-log': 'This table has restarted from the current position in the changelogs. Rows inserted before then aren’t in the replica table.',
  // approved (D): the mapping waits for a separate Retry; a setting applies to later drops
  'map-columns': 'Use the "Retry" action to apply the mapping.',
  'set-dropped-columns': 'Applies to columns dropped from now on; columns already dropped stay as they are.',
  'recover-slot': 'A new replication slot and epoch have begun. Every replica table needs a rebuild (the "Resync tables that need it" action on the Recovery panel; the "Resync" action in each insert-only table’s drawer).',
  'skip-to-lsn': 'The slot has moved forward and a new epoch has begun. Every replica table needs a resync (the "Resync tables that need it" action on the Recovery panel; the "Resync" action in each insert-only table’s drawer).',
  'delete-source': 'This source has been deleted. The replica databases and the change log are kept.',
};
/** delete-source's Flights (approved copy, user 2026-12-02/03). Each is named by its role,
 * in quotes, plus "Flight" (DEVELOPING.md); a command without a role is never named. */
const ROLES: Record<string, string> = {
  preflight: 'Preflight', ingest: 'Ingest', apply: 'Apply', backfill: 'Backfill', compact: 'Compact',
  'table-action': 'Table action', 'table-membership': 'Table membership', quarantine: 'Quarantine', epoch: 'Epoch', 'delete-source': 'Delete source',
};
export const flightRole = (command: string): string => (ROLES[command] ? `the "${ROLES[command]}" Flight` : 'another of this source’s Flights');
const upper = (s: string) => s.charAt(0).toUpperCase() + s.slice(1);
export const SCHEDULE_HEADING = { preview: 'It turns off the schedule of', real: 'Schedule turned off' };
export const SCHEDULE_NOTE = 'The source’s Flights stay deployed and refuse to act on this source. Delete them in MotherDuck when you no longer need their run history, or ask the agent beside this Dive.';
export const ALL_OFF = 'Its Flights no longer run on a schedule. To delete them, which also deletes their run history, ask the agent beside this Dive.';
export const NONE_RECORDED = 'No Flights were recorded for this source; turn off their schedules in MotherDuck.';
/** Statuses that leave nothing running on a schedule. */
const OFF = new Set(['unscheduled', 'was_unscheduled', 'skipped:self', 'skipped:missing']);
const SKIP_WHY: Record<string, string> = { 'skipped:renamed': 'its name changed', 'skipped:owner': 'it’s owned by someone else' };

/** result.flights or result.would_unschedule as a list; null when absent or unreadable. */
export function scheduleFlights(v: unknown): ScheduleFlight[] | null {
  if (v == null || v === '') return null;
  try {
    const x = typeof v === 'string' ? JSON.parse(v) : v;
    return Array.isArray(x) ? x.filter((f) => f && typeof f === 'object' && typeof f.command === 'string') : null;
  } catch {
    return null;
  }
}

/** The done text: the third sentence only when it's true (user, 2026-12-03). No list (a
 * Flight that predates it, or one that couldn't read the Flights: its next step says so):
 * nothing more. An empty list means none were recorded only on the deleting run (`done`); an
 * `already` re-run finds none because that run removed them. */
export function deleteDoneText(flights: ScheduleFlight[] | null | undefined, status = 'done'): string {
  const base = DONE['delete-source'] ?? '';
  if (flights == null) return base;
  if (!flights.length) return status === 'done' ? `${base} ${NONE_RECORDED}` : base;
  return flights.every((f) => OFF.has(String(f.status))) ? `${base} ${ALL_OFF}` : base;
}

/** One line per Flight whose schedule may still run: a failed one, or one left alone. */
export function scheduleLines(flights: ScheduleFlight[] | null | undefined): string[] {
  return (flights ?? []).flatMap((f) => {
    const status = String(f.status ?? '');
    if (status.startsWith('failed:')) return [`Turn off the schedule of ${flightRole(f.command)} in MotherDuck.`];
    const why = SKIP_WHY[status];
    return why ? [`${upper(flightRole(f.command))} wasn’t changed: ${why}. Turn off its schedule in MotherDuck if it still runs.`] : [];
  });
}

/** The Flight's own next steps about schedules, which the lines above replace in the panel. */
export const SCHEDULE_STEP = /^(turn off the schedule of |no Flights were recorded for this source)|^\S+ wasn't changed \(/;

/** The Flight's next steps the panel shows: without the schedule ones when it renders its own
 * lines for them (a list); with no list, every step stays ("…couldn't be read…" included). */
export const withoutScheduleSteps = (steps: string[] | undefined, flights: ScheduleFlight[] | null | undefined): string[] | undefined =>
  flights != null ? steps?.filter((x) => !SCHEDULE_STEP.test(x)) : steps;

export const doneText = (action: ActionName, title?: string): string =>
  title === 'Finish recovery' ? 'The leftover slot has been dropped.' : DONE[action] ?? `${NAME[action]} completed.`;

const STARTED: Partial<Record<ActionName, string>> = {
  resync: 'The replica table is being rebuilt from a fresh snapshot',
  add: 'The replica table is being built from a fresh snapshot',
  'compact-now': 'The change log is being compacted',
};
export const startedText = (action: ActionName, triggered: string, insertOnly = false) =>
  `${action === 'resync' && insertOnly ? 'The replica table is being replaced with an exact snapshot of the source table' : STARTED[action] ?? `${NAME[action]} started`} (${triggered}).`;

const ALREADY: Record<ActionName, string> = {
  pause: 'This table is already paused.', resume: 'This table is already updating.', retry: 'This table is no longer blocked.',
  resync: 'This table is already being rebuilt.', 'start-from-log': 'This table already reads from the changelogs.',
  'map-columns': 'This mapping is already recorded. Use the "Retry" action to apply it.',
  'set-dropped-columns': 'This table already uses that setting.',
  // shown only without the Flight's own text (VERBATIM)
  'exclude-columns': 'Nothing to do.', 'set-deletes': 'Nothing to do.',
  'resync-all': 'No table needs a resync.', 'cancel-rebuilds': 'No table rebuild is queued.', 'compact-now': 'The change log is already compacted.', add: 'This table is already enabled.',
  remove: 'This table is already removed.', quarantine: 'This batch is already set aside.',
  'recover-slot': 'This source already has a working slot.', 'skip-to-lsn': 'This source is already past that position.',
  'delete-source': 'This source is already deleted.',
  check: 'Nothing to do.', start: 'Nothing to do.',
};

/** A Flight refusal in plain words (its raw text stays in Run details). */
export function plainReason(detail: string | null | undefined): string {
  const d = detail ?? '';
  const known: [RegExp, string | ((m: RegExpExecArray) => string)][] = [
    [/is paused: resume it|it is paused: resume it/, 'This table is paused. Use the "Resume" action first.'],
    // "state changed" has several forms: epoch, blocked unit, blocked
    // commit, and a table state; the most specific first
    [/state changed: expected epoch \d+, found (\d+)/, (m) => `This source moved to epoch ${m[1]} since the preview.`],
    [/state changed: expected blocked commit \S+, found none/, 'This table is no longer blocked.'],
    [/state changed: (expected blocked (unit|commit)|the blocked (unit|commit) is)/, 'The failed batch changed since the preview.'],
    [/state changed: expected [a-z_]+, found ([a-z_]+)$/, (m) => `This table’s state changed (it is now ${m[1].replace(/_/g, ' ')}).`],
    [/the table's state changed since it was read/, 'This table’s state changed since the preview.'],
    // waiting: a reader on the slot, which no Dive action ends
    [/an ingest reader is still attached to (\S+?);/, (m) => `A sync reader is still attached to slot ${m[1]}. Run it again once the reader stops.`],
    [/replication slot is active; retry when its reader has stopped/, 'The replication slot still has an active reader. Run it again once the reader stops.'],
    [/(\S+) is in use; run delete-source again/, (m) => `${m[1]} is still in use on Postgres. Run it again to finish.`],
    [/ingest holds the lease/, 'A sync run is in progress. Try again in a minute.'],
    [/a backfill is already running for this table/, 'A rebuild is already running for this table.'],
    [/the source table is held \(([^)]+)\)/, (m) => `The source table is held (${m[1].replace(/_/g, ' ')}).`],
    [/already has an active backfill/, 'A rebuild is already running for this table.'],
    [/still kept aside/, 'An older kept-aside table still exists. Drop it first.'],
    [/start-from-log is for insert-only/, 'The "Start from log" action is only for insert-only tables.'],
    [/over the append snapshot limit/, 'This table is too large for a snapshot. Use the "Start from log" action, or raise the limit.'],
    [/no free replication slot or walsender/, 'The source has no free replication slot. Try again later.'],
    [/ingest has not yet passed the source key change/, 'The next sync hasn’t run yet. Try again after it.'],
    [/no table needs a resync/, 'No table needs a resync.'],
  ];
  for (const [re, text] of known) {
    const m = re.exec(d);
    if (m) return typeof text === 'string' ? text : text(m);
  }
  const t = d.replace(/^[^\s:]+\.[^\s:]+: /, '').replace(/\bmirror table\b/g, 'replica table').replace(/\bmirror\b/g, 'replica table').replace(/\.$/, '');
  return t ? `${t.charAt(0).toUpperCase()}${t.slice(1)}.` : '';
}

export function resultView(
  phase: Extract<Phase, { kind: 'finished' }>,
  spec: { action: ActionName; verb: string; title?: string; inputs?: { table?: string } },
): ResultView {
  const r = phase.result;
  const name = resultNameOf(spec);
  const where = spec.inputs?.table ? 'table' : 'source';
  const verbatim = VERBATIM.includes(spec.action);
  const reason = r?.detail ? `Reason: ${verbatim ? r.detail : plainReason(r.detail)}` : '';
  const remaining = r?.remaining ? `${r.remaining} more table${r.remaining === 1 ? '' : 's'} wait for a rebuild.` : '';
  const blocked = { title: 'Blocked by another operation', text: `Conflicting action running on this ${where}. Please try again in a minute.`, next: '', bg: STATUS.stale.bg };
  if (phase.outcome === 'busy') return { ...blocked, again: true };
  if (phase.outcome === 'cancelled') return { title: 'Cancelled', text: 'The run was cancelled.', next: '', bg: PAGE, again: true };
  // waiting: the epoch and delete Flights, often a reader on the slot: keep the reason
  if (phase.outcome === 'waiting') return { ...blocked, text: reason || blocked.text, again: !phase.previewId };
  if (r?.status === 'drain_required')
    return { title: 'Blocked by another operation', text: 'An open batch of changelogs must finish first. Please try again after the next sync.', next: '', bg: STATUS.stale.bg, again: true };
  // A refusal with no audit row: the Flight rejected its inputs before acting; it writes a
  // row only once they parse, so which input and why is only in its run log (Run details).
  if (phase.outcome === 'refused' && !r)
    return { title: 'Action rejected', text: 'Flight inputs were rejected. The run’s log says which one and why (the run is in Run details).', next: '', bg: STATUS.needs_action.bg, again: true };
  if (phase.step === 'preview') {
    if (phase.outcome === 'refused') return { title: 'Action rejected', text: reason || 'The preview was refused.', next: '', bg: STATUS.needs_action.bg, again: true };
    if (phase.outcome === 'failed') return { title: 'Preview failed', text: reason || phase.message, next: '', bg: STATUS.needs_action.bg, again: true };
    if (r?.status === 'already') return { title: 'Preview Actions', text: verbatim && r.detail ? r.detail : ALREADY[spec.action], next: '', bg: PAGE, again: false };
    return { title: 'No preview available', text: 'The preview ran but its result didn’t reach this page. Preview again; if this keeps happening, check Run details.', next: '', bg: STATUS.stale.bg, again: true };
  }
  if (phase.outcome === 'refused')
    return needsNewPreview(phase)
      ? { title: 'Action rejected', text: `${where === 'table' ? 'Table' : 'Source'} state changed since preview. Preview the action again to continue.`, next: '', bg: STATUS.needs_action.bg, again: true }
      : { title: 'Action rejected', text: reason, next: '', bg: STATUS.needs_action.bg, again: true };
  if (phase.outcome === 'failed') return { title: 'Failed', text: r?.detail ? reason : phase.message, next: `Check the ${where}’s status before trying again.`, bg: STATUS.needs_action.bg, again: true };
  if (!r) return { title: 'Result unknown', text: 'Check status again in a few minutes.', next: '', bg: STATUS.stale.bg, again: true };
  if (r.status === 'already') {
    // Completed only when it is: Finish recovery always reports
    // `already`, and a leftover or kept slot means it is not done
    const steps = r.nextSteps ?? [];
    const leftover = steps.map((x) => /the previous slot (\S+) still exists and retains WAL/.exec(x)?.[1]).find(Boolean);
    const pending = steps.map((x) => /slot (\S+) was kept: run/.exec(x)?.[1]).find(Boolean);
    if (leftover) return { title: 'Old slot still in use', text: `The previous replication slot ${leftover} still has a reader and keeps retaining WAL. Use the "Finish recovery" action again once the reader stops.`, next: '', bg: STATUS.stale.bg, again: false };
    if (pending) return { title: 'Recovery not finished', text: `Slot ${pending} was kept. Use the "${spec.title ?? ACTIONS[spec.action].label}" action again to finish.`, next: '', bg: STATUS.stale.bg, again: false };
    if (spec.action === 'delete-source' && r.flights != null)
      return { title: `${name} completed`, text: deleteDoneText(r.flights, 'already'), next: scheduleLines(r.flights).join(' '), bg: PAGE, again: false };
    return { title: `${name} completed`, text: verbatim ? r.detail ?? '' : '', next: '', bg: PAGE, again: false };
  }
  // the Setup Flight's actions: the Dive's line for the result's code
  if (SETUP_ACTIONS.includes(spec.action) && r.code && SETUP_RESULT[r.code])
    return { title: `${name} completed`, text: SETUP_RESULT[r.code], next: '', bg: r.code.endsWith('_ok') ? STATUS.ok.bg : STATUS.stale.bg, again: false };
  if (verbatim && r.detail) return { title: `${name} ${r.triggered ? 'started' : 'completed'}`, text: r.detail, next: remaining, bg: r.triggered ? STATUS.rebuilding.bg : STATUS.ok.bg, again: false };
  if (r.triggered) return { title: `${name} started`, text: startedText(spec.action, r.triggered, /exact snapshot|kept aside/.test(r.detail ?? '')), next: remaining, bg: STATUS.rebuilding.bg, again: false };
  if (spec.action === 'delete-source')
    return { title: `${name} completed`, text: deleteDoneText(r.flights), next: scheduleLines(r.flights).join(' '), bg: STATUS.ok.bg, again: false };
  return { title: `${name} completed`, text: doneText(spec.action, spec.title), next: '', bg: STATUS.ok.bg, again: false };
}

/**
 * The panel's step (0 Preview, 1 Confirm, 2 Run, 3 Result). A finished preview stays on
 * Preview, showing what it would do, until the viewer continues to Confirm; Back returns
 * to it (user report, 2026-11-11: it used to jump straight to Confirm).
 */
export function panelStep(kind: string, confirming: boolean, finishedStep?: 'preview' | 'run'): 0 | 1 | 2 | 3 {
  if (kind === 'ready') return confirming ? 1 : 0;
  if (kind === 'continue') return 1;
  if (kind === 'running') return 2;
  if (kind === 'finished' && finishedStep === 'run') return 3;
  return 0;
}

/**
 * After a run finishes: settle on its audit row, or read again while the share may still
 * be catching up (about a minute), until `waitMs` or the viewer stops waiting. Only then
 * does a missing row read as "result not recorded" (or, for a refusal, rejected inputs).
 */
export function auditNext(hasRow: boolean, elapsedMs: number, gaveUp: boolean, waitMs: number): 'settle' | 'read_again' {
  return hasRow || gaveUp || elapsedMs >= waitMs ? 'settle' : 'read_again';
}

/** A dry run counts as timed out only while it hasn't finished: once it has, the panel is
 * waiting for its audit row (auditNext), which has its own limit. */
export function previewTimedOut(kind: string, launchedAt: number | null, finished: boolean, now: number, limitMs: number): boolean {
  return (kind === 'previewing' || kind === 'awaiting_row') && launchedAt !== null && !finished && now - launchedAt > limitMs;
}

/**
 * The preview's second line: only a fact the plain "What it would do", its cost line and
 * the observed facts don't already give, in the Dive's words (replica, never mirror), read
 * from the Flight's detail where needed; null otherwise (user, 2026-11-12). The Flight's
 * raw text stays in Run details.
 * - quarantine: how many commits the batch holds (an insert-only table: its inserts are
 *   missing until a resync);
 * - a forced remove: what undoes it;
 * - recover slot: from which position changes are lost;
 * - an insert-only resync under ignore_deletes: purged rows survive only in the kept table.
 * Start from log, skip to LSN and delete source say all of theirs in the first line, the
 * cost, the observed facts or the drop lists.
 */
export function consequence(action: string, inputs: { force?: boolean }, detail: string | null | undefined): string | null {
  const d = detail ?? '';
  switch (action) {
    case 'quarantine': {
      const m = /\((\d+) commits?\) in \S+ (are not in the mirror|may diverge)/.exec(d);
      if (!m) return null;
      const n = Number(m[1]);
      const commits = `${n} commit${n === 1 ? '' : 's'}`;
      return m[2].startsWith('are not')
        ? `That batch holds ${commits}; its inserts won’t be in the replica until you use the "Resync" action.`
        : `That batch holds ${commits}.`;
    }
    case 'add': {
      // the Flight's sentence for columns excluded from the start, as it wrote it
      const m = ENABLE_EXCLUSION.exec(d);
      return m ? `${m[0].charAt(0).toUpperCase()}${m[0].slice(1)}.` : null;
    }
    case 'remove':
      return inputs.force ? 'Only the "Enable" action and a full backfill undo this. The replica table is kept as it is.' : null;
    case 'recover-slot': {
      const m = /WAL after (\S+) that the old slot lost/.exec(d);
      return m ? `Changelogs after ${m[1]} that the old slot lost are never ingested into MotherDuck.` : null;
    }
    case 'resync': {
      if (!/DELETEs are skipped/.test(d)) return null;
      const kept = /kept aside as ([^\s.;,]+)/.exec(d)?.[1];
      return `Rows the source deleted drop out of the replica table; they survive only in the kept-aside table${kept ? ` ${kept}` : ''}.`;
    }
    default:
      return null;
  }
}

/** The "Enable" preview's sentence for columns excluded from the start (exclusion.enable_text),
 * up to membership.add_table's ", then start its backfill", whichever form the Flight's
 * release writes. Coupled to both texts: tests/test_dive_queries.py checks it against them
 * (the snapshot carries its source). */
export const ENABLE_EXCLUSION = /columns? '.*? excluded from the start.*?(?=, then start its backfill|$)/;

/** The note an expired preview shows where its buttons are (user, 2026-11-12). */
export const EXPIRED_NOTE = 'Preview expired, re-run preview to continue.';

/**
 * The buttons of a finished preview (Cancel aside). No countdown is shown; once the preview
 * is older than PREVIEW_OFFER_MS, Continue to confirm and Run give way to Re-run Preview (a
 * fresh dry run with a new request id), so a stale preview can never be run.
 */
export function readyButtons(confirming: boolean, expired: boolean): ('back' | 'continue' | 'run' | 'rerun')[] {
  if (!confirming) return expired ? ['rerun'] : ['continue'];
  return expired ? ['back', 'rerun'] : ['back', 'run'];
}

/**
 * What a panel sends and whether it may preview yet, from its spec and the viewer's typing:
 * one place for both the panel's buttons (PanelView) and what preview() sends (ActionPanel).
 * Typed-first actions send their exact confirmation on every run.
 */
export function panelInputs(
  spec: { action: ActionName; inputs: ActionInputs; source: string; columns?: MapColumns; field?: TextField },
  typed: string,
  toLsn: string,
  choices: Record<string, ColumnChoice> = {},
  text = spec.field?.value ?? '',
) {
  const typedFirst = TYPED_FIRST.includes(spec.action);
  // A text field the owner fills before the preview (column exclusion); the Flight checks it
  if (spec.field) return { typedFirst, formFirst: true, inputs: { ...spec.inputs, [spec.field.input]: text.trim() }, literal: null, literalOk: true };
  // Resolve missing columns: the owner fills its form before the preview
  if (spec.action === 'map-columns' && spec.columns) {
    const m = mapInputs(spec.columns, choices);
    return { typedFirst, formFirst: true, inputs: { ...spec.inputs, ...m.inputs }, literal: null, literalOk: m.ok };
  }
  const inputs: ActionInputs = typedFirst
    ? { ...spec.inputs, toLsn: spec.action === 'skip-to-lsn' ? toLsn : spec.inputs.toLsn, confirm: spec.inputs.confirm ?? typed }
    : spec.inputs;
  const literal = typedFirst ? spec.inputs.confirm ?? flightLiteral(spec.action, { ...inputs, confirm: undefined }, spec.source) : null;
  const literalOk = !typedFirst || (literal !== null && (spec.inputs.confirm !== undefined || typed === literal));
  return { typedFirst, formFirst: false, inputs, literal, literalOk };
}

/** A panel's text field, filled before the preview: its input, its words and its first value. */
export type TextField = { input: 'excludedColumns' | 'exclude'; label: string; help: string; value: string };

// Column exclusion (USER-APPROVED 2026-12-01) ---------------------------------------------
/** The "Change excluded columns" form's field; prefilled with the table's list. */
export const EXCLUDE_FIELD = { label: 'Columns to exclude', help: 'Comma-separated column names. Leave blank to exclude none. Key columns can’t be excluded.' };
/** The "Enable" form's optional field. */
export const ENABLE_EXCLUDE_FIELD = { label: 'Columns to exclude (optional)', help: 'Excluded from the start, so their values are never captured.' };
/** The preview button of a form with a text field. */
export const FIELD_PREVIEW = 'Preview';
/** Actions whose preview, refusal and result show the Flight's own text, unchanged. */
export const VERBATIM: ActionName[] = ['exclude-columns', 'set-deletes', 'resync-all'];

/** One missing column's answer in the Resolve missing columns form. */
export type ColumnChoice = { kind: 'rename'; to: string } | { kind: 'drop'; mode: 'retire' | 'remove' };

/** The form's starting answers: every missing column dropped, per the table's setting. */
export const defaultChoices = (c: MapColumns): Record<string, ColumnChoice> =>
  Object.fromEntries(c.missing.map((m) => [m.name, { kind: 'drop', mode: c.defaultDrop } as ColumnChoice]));

/** The new columns a missing one can be renamed to: the same mirror type (the dry run checks
 * the source types and refuses a rename that would change values). */
export const renameTargets = (c: MapColumns, name: string) => {
  const from = c.missing.find((m) => m.name === name);
  return from ? c.added.filter((a) => a.type === from.type && sendable(a.name)) : [];
};

/** Whether the Flight's inputs can carry a column name: CDC_RENAMES and CDC_DROPS take no comma,
 * colon or edge space (action_base), so such a column can't be resolved from the form. */
export const sendable = (name: string): boolean => !/[,:]/.test(name) && name.trim() === name && name !== '';

/** The map-columns inputs for the form's answers: CDC_RENAMES "old:new,…" and CDC_DROPS
 * "name:mode,…", each drop with its own mode (blank CDC_DROP_MODE); ok when every missing
 * column is answered and each new column is a rename target at most once. */
export function mapInputs(c: MapColumns, choices: Record<string, ColumnChoice>): { inputs: ActionInputs; ok: boolean } {
  const answers = c.missing.map((m) => [m.name, choices[m.name] ?? { kind: 'drop', mode: c.defaultDrop }] as const);
  const renames = answers.flatMap(([n, a]) => (a.kind === 'rename' ? [[n, a.to] as const] : []));
  const drops = answers.flatMap(([n, a]) => (a.kind === 'drop' ? [`${n}:${a.mode}`] : []));
  const targets = renames.map(([, to]) => to);
  const ok = c.missing.every((m) => sendable(m.name))
    && renames.every(([n, to]) => to !== '' && renameTargets(c, n).some((t) => t.name === to)) && new Set(targets).size === targets.length;
  return {
    inputs: {
      ...(renames.length ? { renames: renames.map(([n, to]) => `${n}:${to}`).join(',') } : {}),
      ...(drops.length ? { drops: drops.join(',') } : {}),
    },
    ok,
  };
}

/** A run is in flight (the panel can't close, other actions wait). */
export const panelRunning = (kind: Phase['kind'], startPending: boolean) =>
  kind === 'previewing' || kind === 'awaiting_row' || kind === 'running' || startPending;

const LIFECYCLE_TEXT: Record<string, string> = {
  'source deleting': 'Not available while the source is being deleted.',
  'source deleted': 'Not available: the source is deleted.',
  'source deleting or deleted': 'Not available: the source is being deleted or is deleted.',
};
/** The visible line under a disabled action button (user, 2026-11-12): blocked()'s reason,
 * a source lifecycle fragment written as a sentence. */
export const disabledReason = (why: string): string => LIFECYCLE_TEXT[why] ?? why;

/** A text's parts for rendering (DEVELOPING.md "Docs rules"): `name` is code style, and an
 * action named as its exact label in double quotes plus "action" (“Retry” action, "Retry"
 * action) is an action chip. Plain text otherwise. */
export type TextPart = { kind: 'text' | 'code' | 'action'; text: string };
export function textParts(text: string): TextPart[] {
  const parts: TextPart[] = [];
  const re = /`([^`]+)`|["“]([^"”]+)["”] action\b/g;
  let at = 0;
  for (let m = re.exec(text); m; m = re.exec(text)) {
    if (m.index > at) parts.push({ kind: 'text', text: text.slice(at, m.index) });
    parts.push(m[1] !== undefined ? { kind: 'code', text: m[1] } : { kind: 'action', text: m[2] });
    at = m.index + m[0].length;
  }
  if (at < text.length) parts.push({ kind: 'text', text: text.slice(at) });
  return parts;
}

/** Why the form can't resolve a column (proposed, pending the user's OK). */
export const unsendableText = (name: string): string =>
  `Column \`${name}\` can’t be resolved here: its name has a comma or a colon, or starts or ends with a space. Use the "Resync" action.`;

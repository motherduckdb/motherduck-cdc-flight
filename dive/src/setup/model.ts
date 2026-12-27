// The Setup view's pure core: a cdc_ops.setup row as the screens
// read it, its place on the four stops, the next step's text, a failed start's text,
// the plan lines by kind, and reach's one-run config. No React, so it tests without a runtime.
import { QUEUE_REASON_UNKNOWN, QUEUE_REASONS } from '../queries';
import { FLIGHT_KEYS, REQUEST_ID } from '../actions.ts';
import { DONE_ITEMS, FAILED_STEP, NEXT, PLAN_KIND, REACH_FAILED, backfillProgress, backfillBlocked, backfillUnconfirmed, failedText, reachFailed, reachPassed, slotPossible, slotPossibleReplica, WAITING, waitingText } from './text.ts';

export type Check = { id: string; ok: boolean; value: string | null };
export type Progress = { flights: boolean; slot: boolean; ingestOn: boolean; backfills: string[] };

export type SetupRow = {
  source: string;
  stop: string;
  state: string;
  code: string | null;
  atS: number | null;
  updatedBy: string | null;
  nextActor: string | null;
  nextCli: string | null;
  secretName: string | null;
  secretPresent: boolean | null;
  reach: { tcp: boolean | null; tls: boolean | null; nameMatch: boolean | null } | null;
  checks: Check[] | null;
  failingItems: string[];
  release: string | null;
  progress: Progress | null;
  /** preflight registered the source: "Delete source" can act on it */
  registered: boolean;
  /** the provider's CA ("Amazon RDS", "Supabase"), from the draft */
  caLabel: string | null;
  /** A read replica's setup (body.mode): picks its texts, never its actions. */
  replica: boolean;
  /** done: start's backfills that haven't started, by status's lane rule (the query derives it) */
  unconfirmed: string[];
  /** done, a queued start: its tables whose first copy is blocked, and each one's reason code */
  blocked: string[];
  blockedCodes: string[];
  ingestSeen: boolean;
  /** done: how many of start's backfill tables are copied, of how many (null before done) */
  backfilled: number | null;
  backfills: number | null;
  /** done: one of start's tables not yet copied still has a backfill running or to come */
  backfilling: boolean;
  /** on the Overview and its page: until done with ingest reported (the query decides) */
  shown: boolean;
};

const str = (v: unknown): string | null => (v == null || v === '' ? null : String(v));
const bool = (v: unknown): boolean | null => (v == null ? null : Boolean(v));
const json = (v: unknown): unknown => {
  if (v == null || v === '') return null;
  try {
    return typeof v === 'string' ? JSON.parse(v) : v;
  } catch {
    return null;
  }
};
const list = (v: unknown): string[] => (Array.isArray(v) ? v.map(String) : typeof v === 'string' ? (json(v) as string[] | null)?.map(String) ?? [] : []);

/** One setupStatus row (src/queries.ts) as the screens use it. */
export function setupRow(r: Record<string, unknown>): SetupRow {
  const checks = json(r.checks);
  const progress = json(r.progress) as Record<string, unknown> | null;
  const reach = [r.reach_tcp, r.reach_tls, r.reach_name_match].some((x) => x != null)
    ? { tcp: bool(r.reach_tcp), tls: bool(r.reach_tls), nameMatch: bool(r.reach_name_match) }
    : null;
  return {
    source: String(r.source_id),
    stop: str(r.stop) ?? '',
    state: str(r.state) ?? '',
    code: str(r.code),
    atS: r.at_s == null ? null : Number(r.at_s),
    updatedBy: str(r.updated_by),
    nextActor: str(r.next_actor),
    nextCli: str(r.next_cli),
    secretName: str(r.secret_name),
    secretPresent: bool(r.secret_present),
    reach,
    checks: Array.isArray(checks)
      ? checks.filter((c) => c && typeof c === 'object').map((c) => ({ id: String(c.id), ok: Boolean(c.ok), value: str(c.value) }))
      : null,
    failingItems: list(r.failing_items),
    release: str(r.release),
    progress: progress && typeof progress === 'object'
      ? { flights: Boolean(progress.flights), slot: Boolean(progress.slot), ingestOn: Boolean(progress.ingest_on), backfills: list(progress.backfills) }
      : null,
    registered: Boolean(r.registered),
    caLabel: str(r.ca_label),
    replica: r.mode === 'replica',
    unconfirmed: list(r.unconfirmed),
    blocked: list(r.blocked),
    blockedCodes: list(r.blocked_codes),
    ingestSeen: Boolean(r.ingest_seen),
    backfilled: r.backfilled == null ? null : Number(r.backfilled),
    backfills: r.backfills == null ? null : Number(r.backfills),
    backfilling: Boolean(r.backfilling),
    shown: r.shown == null ? true : Boolean(r.shown),
  };
}

/** The four stops in order; a row's stop as an index into them (4: done). A failed start is
 * at C. An unknown stop is null. */
export const STOPS = ['s0', 'a', 'b', 'c'] as const;
export function stopIndex(stop: string): number | null {
  switch (stop) {
    case 's0_answers': return 0;
    case 'a_server': return 1;
    case 'b_database': return 2;
    case 'c_approval':
    case 'c_running':
    case 'failed': return 3;
    case 'done': return 4;
    default: return null;
  }
}

/** Which of the Dive's buttons the owner gets at this row (the Flight decides; this only
 * avoids offering one that would surely be refused). */
export function buttonsFor(r: SetupRow): ('reach' | 'check' | 'start')[] {
  switch (r.stop) {
    case 'a_server': return ['reach'];
    case 'b_database': return r.secretPresent ? ['reach', 'check'] : ['reach'];
    case 'c_approval': return ['check', 'start'];
    case 'failed': return ['start'];
    default: return [];
  }
}

const fill = (text: string, r: SetupRow) =>
  text.replace('{source}', r.source).replace('{secret}', r.secretName ?? 'for this source').replace('{items}', r.failingItems.length ? r.failingItems.join(', ') : 'see the checks below');

/** The failed-start text's "Already done" list, from start's progress. */
export function doneList(p: Progress | null, source = '', registered = true, replica = false): string {
  if (!p) return '';
  const items = [
    ...(p.flights ? [DONE_ITEMS.flights] : []),
    // only a registered source proves preflight created the slot
    ...(p.slot ? [registered ? DONE_ITEMS.slot : (replica ? slotPossibleReplica : slotPossible)(source)] : []),
    ...(p.ingestOn ? [DONE_ITEMS.ingest] : []),
    ...(p.backfills.length ? [DONE_ITEMS.backfills(p.backfills.join(', '))] : []),
  ];
  return items.length <= 1 ? items.join('') : `${items.slice(0, -1).join(', ')} and ${items[items.length - 1]}`;
}

/** The WAL warning shows exactly when the slot exists and the ingest Flight is off. */
export const walWarning = (p: Progress | null): boolean => !!p && p.slot && !p.ingestOn;

/** The next step's text for a row (the Dive's, from its stop, state and code). */
export function nextStep(r: SetupRow): string {
  if (r.stop === 'failed' || (r.state === 'failed' && r.code?.startsWith('start_failed_'))) {
    const done = doneList(r.progress, r.source, r.registered, r.replica);
    // a read replica's slot that still waited: the reason is the Dive's to say (no slot exists)
    const waiting = WAITING[r.code ?? ''];
    if (waiting) return waitingText(waiting, done, r.registered);
    return failedText(FAILED_STEP[r.code ?? ''] ?? 'a step', done, walWarning(r.progress), r.registered, r.replica);
  }
  switch (r.stop) {
    case 's0_answers':
      // check found the host answered isn't the read replica instance's own endpoint: a primary
      // (its `replica` item failed), else a cluster, reader or proxy endpoint
      if (r.code === 'check_wrong_host') return r.checks?.some((c) => c.id === 'replica' && !c.ok) ? NEXT.wrong_host_primary : NEXT.wrong_host_endpoint;
      return NEXT.s0_answers;
    case 'a_server': return fill(r.code === 'back_to_a' ? NEXT.back_to_a : r.replica ? NEXT.a_server_replica : NEXT.a_server, r);
    case 'b_database':
      if (r.code === 'check_failed') return fill(NEXT.check_failed, r);
      if (r.code === 'check_waiting') return NEXT.check_waiting;
      if (r.code === 'slot_leftover') return fill(NEXT.slot_leftover, r);
      return fill(r.secretPresent ? NEXT.b_secret : r.replica ? NEXT.b_no_secret_replica : NEXT.b_no_secret, r);
    case 'c_approval': return NEXT.c_approval;
    case 'c_running': return NEXT.c_running;
    case 'done':
      // derived by the query by status's own rule, whether or not status has run
      if (r.unconfirmed.length) return r.unconfirmed.map(backfillUnconfirmed).join(' ');
      if (r.blocked.length) return r.blocked.map((t, i) => backfillBlocked(t, (QUEUE_REASONS[r.blockedCodes[i]] ?? QUEUE_REASON_UNKNOWN)[0])).join(' ');
      // start's own backfills still copying: the count never goes down, and a table that
      // can't be copied leaves no work ahead, so the line settles for good
      if (r.backfilling && r.backfills != null && r.backfilled != null && r.backfilled < r.backfills) return backfillProgress(r.backfilled, r.backfills);
      return r.ingestSeen ? NEXT.done : NEXT.done_waiting;
    default: return NEXT.unknown;
  }
}

/** The plan lines ("<kind>: <text>") grouped by kind, in their order; a line without a known
 * kind stays whole under "". */
export function planGroups(lines: string[] | null | undefined): { kind: string; label: string; lines: string[] }[] {
  const out: { kind: string; label: string; lines: string[] }[] = [];
  for (const line of lines ?? []) {
    const at = line.indexOf(': ');
    const kind = at > 0 && PLAN_KIND[line.slice(0, at)] ? line.slice(0, at) : '';
    const text = kind ? line.slice(at + 2) : line;
    let g = out.find((x) => x.kind === kind);
    if (!g) out.push((g = { kind, label: PLAN_KIND[kind] ?? '', lines: [] }));
    g.lines.push(text);
  }
  return out;
}

/**
 * The row's connection-test line: reach's own code when the row's last result is reach's;
 * otherwise read from the recorded booleans, so a later code never mislabels them. A failed
 * TLS step without reach's code (no TLS, or an untrusted CA: the booleans can't tell) shows
 * no line.
 */
export function reachFact(r: SetupRow): string | null {
  const x = r.reach;
  if (!x) return null;
  if (x.tcp && x.tls && x.nameMatch) return reachPassed(r.source);
  if (r.code?.startsWith('reach_')) return reachFailed(r.code, r.caLabel);
  if (x.tcp === false) return REACH_FAILED.reach_tcp_failed;
  if (x.tls && x.nameMatch === false) return REACH_FAILED.reach_name_mismatch;
  return null;
}

/** reach's one run (no dry run, no preview): every key the Setup Flight defines, blank
 * except the action, the source and the request id. */
export function reachConfig(source: string, requestId: string): Record<string, string> {
  if (!REQUEST_ID.test(requestId)) throw new Error(`not a request id: ${requestId}`);
  const config: Record<string, string> = Object.fromEntries(FLIGHT_KEYS.setup.map((k) => [k, '']));
  config.CDC_ACTION = 'reach';
  config.CDC_SOURCE_ID = source;
  config.CDC_REQUEST_ID = requestId;
  return config;
}

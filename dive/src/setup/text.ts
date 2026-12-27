// The Setup view's words. APPROVED marks the user's approved texts (2026-12-10), used
// verbatim. Everything marked DRAFT goes to the
// user before merge. The next step is the Dive's own text, keyed by the row's stop, state and
// code, never stored.

/** The four steps, as the timeline shows them (APPROVED, 2026-12-16: numbered 1 to 4). */
export const STOP_LABELS = {
  s0: 'Step 1 · The answers',
  a: 'Step 2 · The server',
  b: 'Step 3 · The database and the secret',
  c: 'Step 4 · Approval and start',
} as const;

/** A check's count in words (APPROVED, 2026-12-16): slots and senders "20 of 20 free" (free
 * out of total), tables "2 of 2 ready"; any other value as it is. */
const COUNT_WORDS: Record<string, string> = { slots: 'free', senders: 'free', tables: 'ready' };
export const checkValue = (id: string, value: string): string => {
  const m = /^(\d+)\/(\d+)$/.exec(value);
  return m && COUNT_WORDS[id] ? `${m[1]} of ${m[2]} ${COUNT_WORDS[id]}` : value;
};

/** Who acts next (cdc_ops.setup next_actor; DRAFT). */
export const ACTOR: Record<string, string> = { owner: 'The owner', admin: 'A server admin', dba: 'The DBA' };

/** The Overview card's and Setup page's titles (DRAFT). */
export const settingUp = (source: string) => `Setting up ${source}`;
export const OPEN_SETUP = 'Open setup';
export const OPEN_SOURCE = 'Open source';
export const NEXT_ACTOR = 'Next';
export const STATE_LABEL: Record<string, string> = { waiting: 'Waiting', running: 'Running', ok: 'Done', failed: 'Stopped' };

/** reach's button and its in-flight line (the button's label is the spec's; DRAFT). */
export const REACH_LABEL = 'Test the connection';
export const REACH_RUNNING = 'Testing the connection from MotherDuck';
/** reach's run didn't report finished in time (APPROVED). */
export const REACH_TIMED_OUT = 'The connection test didn’t finish within 3 minutes. Test the connection again; the "Setup" Flight’s run log is in MotherDuck.';

/** reach passed (APPROVED). */
export const reachPassed = (source: string) =>
  `MotherDuck reached the PostgreSQL server for source ${source}, and its certificate matches the host name.`;

/** reach's failures, by code (APPROVED); reach_untrusted names the provider's CA (reachFailed). */
export const REACH_FAILED: Record<string, string> = {
  reach_tcp_failed: 'MotherDuck couldn’t open a connection to the server. Check the server’s inbound firewall rule for MotherDuck’s Flight IP addresses and the port, then test the connection again.',
  reach_no_tls: 'The server didn’t offer TLS. Turn on TLS on the server, then test the connection again.',
  reach_name_mismatch: 'The server’s certificate doesn’t match its host name. Check the host in the setup answers with the agent beside this Dive, then test the connection again.',
};

/** reach_untrusted (APPROVED), with the provider's CA (body.ca_label: "Amazon RDS", "Supabase"). */
export const reachUntrusted = (caLabel: string | null) =>
  `The server’s certificate isn’t signed by the ${caLabel ?? 'expected'} CA, so setup can’t continue. To capture this server, set the source up by hand: the agent beside this Dive has the steps.`;

/** A failed reach's text for its code, or null for another code. */
export const reachFailed = (code: string | null | undefined, caLabel: string | null): string | null =>
  code === 'reach_untrusted' ? reachUntrusted(caLabel) : code ? REACH_FAILED[code] ?? null : null;

/** The "Check the database" panel's preview line (APPROVED). */
export const checkWould = (secret: string | null) =>
  `Creates this source’s "Preflight" Flight with the MotherDuck secret ${secret ?? 'for this source'}, and runs it as the database role to report the server `
  + 'settings, the privileges, and each table’s key, identity, TOAST and row-level security. It creates nothing on '
  + 'PostgreSQL, and nothing is captured yet.';

/** Stop C (APPROVED, decided 12-03 with the 2026-12-07 style rule): the plan follows it. */
export const startWould = (source: string) => `Ready to start capturing ${source}. This will:`;

/** The plan lines' groups, by kind (DRAFT). */
export const PLAN_KIND: Record<string, string> = {
  flight: 'Flights',
  slot: 'Replication slot',
  schedule: 'Schedules',
  backfill: 'Backfills',
  rls: 'Row-level security',
  check: 'Check',
  deploy_file: 'Deploy file',
  dive: 'Dive',
};

/** A failed start's step, by code (DRAFT): the failed-start text's <step>. */
export const FAILED_STEP: Record<string, string> = {
  start_failed_deploy: 'deploying the Flights',
  start_failed_preflight: 'preflight',
  start_failed_ingest: 'turning on the ingest Flight',
  start_failed_backfill: 'the backfills',
};

/** What a failed start had done (the failed-start text's list items, APPROVED words). */
export const DONE_ITEMS = { flights: 'the Flights', slot: 'the slot', ingest: 'the ingest Flight on', backfills: (tables: string) => `backfills of ${tables}` };

/** Before preflight registered the source, the slot may not exist (APPROVED, user 2026-12-15). */
export const slotPossible = (source: string) => `possibly the slot md_cdc_${source}`;
export const WAL_WARNING_POSSIBLE = 'If the slot exists, it holds WAL on your server until the ingest Flight reads it, so don’t leave it long.';
/** A read replica's (T11, T18: APPROVED, user 2026-12-15). */
export const slotPossibleReplica = (source: string) => `possibly the slot md_cdc_${source} on the read replica`;
export const WAL_WARNING_POSSIBLE_REPLICA = 'If the slot exists, it holds WAL on the read replica until the ingest Flight reads it, so don’t leave it long.';

/** The failed-start text's WAL sentence (APPROVED): only when the slot exists and the ingest Flight is off. */
export const WAL_WARNING = 'The slot holds WAL on your server until the ingest Flight reads it, so don’t leave it long.';

/**
 * The failed-start text in the Dive (DRAFT variant of the APPROVED agent text). The approved text's
 * <reason> is in the owner-only result, which the Dive can't read, so the Dive names the
 * step only; "I'll show you the plan again" becomes the page's own button.
 */
export const failedText = (step: string, done: string, wal: boolean, registered: boolean, replica = false) =>
  `Setup stopped at ${step}.${done ? ` Already done: ${done}.` : ''}${wal ? ` ${registered ? WAL_WARNING : replica ? WAL_WARNING_POSSIBLE_REPLICA : WAL_WARNING_POSSIBLE}` : ''} Fix the cause, then use `
  + `"Plan and start" again to approve a new plan; what’s already done shows as unchanged. ${registered ? STOP_REGISTERED : STOP_UNREGISTERED}`;

/** A read replica's slot that still waited when start stopped (APPROVED, user 2026-12-15): the
 * approved agent text (T9) with the page's button for "run start again"; or start's own time cut
 * the wait short. No slot exists, so no WAL sentence. */
export const WAITING: Record<string, string> = {
  start_failed_waiting_for_primary: 'Setup stopped at preflight: the slot on the read replica waits for the primary to log a standby snapshot. Check that the heartbeat job runs on the primary, or have the DBA run SELECT pg_log_standby_snapshot(); there once no transaction is open, then use "Plan and start" again.',
  start_failed_slot_wait_short: 'Setup stopped at preflight: this run had too little time left to wait for the slot on the read replica. Use "Plan and start" again.',
};
export const waitingText = (text: string, done: string, registered: boolean) =>
  `${text}${done ? ` Already done: ${done}.` : ''} ${registered ? STOP_REGISTERED : STOP_UNREGISTERED}`;

/** The failed start's last sentence, by registration (APPROVED): "Delete source" needs a
 * registered source; before that, the agent discards the setup. */
export const STOP_REGISTERED = 'To stop instead, use the "Delete source" action.';
export const STOP_UNREGISTERED = 'To stop instead, ask the agent beside this Dive to discard the setup.';

/** The next step, by stop, state and code (DRAFT). `{secret}` and `{items}` are filled in. */
export const NEXT: Record<string, string> = {
  s0_answers: 'The owner answers the setup questions with the agent beside this Dive, which then drafts the setup.',
  // check sent a read replica's setup back to the answers (APPROVED, user 2026-12-16)
  wrong_host_primary: 'The check reached a primary, not a read replica. The owner drafts the setup again with the read replica instance’s own endpoint as the host (the agent beside this Dive does it).',
  wrong_host_endpoint: 'The host in the answers isn’t one read replica instance’s own endpoint: a cluster, reader or proxy endpoint may move to another instance. The owner drafts the setup again with the read replica instance’s own endpoint as the host (the agent beside this Dive does it).',
  a_server: 'A server admin applies the server checklist (the agent beside this Dive has it) and restarts the server. Then use "Test the connection".',
  // a read replica's (APPROVED, user 2026-12-15)
  a_server_replica: 'An admin makes the server checklist’s changes on both instances: the primary and the read replica. Then use "Test the connection".',
  back_to_a: 'Back to the server checklist: {items}. After an admin fixes them, the DBA runs the setup script again.',
  b_no_secret: 'The DBA runs the setup script (the agent beside this Dive has it), then enters the database role’s password in the MotherDuck secret {secret}. This page shows when the secret exists.',
  b_no_secret_replica: 'The DBA runs the setup script on the primary, then types the role’s password into the secret form for {secret}. This page shows when the secret exists.',
  b_secret: 'The secret {secret} exists. Use "Check the database".',
  check_failed: 'The check found items to fix: {items}. The DBA fixes them (the setup script can be run again), then use "Check the database" again.',
  check_waiting: 'The check is still running. Use "Check the database" again in a minute.',
  slot_leftover: 'A replication slot left by an earlier setup of {source} exists on the server. A DBA checks that nothing reads it and drops it (the agent beside this Dive has the statement), then use "Check the database" again.',
  c_approval: 'Ready for the owner’s approval. Use "Plan and start" to see the plan.',
  c_running: 'Setup is starting the source: deploying its Flights, running its "Preflight" Flight, turning on its ingest Flight, then the backfills.',
  done: 'Setup is done. The source’s page shows its tables.',
  done_waiting: 'Setup is done. The source appears on the Overview after its first sync.',
  unknown: 'This setup is in a state this Dive doesn’t know: ask the agent beside this Dive to run status.',
};

/** A backfill start triggered but hasn't begun (APPROVED, user 2026-12-12), once per table. */
export const backfillUnconfirmed = (table: string) =>
  `The backfill of the table ${table} hasn’t started yet. If it doesn’t start within the hour, ask the agent to run the "Start first copy" action on it.`;

/** A done setup whose queued first copy of a table is blocked. */
export const backfillBlocked = (table: string, why: string) =>
  `The first copy of the table ${table} is blocked: ${why}. Open the table to see what to do.`;

/** A done setup while start's backfills copy its tables (APPROVED, user 2026-12-15). */
export const backfillProgress = (n: number, m: number) =>
  `Setup is done. The backfills are copying the tables: ${n} of ${m} copied.`;

/** The panels' result lines for the Setup Flight's codes (DRAFT). */
export const RESULT: Record<string, string> = {
  check_ok: 'The database is ready. Use "Plan and start" to see the plan.',
  check_failed: 'The check found items to fix. This page lists them.',
  // APPROVED, user 2026-12-16
  check_wrong_host: 'The host in the answers isn’t the read replica instance’s own endpoint. This page says what to do.',
  check_waiting: 'The check is still running. Use "Check the database" again in a minute.',
  back_to_a: 'The server settings need fixing first. This page lists them.',
  slot_leftover: 'A replication slot from an earlier setup exists on the server. This page says what to do.',
  secret_missing: 'The secret doesn’t exist yet. The DBA enters the database role’s password in the MotherDuck secret form.',
  start_ok: 'The source is set up and capturing. The backfills run in order.',
};

/** A setup button's reason when no "Setup" Flight is registered (DRAFT). */
export const NO_SETUP_FLIGHT = 'The "Setup" Flight isn’t registered in the table cdc_ops.flights.';

/** Shown where the Setup page has no row for its source (DRAFT). */
export const NO_SETUP = 'No setup is recorded for this source.';

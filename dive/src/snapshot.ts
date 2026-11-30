// The rendered queries (see scripts/dump-queries.ts). The filtered rendering uses the
// Phase 2 test harness's source id (tests/test_dive_queries.py).
import { ACTIONS, EXAMPLES, FLIGHT_KEYS, PREVIEW_MINUTES, RESYNC_COST, buildConfig, type ActionName } from './actions.ts';
import * as Q from './queries.ts';
import { ALL, QUERIES } from './queries.ts';
import { PYPI_JSON } from './release.ts';
import { LOG_DEFAULTS, logQuery, type LogFilter } from './logs.ts';

/** The Logs filters tests/test_dive_queries.py runs against rows the real writer wrote. */
const LOG_FILTERS: Record<string, Partial<LogFilter>> = {
  default: {},
  timings: { show: ['event', 'warning', 'result', 'note', 'timing'] },
  failed: { failedOnly: true },
  table: { table: 'public.orders' },
  run: { run: { id: 'run-apply', status: null } },
  // a run older than any window (retention can be 30 days): found by its id
  ancient: { run: { id: 'run-ancient', status: 'failed' } },
  apply: { command: 'apply' },
  actions: { command: 'actions' },
  hour: { window: '1h' },
  older: { page: 1 },
};

export const SNAPSHOT_SOURCE = 'phase2';
export const SNAPSHOT_PREVIEW = '00000000-0000-4000-8000-000000000001';
export const SNAPSHOT_REQUEST = 'dive-snapshot-request';

export function render(): string {
  const entries = Object.entries(QUERIES).map(([name, query]) => [
    name,
    { columns: query.columns, all: query.sql(ALL), source: query.sql({ source: SNAPSHOT_SOURCE }) },
  ]);
  // Every action's dry-run and real-run config, for the check against the Flights.
  const actions = Object.fromEntries(
    (Object.keys(ACTIONS) as ActionName[]).map((name) => [
      name,
      {
        flight: ACTIONS[name].flight,
        forms: EXAMPLES[name].map((inputs) => ({
          dry: buildConfig(name, inputs, { dryRun: true, requestId: SNAPSHOT_REQUEST }),
          real: buildConfig(name, inputs, { previewId: SNAPSHOT_PREVIEW, requestId: SNAPSHOT_REQUEST }),
        })),
      },
    ]),
  );
  return (
    JSON.stringify(
      {
        source: SNAPSHOT_SOURCE,
        queries: Object.fromEntries(entries),
        // the one query that reads outside the ops share (docs/dive.md): checked offline
        outside: { latestRelease: { url: PYPI_JSON, sql: Q.latestRelease() } },
        // queries over optional columns the deploy DDL doesn't create yet: checked with them added
        with_columns: { logsSetting: { all: Q.logsSetting(ALL), source: Q.logsSetting({ source: SNAPSHOT_SOURCE }) } },
        // the Logs screen's query under each filter, for SNAPSHOT_SOURCE (tests/test_dive_queries.py)
        log_queries: Object.fromEntries(Object.entries(LOG_FILTERS).map(([name, patch]) => [name, Q.runLogs(logQuery(SNAPSHOT_SOURCE, { ...LOG_DEFAULTS, ...patch }))])),
        actions,
        flight_keys: FLIGHT_KEYS,
        resync_cost: RESYNC_COST,
        hold_code_kind: Q.HOLD_CODE_KIND,
        preview_minutes: PREVIEW_MINUTES,
      },
      null,
      2,
    ) + '\n'
  );
}

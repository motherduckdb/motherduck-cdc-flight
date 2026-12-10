// Each source's action Flight ids. Since cdc_ops.flights (written by deploy_flights.py
// --apply after a clean read-back), the Dive reads them at runtime (queries.ts
// actionFlights): a source with rows there uses those. A source deployed before that table
// has no rows, and keeps the ids scripts/deploy_dive.py --flights injected into the bundle
// (a viewer can't look up the owner's Flights). With neither, every action button says the
// source has no action Flights configured.
import type { FlightKind } from './actions.ts';

export type SourceFlights = Partial<Record<FlightKind, string>>;

const INJECTED: string = '__CDC_FLIGHTS__';
export const FLIGHTS: Record<string, SourceFlights> = INJECTED.startsWith('{') ? JSON.parse(INJECTED) : {};

/** The Flight names' command part (cdc-<source>-<command>, cdc_ops.flights.command). */
export const COMMANDS: Record<FlightKind, string> = {
  table_action: 'table-action',
  quarantine: 'quarantine',
  table_membership: 'table-membership',
  epoch: 'epoch',
  delete_source: 'delete-source',
  setup: 'setup',
};

/** The source id of an org-wide Flight's registry row: the Setup Flight's and the
 * Notifier's. It's never a source, so every list of sources skips it (sourceIds). */
export const ORG_WIDE = '*';

/** The Flight kinds that are one per org, registered under ORG_WIDE. */
const ORG_KINDS: ReadonlySet<FlightKind> = new Set(['setup']);

/** The sources among `flights`' keys: never ORG_WIDE. */
export const sourceIds = (flights: Record<string, SourceFlights>): string[] => Object.keys(flights).filter((s) => s !== ORG_WIDE);
const KIND_OF: Record<string, FlightKind> = Object.fromEntries(Object.entries(COMMANDS).map(([k, c]) => [c, k as FlightKind]));

export type FlightRow = { source_id?: unknown; command?: unknown; flight_id?: unknown };

/**
 * The action Flights per source. A source with any cdc_ops.flights row takes its action
 * Flights from those rows only: a deploy replaces all of its source's rows, so a missing
 * command means that Flight isn't deployed (say, the destructive ones disabled), and an id
 * injected earlier may be stale. A source without rows keeps the injected ids.
 */
export function mergeFlights(injected: Record<string, SourceFlights>, rows: FlightRow[]): Record<string, SourceFlights> {
  const out: Record<string, SourceFlights> = {};
  const listed = new Set<string>();
  for (const r of rows) {
    const source = String(r.source_id ?? '');
    if (!source) continue;
    listed.add(source);
    out[source] ??= {};
    const kind = KIND_OF[String(r.command ?? '')];
    if (kind && r.flight_id) out[source][kind] = String(r.flight_id);
  }
  for (const [source, kinds] of Object.entries(injected)) if (!listed.has(source)) out[source] = { ...kinds };
  return out;
}

export const flightIn = (flights: Record<string, SourceFlights>, source: string | null | undefined, kind: FlightKind): string | null =>
  ORG_KINDS.has(kind) ? flights[ORG_WIDE]?.[kind] || null : (source && source !== ORG_WIDE && flights[source]?.[kind]) || null;

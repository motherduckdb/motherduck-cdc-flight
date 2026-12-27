// The Help tab's text (approved copy): how actions work, operating through the agent, a
// runbook per table status and the source problems. The runbook's meanings are the Dive's
// own per-status help (model.ts help), so the two never disagree.
import { help, type TableRow } from './model.ts';

export const HOW_ACTIONS_WORK =
  'Only the Flights’ owner can act. Every action starts with a preview (a dry run) that changes nothing; the run happens only after you confirm. The Dive is about a minute behind: each run re-reads the current state.';

export const THROUGH_THE_AGENT =
  'You can ask the agent beside this Dive to operate the pipeline for you. It follows the Agent guide below: it previews first, shows you the result and the exact confirmation text, and runs only after you approve in the chat.';

export const guideOwnerOnly = (owner: string) =>
  `The full guide, with each source’s action Flights, is shown to ${owner}, who can run actions.`;

export const NO_FLIGHTS = 'No source has action Flights yet, so there is no guide to show.';

/** What the package line on the Overview and Source pages says. */
export const PACKAGES_HELP =
  '“Available” is the newest package reported by PyPI. “Registered” shows the packages recorded for this source; it is the deployment’s record, not a check of the live Flights. “Mixed” means the Flights are recorded with different packages. The installation owner can check progress and resume an upgrade using the upgrade guide.';

const meaning = (kind: string, capture_mode: string | null = null) => help({ kind, capture_mode } as TableRow);

/** The type_changed row's first step (approved): it depends on the change, so the drawer
 * suggests no option for this hold. */
export const TYPE_CHANGED_FIRST = 'Depends on the change: Confirm type change (no Dive button; ask the agent), then Retry, if it changed no value; otherwise Resync';

/** `kind` (and `append`): the drawer state whose suggested option (or only option) `first`
 * names; runbook.test.ts pins it to fixes.ts. */
export type RunbookRow = { status: string; means: string; first: string; other: string; kind?: string; append?: boolean };

export const RUNBOOK: RunbookRow[] = [
  { status: 'Needs action (a failed batch)', means: meaning('blocked'), first: 'Retry', other: 'Quarantine (rows in that batch may be wrong or missing until you use the "Resync" action), Resync, Remove', kind: 'blocked' },
  { status: 'Paused', means: meaning('paused'), first: 'Resume', other: 'Remove', kind: 'paused' },
  { status: 'Needs resync', means: meaning('needs_resync'), first: 'Resync', other: 'Remove', kind: 'needs_resync' },
  { status: 'Rebuilding / rebuild failed', means: `${meaning('rebuilding')} ${meaning('rebuild_failed')}`, first: 'Wait; if the rebuild failed, Resync (a table with no replica yet: ask the agent for Start first copy)', other: 'While a rebuild runs, the "Resync" action is refused; after a failure it starts again and discards the chunks done so far' },
  { status: 'Rebuild pending', means: meaning('queued'), first: 'If it is already queued, wait; during a recovery with nothing queued, Resync tables that need it (Source page)', other: 'Cancel queued rebuilds' },
  { status: 'Rebuild blocked', means: 'A rebuild stopped on a failure that would repeat, and waits for you.', first: 'Resync, once you have fixed the cause the table’s drawer names (a table with no replica yet: ask the agent for Start first copy)', other: 'Cancel queued rebuilds, Remove', kind: 'rebuild_blocked' },
  { status: 'Stale / Waiting', means: `${meaning('stale')} ${meaning('waiting')}`, first: 'No table action: the cause shows on the source', other: '' },
  { status: 'Not enabled', means: meaning('not_enabled'), first: 'Enable', other: '', kind: 'not_enabled' },
  { status: 'Insert-only table had a row changed or deleted', means: meaning('append_changed'), first: 'Resync', other: 'Quarantine (the inserts in that batch become a recorded gap until you use the "Resync" action), Start from log, Remove', kind: 'append_changed', append: true },
  { status: 'Source table changed (catalog)', means: meaning('catalog_changed'), first: 'Resync', other: 'Remove, plus Start from log for an insert-only table', kind: 'catalog_changed' },
  { status: 'Column type changed', means: meaning('type_changed'), first: TYPE_CHANGED_FIRST, other: 'Remove', kind: 'type_changed' },
  { status: 'Source table changed; the pipeline won’t guess', means: meaning('registry'), first: 'Remove', other: 'The "Resync" action is refused while the source table is held', kind: 'registry' },
  { status: 'Insert-only setup not valid', means: meaning('append_invalid'), first: 'Remove (or fix the source; for REPLICA IDENTITY FULL the hold clears by itself)', other: '', kind: 'append_invalid', append: true },
];

export const SOURCE_PROBLEMS: { problem: string; step: string }[] = [
  { problem: 'Replication slot invalidated, missing or can’t decode', step: 'The "Recover slot" action (Danger zone), then the "Resync tables that need it" action until only insert-only tables are left, and the "Resync" action on each of those (runbook R1).' },
  { problem: 'A table held past retention', step: 'The "Resync" action (runbook R3).' },
  { problem: 'Sync failing', step: 'The source page’s Pipeline panel shows the error; no action button fixes it.' },
];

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

const meaning = (kind: string) => help({ kind } as TableRow);

export type RunbookRow = { status: string; means: string; first: string; other: string };

export const RUNBOOK: RunbookRow[] = [
  { status: 'Needs action (a failed batch)', means: meaning('blocked'), first: 'Retry', other: 'Quarantine (rows in that batch may be wrong or missing until a resync), Resync, Remove' },
  { status: 'Paused', means: meaning('paused'), first: 'Resume', other: 'Remove' },
  { status: 'Needs resync', means: meaning('needs_resync'), first: 'Resync', other: 'Remove' },
  { status: 'Rebuilding / rebuild failed', means: `${meaning('rebuilding')} ${meaning('rebuild_failed')}`, first: 'Wait; if the rebuild failed, Resync', other: 'Resync starts again: chunks done so far are discarded' },
  { status: 'Queued', means: meaning('queued'), first: 'Resync next queued table (Source page)', other: '' },
  { status: 'Stale / Waiting', means: `${meaning('stale')} ${meaning('waiting')}`, first: 'No table action: the cause shows on the source', other: '' },
  { status: 'Not enabled', means: meaning('not_enabled'), first: 'Enable', other: '' },
  { status: 'Held by a source change (catalog, type, insert-only)', means: meaning('catalog_changed'), first: 'Resync', other: 'Start from log or Accept types, where offered' },
];

export const SOURCE_PROBLEMS: { problem: string; step: string }[] = [
  { problem: 'Replication slot invalidated or missing', step: 'Recover slot (Danger zone), then Resync next queued table until none are left (runbook R1).' },
  { problem: 'A table held past retention', step: 'Resync (runbook R3).' },
  { problem: 'Sync failing', step: 'The source page’s Pipeline panel shows the error; no action button fixes it.' },
];

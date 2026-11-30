// Periodic refresh (user request, 2026-11-30): every minute while the tab is visible, re-read
// the share (REFRESH DATABASE, then the refresh tick, as after an action). Paused while the
// tab is hidden; on return, once if a minute has passed. Never while an action runs or polls
// its audit row. Pure, so the timer's rules are tested (refresh.test.ts).

/** How often the Dive re-reads the share while visible. */
export const REFRESH_MS = 60_000;
/** How often it checks whether a refresh is due. */
export const CHECK_MS = 5_000;
/** A refresh that hasn't answered by then is given up: the next one comes a minute later. */
export const GIVE_UP_MS = 30_000;

/** Whether a running refresh, started at `startedAt`, is given up at `now`. */
export const refreshGivenUp = (startedAt: number, now: number): boolean => now - startedAt >= GIVE_UP_MS;

export type RefreshState = {
  /** the tab is visible (document.visibilityState) */
  visible: boolean;
  /** an action previews, runs or reads its audit row (the panel's busy) */
  busy: boolean;
  /** a refresh is still running */
  inFlight: boolean;
  /** when the share was last re-read (ms): page load, a refresh, or an action's own; or
   * when a given-up refresh started, so the next try waits a minute */
  lastAt: number;
  now: number;
};

/** Whether to start a refresh now. */
export const refreshDue = (s: RefreshState): boolean =>
  s.visible && !s.busy && !s.inFlight && s.now - s.lastAt >= REFRESH_MS;

/** A manual refresh (the Refresh button): any time except while an action runs or one is running. */
export const manualAllowed = (s: Pick<RefreshState, 'busy' | 'inFlight'>): boolean => !s.busy && !s.inFlight;

/** "HH:MM" in the viewer's zone, for "Updated <HH:MM>". */
export function clock(ms: number, timeZone?: string): string {
  const parts = Object.fromEntries(
    new Intl.DateTimeFormat('en-US', { timeZone, hourCycle: 'h23', hour: '2-digit', minute: '2-digit' })
      .formatToParts(new Date(ms))
      .map((p) => [p.type, p.value]),
  );
  return `${parts.hour}:${parts.minute}`;
}

/**
 * The answer to show while a query re-reads (the refresh changes its text): the new one when
 * it has rows or failed, else the rows already on screen for the same query, so a re-read
 * never blanks the page to Loading. `prev` is the last answer that had data, by the query's
 * text without the refresh marker.
 */
export function keepRows<T>(prev: { key: string; data: T } | null, key: string, next: { data: T | undefined; isError: boolean }): T | undefined {
  if (next.data !== undefined || next.isError) return next.data;
  return prev && prev.key === key ? prev.data : undefined;
}

/**
 * Whether this refresh pass has answered. A query's result can still show the previous pass's
 * success on the first render after its text changes (the local provider sets loading in an
 * effect), so a pass counts as answered only once it was seen pending: `seen` carries that
 * across renders.
 */
export function passStep(
  seen: boolean,
  r: { isLoading: boolean; isSuccess: boolean; isError: boolean; isPlaceholderData?: boolean; isFetching?: boolean },
): { seen: boolean; settled: boolean } {
  // a platform that keeps the previous result while the new text runs reports it as
  // placeholder data (or fetching): still pending
  const pending = r.isLoading || !!r.isPlaceholderData || !!r.isFetching || (!r.isSuccess && !r.isError);
  const now = seen || pending;
  return { seen: now, settled: now && !pending };
}

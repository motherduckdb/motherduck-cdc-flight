// A source's deployed package and whether PyPI has a newer release (docs/dive.md §Package
// version). Pure: src/kit.tsx usePackages reads the rows.

/** The one address outside MotherDuck the Dive reads: PyPI's public JSON for the package.
 * The browser can't fetch it (the Dive sandbox allows MotherDuck's origins only), so a
 * MotherDuck query reads it (queries.ts latestRelease). */
export const PYPI_JSON = 'https://pypi.org/pypi/motherduck-cdc-flight/json';

/** A release's page on PyPI: "X.Y.Z is available" links here (user, 2026-11-30). */
export const releaseUrl = (version: string): string =>
  `https://pypi.org/project/motherduck-cdc-flight/${encodeURIComponent(version)}/`;

/** How to upgrade a source (approved link text: "How to upgrade"). */
export const UPGRADE_URL = 'https://github.com/motherduckdb/motherduck-cdc-flight/blob/main/docs/upgrading.md';

/** cdc_ops.flights, one row per source and command (queries.ts sourcePackages). */
export type PackageRow = { source_id: string; command: string; package: string | null; package_version: string | null };

/** One registered package and the commands registered with it. */
export type PackagePart = {
  /** the package's version, X.Y.Z; '' when a row records none */
  version: string;
  /** a commit's short SHA when the package is a commit, not a release */
  commit: string | null;
  commands: string[];
};

/** What cdc_ops.flights records of a source's packages. It is the deploy's record, not a check
 * of the live Flights: nothing here is "verified". */
export type SourcePackage = {
  /** registered: every command records the same package. mixed: they don't. unknown: they
   * agree on recording no version. */
  state: 'registered' | 'mixed' | 'unknown';
  parts: PackagePart[];
  /** PyPI's latest release when it is newer than a registered version, else null */
  newer: string | null;
};

const RELEASE = /^(\d+)\.(\d+)\.(\d+)$/;

/** a > b for X.Y.Z releases; false when either isn't one (never flag what can't be compared). */
export function isNewer(a: string | null | undefined, b: string | null | undefined): boolean {
  const x = RELEASE.exec(String(a ?? '').trim());
  const y = RELEASE.exec(String(b ?? '').trim());
  if (!x || !y) return false;
  for (let i = 1; i <= 3; i++) {
    const d = Number(x[i]) - Number(y[i]);
    if (d) return d > 0;
  }
  return false;
}

/** What the Dive shows for a source, from all its rows: null when it has none.
 * `latest`: PyPI's latest release, or null when it couldn't be read (then no flag). */
export function sourcePackage(rows: PackageRow[], latest: string | null): SourcePackage | null {
  if (!rows.length) return null;
  const parts = new Map<string, PackagePart>();
  for (const r of rows) {
    const version = String(r.package_version ?? '').trim();
    const pkg = String(r.package ?? '').trim();
    const key = JSON.stringify([pkg, version]);
    const part = parts.get(key) ?? { version, commit: /^[0-9a-f]{40}$/.test(pkg) ? pkg.slice(0, 7) : null, commands: [] };
    part.commands.push(r.command);
    parts.set(key, part);
  }
  const all = [...parts.values()].sort((a, b) => a.version.localeCompare(b.version, 'en', { numeric: true }));
  for (const p of all) p.commands.sort();
  return {
    state: all.length > 1 ? 'mixed' : all[0].version ? 'registered' : 'unknown',
    parts: all,
    newer: latest && all.some((p) => isNewer(latest, p.version)) ? latest.trim() : null,
  };
}

const partText = (p: PackagePart) => [p.version || 'unknown', p.commit ? `commit ${p.commit}` : null].filter(Boolean).join(' · ');

/** The Source page's text before the flag: "Registered package 0.1.0 · commit 4d8002f". */
export function packageHead(p: SourcePackage): string {
  if (p.state === 'unknown') return 'Registered package unknown';
  if (p.state === 'mixed') return `Mixed packages: ${p.parts.map((part) => `${partText(part)} (${part.commands.join(', ')})`).join('; ')}`;
  return `Registered package ${partText(p.parts[0])}`;
}

/** The Overview's line when sources are registered with different packages (a partial rollout),
 * else null. A source with no flights rows isn't in `packages`, so it isn't counted. */
export function rolloutText(packages: ReadonlyMap<string, SourcePackage>): string | null {
  const groups = new Map<string, string[]>();
  for (const [source, p] of packages) {
    const key = p.state === 'registered' ? partText(p.parts[0]) : p.state;
    groups.set(key, [...(groups.get(key) ?? []), source]);
  }
  if (groups.size < 2) return null;
  const parts = [...groups].sort(([a], [b]) => a.localeCompare(b, 'en', { numeric: true }));
  return `Sources are registered with different packages: ${parts.map(([key, sources]) => `${key} (${sources.sort().join(', ')})`).join('; ')}`;
}

/** Said when cdc_ops.flights has packages but they couldn't be read: not the same as none. */
export const PACKAGES_UNREADABLE = 'Couldn’t read the registered packages';

/** The flag's text (approved), linked to releaseUrl(newer). */
export const availableLabel = (newer: string): string => `${newer} is available`;

/** The Source page's whole text (approved), without the links. */
export function packageText(p: SourcePackage): string {
  return [packageHead(p), p.newer ? availableLabel(p.newer) : null].filter(Boolean).join(' · ');
}

/** How long a screen waits for PyPI's answer before it gives up (user, 2026-11-30): no flag
 * after that. Browser side only: the Duckling's request is left to DuckDB's own timeout, and
 * no session setting is touched (http_timeout can't be scoped to one query). */
export const PYPI_GIVE_UP_MS = 5000;

/** What a screen shows of PyPI's answer: waiting, the answer (a release or null), or given up.
 * The first of answer and give-up wins and sticks, so a late answer never turns the flag on
 * mid-page. */
export type PypiLatch = { state: 'waiting' } | { state: 'answered'; latest: string | null } | { state: 'gave_up' };
export type PypiEvent = { kind: 'answer'; latest: string | null } | { kind: 'give_up' };

export function pypiStep(l: PypiLatch, e: PypiEvent): PypiLatch {
  if (l.state !== 'waiting') return l;
  return e.kind === 'answer' ? { state: 'answered', latest: e.latest } : { state: 'gave_up' };
}

/** The release the flag compares against: only an answer that came in time. */
export const latchedLatest = (l: PypiLatch): string | null => (l.state === 'answered' ? l.latest : null);

/** PyPI's answer (queries.ts latestRelease): its version, or null. */
export function latestOf(rows: { latest?: unknown }[]): string | null {
  const v = String(rows[0]?.latest ?? '').trim();
  return RELEASE.test(v) ? v : null;
}

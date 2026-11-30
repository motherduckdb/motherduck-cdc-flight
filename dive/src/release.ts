// A source's deployed package and whether PyPI has a newer release (docs/dive.md §Package
// version). Pure: src/kit.tsx usePackages reads the rows.

/** The one address outside MotherDuck the Dive reads: PyPI's public JSON for the package.
 * The browser can't fetch it (the Dive sandbox allows MotherDuck's origins only), so a
 * MotherDuck query reads it (queries.ts latestRelease). */
export const PYPI_JSON = 'https://pypi.org/pypi/motherduck-pg-cdc-flight/json';

/** How to upgrade a source (approved link text: "How to upgrade"). */
export const UPGRADE_URL = 'https://github.com/motherduckdb/motherduck-pg-cdc-flight/blob/main/docs/upgrading.md';

/** cdc_ops.flights, one row per source (queries.ts sourcePackages). */
export type PackageRow = { source_id: string; package: string | null; package_version: string | null };

export type SourcePackage = {
  /** the package's version, X.Y.Z */
  version: string;
  /** a commit's short SHA when the package is a commit, not a release */
  commit: string | null;
  /** PyPI's latest release when it is newer than `version`, else null */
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

/** What the Dive shows for a source: null when it has no flights row or no version.
 * `latest`: PyPI's latest release, or null when it couldn't be read (then no flag). */
export function sourcePackage(row: PackageRow | undefined, latest: string | null): SourcePackage | null {
  const version = String(row?.package_version ?? '').trim();
  if (!row || !version) return null;
  const pkg = String(row.package ?? '').trim();
  return {
    version,
    commit: /^[0-9a-f]{40}$/.test(pkg) ? pkg.slice(0, 7) : null,
    newer: latest && isNewer(latest, version) ? latest.trim() : null,
  };
}

/** The Source page's text (approved), without the "How to upgrade" link. */
export function packageText(p: SourcePackage): string {
  return [`Package ${p.version}`, p.commit ? `commit ${p.commit}` : null, p.newer ? `${p.newer} is available` : null]
    .filter(Boolean)
    .join(' · ');
}

/** The Overview card's addition (approved): only when a newer release exists. */
export function availableText(p: SourcePackage | null): string | null {
  return p?.newer ? ` · ${p.newer} is available` : null;
}

/** PyPI's answer (queries.ts latestRelease): its version, or null. */
export function latestOf(rows: { latest?: unknown }[]): string | null {
  const v = String(rows[0]?.latest ?? '').trim();
  return RELEASE.test(v) ? v : null;
}

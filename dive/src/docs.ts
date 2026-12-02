// Where the Dive's links into the repository's docs point (user, 2026-12-03): a Dive built at
// a release's tag links to that release's docs (v<version>), so its text and the docs it cites
// agree; a development or unreleased build links to main. scripts/bundle-dive.ts defines
// __CDC_DOCS_REF__ from the checkout; the dev server and the tests leave it undefined.
declare const __CDC_DOCS_REF__: string | undefined;

export const DOCS_REF: string = typeof __CDC_DOCS_REF__ === 'string' && __CDC_DOCS_REF__ ? __CDC_DOCS_REF__ : 'main';

/** A docs page (and anchor) at DOCS_REF, for example docsUrl('actions-api.md'). */
export const docsUrl = (page: string): string => `https://github.com/motherduckdb/motherduck-pg-cdc-flight/blob/${DOCS_REF}/docs/${page}`;

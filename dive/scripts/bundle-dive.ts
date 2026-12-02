// Adapted from motherduckdb/md-migration-assessment (dive/scripts/bundle-dive.ts, e4ae932), Copyright 2026 MotherDuck, Apache-2.0. Modified by MotherDuck, 2026; see dive/THIRD_PARTY.md.
/**
 * Bundle the Dive source into the single file scripts/deploy_dive.py uploads.
 *
 * Everything under src/ is inlined,
 * the runtime-provided libraries stay external, JSX is preserved because the
 * Dive runtime compiles it.
 */
import * as esbuild from 'esbuild';
import { execFileSync } from 'node:child_process';
import { mkdirSync, readFileSync } from 'node:fs';
import { PLACEHOLDER } from '../src/share.ts';
import { AGENT_POINTER } from '../src/meta.ts';
import { resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const root = resolve(here, '..');
const out = resolve(root, '.build', 'index.tsx');

const EXTERNALS = ['react', 'react-dom', 'react-dom/client', '@motherduck/react-sql-query', 'recharts', 'd3', 'lucide-react'];

/** The docs links' git ref (src/docs.ts): v<version> when this checkout is that release's
 * tag (pyproject.toml's version, the tag at HEAD, a clean tree), else main. The release
 * workflow sets CDC_DOCS_REF to its tag, which must be v<version>: the packaged bundle never
 * falls back to main silently. */
function docsRef(): string {
  const repo = resolve(root, '..');
  const version = /^version\s*=\s*"([^"]+)"/m.exec(readFileSync(resolve(repo, 'pyproject.toml'), 'utf-8'))?.[1];
  const wanted = process.env.CDC_DOCS_REF;
  if (wanted) {
    if (wanted !== `v${version}`) throw new Error(`CDC_DOCS_REF ${wanted} is not this checkout's release tag v${version}`);
    return wanted;
  }
  const git = (...args: string[]) => execFileSync('git', ['-C', repo, ...args], { encoding: 'utf-8' });
  try {
    const tags = git('tag', '--points-at', 'HEAD').split('\n');
    const clean = git('status', '--porcelain', '--untracked-files=no').trim() === '';
    return version && clean && tags.includes(`v${version}`) ? `v${version}` : 'main';
  } catch {
    return 'main';
  }
}
const DOCS_REF = docsRef();

mkdirSync(dirname(out), { recursive: true });
esbuild.buildSync({
  entryPoints: [resolve(root, 'src', 'index.tsx')],
  bundle: true,
  outfile: out,
  jsx: 'preserve',
  minify: false,
  format: 'esm',
  external: EXTERNALS,
  logLevel: 'info',
  define: { __CDC_DOCS_REF__: JSON.stringify(DOCS_REF) },
  // first in the bundle, for an agent reading the Dive's code (src/meta.ts)
  banner: { js: `/*! ${AGENT_POINTER} */` },
});

const source = readFileSync(out, 'utf-8');
// esbuild hoists exports into one `export { X as default, REQUIRED_DATABASES }` statement.
const hasDefault = /export\s+default\s/.test(source) || /export\s*\{[^}]*\bas\s+default\b[^}]*\}/.test(source);
const hasRequired = /export\s+const\s+REQUIRED_DATABASES/.test(source) || /export\s*\{[^}]*\bREQUIRED_DATABASES\b[^}]*\}/.test(source);
if (!hasDefault) throw new Error('bundled Dive is missing a default export');
if (!hasRequired) throw new Error('bundled Dive is missing REQUIRED_DATABASES');
if (!source.startsWith(`/*! ${AGENT_POINTER} */`)) throw new Error('bundled Dive must start with the agent pointer (src/meta.ts)');
if (!source.includes(PLACEHOLDER)) throw new Error(`bundled Dive is missing the ${PLACEHOLDER} placeholder`);
// scripts/deploy_dive.py --flights replaces this quoted placeholder (src/flights.ts). A
// read-only build bundles no action code, so no placeholder: deploy_dive then refuses --flights.
if (source.split('"__CDC_FLIGHTS__"').length > 2) throw new Error('bundled Dive must contain the Flights placeholder at most once');
// scripts/deploy_dive.py replaces the owner placeholder with --expect-user (src/owner.ts).
if (source.split('"__CDC_OWNER__"').length !== 2) throw new Error('bundled Dive must contain the owner placeholder exactly once');
if (source.includes('__CDC_DOCS_REF__')) throw new Error('bundled Dive must have its docs ref defined (src/docs.ts)');
console.log(`bundled Dive -> ${out} (${(source.length / 1024).toFixed(1)} KB, docs at ${DOCS_REF})`);

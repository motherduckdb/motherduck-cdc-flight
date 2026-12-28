import { test } from 'node:test';
import assert from 'node:assert/strict';
import { availableLabel, isNewer, latchedLatest, PYPI_GIVE_UP_MS, pypiStep, type PypiLatch, latestOf, packageHead, packageText, PYPI_JSON, releaseUrl, sourcePackage, rolloutText, UPGRADE_URL } from './release.ts';

const SHA = '4d8002f0123456789abcdef0123456789abcdef0';
const row = (package_version: string | null, pkg: string | null = package_version, command = 'apply') => ({ source_id: 'shop', command, package: pkg, package_version });
const one = (...args: Parameters<typeof row>) => [row(...args)];

test('releases compare as numbers; anything else never compares newer', () => {
  assert.equal(isNewer('0.2.0', '0.1.0'), true);
  assert.equal(isNewer('0.10.0', '0.9.9'), true);
  assert.equal(isNewer('1.0.0', '0.99.99'), true);
  assert.equal(isNewer('0.1.0', '0.1.0'), false);
  assert.equal(isNewer('0.1.0', '0.2.0'), false);
  for (const [a, b] of [['0.2.0rc1', '0.1.0'], ['0.2', '0.1.0'], ['', '0.1.0'], [null, '0.1.0'], ['0.2.0', 'main'], ['0.2.0', undefined]] as const) {
    assert.equal(isNewer(a, b), false, `${a} vs ${b}`);
  }
});

test('the Source page text', () => {
  assert.equal(packageText(sourcePackage(one('0.1.0'), '0.1.0')!), 'Registered package 0.1.0');
  assert.equal(packageText(sourcePackage(one('0.1.0', SHA), '0.1.0')!), 'Registered package 0.1.0 · commit 4d8002f');
  assert.equal(packageText(sourcePackage(one('0.1.0'), '0.2.0')!), 'Registered package 0.1.0 · 0.2.0 is available');
  assert.equal(packageText(sourcePackage(one('0.1.0', SHA), '0.2.0')!), 'Registered package 0.1.0 · commit 4d8002f · 0.2.0 is available');
  // PyPI unreadable: the version alone, no flag and no "unknown"
  assert.equal(packageText(sourcePackage(one('0.1.0'), null)!), 'Registered package 0.1.0');
  assert.equal(UPGRADE_URL, 'https://github.com/motherduckdb/motherduck-cdc-flight/blob/main/docs/upgrading.md');
});

test('a commit already carrying the newer version is not flagged', () => {
  assert.equal(sourcePackage(one('0.2.0', SHA), '0.1.0')!.newer, null);
  assert.equal(sourcePackage(one('0.2.0', SHA), '0.2.0')!.newer, null);
});

test('no flights row: nothing shown; no version: unknown', () => {
  assert.equal(sourcePackage([], '0.2.0'), null);
  for (const version of [null, '  ']) {
    const p = sourcePackage(one(version), '0.2.0')!;
    assert.deepEqual([p.state, p.newer, packageText(p)], ['unknown', null, 'Registered package unknown']);
  }
});

test("a source's rows are compared whole: a package and its version stay together", () => {
  const rows = [row('0.10.0', '0.10.0', 'compact'), row('0.9.0', '0.9.0', 'apply'), row('0.10.0', '0.10.0', 'ingest')];
  const p = sourcePackage(rows, '0.10.0')!;
  assert.equal(p.state, 'mixed');
  assert.equal(packageText(p), 'Mixed packages: 0.9.0 (apply); 0.10.0 (compact, ingest) · 0.10.0 is available');
  // the same version from two builds is mixed too, and so is a row without one
  assert.equal(sourcePackage([row('0.2.0'), row('0.2.0', SHA, 'ingest')], null)!.state, 'mixed');
  assert.equal(packageHead(sourcePackage([row('0.2.0'), row(null, null, 'ingest')], null)!), 'Mixed packages: unknown (ingest); 0.2.0 (apply)');
});

test("the flag's text and its link: that release's page on PyPI", () => {
  assert.equal(availableLabel('0.2.0'), '0.2.0 is available');
  assert.equal(releaseUrl('0.2.0'), 'https://pypi.org/project/motherduck-cdc-flight/0.2.0/');
  assert.equal(releaseUrl('0.10.1'), 'https://pypi.org/project/motherduck-cdc-flight/0.10.1/');
  // the text before the flag is unchanged
  assert.equal(packageHead(sourcePackage(one('0.1.0', SHA), '0.2.0')!), 'Registered package 0.1.0 · commit 4d8002f');
});

test("PyPI's answer: a release or nothing", () => {
  assert.equal(latestOf([{ latest: '0.2.0' }]), '0.2.0');
  assert.equal(latestOf([{ latest: ' 0.2.0 ' }]), '0.2.0');
  for (const rows of [[], [{ latest: null }], [{ latest: '0.2.0rc1' }], [{}]]) assert.equal(latestOf(rows), null);
  assert.equal(PYPI_JSON, 'https://pypi.org/pypi/motherduck-cdc-flight/json');
});

const run = (...events: Parameters<typeof pypiStep>[1][]): PypiLatch => events.reduce(pypiStep, { state: 'waiting' } as PypiLatch);
const answer = (latest: string | null) => ({ kind: 'answer', latest }) as const;
const GIVE_UP = { kind: 'give_up' } as const;

test('PyPI: the screen gives up after 5 s, and then shows no flag', () => {
  assert.equal(PYPI_GIVE_UP_MS, 5000);
  assert.equal(latchedLatest(run()), null); // still waiting: no flag
  assert.equal(latchedLatest(run(GIVE_UP)), null);
  // a newer release then shows no flag on any source
  assert.equal(sourcePackage(one('0.1.0'), latchedLatest(run(GIVE_UP)))!.newer, null);
});

test('PyPI: an answer after the give-up never turns the flag on mid-page', () => {
  const late = run(GIVE_UP, answer('0.2.0'));
  assert.deepEqual(late, { state: 'gave_up' });
  assert.equal(sourcePackage(one('0.1.0'), latchedLatest(late))!.newer, null);
});

test('PyPI: an answer in time sticks; a give-up after it changes nothing', () => {
  const inTime = run(answer('0.2.0'), GIVE_UP);
  assert.equal(latchedLatest(inTime), '0.2.0');
  assert.equal(sourcePackage(one('0.1.0'), latchedLatest(inTime))!.newer, '0.2.0');
  // the first answer wins: a later one (a re-run) doesn't replace it
  assert.equal(latchedLatest(run(answer('0.2.0'), answer('0.3.0'))), '0.2.0');
  // an error or an unreadable answer in time: no flag, as before
  assert.equal(latchedLatest(run(answer(null), GIVE_UP)), null);
});

test('a partial rollout across sources is one line; sources alike are none', () => {
  const of = (version: string, pkg = version) => sourcePackage([row(version, pkg)], null)!;
  assert.equal(rolloutText(new Map()), null);
  assert.equal(rolloutText(new Map([['a', of('0.7.0')], ['b', of('0.7.0')]])), null);
  assert.equal(
    rolloutText(new Map([['orders', of('0.10.0')], ['billing', of('0.9.0')], ['shop', of('0.10.0')]])),
    'Sources are registered with different packages: 0.9.0 (billing); 0.10.0 (orders, shop)',
  );
  const mixed = sourcePackage([row('0.6.1'), row('0.7.0', '0.7.0', 'ingest')], null)!;
  assert.equal(rolloutText(new Map([['a', of('0.7.0')], ['b', mixed]])), 'Sources are registered with different packages: 0.7.0 (a); mixed (b)');
});

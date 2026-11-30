import { test } from 'node:test';
import assert from 'node:assert/strict';
import { availableLabel, isNewer, latestOf, packageHead, packageText, PYPI_JSON, releaseUrl, sourcePackage, UPGRADE_URL } from './release.ts';

const SHA = '4d8002f0123456789abcdef0123456789abcdef0';
const row = (package_version: string | null, pkg: string | null = package_version) => ({ source_id: 'shop', package: pkg, package_version });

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

test('the approved Source page text', () => {
  assert.equal(packageText(sourcePackage(row('0.1.0'), '0.1.0')!), 'Package 0.1.0');
  assert.equal(packageText(sourcePackage(row('0.1.0', SHA), '0.1.0')!), 'Package 0.1.0 · commit 4d8002f');
  assert.equal(packageText(sourcePackage(row('0.1.0'), '0.2.0')!), 'Package 0.1.0 · 0.2.0 is available');
  assert.equal(packageText(sourcePackage(row('0.1.0', SHA), '0.2.0')!), 'Package 0.1.0 · commit 4d8002f · 0.2.0 is available');
  // PyPI unreadable: the version alone, no flag and no "unknown"
  assert.equal(packageText(sourcePackage(row('0.1.0'), null)!), 'Package 0.1.0');
  assert.equal(UPGRADE_URL, 'https://github.com/motherduckdb/motherduck-pg-cdc-flight/blob/main/docs/upgrading.md');
});

test('a commit already carrying the newer version is not flagged', () => {
  assert.equal(sourcePackage(row('0.2.0', SHA), '0.1.0')!.newer, null);
  assert.equal(sourcePackage(row('0.2.0', SHA), '0.2.0')!.newer, null);
});

test('no flights row or no version: nothing shown', () => {
  assert.equal(sourcePackage(undefined, '0.2.0'), null);
  assert.equal(sourcePackage(row(null), '0.2.0'), null);
  assert.equal(sourcePackage(row('  '), '0.2.0'), null);
});

test("the flag's text and its link: that release's page on PyPI", () => {
  assert.equal(availableLabel('0.2.0'), '0.2.0 is available');
  assert.equal(releaseUrl('0.2.0'), 'https://pypi.org/project/motherduck-pg-cdc-flight/0.2.0/');
  assert.equal(releaseUrl('0.10.1'), 'https://pypi.org/project/motherduck-pg-cdc-flight/0.10.1/');
  // the text before the flag is unchanged
  assert.equal(packageHead(sourcePackage(row('0.1.0', SHA), '0.2.0')!), 'Package 0.1.0 · commit 4d8002f');
});

test("PyPI's answer: a release or nothing", () => {
  assert.equal(latestOf([{ latest: '0.2.0' }]), '0.2.0');
  assert.equal(latestOf([{ latest: ' 0.2.0 ' }]), '0.2.0');
  for (const rows of [[], [{ latest: null }], [{ latest: '0.2.0rc1' }], [{}]]) assert.equal(latestOf(rows), null);
  assert.equal(PYPI_JSON, 'https://pypi.org/pypi/motherduck-pg-cdc-flight/json');
});

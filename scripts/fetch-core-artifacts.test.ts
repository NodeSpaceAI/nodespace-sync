import { describe, expect, test } from 'bun:test';
import { assets, chooseRelease, parseSums, sha256, verify } from './fetch-core-artifacts';

const sum = (bytes: string) => sha256(new TextEncoder().encode(bytes));

describe('assets', () => {
  test('the CLI, the skill installer and its resources, for the triple', () => {
    expect(assets('aarch64-apple-darwin')).toEqual([
      { asset: 'nodespace-aarch64-apple-darwin', kind: 'binary', dest: 'binaries/nodespace-aarch64-apple-darwin' },
      { asset: 'nodespace-skill-installer-aarch64-apple-darwin', kind: 'binary', dest: 'binaries/nodespace-skill-installer-aarch64-apple-darwin' },
      { asset: 'nodespace-skill-installer-resources-aarch64-apple-darwin.tar.gz', kind: 'resources', dest: 'resources/skill' },
    ]);
  });
  test('never the daemon: the Sync daemon replaces core\'s', () => {
    expect(assets('x').some((a) => /^nodespaced/.test(a.asset))).toBe(false);
  });
});

describe('checksums', () => {
  const sums = parseSums(`${sum('cli')}  nodespace-x\n${sum('inst')} *nodespace-skill-installer-x\nnot a line\n`);
  test('parses sha256sum lines, with and without the binary marker', () => {
    expect([...sums.keys()]).toEqual(['nodespace-x', 'nodespace-skill-installer-x']);
  });
  test('accepts the right bytes', () => {
    expect(() => verify('nodespace-x', new TextEncoder().encode('cli'), sums)).not.toThrow();
  });
  test('refuses other bytes and unlisted names', () => {
    expect(() => verify('nodespace-x', new TextEncoder().encode('tampered'), sums)).toThrow('does not match');
    expect(() => verify('nodespace-other', new TextEncoder().encode('cli'), sums)).toThrow('does not list nodespace-other');
  });
});

describe('chooseRelease', () => {
  test('the tag at the pin', () => {
    expect(chooseRelease(undefined, 'v0.3.4')).toEqual({ tag: 'v0.3.4', atPin: true });
  });
  test('a pin that is not at a release tag needs an explicit release, and says it is not the pin', () => {
    expect(() => chooseRelease(undefined, null)).toThrow('not at a release tag');
    expect(() => chooseRelease(undefined, 'some-branch-tag')).toThrow('not at a release tag');
    expect(chooseRelease('v0.3.4', null)).toEqual({ tag: 'v0.3.4', atPin: false });
    expect(chooseRelease('v0.3.4', 'v0.3.4')).toEqual({ tag: 'v0.3.4', atPin: true });
  });
  test('the explicit release must look like a release tag', () => {
    expect(() => chooseRelease('main', null)).toThrow('--release must be a tag');
  });
});

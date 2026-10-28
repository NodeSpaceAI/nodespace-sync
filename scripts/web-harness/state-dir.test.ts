import { afterAll, describe, expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, rmSync, statSync, symlinkSync, writeFileSync, chmodSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';
import { ensureStateDir } from './state-dir';

const root = mkdtempSync(join(tmpdir(), 'sdir-'));
afterAll(() => rmSync(root, { recursive: true, force: true }));

describe('ensureStateDir', () => {
  test('creates a new directory with mode 0700', () => {
    const d = join(root, 'new');
    ensureStateDir(d);
    expect(statSync(d).mode & 0o777).toBe(0o700);
  });
  test('tightens an existing real directory', () => {
    const d = join(root, 'loose');
    mkdirSync(d);
    chmodSync(d, 0o755);
    ensureStateDir(d);
    expect(statSync(d).mode & 0o777).toBe(0o700);
  });
  test('refuses a symbolic link to a directory and leaves the target alone', () => {
    const target = join(root, 'target');
    mkdirSync(target);
    chmodSync(target, 0o755);
    const link = join(root, 'link');
    symlinkSync(target, link);
    expect(() => ensureStateDir(link)).toThrow('not a plain directory');
    expect(statSync(target).mode & 0o777).toBe(0o755);
  });
  test('refuses a regular file', () => {
    const f = join(root, 'file');
    writeFileSync(f, '');
    expect(() => ensureStateDir(f)).toThrow();
  });
});

import { afterAll, describe, expect, test } from 'bun:test';
import { existsSync, mkdirSync, mkdtempSync, rmSync, statSync, symlinkSync, writeFileSync, chmodSync } from 'fs';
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
  test('refuses a symbolic link written with a trailing slash and leaves the target alone', () => {
    const target = join(root, 'slash-target');
    mkdirSync(target);
    chmodSync(target, 0o755);
    const link = join(root, 'slash-link');
    symlinkSync(target, link);
    expect(() => ensureStateDir(`${link}/`)).toThrow('not a plain directory');
    expect(() => ensureStateDir(`${link}//`)).toThrow('not a plain directory');
    expect(statSync(target).mode & 0o777).toBe(0o755);
  });
  test('accepts a nested path under parents this user owns', () => {
    const d = join(root, 'nest', 'inner');
    ensureStateDir(d);
    expect(statSync(d).mode & 0o777).toBe(0o700);
  });
  test('refuses a directory owned by another user (the uid is injectable)', () => {
    const d = join(root, 'theirs');
    mkdirSync(d);
    chmodSync(d, 0o755);
    expect(() => ensureStateDir(d, process.getuid!() + 1)).toThrow('owned by another user');
    expect(statSync(d).mode & 0o777).toBe(0o755);
  });
  test('refuses a parent owned by another user before creating anything under it', () => {
    const parent = join(root, 'planted');
    mkdirSync(parent);
    const child = join(parent, 'state');
    expect(() => ensureStateDir(child, process.getuid!() + 1)).toThrow('a parent of');
    expect(existsSync(child)).toBe(false);
  });
  test('refuses a parent that is a symbolic link planted by another user', () => {
    const real = join(root, 'real-parent');
    mkdirSync(real);
    const link = join(root, 'link-parent');
    symlinkSync(real, link);
    expect(() => ensureStateDir(join(link, 'state'), process.getuid!() + 1)).toThrow('a parent of');
  });
});

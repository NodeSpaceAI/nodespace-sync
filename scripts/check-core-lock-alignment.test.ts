import { describe, expect, test } from 'bun:test';
import { compareLocks, compatible, findMismatches, fixCommands, lockVersions } from './check-core-lock-alignment';

const lock = (pkgs: Record<string, string[]>) =>
  Object.entries(pkgs)
    .flatMap(([name, versions]) => versions.map((v) => `[[package]]\nname = "${name}"\nversion = "${v}"\n`))
    .join('\n');

describe('lockVersions', () => {
  test('keeps only the Tauri family and tonic, with every version of a crate', () => {
    const v = lockVersions(lock({ tauri: ['2.11.2'], 'tauri-utils': ['2.9.2'], tonic: ['0.12.3'], tao: ['0.31.1', '0.35.2'], serde: ['1.0.0'], taoish: ['1.0.0'] }));
    expect([...v.keys()].sort()).toEqual(['tao', 'tauri', 'tauri-utils', 'tonic']);
    expect([...v.get('tao')!].sort()).toEqual(['0.31.1', '0.35.2']);
  });
});

describe('findMismatches', () => {
  test('equal locks have none', () => {
    const l = lockVersions(lock({ tauri: ['2.11.2'], tonic: ['0.12.3'] }));
    expect(findMismatches(l, l)).toEqual([]);
  });
  test('a newer Sync version is reported with core\'s', () => {
    const ours = lockVersions(lock({ tauri: ['2.11.6'], tonic: ['0.12.3'] }));
    const theirs = lockVersions(lock({ tauri: ['2.11.2'], tonic: ['0.12.3'] }));
    expect(findMismatches(ours, theirs)).toEqual([{ name: 'tauri', extra: ['2.11.6'], coreVersions: ['2.11.2'] }]);
  });
  test('a crate only Sync uses is not compared', () => {
    const ours = lockVersions(lock({ 'tauri-plugin-nodespace-sync': ['0.1.0'] }));
    expect(findMismatches(ours, lockVersions(lock({})))).toEqual([]);
  });
  test('a version core also resolves is fine even when core has several', () => {
    const ours = lockVersions(lock({ tao: ['0.35.2'] }));
    const theirs = lockVersions(lock({ tao: ['0.31.1', '0.35.2'] }));
    expect(findMismatches(ours, theirs)).toEqual([]);
  });
  test('compareLocks counts the crates compared', () => {
    const r = compareLocks(lock({ tauri: ['1.0.0'], tonic: ['0.12.3'] }), lock({ tauri: ['1.0.0'], tonic: ['0.12.3'] }));
    expect(r).toEqual({ mismatches: [], compared: 2 });
  });
});

describe('fixCommands', () => {
  test('one cargo update --precise per extra version', () => {
    expect(fixCommands([{ name: 'tauri', extra: ['2.11.6'], coreVersions: ['2.11.2'] }])).toEqual([
      ['cargo', 'update', '-p', 'tauri@2.11.6', '--precise', '2.11.2'],
    ]);
  });
  test('with several core versions the semver-compatible one is the target', () => {
    expect(fixCommands([{ name: 'tao', extra: ['0.35.3'], coreVersions: ['0.31.1', '0.35.2'] }])).toEqual([
      ['cargo', 'update', '-p', 'tao@0.35.3', '--precise', '0.35.2'],
    ]);
  });
  test('no single compatible version means no command', () => {
    expect(fixCommands([{ name: 'x', extra: ['2.0.0'], coreVersions: ['1.0.0'] }])).toEqual([null]);
    // two candidates: guessing one could pick the wrong copy
    expect(fixCommands([{ name: 'x', extra: ['0.35.3'], coreVersions: ['0.35.1', '0.35.2'] }])).toEqual([null]);
  });
  test('compatibility: same major, and for 0.x the same minor', () => {
    expect(compatible('2.11.2', '2.5.0')).toBe(true);
    expect(compatible('0.35.3', '0.35.2')).toBe(true);
    expect(compatible('0.35.3', '0.31.1')).toBe(false);
    expect(compatible('1.0.0', '2.0.0')).toBe(false);
  });
});

// The embedding model gate of scripts/build-sync-app.sh, through the shared functions in pkg-lib.sh
// (ns_stage_model_dir, ns_require_model_in): a release-profile build fails with no real model
// staged, a debug build keeps the placeholder marker. Runs on fake directories only.
import { afterAll, describe, expect, test } from 'bun:test';
import { existsSync, mkdirSync, readdirSync, writeFileSync } from 'fs';
import { join } from 'path';
import { SCRIPTS, cleanupAll, tmp, writeSparse } from './pkg-test-helpers';

afterAll(cleanupAll);

const MODEL = 'nomic-embed-text-v1.5.Q8_0.gguf';

function stage(profile: string, setup: (dir: string) => void = () => {}) {
  const dir = join(tmp('mdl-'), 'models');
  mkdirSync(dir, { recursive: true });
  setup(dir);
  const r = Bun.spawnSync(['bash', '-c', `source "${join(SCRIPTS, 'pkg-lib.sh')}"; ns_stage_model_dir "$1" "$2"`, 'bash', dir, profile]);
  return { status: r.exitCode, err: r.stderr.toString(), files: readdirSync(dir) };
}

describe('ns_stage_model_dir', () => {
  test('release with an empty models directory fails and stages no placeholder', () => {
    const r = stage('release');
    expect(r.status).not.toBe(0);
    expect(r.err).toContain('has no embedding model');
    expect(r.files).toEqual([]);
  });

  test('release with only a leftover placeholder marker fails', () => {
    const r = stage('release', (d) => writeFileSync(join(d, 'NO-MODEL-STAGED.txt'), 'x'));
    expect(r.status).not.toBe(0);
  });

  test('release with a tiny file under the model name fails', () => {
    const r = stage('release', (d) => writeFileSync(join(d, MODEL), 'tiny'));
    expect(r.status).not.toBe(0);
    expect(r.err).toContain('too small');
  });

  test('release with the real-sized model passes and drops a stale marker', () => {
    const r = stage('release', (d) => {
      writeSparse(join(d, MODEL), 100_000_001);
      writeFileSync(join(d, 'NO-MODEL-STAGED.txt'), 'x');
    });
    expect(r.status).toBe(0);
    expect(r.files).toEqual([MODEL]);
  });

  test('debug with no model stages the placeholder marker', () => {
    const r = stage('debug');
    expect(r.status).toBe(0);
    expect(r.files).toEqual(['NO-MODEL-STAGED.txt']);
  });

  test('debug with a model stages no marker and removes a stale one', () => {
    const r = stage('debug', (d) => {
      writeSparse(join(d, MODEL), 100_000_001);
      writeFileSync(join(d, 'NO-MODEL-STAGED.txt'), 'x');
    });
    expect(r.status).toBe(0);
    expect(r.files).toEqual([MODEL]);
  });
});

describe('build-sync-app.sh', () => {
  test('a release build checks the staged model before the long compile', () => {
    const src = Bun.file(join(SCRIPTS, 'build-sync-app.sh'));
    return src.text().then((t) => {
      expect(t.indexOf('ns_require_model_in')).toBeGreaterThan(0);
      expect(t.indexOf('ns_require_model_in')).toBeLessThan(t.indexOf('bun install'));
      expect(t).toContain('ns_stage_model_dir');
      expect(existsSync(join(SCRIPTS, 'pkg-lib.sh'))).toBe(true);
    });
  });
});

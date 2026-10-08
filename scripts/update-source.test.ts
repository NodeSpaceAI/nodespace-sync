// The Sync app has one update source and no frontend update code of its own (ADR-084 section 7,
// ADR-096 section 6): the check, the comparison and the banner are core's, and the app supplies
// only the source (app/src/main.rs `update_source`). The behaviour is tested in
// app/src/update_check_tests.rs; this file holds what a source scan can: the host appears once,
// the extension makes no network call of its own, and the bundle has no other update channel.
import { describe, expect, test } from 'bun:test';
import { readdirSync, readFileSync, statSync } from 'fs';
import { dirname, join } from 'path';

const REPO = dirname(import.meta.dir);
const read = (p: string) => readFileSync(join(REPO, p), 'utf8');

function walk(dir: string): string[] {
  return readdirSync(dir).flatMap((f) => {
    const p = join(dir, f);
    return statSync(p).isDirectory() ? walk(p) : [p];
  });
}

/** Source of the Sync frontend extension, tests excluded. */
const frontend = () =>
  walk(join(REPO, 'app/frontend'))
    .filter((p) => /\.(ts|svelte)$/.test(p) && !/\.test\.ts$/.test(p))
    .map((p) => [p, readFileSync(p, 'utf8')] as const);

/** Network primitives a frontend could use to look for an update itself. */
export const NETWORK = /\b(fetch\s*\(|XMLHttpRequest|WebSocket|EventSource|sendBeacon|plugin-http|plugin:http|plugin-updater|plugin:updater|check_for_update)/;

describe('the update source', () => {
  test('the endpoint and the download page are named once, in app/src/main.rs', () => {
    const main = read('app/src/main.rs');
    expect(main.match(/https:\/\/sync\.nodespace\.ai\/sync\/latest-version/g)).toHaveLength(2); // source + its test
    expect(main).toContain('download_url: Some("https://sync.nodespace.ai/")');
    for (const f of ['app/tauri.conf.json', 'app/Info.sync.plist', 'app/tauri.overlay.json']) {
      expect(read(f)).not.toContain('latest-version');
    }
  });

  test('the Sync frontend makes no network call and runs no update check of its own', () => {
    const files = frontend();
    expect(files.length).toBeGreaterThan(0);
    for (const [path, text] of files) expect(text, path).not.toMatch(NETWORK);
  });

  test('the frontend does not name the update host or a download link', () => {
    for (const [path, text] of frontend()) expect(text, path).not.toMatch(/nodespace\.ai|latest-version/);
  });

  test('the scan sees a fetch, an updater plugin and a core check call (it can fail)', () => {
    expect("await fetch('https://x')").toMatch(NETWORK);
    expect("import '@tauri-apps/plugin-updater'").toMatch(NETWORK);
    expect("invoke('plugin:updater|check')").toMatch(NETWORK);
    expect("invoke('check_for_update_command')").toMatch(NETWORK);
    expect("invoke('plugin:nodespace-sync|current_status')").not.toMatch(NETWORK);
  });

  test('no updater plugin or artifacts are configured in the generated Tauri config', () => {
    const conf = JSON.parse(read('app/tauri.conf.json'));
    expect(conf.plugins?.updater).toBeUndefined();
    expect(conf.bundle.createUpdaterArtifacts).toBeUndefined();
  });
});

import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'fs';
import { join } from 'path';

/**
 * The two-device script must launch the Sync app (the one with the sign-in pill), built by
 * build-sync-app.sh, never core's own app, which has no Sync sign-in.
 */
const ROOT = join(import.meta.dir, '..');
const script = readFileSync(join(ROOT, 'scripts/device-sync.sh'), 'utf8');
const code = script
  .split('\n')
  .filter((l) => !l.trim().startsWith('#'))
  .join('\n');

describe('device-sync.sh launches the Sync app', () => {
  test('the launched binary is nodespace-sync-app in this repo\'s target', () => {
    expect(code).toMatch(/APP_BIN="\$SYNC\/target\/\$PROFILE\/bundle\/macos\/NodeSpace\.app\/Contents\/MacOS\/nodespace-sync-app"/);
  });

  test('the app is built with build-sync-app.sh, not core\'s tauri build', () => {
    expect(code).toContain('scripts/build-sync-app.sh');
    expect(code).not.toContain('bunx tauri build');
  });

  test('core\'s nodespace-app binary is never referenced', () => {
    expect(code).not.toMatch(/nodespace-app\b/);
  });
});

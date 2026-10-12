// Core's real desktop frontend with the Sync extension, in a browser: the same build the Sync app
// ships (core's `bun run build` at the pinned checkout with NODESPACE_EXTENSIONS, production mode, as
// build-sync-app.sh runs it), the Tauri side stood in by tauri-shim.ts. Nothing here starts the app,
// Tauri or a daemon.
import { existsSync, readFileSync, statSync } from 'fs';
import { join } from 'path';
import { REPO, coreApp, pluginSurface } from '../ui-browser/harness';

/** The core revision this repo pins (the first `rev = "..."` of Cargo.toml). */
function pinnedCoreRev(): string {
  const rev = readFileSync(join(REPO, 'Cargo.toml'), 'utf8').match(/rev = "([0-9a-f]{40})"/)?.[1];
  if (!rev) throw new Error('could not read the pinned core revision from Cargo.toml');
  return rev;
}

/**
 * Builds core's frontend with the Sync extension injected, as the release does (production mode:
 * `bun test` sets NODE_ENV=test, which would give Svelte's development build); returns the static
 * site's directory. The core checkout must be at the pin, as build-sync-app.sh requires. The build
 * writes into that checkout (`packages/desktop-app/build`), so two suites must not build in one
 * checkout at the same time.
 */
export async function buildCoreApp(): Promise<string> {
  const app = coreApp();
  const head = Bun.spawnSync(['git', '-C', join(app, '../..'), 'rev-parse', 'HEAD']).stdout.toString().trim();
  const pin = pinnedCoreRev();
  if (head !== pin) throw new Error(`the core checkout is at ${head || '(unknown)'}, not at the pin ${pin}: move it to the pin first`);
  const proc = Bun.spawn(['bun', 'run', 'build'], {
    cwd: app,
    env: { ...process.env, NODE_ENV: 'production', NODESPACE_EXTENSIONS: join(REPO, 'app/frontend/index.ts') },
    stdout: 'pipe',
    stderr: 'pipe'
  });
  const [out, err, code] = await Promise.all([new Response(proc.stdout).text(), new Response(proc.stderr).text(), proc.exited]);
  if (code !== 0) throw new Error(`core's frontend build failed (${code}):\n${(out + err).split('\n').slice(-30).join('\n')}`);
  return join(app, 'build');
}

/** The shim as one script for `page.addInitScript`, with the plugin's command, event, state and reason names. */
export async function buildShim(): Promise<string> {
  const app = coreApp();
  const surface = pluginSurface();
  const result = await Bun.build({
    entrypoints: [join(import.meta.dir, 'tauri-shim.ts')],
    target: 'browser',
    format: 'iife',
    define: {
      __REGISTERED__: JSON.stringify(surface.commands),
      __EVENTS__: JSON.stringify(surface.events),
      __STATES__: JSON.stringify(surface.states),
      __REASONS__: JSON.stringify(surface.reasons)
    },
    plugins: [
      {
        // Tauri's JS API comes from the core checkout, the version core's frontend is built with.
        name: 'core-tauri-api',
        setup(build) {
          build.onResolve({ filter: /^@tauri-apps\/api/ }, (args) => ({ path: Bun.resolveSync(args.path, app) }));
        }
      }
    ]
  });
  if (!result.success) throw new Error(`the Tauri shim did not build:\n${result.logs.join('\n')}`);
  return result.outputs[0].text();
}

/** Serves a built site on a free port; unknown paths get index.html, as the app's single page does. */
export function serveSite(dir: string) {
  const server = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    fetch(req) {
      const path = decodeURIComponent(new URL(req.url).pathname);
      let file = join(dir, path);
      if (!file.startsWith(dir) || !existsSync(file) || statSync(file).isDirectory()) file = join(dir, 'index.html');
      return new Response(Bun.file(file));
    }
  });
  return { url: `http://127.0.0.1:${server.port}/`, stop: () => server.stop(true) };
}

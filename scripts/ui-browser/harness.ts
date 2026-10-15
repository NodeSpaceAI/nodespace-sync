// Builds the harness page with core's own toolchain (vite, svelte, tailwind from the pinned core
// checkout's node_modules) and serves it. Nothing here starts the app, the daemon or Tauri.
//
// The checkout is NODESPACE_CORE_DIR, default <repo>/.core (see README: "The desktop app").
// `bun install --ignore-scripts` must have run in it.
import { existsSync, readFileSync } from 'fs';
import { dirname, join } from 'path';
import { pathToFileURL } from 'url';
import { registeredCommands } from '../lib/plugin-commands';

export const REPO = join(import.meta.dir, '..', '..');
export const HARNESS = import.meta.dir;

export function coreApp(): string {
  const core = process.env.NODESPACE_CORE_DIR ?? join(REPO, '.core');
  const app = join(core, 'packages/desktop-app');
  if (!existsSync(join(app, 'src/lib/extension-api/ui.ts'))) {
    throw new Error(`No core checkout at ${core} (set NODESPACE_CORE_DIR, or see the README's "The desktop app" for .core).`);
  }
  if (!existsSync(join(core, 'node_modules'))) throw new Error(`Run 'bun install --ignore-scripts' in ${core} first.`);
  return app;
}

/** The plugin's registered commands and event names, read from its own sources. */
export function pluginSurface() {
  const commands = registeredCommands(readFileSync(join(REPO, 'app/plugin/build.rs'), 'utf8'));
  const rs = readFileSync(join(REPO, 'app/plugin/src/commands.rs'), 'utf8');
  const event = (name: string) => rs.match(new RegExp(`pub const ${name}: &str = "([^"]+)"`))?.[1] ?? '';
  const proto = readFileSync(join(REPO, 'nodespaced-sync/proto/nodespace_sync.proto'), 'utf8');
  const block = proto.split('enum State {')[1]?.split('}')[0] ?? '';
  const states: Record<string, number> = {};
  for (const m of block.matchAll(/^\s*([A-Z_]+)\s*=\s*(\d+);/gm)) states[m[1]] = Number(m[2]);
  if (!states.AUTH_REQUIRED) throw new Error('could not read the daemon states from the proto');
  const reasonBlock = proto.split('enum Reason {')[1]?.split('}')[0] ?? '';
  const reasons: Record<string, number> = {};
  for (const m of reasonBlock.matchAll(/^\s*([A-Z_]+)\s*=\s*(\d+);/gm)) reasons[m[1]] = Number(m[2]);
  if (reasons.REASON_UNSPECIFIED !== 0) throw new Error('could not read the daemon reasons from the proto');
  return { commands, states, reasons, events: { status: event('STATUS_EVENT'), conflict: event('CONFLICT_EVENT') } };
}

/**
 * The Sync frontend sits outside core's tree, so `svelte` does not resolve from it. One alias
 * per entry of svelte's `exports` map, taking the browser condition, points each at core's copy.
 */
function svelteAliases(app: string) {
  const pkgPath = Bun.resolveSync('svelte/package.json', app);
  const root = dirname(pkgPath);
  const exports = JSON.parse(readFileSync(pkgPath, 'utf8')).exports as Record<string, unknown>;
  const pick = (target: unknown): string | null => {
    if (typeof target === 'string') return target;
    if (target && typeof target === 'object') {
      const t = target as Record<string, unknown>;
      for (const condition of ['browser', 'import', 'default']) {
        const found = t[condition] === undefined ? null : pick(t[condition]);
        if (found) return found;
      }
    }
    return null;
  };
  const aliases: { find: string | RegExp; replacement: string }[] = [];
  for (const [key, target] of Object.entries(exports)) {
    const file = pick(target);
    if (!file || key.includes('*') || key === './package.json') continue;
    aliases.push({ find: new RegExp(`^svelte${key.slice(1).replace(/[/.]/g, '\\$&')}$`), replacement: join(root, file) });
  }
  return aliases;
}

/** `bridge`: 'mock' (default, the browser simulation) or 'switch' (web mode: the HTTP bridge, or the mock with ?bridge=mock). */
export async function buildHarness(outDir: string, options: { bridge?: 'mock' | 'switch' } = {}): Promise<void> {
  const app = coreApp();
  const esm = async (id: string) => import(pathToFileURL(Bun.resolveSync(id, app)).href);
  const { build } = await esm('vite');
  const { svelte, vitePreprocess } = await esm('@sveltejs/vite-plugin-svelte');
  const tailwind = (await esm('tailwindcss')).default;
  const autoprefixer = (await esm('autoprefixer')).default;
  const coreTailwind = (await import(pathToFileURL(join(app, 'tailwind.config.js')).href)).default;
  const surface = pluginSurface();
  if (!surface.events.status || !surface.events.conflict) throw new Error('could not read the plugin event names from commands.rs');

  await build({
    root: HARNESS,
    base: './',
    logLevel: 'warn',
    configFile: false,
    plugins: [
      svelte({ configFile: false, preprocess: vitePreprocess() })
    ],
    define: { __REGISTERED__: JSON.stringify(surface.commands), __EVENTS__: JSON.stringify(surface.events), __STATES__: JSON.stringify(surface.states), __REASONS__: JSON.stringify(surface.reasons) },
    resolve: {
      alias: [
        ...svelteAliases(app),
        { find: '$lib', replacement: join(app, 'src/lib') },
        // The bare entry pulls in core's whole node store; the simulation answers the node lookups from the page.
        { find: /^@nodespace\/extension-api$/, replacement: join(HARNESS, 'extension-api-stub.ts') },
        { find: '@nodespace/extension-api/ui', replacement: join(app, 'src/lib/extension-api/ui.ts') },
        { find: '@tauri-apps/api/core', replacement: join(HARNESS, options.bridge === 'switch' ? 'bridge.ts' : 'tauri-mock.ts') },
        { find: '@tauri-apps/api/event', replacement: join(HARNESS, options.bridge === 'switch' ? 'bridge.ts' : 'tauri-mock.ts') },
        { find: '@core-app-css', replacement: join(app, 'src/app.css') }
      ]
    },
    css: {
      postcss: {
        plugins: [
          // Core's tokens and theme (core's own build also scans extension content through
          // extensionContentGlobs; this harness does not exercise that glob logic), scanning core's components and the Sync frontend for classes.
          tailwind({ ...coreTailwind, content: [join(app, 'src/**/*.{html,js,svelte,ts}'), join(REPO, 'app/frontend/**/*.svelte')] }),
          autoprefixer()
        ]
      }
    },
    build: { outDir, emptyOutDir: true, target: 'es2022', minify: false }
  });
}

/** Serves a built harness directory on a free port. */
export function serve(dir: string) {
  const server = Bun.serve({
    port: 0,
    fetch(req) {
      const path = new URL(req.url).pathname;
      const file = Bun.file(join(dir, path === '/' ? 'index.html' : path));
      return file.exists().then((ok) => (ok ? new Response(file) : new Response('not found', { status: 404 })));
    }
  });
  return { url: `http://localhost:${server.port}/`, stop: () => server.stop(true) };
}

if (import.meta.main) {
  const out = process.argv[2];
  if (!out) throw new Error('usage: bun scripts/ui-browser/harness.ts <outDir>');
  await buildHarness(out);
  console.log(`harness built in ${out}`);
}

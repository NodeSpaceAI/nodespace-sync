#!/usr/bin/env bun
/**
 * Type-checks the Sync frontend (app/frontend) inside core's frontend project with
 * `svelte-check`, against the host API of the pinned core checkout.
 *
 *   bun scripts/svelte-check-sync-frontend.ts [<core-checkout>]      (default: <repo>/.core)
 *
 * Why this exists: the Vite build and the unit tests both accept a Sync component whose props
 * do not match the contribution type core declares; `svelte-check` is what catches it. Core's
 * own `quality:check` covers core's `src` only, and the Sync files live outside core's tree, so
 * their imports of `svelte`, `@tauri-apps/api` and `vitest` do not resolve from there. This
 * script writes a temporary tsconfig in core's desktop-app directory that extends core's
 * own, maps those packages to core's `node_modules` and includes the Sync files, runs
 * svelte-check on it and removes it. Needs core's `bun install` and `svelte-kit sync` to have
 * run (the frontend build does the latter).
 */
import { existsSync, readFileSync, rmSync, writeFileSync } from 'fs';
import { dirname, join, relative, resolve } from 'path';

const REPO = dirname(import.meta.dir);
export const CONFIG_NAME = 'tsconfig.sync-check.json';
/** Packages the Sync frontend may import, resolved from core's node_modules. */
export const BORROWED = ['@tauri-apps/api', 'svelte', 'vitest', '@testing-library/svelte'];

type Json = Record<string, any>;

/**
 * The check's tsconfig. `appDir` is core's desktop-app directory (where it is written),
 * `kit` the parsed `.svelte-kit/tsconfig.json`, `syncFrontend` the Sync frontend directory.
 * TypeScript does not merge `paths` or `include` across `extends`, so SvelteKit's paths are
 * restated, re-based from the .svelte-kit directory to `appDir`.
 */
export function buildTsconfig(appDir: string, kit: Json, syncFrontend: string, modulesDir = join(appDir, 'node_modules')): Json {
  const kitDir = join(appDir, '.svelte-kit');
  const rebase = (p: string) => {
    const r = relative(appDir, resolve(kitDir, p));
    return r.startsWith('./') || r.startsWith('../') ? r : `./${r}`;
  };
  const paths: Record<string, string[]> = {};
  for (const [name, targets] of Object.entries<string[]>(kit.compilerOptions?.paths ?? {})) paths[name] = targets.map(rebase);
  const modules = rebase(relative(kitDir, modulesDir));
  for (const pkg of BORROWED) {
    paths[pkg] = [`${modules}/${pkg}`];
    paths[`${pkg}/*`] = [`${modules}/${pkg}/*`];
  }
  const frontend = relative(appDir, syncFrontend);
  return {
    extends: './tsconfig.json',
    compilerOptions: { paths },
    include: [
      'src/vite-env.d.ts',
      'src/app.d.ts',
      'src/tests/types/globals.d.ts',
      'src/tests/types/vitest-env.d.ts',
      `${frontend}/**/*.ts`,
      `${frontend}/**/*.svelte`,
    ],
  };
}

if (import.meta.main) {
  const core = resolve(process.argv[2] ?? join(REPO, '.core'));
  const appDir = join(core, 'packages/desktop-app');
  const kitConfig = join(appDir, '.svelte-kit/tsconfig.json');
  if (!existsSync(kitConfig)) {
    // SvelteKit's generated tsconfig; the frontend build writes it too, but this check must not
    // depend on the build having run.
    const sync = Bun.spawnSync(['bunx', 'svelte-kit', 'sync'], { cwd: appDir, stdout: 'inherit', stderr: 'inherit' });
    if (sync.exitCode !== 0 || !existsSync(kitConfig)) {
      console.error(`error: could not generate ${kitConfig} (\`bunx svelte-kit sync\` in ${appDir}); did core's \`bun install\` run?`);
      process.exit(2);
    }
  }
  // With bun workspaces core's node_modules sits at the repository root.
  const modulesDir = existsSync(join(appDir, 'node_modules/svelte')) ? join(appDir, 'node_modules') : join(core, 'node_modules');
  const config = buildTsconfig(appDir, JSON.parse(readFileSync(kitConfig, 'utf8')), join(REPO, 'app/frontend'), modulesDir);
  const file = join(appDir, CONFIG_NAME);
  writeFileSync(file, JSON.stringify(config, null, 2));
  if (process.env.SYNC_CHECK_KEEP) console.log(file);
  let code = 1;
  try {
    const p = Bun.spawnSync(['bunx', 'svelte-check', '--tsconfig', CONFIG_NAME, '--threshold', 'warning'], {
      cwd: appDir,
      stdout: 'inherit',
      stderr: 'inherit',
      env: { ...process.env, BROWSERSLIST_IGNORE_OLD_DATA: '1' },
    });
    code = p.exitCode ?? 1;
  } finally {
    // process.exit() inside the try would skip this: exit after it.
    rmSync(file, { force: true });
  }
  process.exit(code);
}

#!/usr/bin/env bun
/**
 * The Sync frontend (app/frontend) may import only the host API `@nodespace/extension-api`
 * (and its `/ui` and `/testing` entries), `@tauri-apps/api`, `svelte`, `vitest` in test files,
 * and its own relative files (ADR-082 section 3.1 and 3.6). Core's lint covers core's own
 * `src` only, so the boundary for extension code is held here (ADR-082 section 3 puts the
 * extension lint boundary in nodespace-sync's build).
 *
 *   bun scripts/check-sync-frontend-imports.ts [<frontend-root>]   (default: <repo>/app/frontend)
 *
 * The pre-push gate (scripts/test-gate.ts), the app build, the canary and `check:app-frontend` run it.
 */
import { readdirSync, readFileSync, statSync } from 'fs';
import { dirname, join, relative, resolve, isAbsolute, sep } from 'path';

export const ALLOWED = [
  /^@nodespace\/extension-api(\/ui|\/testing)?$/,
  /^@tauri-apps\/api(\/.*)?$/,
  /^svelte(\/.*)?$/,
];
/** Relative specifiers are allowed only while they resolve inside the frontend root. */
const RELATIVE = /^\.{1,2}(\/|$)/;
export const TEST_ONLY = [/^vitest$/];

function walk(dir: string): string[] {
  return readdirSync(dir).flatMap((f) => {
    const p = join(dir, f);
    return statSync(p).isDirectory() ? walk(p) : /\.(ts|svelte)$/.test(f) ? [p] : [];
  });
}

/** Every import specifier in `source`: static, side-effect, dynamic and re-export forms. */
export function importSpecifiers(source: string): string[] {
  const specs: string[] = [];
  for (const m of source.matchAll(/(?:\bfrom|\bimport\s*\(|\bimport)\s*['"]([^'"]+)['"]/g)) specs.push(m[1]);
  for (const m of source.matchAll(/\bvi\.mock\(\s*['"]([^'"]+)['"]/g)) specs.push(m[1]);
  return specs;
}

export function violations(root: string): string[] {
  const bad: string[] = [];
  for (const file of walk(root)) {
    const isTest = /\.test\.ts$/.test(file);
    for (const spec of importSpecifiers(readFileSync(file, 'utf8'))) {
      if (RELATIVE.test(spec)) {
        const rel = relative(resolve(root), resolve(dirname(file), spec));
        if (rel === '..' || rel.startsWith('..' + sep) || isAbsolute(rel)) bad.push(`${file}: import of '${spec}' resolves outside the frontend root`);
        continue;
      }
      if (ALLOWED.some((r) => r.test(spec)) || (isTest && TEST_ONLY.some((r) => r.test(spec)))) continue;
      bad.push(`${file}: import of '${spec}' is outside the allowed set`);
    }
  }
  return bad;
}

if (import.meta.main) {
  const root = process.argv[2] ?? join(dirname(import.meta.dir), 'app/frontend');
  const bad = violations(root);
  for (const b of bad) console.error(b);
  if (bad.length === 0) console.log('the Sync frontend imports only the extension API, @tauri-apps/api and svelte');
  process.exit(bad.length ? 1 : 0);
}

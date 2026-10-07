#!/usr/bin/env bun
// Spike #531: the Sync frontend may import only @nodespace/extension-api (and its
// /ui, /testing entries), @tauri-apps/api, svelte, vitest (tests only) and its own
// relative files (ADR-082 section 3.1 and 3.6). Core's lint covers core's own src only,
// so this check lives here.
import { readdirSync, readFileSync, statSync } from 'fs';
import { join, dirname } from 'path';

const ROOT = join(dirname(import.meta.dir), 'app/frontend');
const ALLOWED = [/^@nodespace\/extension-api(\/ui|\/testing)?$/, /^@tauri-apps\/api(\/.*)?$/, /^svelte(\/.*)?$/, /^\.{1,2}\//];
const TEST_ONLY = [/^vitest$/];
let bad = 0;
function walk(dir: string): string[] {
  return readdirSync(dir).flatMap((f) => {
    const p = join(dir, f);
    return statSync(p).isDirectory() ? walk(p) : /\.(ts|svelte)$/.test(f) ? [p] : [];
  });
}
for (const file of walk(ROOT)) {
  const isTest = /\.test\.ts$/.test(file);
  for (const m of readFileSync(file, 'utf8').matchAll(/(?:from|import\()\s*['"]([^'"]+)['"]/g)) {
    const spec = m[1];
    if (ALLOWED.some((r) => r.test(spec)) || (isTest && TEST_ONLY.some((r) => r.test(spec)))) continue;
    console.error(`${file}: import of '${spec}' is outside the allowed set`);
    bad++;
  }
}
process.exit(bad ? 1 : 0);

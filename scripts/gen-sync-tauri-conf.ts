#!/usr/bin/env bun
/**
 * Spike #531: generate app/tauri.conf.json = core's tauri.conf.json at the pinned
 * core checkout + app/tauri.overlay.json (ADR-082 section 1a).
 *
 * Merge rules: objects merge recursively, scalars are replaced, the arrays
 * `bundle.externalBin` and `bundle.resources` are appended to, any other array in
 * the overlay is refused, and anything under `app.security` is refused.
 * `x-overlay.removeExternalBin` names core sidecars the Sync app must not ship
 * (core's own daemon). `build.frontendDist` points at the frontend built in the
 * core checkout at <repo>/.core; `build.beforeBuildCommand` is cleared.
 *
 * Usage: bun scripts/gen-sync-tauri-conf.ts <core-checkout>
 * It also fails unless the checkout's HEAD is the rev every core pin in this repo names.
 */
import { readFileSync, writeFileSync } from 'fs';
import { dirname, join, relative, resolve } from 'path';
import { $ } from 'bun';

const REPO = dirname(import.meta.dir);
const core = resolve(process.argv[2] ?? '');
if (!process.argv[2]) throw new Error('usage: gen-sync-tauri-conf.ts <core-checkout>');

// 1. One pin: every manifest's core git rev must be the same, and be the checkout's HEAD.
const manifests = ['Cargo.toml', 'nodespaced-sync/Cargo.toml', 'app/Cargo.toml'];
const revs = new Set<string>();
for (const m of manifests) {
  for (const hit of readFileSync(join(REPO, m), 'utf8').matchAll(/nodespace-core\.git", rev = "([0-9a-f]{40})"/g)) {
    revs.add(hit[1]);
  }
}
if (revs.size !== 1) throw new Error(`core pins disagree: ${[...revs].join(', ')}`);
const [pin] = [...revs];
const head = (await $`git -C ${core} rev-parse HEAD`.text()).trim();
if (head !== pin) throw new Error(`core checkout HEAD ${head} is not the pinned rev ${pin}`);

// 2. Merge.
type Json = Record<string, any>;
const base: Json = JSON.parse(readFileSync(join(core, 'packages/desktop-app/src-tauri/tauri.conf.json'), 'utf8'));
const overlay: Json = JSON.parse(readFileSync(join(REPO, 'app/tauri.overlay.json'), 'utf8'));
const APPEND = new Set(['bundle.externalBin', 'bundle.resources']);
if (overlay.app?.security !== undefined) throw new Error('the overlay may not touch app.security');
const removed: string[] = overlay['x-overlay']?.removeExternalBin ?? [];
delete overlay['x-overlay'];

function merge(into: Json, from: Json, path: string): void {
  for (const [k, v] of Object.entries(from)) {
    const here = path ? `${path}.${k}` : k;
    if (Array.isArray(v)) {
      if (!APPEND.has(here)) throw new Error(`overlay array ${here} is not appendable`);
      into[k] = [...(into[k] ?? []), ...v.filter((x) => !(into[k] ?? []).includes(x))];
    } else if (v && typeof v === 'object') {
      into[k] ??= {};
      merge(into[k], v, here);
    } else {
      into[k] = v;
    }
  }
}
merge(base, overlay, '');
base.bundle.externalBin = base.bundle.externalBin.filter((b: string) => !removed.includes(b));
base.build.beforeBuildCommand = '';
// The pinned checkout lives at <repo>/.core (a clone or a symlink; gitignored), so the
// generated file is the same on every machine and can be committed.
base.build.frontendDist = '../.core/packages/desktop-app/build';

writeFileSync(join(REPO, 'app/tauri.conf.json'), JSON.stringify(base, null, 2) + '\n');
console.log(`generated app/tauri.conf.json from core ${pin.slice(0, 9)}; externalBin = ${JSON.stringify(base.bundle.externalBin)}`);

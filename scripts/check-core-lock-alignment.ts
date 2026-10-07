#!/usr/bin/env bun
// Spike #531 (ADR-082 section 4.6): the Sync app must resolve the same tauri and tonic
// versions as core's Cargo.lock at the pinned rev, so the app is never built on a
// release of either that core has not run. Compares the tauri family (tauri*, wry,
// tao, muda, tray-icon) and tonic of this repo's Cargo.lock with the core checkout's.
//
// Usage: bun scripts/check-core-lock-alignment.ts <core-checkout> [sync Cargo.lock]
import { readFileSync } from 'fs';
import { dirname, join, resolve } from 'path';

const core = resolve(process.argv[2] ?? '');
if (!process.argv[2]) throw new Error('usage: check-core-lock-alignment.ts <core-checkout> [lockfile]');
const syncLock = process.argv[3] ?? join(dirname(import.meta.dir), 'Cargo.lock');
const FAMILY = /^(tauri|wry$|tao$|muda$|tray-icon$|tonic$)/;

function versions(path: string): Map<string, Set<string>> {
  const out = new Map<string, Set<string>>();
  for (const block of readFileSync(path, 'utf8').split('[[package]]').slice(1)) {
    const name = block.match(/^name = "(.+)"/m)?.[1];
    const version = block.match(/^version = "(.+)"/m)?.[1];
    if (name && version && FAMILY.test(name)) (out.get(name) ?? out.set(name, new Set()).get(name)!).add(version);
  }
  return out;
}
const ours = versions(syncLock);
const theirs = versions(join(core, 'Cargo.lock'));
let bad = 0;
for (const [name, ver] of ours) {
  const core_ver = theirs.get(name);
  if (!core_ver) continue; // a crate core does not use
  const extra = [...ver].filter((v) => !core_ver.has(v));
  if (extra.length) {
    console.error(`${name}: sync resolves ${[...ver].join(', ')}, core's lock has ${[...core_ver].join(', ')}`);
    bad++;
  }
}
console.log(bad ? `${bad} crate(s) differ from core's lock` : `tauri family and tonic match core's Cargo.lock (${ours.size} crates checked)`);
process.exit(bad ? 1 : 0);

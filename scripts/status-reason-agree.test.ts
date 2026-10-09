import { describe, expect, test } from 'bun:test';
import { readdirSync, readFileSync, statSync } from 'fs';
import { join } from 'path';
import { STATUS_REASONS } from '../app/frontend/account';

/**
 * The typed status reason has four homes: the proto enum (`SyncStatusEvent.Reason`), the daemon
 * that sets it, the plugin that forwards its name, and the frontend that acts on it. They must
 * agree, and the frontend must not go back to matching the daemon's display text.
 */
const ROOT = join(import.meta.dir, '..');
const read = (p: string) => readFileSync(join(ROOT, p), 'utf8');

function walk(dir: string): string[] {
  return readdirSync(dir).flatMap((f) => {
    const p = join(dir, f);
    return statSync(p).isDirectory() ? walk(p) : [p];
  });
}

/** The reasons the proto defines, in order, with their numbers. */
export function protoReasons(proto: string): [string, number][] {
  const block = proto.split('enum Reason {')[1]?.split('}')[0];
  if (block === undefined) throw new Error('the proto has no SyncStatusEvent.Reason enum');
  return [...block.matchAll(/^\s*([A-Z_]+)\s*=\s*(\d+);/gm)].map((m) => [m[1], Number(m[2])]);
}

const proto = protoReasons(read('nodespaced-sync/proto/nodespace_sync.proto'));
const frontendSources = walk(join(ROOT, 'app/frontend'))
  .filter((p) => /\.(ts|svelte)$/.test(p) && !/\.test\.ts$/.test(p))
  .map((p) => [p.slice(ROOT.length + 1), readFileSync(p, 'utf8')] as const);
const daemonSources = walk(join(ROOT, 'nodespaced-sync/src'))
  .filter((p) => p.endsWith('.rs'))
  // Production code only: everything before the file's test module.
  .map((p) => [p.slice(ROOT.length + 1), readFileSync(p, 'utf8').split(/#\[cfg\(test\)\]\s*mod tests/)[0]] as const);

const camel = (name: string) =>
  name
    .toLowerCase()
    .split('_')
    .map((w) => w[0].toUpperCase() + w.slice(1))
    .join('');

describe('the typed status reason agrees across proto, daemon, plugin and frontend', () => {
  test('the proto starts with the unspecified reason and numbers them consecutively', () => {
    expect(proto[0]).toEqual(['REASON_UNSPECIFIED', 0]);
    expect(proto.map(([, n]) => n)).toEqual(proto.map((_, i) => i));
  });

  test('the frontend lists exactly the proto reasons, in the proto order', () => {
    expect([...STATUS_REASONS]).toEqual(proto.map(([name]) => name));
  });

  test('the daemon sets every reason but the unspecified one', () => {
    const unset: string[] = [];
    for (const [name] of proto.slice(1)) {
      const used = daemonSources.some(([, src]) => new RegExp(`Reason::${camel(name)}\\b`).test(src));
      if (!used) unset.push(name);
    }
    expect(unset).toEqual([]);
  });

  test('the plugin sends the reason number and its proto name in the status', () => {
    const commands = read('app/plugin/src/commands.rs');
    expect(commands).toContain('pub reason: i32,');
    expect(commands).toContain('pub reason_name: String,');
    expect(commands).toContain('Reason::try_from(event.reason)');
    // The frontend reads the same two fields.
    const account = read('app/frontend/account.ts');
    expect(account).toContain('reason: number;');
    expect(account).toContain('reason_name: string;');
  });

  test('the frontend acts on every reason it names, and every one of them is in the proto', () => {
    const names = new Set(proto.map(([name]) => name));
    const mentioned = new Set<string>();
    for (const [file, src] of frontendSources) {
      for (const m of src.matchAll(/reason_name\s*(?:===|!==)\s*'([A-Z_]+)'/g)) {
        expect(names.has(m[1]), `${file} compares the reason with '${m[1]}', which the proto does not define`).toBe(true);
        mentioned.add(m[1]);
      }
      for (const m of src.matchAll(/case '([A-Z_]+)':/g)) if (names.has(m[1])) mentioned.add(m[1]);
      for (const m of src.matchAll(/^\s*(BIND_[A-Z_]+):/gm)) mentioned.add(m[1]);
    }
    expect(proto.slice(1).filter(([name]) => !mentioned.has(name))).toEqual([]);
  });

  test('the frontend never decides anything from the daemon text', () => {
    const offenders: string[] = [];
    for (const [file, src] of frontendSources) {
      const code = src.replace(/\/\*[\s\S]*?\*\//g, '').replace(/^\s*\/\/.*$/gm, '');
      for (const bad of [/\bdetail\.(?:startsWith|endsWith|includes|match|search|toLowerCase|toUpperCase|trim)\(/, /\bdetail\s*(?:===|!==|==)\s*['"`A-Za-z]/, /\.detail\.(?:startsWith|includes)\(/, /\bBIND_FAILURES\[[^\]]*\]\s*===\s*detail/]) {
        if (bad.test(code)) offenders.push(`${file}: ${bad}`);
      }
    }
    expect(offenders).toEqual([]);
  });

  test('the scanner reads the proto block', () => {
    expect(protoReasons('enum Reason {\n  A_B = 0;\n  C = 1;\n}')).toEqual([['A_B', 0], ['C', 1]]);
  });
});

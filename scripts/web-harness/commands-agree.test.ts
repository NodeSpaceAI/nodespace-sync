import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'fs';
import { join } from 'path';
import { registeredCommands } from '../lib/plugin-commands';
import { COMMANDS } from './commands';

/**
 * The bridge must serve exactly the commands the plugin registers: one it lacks would fail in the browser
 * only at the moment the person clicks, one it invents would be an endpoint the app does not have. The
 * registered list is read from the plugin's build.rs `COMMANDS` (the single source scripts/plugin-commands-agree.test.ts uses).
 */
const ROOT = join(import.meta.dir, '..', '..');
const registered = registeredCommands(readFileSync(join(ROOT, 'app/plugin/build.rs'), 'utf8'));

describe('the web bridge and the plugin agree on the commands', () => {
  test('every registered plugin command has a bridge handler', () => {
    expect(registered.filter((c) => !Object.hasOwn(COMMANDS, c))).toEqual([]);
  });
  test('the bridge has no handler for a command the plugin does not register', () => {
    expect(Object.keys(COMMANDS).filter((c) => !registered.includes(c))).toEqual([]);
  });
  test('the argument keys match the plugin command signatures (camelCase of the Rust parameters)', () => {
    const camel = (s: string) => s.replace(/_([a-z])/g, (_, c) => c.toUpperCase());
    const src = ['commands', 'people', 'collections', 'workspaces', 'chat_sync', 'saved_copies', 'refused', 'uninstall'].map((f) => readFileSync(join(ROOT, `app/plugin/src/${f}.rs`), 'utf8')).join('\n');
    let checked = 0;
    for (const name of registered) {
      const m = new RegExp(`pub async fn ${name}<R: Runtime>\\(([^)]*)\\)`).exec(src);
      expect(m, `${name} is not a pub async fn in app/plugin/src`).not.toBeNull();
      const params = [...m![1].matchAll(/(\w+): (?!AppHandle)[^,]+/g)].map((p) => camel(p[1])).sort();
      expect(Object.keys(COMMANDS[name].args).sort(), name).toEqual(params);
      checked++;
    }
    expect(checked).toBe(registered.length);
  });
  test('the browser simulation expects the same argument keys as the bridge declares', () => {
    const mock = readFileSync(join(ROOT, 'scripts/ui-browser/tauri-mock.ts'), 'utf8');
    const block = /const ARG_KEYS[^{]*\{([^}]*)\}/.exec(mock)![1];
    const mockKeys: Record<string, string> = {};
    for (const m of block.matchAll(/(\w+):\s*'([^']*)'/g)) mockKeys[m[1]] = m[2];
    const declared: Record<string, string> = {};
    for (const [name, c] of Object.entries(COMMANDS)) if (Object.keys(c.args).length) declared[name] = Object.keys(c.args).sort().join(',');
    expect(mockKeys).toEqual(declared);
  });
});

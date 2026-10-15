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
    const src = ['commands', 'people', 'collections', 'workspaces', 'chat_sync', 'saved_copies', 'uninstall'].map((f) => readFileSync(join(ROOT, `app/plugin/src/${f}.rs`), 'utf8')).join('\n');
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
});

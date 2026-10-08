import { describe, expect, test } from 'bun:test';
import { readdirSync, readFileSync, statSync } from 'fs';
import { join } from 'path';

/**
 * The plugin command names the frontend invokes must be commands the plugin registers. A
 * frontend call to a command the plugin does not have fails at run time with "command not
 * found", and the account card hides that (it degrades silently when the workspace line
 * cannot be read), so the drift is invisible until someone looks. The registered list is read
 * from ONE place, the plugin's build.rs `COMMANDS` (which the plugin's own tests hold equal to
 * its invoke handler and its default permission set).
 */
const ROOT = join(import.meta.dir, '..');

function walk(dir: string): string[] {
  return readdirSync(dir).flatMap((f) => {
    const p = join(dir, f);
    return statSync(p).isDirectory() ? walk(p) : [p];
  });
}

/** The commands the plugin registers, from build.rs. */
export function registeredCommands(buildRs: string): string[] {
  const list = buildRs.split('const COMMANDS: &[&str] = &[')[1]?.split('];')[0];
  if (list === undefined) throw new Error('build.rs has no COMMANDS list');
  return [...list.matchAll(/"([a-z_]+)"/g)].map((m) => m[1]);
}

/**
 * The plugin commands a frontend source invokes: `${PLUGIN}|name` (the wrapper's template) and
 * a literal `plugin:nodespace-sync|name`.
 */
export function invokedCommands(source: string): string[] {
  const names = [...source.matchAll(/\$\{PLUGIN\}\|([A-Za-z0-9_]+)/g)].map((m) => m[1]);
  for (const m of source.matchAll(/plugin:nodespace-sync\|([A-Za-z0-9_]+)/g)) names.push(m[1]);
  return names;
}

const frontendSources = () =>
  walk(join(ROOT, 'app/frontend'))
    .filter((p) => /\.(ts|svelte)$/.test(p) && !/\.test\.ts$/.test(p))
    .map((p) => [p, readFileSync(p, 'utf8')] as const);

describe('the frontend and the plugin agree on the command names', () => {
  const registered = registeredCommands(readFileSync(join(ROOT, 'app/plugin/build.rs'), 'utf8'));

  test('every plugin command the frontend invokes is registered by the plugin', () => {
    const unknown: string[] = [];
    let found = 0;
    for (const [file, source] of frontendSources()) {
      for (const name of invokedCommands(source)) {
        found++;
        if (!registered.includes(name)) unknown.push(`${file.slice(ROOT.length + 1)} invokes '${name}'`);
      }
    }
    expect(found).toBeGreaterThan(10);
    expect(unknown).toEqual([]);
  });

  test('the frontend wraps the workspace discovery command', () => {
    const all = frontendSources().flatMap(([, s]) => invokedCommands(s));
    expect(all).toContain('list_workspaces');
    expect(registered).toContain('list_workspaces');
  });

  test('the scanner reads both spellings and the registered list', () => {
    expect(invokedCommands("invoke(`${PLUGIN}|a_b`); invoke('plugin:nodespace-sync|c')")).toEqual(['a_b', 'c']);
    expect(registeredCommands('const COMMANDS: &[&str] = &[\n    "x_y",\n    "z",\n];')).toEqual(['x_y', 'z']);
  });
});

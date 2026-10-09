// Shared by the plugin-command drift guard and the browser simulation's mock bridge.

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


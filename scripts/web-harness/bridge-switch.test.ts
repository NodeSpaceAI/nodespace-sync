// The web-mode page picks its Tauri bridge at run time (scripts/ui-browser/bridge.ts): the HTTP bridge or the
// simulation. Core's frontend imports names from '@tauri-apps/api/core' and '.../event'; a name the switch does
// not export breaks the web-mode build (it did for `isTauri`), and only the opt-in rig suite builds that page.
import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'fs';
import { join } from 'path';

const dir = join(import.meta.dir, '..', 'ui-browser');
const read = (f: string) => readFileSync(join(dir, f), 'utf8');
const exported = (src: string) => [...src.matchAll(/^export (?:async )?(?:function|const) (\w+)/gm)].map((m) => m[1]).sort();

describe('the web-mode bridge switch', () => {
  test('the simulation and the HTTP bridge export the same names', () => {
    expect(exported(read('http-bridge.ts'))).toEqual(exported(read('tauri-mock.ts')).filter((n) => ['invoke', 'listen', 'convertFileSrc', 'isTauri'].includes(n)));
  });
  test('the switch re-exports every one of them', () => {
    const names = exported(read('http-bridge.ts'));
    expect(names).toEqual(['convertFileSrc', 'invoke', 'isTauri', 'listen']);
    expect(exported(read('bridge.ts'))).toEqual(names);
  });
});

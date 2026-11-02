import { describe, expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, writeFileSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';
import { importSpecifiers, violations } from './check-sync-frontend-imports';

function tree(files: Record<string, string>): string {
  const root = mkdtempSync(join(tmpdir(), 'imports-'));
  for (const [name, text] of Object.entries(files)) {
    mkdirSync(join(root, name, '..'), { recursive: true });
    writeFileSync(join(root, name), text);
  }
  return root;
}

describe('importSpecifiers', () => {
  test('static, side-effect, dynamic, re-export and mock forms', () => {
    const src = `
      import a from 'svelte';
      import { b } from "@tauri-apps/api/core";
      import 'side-effect';
      const c = await import('./lazy.svelte');
      export * from '../x';
      vi.mock('@tauri-apps/api/core', () => ({}));
    `;
    expect(importSpecifiers(src)).toEqual(['svelte', '@tauri-apps/api/core', 'side-effect', './lazy.svelte', '../x', '@tauri-apps/api/core']);
  });
});

describe('violations', () => {
  test('the allowed set is accepted', () => {
    const root = tree({
      'index.ts': "import type { NodespaceExtension } from '@nodespace/extension-api';\nimport { Button } from '@nodespace/extension-api/ui';\nexport default [];",
      'a.svelte': "<script lang=\"ts\">import { invoke } from '@tauri-apps/api/core'; import { onMount } from 'svelte'; import x from './x';</script>",
      'a.test.ts': "import { it } from 'vitest'; import { render } from '@nodespace/extension-api/testing';",
    });
    expect(violations(root)).toEqual([]);
  });
  test('a core import by path, an app alias and a package are refused', () => {
    const root = tree({
      'bad.ts': "import a from '$lib/stores/x';\nimport b from '../../../.core/packages/desktop-app/src/lib/x';\nimport c from 'lodash';\nimport d from '@nodespace/extension-api/internal';",
    });
    const bad = violations(root);
    expect(bad).toHaveLength(4);
    expect(bad.join('\n')).toContain("'../../../.core/packages/desktop-app/src/lib/x'");
    expect(bad.join('\n')).toContain("'$lib/stores/x'");
    expect(bad.join('\n')).toContain("'lodash'");
    expect(bad.join('\n')).toContain("'@nodespace/extension-api/internal'");
  });
  test('a relative path climbing out of the frontend root is refused, one staying inside is accepted', () => {
    const root = tree({
      'sub/deep/a.ts': "import x from '../../../.core/y';\nimport z from '../up';\nimport w from './sibling';\nimport v from '../../top';",
      'top.ts': '',
    });
    const bad = violations(root);
    expect(bad).toHaveLength(1);
    expect(bad[0]).toContain("'../../../.core/y'");
  });
  test('a bare . or .. that stays inside the root is accepted, one that climbs out is refused', () => {
    const root = tree({
      'sub/a.ts': "import a from '..';\nimport b from '.';",
      'index.ts': '',
      'sub/index.ts': '',
    });
    expect(violations(root)).toEqual([]);
    const out = tree({ 'a.ts': "import a from '..';" });
    const bad = violations(out);
    expect(bad).toHaveLength(1);
    expect(bad[0]).toContain("'..'");
  });
  test('vitest is allowed in test files only', () => {
    const root = tree({ 'not-a-test.ts': "import { vi } from 'vitest';" });
    expect(violations(root)).toHaveLength(1);
  });
});

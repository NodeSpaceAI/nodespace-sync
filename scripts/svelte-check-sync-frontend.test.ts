import { describe, expect, test } from 'bun:test';
import { buildTsconfig } from './svelte-check-sync-frontend';

const KIT = {
  compilerOptions: {
    paths: {
      '@nodespace/extension-api': ['../src/lib/extension-api'],
      $lib: ['../src/lib'],
      '$app/types': ['./types/index.d.ts'],
    },
  },
};
const APP = '/core/packages/desktop-app';

describe('buildTsconfig', () => {
  const c = buildTsconfig(APP, KIT, '/sync/app/frontend', '/core/node_modules');
  test('restates SvelteKit\'s paths relative to the desktop-app directory', () => {
    expect(c.compilerOptions.paths['@nodespace/extension-api']).toEqual(['./src/lib/extension-api']);
    expect(c.compilerOptions.paths.$lib).toEqual(['./src/lib']);
    expect(c.compilerOptions.paths['$app/types']).toEqual(['./.svelte-kit/types/index.d.ts']);
  });
  test('maps the packages the Sync frontend may import to core\'s node_modules', () => {
    expect(c.compilerOptions.paths['@tauri-apps/api']).toEqual(['../../node_modules/@tauri-apps/api']);
    expect(c.compilerOptions.paths['svelte/*']).toEqual(['../../node_modules/svelte/*']);
    expect(c.compilerOptions.paths.vitest).toEqual(['../../node_modules/vitest']);
  });
  test('includes the Sync files and the ambient declarations', () => {
    expect(c.extends).toBe('./tsconfig.json');
    expect(c.include).toContain('src/vite-env.d.ts');
    expect(c.include).toContain('../../../sync/app/frontend/**/*.svelte');
    expect(c.include).toContain('../../../sync/app/frontend/**/*.ts');
  });
});

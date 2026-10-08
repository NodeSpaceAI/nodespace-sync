// The Sync frontend extension: the default export of the module core's build takes through
// NODESPACE_EXTENSIONS and serves as `virtual:nodespace-extensions` (ADR-082 section 3.1).
// It may import only `@nodespace/extension-api`, `@tauri-apps/api` and `svelte` besides its own
// files (scripts/check-sync-frontend-imports.ts holds that), and does nothing at import time:
// no Tauri call, listener or timer (that work belongs in `lifecycle.start`).
import type { NodespaceExtension } from '@nodespace/extension-api';

/** The extension id, also the prefix of its contribution keys in core's registry. */
export const SYNC_EXTENSION_ID = 'nodespace-sync';

const syncExtension: NodespaceExtension = {
  id: SYNC_EXTENSION_ID,
  // The placeholder surface: one settings section the real Sync screens (sign-in, workspace,
  // people) replace and extend as their features land.
  settingsSections: [
    {
      id: 'sync',
      label: 'Sync',
      load: () => import('./sync-settings-section.svelte')
    }
  ]
};

export default [syncExtension];

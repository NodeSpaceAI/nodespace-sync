// The Sync frontend extension: the default export of the module that core's
// build takes through NODESPACE_EXTENSIONS and serves as
// `virtual:nodespace-extensions`. It may import only `@nodespace/extension-api`,
// `@tauri-apps/api` and `svelte` (ADR-082 section 3.1).
import type { NodespaceExtension } from '@nodespace/extension-api';

const syncExtension: NodespaceExtension = {
  id: 'nodespace-sync',
  settingsSections: [
    {
      id: 'sync-spike',
      label: 'Sync',
      load: () => import('./sync-settings-section.svelte')
    }
  ]
};

export default [syncExtension];

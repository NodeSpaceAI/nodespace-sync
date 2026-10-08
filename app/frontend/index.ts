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
  // The account surface: a settings section with the account card, the same card in core's
  // `collaboration.entry` slot (where core shows its sync entry), and a first-launch prompt.
  // The workspace-state screens (first-sync confirmation, removed, suspended, conflict toast) are
  // chrome below; the People section is a separate contribution.
  settingsSections: [
    {
      id: 'sync',
      label: 'Sync',
      load: () => import('./sync-settings-section.svelte')
    }
  ],
  replaceableSlots: [
    {
      id: 'account',
      slot: 'collaboration.entry',
      load: () => import('./account-card.svelte')
    }
  ],
  chrome: [
    {
      id: 'first-launch-prompt',
      slot: 'app-shell-modal',
      load: () => import('./first-launch-prompt.svelte')
    },
    // The workspace states: the first-sync confirmation (workspace name and node count) as a
    // modal, and the removed and suspended notices and the conflict toast as an overlay.
    {
      id: 'first-sync-dialog',
      slot: 'app-shell-modal',
      load: () => import('./first-sync-dialog.svelte')
    },
    {
      id: 'state-notices',
      slot: 'app-shell-overlay',
      load: () => import('./state-notices.svelte')
    }
  ]
};

export default [syncExtension];

// The Sync frontend extension: the default export of the module core's build takes through
// NODESPACE_EXTENSIONS and serves as `virtual:nodespace-extensions` (ADR-082 section 3.1).
// It may import only `@nodespace/extension-api`, `@tauri-apps/api` and `svelte` besides its own
// files (scripts/check-sync-frontend-imports.ts holds that), and does nothing at import time:
// no Tauri call, listener or timer (that work belongs in `lifecycle.start`).
import type { NodespaceExtension } from '@nodespace/extension-api';

/** The extension id, also the prefix of its contribution keys in core's registry. */
export const SYNC_EXTENSION_ID = 'nodespace-sync';

/**
 * The workspace's default collection: the container every workspace holds from the start and that
 * sync files a note or collection in when it has no collection of its own (the cloud keeps rows
 * visible through a collection). It is a root of the sidebar tree, not something a person made, so
 * the tree does not show it: what was imported under it shows at the top level.
 */
export const DEFAULT_COLLECTION_ID = 'c0000000-0000-0000-0000-000000000001';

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
  // The sidebar tree does not show the workspace's default collection (ADR-082 section 3.3): a
  // collection whose only parent it is shows at the top level, instead of one level down behind a
  // row that holds everything.
  collectionTreeRoots: () => [DEFAULT_COLLECTION_ID],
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

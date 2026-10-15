// The Sync frontend extension: the default export of the module core's build takes through
// NODESPACE_EXTENSIONS and serves as `virtual:nodespace-extensions` (ADR-082 section 3.1).
// It may import only `@nodespace/extension-api`, `@tauri-apps/api` and `svelte` besides its own
// files (scripts/check-sync-frontend-imports.ts holds that), and does nothing at import time:
// no Tauri call, listener or timer (that work belongs in `lifecycle.start`).
import type { NodespaceExtension } from '@nodespace/extension-api';
import { isCollectionNodeType } from './collection-admin';
import { STATUS_EVENT } from './sync-api';
import { invalidateStates, isolated, lockMayShow } from './collab-store';

/** The extension id, also the prefix of its contribution keys in core's registry. */
export const SYNC_EXTENSION_ID = 'nodespace-sync';

/**
 * The workspace's default collection: the container every workspace holds from the start and that
 * sync files a note or collection in when it has no collection of its own (the cloud keeps rows
 * visible through a collection). It is a root of the sidebar tree, not something a person made, so
 * the tree does not show it: what was imported under it shows at the top level.
 */
export const DEFAULT_COLLECTION_ID = 'c0000000-0000-0000-0000-000000000001';

let lastStatusKey: string | null = null;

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
  // The lock on a collection's row opens its roster (sync#535). Whether it shows is the database's
  // answer for that collection (collab-store.ts); a `when()` that throws hides the lock on that row.
  treeItemActions: [
    {
      id: 'collection-lock',
      when: (item) =>
        isolated(
          `collection-lock when() for ${item?.nodeId}`,
          () => isCollectionNodeType(item.nodeType) && item.nodeId !== DEFAULT_COLLECTION_ID && lockMayShow(item.nodeId),
          false
        ),
      load: () => import('./collection-lock-action.svelte')
    }
  ],
  // What a collection allows is asked per session: when the daemon's state changes (sign-out, another
  // workspace, a reconnect) every answer is dropped and the rows that still show the lock ask again.
  lifecycle: {
    async start() {
      const { listen } = await import('@tauri-apps/api/event');
      const stop = await listen<{ state_name?: string; user_email?: string }>(STATUS_EVENT, (event) => {
        // Only a change of who is signed in, or of whether the session is up, changes the answers.
        const up = event.payload?.state_name === 'CONNECTED' || event.payload?.state_name === 'SYNCING';
        const key = `${up}|${event.payload?.user_email ?? ''}`;
        if (key !== lastStatusKey) {
          lastStatusKey = key;
          invalidateStates();
        }
      });
      return () => {
        stop();
        lastStatusKey = null;
      };
    },
    onDatabaseActivated: () => invalidateStates()
  },
  chrome: [
    {
      id: 'collection-roster',
      slot: 'app-shell-modal',
      load: () => import('./collection-roster-dialog.svelte')
    },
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

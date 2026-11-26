// The Sync frontend extension: the default export of the module core's build takes through
// NODESPACE_EXTENSIONS and serves as `virtual:nodespace-extensions` (ADR-082 section 3.1).
// It may import only `@nodespace/extension-api`, `@tauri-apps/api` and `svelte` besides its own
// files (scripts/check-sync-frontend-imports.ts holds that), and does nothing at import time:
// no Tauri call, listener or timer (that work belongs in `lifecycle.start`).
import type { NodespaceExtension } from '@nodespace/extension-api';
import { isCollectionNodeType } from './collection-admin';
import { LEGACY_DEFAULT_COLLECTION_ID } from './legacy-default-collection';
import { onStatus } from './sync-api';
import { forgetSession, isolated, lockMayShow, onSessionStatus, revalidateStale, invalidateStates } from './collab-store';

/** The extension id, also the prefix of its contribution keys in core's registry. */
export const SYNC_EXTENSION_ID = 'nodespace-sync';

export { LEGACY_DEFAULT_COLLECTION_ID };

/** How often the answers are checked for age while the window is visible. */
const REVALIDATE_EVERY_MS = 60_000;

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
  // Core's Databases settings page renders this once per database row with the row's database id: it says
  // whether that database syncs to a workspace or stays on this device (database-badge.ts).
  settingsSlots: [
    {
      id: 'database-sync-badge',
      slot: 'database.row',
      load: () => import('./database-badge.svelte')
    }
  ],
  replaceableSlots: [
    {
      id: 'account',
      slot: 'collaboration.entry',
      load: () => import('./account-card.svelte')
    }
  ],
  // The sidebar tree does not show the retired default collection a device may still hold
  // locally (ADR-082 section 3.3): a
  // collection whose only parent it is shows at the top level, instead of one level down behind a
  // row that holds everything.
  collectionTreeRoots: () => [LEGACY_DEFAULT_COLLECTION_ID],
  // The lock on a collection's row opens its roster (sync#535). Whether it shows is the database's
  // answer for that collection (collab-store.ts); a `when()` that throws hides the lock on that row.
  treeItemActions: [
    {
      id: 'collection-lock',
      when: (item) =>
        isolated(
          `collection-lock when() for ${item?.nodeId}`,
          () => isCollectionNodeType(item.nodeType) && item.nodeId !== LEGACY_DEFAULT_COLLECTION_ID && lockMayShow(item.nodeId),
          false
        ),
      load: () => import('./collection-lock-action.svelte')
    }
  ],
  // What a collection allows is asked per session: when who is signed in changes (sign-out, another
  // workspace) every answer is dropped and the rows that still show the lock ask again; a dropped connection keeps them as the
  // last known state (read-only), and a reconnect asks them again.
  lifecycle: {
    async start() {
      // Who is signed in drops the answers; the session going down keeps them as the last known state.
      const stop = await onStatus((status) => onSessionStatus(status));
      // What a person may do on a collection also changes through other people's edits, so the answers
      // are asked again when they are old, while the window is visible and when it gets focus.
      const again = () => {
        if (document.visibilityState !== 'hidden') void isolated('revalidating the collection answers', () => revalidateStale(), undefined);
      };
      const timer = setInterval(again, REVALIDATE_EVERY_MS);
      window.addEventListener('focus', again);
      return () => {
        stop();
        clearInterval(timer);
        window.removeEventListener('focus', again);
        forgetSession();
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
      id: 'bind-choice-dialog',
      slot: 'app-shell-modal',
      load: () => import('./bind-choice-dialog.svelte')
    },
    {
      id: 'state-notices',
      slot: 'app-shell-overlay',
      load: () => import('./state-notices.svelte')
    }
  ]
};

export default [syncExtension];

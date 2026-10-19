// No imports on purpose: scripts/ui-app/app.browser.ts reads this constant in a plain `bun test`
// process, where the rest of the frontend (svelte, @tauri-apps/api) does not resolve.

/**
 * The collection row older workspaces were seeded with ("Default Collection"). New workspaces have
 * none: an unfiled root is a plain note with no collection. A device that synced before keeps its
 * local copy of the row (and the notes filed under it), which is not something a person made, so
 * the tree does not show it: what is under it shows at the top level. Inert where no such row
 * exists.
 */
export const LEGACY_DEFAULT_COLLECTION_ID = 'c0000000-0000-0000-0000-000000000001';

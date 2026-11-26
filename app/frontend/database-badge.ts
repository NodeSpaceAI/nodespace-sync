// What the Databases settings page says about one database: whether it syncs to a workspace or stays
// on this device. Pure: the component hands it the registry the host holds.
//
// The answer is the binding the Sync daemon mirrors into each registry entry (`sync_bound_tenant_schema`):
// a database signed in to a workspace carries it, a local one does not, and unbinding removes it. The
// registry holds an entry for every database whether or not it is open, which the database's own sign-in
// state (`sync-database-settings.auth_status`, readable only by opening it) is not.
import type { DatabaseInfo } from '@nodespace/extension-api';

/** The registry extension key the daemon writes the bound workspace's schema under. */
export const BOUND_SCHEMA_KEY = 'sync_bound_tenant_schema';

export type DatabaseBadgeState = 'syncs' | 'local';

export type DatabaseBadge = { state: DatabaseBadgeState; label: string };

export const BADGE_LABELS: Record<DatabaseBadgeState, string> = {
  syncs: 'Syncs to workspace',
  local: 'Local only'
};

/**
 * The badge for `databaseId`, or `null` when the registry does not hold the database (the list has
 * not loaded, or the row was removed): a state nobody told us is not shown as "Local only".
 */
export function databaseBadge(databaseId: string, list: readonly Pick<DatabaseInfo, 'id' | 'extensions'>[]): DatabaseBadge | null {
  const entry = list.find((d) => d.id === databaseId);
  if (!entry) return null;
  const bound = entry.extensions?.[BOUND_SCHEMA_KEY];
  const state: DatabaseBadgeState = typeof bound === 'string' && bound.trim() !== '' ? 'syncs' : 'local';
  return { state, label: BADGE_LABELS[state] };
}

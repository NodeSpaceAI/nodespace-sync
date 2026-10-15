// The types of the collection admin commands (sync#535). The plugin passes the database's
// answers through and decides nothing: the database refuses what the caller may not do, and a
// refused call rejects with its own text. See `collections.rs` in app/plugin.

/** The three tiers on a collection's `member_of` edge. */
export type CollectionPermission = 'admin' | 'modify' | 'readOnly';

/** One member of a collection with the tier they hold. */
export type CollectionMember = { person_id: string; permission: CollectionPermission | string };

/**
 * The plugin's `list_members` reply. `stakeholder_gate_allows_caller` is `null` when the cloud
 * could not say: hide nothing on its account and rely on the refusal.
 */
export type CollectionRoster = { members: CollectionMember[]; stakeholder_gate_allows_caller: boolean | null };

/**
 * The plugin's `collection_admin_state` reply: what the caller may do on one collection. Every flag
 * is false for a collection the caller cannot read, so a false flag may mean the caller cannot see the collection rather than "no".
 */
export type CollectionAdminState = {
  caller_is_admin: boolean;
  has_active_admin: boolean;
  is_restricted: boolean;
  is_private: boolean;
  caller_may_restrict: boolean;
  caller_is_backstop: boolean;
};

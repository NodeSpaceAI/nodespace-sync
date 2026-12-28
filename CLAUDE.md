# NodeSpace Sync Service — Development Agent Guide

## CRITICAL: Existing Data Is Kept - No Migration or Compatibility Code

**The team works in a live NodeSpace workspace and NodeSpace has users. Never assume a database can be reset.** A scratch or test database you created yourself is yours to recreate. Existing data is kept, and migration code is still banned: no data migration, backfill, lazy format upgrade, compatibility shim or `#[deprecated]`. A one-off script that carries existing rows to a new shape is written only with the user's confirmation, after a backup.

- NO backward compatibility code - delete old patterns immediately when replaced
- NO migration code of any kind for data-shape changes: a startup backfill, a lazy on-read format upgrade, or any code that carries existing rows from an old shape to a new one
- NO gradual rollouts, transition periods, dual-mode support or feature flags for compatibility - implement the new architecture directly and delete the old code
- NO `#[deprecated]` attributes - delete old code, don't deprecate it
- NO `#[allow(dead_code)]` - delete unused code, don't suppress warnings

If you find yourself writing "for backward compatibility" or "during the transition period", STOP and delete the old code instead. If you catch yourself asking "how do existing databases get the new shape?", do not answer it by resetting a database or writing a backfill: say so on the work item and ask the user.

- If you break something, fix it immediately in the same work session
- Delete deprecated code immediately - no "TODO: remove after migration"

## Project Overview

NodeSpace Sync is a **private Rust crate** that implements NodeSpace Sync, the cloud synchronization service for NodeSpace. It is part of an open-core model where `nodespace-core` (public, FSL) provides the full local-first desktop app, and this repo adds the proprietary sync layer.

### Architecture (decision: "The daemon owns the data; the app and CLI are gRPC clients")

The sync service runs inside the `nodespaced` daemon process — a background service that owns the database lock and hosts all core business logic. The daemon communicates with clients (Desktop UI, CLI) via gRPC.

```
nodespaced (Daemon)
├── NodeService (core CRUD — from nodespace-core)
├── McpServerService
├── EmbeddingProcessor
├── LocalAgentService
├── PlaybookEngine
└── SyncService (THIS REPO)
    ├── CloudSyncService (Tokio task)
    ├── OAuth PKCE + session management
    ├── Supabase Realtime bridge (cloud → local)
    ├── Domain event consumer (local → cloud, PostgREST push)
    ├── Echo prevention (origin tag + version)
    ├── Conflict resolution coordination (OCC + LWW)
    └── membership reconcile + local-wipe on access loss
```

### Repository Relationships

```
PUBLIC                                    PRIVATE
──────                                    ───────
nodespace-core (FSL)                      nodespace-sync (this repo)
├── All node types, schemas, behaviors    ├── Depends on nodespace-core (git dep)
├── Domain event system (broadcast)       ├── CloudSyncService (Tokio task)
├── NodeService, MCP, Embeddings          ├── Cloud auth (OAuth PKCE + session mgmt)
├── Daemon binary (nodespaced)            ├── Supabase Realtime bridge
└── Builds community edition              ├── Echo prevention, conflict resolution
                                          ├── Membership reconcile + local wipe
                                          └── Extends daemon with sync capabilities

                                          nodespace-cloud (separate private repo)
                                          ├── Cloudflare Workers (auth, provisioning)
                                          ├── Stripe billing + webhooks
                                          └── Supabase Postgres tenant provisioning
```

**Dependency direction:** `nodespace-sync` depends on `nodespace-core` via a pinned git rev. The public repo has ZERO references to this private repo.

```toml
# nodespace-sync/Cargo.toml
[dependencies]
nodespace-core = { git = "https://github.com/NodeSpaceAI/nodespace-core.git", rev = "<commit-sha>" }
```

The HTTPS form works anonymously (no SSH auth needed in CI); pin an exact `rev` (not a
moving tag) so builds are reproducible. The core crates are pinned in nine places across three
manifests — `Cargo.toml`, `nodespaced-sync/Cargo.toml` (`nodespace-core`, `nodespace-daemon`,
`nodespace-agent`, `nodespace-nlp-engine`, `nodespace-proto`) and `app/Cargo.toml` (`nodespace-app-lib`, `nodespace-proto`,
`nodespace-app-build`) — so never hand-edit the hash.

**Bumping the core pin is a single command:**

```bash
bun run bump:core-rev              # advance all nine pins to the tip of core's main
bun run bump:core-rev <rev|ref>    # or to an explicit 40-hex revision / branch / tag
```

It rewrites every pin atomically and refreshes the tracked `Cargo.lock` (which captures the
transitive graph). When the core checkout `.core/` exists (see the app section below) it also moves it to
the new pin, aligns the Tauri-family and tonic versions in `Cargo.lock` to core's and regenerates the
app's `tauri.conf.json` and `Info.sync.plist`; without it, it prints those two steps. Review the diff,
run `cargo test`, then commit the manifests, lockfile and generated files together. Because the pin is an exact revision, a force-push on core that orphans it will fail
the next `cargo fetch` loudly rather than silently drifting.

### Integration Surface with nodespace-core

The sync service consumes core's public APIs directly — no shared trait contract:

- `broadcast::Sender<EventEnvelope>` — domain event channel; sync calls `.subscribe()`
- `CancellationToken` — graceful shutdown (same pattern as MCP server and embedding processor)
- `AppServices` — service container; sync registers as an optional service
- `NodeService` — for writing pulled changes to local DB
- Node models — for reading/writing node data
- `NodeService` handle for cloud writes — every write the daemon makes on behalf of the cloud (pulled
  applies, the removal wipe) goes through `nodespace_sync::echo::replicated_apply_service`, the one place
  that sets the Sync client id (echo prevention: the push side skips events tagged with it) and core's
  typed `WriteContext` (no playbook trigger, no invariant rule on data validated where it was written).
  No other source may call `with_client` with the Sync client id (`tests/sync_client_id_source_guard.rs`).
  The daemon registers that id as reserved (`DaemonExtensions::reserved_client_id`), so a local gRPC client
  presenting it as `x-ns-client-id` is refused.

**Keep this surface minimal.** Push complexity into the sync crate. Sync should only import `EventEnvelope`, `CancellationToken`, `AppServices`, and node models from core.

### Sync state on the settings node (decision: "Core exposes generic extension points for the Sync app")

The daemon composes core through `DaemonExtensions` (`nodespaced-sync/src/sync_settings.rs`):

- It declares `sync` as a supported extension, so a database whose settings node lists `sync` in
  `required_extensions` opens, and a daemon without it refuses that database.
- It registers `sync-database-settings`, a subtype of `database-settings`, with its own behaviour.
  `sync_enabled`, `auth_status`, `bound_tenant_schema` and `bound_tenant_collection` live on the
  settings singleton as that subtype. The first Sync write retypes the singleton and adds `sync` to
  `required_extensions`; a database Sync has not written to reads as unbound, sync off, `local`.
- The registry mirror of the binding uses the `sync_bound_tenant_*` extension keys.
- The settings node and its `has_role` edge never leave the device: `nodespace_sync::device_local`
  defines the rule, and every push and pull path asks it.

### Typed edges: every relationship between two nodes syncs (`src/typed_edges.rs`)

Every edge whose two ends the user can read replicates, whatever its kind: the assignee and project of a task
(a `tasks` edge, the person or project is the source), decision links, `blocks`, `duplicates`, `relates_to` and any
relationship a person declared. The cloud admits the kind and carries the edge's properties from `typed_wire_level() >= 4`
(`typed_wire::EDGE_LEVEL`); a workspace at level 3 takes everything else this build writes and none of these, so the edge
stays owed (recorded `owed`, offered again by the sweep) and nothing is sent. `has_role` and any edge on the settings
singleton never leave the device. An edge is readable when both ends are readable and grants no access.

- **Row**: `in_node` is the source (core's `from_id`), `out_node` the target, `id` the deterministic `edge_id`, `properties` the
  edge's properties whole. Sent as an upsert (`merge-duplicates`) so a changed property lands.
- **Record**: the `typed_edges` table of the sync state keeps each edge's state: `synced` (the workspace holds it; also what
  resolves an id-only realtime delete, which carries no type), `owed` (made here, not delivered), `refused` (final),
  `removal_owed` (removed here, delete not delivered). A pull of an edge whose state is `owed` or `removal_owed` is skipped.
- **Push**: the live path (`deliver_typed_edge`) and `push_unsynced_typed_edges_once` (every local edge of a declared
  relationship with no record, every `owed` edge, every owed removal) share one delivery. An endpoint not in the cloud
  yet holds the edge `owed` (the cloud checks access before the foreign key, so an access refusal counts only once both
  nodes are known to be there). A chat's, a built-in item's and a schema node's edge is never sent.
- **Refusal**: the cloud's final answer (a CHECK refusal) is recorded `refused` with its reason and shown in the status
  text (`status_notice`: the parked rows' text and the refused edges' text), never retried. An access refusal (the cloud
  checks access before the foreign key, so it counts only once both nodes are known to be there) is shown too and offered
  once more at each connect, because access may have changed. A unique violation is a fault, not "already there". A
  removal the cloud refused (zero rows deleted, the row is still readable, and the edge was not put back here meanwhile) is
  recorded `refused` and shown; the workspace's decision stands: a pull that carries the row again brings the edge back, but a row
  whose `sync_seq` is unchanged is not pulled again, so the edge may stay gone here until it changes. Access refusals are offered
  again once per connect (from `run`, never from a pass).
- **Edges this device cannot apply**: a missing end waits (buffer, cursor held, at most `MAX_PENDING_TYPED_EDGES`, past
  which the oldest gives up and is shown). An edge (of any kind) that still waits after `MAX_CATCH_UP_RETRIES` catch-ups
  stops holding the relationship cursor (logged once, naming it; a typed one is shown in the status text as not applied
  until it is forgotten): it is kept in the `waiting_edges` table of the sync state
  (the whole cloud row, written durably before the cursor passes it; so is a held edge that left the buffer without
  applying, such as one the full buffer dropped). Each catch-up runs `reconnect::settle_waiting_edges` first: the first of
  a session reads every kept edge by id from the workspace, later ones those not in the buffer. A kept edge is forgotten
  only when the store holds it, it names a node the workspace deleted, the workspace no longer returns it (a cloud edge
  delete leaves no tombstone), or applying the workspace's current row lands it; otherwise its row is replaced by the
  current one and applied, which puts it back in the buffer. A failed read or apply forgets nothing. A cloud edge
  delete (with the row or the id only) forgets the kept edge of that id and its buffered link at once. Held tombstones,
  held hard deletes and held node refetches are retried at `MAX_CATCH_UP_RETRIES` catch-ups (logged once), then at most
  once per `HELD_RETRY_AFTER` (15 minutes), and at once when a new cloud event for the node holds them again. The local store refusing the edge as it stands (a relationship not declared
  here yet, a target of another type) records it `refused` with its properties and the cursor passes it; it is applied
  again by `retry_refused_typed_edges` at session start, on a schema event and on the one-minute tick (a declaration
  arrives with a schema node, in either order). An error that is not an answer about the edge (busy, a failed
  transaction) holds the cursor and the row is pulled again, but only up to `MAX_TRANSIENT_ATTEMPTS` times in a row for one edge:
  core reports every store failure the same way, so a permanent one (a trigger, a CHECK) would otherwise stall the pull for
  ever. After that the edge is recorded as not applied with a shown notice, the cursor moves on and the tick retries it.
- **Pull**: `apply_typed_edge` makes the edge through the Sync-tagged service (so nothing is pushed back) and replaces the
  properties of one already held. An edge that beats its endpoint waits in the pending-edge buffer (`PendingEdge::Typed`,
  keyed by kind and ends) and the cursor is held until the node lands, for a bounded number of catch-ups (see above).
- **Deletes**: a local removal is sent by id (live path), or recorded `removal_owed` and sent by the sweep. A cloud removal
  (realtime, with the full row or the id only) removes the local edge and its record.
- **Removals while a device was offline** (`reconcile_typed_edge_removals`, run at connect before the sweep offers edges, like
  `reconcile_member_of_removals`): a cloud edge delete is a hard delete with no tombstone, so the device compares its `synced`
  records with the workspace's rows read by id. Here and there: nothing. Gone here, still there: removed on this device, deleted
  in the workspace (never more than `MAX_INFERRED_CLOUD_REMOVALS` at once; a refused delete is recorded and shown). Here, gone
  there: removed elsewhere, deleted here, but only when both nodes are still visible in the workspace. A workspace below the edge
  level refuses the read, so nothing is judged (an empty answer is never read as "all removed"). A failed read judges nothing.
  The read names exactly the edges asked about, one kind and up to 50 edges per read (`relationship_type=eq.K` and an `or`
  of `and(in_node, out_node)` terms, so the database looks each up by index), with `limit` = the edges asked about and no
  count: one statement per read. Typed kinds hold at most one row per edge (the workspace's unique index), so fewer rows
  than edges means the rest are absent; a structural kind is refused before reading. A reconcile whose read failed (a slow database timing out) stays
  pending and waits before it reads again (`ReconcileBackoff`: 30 s doubling to 15 minutes, shared across reconnects,
  cleared by a success), and the refused-link check does not ask about the same links again within 15 minutes.
- **PostgREST max-rows floor** (`MAX_ROWS_FLOOR` = 500, in `postgrest_filter.rs`): Sync assumes every workspace's PostgREST
  `max-rows` is at least 500 (hosted Supabase answers up to 1000); never lower it below that. The presence reads
  (`member_of_edges_present`, `typed_edges_present`, `relationships_by_end`) rely on it: they ask for `limit` at most the
  floor, take a page with fewer rows as the end of the answer (one statement in the usual case, no `Prefer: count=exact`),
  and read on by id (`order=id.asc`, `id=gt.<last>`) only after a full page. A page with more rows than asked for, a repeated
  page or a row with no id is an error, never a complete answer.
- **One-valued relationships** (`cardinality: one` forward, or `reverse_cardinality: one` such as a task's assignee or project):
  two devices may set different values, and the workspace then holds both rows. Every device keeps the row with the highest
  `sync_seq` (recorded with each edge: read back from the upsert on a push, carried by the row on a pull), so they converge
  whatever order the rows arrive in. A value made here and not delivered yet will be sent after, so it wins over a pulled row. Core
  evicts the replaced value through the Sync-tagged service, so nothing is pushed back, and the evicted edge's record is
  forgotten so the reconcile does not read it as removed here. Competing sources for a reverse-one relationship are those of the
  same node type (a project and a person both declare `tasks`).
- **Comments** (`apply.rs`, the comments section): a reply is a `comment` too, told apart only by its link. Core creates a
  comment on a node only together with its `comment_on` link, and a reply only together with its `reply_to` link to the comment
  it answers (a reply is never a child of its comment), while the row and its link arrive in separate pulls, in either order.
  Whichever arrives first waits: a comment row is parked with `HELD_FOR_LINK_PREFIX` (not shown in the status text), a link
  waits in the pending-edge buffer, and a reply's link waits for its comment too. The second half creates the comment with its
  link through core's `create_replicated_comment`, or the reply with its link through `create_replicated_reply`, and gives the
  row the sync marks of a pulled row. A comment on a node this device cannot read never gets its link and stays held, unshown,
  with every reply to it. A reply in the old shape, a `comment-reply` row under its comment that a device which has not upgraded
  still writes, is in a retired shape (`node_kinds::RETIRED_REPLY_TYPE`): it is set aside with a shown reason and never applied.
  An edit or delete is an ordinary node update or delete; core deletes a node's comments with it. The workspace takes
  the delete of someone else's comment from a person who may not edit it only once its note is deleted (a reply's once
  its comment is), so deletes go out parent first: the outbox and the lost deletes are ordered by the recorded
  `has_child`, `comment_on` and `reply_to` edges (`SyncStateManager::parent_first`), a delete whose recorded parent's
  delete is queued waits behind it, and a comment or reply refused while its parent's delete is still owed waits for it
  (or is sent again once that has landed) instead of being restored (`judge_refused_delete`). A drain walks such a
  delete again a bounded number of times (`MAX_PUT_BACKS`). A child waiting on a parent that is only recorded as held
  and gone here waits for the lost-delete recovery to park the parent; while that recovery refuses (most of the record
  missing) it waits until a restart. On the push side a
  comment is an ordinary node and its link an ordinary typed edge. Core's node listing leaves comments out, so the push
  sweep and the typed edge sweep read them through their links (`built_in_policy::comment_threads_on`: the `comment_on`
  edges into every listed node, then the `reply_to` edges into each comment found), and a comment or reply written
  before Sync was on, offline or signed out is sent with its link like any other node. The lost-delete recovery does not take that listing for the store: each recorded id the listing lacks is
  looked up by id through the writer's built-in gate (`BuiltInGate::present_among`, the lookup the outbox drain makes), so a
  comment, a reply or a virtual date container is never parked as a delete owed. Comments and links refused by
  an earlier build apply when the parked rows are retried at the next start. A comment or reply applies only with its author:
  the workspace stamps `created_by_person` / `modified_by_person` on every node row from the writer's sign-in (the pull selects
  them, a push never sends them). On the device that writes it, core records the author itself: the daemon names the signed-in person
  (the sync state's bound person) as the author of every local write (`nodespaced-sync/src/write_author.rs`, core's `WriteAuthor`),
  nobody while signed out (sign-out clears the bound person in every database's state; a session that starts on a
  bound database with the token of the account it is bound for takes the binding's person back), and never for a change applied from
  another device (`skip_author_links`) or for the daemon's own housekeeping (the settings record, the conversion of an older
  database, restoring the seeded person: `write_author::as_the_daemon`). Three kinds of node keep no local author until their
  row arrives again from the workspace (another device edits it), and nothing fills them locally: a comment this device wrote
  before it recorded authors, a write made while signed out (the workspace stamps whoever pushes it), and a write in a bound
  database whose sync state this daemon has not loaded yet (the default database's is loaded at start, another's when it is
  first switched to). The comment, the reply (core's `create_replicated_reply`) and an edit
  (`record_replicated_origin`) carry them as `created_by` / `modified_by` with the times the row was written. A row with no
  author is parked (`HELD_FOR_AUTHOR_PREFIX`, counted on its own line of the status text) until it arrives again with one (the
  owner's backfill of the comments written before the workspace recorded authors); a catch-up also fetches such set-aside rows
  again by id, so a comment an earlier build set aside without authors applies. A catch-up page holding a comment or reply takes
  the per-row path. Held rows (for their link or author) have their own limit (`MAX_HELD_ROWS`): past it the one oldest in the
  workspace is dropped, and they never stop a pull. The authors are recorded only when the row was written or already converged,
  never over an edit this device kept. Replies list in the order they were written (their `created_at`), so a reply needs no
  place among them. Which comments the app offers to edit and delete is the workspace's rule, decided on this device
  (`nodespaced-sync/src/comment_editors.rs`, core's `CommentEditors`): the author, the workspace owner, or a person with the
  admin tier in every restricted collection the note is in or under. It reads only local data: the person's role, which the
  status check keeps in the sync state (`workspace_role`), and the collections and the tiers on the person's `member_of`
  edges in the database. A collection counts as restricted when it names an owner or the person is a member of it: the
  workspace shows a restricted collection's members only to its members, so other people's memberships the device holds
  are of open collections. It locks nothing when it cannot decide (unbound, signed out, role not read,
  a failed read), and never a comment with no recorded author; the workspace still refuses what it must. A workspace without cloud migration 49 refuses every node read for the author columns; the pull says so
  (`MISSING_AUTHOR_COLUMNS`, on the status pill) and does not fall back.

### Which local database a bind uses

A workspace starts from one local database, chosen once by its owner; everyone else gets a copy of it.
`cloud_sync/bind_choice.rs` (`decide`) picks the database for a sign-in after discovery names the workspace:

- A database already bound to the workspace on this machine is kept (one local database per workspace per
  machine): the sign-in goes there without a question, whatever the discovery source.
- Otherwise the sign-in parks (`AWAITING_BIND_CHOICE`, nothing created, bound or sent) until `ConfirmBind`
  (plugin command `confirm_bind`); declining is `cancel_sign_in`. A parked sign-in is dropped, with its token, after
  ten minutes or by a cancel, sign-out, database switch or newer attempt.
- The owner's first bind (discovery `source=owner`) chooses between "Use my current database" (`use_current`; only
  for an unbound database, which then becomes the workspace and goes through the first-sync confirmation with its
  node count) and "Create a new database" (`start_fresh`). Any other bind that finds no database already bound to
  the workspace (a member, the owner on another device or after unbinding; `entry` and `bound` rows; an unknown
  source fails closed) creates a new empty database, binds and activates it. A member's `use_current` is refused
  by the daemon.
- The earlier database is set aside: it stays registered, is never read, pushed, merged or deleted, and can be
  switched to like any local database. If it was unbound, nothing is written to it. If it was bound to another
  workspace, it stays bound to that workspace and the sign-in writes `auth_status=local` to it (its session
  ends). The tests' `assert_set_aside` snapshot covers the unbound case.
- Names in the Databases list are unique and readable (`unique_database_name`): an unbound set-aside database is
  relabelled `<its name> (local copy)` (never stacked) after a successful bind (registry label only, the database is not touched),
  a numeric suffix (` 2`, ` 3`) is added on a collision, and the new database gets the workspace's name the same
  way. The daemon never deletes a database at startup (no sweep of empty leftovers); the prompt says the set-aside
  database stays listed in the Databases list and nothing is deleted.
- The first-sync confirmation appears whenever the bound database has not confirmed (an unbound database the owner
  binds as it is, or a database not bound to this workspace by this account); "Not now" asks again at the next
  daemon start. A database this sign-in created has nothing to confirm (consent is recorded at bind). A failed
  bind removes only the database it created.
- When the confirmation publishes the owner's own existing database (the session's bound person is the database's
  local person), it also attributes the work in it (`cloud_sync/first_sync.rs`): the prompt carries
  `owner_details` (the person's name and email, the sign-in email when none is held), `ConfirmFirstSync` must carry
  the first name, last name and email back (refused with `INVALID_ARGUMENT` and still waiting otherwise), and
  before the session starts the daemon saves them on the owner's person and calls core's `fill_blank_authors`.
  A new empty database and a member's database are never filled; "Not now" changes no author link.
- `BindTenant` does not bind a workspace any more (it only unbinds); there is no fallback that binds an existing
  unbound database for a member and no read of a first-sync marker from an earlier build.

### Collection state is one declared `system` custom field on core's `collection` (decision: "Fields added to a core type are declared in its schema under bare names")

A person is a `person` and a collection is a `collection`, bound or not; binding retypes nothing. Sync's
per-node state is declared on core's own schema, in `custom_fields` with `protection: system`, and stored
under the bare name in the core type's own bucket: `owner_person_id` in `properties.collection`. No prefixed key
exists anywhere. A person carries no Sync state (the bound person is recorded in Sync's own state file); the
`auth_status` an earlier build kept on a person is dead and is neither pushed nor applied from a peer's row
(`node_kinds::without_dead_person_state`).

- **Declared at bind.** The first Sync write (`sync_settings::write_fields_once`, the one that adds `sync` to
  `required_extensions`) calls `sync_types::declare_state_fields` BEFORE it retypes the settings node, through core's
  `schema::declare_system_custom_fields`. A name the database already declares on `collection` is refused by core;
  the error names it, the write fails, and the database stays unbound. Declaring again is a no-op. Nothing removes
  the declarations (binding is one-way).
- **A database an earlier build already bound** never goes through that first write, so the session start
  (`sync_types::prepare_database`, called by the orchestrator and by the daemon for its default database) does the
  same work for any database whose settings node is already `sync-database-settings`: it adds the settings fields
  the older schema lacks (`db_stamp`, `db_generation`), declares the state field (idempotent), and moves the
  values the build before that decision stored under the prefixed keys to the bare keys (the old key is only ever read,
  in `node_kinds::without_prefixed_state`). The declaration is checked first (`check_state_fields`). When it cannot (a name clash) the session does NOT carry on: it logs an error, shows the error
  pill with the reason and parks. `db_stamp`/`db_generation` stay `user` fields: the extension path for `system`
  declarations exists for core types only, and `update_schema` refuses a `system` field.
- **Wire level.** The wire has one shape, the bare one: types `person` and `collection`, Sync's state under its bare
  declared key in the type's own bucket, a `member_of` edge's tier at `sync.permission` only. A workspace speaks it
  from `typed_wire_level() >= 3` (`typed_wire::REQUIRED_LEVEL`). Below that, or with no such function, or when it
  cannot be asked and the last answer is older than `typed_wire::ANSWER_TTL` (60 s), the workspace is NOT written to
  in any other shape (there is no other shape): a session start parks with the pill message "This workspace has not
  been upgraded for this version of Sync" (or "could not check ... will try again" when it cannot be asked), and every
  writer that sends a row or an edge (`PostgrestWriter::require_upgraded`) refuses with `WorkspaceNotUpgraded`, which
  the caller retries later like any failed write. The probe is re-made at most once per `REPROBE_GAP` while the
  workspace cannot be asked. A row about to be pushed that is in a retired shape (a `sync-*` type or bucket, a
  `plugin:` state key) is refused by the writer (`RetiredRowShape`); a pulled one is set aside like a row core
  refused (parked, held back from every push, cursor goes on) and is not applied.
- **Old local databases.** The retired names live on only in `node_kinds` (the `LEGACY_SYNC_*` constants and the
  conversions that move an old local database to the declared fields at a session start), `device_local` (the old schema ids)
  and `sync_types` (`migrate_legacy_subtypes`, `migrate_prefixed_state`). The content digest is still taken over the form
  earlier builds recorded their digests in (`node_kinds::digest_properties`), so an upgrade makes no node look edited.
  `tests/wire_shape_source_guard.rs` fails when a retired name appears in `src` outside an explicit allow-list.
- **A custom field or relationship travels with the rows that depend on it** (`src/declarations.rs`). Schemas of built-in
  types are device-only, so the writer (`PostgrestWriter::declared`, on every node-row write: insert, atomic insert, plain
  insert, patch) puts the definitions of the row's `user` custom fields it holds a value for, and the relationships its built-in types
  declare beyond core's own seed (never a user-defined type's: that type travels as a node), under the bookkeeping key `properties._declares` (a `_` key: core accepts it in any
  type and hides it from reads, so a build that does not know it applies the row unchanged). It is never stored and never
  part of a fingerprint: `without_declarations` strips it in `SupabaseNode::to_core_node`, `fingerprint_of_cloud_columns`
  and `node_row`. Before a pulled row is applied (`apply_change`, the batched page pre-pass) `declarations::declare` adds
  what the row's type lacks (idempotent; the incoming protection is ignored, the field is always `user`; an extensible enum
  takes missing values). A name the type already declares is never changed: a different definition (another field type, an
  enum with values the local field cannot take) parks the row; the fields are checked all together first and none is
  declared when one clashes. A relationship this device defines differently is only logged: no row depends on it. A
  definition of more than 32 entries or 16 KiB is refused (the row parks, named). The parked row's reason is `declaration: ...` (field unnamed, so the one-minute tick does not retry it; session start and schema events do)
  and the pill says "... is defined differently here and on another device; nothing was changed. Make the two definitions
  the same, or remove one." A field removed on one device is not removed elsewhere. The edge between two nodes
  that carries such a relationship replicates (see "Typed edges" below), so the declaration travels with a node row and the
  edge as its own row. A row sent without a definition parks as below. Adding a key to the wire row is checked against the previous
  released build before it ships: `bun run check:previous-release` makes a throwaway worktree of the previous release (the
  highest version published in the releases repository that is not newer than `app/Cargo.toml`), appends
  `scripts/previous-release-compat/*.rs` to its tests, and feeds it the rows in `nodespaced-sync/tests/fixtures/next_build_rows.json`
  (each with a baseline: the same row without the new data; edges too) through its batched and single-row apply and a replay,
  and the declarations in `next_build_schema.json` (state fields, the settings schema, the wire level) through its bind. It
  An edge case records the outcome expected of the previous release (`expect`: `applied`, or `ignored_by_old_build` for a kind
  it does not know and drops without a park or a status), is read back from the store by a generic relationship query, may
  have a baseline of another kind, edits both ends on the old device afterwards, and asks the previous release's push path
  whether it would send the kind (`push_harness.rs`, appended to `src/push/supabase.rs`). A new kind is recorded as ignored,
  never left to compare equal to its baseline. The run prints the commit it resolved the previous release to.
  It fails when the new data makes the old build park a row, show a Problem status or a different status text, halt, or store a
  node that no longer fingerprints equal, or when either build refuses the other's database, and prints a table that goes into
  the release notes. Both fixtures are rewritten from the writer by tests that fail on drift (`UPDATE_FIXTURE=1`): add a case
  for every new kind of row, edge or declaration. A failure is a known break to declare or a writer to change, never a shim to
  pass the gate. It is a step of the release checklist, run before the version-bump PR merges.
  A definition an older build re-sends unchanged after the field was removed and redefined here is stale: a device that redefined
  the field reads it as a clash until the next send by a current build replaces it.
- **A pulled row core refuses for an undeclared key** (a peer's custom field; schemas are device-only) is parked,
  not fatal: `apply_change` stores the whole row in its own table of the node-state database (`parked_rows`: one
  insert or delete per row, never a rewrite of the state file; version, whether the node was on this device, the
  field and type core named), holds the node back from every push (it joins `unconfirmed_roots`, which the built-in
  gate reads; the hold is rebuilt from the table at load), and lets the cursor pass; the row is not marked synced.
  Rules:
  - Durability: each insert is made with `synchronous=FULL` for that write (then back to NORMAL), so a parked row
    is on disk before the cursor, which lives in the fsynced state file, can pass it, power loss included (2000
    parks take about 1.7 s). A release or a reset whose table delete fails is released in memory at once and the delete
    is retried before every later parked-row write (the table is dropped and recreated if DELETE keeps failing); if
    the process dies before the retry succeeds the row reloads held, and only a later apply or tombstone releases
    it. A stored row that cannot be read is kept, held and shown as `(unreadable)`, never dropped. Rows an earlier
    build kept in the state file are moved into the table and the file is rewritten without them at once.
  - The entry and the status name the row's type, and a type with no schema node is "cannot tell", so the retry
    tries the row instead of skipping it. A row in a retired wire shape is parked with no field named; the retry
    parks it again until the workspace sends a row in the bare shape.
  - A single row larger than the byte limit can never be parked: the pull stops at it, loudly (the log names the
    node and its size) until the row is made smaller in the workspace; dropping it would lose it.
  - Limits: 2000 rows (`MAX_PARKED_ROWS`) and 32 MiB of stored rows (`MAX_PARKED_BYTES`). A row that cannot be stored,
    a local node that cannot be read, or a row past a limit halts the page instead of being skipped (the log and the
    status pill name the fields).
  - An older row never replaces a newer parked one. The entry is released by a successful apply, a gate-declined
    apply or an already-converged row of that version or a later one (page and per-row paths settle it the same
    way), and by a cloud tombstone or hard delete of the node, so a deleted row is never resurrected.
  - Two retry modes: `retry_parked_rows` (session start, schema node created or updated) tries every entry whose
    named field is declared AND every entry whose field cannot be named (a key with a space, over 64 chars; a type
    with no schema); `retry_parked_rows_declared_only` (the one-minute tick, a lagged event channel) tries only the
    first kind, so a row core keeps refusing is not applied, refused and re-parked every minute. An unreadable
    stored row is tried only at session start. The retry pass also deletes table rows of released entries whose
    delete failed. A row refused again for the same reason writes nothing. The superseded local edit of an entry expected to land
    (its named field is declared) is journaled BEFORE the apply, so no crash between the write and the journal can
    lose it (the journal drops an identical record; if the journal cannot take it nothing is applied and the row stays
    parked; a spurious row is possible when the gate then keeps the local row). An entry whose field cannot be named
    journals nothing up front, so a refused attempt journals nothing; if such a row lands the edit is journaled
    right after, and if the journal cannot take it the edit's content is written back against the version the apply
    landed at (a newer edit by the person wins) and, failing that, kept in memory and appended at the next retry
    pass. Note text is never logged, only the node id and a length. "Applied" means written locally
    (`Applied.local_version`).
  - `apply::retry_parked_rows` (each session start, each schema node update) skips an entry whose named field is
    still undeclared (one schema read, no write), and takes the pull's `apply_gate` for one entry at a time,
    looking the entry up by id and re-reading it under the gate, so a tombstone, delete or newer row replayed
    meanwhile is seen. A row it lands gets the same sync marks a pulled row gets (`mark_pulled_row`).
  - A node edited here (before or while the row was parked) is journaled (conflict journal, cause `occ`) when the
    retry is going to overwrite it, i.e. the version / time gate lets the cloud row win and the node is not simply
    the content last synced (no record of one counts as edited); if the journal cannot take it the row stays parked.
  - A node deleted here while parked is NOT brought back and its delete is NOT pushed: the retry drops the entry and
    forgets the node's sync record (`forget_synced_id`, so lost-delete recovery never sends it), because this device
    never saw the field it would be deleting and a pushed delete would take a peer's newer content from everyone.
    The cloud keeps its copy, and the node reappears here when a peer next changes it (a normal pull). Recreating
    the same id before the retry makes the retry overwrite the recreated node (the row wins by version).
  - Visibility: while rows are parked the sync pill shows the error state with text naming the fields to declare and the action (add the field here, or change the item on a device that has it)
    (`type.field`, at most ten, plain identifiers that are keys the row really carries). It is shown only over a
    connected status (never over an error, offline or syncing state), published only when the text changes, and the
    connected status is put back when the last row is released. The retry also runs on a schema node created or updated, on a lagged event channel and on a one-minute tick, and the notice is put back at once when another status replaces it (compare-and-set on the status it read). Each parked row also logs a warning once per process.
- **`auth_status` writes are serialised** (`sync_settings::AUTH_STATUS_LOCK`): the session's `connected` write is
  conditional on its token not being cancelled (`set_connected_unless_cancelled`), and an unbind or a sign-out
  cancels the session BEFORE it writes `local`, so a session still starting never leaves `connected` behind.

- `sync_types::migrate_legacy_subtypes` (session start, any database) moves a database that ran the subtype
  version: each `sync-collection`/`sync-person` node becomes `collection`/`person` with the declared field, a node
  the cloud holds with nothing to push is recorded as converged, and the two legacy schemas are deleted once no
  node of their type is left. Until then the legacy schema ids stay device-local
  (`device_local::LEGACY_EXTENSION_SCHEMA_IDS`).
- On the wire a person is `person` and a collection is `collection`, the private chat collection included, with
  its owner at `properties.collection.owner_person_id` (`src/typed_wire.rs`, `src/node_kinds.rs`).

### Node versions: the sweep mark and the live write's base (`src/error.rs` `NodeSyncState`)

The local row's version and the cloud row's version are two independent counters. A pull lands a row at the local
version + 1 whatever the cloud's number, and a won conflict rebases onto the cloud's version + 1 while the local
row keeps its own. So the sync state keeps one number in each space and never mixes them:

- **Sweep mark** (`last_synced_cloud_version`): always the LOWER of the two counters
  (`pull::supabase::synced_mark_version(local, cloud)`), wherever it is recorded: a live push acknowledged
  (`record_pushed`), a sweep push, a pull that landed. Where only the local version is known (the roots seeded at
  bind, a seed adoption) it is that version. `find_unsynced_nodes` offers a node whose local version is
  past it, so a mark at a cloud number above the local counter would hide this device's next edits from the sweep.
  It is also the evidence that this device has synced the node at all (`> 0`).
- **Cloud version of the common content** (`synced_cloud_version`, recorded with `synced_content` by
  `record_synced_content`): the cloud's own number of the row whose content this device and the cloud last held in
  common. Never lowered. Two writers record a number that is not the cloud's, both harmless because neither is
  ever above the base the local counter implies, so the rule below never uses it:
  - the roots seeded at bind record their local version, as no cloud number is known;
  - the type conversion of a settled node that has no recorded content (`sync_types`, the legacy subtypes) records
    the sweep mark, which is at most the local version before the conversion, while the conversion itself moves the
    local version one past it.
- **Live write's base** (`SupabasePushConsumer::occ_base`): `synced_cloud_version` for an edit made since that
  content was confirmed here (`push.version > confirmed_local_version`, with `confirmed_local_version > 0`) when it is
  above the base the local counter implies (`local version - 1`). Otherwise it is the local counter. Each write
  carries a version past its base (`next_cloud_version`), so the cloud's number never goes backwards. The conflict
  check compares that written version with the base, never the raw local counter.
- **The one exception**: a built-in root yielded at first contact (`record_first_contact_base`, `first_contact_hold`)
  records the WORKSPACE's row as the common content, which this device never held. Its live push is left to the
  sweep, and the hold ends only when a push or a pull records a version this device does hold.

## Getting Started as an Agent

### Finding and Tracking Work

**GitHub issues are public intake only; the team's work is tracked in NodeSpace.** Find work with `nodespace node query --title-contains "<title>"` (or `nodespace search "<title>"` when an embedding model is installed), then `nodespace node get <id>`. Claim the work item and record its status and progress on that item in NodeSpace. Never create, edit, assign, or set the status of a GitHub issue for the team's work.

### The Work Process

The work process is in the NodeSpace workspace, not here. Follow the skill "Working an Issue in a NodeSpace Repository" from its first step for every issue, with the Sync commands and rules of the skill "NodeSpace Sync standards". Find both by title (`nodespace query --type skill --title-contains "<title>"`) and read them with `nodespace node children <id>`. Where this file and those skills differ on process, the skills hold. This file keeps Sync's own rules and the detail the skills point to.

What differs here from the usual loop, because this repository is public:

- A commit message, a branch name, a pull request title or body and a code comment carry no issue or ticket id, no person's name and no email. Name a branch for what it does (`<short-description>`).
- The link between an issue and its pull request is kept in the workspace: record the pull request on the issue (`pull_request`, a title and a url). `bun run merge` finds the issue by that url, so a pull request that is not recorded on its issue is merged and closes nothing.
- Work in a git worktree of your own (`git fetch origin main`, then `git worktree add <path> -b <short-description> origin/main`); the primary checkout stays on `main`.
- The test baseline is `cargo test --workspace` with `NODESPACE_FORCE_CPU=1`; post the pass and fail counts as a comment on the issue.
- Resuming from a work-in-progress handoff commit: use the existing worktree (fetch the branch and reset the worktree to `origin/<branch>` if it was removed), read the commit's "Remaining Work", and do not claim the issue or record the baseline again.

## Architecture Documentation

All architecture decisions, specifications and design documents live in the NodeSpace workspace — not in this repo. Reach them by title with the CLI: `nodespace node query --title-contains "<title>"` (exact words of the title; works with no model installed), then `nodespace node get <id>`. `nodespace search "<title>"` is semantic and fails with FailedPrecondition on a CLI-only install with no embedding model. The process skills are nodes in the same workspace. Start here:

| Document (title) | When to Read |
|----------|-------------|
| "Cloud sync" | Before any sync implementation work |
| "Sync error handling" | When implementing error handling |
| "Sync identity model" | Auto-sign-in identity, keychain token, bind invariants |
| "Tenant database schema" | Per-tenant Postgres schema, RLS, access functions |
| "The daemon owns the data; the app and CLI are gRPC clients" | Daemon process model and lifecycle |
| "The daemon protocol" | gRPC protocol design |
| "The Supabase Project and Its Credentials" (and "Setting Up a Supabase Project and Deploying the Worker") | Cloudflare + Supabase account/credential/secret runbook |
| "Testing Sync on Two Devices and in Two Windows" (and "Onboarding a Workspace and Its People") | Two-device / two-window / membership-UI demo runbooks |

Key decisions (NodeSpace workspace, by title): "The app writes only locally; a sync service bridges the cloud", "The daemon alone decides version conflicts", "Between devices, the later write wins", "The daemon owns the data; the app and CLI are gRPC clients", "Sync's cloud backend is Supabase Postgres", "A collection is open until it has an authorized member", "Core is complete and ships no Sync code", "Only provisioning uses the account-wide credential".

**Do not infer architecture from code comments — they may be stale. Always check the docs.**

## Documentation Location (STRICT)

This repo carries **only** a root `CLAUDE.md` and a root `README.md` for documentation. Everything else lives in the NodeSpace workspace.

- ❌ No `docs/` tree, no nested `README.md` files, no other `.md` documentation anywhere in this repo.
- ❌ No GitHub issue/ticket numbers in `CLAUDE.md`, `README.md`, or any code comment. Describe the thing directly; reference decisions by ADR number/title, not by ticket.
- ✅ New architecture, specs, runbooks, and decisions go into the NodeSpace workspace as design documents or decision records — add or edit the document there and refer to it from here by title.
- `.claude/` tooling (skills, commands, settings) is not documentation and stays in this repo.
- `reference/core-sync-origin/` is the one exception: a verbatim copy of core's former sync code, with its own
  `README.md` and `INDEX.md`, kept for the sync rebuild (step 1 of section 7 of "Core is complete and ships no Sync code"). It is not built, tested,
  linted or formatted (the cargo workspace `exclude`s it and `bunfig.toml` keeps `bun test` out).
  Do not edit or "fix" files in it; delete the directory once the sync rebuild no longer needs it.

## Development Standards

### Tooling Scripts

This is a Rust-first repo, but its tooling scripts are TypeScript run through Bun. **Bun is a
required prerequisite** for working in this repo (install: `curl -fsSL https://bun.sh/install | bash`).

- Tooling lives in `scripts/` as TypeScript (`scripts/*.ts`) and is invoked by name through
  `bun run <name>` — the `scripts` block in root `package.json` maps each name to its file.
- Use `Bun.$` / `Bun.spawn` for any shell-out from a tooling script.
- A `.sh` file is acceptable **only** where shell is genuinely required — e.g. a
  signing/packaging pipeline that drives platform tools, or a check that must run without Bun
  present. The release/packaging scripts (`build-sync-app.sh`, `build-sync-pkg.sh`, `uninstall-sync.sh`) and the
  device/demo/conflict check scripts stay as shell for that reason.
- `package.json` carries no runtime JS dependencies — only dev-only tooling typings. Do not
  turn this into a JavaScript project.

### The desktop app (`app/`)

The app follows "Core exposes generic extension points for the Sync app"
and the "Extension points" guide (both in the NodeSpace workspace). The assembly,
in short:

- **Crates.** `app/` (`nodespace-sync-app`) calls core's `nodespace_app_lib::run` with the Sync
  `AppExtensions`: the daemon profile (binary `nodespaced`, the supported extension id `sync`, the
  service environment), the update source (the one Sync host) and the plugin. `app/plugin/`
  (`tauri-plugin-nodespace-sync`, `links` key) holds the Sync commands (`current_status`,
  `subscribe_status`, `sign_in`, `cancel_sign_in`, `sign_out`, `sign_out_and_unbind`, and the People commands `list_people`,
  `list_tenant_members`, `add_person`, `remove_person`, `set_person_role` in `app/plugin/src/people.rs`, `list_workspaces` in `app/plugin/src/workspaces.rs` (discovery rows, the one this database is bound to marked `current`, each with the local database that carries it) and `switch_workspace` (activates that database), plus `confirm_first_sync`, `subscribe_conflicts`, the latter forwarding the daemon's `WatchConflicts` as `sync:conflict` events, and `list_saved_copies`, the daemon's `ListSavedCopies` over the local conflict journal, and `list_refused_relationships`, `dismiss_refused_relationship` and `dismiss_all_refused_relationships` in `app/plugin/src/refused.rs` (the daemon's calls of the same names over the refused typed edges in this device's sync state), and the collection admin commands `list_members`, `set_member`, `remove_member`, `open_collection_to_everyone` and `collection_admin_state` in `app/plugin/src/collections.rs`: the daemon's `ListMembers`, `SetMember`, `RemoveMember`, `OpenCollectionToEveryone` and `GetCollectionAdminState`, which map the cloud's membership functions and its `collection_admin_state` probe; a daemon without a call answers UNIMPLEMENTED at once and the command says to update), generated from the daemon's own proto file. The app crate grants
  them through its own capability file (`app/capabilities/sync-window.json`) and depends directly on
  every plugin crate a capability names; a test fails when one is missing.
- **Frontend.** Core's frontend is built in the pinned core checkout `.core/` with
  `NODESPACE_EXTENSIONS=app/frontend/index.ts`. The Sync frontend imports only
  `@nodespace/extension-api`, `@tauri-apps/api` and `svelte` (`bun run check:app-frontend`).
  It contributes the account card (sign-in, signed-in workspace, "Sign in again", bind failures,
  sign-out) to the Sync settings section and to core's `collaboration.entry` slot, and a
  first-launch prompt as an `app-shell-modal` chrome contribution. It also contributes a badge to core's `database.row` slot of the Databases settings page
  (`database-badge.svelte`, logic in `database-badge.ts`): "Syncs to workspace" for a database whose registry entry carries the
  workspace binding the daemon mirrors (`sync_bound_tenant_schema`), "Local only" for one that does not, nothing for a database the registry does not hold. The workspace states are two more
  chrome contributions: `bind-choice-dialog.svelte` (`app-shell-modal`; names the workspace and says the current database is kept and set aside; the owner's first bind offers "Use my current database" or "Create a new database"), `first-sync-dialog.svelte` (`app-shell-modal`; shown while the bound database has not confirmed; the workspace name and node count the
  daemon reports, Confirm calls `confirm_first_sync`, Not now keeps the database bound and shares nothing, and
  the account card's "Review and confirm" reopens it) and `state-notices.svelte` (`app-shell-overlay`; the
  removed notice with "Sign out and unbind", the suspended notice, and the conflict toast, which merges a burst
  into one toast). They are driven by the daemon's status and conflict streams, never polled. Core connects the
  plugin to the daemon only after its daemon start attempt, seconds after the webview is up on a first launch:
  until then every plugin command that needs the daemon fails with "the Sync daemon is not connected yet" (the
  uninstall still runs and reports that it could not sign out), except the two subscriptions, which the plugin keeps
  and starts at `connect` (the status forwarder's first event is the daemon's current state), so the UI mounted
  earlier recovers by itself. The account card's unavailable view offers Sign in and Try again.
  `app/frontend/account.ts` and `app/frontend/workspace-state.ts` hold the logic (daemon status to view)
  without Svelte or Tauri. The two `app-shell-modal` dialogs take turns with every other modal on screen
  (`app/frontend/modal-turn.ts`): core's dialog locks the page while open, and core's own first-launch wizard
  is not in the slot, so a Sync dialog waits while another `aria-modal` element is shown, steps aside
  unanswered when one appears, and only one Sync dialog is shown at a time. The Saved copies section (`saved-copies-section.svelte`, logic in `saved-copies.ts`) lists the texts the
  conflict journal holds (an edit a later one replaced, a note not yet synced when the person was removed) with a Copy
  button; it reads the journal file through the daemon, so it shows signed out too, and is hidden while the journal is empty.
  The Not synced section (`refused-section.svelte`, logic in `refused.ts`) lists the relationships the status text
  counts as not synced, with a Dismiss button for each and a Dismiss all button. The daemon keeps a dismissal in the
  sync state (`dismissed_refused_edges`, with the refusal's reason and properties): a dismissed edge is no longer
  listed, counted or offered again until its record changes, and no node or relationship changes.
  The People section
  (`people-section.svelte`, logic in `people.ts`) sits below the card in the Sync settings section: it renders for the
  owner and tenant admins only (the viewer's role is read from the roster by the signed-in address; an unknown role
  shows nothing), lists people with a role-aware set of row controls, and shows every refusal as the database's own
  text. The database enforces the rules; the section only hides controls.
  The collaboration interface is two more contributions: a `treeItemActions` lock on a collection's row
  (`collection-lock-action.svelte`) and the roster dialog it opens (`collection-roster-dialog.svelte`, an
  `app-shell-modal` chrome contribution). What shows comes from the database's `collection_admin_state` answer for the
  collection, kept in `collab-store.ts` (dropped when the session or database changes) and turned into controls by
  `collection-admin.ts`: the lock for the collection's admin, for the owner only as the backstop of a collection with
  no active admin, for whoever may restrict an open collection, never for a private one; the first member and the
  Admin level only where `caller_may_restrict`; "Open to everyone" behind a confirmation. Levels read Admin / Editor /
  Viewer on `admin` / `modify` / `readOnly`. There are no invite or workspace-removal controls (that is the People
  section). A refusal is worded by `explainRefusal` from the database's own text; a contribution that throws is
  isolated (`isolated()`, and a boundary inside the dialog) and logged once.
- **Config.** `app/tauri.conf.json` and `app/Info.sync.plist` are generated from core's config at the
  pin plus `app/tauri.overlay.json` (`bun run gen:tauri-conf`; it refuses a core checkout that is not at
  the pin). Identifier `com.nodespace.desktop`; the bundle's `NodeSpaceProduct` is `sync`. Core's
  `binaries/nodespaced` sidecar entry is kept: the Sync daemon is staged at that path.
- **Update check.** The check, the semver comparison and the banner are core's
  (`nodespace_app_lib::update_check`); the app supplies only `update_source()` in `app/src/main.rs`:
  `GET https://sync.nodespace.ai/sync/latest-version` and a Download link to the page
  `https://sync.nodespace.ai/`. The running version compared is the Sync release version
  (`app/Cargo.toml`, stamped into `tauri.conf.json`), not `NodeSpaceCoreVersion`. Every failure
  (offline, a non-2xx such as the Worker's 503 `sync_version_unconfigured`, a blank or malformed
  version) means no banner. `app/src/update_check_tests.rs` and `scripts/update-source.test.ts` hold this.
- **Installing an update.** `update/` (`nodespace-sync-update`) is the only updater (no third-party
  updater; `app/src/update_check_tests.rs` holds it). Staging downloads the package core's offer names to
  `~/.nodespace/updates/<version>/` (resumable, cancellable, https-only redirects), refuses it unless the
  SHA-256 matches, `pkgutil --check-signature` reports it notarized and signed by the compiled-in team's
  Developer ID Installer, and the app unpacked by `pkgutil --expand-full` (no scripts run) satisfies the
  team's `codesign -R` requirement, is accepted by `spctl --type exec` as notarized, and is the offered
  version, newer, on a core no older; then records it in `staged.json`. At apply time the record is checked
  again and the helper `nodespace-update-helper` takes over after the app has exited: it swaps the bundle's
  `Contents` with `renamex_np(RENAME_SWAP)` under a journal (`apply::recover` finishes or undoes a swap at
  the next start), checks that the answering daemon runs from the new bundle, and swaps back on failure;
  anything the swap cannot reproduce (a package whose install stamp, the build's record of its install
  scripts and of every entry outside the bundle with its mode, owner and content, is not the one installed
  here; a bundle this user cannot swap) goes through `installer` behind the administrator prompt. That
  route runs only the root step the package installed, `/Library/Application Support/NodeSpace/install-update.sh`,
  and only when root alone owns it and every directory above it, under `env -i`; the step installs a
  root-owned copy checked again as root and names the package file's owner as the person to hand the app
  to. A Mac whose release has no such step (0.1.19 and older) gets the download link instead. The helper
  holds a lock on the update's directory, so recovery never acts on a live swap; the journal is written
  before the daemon is stopped, and a directory with a journal is never cleaned up. Only "restart to update" relaunches; a quit that stopped the daemon leaves it stopped; a
  logout or shutdown installs nothing. The app never stops or restarts the daemon. The daemon's
  `PrepareForUpdate` (an optional early drain) pauses sync and always ends: `ReleaseUpdateHold`, its hold
  deadline (10 minutes by default), or the daemon being stopped.
- **Core artifacts.** The CLI and the skill installer are fetched from core's release
  (`bun run fetch:core-artifacts`, checksum-verified), never built from source here.
- **Lockfile.** `Cargo.lock` must resolve the same Tauri-family and tonic versions as core's lock at the
  pin (`bun run check:core-lock`, `--fix` aligns them).
- **Local build.** `bun run build:app` makes an unsigned debug `.app`. It never launches anything.
- **Not built here yet.** Signing and notarization (the installer pipeline) and the embedding model.

### Core Canary and Mirrored Workarounds

A scheduled job (`.github/workflows/canary.yml`, `bun run canary` locally) moves the core pin
without committing and runs the checks, so a core change that would break Sync is seen the night
it lands, not when we next bump. The checks are the workspace compile, the app checks (lock
alignment, the generated Tauri config, the app crate and plugin tests, core's frontend built with the
Sync extension, `svelte-check`, the Sync frontend tests, the import boundary) and the mirrored
workarounds; the header of `scripts/canary.ts` lists them with their commands. The app checks put a
checkout of core at the new pin in `.core/` (git-ignored) and need the Tauri system libraries on Linux. Every workaround in this repo that **mirrors core code** (a
copied test, a repeated build-script loop) carries a comment directly above it naming
the core file it mirrors, and has one entry in `canary/mirrors.json` (`workaround`, `mirrors`,
`sha256`, `note`; the format is in the header of `scripts/canary.ts`). The canary hashes the
mirrored file at the target core revision and fails, naming the entry, when it changed: a quiet
core change that does not break the build would otherwise leave the copy stale. Registered today:
the copied window-capability test (`app/src/window_capability_tests.rs`), the sidecar staging loop
of `app/build.rs`, and core's gate-lock module with its tests (`scripts/gate-lock.ts`, `scripts/gate-lock.test.ts`,
`scripts/gate-lock.race-worker.ts`). If one bites twice, that is the signal for core to add a generic hook.

### Following a Core Release

`.github/workflows/follow-core-release.yml` (a manual run with a core tag, or a repository dispatch event of type
`core-release` carrying `core_ref`) does what a person does on a core update, through `bun run follow:core-release
--core-ref <vX.Y.Z | commit> [--execute]` (`scripts/follow-core-release.ts`, tested by its `.test.ts`; the workflow only
starts it). On a throwaway tree it resolves the release to one commit, checks core out in `.core/`, raises the patch version
(`app/Cargo.toml`, `nodespaced-sync/Cargo.toml`, the two `Cargo.lock` entries), moves every pin with `bun run bump:core-rev`,
then runs, stopping at the first that fails: the core lock alignment (`check:core-lock`), core's own shape record check run in
`.core/`, a comparison of core's shape level and floor at the old and new pin (a different level stops the run; a different hash at
the same level does not), `bun run check:previous-release` and the pre-push gate's test suite on CPU. All passed: with
`--execute` it pushes the branch `core-follow/<tag>` and writes `follow-core-release-result.json` and the step outputs
`result`, `branch`, `version`, `core_rev`; it publishes, tags and releases nothing. A stop: nothing is pushed, one open issue titled
"Sync stopped following a core release" (created when absent) gets a comment naming the core release and the check, and the run
fails. Without `--execute` nothing leaves the machine (the tree is still edited, so use a throwaway clone). The hosted job does
not run the app crate's tests or the frontend checks (they need core's built frontend, as the canary's job does): the canary
covers those.

### Pre-Push Test Gate

There is no CI runner for the Rust tests in this repo, so `.githooks/pre-push` — which runs
`bun run scripts/test-gate.ts`, i.e. the Sync frontend import-boundary check
(`scripts/check-sync-frontend-imports.ts`, a fast script that needs nothing from `.core/`), then `cargo test --workspace` and then
`cargo clippy --workspace --all-targets -- -D warnings` — is the only automated gate
standing between a local change and `main`.

Before anything else the gate takes the machine slot `/Users/Shared/nodespace-gate/machine.lock`, the
lock nodespace-core's merge gate and `test:changed` take, so this gate never runs beside another heavy
run on the machine (it uses every core, and runs beside a core gate timed both out). It queues behind
the holder, printing who holds it; after two hours it refuses the push rather than run unserialized.
`scripts/gate-lock.ts` is a copy of core's file, because the two must share the lockfile format and the
queue protocol: copy it again when core changes it, never edit it here. `NODESPACE_GATE_NO_LOCK=1`
skips the lock for someone who knowingly wants overlapping runs.

The gate sets `NODESPACE_FORCE_CPU=1` in the environment of every child it starts (`gateEnv` in
`scripts/test-gate-plan.ts`), unconditionally, so daemon tests load the embedding model on the CPU only
and never offload it to the GPU.

The gate runs `cargo test --workspace`, except that it excludes the app crate (`nodespace-sync-app`)
when core's icons and built frontend are missing from `.core/` (`scripts/test-gate-plan.ts` decides;
without them `tauri::generate_context!()` cannot compile). It prints a `SKIPPED` line naming the
missing paths, so the gap is never silent; the app crate's tests then run only in the canary
(`bun run canary`, scheduled nightly and on a moved pin) or after you set up `.core/` as described in the app section above.
Clippy (warnings denied, test code included) runs on the same set of packages: the daemon and the app
plugin crate (`tauri-plugin-nodespace-sync`) do not read `.core/`, so they are linted in every tree, and
only the app crate waits for `.core/`. The canary runs `cargo check`, not clippy.

- The hooks are **tracked files in a tracked directory**. `.githooks/pre-push` exists the
  moment a working tree exists, including a tree created by `git worktree add`, which copies
  nothing that is untracked or generated.
- `core.hooksPath` is set to `.githooks` by `scripts/install-git-hooks.ts`, which `bun install`
  runs through the `prepare` lifecycle script. Run it directly with `bun run hooks:install`.
- That setting lives in the clone's **shared** local config, so wiring it once in any tree
  covers every worktree of that clone — including worktrees created later.
- **A fresh worktree needs no `bun install` of its own.** The gate needs only `bun` and
  `cargo` on PATH.
- Every reachable failure path exits non-zero and explains itself. If the gate cannot run, the
  push is refused — it is never waved through in silence.
- The one thing that cannot travel with a checkout is the config itself: git will not let
  tracked content enable its own hooks, so a clone where the wiring step has never run has no
  gate and no way to say so. That is why `bun install` is the first line of the Quick start.
- Bypass with `git push --no-verify`, reserved for WIP Handoff Commits.

Verify a tree is gated by watching for the `▶ cargo test --workspace` and `▶ cargo clippy` lines on push, or by
running `bun run hooks:install`, which reports the wiring it found.

### Dev-only: file-backed Sync session (`NODESPACED_SYNC_SESSION_DIR`)

A **debug** `nodespaced-sync` keeps its Sync session across restarts without the OS keychain when
`NODESPACED_SYNC_SESSION_DIR` is set to an absolute directory. The session then lives in
`<dir>/session-<tenant schema>-<account>.json` (mode `0600`, written to a temp file and renamed;
the directory is created `0700`). Sign-out deletes the file; a corrupt or unreadable file counts as
no session. This lets a dev or rig daemon sign in once and resume on every restart
(`resuming persisted Sync session` in its log).

- Debug builds only. The file store does not exist in release builds and nothing in them reads the
  variable (`tests/session_dir_source_guard.rs` fails if a read escapes `cfg(debug_assertions)`).
  Release builds use the keychain exactly as before.
- Use one directory per daemon home. A directory that is not absolute, or that is group- or
  world-accessible, is refused: the daemon then saves and resumes no session, and does not fall back to
  the keychain. A directory that is a symlink, or is not owned by the current user, is refused too.
- Only the Sync session uses the file store. The user-credential secret set/delete command path
  (`SecretServiceImpl::keychain_with_presence`) is separate and still uses the real OS keychain when
  the variable is set.
- Honest caveat: any process of the same macOS user can read these files, which the keychain would not
  allow. The boundary is discipline: never `cat` or copy a session file, never log its contents, never
  move one between machines, and delete the directory when the test identity is no longer needed.

### Code Quality

- Follow Rust formatting standards (`rustfmt`)
- Use `clippy` for lint checking — fix all warnings properly
- Implement comprehensive error handling with `anyhow`/`thiserror`
- No `unwrap()` or `expect()` in production code paths — use proper error propagation
- No `#[allow(dead_code)]` — delete unused code
- No `#[allow(clippy::*)]` — fix the lint issue properly

### Testing

```bash
# Run all Rust tests
cargo test

# Run tests for a specific module
cargo test sync_service

# Run with output
cargo test -- --nocapture

# Clippy lint check
cargo clippy -- -D warnings

# Format check
cargo fmt -- --check
```

### Quality Checks Before PR

```bash
# MANDATORY: Run all tests
cargo test

# MANDATORY: Lint check (must pass with zero warnings)
cargo clippy -- -D warnings

# MANDATORY: Format check
cargo fmt -- --check

# Fix formatting if needed
cargo fmt
```

### Git Workflow

**Never push code to `main`.** Every change to code, configuration, workflows or scripts reaches `main` through a pull request, and `git push --force origin main` is forbidden. The documentation-only exception of "NodeSpace engineering standards" applies: a change that touches only documentation prose (`CLAUDE.md`, `README.md`) may be committed to `main` without a pull request; anything that instructs agents or runs as tooling (`.claude/commands`, `.claude/skills`, `.claude/settings.json`, any other Markdown that carries agent instructions) goes through a pull request.

Push a branch with `git push origin HEAD`; the pre-push hook runs the gate on it. Open the pull request with `gh pr create --repo NodeSpaceAI/nodespace-sync --base main`, and record it on the issue in the workspace.

#### Merging

The user has approved merging once the review loop ends with no re-review needed on the latest commit. Sync has no review skill of its own yet, so the loop uses the shared skills: a fresh review agent follows the skill "Reviewing an Issue", and the implementer follows "Addressing Review Findings" after every review (STEP 10 of "Working an Issue in a NodeSpace Repository"). A documentation-only change and a graph-only edit are exempt from the review loop and merge on the gate alone; the pull request body names the exemption. A documentation-only Markdown change is committed and pushed to `main` directly, with no worktree or pull request. A small code change is exempt only once "NodeSpace Sync standards" defines such an exemption; until then every code change is reviewed. Then the agent that owns the pull request runs `bun run merge <PR#>` itself, and does its own cleanup after it lands. Each review step runs in the same turn as the one before it: when the addressing skill decides a re-review is needed, the agent starts a fresh review agent itself and does not wait to be asked. If a re-review is needed, a finding needs the user's decision, or the user has said to hold, the agent stops and says so. A spec or decision to approve, a deletion in the workspace and any other real decision stay with the user. Before merging, the agent files the follow-ups that are real, scoped and not already covered, and skips nits and duplicates (the skill "Handling Scope Found While Implementing"). Never merge with `gh pr merge`: this repository has no CI for the Rust tests, so `bun run merge` is the only full test run of a change as it lands.

`bun run merge <PR#>` (`scripts/merge-pr.ts`), run from the primary checkout after `git pull origin main`:

- refuses a pull request that is not open, is a draft, targets another branch or whose head is not pushed;
- builds `origin/main` plus the pull request's net change in the persistent gate checkout `.worktrees/_gate` (its own `target/`, git-ignored; never the primary checkout), refusing on a conflict;
- runs the pre-push gate (`scripts/test-gate.ts`, see "Pre-Push Test Gate") there with `NODESPACE_FORCE_CPU=1`, taking the same machine slot, and prints the tail of the gate output when it fails;
- lands it with `gh pr merge --squash --delete-branch --match-head-commit <the tested head>`, after checking that neither the branch nor `main` moved while the gate ran;
- finds the issue by the `pull_request` url recorded on it (never from the pull request text), moves it to Ready to Merge when it takes the pull request, records the merged commit on it and marks it Done when it lands, and sends it back to Changes Requested with the reason as a comment when it refuses. With no reachable workspace daemon the merge still lands and the command prints what it could not write; record that by hand with `nodespace --database NodeSpace node update <id> --version <v> --properties '{"commits": [...]}'` (the list is written whole) and `nodespace --database NodeSpace node set-status <id> done`.

The workspace is the database named `NodeSpace`, not the CLI's default: pass `--database NodeSpace` (or set `NODESPACE_DATABASE`); the command uses it on every `nodespace` call, prints it, and refuses before the gate and the merge when none is given (only `--dry-run`, which never touches the workspace, runs without one).

`bun run merge <PR#> --dry-run` gates without merging and writes nothing. It leaves out core's team queue, stacking of several pull requests and eval gates: one machine, one pull request at a time. After it lands, remove your worktree and local branch and `git pull origin main`.

#### Feature Branches

- Branch naming: `<short-description>` (no issue numbers)
- Commit messages describe the change; they carry no issue or pull request numbers

#### AI Attribution Rule

**NEVER include any AI-tool attribution in commit messages, PR descriptions, PR comments, issue comments, or any other output.** That means no `Co-Authored-By` trailer, no "Generated with Claude Code" footer and no "🤖" line.

### Mid-Implementation Commits & Session Handoffs

When an issue is lengthy, commit work-in-progress to enable fresh session pickup:

```
WIP: [Brief description of what was accomplished]

## Completed in This Session
- [x] Phase 1: [Specific accomplishment]
- [x] Phase 2: [Specific accomplishment]

## Remaining Work
- [ ] Phase 3: [What needs to be done next]
- [ ] Phase 4: [Subsequent task]

## Current State
- Files modified: [List key files changed]
- Tests status: [Passing/Failing/Not yet written]
- Known issues: [Any blockers or concerns]

## Context for Next Session
[2-3 sentences explaining the approach, decisions made, and what to focus on next]

## Acceptance Criteria Status
From the work item:
- [x] [Completed criterion]
- [ ] [Remaining criterion]
```

Push WIP commits immediately so the next session can pull them.

## Subagents and Slash Commands

### Specialized Subagents

Use specialized subagents for tasks that warrant isolated context (e.g., a deep code review or a focused refactor). When commissioning a subagent, include these instructions:

```
IMPORTANT SUBAGENT INSTRUCTIONS:
- DO NOT repeat the startup sequence — the main agent has already completed this
- You are working on an EXISTING feature branch with the work item already claimed in NodeSpace
- Focus ONLY on the specific technical task assigned to you
- DO NOT commit changes or create pull requests — the main agent handles git operations
- Follow all project standards but skip administrative steps
- Return control to the main agent when your technical work is complete
```

### Slash Commands

| Command | Purpose |
|---------|---------|
| `/pragmatic-code-review` | Comprehensive PR review — posts findings on the PR with a binary APPROVE / REQUEST CHANGES verdict; it never merges |
| `/address-review` | Systematically address code review feedback; guards against duplicate comments; waits for CI before declaring the PR ready; it never merges |

These commands predate the shared review skills. The review loop and the go-ahead to merge are those under "Merging"; where a command says only the user decides a merge, the go-ahead there holds.

### Lessons Learned

When a mistake is caught during development or review, the fix MUST be recorded here in **CLAUDE.md** — not just in agent memory. CLAUDE.md is the shared source of truth for all engineers and agents. Agent memory is personal and ephemeral; CLAUDE.md is durable and team-wide.

- **CI pipeline status MUST be verified at every stage.** PRs have been approved and reviewed with failing CI because nobody checked. CI status is now a mandatory check in three places: (1) after pushing a PR (`gh pr checks --watch`), (2) during `/pragmatic-code-review` (failing CI = automatic REQUEST CHANGES), and (3) during `/address-review` (verify CI passes after pushing fixes). A PR with failing CI is NEVER ready for review, approval, or merge.

- **Reviewers MUST wait for CI to settle before submitting a review.** A stale review written against a commit whose CI has not yet finished is invalid — any CI-related claim in it will go stale within minutes. `/pragmatic-code-review` waits: if CI is still running on the head commit, wait or defer — do not submit a review.

- **CI status scripts must handle both `CheckRun` and `StatusContext` types.** GitHub's `statusCheckRollup` returns two different object types: `CheckRun` (GitHub Actions, with a `conclusion` field) and `StatusContext` (external integrations, with a `state` field). Checking only `.conclusion` causes `StatusContext` entries to appear as PENDING even when they've succeeded, blocking all reviews and merges. When writing jq filters against `statusCheckRollup`, always normalize: use `.state` for `StatusContext` (`__typename == "StatusContext"`) and `.conclusion` for `CheckRun`.

- **A git hook MUST NOT live in a generated, git-ignored directory.** The pre-push test gate
  used to be wired through husky's generated `.husky/_` wrapper. That directory is created by
  `bun install` and ignores itself, so `git worktree add` — the convention for parallel agent
  work — produced a tree with no hook in it. Git found nothing to run and pushed with no
  output and no warning, which cost this repo real ungated pushes before anyone noticed. Hooks
  now live in the tracked `.githooks/` directory, so they arrive with the working tree itself.
  The general rule: if a gate's presence depends on a step someone can skip, it will be
  skipped, and skipping it must be loud.

- **Never mutate process-global state from code the test harness can reach.** `cargo test` runs
  every test in one process on a thread pool, so anything process-wide — `umask(2)`,
  environment variables, the current working directory — is shared by tests that know nothing
  about each other. The UDS bind used to narrow the process umask to `0o177` around
  `bind()`, and a test exercised that path under a deliberately permissive umask. Every
  concurrent test that created a directory in that window got it back without its execute bit
  (`0o777 & !0o177 == 0o600`), so unrelated tests failed on their own brand-new temp directory
  with `Permission denied (os error 13)`. That single test made roughly one full-suite run in
  three red — and since the pre-push gate is the only gate here, it blocked a third of
  legitimate pushes. Reach for a mechanism scoped to the operation instead (here: an
  owner-only containing directory, checked fail-closed), and treat "the failure is on a path
  the failing test just created itself" as the signature of exactly this class of bug. The
  sibling trap when you do: `create_dir_all` applies the umask to a default `0o777`, so
  create-then-`chmod` still leaves a window — and a descriptor another process opens during it
  keeps resolving names inside afterwards, because resolution from an existing directory
  descriptor never re-checks the execute bit. Ask for the mode at creation
  (`DirBuilder::mode`); the umask can only clear bits, so the request is a ceiling.

- **A concurrency test must assert what the design guarantees, not what one scheduling order
  happens to produce.** The N-concurrent-refresh test asserted that all ten callers return
  `Refreshed`. The design only guarantees at most one network round-trip: a caller that reaches
  its pre-lock due-check after the winner has already swapped the token store correctly returns
  `Skipped`, and which callers land where is the scheduler's choice. Assert the real invariant
  (one round-trip, every caller usable), and cover the interleaving-specific branch with a
  separate test that forces the interleaving instead of racing for it.

## Implementation Checklist

The steps are those of "Working an Issue in a NodeSpace Repository". The Sync commands for them:

- Before changing anything: a worktree of your own, the baseline `cargo test --workspace`, the issue claimed in the workspace.
- Before each commit: `cargo test --workspace`, `cargo clippy --workspace --all-targets -- -D warnings` and `cargo fmt -- --check` (the pre-push hook runs the first two), and `bun test scripts/` for a change to a script.
- Pull request: the test status in its description (baseline against current), recorded on the issue.
- Review and merge: as under "Merging" above.

## Repository Structure

```
nodespace-sync/
├── src/
│   ├── lib.rs                    # Crate root — public API
│   ├── sync_service.rs           # CloudSyncService (main Tokio task)
│   ├── auth/                     # OAuth PKCE, token refresh, session management
│   ├── push/                     # Local → cloud push path (domain event consumer)
│   ├── pull/                     # Cloud → local pull path (Supabase Realtime bridge)
│   ├── echo/                     # Echo prevention (origin tagging + version cache)
│   ├── conflict/                 # Conflict detection and LWW resolution
│   ├── reconnect/                # 5-phase reconnect flow
│   ├── migration/                # Per-item push primitives shared by the live push and the sweep
│   └── state/                    # Sync state persistence (cursors, version maps)
├── tests/                        # Integration tests
├── scripts/                      # Bun/TypeScript tooling (test gate, core-rev bump, hooks)
├── reference/core-sync-origin/           # Verbatim copy of core's former sync code for the sync rebuild; never built
├── .githooks/                    # Tracked git hooks — pre-push test gate
├── Cargo.toml                    # Dependencies (includes nodespace-core git dep)
├── CLAUDE.md                     # This file
└── .claude/                      # Claude Code configuration
    ├── commands/                 # Slash commands (/pragmatic-code-review, /address-review)
    └── settings.json             # Permissions
```

**Note**: This structure is the target layout. Files will be created as implementation progresses.

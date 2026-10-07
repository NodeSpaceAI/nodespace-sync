# Index of core's Pro code in this copy

Every file under `packages/` and `scripts/` here is byte-identical to nodespace-core at commit
`a7d2f93d37c9e27eb2a9d05d6eae25c8bff86ad5` (see [`README.md`](README.md)), so every line number
below is core's line number at that commit.

Each entry is one line, so it can be grepped:

```
- `<core path>:<first line>-<last line>` `<symbol>` (<category>) — <what it is>
```

Categories are the rows of ADR-081 section 4:

| Tag | Meaning |
|---|---|
| A | Pure Pro feature code |
| B2 | A sync or access-control concept in core's data model |
| B3 | Edition branching |
| C | Turn-on and upsell; not part of step 1, copied only as context |

Examples: `grep -n 'pro_sync' INDEX.md`, `grep -n '(B3)' INDEX.md`,
`grep -n 'database_manager.rs' INDEX.md`.

Core split its desktop Tauri crate after ADR-081 was written (core commit
`ca6a50e0f86c5fe61dd8bd637567d808c96fe839`), so files ADR-081 places under
`packages/desktop-app/src-tauri/` are under `packages/desktop-app/app-lib/` here, apart from
`tauri.pro.conf.json`, which stayed in `src-tauri/`.

Sections:

1. [Coverage of ADR-081 section 4](#1-coverage-of-adr-081-section-4)
2. [Whole Pro files](#2-whole-pro-files)
3. [Pro parts of shared files](#3-pro-parts-of-shared-files)
4. [Pro code removed from core before this revision](#4-pro-code-removed-from-core-before-this-revision)
5. [Files with Pro-marker hits that are not copied](#5-files-with-pro-marker-hits-that-are-not-copied)
6. [Pro-marker counts at this revision](#6-pro-marker-counts-at-this-revision)

## 1. Coverage of ADR-081 section 4

Desktop-app paths are relative to `packages/desktop-app/`, as in ADR-081. "Diff" means a file in
[`removed-before-snapshot/`](removed-before-snapshot) (section 4 below).

### A. Pure Pro feature code

| ADR-081 item | Where it is in this copy |
|---|---|
| Pro Tauri commands (27 `pro_*`, their DTOs, the Worker URL) | `app-lib/src/commands/pro_sync.rs` (whole file; all 27 commands, registered in `app-lib/src/lib.rs`) |
| Pro daemon client (`WatchSyncStatus` probe, `rebind()`) | `app-lib/src/services/pro_client.rs` (whole file) |
| Pro proto and its build | `app-lib/proto/nodespace_pro.proto` (whole file); the Pro step in `app-lib/build.rs` and the `tonic-build` / `protoc-bin-vendored` build dependencies in `app-lib/Cargo.toml` (section 3); `scripts/refresh-pro-proto.ts` (whole file) |
| Pro startup wiring (probe, `pro:tier-detected`, command registration; `ProClient::rebind`) | `app-lib/src/lib.rs`, `app-lib/src/commands/nodes.rs`, `app-lib/src/commands/mod.rs`, `app-lib/src/services/mod.rs` (section 3) |
| Pro update source (`PRO_LATEST_URL`) | `app-lib/src/update_check.rs` (section 3) |
| Pro bundle overlay | `src-tauri/tauri.pro.conf.json` (whole file) |
| Pro stores and services | `src/lib/stores/pro-sync.svelte.ts`, `src/lib/stores/membership.svelte.ts`, `src/lib/services/membership-service.ts` (whole files) |
| Pro UI registration (`pro-plugin.ts`; `resolveProSyncVariant`, `isProSyncActive`, `ProSyncVariant`) | `src/lib/plugins/pro-plugin.ts` and `src/lib/plugins/pro-sync-variant.svelte.ts` (whole files). The three variant symbols moved out of the UI-extension registry into `pro-sync-variant.svelte.ts` in core commit `faf64e3b1efc41cbda72444ab91bf10500924bd9`; the registry keeps only the `./pro-plugin` import in `src/lib/plugins/ui-extensions.svelte.ts` (section 3) |
| Collaboration UI and modals | `src/lib/components/collaboration/*` (4 files), `first-pro-consent-modal.svelte`, `first-pro-consent-slot.svelte`, `pro-relogin-modal.svelte`, `pro-relogin-slot.svelte` (whole files) |
| Account, admission and synced-database settings | `account-settings.svelte` (with the "NodeSpace Pro" card), `workspace-members-card.svelte`, `add-synced-database-dialog.svelte` (whole files); the sync parts of `database-settings.svelte` (section 3, and diff `969f93f0`); the Account-section gating, which now lives in `settings-categories.ts` and `settings-pane.svelte` rather than `settings-sidebar.svelte` (section 3) |
| Pro residue in shared files | `app-shell.svelte`, `database.svelte.ts`, `debug-channel.ts` (section 3); the bound-tenant root of `collections.svelte.ts` (diff `25ae1eee`); the `sync:*` listeners of `tauri-sync-listener.ts` (diff `9595c100`) |
| Free-user guardrail suite | `src/tests/free-user-guardrail.test.ts` (whole file) |
| Pro-only agent guidance | `packages/skill/references/shared-workspaces.md` (whole file); the "Shared Workspaces (Multi-User)" section of `packages/skill/SKILL.md`; the embedding of that file into every local-agent session in `packages/agent/src/agent_catalog/context_assembly.rs` (section 3) |

### B2. Sync and ACL concepts in core's data model

| ADR-081 item | Where it is in this copy |
|---|---|
| Settings-node sync fields (`sync_enabled`, `auth_status`, `bound_tenant_schema`, `bound_tenant_collection`) in `core_schemas.rs`, `DatabaseSettingsNodeBehavior` and their accessors in `node_service/mod.rs` | Removed from core before this revision: diff `0dd37c81` |
| `bound_tenant_*` in `database_service.proto`, the registry, the tray and the desktop DTOs | `packages/proto/proto/database_service.proto`, `packages/daemon/src/services/database_manager.rs`, `packages/daemon/src/services/database_service.rs`, `packages/daemon/src/tray.rs`, `app-lib/src/commands/database.rs`, `src/lib/stores/database.svelte.ts` (section 3); the tray's synced label: diff `c6928220` |
| Restriction (`restrictedToMembers`, `member_of` permission levels, the restricted-collection read in `embedding_roots.rs`) | `packages/core/src/models/core_schemas.rs`, `packages/nodespace-types/src/schema.rs`, `packages/core/src/db/sqlite_store/embedding_roots.rs`, `packages/core/src/services/node_service/embedding.rs`, `packages/core/src/services/node_service/mod.rs`, `packages/core/tests/it/scalar_field_type_validation_test.rs` (section 3) |
| AI-chat privacy machinery (`seed_personal_ai_chat_collection_if_needed`, the `personal_collection_id` default, the `play-core-ai-chat-privacy` Play) | `packages/core/src/services/node_service/mod.rs`, `packages/core/src/playbook/core_plays.rs` (section 3). The Play's text is the wording core merged on 2026-10-01 |
| Cloud-embedding surface (`embedding.origin`, `idx_emb_modified`, `apply_remote_embeddings`, `embeddings_modified_since`) | `embedding.origin`: `packages/core/src/db/schema.rs` (section 3). The rest was removed before this revision: diff `dac00a70` |
| `node.sync_seq` | `packages/core/src/db/schema.rs` (section 3) |
| Sync-only conflict kinds (`SupersededEdit`, `DuplicateReactiveCreate`) | `packages/core/src/models/conflict.rs`, `packages/core/src/services/node_service/conflicts.rs`, `packages/proto/proto/node_service.proto`, `src/lib/stores/conflicts.svelte.ts`, `src/lib/components/conflicts/conflicts-pane.svelte` (section 3) |

### B3. Edition branching

| ADR-081 item | Where it is in this copy |
|---|---|
| Compile-time Pro edition (`is_pro_build()`, `NODESPACE_PRO_*`, Pro binary name, launchd labels, plist environment) | `app-lib/src/daemon_setup.rs` (section 3) |
| Pro socket, pid and marker variants | `app-lib/src/services/grpc_client.rs`, `app-lib/src/incompatible_database.rs`, `packages/proto/src/socket.rs`, `packages/daemon/src/incompatible_database.rs` (section 3) |
| The daemon's `pro` feature (`Cargo.toml`; `edition()`, `--edition`, the Pro socket default in `main.rs`; the tray's `cfg!(feature = "pro")`) | Removed from core before this revision: diff `8e24544d`. `packages/daemon/src/main.rs` still carries Pro socket rows (section 3) |
| CLI socket discovery | `packages/cli/src/lib.rs`, `packages/cli/src/commands/uninstall.rs` (section 3) |
| Community installer guard (`--edition` check) | `scripts/pkg-resources/postinstall` (section 3) |

### C. Turn-on and upsell

Not part of step 1. The Labs `syncEnabled` flag and the "Team synchronization" card are copied as
context, because the Account-section gating and the Pro variant machine read the flag:
`src/lib/stores/labs-flags.svelte.ts` and `src/lib/components/settings/sections/labs-settings.svelte`
(section 3). The root README's "Pro tier" section is not copied (section 5).

### B1 and D: not copied

The generic seams of B1 (daemon router factory, subtree access gate, the outbound change feed, the
UI extension registry, the app entry point) and the local infrastructure of D stay in core and are
not Pro code. Two of them were renamed before this revision: the outbound change feed is
`subscribe_to_events_excluding_origin` / `set_excluded_event_origin` (core commit
`0d82377ba0d5db677a8d6b3eda352b72a8ad88aa`), and `get_multi_membership_edges` became the generic
`member_of_edges` (core commit `3c25685de1ee4ff21982aa23b3ece19451dded89`).

## 2. Whole Pro files

Every line of these files is Pro (A). They are listed here, not line by line.

- `packages/desktop-app/app-lib/src/commands/pro_sync.rs:1-1219` (A) — the 27 `pro_*` Tauri commands, their DTOs and the Worker URL
- `packages/desktop-app/app-lib/src/services/pro_client.rs:1-360` (A) — `ProClient` / `ProTier`: the gRPC client for `nodespace.pro.v1.CloudSyncService`, the `WatchSyncStatus` tier probe and `rebind()`
- `packages/desktop-app/app-lib/proto/nodespace_pro.proto:1-437` (A) — the vendored Pro proto (`nodespace.pro.v1`)
- `packages/desktop-app/src-tauri/tauri.pro.conf.json:1-15` (A) — the Pro bundle overlay (Pro daemon sidecar, bundle resources)
- `scripts/refresh-pro-proto.ts:1-59` (A) — dev script that re-vendored the Pro proto from a sibling nodespace-sync checkout
- `packages/desktop-app/src/lib/stores/pro-sync.svelte.ts:1-554` (A) — the `proSync` store: tier, sign-in and sync status from the Pro daemon
- `packages/desktop-app/src/lib/stores/membership.svelte.ts:1-375` (A) — the `membership` store: per-collection roster, invites and requests cache
- `packages/desktop-app/src/lib/services/membership-service.ts:1-360` (A) — `membershipService`: typed wrappers over the membership `pro_*` commands
- `packages/desktop-app/src/lib/plugins/pro-plugin.ts:1-106` (A) — the built-in Pro UI extension: registers the Pro contributions with the UI-extension registry
- `packages/desktop-app/src/lib/plugins/pro-sync-variant.svelte.ts:1-104` (A) — the Pro variant machine: `ProSyncVariant`, `activeDatabaseSettings`, `resolveProSyncVariant`, `isProSyncActive`
- `packages/desktop-app/src/lib/components/collaboration/collaboration-locked.svelte:1-94` (A) — collection Collaboration tab placeholder for the `sign-in` / `consent` variants
- `packages/desktop-app/src/lib/components/collaboration/collaboration-tab.svelte:1-30` (A) — variant switch behind the single `collaboration` tab
- `packages/desktop-app/src/lib/components/collaboration/collaboration-view.svelte:1-606` (A) — per-collection membership management (roster, roles, invites)
- `packages/desktop-app/src/lib/components/collaboration/invitations-inbox.svelte:1-399` (A) — the Invitations inbox: redeem invites, browse and join collections
- `packages/desktop-app/src/lib/components/first-pro-consent-modal.svelte:1-189` (A) — first-Pro data-sharing consent modal (presentational)
- `packages/desktop-app/src/lib/components/first-pro-consent-slot.svelte:1-142` (A) — `app-shell-modal` slot for the `consent` variant; owns the enable-sync action
- `packages/desktop-app/src/lib/components/pro-relogin-modal.svelte:1-151` (A) — re-login modal for `AUTH_REQUIRED` from the Pro daemon (presentational)
- `packages/desktop-app/src/lib/components/pro-relogin-slot.svelte:1-58` (A) — `app-shell-modal` slot that owns the re-login orchestration
- `packages/desktop-app/src/lib/components/settings/sections/account-settings.svelte:1-235` (A) — Settings > Account, including the "NodeSpace Pro" card, sign-out and the Invitations entry
- `packages/desktop-app/src/lib/components/settings/sections/workspace-members-card.svelte:1-336` (A) — workspace admission approvals and invite-by-email
- `packages/desktop-app/src/lib/components/settings/sections/add-synced-database-dialog.svelte:1-452` (A) — the add-synced-database-from-cloud wizard (discovery-driven bind)
- `packages/skill/references/shared-workspaces.md:1-13` (A) — Pro-only agent guidance for a daemon bound to a shared, synced collection

Their tests and test helpers, also whole files:

- `packages/desktop-app/src/tests/components/add-synced-database-dialog.test.ts:1-456` (A)
- `packages/desktop-app/src/tests/components/collaboration-tab.test.ts:1-94` (A)
- `packages/desktop-app/src/tests/components/collaboration-view.test.ts:1-331` (A)
- `packages/desktop-app/src/tests/components/collection-node-viewer-collaboration.test.ts:1-93` (A)
- `packages/desktop-app/src/tests/components/invitations-inbox.test.ts:1-132` (A)
- `packages/desktop-app/src/tests/components/first-pro-consent-modal.test.ts:1-70` (A)
- `packages/desktop-app/src/tests/components/first-pro-consent-slot.test.ts:1-154` (A)
- `packages/desktop-app/src/tests/components/pro-relogin-modal.test.ts:1-76` (A)
- `packages/desktop-app/src/tests/components/settings/account-settings.test.ts:1-348` (A)
- `packages/desktop-app/src/tests/components/settings/workspace-members-card.test.ts:1-422` (A)
- `packages/desktop-app/src/tests/components/settings/settings-pane-account-gating.test.ts:1-78` (A)
- `packages/desktop-app/src/tests/components/settings/settings-sidebar-account-gating.test.ts:1-77` (A)
- `packages/desktop-app/src/tests/fixtures/stub-collaboration-view.svelte:1-6` (A)
- `packages/desktop-app/src/tests/free-user-guardrail.test.ts:1-176` (A)
- `packages/desktop-app/src/tests/helpers/sync-variant-fixtures.ts:1-58` (A)
- `packages/desktop-app/src/tests/plugins/pro-sync-variant.test.ts:1-270` (A)
- `packages/desktop-app/src/tests/services/membership-service.test.ts:1-181` (A)
- `packages/desktop-app/src/tests/stores/membership.test.ts:1-261` (A)
- `packages/desktop-app/src/tests/stores/pro-sync-settings-refresh.test.ts:1-150` (A)
- `packages/desktop-app/src/tests/stores/pro-sync.test.ts:1-492` (A)

## 3. Pro parts of shared files

These files are copied whole because only part of each is Pro. Each entry gives the Pro symbol and its exact line range. "Comments only" lists lines that mention Pro, sync or tenants in a comment and carry no code.

### Pro Tauri layer

#### `packages/desktop-app/app-lib/build.rs`
Build script of the desktop app library; kept because it compiles the Pro gRPC proto (the cfg-alias half is not Pro).
- `packages/desktop-app/app-lib/build.rs:14-32` `fn main` Pro proto compile block (A) — protoc_bin_vendored sets PROTOC; tonic_build compiles `proto/nodespace_pro.proto` client-only; rerun-if-changed.

#### `packages/desktop-app/app-lib/Cargo.toml`
Manifest of the desktop app library; kept for the Pro proto build-dependencies and the dependency only the generated Pro proto code uses.
- `packages/desktop-app/app-lib/Cargo.toml:13-16` `[build-dependencies] tonic-build` (A) — build dependency that compiles the vendored `nodespace.pro.v1` proto.
- `packages/desktop-app/app-lib/Cargo.toml:17-17` `[build-dependencies] protoc-bin-vendored` (A) — vendored protoc binary used by build.rs for the Pro proto.
- `packages/desktop-app/app-lib/Cargo.toml:34-34` `prost = { workspace = true }` (A) — no `prost::` use in app-lib sources; only the generated Pro proto code needs it (inferred).

#### `packages/desktop-app/app-lib/src/lib.rs`
Desktop app library entry (`run()`, setup, `generate_handler!`); kept for the Pro tier probe, its event, and Pro command registration. It has no Pro `use`/`mod` lines.
- `packages/desktop-app/app-lib/src/lib.rs:660-660` `let channel = grpc_client.channel().await` (A) — shared channel fetched only to feed `ProClient::probe_on_channel`.
- `packages/desktop-app/app-lib/src/lib.rs:682-694` `ProClient::probe_on_channel` tier probe (A) — WatchSyncStatus capability probe; reads `tier`, `last_status`, `attributed_database_id`.
- `packages/desktop-app/app-lib/src/lib.rs:695-705` `let payload` for `pro:tier-detected` (A) — JSON with `tier` and `initial_status` (state, detail, user_email, database_id).
- `packages/desktop-app/app-lib/src/lib.rs:706-706` `app_handle.manage(pro)` (A) — registers the `ProClient` as Tauri managed state.
- `packages/desktop-app/app-lib/src/lib.rs:707-709` `emit("pro:tier-detected", payload)` (A) — emits the tier-detected event to the frontend, warns on failure.
- `packages/desktop-app/app-lib/src/lib.rs:710-710` `tracing::info!(?tier, "Pro capability probe done")` (A) — logs the probe result.
- `packages/desktop-app/app-lib/src/lib.rs:785-811` `commands::pro_sync::pro_*` in `generate_handler!` (A) — the 27 contiguous `pro_*` Tauri command registrations.
- Comments only: 550, 656

#### `packages/desktop-app/app-lib/src/commands/mod.rs`
Declares the desktop Tauri command modules; kept for the Pro command module declaration.
- `packages/desktop-app/app-lib/src/commands/mod.rs:16-16` `pub mod pro_sync;` (A) — declares the module holding the 27 `pro_*` commands.

#### `packages/desktop-app/app-lib/src/commands/nodes.rs`
Node Tauri commands over the in-process gRPC client; kept for the Pro client channel rebind after a channel rebuild.
- `packages/desktop-app/app-lib/src/commands/nodes.rs:615-620` `ProClient::rebind` branch in `fn probe_and_recover` (A) — after `reconnect`, rebinds managed `ProClient` to the fresh channel when present.
- Comments only: 572-574

#### `packages/desktop-app/app-lib/src/services/mod.rs`
Services module index; kept for the Pro client module and re-export.
- `packages/desktop-app/app-lib/src/services/mod.rs:2-2` `pub mod pro_client;` (A) — declares the Pro daemon client module.
- `packages/desktop-app/app-lib/src/services/mod.rs:8-8` `pub use pro_client::{ProClient, ProTier};` (A) — re-exports the Pro client and tier type.

#### `packages/desktop-app/app-lib/src/update_check.rs`
App update check with a pluggable update source; kept for the Pro update source and its edition-selected built-in default.
- `packages/desktop-app/app-lib/src/update_check.rs:42-50` `const PRO_LATEST_URL` (A) — Pro version endpoint, debug (local worker) and release (pro.nodespace.ai) variants.
- `packages/desktop-app/app-lib/src/update_check.rs:123-123` `is_pro_build()` call in `fn builtin_update_source` (B3) — picks the built-in source by edition.
- `packages/desktop-app/app-lib/src/update_check.rs:126-140` `fn builtin_update_source_for` (A) — `is_pro` parameter; Pro arm (130-136) is a VersionEndpoint on `PRO_LATEST_URL` with no download page.
- `packages/desktop-app/app-lib/src/update_check.rs:433-436` `mod tests::fn builtin_source_without_the_edition_flag_is_community` (B3) — asserts the non-Pro flag yields the community source.
- `packages/desktop-app/app-lib/src/update_check.rs:438-449` `mod tests::fn builtin_source_with_the_edition_flag_is_the_in_core_endpoint_without_a_download` (A) — asserts the Pro flag yields the `PRO_LATEST_URL` endpoint with no download URL.

### Pro frontend: residue in shared files, Account gating, and context

#### `packages/desktop-app/src/lib/components/layout/app-shell.svelte`
The app shell root component; it carries the Pro sync lifecycle and the `pro:tier-detected` reload as residue, and its markup has no Pro blocks (the pill is no longer mounted here, only the generic `ChromeSlotOutlet` at 697-701 and 731-732).
- `packages/desktop-app/src/lib/components/layout/app-shell.svelte:36-36` `<script> import { proSync }` (A) — imports the Pro sync store used for the start/stop lifecycle below
- `packages/desktop-app/src/lib/components/layout/app-shell.svelte:248-248` `let cleanupProSync` (A) — holds the stop function returned by `proSync.start()`
- `packages/desktop-app/src/lib/components/layout/app-shell.svelte:250-250` `let unlistenTier` (A) — holds the unlisten promise for the `pro:tier-detected` event
- `packages/desktop-app/src/lib/components/layout/app-shell.svelte:257-264` `proSync.start()` (A) — starts the Pro-tier sync listener unconditionally inside the Tauri-only block
- `packages/desktop-app/src/lib/components/layout/app-shell.svelte:281-288` `unlistenTier = listen('pro:tier-detected', ...)` (A) — reloads schemas and collections when the daemon's Pro tier probe resolves
- `packages/desktop-app/src/lib/components/layout/app-shell.svelte:603-605` `if (unlistenTier)` (A) — teardown of the `pro:tier-detected` listener in the unmount cleanup
- `packages/desktop-app/src/lib/components/layout/app-shell.svelte:609-609` `cleanupProSync?.()` (A) — stops the proSync listener in the unmount cleanup
- Comments only: 73, 74

#### `packages/desktop-app/src/lib/stores/database.svelte.ts`
The desktop database registry/selection store; it holds the Pro cloud-sync re-target (`activateProSync`), the membership cache reset, the bound-tenant fields and the settings-node refresh that feeds the Pro-sync variant.
- `packages/desktop-app/src/lib/stores/database.svelte.ts:12-12` `import { membership }` (A) — imports the Pro membership store used by the database-switch cache eviction
- `packages/desktop-app/src/lib/stores/database.svelte.ts:41-46` `interface DatabaseInfo fields boundTenantSchema, boundTenantCollection` (B2) — per-database cloud tenant binding fields mirrored from the registry entry
- `packages/desktop-app/src/lib/stores/database.svelte.ts:83-84` `IMPLICIT_BROWSER_DATABASE boundTenantSchema, boundTenantCollection` (B2) — null tenant-binding values on the implicit browser-mode database
- `packages/desktop-app/src/lib/stores/database.svelte.ts:96-106` `const DATABASE_SETTINGS_PIN_OWNER` (A) — pin owner keeping the settings node reachable for always-mounted Pro-sync chrome
- `packages/desktop-app/src/lib/stores/database.svelte.ts:184-184` `this.refreshDatabaseSettings() in load() browser-mode branch` (A) — hydrates the settings node for the Pro-sync variant
- `packages/desktop-app/src/lib/stores/database.svelte.ts:236-236` `this.activateProSync(resolved) in load()` (A) — re-targets the Pro sync session to the restored database
- `packages/desktop-app/src/lib/stores/database.svelte.ts:246-248` `this.refreshDatabaseSettings() in load() else branch` (A) — hydrates the settings node so the Pro-sync variant can read sync fields
- `packages/desktop-app/src/lib/stores/database.svelte.ts:289-299` `private proActivateChain` (A) — promise chain serializing `pro_activate_database` calls in send order
- `packages/desktop-app/src/lib/stores/database.svelte.ts:301-310` `proSyncSettled()` (A) — resolves once every queued Pro re-target has settled
- `packages/desktop-app/src/lib/stores/database.svelte.ts:312-334` `private activateProSync` (A) — invokes the `pro_activate_database` command, chained, best-effort
- `packages/desktop-app/src/lib/stores/database.svelte.ts:457-461` `this.activateProSync(id) in switchTo()` (A) — re-targets Pro cloud sync to the newly active database
- `packages/desktop-app/src/lib/stores/database.svelte.ts:527-530` `membership.invalidateForDatabaseSwitch()` (A) — drops the Pro membership roster cache on a database switch
- `packages/desktop-app/src/lib/stores/database.svelte.ts:554-556` `this.refreshDatabaseSettings() in evictAndReloadActiveDatabase` (A) — re-hydrates the settings node so the Pro-sync variant re-resolves
- `packages/desktop-app/src/lib/stores/database.svelte.ts:559-603` `refreshDatabaseSettings()` (A) — force-refetches the settings node and re-pins it for the Pro-sync variant machine

#### `packages/desktop-app/src/lib/services/debug-channel.ts`
The frontend debug-channel store dump; it includes a Pro sync store snapshot.
- `packages/desktop-app/src/lib/services/debug-channel.ts:177-182` `try { proSync dump }` (A) — dynamic import and JSON dump of `proSync` into `stores.proSync`
- Comments only: 134

#### `packages/desktop-app/src/lib/components/settings/sections/database-settings.svelte`
Settings → Database section; it carries the Pro "Add synced database" entry and the bound-tenant badge.
- `packages/desktop-app/src/lib/components/settings/sections/database-settings.svelte:7-7` `<script> import AddSyncedDatabaseDialog` (A) — imports the synced-database dialog
- `packages/desktop-app/src/lib/components/settings/sections/database-settings.svelte:10-11` `<script> import of proSync, labsFlags` (A) — imported only for the `proSync.isPro && labsFlags.syncEnabled` gate
- `packages/desktop-app/src/lib/components/settings/sections/database-settings.svelte:24-24` `let addSyncedDialogOpen` (A) — open state of the synced-database dialog
- `packages/desktop-app/src/lib/components/settings/sections/database-settings.svelte:47-51` `function tenantLabel` (A) — formats a bound tenant schema name for display
- `packages/desktop-app/src/lib/components/settings/sections/database-settings.svelte:114-118` `{#if proSync.isPro && labsFlags.syncEnabled}` (A) — shows the "Add synced database…" button for Pro with the Labs flag on
- `packages/desktop-app/src/lib/components/settings/sections/database-settings.svelte:165-172` `{#if db.boundTenantSchema}` (A) — "Syncs to tenant" badge rendered from the bound tenant schema
- `packages/desktop-app/src/lib/components/settings/sections/database-settings.svelte:209-209` `<AddSyncedDatabaseDialog bind:open={addSyncedDialogOpen} />` (A) — mounts the synced-database dialog

#### `packages/desktop-app/src/lib/components/settings/settings-pane.svelte`
The Settings pane that switches between section components; it mounts the Account section.
- `packages/desktop-app/src/lib/components/settings/settings-pane.svelte:8-8` `<script> import AccountSettings` (A) — imports the Account section component
- `packages/desktop-app/src/lib/components/settings/settings-pane.svelte:49-50` `{:else if activeCategory === 'account'}` (A) — mounts `AccountSettings` for the account category

#### `packages/desktop-app/src/lib/components/settings/settings-categories.ts`
The Settings sidebar category list; it gates the Account entry behind the Labs sync flag.
- `packages/desktop-app/src/lib/components/settings/settings-categories.ts:40-40` `CORE_SETTINGS_CATEGORIES entry { id: 'account' }` (A) — Account category, visible only when `labsFlags.syncEnabled` is true
- Comments only: 34, 35, 36

#### `packages/desktop-app/src/lib/plugins/ui-extensions.svelte.ts`
The reactive wrapper over the UI extension registry; it side-effect-imports the built-in Pro plugin.
- `packages/desktop-app/src/lib/plugins/ui-extensions.svelte.ts:17-20` `import './pro-plugin'` (A) — transitional side-effect import that registers the Pro extension

#### `packages/desktop-app/src/tests/components/settings/database-settings.test.ts`
Component test for the Database settings section, mostly covering the Pro "Add synced database" gate.
- `packages/desktop-app/src/tests/components/settings/database-settings.test.ts:31-32` `import { proSync }, { labsFlags }` (A) — Pro store and Labs flag used to drive the gate
- `packages/desktop-app/src/tests/components/settings/database-settings.test.ts:34-38` `function addSyncedButton` (A) — finds the "Add synced database…" button in the rendered output
- `packages/desktop-app/src/tests/components/settings/database-settings.test.ts:41-44` `beforeEach` (A) — resets `proSync.tier` and `labsFlags.syncEnabled`
- `packages/desktop-app/src/tests/components/settings/database-settings.test.ts:46-51` `afterEach` (A) — resets `proSync.tier` and `labsFlags.syncEnabled`
- `packages/desktop-app/src/tests/components/settings/database-settings.test.ts:53-59` `it('hides "Add synced database…" for a Pro-capable build when the Labs flag is off (default)')` (A) — tier pro, flag off, button absent
- `packages/desktop-app/src/tests/components/settings/database-settings.test.ts:61-67` `it('shows "Add synced database…" for a Pro-capable build once the Labs flag is on')` (A) — tier pro, flag on, button present
- `packages/desktop-app/src/tests/components/settings/database-settings.test.ts:69-80` `it('never shows "Add synced database…" on a community build, flag on or off')` (A) — tier community hides the button either way
- `packages/desktop-app/src/tests/components/settings/database-settings.test.ts:82-97` `it('describes databases in neutral, local-only terms')` (A) — asserts an unbound database renders no tenant badge wrapper
- Comments only: 4, 5, 6, 7, 8

#### `packages/desktop-app/src/tests/stores/database.test.ts`
Unit test for `databaseStore`; most of it is generic, but it mocks and asserts the Pro re-target, membership reset and settings-node refresh.
- `packages/desktop-app/src/tests/stores/database.test.ts:26-29` `const pinNodes` (A) — shared-store mock spy for the settings-node pin made by `refreshDatabaseSettings`
- `packages/desktop-app/src/tests/stores/database.test.ts:41-48` `const mockGetNode + vi.mock('$lib/services/backend-adapter')` (A) — adapter mock backing the settings-node refetch
- `packages/desktop-app/src/tests/stores/database.test.ts:79-84` `const membershipInvalidateForDatabaseSwitch + vi.mock('$lib/stores/membership.svelte')` (A) — mock of the Pro membership store
- `packages/desktop-app/src/tests/stores/database.test.ts:128-128` `import { DATABASE_SETTINGS_NODE_ID }` (A) — settings-node id used only by the settings refresh tests
- `packages/desktop-app/src/tests/stores/database.test.ts:143-144` `fn db fixture boundTenantSchema, boundTenantCollection` (B2) — null tenant-binding fields in the database fixture
- `packages/desktop-app/src/tests/stores/database.test.ts:150-161` `function settingsNode` (B2) — settings-node fixture with `sync_enabled` and `auth_status` properties
- `packages/desktop-app/src/tests/stores/database.test.ts:163-168` `function flushMicrotasks` (A) — lets the fire-and-forget settings refetch settle
- `packages/desktop-app/src/tests/stores/database.test.ts:351-351` `expect(mockGetNode) in it('reloads the database-scoped stores when the restored database is not the default')` (A) — asserts load hydrates the settings node
- `packages/desktop-app/src/tests/stores/database.test.ts:367-367` `expect(mockGetNode) in it('does not reload the stores when the restored database is the default')` (A) — asserts load hydrates the settings node
- `packages/desktop-app/src/tests/stores/database.test.ts:477-483` `expect(mockInvoke) for pro_activate_database in it('flushes, switches, clears caches, resets tabs, and reloads')` (A) — asserts switch re-targets Pro sync
- `packages/desktop-app/src/tests/stores/database.test.ts:526-528` `expect(membershipInvalidateForDatabaseSwitch) in it('flushes, switches, clears caches, resets tabs, and reloads')` (A) — asserts membership cache invalidation on switch
- `packages/desktop-app/src/tests/stores/database.test.ts:541-559` `it('completes the switch even if the Pro sync re-target fails')` (A) — a rejected `pro_activate_database` leaves the switch committed
- `packages/desktop-app/src/tests/stores/database.test.ts:561-591` `it('does not dispatch a later pro_activate_database call until an earlier one settles, ...')` (A) — checks the serialized re-target chain order
- `packages/desktop-app/src/tests/stores/database.test.ts:758-860` `describe('refreshDatabaseSettings')` (A) — settings-node refetch, pin, epoch-drop and switch re-pull tests
- Comments only: 471, 637, 714, 1115

#### `packages/desktop-app/src/tests/services/shared-node-store-eviction.test.ts`
SharedNodeStore eviction test; one describe covers the settings singleton that backs the Pro-sync chrome.
- `packages/desktop-app/src/tests/services/shared-node-store-eviction.test.ts:28-28` `import { DATABASE_SETTINGS_NODE_ID }` (A) — settings-node id used only by the Pro-chrome describe
- `packages/desktop-app/src/tests/services/shared-node-store-eviction.test.ts:322-372` `describe('DATABASE_SETTINGS_NODE_ID — always-mounted app chrome outside any open tab')` (A) — tests pinning the settings node that always-mounted Pro-sync chrome reads
- `packages/desktop-app/src/tests/services/shared-node-store-eviction.test.ts:338-358` `it('survives the inactivity threshold while pinned, with only an unrelated tab open')` (A) — pinned settings node is not evicted
- `packages/desktop-app/src/tests/services/shared-node-store-eviction.test.ts:343-343` `properties: { sync_enabled: true, auth_status: 'connected' }` (B2) — settings-node sync fields in the fixture node
- `packages/desktop-app/src/tests/services/shared-node-store-eviction.test.ts:360-371` `it('WITHOUT the pin, the same sequence evicts it — this is the bug the fix closes')` (A) — unpinned settings node is evicted

#### `packages/desktop-app/src/tests/unit/props-driven-components.test.ts`
Props-driven component contract tests; one `it` simulates the `pro:tier-detected` handler in the app shell.
- `packages/desktop-app/src/tests/unit/props-driven-components.test.ts:247-269` `it('pro:tier-detected reload logic is extracted to app-shell')` (A) — simulates the tier-detected handler reloading schemas and collections

#### `packages/desktop-app/src/lib/stores/labs-flags.svelte.ts`
The Labs feature-flag store; its `syncEnabled` flag is the turn-on for team synchronization.
- `packages/desktop-app/src/lib/stores/labs-flags.svelte.ts:15-16` `interface LabsFlags field syncEnabled` (C) — boolean flag type for the Team synchronization toggle
- `packages/desktop-app/src/lib/stores/labs-flags.svelte.ts:23-23` `DEFAULT_LABS_FLAGS syncEnabled: false` (C) — default-off value of the sync flag
- `packages/desktop-app/src/lib/stores/labs-flags.svelte.ts:60-67` `get/set syncEnabled` (C) — accessor and setter that persist the flag to localStorage

#### `packages/desktop-app/src/lib/components/settings/sections/labs-settings.svelte`
Settings → Labs section; it holds the Team synchronization toggle card.
- `packages/desktop-app/src/lib/components/settings/sections/labs-settings.svelte:53-75` `<!-- Team synchronization --> <Card>` (C) — card describing the Team synchronization feature and its switch
- `packages/desktop-app/src/lib/components/settings/sections/labs-settings.svelte:60-63` `<Switch checked={labsFlags.syncEnabled} disabled>` (C) — read-only switch reflecting the stored `syncEnabled` value

### Settings-node sync fields that remain: registry, proto, tray and desktop DTOs (B2)

#### `packages/proto/proto/database_service.proto`
Proto definition of the daemon's database registry service; kept for the bound-tenant fields of `DatabaseInfo`.
- `packages/proto/proto/database_service.proto:69-72` `message DatabaseInfo field bound_tenant_schema` (B2) — optional string 8, the cloud tenant schema the database is bound to.
- `packages/proto/proto/database_service.proto:73-77` `message DatabaseInfo field bound_tenant_collection` (B2) — optional string 9, default landing collection id within the bound tenant.

#### `packages/daemon/src/services/database_manager.rs`
Daemon registry of local databases (`databases.toml`); kept for the bound-tenant registry fields, setter and tests.
- `packages/daemon/src/services/database_manager.rs:97-101` `struct DatabaseEntry field bound_tenant_schema` (B2) — optional registry mirror of the cloud tenant schema, skipped when absent.
- `packages/daemon/src/services/database_manager.rs:102-105` `struct DatabaseEntry field bound_tenant_collection` (B2) — optional registry mirror of the bound tenant's default collection id.
- `packages/daemon/src/services/database_manager.rs:707-731` `fn set_bound_tenant` (B2) — sets or clears both bound-tenant fields via `mutate_and_save`.
- `packages/daemon/src/services/database_manager.rs:782-783` `bound_tenant_*: None` in `fn ensure_default_registered` (B2) — initialises both fields on the new default entry.
- `packages/daemon/src/services/database_manager.rs:868-869` `bound_tenant_*: None` in `fn set_standard_default` (B2) — initialises both fields on the replacement default entry.
- `packages/daemon/src/services/database_manager.rs:1175-1176` `bound_tenant_*: None` in `fn insert_entry_locked` (B2) — initialises both fields on a newly inserted entry.
- `packages/daemon/src/services/database_manager.rs:1476-1520` `mod tests::fn set_bound_tenant_mirrors_persists_and_clears` (B2) — set, reload-persist and clear of the binding.
- `packages/daemon/src/services/database_manager.rs:1824-1868` `mod tests::fn set_bound_tenant_rolls_back_when_save_fails` (B2) — failed save keeps the previous binding; success notifies subscribers.
- Comments only: 582, 626

#### `packages/daemon/src/services/database_service.rs`
Daemon gRPC handler for the database registry; kept for the bound-tenant fields of the proto response.
- `packages/daemon/src/services/database_service.rs:69-70` `fn listing_to_info` bound_tenant_* mapping (B2) — copies both registry fields into the proto `DatabaseInfo`.

#### `packages/daemon/src/tray.rs`
Daemon system-tray controller; kept for the Pro flag passed to the UI pid path and the bound-tenant test fixtures.
- `packages/daemon/src/tray.rs:55-58` `ui_pid_relative(cfg!(debug_assertions), false)` in `fn ui_pid_path` (B3) — tray passes `is_pro = false` when locating the UI pid file.
- `packages/daemon/src/tray.rs:809-810` `bound_tenant_*: None` in `mod tests::fn listing_with_default` (B2) — fixture initialises both bound-tenant fields.
- `packages/daemon/src/tray.rs:879-899` `mod tests::fn a_recorded_binding_adds_no_marker` (B2) — registry entry with a `bound_tenant_schema` key renders as its plain name.

#### `packages/desktop-app/app-lib/src/commands/database.rs`
Tauri commands over the daemon's database registry; kept for the bound-tenant fields of the desktop DTO.
- `packages/desktop-app/app-lib/src/commands/database.rs:49-51` `struct DatabaseEntry field bound_tenant_schema` (B2) — cloud tenant schema the database is bound to, `None` when local-only.
- `packages/desktop-app/app-lib/src/commands/database.rs:52-55` `struct DatabaseEntry field bound_tenant_collection` (B2) — default landing collection id within the bound tenant.
- `packages/desktop-app/app-lib/src/commands/database.rs:90-91` `fn to_entry` bound_tenant_* mapping (B2) — copies both fields from the proto `DatabaseInfo`.

### Restriction (B2)

#### `packages/core/src/models/core_schemas.rs`
Built-in core schema definitions (`get_core_schemas`) seeded into every database; the `collection` schema carries the restriction field.
- `packages/core/src/models/core_schemas.rs:525-564` `fields: vec![SchemaField { name: "restrictedToMembers" ... }]` in the `collection` schema (B2) — boolean `restrictedToMembers` field (default false) plus the storage-contract comments, including `member_of` permission levels `admin`/`modify`/`readOnly` (534-541)
- `packages/core/src/models/core_schemas.rs:1799-1812` `mod tests::fn test_collection_has_restricted_to_members_field` (B2) — pins name, type, Core protection and default of `restrictedToMembers`

#### `packages/nodespace-types/src/schema.rs`
Shared schema types (`SchemaField`, `EdgeField`, `derive_friendly_name`); only restriction-flavoured examples and comments are Pro-adjacent.
- `packages/nodespace-types/src/schema.rs:568-574` `mod tests::fn test_derive_friendly_name_splits_camel_case` (B2) — generic camel-case test whose only input is `restrictedToMembers`
- Comments only: 13, 236

#### `packages/core/src/db/sqlite_store/embedding_roots.rs`
`SqliteStore` embedding-root and access-boundary methods; the restricted-collection read lives here.
- `packages/core/src/db/sqlite_store/embedding_roots.rs:23-31` `fn restricted_collection_sql` (B2) — SQL predicate reading `properties.collection.restrictedToMembers` (JSON `true` or string `"true"`)
- `packages/core/src/db/sqlite_store/embedding_roots.rs:53-102` `fn access_boundary` (B2) — walks `member_of` edges upward to the nearest restricted collections via `restricted_collection_sql`
- `packages/core/src/db/sqlite_store/embedding_roots.rs:104-129` `fn restricted_among` (B2) — batch-checks which candidate ids are restricted collections

#### `packages/core/src/services/node_service/embedding.rs`
Embedding queueing and embedding-root resolution for `NodeService`; in the copy for one restriction test.
- `packages/core/src/services/node_service/embedding.rs:480-520` `mod former_embedding_root_tests::fn outdent_then_file_into_restricted_collection_requeues_the_open_root` (B2) — creates a collection with `restrictedToMembers: true`, files an outdented line into it, checks re-queue

#### `packages/core/tests/it/scalar_field_type_validation_test.rs`
Integration tests for scalar field type validation on write; in the copy for the `restrictedToMembers` test.
- `packages/core/tests/it/scalar_field_type_validation_test.rs:365-392` `fn core_schema_scalar_fields_are_enforced` (B2) — string value for collection `restrictedToMembers` (boolean) must be rejected

### AI-chat privacy machinery (B2)

#### `packages/core/src/services/node_service/mod.rs`
`NodeService` root module (construction, seeding, inline tests); holds the personal AI-chat collection seeding and tests of restriction boundaries.
- `packages/core/src/services/node_service/mod.rs:1627-1632` `service.seed_personal_ai_chat_collection_if_needed().await?` call in `NodeService::new` (B2) — startup step seeding the personal AI-chat collection, with its ordering comment
- `packages/core/src/services/node_service/mod.rs:1751-1908` `async fn seed_personal_ai_chat_collection_if_needed` (B2) — creates restricted "AI Chats" collection, admin `member_of` edge, repairs a missing edge, stamps schema default
- `packages/core/src/services/node_service/mod.rs:1910-1983` `async fn set_ai_chat_personal_collection_default` (B2) — creates or patches the `personal_collection_id` field default on the `ai-chat` schema
- `packages/core/src/services/node_service/mod.rs:3732-3852` `mod tests::fn embedding_aggregation_never_spans_an_access_boundary_adr059` (B2) — restricted collection content must stay out of an open root's aggregate
- `packages/core/src/services/node_service/mod.rs:3854-4023` `mod tests::fn access_boundary_descendant_is_excluded_and_rerooted_adr059` (B2) — descendant behind a `restrictedToMembers` collection is excluded and becomes its own embedding root
- `packages/core/src/services/node_service/mod.rs:4382-4515` `mod tests::fn access_boundary_shapes_agree_across_exclusion_and_rerooting_adr059` (B2) — boundary shapes built from restricted collections, checked via `access_boundaries_under` and `embedding_root_id`
- `packages/core/src/services/node_service/mod.rs:9274-9317` `mod tests::fn test_seed_personal_ai_chat_collection` (B2) — asserts one restricted collection and an admin `member_of` edge from the local person
- `packages/core/src/services/node_service/mod.rs:9319-9340` `mod tests::fn test_personal_ai_chat_collection_id_is_not_deterministic` (B2) — personal collection id must be random, not name-derived
- `packages/core/src/services/node_service/mod.rs:9342-9385` `mod tests::fn test_reopening_database_does_not_duplicate_personal_collection` (B2) — re-running the seed creates no second collection or edge
- `packages/core/src/services/node_service/mod.rs:9387-9450` `mod tests::fn test_seed_personal_ai_chat_collection_repairs_missing_admin_edge` (B2) — deleted admin edge is repaired without a second collection
- `packages/core/src/services/node_service/mod.rs:9452-9486` `mod tests::fn test_ai_chat_schema_default_points_at_personal_collection` (B2) — `personal_collection_id` schema default equals the collection id and is stamped on new chats
- `packages/core/src/services/node_service/mod.rs:9488-9511` `mod tests::async fn activate_ai_chat_privacy_play` (B2) — test helper activating the seeded privacy Play on a lifecycle manager
- `packages/core/src/services/node_service/mod.rs:9513-9556` `mod tests::fn test_creating_an_ai_chat_node_joins_the_personal_collection` (B2) — creating an `ai-chat` yields one `member_of` edge into the personal collection
- `packages/core/src/services/node_service/mod.rs:9558-9610` `mod tests::fn test_ai_chat_creation_fails_closed_when_the_collection_is_unreachable` (B2) — chat creation fails and rolls back when the default points at a missing collection
- Comments only: 1636-1637

#### `packages/core/src/playbook/core_plays.rs`
Plays that ship with the product (parent-task rollup plus the AI-chat privacy Play), seeded into every database.
- `packages/core/src/playbook/core_plays.rs:104-113` `const AI_CHAT_PRIVACY_PLAY_ID` (B2) — stable node id `play-core-ai-chat-privacy` of the privacy Play
- `packages/core/src/playbook/core_plays.rs:115-167` `fn ai_chat_privacy_rules` (B2) — invariant rule adding a `member_of` edge from each new `ai-chat` to `{trigger.node.personal_collection_id}`
- `packages/core/src/playbook/core_plays.rs:169-186` `fn ai_chat_privacy_play` (B2) — the privacy Play node as shipped, with its description and default rules
- `packages/core/src/playbook/core_plays.rs:190-190` `vec![..., ai_chat_privacy_play()]` entry in `fn core_plays` (B2) — registers the privacy Play for seeding
- `packages/core/src/playbook/core_plays.rs:258-263` `mod tests::fn the_ai_chat_privacy_rules_parse` (B2) — shipped privacy rules parse
- `packages/core/src/playbook/core_plays.rs:265-275` `mod tests::fn the_ai_chat_privacy_rule_is_invariant` (B2) — privacy rule class must be `invariant`
- `packages/core/src/playbook/core_plays.rs:277-293` `mod tests::fn the_ai_chat_privacy_rule_targets_a_binding_not_a_literal` (B2) — `target_id` must be a `{binding}` template
- `packages/core/src/playbook/core_plays.rs:295-306` `mod tests::fn the_ai_chat_privacy_rule_supplies_an_explicit_order` (B2) — `member_of` action carries explicit `edge_data.order`
- `packages/core/src/playbook/core_plays.rs:308-321` `mod tests::fn the_ai_chat_privacy_play_carries_its_default_rules` (B2) — seeded Play stores `_seed.default_rules` equal to its rules
- `packages/core/src/playbook/core_plays.rs:323-328` `mod tests::fn the_ai_chat_privacy_play_id_is_stable` (B2) — Play id equals `AI_CHAT_PRIVACY_PLAY_ID`
- `packages/core/src/playbook/core_plays.rs:330-353` `mod tests::fn the_ai_chat_privacy_play_description_names_no_sharing_model` (B2) — description must avoid sharing-model wording and state what disabling does
- `packages/core/src/playbook/core_plays.rs:370-381` `mod tests::mod integration::async fn stored_description` (B2) — helper reading the persisted privacy Play description
- `packages/core/src/playbook/core_plays.rs:383-393` `mod tests::mod integration::fn a_fresh_database_carries_the_shipped_description` (B2) — fresh database holds the shipped privacy Play description
- `packages/core/src/playbook/core_plays.rs:395-423` `mod tests::mod integration::fn re_seeding_keeps_an_existing_plays_description` (B2) — re-seeding does not overwrite an edited privacy Play description

### Cloud-embedding column, sync_seq and sync-only conflict kinds (B2)

#### `packages/core/src/db/schema.rs`
SQLite DDL and shape check for the node, relationship, embedding and conflict tables; two legacy columns remain.
- `packages/core/src/db/schema.rs:49-51` `node.sync_seq` column in `SCHEMA_SQL` (B2) — legacy `sync_seq INTEGER` column, never written or read, kept for shape check
- `packages/core/src/db/schema.rs:127-130` `embedding.origin` column in `SCHEMA_SQL` (B2) — legacy provenance `origin TEXT NOT NULL DEFAULT 'local'`, kept for shape check
- No `idx_emb_modified` exists in this file at this commit.

#### `packages/core/src/models/conflict.rs`
Conflict journal types (`ConflictKind`, `ConflictStatus`, `Resolution`); two kinds are reserved for sync only.
- `packages/core/src/models/conflict.rs:25-27` `enum ConflictKind variant SupersededEdit` (B2) — sync-apply last-writer-wins overwrite kind, no writer yet
- `packages/core/src/models/conflict.rs:28-30` `enum ConflictKind variant DuplicateReactiveCreate` (B2) — multi-device duplicate play-trigger create kind, no detection yet
- `packages/core/src/models/conflict.rs:41-42` `match arms in ConflictKind::as_str` (B2) — wire strings `superseded_edit`, `duplicate_reactive_create`
- `packages/core/src/models/conflict.rs:60-61` `match arms in ConflictKind::from_str` (B2) — parses `superseded_edit`, `duplicate_reactive_create`
- `packages/core/src/models/conflict.rs:190-191` `mod tests::fn conflict_kind_round_trips_through_as_str array entries` (B2) — the two sync-only kinds in the round-trip list

#### `packages/core/src/services/node_service/conflicts.rs`
Conflict journal service methods (list, resolve, merge, reconcile); in the copy for the two sync-only kinds.
- `packages/core/src/services/node_service/conflicts.rs:462-464` `match arm ConflictKind::SupersededEdit | ConflictKind::DuplicateReactiveCreate` in `reconcile_one` (B2) — sync-only kinds are never auto-closed by the sweep
- Comments only: 53

#### `packages/proto/proto/node_service.proto`
Node service gRPC definitions; the conflict record lists the two sync-only kind strings.
- `packages/proto/proto/node_service.proto:309-309` `message ConflictRecord field kind` trailing comment (B2) — lists wire strings `superseded_edit` and `duplicate_reactive_create`

#### `packages/desktop-app/src/lib/stores/conflicts.svelte.ts`
The conflict-journal store; only the two sync-only conflict kinds are Pro.
- `packages/desktop-app/src/lib/stores/conflicts.svelte.ts:12-13` `type ConflictKind members 'superseded_edit' | 'duplicate_reactive_create'` (B2) — wire strings of the two sync-only conflict kinds

#### `packages/desktop-app/src/lib/components/conflicts/conflicts-pane.svelte`
The Conflicts view; only the display labels for the two sync-only conflict kinds are Pro.
- `packages/desktop-app/src/lib/components/conflicts/conflicts-pane.svelte:38-39` `KIND_LABELS superseded_edit, duplicate_reactive_create` (B2) — display labels for the two sync-only conflict kinds

### Edition branching (B3)

#### `packages/desktop-app/app-lib/src/daemon_setup.rs`
Daemon install, launch and lifecycle for the desktop app; kept for the edition flag, Pro profile, Pro launchd labels and edition-aware path scoping.
- `packages/desktop-app/app-lib/src/daemon_setup.rs:76-76` `const PRO_DAEMON_BINARY_NAME` (B3) — the Pro daemon sidecar name `nodespaced-pro`.
- `packages/desktop-app/app-lib/src/daemon_setup.rs:82-88` `const PRO_SUPABASE_URL` (B3) — compile-time `NODESPACE_PRO_SUPABASE_URL`; its presence marks a Pro build.
- `packages/desktop-app/app-lib/src/daemon_setup.rs:89-89` `const PRO_ANON_KEY` (B3) — compile-time `NODESPACE_PRO_ANON_KEY` publishable key.
- `packages/desktop-app/app-lib/src/daemon_setup.rs:91-96` `fn is_pro_build` (B3) — true when `PRO_SUPABASE_URL` was baked in.
- `packages/desktop-app/app-lib/src/daemon_setup.rs:98-130` `fn profile_for_build_env` (B3) — community profile, or Pro profile: `nodespaced-pro`, `NODESPACED_PRO_*` service env, product "pro".
- `packages/desktop-app/app-lib/src/daemon_setup.rs:132-137` `fn profile_for_this_build` (B3) — passes the `PRO_*` consts to `profile_for_build_env`.
- `packages/desktop-app/app-lib/src/daemon_setup.rs:158-158` `is_pro_build()` argument in `fn daemon_socket_relative` (B3) — selects the `-pro` socket variant.
- `packages/desktop-app/app-lib/src/daemon_setup.rs:164-164` `match (cfg!(debug_assertions), is_pro_build())` in `fn launch_agent_label` (B3) — launchd label chosen by debug and Pro flags.
- `packages/desktop-app/app-lib/src/daemon_setup.rs:166-166` `match arm (false, true)` (B3) — release Pro launchd label `app.nodespace.daemon.pro`.
- `packages/desktop-app/app-lib/src/daemon_setup.rs:168-168` `match arm (true, true)` (B3) — dev Pro launchd label `app.nodespace.daemon.dev.pro`.
- `packages/desktop-app/app-lib/src/daemon_setup.rs:397-397` `is_pro_build()` argument in `fn ui_pid_relative` (B3) — selects the `ui-pro.pid` / `ui-dev-pro.pid` variant.
- `packages/desktop-app/app-lib/src/daemon_setup.rs:3111-3125` `mod daemon_profile_selection_tests` header and `fn env` (B3) — test module for compile-time edition values; helper builds env pairs.
- `packages/desktop-app/app-lib/src/daemon_setup.rs:3127-3133` `mod daemon_profile_selection_tests::fn no_edition_url_selects_the_community_profile` (B3) — `None` URL gives the community profile.
- `packages/desktop-app/app-lib/src/daemon_setup.rs:3135-3142` `mod daemon_profile_selection_tests::fn a_key_without_a_url_still_selects_the_community_profile` (B3) — key alone is not an edition.
- `packages/desktop-app/app-lib/src/daemon_setup.rs:3144-3158` `mod daemon_profile_selection_tests::fn edition_values_select_the_edition_daemon_environment_and_product` (B3) — asserts `nodespaced-pro`, `NODESPACED_PRO_*` env order, product "pro".
- `packages/desktop-app/app-lib/src/daemon_setup.rs:3160-3171` `mod daemon_profile_selection_tests::fn a_missing_anon_key_defaults_to_empty` (B3) — Pro profile with no key gets an empty `NODESPACED_PRO_ANON_KEY`.
- `packages/desktop-app/app-lib/src/daemon_setup.rs:3173-3178` `mod daemon_profile_selection_tests::fn the_active_profile_starts_as_the_build_default` (B3) — active profile equals `profile_for_this_build()`.
- `packages/desktop-app/app-lib/src/daemon_setup.rs:3180-3189` `mod daemon_profile_selection_tests::fn the_profile_and_the_identity_selection_agree_on_the_edition` (B3) — profile differs from community exactly when `is_pro_build()`.
- Comments only: 10, 147, 149, 1616

#### `packages/desktop-app/app-lib/src/services/grpc_client.rs`
Desktop gRPC client and daemon socket resolution; kept for the Pro-aware default socket path.
- `packages/desktop-app/app-lib/src/services/grpc_client.rs:534-534` `is_pro_build()` argument in `fn default_socket_path` (B3) — passes the build's Pro flag into the socket variant table.
- `packages/desktop-app/app-lib/src/services/grpc_client.rs:537-555` `fn default_socket_path_for` (B3) — `is_pro` parameter selecting `daemon-pro.sock` / `daemon-dev-pro.sock`.
- `packages/desktop-app/app-lib/src/services/grpc_client.rs:706-737` `mod tests::fn each_variant_dials_the_socket_its_daemon_binds` (B3) — pins all four variant socket paths including the two `-pro` ones.

#### `packages/desktop-app/app-lib/src/incompatible_database.rs`
Desktop side of the daemon's incompatible-database marker; kept for the Pro-variant marker filename.
- `packages/desktop-app/app-lib/src/incompatible_database.rs:35-38` `is_pro_build()` argument in `fn marker_path_in` (B3) — picks `incompatible-database[-dev][-pro].json` by edition.
- `packages/desktop-app/app-lib/src/incompatible_database.rs:422-428` `mod tests::fn the_marker_lives_in_the_state_directory_under_this_variants_name` (B3) — asserts the marker name is one of the four variant names.

#### `packages/proto/src/socket.rs`
Shared daemon endpoint contract (socket, pid file, marker names); kept for the four-variant tables with Pro entries.
- `packages/proto/src/socket.rs:48-59` `const DAEMON_SOCKET_NAMES` (B3) — four socket names including `daemon-pro.sock` and `daemon-dev-pro.sock`.
- `packages/proto/src/socket.rs:61-73` `fn daemon_socket_name` (B3) — `is_pro` parameter indexes the socket-name table.
- `packages/proto/src/socket.rs:75-88` `fn daemon_socket_relative` (B3) — `is_pro` parameter; arms return `.nodespace/daemon-pro.sock` and `daemon-dev-pro.sock`.
- `packages/proto/src/socket.rs:118-129` `const UI_PID_NAMES` (B3) — four UI pid-file names including `ui-pro.pid` and `ui-dev-pro.pid`.
- `packages/proto/src/socket.rs:131-140` `fn ui_pid_name` (B3) — `is_pro` parameter indexes the pid-name table.
- `packages/proto/src/socket.rs:142-154` `fn ui_pid_relative` (B3) — `is_pro` parameter; arms return `.nodespace/ui-pro.pid` and `ui-dev-pro.pid`.
- `packages/proto/src/socket.rs:156-173` `const INCOMPATIBLE_DATABASE_NAMES` (B3) — four marker names including `incompatible-database-pro.json` and `-dev-pro.json`.
- `packages/proto/src/socket.rs:175-188` `fn incompatible_database_name` (B3) — `is_pro` parameter indexes the marker-name table.
- `packages/proto/src/socket.rs:194-203` `mod tests::fn relative_path_is_state_dir_joined_to_name` (B3) — loops all four (debug, pro) variants for socket paths.
- `packages/proto/src/socket.rs:205-214` `mod tests::fn every_variant_gets_a_distinct_socket` (B3) — four variants must yield four distinct socket names.
- `packages/proto/src/socket.rs:224-233` `mod tests::fn ui_pid_relative_path_is_state_dir_joined_to_name` (B3) — loops all four variants for pid paths.
- `packages/proto/src/socket.rs:235-248` `mod tests::fn every_variant_gets_a_distinct_ui_pid_file` (B3) — four variants must yield four distinct pid names.
- `packages/proto/src/socket.rs:250-261` `mod tests::fn ui_pid_name_never_collides_with_a_daemon_socket_name` (B3) — loops all four variants comparing pid and socket names.
- `packages/proto/src/socket.rs:274-283` `mod tests::fn every_variant_gets_a_distinct_incompatible_database_marker` (B3) — four variants must yield four distinct marker names.
- Comments only: 9, 12-17, 22-23

#### `packages/daemon/src/incompatible_database.rs`
Daemon-side incompatible-database refusal and marker; kept for the `is_pro` marker path.
- `packages/daemon/src/incompatible_database.rs:36-51` `fn marker_path` (B3) — `is_pro` parameter from the calling binary selects the `-pro` marker file.
- `packages/daemon/src/incompatible_database.rs:228-234` `mod tests::fn the_marker_name_follows_the_callers_variant_not_this_crates_features` (B3) — asserts the Pro marker name differs from community and contains "pro".
- Comments only: 21

#### `packages/daemon/src/main.rs`
Community `nodespaced` daemon entry point; kept for its socket and marker defaults that pass the Pro flag.
- `packages/daemon/src/main.rs:102-102` `incompatible_database::marker_path(false)` call (B3) — this binary passes `is_pro = false`.
- `packages/daemon/src/main.rs:130-130` `default_socket_path_for(cfg!(debug_assertions), false)` in `fn socket_path` (B3) — daemon socket default passes `is_pro = false`.
- `packages/daemon/src/main.rs:133-148` `fn default_socket_path_for` (B3) — `is_pro` parameter selecting the variant-scoped socket path.
- `packages/daemon/src/main.rs:1254-1258` `mod unrecognized_arg_tests::const RETIRED_EDITION_FLAG` (B3) — the retired Pro `--edition` flag, built from fragments; the `postinstall` Pro guard still calls it.
- `packages/daemon/src/main.rs:1298-1308` `mod unrecognized_arg_tests::fn the_retired_flag_is_reported_alone_and_beside_a_valid_one` (B3) — the community daemon now rejects `--edition`.
- `packages/daemon/src/main.rs:2100-2125` `mod socket_fallback_variant_tests` header and `const EXPECTED` (B3) — pins four variant socket strings including both `-pro` ones.
- `packages/daemon/src/main.rs:2127-2142` `mod socket_fallback_variant_tests::fn every_variant_falls_back_to_its_own_scoped_socket` (B3) — each (debug, pro) variant resolves to its expected socket suffix.
- `packages/daemon/src/main.rs:2144-2159` `mod socket_fallback_variant_tests::fn variants_do_not_collapse_onto_one_socket` (B3) — four variants resolve to four distinct paths.
- Comments only: 123

#### `packages/cli/src/lib.rs`
CLI library with socket resolution; kept for discovery of the Pro daemon sockets.
- `packages/cli/src/lib.rs:222-242` `fn discover_socket_in` (B3) — probes every `DAEMON_SOCKET_NAMES` variant, Pro sockets included, canonical first.
- `packages/cli/src/lib.rs:662-681` `mod tests::fn discover_socket_prefers_canonical_then_falls_back_to_a_variant` (B3) — creates `daemon-dev-pro.sock` and expects discovery to return it.
- Comments only: 104

#### `packages/cli/src/commands/uninstall.rs`
CLI uninstall command; kept for the removal of every variant's socket, including Pro ones.
- `packages/cli/src/commands/uninstall.rs:127-142` `fn remove_sock` (B3) — removes each `DAEMON_SOCKET_NAMES` socket and lock file, Pro variants included.
- `packages/cli/src/commands/uninstall.rs:148-174` `mod tests::fn remove_sock_removes_every_variants_socket_and_lock_file_only` (B3) — iterates all variant sockets and asserts every one is removed.

#### `scripts/pkg-resources/postinstall`
macOS `.pkg` postinstall script; kept for the Pro-edition guard.
- `scripts/pkg-resources/postinstall:22-59` `Pro-edition guard` block (B3) — runs `nodespaced --edition`; if "pro", shows an abort dialog unless `NODESPACE_FORCE_COMMUNITY=1`.
- Comments only: 11-12

### Pro agent guidance (A)

#### `packages/skill/SKILL.md`
Agent-facing NodeSpace skill document; one section points agents at the Pro shared-workspace reference.
- `packages/skill/SKILL.md:36-39` `## Shared Workspaces (Multi-User)` section (A) — heading through the line before `## Preflight Check` (line 40); describes syncing a collection through NodeSpace Pro
- `packages/skill/SKILL.md:38-38` pointer to `references/shared-workspaces.md` (A) — instructs reading it before the first write to a shared collection (inside the section above)
- No other line in SKILL.md mentions NodeSpace Pro, shared workspaces, or `references/shared-workspaces.md`.

#### `packages/agent/src/agent_catalog/context_assembly.rs`
Builds the files a local-agent session starts with. It embeds the Pro guidance file and writes it into every session, which core's ratchet does not detect because only one comment line in it says "Pro".
- `packages/agent/src/agent_catalog/context_assembly.rs:36-45` `const SKILL_SHARED_WORKSPACES` (A) — `include_str!` of `packages/skill/references/shared-workspaces.md`, with its doc comment
- `packages/agent/src/agent_catalog/context_assembly.rs:418-422` `tokio::fs::write(references.join("shared-workspaces.md"), ...)` in `async fn write_skill_md` (A) — writes the embedded guidance into each session's `references/`
- `packages/agent/src/agent_catalog/context_assembly.rs:792-795` `mod tests::fn embedded_shared_workspaces_matches_source_file` (A) — checks that the embed resolves to the guidance file

## 4. Pro code removed from core before this revision

ADR-081 audited core at `af8ddb6138e879230178930507569693bad13734`. Between that revision and this
copy's revision, core removed or moved some of the section 4 inventory. Each diff in
[`removed-before-snapshot/`](removed-before-snapshot) is `git diff <commit>^ <commit>` for one core
commit: the Pro code is in its `-` lines, and the `+` lines show what core kept or put in its place.
To read a whole file as it was, run `git -C <core checkout> show <commit>^:<path>`.

| Diff | Core commit | What left core | ADR-081 section 4 item |
|---|---|---|---|
| [`0dd37c81-settings-node-sync-fields.diff`](removed-before-snapshot/0dd37c81-settings-node-sync-fields.diff) | `0dd37c81086401985c194caa1c27e297b09af268` "Replace DatabaseSettingsNode Pro fields and accessors with a generic settings accessor" | The `sync_enabled`, `auth_status`, `bound_tenant_schema` and `bound_tenant_collection` fields in `core_schemas.rs`, their handling in `DatabaseSettingsNodeBehavior` (`behaviors/mod.rs`), and their accessors in `node_service/mod.rs` | B2 settings-node sync fields |
| [`dac00a70-cloud-embedding-seam.diff`](removed-before-snapshot/dac00a70-cloud-embedding-seam.diff) | `dac00a70c112d6140987013c0e271519c34b5bb0` "Delete the dead embedding push/pull seam; keep embedding.origin for existing databases" | `apply_remote_embeddings`, `embeddings_modified_since`, `idx_emb_modified` and their store and service code (`embedding.origin` stays; section 3) | B2 cloud-embedding surface |
| [`8e24544d-daemon-pro-feature-and-edition.diff`](removed-before-snapshot/8e24544d-daemon-pro-feature-and-edition.diff) | `8e24544daf44774fb8d378d9091d17d27ce3c67a` "Remove the pro feature and --edition from nodespaced; reject unknown arguments" | The daemon's `pro` cargo feature, `edition()`, `--edition`, the Pro socket default, and the tray's `cfg!(feature = "pro")` | B3 the daemon's `pro` feature |
| [`c6928220-tray-synced-label.diff`](removed-before-snapshot/c6928220-tray-synced-label.diff) | `c6928220c01390c6e1ecd87086bf6cd9569b003e` "Carry opaque registry extensions through DatabaseInfo and drop the tray's synced label" | The tray's "synced" label for a database bound to a tenant (the registry's `bound_tenant_*` fields stay; section 3) | B2 `bound_tenant_*` in the tray |
| [`969f93f0-database-settings-sync-wording.diff`](removed-before-snapshot/969f93f0-database-settings-sync-wording.diff) | `969f93f075c5df80ebcb79258d577f46abcce288` "Remove tenant and sync wording shown to free users in Database settings" | Tenant and sync wording in `database-settings.svelte` | A sync parts of `database-settings.svelte` |
| [`25ae1eee-collections-bound-tenant-root.diff`](removed-before-snapshot/25ae1eee-collections-bound-tenant-root.diff) | `25ae1eee7d98899e3f3e84971266b919abcfe2b6` "Hide only extension-contributed roots in the collections tree" | The bound-tenant root of the collections tree (`boundTenantCollection`, `ROOT_COLLECTION_ID`) in `collections.svelte.ts`, now an extension-contributed root | A Pro residue: `collections.svelte.ts` |
| [`9595c100-sync-log-listeners.diff`](removed-before-snapshot/9595c100-sync-log-listeners.diff) | `9595c1003bae6c295953ceec9a6cc26c292937f2` "Delete dead Pro residue: sync:* log listeners and the Recovered Items seed script" | The `sync:*` log listeners in `tauri-sync-listener.ts` and the Recovered Items seed script | A Pro residue: `tauri-sync-listener.ts` |

Moved rather than removed, so the code is in this copy at its new place:

- `resolveProSyncVariant`, `isProSyncActive` and `ProSyncVariant` moved from the UI-extension
  registry to `src/lib/plugins/pro-sync-variant.svelte.ts` (core commit
  `faf64e3b1efc41cbda72444ab91bf10500924bd9`).
- The Pro binary name and service environment are now the Pro arm of `profile_for_build_env` in
  `app-lib/src/daemon_setup.rs`, which returns the generic `DaemonProfile` type of
  `app-lib/src/daemon_profile.rs` (core commit `698246cbfc5e652537d94231b21ba92b37ef88ca`;
  `daemon_profile.rs` itself has no Pro code and is not copied).
- Pro command registration moved into `run(extensions, context)` in `app-lib/src/lib.rs` (core
  commit `d767ef366bdc1114a0eb07900c87a0e52e7536b3`).

Pro wording removed before this revision. These commits changed comments, descriptions or names in files that are copied here, with no change in behaviour, so the copy carries the new wording. The old text is the only in-code explanation of how Pro used these items; read it with `git -C <core checkout> show <commit>^:<path>`:

- `d0345f3d85184ccf1142bdf561927430aa2f0868` (`packages/core/src/models/core_schemas.rs`): the `restrictedToMembers` comment said the Pro RLS layer reads `properties->>'restrictedToMembers'` to gate access, and that the `member_of` edge `permission` (`admin` / `modify` / `readOnly`) is a free-form edge property the RLS reads directly.
- `3b3e86920e2f83c502be14737d588d19087a8f51` (`packages/core/src/playbook/core_plays.rs`): the AI-chat privacy Play's description said disabling it "makes every future chat visible to the whole tenant by default".
- `0e0f79a6b7bb9ef1964aafa2431322e1b1a02f78` (`core_schemas.rs`, `sqlite_store/embedding_roots.rs`, `node_service/mod.rs`): the access walk was documented as matching the cloud walk (`user_can_access_node`, the `restrictedToMembers = 'true'` text comparison), and the local PersonNode as bound to a Supabase identity on Pro upgrade and holding tenant roles.
- `e850e9c5f54596311edc78efb95a5585c83345b8` (`node_service/mod.rs`, `database_manager.rs`, `node_service.proto`): the subtree access gate was documented as injected by `nodespaced-pro` once the Pro tenant connection is established, and an empty database id in `node_service.proto` as the Pro daemon's single unregistered database.
- `cb778ae4ac3d5b71f7622c5a45b0f29b34fa955c` (`db/schema.rs`, `node_service/mod.rs`, `database.svelte.ts`): batch writes and `RelationshipCreated` events were documented as feeding the cloud-sync push consumer and `nodespaced-pro`'s cold-pull and reconnect apply path.
- `ea4bfd8683fb4814066f3875c1bd4dfe50152cb7` (`node_service/mod.rs`): the replicated-apply origin constant was `SYNC_SERVICE_CLIENT_ID`; it has a neutral name now, with the same value.

## 5. Files with Pro-marker hits that are not copied

Core's own ratchet, `scripts/check-pro-boundary.ts --list <marker>` at this revision, reports hits in
93 files. 74 are copied (sections 2 and 3). The other 19 are listed here with their hit lines: each
hit is a comment that only mentions Pro, sync or tenants, or belongs to C (the Labs flag and the
README). None holds Pro code. The last two groups list files that core's ratchet does not count: files that name the Pro guidance file, and files that mention ADR-081 B2 identifiers the
ratchet does not count.

Comment and doc mentions only:

- `packages/core/src/behaviors/mod.rs:2322-2322` — doc comment: DatabaseSettingsNode "carries the tenant role" (its Pro fields left in diff `0dd37c81`)
- `packages/core/tests/it/playbook_engine_integration_test.rs:397-397`, `443-443` — comments naming the Pro daemon's catch-up path
- `packages/core/tests/it/playbook_invariant_integration_test.rs:421-421` — comment naming nodespace-sync's apply path
- `packages/desktop-app/app-lib/src/constants.rs:4-4` — module doc: socket path varies by debug/release and community/Pro
- `packages/desktop-app/src/lib/services/daemon-status.ts:17-17` — doc comment recalling the old `pro:tier-detected` reload
- `packages/desktop-app/src/lib/services/remote-update-policy.ts:34-34` — doc comment naming nodespace-sync's in-process writes
- `packages/desktop-app/src/lib/services/tauri-sync-listener.ts:264-264` — comment about a cloud-sync pull flooding the event stream (its `sync:*` listeners left in diff `9595c100`)
- `packages/desktop-app/src/tests/services/remote-update-policy.test.ts:95-95` — comment naming nodespace-sync
- `packages/desktop-app/src/tests/services/tauri-sync-listener.test.ts:600-600` — comment about a populated tenant
- `packages/desktop-app/src/tests/stores/conflicts.test.ts:4-6` — doc: the conflict journal is not Pro-gated
- `packages/desktop-app/src/tests/stores/daemon-reconnect-retry.test.ts:103-103` — comment naming the Pro-sync variant machine
- `packages/desktop-app/src/tests/services/shared-node-store-pin-guard.test.ts:50-56`, `114-114`, `187-187` — core's pin-guard test lists `pro-sync-variant.svelte.ts` as a file it exempts
- `packages/skill/references/cli.md:598-598` — `--socket` reference: with no flag the CLI auto-discovers a running dev or Pro daemon's socket

C, the Labs flag and the README (not part of step 1):

- `packages/desktop-app/src/tests/stores/labs-flags.test.ts` lines 34, 66, 69, 73, 77, 82, 91 (C) — assertions on the `syncEnabled` Labs flag inside generic Labs-flag tests
- `packages/desktop-app/src/tests/components/settings/labs-settings.test.ts` lines 5-8, 22, 29, 149, 154-155 (C) — the "Team synchronization" card's `syncEnabled` switch
- `packages/desktop-app/src/tests/components/settings/settings-pane-labs-gating.test.ts:31-31` (C) — sets `syncEnabled` false in a Labs gating test
- `packages/desktop-app/src/tests/components/settings/settings-sidebar-labs-gating.test.ts:17-17` (C) — same
- `README.md:47-49` (C) — the "Pro tier" section of core's README

Files that name the Pro guidance file `references/shared-workspaces.md` (the ratchet does not count them):

- `packages/skill/src/installer.ts:48-52` (A) — `PRE_RECORD_REFERENCES` lists `references/shared-workspaces.md` among the skill files the installer records
- `packages/skill/src/tests/installer.test.ts` lines 54, 824, 950 (A) — installer tests that expect, check or plant `references/shared-workspaces.md`
- `scripts/publish-skill-repo.test.ts` lines 31, 181-185 (A) — the published skill must contain `references/shared-workspaces.md`, and SKILL.md must link it by that path

Files that mention B2 identifiers the ratchet does not count:

- `packages/desktop-app/src/tests/components/navigation-sidebar-nav-items.test.ts:34-35` (B2) — fixture sets `boundTenantSchema` / `boundTenantCollection` to `null`
- `packages/core/src/db/sqlite_store/mod.rs:666-666` (B2) — the row reader skips column 7, `sync_seq`
- `packages/core/src/db/sqlite_store/mod.rs:2096-2110` (B2) — test: new embedding rows store `origin = 'local'`
- `packages/core/tests/it/schema_test.rs:46-83` (B2) — the schema shape check keeps `embedding.origin` and `node.sync_seq` for older databases
- `packages/core/tests/it/schema_test.rs:145-145` (B2) — a legacy `idx_emb_modified` DDL string used as test input
- `packages/core/tests/it/collection_membership_test.rs:1316-1321`, `1378-1383`, `1448-1453` (B2) — collection counts include the seeded "AI Chats" collection
- `packages/core/tests/it/parent_task_completion_play_test.rs:140-140` (B2) — Play count includes the seeded AI-chat privacy Play
- `packages/core/src/services/collection_service.rs:1153-1163` (B2) — inline test: collection names include the seeded "AI Chats" collection
- `packages/core/tests/it/schema_chain_blindness_guard_test.rs:267-273` (B2) — guard list entry for `set_ai_chat_personal_collection_default`
- `packages/desktop-app/src/lib/components/conflict-indicator-badge.svelte:10-10` — comment: `SupersededEdit` data lives in the conflict journal
- `packages/daemon/src/services/capture_service.rs:5-5` — module doc naming the "AI Chats" sidebar section

## 6. Pro-marker counts at this revision

Output of core's `bun run scripts/check-pro-boundary.ts` at `a7d2f93d37c9e27eb2a9d05d6eae25c8bff86ad5`. After step 2 core's ceilings go to zero; these counts are what this copy started from.

| Marker | Hits | Files |
|---|---|---|
| `proCommands` | 261 | 24 |
| `proSyncModule` | 368 | 34 |
| `proProtocol` | 91 | 13 |
| `proEvents` | 81 | 14 |
| `membershipService` | 54 | 6 |
| `editionBranching` | 97 | 19 |
| `cloudBindState` | 196 | 36 |
| `cloudSyncHooks` | 0 | 0 |
| `cloudWording` | 37 | 23 |
| `tenantWording` | 428 | 30 |
| `proWording` | 235 | 57 |
| `proNamedFiles` | 18 | 18 |

# Local end-to-end rig (opt-in)

Proves the Sync sign-in and sync loop on one machine, with no cloud credentials. Nothing here runs in the
pre-push gate and nothing contacts Supabase, Cloudflare or Google. All keys are throwaway test values.

| Piece | Real or stand-in |
|---|---|
| Database | Real Postgres 16 (scratch cluster) loaded with the cloud repo's canonical `db/tenant-schema.sql` and `db/global/*.sql`, plus stubs for `auth.users`, `auth.identities`, `auth.uid()` |
| REST | Real PostgREST (`brew install postgrest`) |
| Auth, Realtime | **Stand-ins**: `fake-supabase.ts` (GoTrue-lite: authorize with an instant fake Google, `/token` for `pkce` and `refresh_token`, `/user`; a Phoenix-channels Realtime shim fed by Postgres NOTIFY, RLS applied per subscriber) |
| Worker | The real `cloud-worker/` (Rust/WASM) run by `wrangler dev --local` (local KV, rate limits) |
| Daemon | The real `nodespaced` debug build, scratch socket and `NODESPACE_HOME`, no model; `open` on its PATH is a shim that only records the sign-in URL |
| Browser | `browser.ts` follows the Worker's pages with a cookie jar and submits the provider click and the picker |
| Driver | `lib.ts` / `scenario.ts` over gRPC (`@grpc/grpc-js`, installed under `$E2E/drv`, not in this repo) |

`/provision` is not run through the Worker: the Worker calls the Supabase Management API at a fixed address, so
`provision.sh` applies the same SQL the route builds (tenant DDL, the schema-expose step extracted from
`management.rs`, the `provisioning_owner` seed).

## Run

```
scripts/e2e/run.sh up
# build the daemon first (heavy; through the machine slot wrapper), then
scripts/e2e/run.sh scenario <sync-repo-dir> <path-to-nodespaced>
scripts/e2e/run.sh down
```

Exit code of `scenario`: 0 all steps PASS, 1 any FAIL, 3 no FAIL but at least one BLOCKED (a step needing work that is not in the build under test; the detail names it).

## Running it on its own port base (no sign-in, no secret)

```
export E2E_PORT_BASE=55400 CLOUD_REPO=<detached worktree of the cloud repo at origin/main>
export CARGO_TARGET_DIR=<a target dir that already holds debug builds>   # one cargo job at a time; a debug nodespaced is ~160 MB
cargo build -p nodespaced-sync --bin nodespaced
scripts/e2e/run.sh up
scripts/e2e/run.sh edges "$PWD" "$CARGO_TARGET_DIR/debug/nodespaced"     # about 3.5 minutes
scripts/e2e/run.sh down
```

`wrangler` is found in the cached `npx` copy or on PATH (`WRANGLER=` overrides). `CLOUD_REPO` is required by every command (there is no default
checkout: the Worker's local config is written into that worktree, so it must be a detached worktree and never your own checkout); it is the only
variable that is mandatory. `E2E_PORT_BASE` (default 55300-55305) is needed only when a second rig runs, and then for every command of that rig.

### Typed edges and restricted collections (`edges.ts`)

`run.sh edges` provisions its own fresh workspace, starts the owner O and a member M and runs:

- `a`: a project to task edge and a task `blocks` task edge are removed on O while M is cut off (`/__e2e/partition`, 60 s, past M's live
  connection). After M's connection returns both edges are gone on M, the nodes stay, and nothing offers them back to the cloud. Fails on a
  build that does not rerun the removal reconcile when the realtime channels re-join.
- `b`: 20 edges created back to back (30 to 40 ms) all reach the cloud and M.
- `c`: restricted collection, current behaviour: what M held before it was excluded stays on M, and the cloud (real row-level security,
  read as M's session) shows M neither that content nor anything filed afterwards. When the board decides that exclusion wipes the content,
  this is the step to flip.
- `cx`: notes created in the restricted collection after M was excluded. None reaches M and M's session reads no edge row naming one (real
  row-level security). The daemon files a new root in the same insert that creates it; sent unfiled and filed by a second write, the note was
  readable by every member in between and M received it.
- `cxs`: the same through the sweep: O is cut off (`/__e2e/partition`), creates notes in the restricted collection, and the connect-time
  sweep pushes them when it is back. None reaches M. Fails on a build whose sweep sends the note unfiled.
- `cxc`: child notes (and a grandchild) written under such a note. None reaches M, and M's session reads no row or edge naming one. The daemon
  sends a child and its parent link in one insert (the cloud's `insert_node_with_parent`, cloud migration 47); sent as a plain row and
  linked by a second write, M received it in between (3 of 3), and the step fails on such a build or against a cloud without the migration
  (the daemon then falls back to the two writes).
- `cxcs`: the same through the sweep: while O is cut off it creates a note in the restricted collection with children and grandchildren
  (and a child of an earlier restricted note); the connect-time sweep sends each child only with its parent link, after its parent. None
  reaches M.
- `d`: M's typed edge to a note inside the restricted collection is refused by the cloud, the refusal is shown on M's status text, and it
  is not retried more than once; M's own filing into the collection is accepted by the device and is not in the cloud (see below).

`E2E_ONLY=0,1,2,a` runs the setup (0 to 2) and the listed steps only.

### Start rule and property removal (`rules.ts`)

`run.sh rules` provisions its own fresh workspace, starts the owner O and a member M and runs (about 5 minutes):

- `p0` to `p3`, core's play `reject-starting-an-issue-without-a-software-project`: an issue with no software project whose parent task has none is
  refused when set to `in_progress` on O and on M (gRPC 9; the text names the rule and says the issue is not linked to a software project) and keeps
  its status; a plain project linked to it (the link has reached M) does not satisfy the rule; after a software project is linked on O and the link
  has reached M, starting the issue on M is accepted and `in_progress` reaches O and the cloud.
- `r1`, a property (a task's `priority`) removed on O with core's `UpdateNode.unset_properties` is removed in the cloud and on M, which held it, was synced
  and had not edited the node; nothing is journaled or notified and the key does not come back within 20 s (a time-box).
- `r2a`, `r2c`, `r2b`: M edits the node while cut off (`/__e2e/partition`) and O removes the property meanwhile. Which row wins is decided by the
  versions first and by time only on a version tie (`classify_cloud_upsert` in the daemon): M's version is 2 after its offline edit (it was synced at 1).
  Behind the cloud row, M always loses, whatever the wall time; level with it, the later `modified_at` wins; ahead of it, M keeps its row.
  - `r2a`: cloud version 2 against M's 2 (a tie), the cloud row is the later write. It applies, the removal reaches M, and M's edit is saved (not live):
    a `superseded_edit` journal record (cause `occ`) with M's text and the removed value, a `WatchConflicts` notice, an entry in `ListSavedCopies`.
  - `r2c`: cloud version 4 (O removed the property and edited twice more) against M's 2, although M's edit is the latest write in time. The cloud row
    applies and M's edit is saved the same way.
  - `r2b`, KNOWN GAP pinned on purpose: cloud version 2 against M's 2 (a tie) but M's edit is the later write, so M's row is kept and the sweep rebases it
    onto the cloud row (cloud version 3), which writes the removed property back to the cloud and O. The removal is lost and nothing is journaled on M or
    O. The step fails the day that changes, to be flipped.

`RULES_MUTATE=link-before-refusal|plain-is-software|skip-link|no-unset` makes one guarded thing absent; the step guarding it must then fail.
`E2E_ONLY=0,1,2,p1` runs the listed steps (0 to 2 are the setup).

### What the fake cloud cannot show

Supabase's own Realtime (replication lag, rate limits, authorization of channels), real token rotation and the keychain are stand-ins or
absent. Row-level security is the cloud repo's real policies on real Postgres, but a partition is a clean cut of REST and the socket, not
a stopped process. `d` does not prove how a refused membership edge is shown to the person: the device accepts the local filing and only
the typed-edge refusal produces a notice.

### State of the older `scenario.ts`

Against current main it brings up and passes its provisioning, sign-in and first-sync steps, but later steps are stale and fail or block
on changed behaviour (the bind choice before every bind, the first-sync prompt now counting the owner's built-in content, a member's new
empty database, a removed member who can no longer be added again by `AddPerson`, wire level 4). `lib.ts` answers the bind choice
(`Daemon.autoBind`) and routes a device's node calls to the database its sign-in bound (`Client.defaultDb`).

## Known limits of the rig

- Auth, Realtime and the browser are stand-ins; Supabase-specific behaviour (rate limits, JWT rotation details, Realtime
  authorization and replication lag) is not covered.
- The daemon stores its refresh token in the OS keychain (service `nodespace.<tenant>`). In a sandbox without keychain access the write
  is skipped and the session is not persisted across a daemon restart (so restart/resume is not covered). On a machine where the
  write succeeds, remove the items afterwards: `security delete-generic-password -s nodespace.tenant_wsa`.
- Two devices are told apart by a `dev` claim in the anon key each daemon is started with, so one device can be cut off or
  delayed independently (`/__e2e/partition`, `/__e2e/delay`).

- Ports: six from `E2E_PORT_BASE` (default 55300-55305) under `$E2E` (default `/private/tmp/e2e`). A second rig on the same machine takes its own `E2E`, `E2E_PORT_BASE` and `CLOUD_REPO` worktree (the Worker writes its local config into that worktree). `up` runs `bun add` for `@grpc/grpc-js` from the npm registry on first use; wrangler telemetry is disabled.
- Step 5 only proves the confirmation gate for the nodes the database already holds at bind time; BLOCKED means a step timed out on a capability a named PR adds, so read the detail before trusting it.
- `E2E_TENANT` (the full schema name, default `tenant_wsa`, as `/provision` takes it) and `DAEMON_RUST_LOG` override the workspace and the daemon log filter. `provision.sh <tenant_schema> <owner_uuid> [display_name]` applies the display name as the schema comment, like `/provision`'s `display_name`.

- Step 1b runs the cloud repo's own `verify-tenant.ts` and `apply-tenant-migrations.ts --execute` against the scratch workspace (needs `bun` and the cloud checkout). The stub database grants default function privileges to `anon` only in schema `public`, like Supabase, otherwise the verify gate reports anon access.
- Steps 6b, 10e and 17 prove the push policies end to end: core's seeded built-in items (and an edit of one) never reach the cloud, chat-family nodes of every kind (`ai-chat-native`, `ai-chat-pty`, messages, notes filed under a chat, and their deletes) leave no row, tombstone or edge, and the final sweep finds no chat-family or `_seed` row in the workspace.
- Steps 10f to 10i prove the "Sync AI chats" setting end to end (ADR-085): off by default with the private collection in place; the confirmed count required to turn it on; on uploads the chats made while off, filed only in the member's private collection and unreadable to the owner; the cloud's own chat is fetched on switch-on; off keeps new chats and edits on the device and deletes nothing; with the preference table unreadable the daemon reports the setting as not read and sends nothing, and uploads the held chat once it can read again. Step 17 then allows only those chat rows. 10i waits for the daemon's 15-second retry after a failed read, so it adds a few minutes.
- Sync's own `sync-database-settings` schema node is a normal schema node and does travel.
- Steps 10t to 10y cover the one wire shape (a person is `person`, a collection is `collection`, the owner is `owner_person_id` in the collection's own bucket, `sync.permission` is the only tier) and need a workspace that answers `typed_wire_level() = 3` (cloud migration 33 applied); 10t reads the level and fails below 3. 10u checks that a bare collection row is applied on both devices and that the workspace refuses the retired shapes, 10v and 10w drop `typed_wire_level()` from the scratch workspace (a cloud that was never upgraded) and recreate it: M's session parks with "This workspace has not been upgraded for this version of Sync" on the pill and writes nothing (not a chat, not a note), then catches up after the restart. 10x is the owner rule on the bare key and 10y the shape of what is in the workspace.
- Step 10j imports a markdown document on O through core's import RPC (what `nodespace import` calls) while connected. Core emits one node event per imported node and no event for the parent/child links, so the links reach the cloud only through the push's parent link heal; the step asserts the cloud has the `has_child` rows, no imported note is parentless there, and M shows the same children under the same heading.
- Steps 11c and 11d prove that taking a note out of a collection replicates (a `member_of` edge has no tombstone in the cloud: its delete is the event, and the `relationships` table is REPLICA IDENTITY FULL). 11c: O files three notes in a new collection, removes one: the cloud row is deleted and M drops the membership live, the others stay. 11d: M, cut off from the cloud, removes one note and O removes another; M signs in again and the connect-time reconcile sends M's removal and applies O's, so the cloud and both devices end with an empty collection and nothing comes back.
- Step 10k proves a move and a text edit of one note made on two devices while both are cut off both survive (field-wise merge): in five rounds (both devices reconnect at once, the mover first, the editor first; then again with four edits, so the cloud row is several versions ahead of the mover's) one note is edited earlier than it is moved and another moved earlier than it is edited, and each ends under the new parent with the edited text in the cloud and on both devices, with nothing journaled. Step 10l moves one note to two different parents while both devices are cut off, once with the later mover reconnecting first and once with the earlier one first: the later move wins everywhere (the edge a device pushes says when its move was made, so the cloud's arrival time does not decide), the device whose earlier move lost before the cloud accepted it journals it (the parent it chose and the parent that won) and the device whose move won journals nothing. Step 10l2 adds a re-order of the note by the earlier mover after the later move, in both reconnect orders. Step 10l3 has one device alone move a note offline and then re-order it among its new siblings; after it reconnects the cloud must hold only the new parent edge within a minute (#775).
- Step 10s proves a catch-up does not hammer a cloud that refuses it (#796): the cloud answers M's `nodes` reads with 429 and `Retry-After: 60` (`/__e2e/failreads`: POST `{dev,table,on,status?,retryAfter?}`; `GET /__e2e/readsrefused?dev=&table=` counts the refusals) while Realtime drops the notes of a bulk import on M. M must not ask again within 55 s of the first refusal, must be refused at most twice more in the next 120 s (a fixed 15 s cadence would be 8), and once the reads answer again shows every child of the import in O's order. It adds about 6 minutes.
- Steps 11e and 11f prove that changes made while the cloud refuses requests are sent again by themselves once it answers: M edits and creates notes while the cloud answers 503 (11e) or while PostgREST is killed (11f), and after the outage nothing else happens (no create, edit or restart); every change must reach the cloud once each, and the cloud versions must stay steady afterwards.
- Steps 11g and 11h prove that a move whose edge could not be sent is sent again by itself: the cloud refuses only M's `relationships` writes (`/__e2e/failwrites`: POST `{dev,table,on}`), so the moved note's own row is accepted and the note reads as synced. M moves one synced note under another parent and another to the top level; both stay where they were in the cloud during the outage, and after it ends, with no further action, the cloud and O show both moves and each note has exactly one parent edge. 11h restarts M (same home) while the refusal ends: the owed move is a durable record, so M sends it when it signs in again.
- Step 11i overwrites M's database file in place (same inode and creation time) with a backup taken before a collection's memberships existed, with the memberships recorded as synced in M's sync state: the state sees a database stamp it did not write, forgets the base, and no cloud edge is deleted (on main the daemon reads the lost memberships as removals made here and deletes all five); M pulls the memberships again.
- Steps 14 and 14c prove the two quick detection points of a removal: the first rejected write (14, asserted within 150 s; a wipe by the 5-minute timer can still land inside that window now and then, so repeat runs are the evidence) and a token refresh with no write at all (14c; the rig shortens access tokens to 240 s with `/__e2e/ttl`, the daemon refuses 180 s or less and refreshes 2 minutes before expiry). Both also assert the typed reason on the status event (`EVICTED` carries `REMOVED`); step 15b asserts `SUBSCRIPTION_EXPIRED` carries `SUSPENDED`. The rig never matches the wording of `detail`, which is display text only. Step 14b2 makes Supabase Auth answer the next refreshes with 503, 503 and 429 (`/__e2e/failrefresh`) and asserts M never leaves sync: the daemon refreshes directly at Supabase Auth (the Worker is not on that path) and a throttle or outage only delays the retry. Step 14d readmits again.
- Steps 14f to 14i cover the plain "Sign out" route. 14f removes M again and signs M out without an unbind; M then signs in
  before being re-added, and the Worker sends the browser back to the daemon's loopback with the refusal: the loopback page
  and the status (`ERROR` with `SIGN_IN_REMOVED`, naming the address) arrive within seconds, not after the attempt's
  timeout. 14g does the same for an address on no workspace's list (`SIGN_IN_NO_WORKSPACE`). 14h re-adds M, who just signs
  in: readmitted, asked for the first sync again, and not parked as removed. 14i signs O out and in with the same account:
  no first-sync prompt, and sync resumes both ways with no `ConfirmFirstSync`. 14f and 14g need a Worker that sends
  refusals back to the app.
- Step 18 runs the cloud's `transfer_ownership` as a workspace user, as the operator role carrying a user JWT, and as the operator for a plain member, the current owner and an unknown person: all refused, owner unchanged. Step 18b promotes with `SetPersonRole` and transfers as the operator. Step 19 runs `gdpr_erase_person(person, token)` (service-run; the token is the first 12 hex digits of HMAC-SHA256(key, '<schema>:<uid>') with a fixed test key, as the cloud's `scripts/gdpr-erase.ts` computes it) for a third member P, a tenant admin who authored notes and added a person Q: a workspace user, the old one-argument form and malformed tokens are refused; P's notes and person node become id-only tombstones that both devices apply; Q keeps node, entry and role with `created_by` pointing at a `deleted_<token>` placeholder (`deleted_person`) that neither device receives and RLS hides from members. Step 19b erases a second such person and checks the second placeholder differs. P is bound by writing the database rows `bind_identity` writes, since no third daemon runs.

- Steps 18 to 19b change the workspace (the owner role moves to M, P and P2 are added and erased) and `/__e2e/ttl` applies to every device; a rerun needs `run.sh down` and `up` first.
- Steps 20 to 20c run a second workspace on O's device after everything else (O also owns a workspace B provisioned in the step): a `CancelSignIn` of a second-workspace attempt leaves workspace A syncing and creates no database; the real sign-in creates and binds a new database for B, makes it active, names it in the first-sync confirmation and leaves A's cloud rows alone; a note written to B's database (node calls are routed with core's `x-ns-database-id` header, otherwise the daemon serves its default database) reaches B only, `ActivateDatabase` back to A syncs A again and A -> B -> A loses nothing; `SignOut` then calls the auth server's logout with `scope=local` only (`/__e2e/logouts` on the fake Supabase records the calls) and ends the session.
- Step 20d proves that a `bind_identity` answered with a 503 (`/__e2e/failrpc`: POST `{dev,name,on}` fails REST calls of `rpc/<name>` for one device) leaves the workspace's local database bound: the retry reuses the same database id and no second database appears (#650, #722).
- `E2E_STOP_AFTER=<step id>` runs the scenario only up to and including that step (for example `14d` to look at removal behaviour against a cloud checkout without running the rest).
- Steps 10p and 10p2 prove that there is no default collection: a fresh workspace holds no collection row (step 1 fails on a cloud schema that still seeds one: the rig needs the cloud checkout at the migration that removes it), a root made on O is a plain cloud row with no `member_of` edge (also after being nested and taken back to the top level), and it reaches M at the top level with no collection.
- Step 11m (an owed delete when the note is created again under the same id) reads the writes a device sent from `GET /__e2e/writes?dev=<d>` on the fake Supabase. Not covered: a daemon of an older release against a migrated workspace.

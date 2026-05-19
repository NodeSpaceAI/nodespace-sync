# Pro Tauri integration — paths considered

Keepsake doc capturing the architecture options considered for getting
the real outliner UI talking to `nodespaced-pro` (#44), the path
chosen, and what each path costs vs throws away. Filed alongside
`new-tickets-rationale.md` so future-me can see the reasoning trail
when the question resurfaces.

**Decision (2026-05-19):** Path A-lite. See "Chosen path" below.

## Context

After #40 landed:
- `nodespaced-pro` exists in `nodespace-sync/nodespaced-pro/` — daemon
  binary serving `nodespace.v1.NodeService` (community CRUD) plus
  `nodespace.pro.v1.CloudSyncService` (PKCE, sync-status stream).
- Two daemons + `--auto-signin` + the cloud-worker make a node
  created on daemon A propagate to daemon B in under a second.
  Validated via `nodespaced-pro/examples/propagation_smoke.rs`.

What's still missing for a real demo: the **UI**. We want two real
Tauri windows showing the proper outliner, each pointed at a daemon,
sync visible to the user. This is #44.

While planning #44, upstream `nodespace-core/packages/desktop-app`'s
gRPC client (`src-tauri/src/services/grpc_client.rs`) turned out
to **embed all daemon services in-process** today — `NodeServiceImpl`,
`EmbeddingsServiceImpl`, `ImportServiceImpl`, etc. are spawned inside
the Tauri process on a loopback port. The Tauri app is not yet a thin
client over an external daemon socket. (Michael's open PR #1187 in
core bundles `nodespaced` as a launchd sidecar but does not refactor
the in-process embedding — so this gap remains.)

That broke my original #44 assumption ("point Tauri at `nodespaced-pro`
via `NODESPACED_ADDR`, CRUD just works"). It does not just work,
because nothing in Core's Tauri reads `NODESPACED_ADDR`.

## Paths considered

### Path B — Pro Tauri shell in `nodespace-sync` *(rejected)*

Build a sibling Tauri crate in `nodespace-sync/pro-app-v2/` (basically
revive the May 18 archived `pro-app` shape). The shell embeds the
same gRPC services Core's `desktop-app` embeds and adds
`CloudSyncServiceImpl`. Reuses Core's Svelte frontend by vendoring a
build of it.

**Why considered:** Fastest path to "real outliner in front of working
sync." No upstream Core changes. Mirrors what `pro-app` already did,
just with a real UI instead of the chat-style placeholder.

**Why rejected:**
- Throws away ~300 LOC of Pro Tauri shell + the entire vendored
  frontend bundle once Core's Tauri refactors to thin-client mode.
- Carries a frozen copy of Core's frontend in a private repo —
  drift-prone, "what is this folder for?" archaeology in six months.
- Doesn't move the long-term architecture forward at all.

### Path A-full — refactor Core's `desktop-app` to thin-client *(rejected for now)*

Rip out the in-process service spawning in Core's `grpc_client.rs`;
make Tauri exclusively dial an external `nodespaced` (or
`nodespaced-pro`) over UDS or TCP. This is the eventual ADR-031
end-state.

**Why considered:** Correct architecture; aligns with where Michael
is taking the codebase.

**Why rejected for now:**
- 4–5 days of work. Touches embedded-server lifecycle, error
  handling on daemon-down, possibly the database open path.
- Likely to conflict with whatever Michael ships next on the
  daemon-cutover series (#1175–#1185). Not our domain to do
  unilaterally.
- Thursday demo deadline doesn't allow it.

### Path A-lite — env-var-gated external-daemon mode in Core *(CHOSEN)*

Smallest possible patch to Core's `grpc_client.rs`: when
`NODESPACED_ADDR` is set in the environment, dial out to that gRPC
endpoint instead of spawning the in-process server. When unset, keep
embedding exactly as today.

Plus the Pro UI bits (capability probe + sync-status pill + sign-in
button) directly in Core's `desktop-app`. Plus a small Tauri-side
client wrapper for `CloudSyncServiceClient` that the Svelte frontend
calls via Tauri commands.

**Why chosen:**
- Smallest delta from where Core is today (~50 LOC additive in
  `grpc_client.rs`, no behaviour change when env unset).
- Pro UI bits go where they ultimately belong (in Core), not in a
  throwaway shell.
- The env-var switch is the first incremental step toward the
  Path A-full thin-client end-state — it plausibly *helps* Michael's
  eventual refactor rather than colliding with it.
- Two-Tauri-window demo works by setting `NODESPACED_ADDR=[::1]:50071`
  on Alice's window and `:50072` on Bob's; everything else falls out
  of work already done in #40.

**What we still throw away when Path A-full eventually lands:**
- The ~50 LOC env-var-dispatch shim in `grpc_client.rs` (merges
  into the full refactor; the Endpoint dial logic stays).
- That's it — Pro UI, proto, sync-status pill, sign-in button, the
  `nodespaced-pro` daemon, and the bring-up script all carry over
  unchanged.

## Chosen path — execution plan (Path A-lite)

Two repos, three branches:

| Repo | Branch | What |
|---|---|---|
| `mstomar125/nodespace-core` (fork) | `feature/pro-tauri-client-support` | Core-side patch: env-var switch + Pro UI |
| `NodeSpaceAI/nodespace-sync` | `feature/issue-44-pro-tauri-client` | Bring-up script + runbook; doc edits |
| `NodeSpaceAI/nodespace-docs` | `docs/realign-path-a` (PR #42) | Proto-sharing doc already pushed |

### Chunk 1 — env-var-gated external-daemon mode in Core's `grpc_client.rs`

**Files:** `packages/desktop-app/src-tauri/src/services/grpc_client.rs`,
maybe `packages/desktop-app/src-tauri/src/lib.rs`.

**Change shape (pseudocode):**

```rust
pub struct GrpcClient { /* unchanged */ }

impl GrpcClient {
    pub async fn start(/* existing args */) -> Result<Self> {
        let channel = match std::env::var("NODESPACED_ADDR").ok() {
            Some(addr) => connect_external(&addr).await?,
            None => spawn_in_process_and_connect(/* existing args */).await?,
        };
        Self::build_clients(channel)
    }
}
```

Both paths produce a `tonic::transport::Channel`; downstream client
construction is identical. When `NODESPACED_ADDR` is unset, behaviour
is byte-for-byte what it is today.

**Acceptance:** `cargo check -p nodespace-app` clean; manual smoke
with the env var set against a running `nodespaced-pro` returns CRUD
results.

### Chunk 2 — Pro proto vendoring + capability probe

**Files:**
- `packages/desktop-app/src-tauri/proto/nodespace_pro.proto` —
  vendored copy from `nodespace-sync/nodespaced-pro/proto/`.
- `packages/desktop-app/src-tauri/build.rs` — tonic-build for the
  Pro proto with the sibling-path-first fallback documented in the
  docs PR.
- `packages/desktop-app/src-tauri/src/services/pro_client.rs` —
  new module wrapping `CloudSyncServiceClient`.
- `packages/desktop-app/src-tauri/src/lib.rs` — startup hook that
  fires one `WatchSyncStatus` probe; result stashed in Tauri state,
  event emitted to the frontend.

**Acceptance:** With env unset (community mode), no probe is made.
With env set + daemon is community-tier (no Pro proto), probe gets
`Status::Unimplemented`. With env set + daemon is Pro, probe receives
a status event and emits `pro:tier-detected = true`.

### Chunk 3 — Sync-status pill (Svelte)

**Files:** `packages/desktop-app/src/lib/stores/pro-sync.ts`,
`packages/desktop-app/src/lib/components/layout/app-shell.svelte`,
maybe a small `<SyncPill>` component.

**Behavior:** When `pro:tier-detected = true`, render a status pill
in the app header. Pill colour + label follows `SyncStatusEvent`
states streamed via a Tauri-side bridge over `WatchSyncStatus`:
`DISCONNECTED → AUTHENTICATING → CONNECTING → CONNECTED → ERROR`.

### Chunk 4 — Sign-in button + `InitiateOAuth` plumbing

**Files:** A small dialog/button in the existing settings or header
area; Tauri command `pro_initiate_oauth` that forwards to the
`CloudSyncServiceClient::initiate_o_auth` RPC.

**Behavior:** Click → browser opens against the cloud-worker → user
signs in → status pill flips to `CONNECTED`. No new daemon-side
work; reuses the already-wired `InitiateOAuth` handler from #40.

### Chunk 5 — Two-window bring-up script + runbook (in sync repo)

**Files:** `nodespace-sync/scripts/run-two-windows.sh`,
`nodespace-sync/docs/two-window-runbook.md`.

**Behavior:** Single command launches the full chain:

```
surreal start memory ...
sync-bootstrap ...
cloud-worker ...
nodespaced-pro --addr=[::1]:50071 --user-id alice --auto-signin &
nodespaced-pro --addr=[::1]:50072 --user-id bob --auto-signin &
# print exact incantations for two Tauri windows:
#   NODESPACED_ADDR='[::1]:50071' cargo run -p nodespace-app
#   NODESPACED_ADDR='[::1]:50072' cargo run -p nodespace-app
```

Tauri is launched by hand because we want two separate UI windows
the demo audience can see.

### Final — smoke + draft PR

Manual run of the script + two Tauri windows. Alice creates a node,
Bob sees it within ~1s, both pills are green, edit + delete round-
trip. Then open **draft PR** from fork's
`feature/pro-tauri-client-support` to upstream
`NodeSpaceAI/nodespace-core` for Michael's eventual review.
Don't request merge until post-demo per user's call.

## What's tracked elsewhere

- `nodespace-sync` issue **#44** (open, in progress, on the board) —
  Pro Tauri client wiring. This doc lives alongside it.
- `nodespace-core` issue **#1179** + PR **#1187** — adjacent
  upstream work (launchd-bundling `nodespaced`). Doesn't block us;
  doesn't unblock us either.
- `nodespace-docs` PR **#42** — has the proto-sharing decision (the
  vendor-with-sibling-path-fallback) documented in
  `architecture/daemon-cli-protocol.md` and cross-referenced in
  ADR-028. Already pushed.

## Open follow-ups (for after Thursday)

1. **File the Path A-full ticket on core** — once Michael is back and
   we have the demo to point at, propose a proper `grpc_client.rs`
   refactor that removes the embedded server entirely. Our env-var
   switch then becomes a special case of "always external."
2. **Decide on proto-sharing convention** — Michael's call between
   the path-dep-with-fallback (current decision) and a third
   `nodespace-protos` repo. Defer until a second shared proto file
   shows up.
3. **Decide on the Pro Tauri identity** — do we want the same
   binary, same icon, same window title as community? Per the docs
   PR's ADR-028 update, "feature visibility is frontend-driven" —
   so probably yes, same binary, the only difference is the env
   var set at launch. Worth confirming with the design side before
   the next Pro UI iteration.

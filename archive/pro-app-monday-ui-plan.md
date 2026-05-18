# Pro-App Real UI — Options A vs B

The Tauri demo currently uses a 100-line hand-written HTML harness in
`sync/pro-app/dist/index.html`. It proves the sync pipeline (push +
pull + echo gate + access-tag stamping + PKCE auth) works end-to-end
but does not look or feel like NodeSpace. This doc lays out the two
paths to ship the real outliner UI, with effort, risks, and a ticket
breakdown per repo.

## Current state (what's already in place)

- `nodespace-sync` — `feature/pro-app-monday` branch
  - `cloud-worker/` axum binary (OAuth PKCE, RFC 7636 S256)
  - `pro-app/src-tauri/` Tauri 2 shell
    - `lib.rs` — NodeService + SurrealStore per user, CloudSyncService bringup
    - `auth.rs` — PKCE client (verifier/challenge, localhost callback, /token exchange)
  - `pro-app/dist/index.html` — placeholder UI (the chat-style one)
- `nodespace-core` fork (`mstomar125/nodespace-core`) — v0.1.6, untouched
  - `packages/core` — Rust lib we already depend on via path dep
  - `packages/desktop-app` — the **real** Tauri app with the proper outliner (SvelteKit) — NOT used yet
  - `packages/design-system` — UI components — NOT used yet

## Option A — Embed core's frontend into our pro-app shell

Reuse `pro-app/src-tauri` as the binary; point its `frontendDist`
at a pre-built bundle of `core/packages/desktop-app`'s frontend.
Keep our Tauri commands but reconcile their names and signatures
with what the SvelteKit frontend expects.

### Effort: ~2 days

### What gets built / changed

1. Inventory the invokes the core frontend calls (grep
   `@tauri-apps/api/core` usages in `core/packages/desktop-app`).
2. Map them to existing `lib.rs` commands. Implement missing ones
   as thin wrappers around `NodeService`. The N most-used will be
   `list_nodes`, `create_node`, `update_node`, `delete_node`,
   plus relationship + property + maybe agent/embeddings invokes
   we may need to stub or no-op.
3. Build the SvelteKit frontend in core: `pnpm --filter desktop-app build`.
   Produces a static `build/` dir.
4. Change `pro-app/tauri.conf.json` → `frontendDist:
   "../../core/packages/desktop-app/build"` (or copy the build into
   `pro-app/dist/`).
5. Add a sync-status indicator + PKCE login affordance to core's UI
   (small Svelte patch — opt-in via a feature flag so the open-core
   build doesn't ship sync UI by default).
6. Two-window smoke against the real UI.

### Pros

- Demo-quality UI tomorrow.
- Sync pipeline stays in `nodespace-sync` (private repo) where it belongs.
- Minimal change to the open-source `nodespace-core` (one small
  optional sync-UI patch under a feature flag).
- Easy to rip out later when we move to Option B.

### Cons

- Two binaries diverge: `core/packages/desktop-app` (community
  edition, no sync) and our `pro-app` (Pro edition, with sync). The
  frontend is shared via build artifacts — drift risk if core
  ships UI changes faster than we re-bundle.
- We're shipping core's frontend in a private binary — needs to be
  rebuilt every time core's UI lands a change.
- Doesn't match the long-term daemon-client architecture (ADR-031).
- Some commands core's UI expects (agent, embeddings) won't be
  meaningful in Pro yet — stubs leak through.

### Tickets

#### `nodespace-sync` (private)
- **sync#NEW-A1** — Audit core desktop-app's Tauri invokes; map to pro-app's `lib.rs`
- **sync#NEW-A2** — Implement missing invokes (relationships, properties, anything else core's UI needs)
- **sync#NEW-A3** — Vendor core's SvelteKit build into `pro-app/dist/` (or path-dep)
- **sync#NEW-A4** — Sync-status pill + PKCE login button wiring (frontend side)
- **sync#NEW-A5** — Two-window smoke against real UI; document in runbook

#### `nodespace-core` (public fork — DO NOT push to upstream org)
- **core-fork#NEW-A1** — Add a feature-flagged `sync` UI surface (sync pill placeholder + login button) wired to host-provided invokes
- **core-fork#NEW-A2** — Build script convenience: `pnpm build:pro` that emits a bundle suitable for sync's `frontendDist`

#### `nodespace-docs` (separate repo, sibling)
- **docs#NEW-A1** — Update `architecture/cloud-sync.md` with the Option A "bundled frontend" deployment shape; mark as a tactical bridge until daemon-client lands
- **docs#NEW-A2** — Document the Pro-vs-community frontend split (feature flag + bundle process)

---

## Option B — Add sync as a service inside core's desktop-app (daemon-client target)

Move the sync wiring into `core/packages/desktop-app/src-tauri` so
it's part of `AppServices` alongside `NodeService`, `McpServerService`,
`EmbeddingProcessor`, etc. — exactly what ADR-031
(daemon-client-architecture) calls for. The community build of core
ships without sync; the Pro build flips a Cargo feature and links
`nodespace-sync`.

### Effort: ~5–7 days

### What gets built / changed

1. Define the integration surface: `nodespace-sync` exposes a
   `SyncService` struct that takes `AppServices`, a
   `broadcast::Sender<EventEnvelope>`, and a `CancellationToken`.
   This is the contract described in `CLAUDE.md`.
2. In core's desktop-app crate, add an optional Cargo feature
   `cloud-sync` that gates a path-dep to `nodespace-sync`.
3. In core's main `AppServices` builder, conditionally register the
   sync service when the feature is on.
4. Add Tauri commands in core (gated by the same feature) for
   sync-status + PKCE login. These can call `nodespace-sync`'s
   public API.
5. Replace the standalone `pro-app/` with a thin wrapper that just
   builds `desktop-app` with `--features cloud-sync`. Eventually
   `pro-app/` could be deleted; `cargo build -p
   nodespace-desktop-app --features cloud-sync` is "the Pro build."
6. The PKCE flow stays the same; cloud-worker is unchanged.
7. UI: same as Option A but native to core (no bundle vendoring).

### Pros

- Matches the production architecture (ADR-031, ADR-028).
- One binary, two builds (community vs Pro) — no frontend drift.
- Sync code stays in the private repo; only a feature-flagged
  optional dep lives in the public repo (acceptable for open-core).
- Sets up the daemon split — sync is just another service in
  `AppServices`, indistinguishable from MCP / Embeddings.

### Cons

- Touches the public `nodespace-core` codebase in non-trivial ways
  (Cargo feature, command registration, optional service wiring).
  Even though it's just a feature flag, it's a real PR.
- Requires care about what's exposed: the `nodespace-sync` crate
  reference itself must be conditional so the FSL public build
  doesn't pull a private dep.
- More design work upfront: agreeing the `SyncService` integration
  trait, the Pro feature gate, how the UI distinguishes Pro vs
  community.
- 5-7 days minimum to do safely; not a Saturday job.

### Tickets

#### `nodespace-sync` (private)
- **sync#NEW-B1** — Define `SyncService` public API: `new(AppServices, broadcast::Sender<EventEnvelope>, CancellationToken) -> Self`; `spawn() -> JoinHandle`; `subscribe_status() -> watch::Receiver<SyncStatus>`
- **sync#NEW-B2** — Public PKCE entry point (re-export of `auth::Pkce` with a stable signature)
- **sync#NEW-B3** — Delete `pro-app/` after core's desktop-app picks up the Pro build path
- **sync#NEW-B4** — Update `cloud-worker` config so the redirect-URI list is registered (production-style PKCE)

#### `nodespace-core` (public fork → eventually upstream)
- **core-fork#NEW-B1** — Add `cloud-sync` Cargo feature to `packages/desktop-app/src-tauri/Cargo.toml`
- **core-fork#NEW-B2** — Conditional `nodespace-sync` path-dep (or git-tag dep) gated on `cloud-sync`
- **core-fork#NEW-B3** — Register sync service in `AppServices` builder when feature is on
- **core-fork#NEW-B4** — Sync UI: status pill + login + collection picker (Svelte; gated by a runtime check on whether the service is registered)
- **core-fork#NEW-B5** — Bundle script: `cargo build --features cloud-sync` produces a "Pro" binary; document in core's README

#### `nodespace-docs`
- **docs#NEW-B1** — Update ADR-028 (open-core repo separation) to reflect the feature-flagged dep direction
- **docs#NEW-B2** — Update ADR-031 (daemon-client) to confirm sync is wired as an `AppServices` member
- **docs#NEW-B3** — New ADR: "Sync service integration surface" — the trait/struct contract from sync#NEW-B1

---

## Recommendation

- **For Monday's demo**: **Option A**. Two days of bundling work gets a
  demo with the real outliner UI on top of the proven sync pipeline.
- **Post-demo (next sprint)**: **Option B**. The current pro-app is a
  scaffold, not a long-term home; the real production target is
  feature-flagged sync inside core's desktop-app per ADR-031.
- Option A's work isn't wasted: the invoke audit (A1) maps directly
  into Option B's `SyncService` API design (B1). The frontend changes
  in A4 inform the UI surface in B4.

## Open questions

- Does Pro have its own brand (different window title, icon, theme),
  or is it visually identical to community + a sync pill? Affects
  how much UI work Option A needs.
- How are we gating Pro features at runtime — license check, server
  feature flag, environment variable? Decision needed before B5.
- Do we keep the `mstomar125/nodespace-core` fork long-term, or is
  the plan to PR these changes back to `NodeSpaceAI/nodespace-core`?
  If upstream, the feature-flag design needs review from the core
  team.

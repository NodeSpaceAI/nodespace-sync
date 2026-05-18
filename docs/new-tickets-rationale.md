# New tickets needed (rationale)

Context for tickets we may need to file beyond what's already on the board.
Filed by Mayank, May 18, after the Monday demo pivot and after reading
issue #41's architectural memo from Michael.

## State of play

Already open and aligned with ADR-031 (per #41's per-issue assessment):
- **#40** — Build `nodespaced-pro` daemon binary (primary post-demo work)
- **#14** — 5-phase reconnect — *minor update* — service registration moves to daemon startup
- **#16** — Core → Pro migration — *minor update* — migration trigger becomes `InitiateMigration` RPC
- **#18** — Domain event consumer — *minor update* — subscribe in daemon startup, not Tauri setup
- **#11** ✅ closed (PR #42) — PKCE primitives done; daemon rewiring is part of #40
- **#29** ✅ closed (PR #42) — Demo done in pre-ADR-031 shape; rewire is part of #40 or a new ticket below

## Proposed new tickets

### A. (`nodespace-sync`) — Rewire two-client demo harness for the daemon architecture

**Why:** #29 closed because the harness was implemented in the Tauri-wrapper
shape. The post-ADR-031 demo flow is two `nodespaced-pro` instances at
different `NODESPACED_ADDR` ports plus two Tauri UIs from `nodespace-core`
pointed at them. That's bigger than a "minor update" to #29 and the work
sits at a different layer than #40 (which is the binary itself, not the
demo orchestration).

**Scope (rough):**
- Bring-up script: two `nodespaced-pro` instances (`./data/a`, `./data/b`,
  `[::1]:50051`, `[::1]:50052`)
- Document how to point two `nodespace-core` Tauri builds at the two
  daemons (`NODESPACED_ADDR` env or runtime flag)
- Smoke: alice on UI-A creates a node, bob on UI-B sees it
- Replace `archive/pro-app-monday-runbook.md` with the new runbook

**Blocked by:**
- #40 (`nodespaced-pro` binary)
- `nodespace-core` #1113 (Tauri → gRPC proxies — merged) and #1114
  (WatchNodes streaming — open)

**Not blocked by:** existence of the `nodespace.pro.v1` proto or
PKCE-inside-daemon — those are #40.

### B. (`nodespace-core`) — Tauri capability probe for `SyncService` RPC + upgrade CTA

**Why:** #41 says "The Tauri frontend discovers sync capability by probing
for the SyncService RPC at startup — absence means community tier, shows
upgrade CTA." That's a small change in `core/packages/desktop-app` and it
needs to land *before* the Tauri UI can do anything Pro-shaped (status
pill, sign-in button, sync-status stream). Doesn't belong in sync — the
Tauri app is in core.

**Scope (rough):**
- On Tauri startup, after the daemon gRPC client connects, attempt a
  no-op call against `nodespace.pro.v1.SyncService`. `Unimplemented`
  status = community, anything else = Pro.
- Two surfaces: a top-bar sync-status pill (visible only when Pro is
  detected) and an upgrade CTA (visible only when community).

**Cross-repo coordination:** must be filed against
`NodeSpaceAI/nodespace-core`, not `nodespace-sync`.

**Blocked by:** the `nodespace.pro.v1` proto being published in some
discoverable form (probably part of #40's scope — `.proto` file checked
into `nodespace-sync` and consumed by core's build via a `tonic-build`
`extern_path` or shared `.proto` registry).

**My recommendation:** file this as a draft for Michael's review before
opening — there may be a preferred convention for how core consumes
Pro-only protos that I don't know.

### C. (`nodespace-docs`) — Document `nodespaced-pro` composition pattern + `nodespace.pro.v1` proto split

**Why:** ADR-031 settles the daemon model. ADR-028 (open-core repo
separation) covers the repo direction. Neither one explicitly documents
the `nodespaced-pro = nodespace-daemon + CloudSyncService` composition
pattern or the `nodespace.v1` vs `nodespace.pro.v1` proto-package
convention. Future agents working on Pro features will need to know
both.

**Scope (rough):**
- Short ADR or architecture note (probably an update to ADR-028 or a
  new "Pro daemon composition" doc)
- Sequence diagram: Tauri UI → daemon (gRPC) → optional `SyncService`
- Notes on what lives in OSS proto vs Pro proto

**Could merge with:** an "Open Pro design" doc if one exists; check with
Michael whether this belongs as a new ADR or an update to an existing
one.

**Not urgent:** can land after #40 lands so the doc reflects what was
actually built rather than the design intent.

## Tickets I considered and decided we DON'T need

- "Deprecate `pro-app/`" — handled by the archive move + PR #42; not
  worth a ticket on the project board.
- "Document `cloud-worker` as the OAuth server side" — `cloud-worker`
  is a local-only OAuth provider for the demo; the real production
  auth service is `nodespace-cloud` (separate private repo per
  `CLAUDE.md`). Calling out `cloud-worker`'s scope is a one-paragraph
  README update inside the crate, not a ticket.
- "Bump core dep to a post-daemon commit" — only needed when #40 actually
  starts. Folded into #40.

## Open questions for you (Mayank)

1. Should ticket **A** be a fresh issue or do you want to reopen #29
   and re-scope it? I prefer fresh — the original framing is now stale,
   reopening with a "now rewrite everything" comment is messy.
2. Should ticket **B** wait until you've discussed the proto-split
   convention with Michael, or do you want me to draft it and tag him
   for review?
3. Ticket **C** (docs) — open it now alongside #40 so it's not
   forgotten, or wait until #40 nears merge? My vote: open it now as
   "design intent" with the expectation that the body gets rewritten
   when #40 lands.

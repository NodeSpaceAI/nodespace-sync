# Two-window NodeSpace Pro demo on Supabase (M3 / #75)

Run two NodeSpace desktop windows, each driven by its own `nodespaced-pro` daemon,
syncing through **Supabase** (Realtime + PostgREST). An edit in one window appears
in the other and survives a disconnect/reconnect.

This replaces the old SurrealDB two-window flow (which used `surreal start memory`
+ `sync-bootstrap` + a local `cloud-worker:8787` — all removed in T19; the runbook
itself removed in #145). Infra is now the Supabase project `tenant_demo`. The demo path is
fully headless on auth: it mints an owner JWT directly via the admin API and never
touches the OAuth worker (that's only for the real in-app PKCE sign-in).

## Architecture

```
 Window A (NodeSpace.app)              Window B (NodeSpace.app)
   gRPC over UDS  │                       │  gRPC over UDS
   NODESPACED_SOCKET=/tmp/ns-demo-a.sock  NODESPACED_SOCKET=/tmp/ns-demo-b.sock
        │                                     │
 nodespaced-pro (demo-a)              nodespaced-pro (demo-b)
   push: PostgREST  ╲                   ╱  pull: Realtime
                     ╲                 ╱
                  Supabase (tenant_demo, collection c0000000-…)
```

Both daemons sign in as the **same Supabase user** (two devices) sharing the
collection. Auth is headless: the launch script mints a JWT via the admin
`generate_link → verify` flow and injects it with `NODESPACED_PRO_ACCESS_TOKEN`
(`--auto-signin` then skips the password grant — no browser PKCE for the demo).

## One-time build

```bash
# daemon
cd ~/nodespace/sync && cargo build -p nodespaced-pro --bin nodespaced-pro
# desktop app (.app bundle)
cd ~/nodespace/core/packages/desktop-app && bunx tauri build
```

The `.app` lands at `~/nodespace/core/target/release/bundle/macos/NodeSpace.app`
(workspace target dir; CFBundleExecutable is `nodespace-app`). `tauri build` may
report a `bundle_dmg.sh` failure at the very end — that's only the optional `.dmg`
step; the `.app` is already built and is all the demo needs.

## Run

```bash
cd ~/nodespace/sync && bash scripts/two-window-demo.sh
```

It mints the JWT, launches two daemons (UDS `/tmp/ns-demo-{a,b}.sock`, separate
local stores under `/tmp/ns-demo-{a,b}`), then two desktop windows each pointed at
its daemon via `NODESPACED_SOCKET`. Each window's sync pill should reach
**CONNECTED**.

## Demo script

1. In **Window A**, create/edit a node → within ~1s it appears in **Window B**
   (A → PostgREST push → Supabase → Realtime → B).
2. Edit the same node in **Window B** → it reflects in **A** (true LWW: the newer
   edit wins; #114).
3. **Reconnect:** suspend daemon B (`kill -STOP <demo-b pid>`), make several edits
   in A, then resume B (`kill -CONT`). B catches up via the reconnect-replay
   cursor (T9) — no lost edits.

## What's verified (and what isn't)

Plumbing proven autonomously (2026-06-08, against live `tenant_demo`):
- **Daemon ↔ Supabase ↔ daemon**: `scripts/two-daemon-smoke.sh` — a node created on
  daemon A round-trips to daemon B through Supabase. Prints `ALL OK`.
- **App ↔ daemon ↔ Supabase** (one window): launching the built `nodespace-app`
  with `NODESPACED_SOCKET` pointed at a Pro daemon, the app logs
  `Connected to nodespaced` → `WatchNodes stream open` → `Pro capability probe
  complete tier=Pro`, while the daemon logs `membership reconcile: gained=1`
  (shared collection) and `realtime: connected, joining channels`.

A two-window run is two of the above against two daemons sharing the collection, so
the end-to-end path is covered by composition. The **only** step that is not
machine-verifiable is the literal GUI confirmation — typing in window A's editor and
watching it render in window B — which needs a human at the screen. Run
`two-window-demo.sh` and do that final visual check live.

## Notes / gotchas
- Two desktop instances are launched from the **built** app's inner binary so each
  gets its own `NODESPACED_SOCKET` env. (Two `tauri dev` instances would collide on
  the vite port.)
- The daemon honors `NODESPACED_SOCKET` to choose its UDS bind path; the app honors
  the same var to choose which daemon to dial — set to the same socket per window.
- The app's macOS launchd auto-spawn (community `nodespaced`) is a harmless
  side-effect in this mode — the app's gRPC goes to the `nodespaced-pro` at
  `NODESPACED_SOCKET`.
- Logs: daemons `/tmp/ns-demo-{a,b}.log`, windows `/tmp/ns-window-{a,b}.log`.
- Known UI risk: #78 (date-page disappears) — avoid the date page in the demo until
  fixed. Symbolic-id nodes (date pages) don't yet sync (#119).

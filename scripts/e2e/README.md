# Local end-to-end rig (opt-in)

Proves the Sync sign-in and sync loop on one machine, with no cloud credentials. Nothing here runs in the
pre-push gate and nothing contacts Supabase, Cloudflare or Google. All keys are throwaway test values.

| Piece | Real or stand-in |
|---|---|
| Database | Real Postgres 16 (scratch cluster) loaded with the cloud repo's canonical `db/tenant-schema.sql` and `db/global/*.sql`, plus stubs for `auth.users`, `auth.identities`, `auth.uid()` |
| REST | Real PostgREST (`brew install postgrest`) |
| Auth, Realtime | **Stand-ins**: `fake-supabase.ts` (GoTrue-lite: authorize with an instant fake Google, `/token` for `pkce` and `refresh_token`, `/user`; a Phoenix-channels Realtime shim fed by Postgres NOTIFY, RLS applied per subscriber) |
| Worker | The real `cloud-worker/` (Rust/WASM) run by `wrangler dev --local` (local KV, R2, rate limits) |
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
scripts/e2e/run.sh scenario <sync-repo-dir> <path-to-nodespaced> [profile]
scripts/e2e/run.sh down
```

Until they are merged the rig needs three things the repository does not have yet: the daemon change that places new nodes in the
workspace's default open collection (a daemon built without it needs `E2E_SEED_COLLECTION=c0000000-0000-0000-0000-000000000001` and a local
patch that honours it), the removal/suspension change (PR for issue 555), and `patches/daemon-rig.patch` (a serde alias that
makes the daemon reject the Worker's `/token` reply; apply to the daemon tree locally, never commit). The Worker (cloud repo) needs
`patches/worker-redirect.patch` until its immutable-headers fix is merged (cloud#239); the daemon patch (sync repo) is for sync#584. Steps that depend on unmerged work report BLOCKED
with the owning issue, so a run on plain main still shows exactly which steps are missing.

## Known limits of the rig

- Auth, Realtime and the browser are stand-ins; Supabase-specific behaviour (rate limits, JWT rotation details, Realtime
  authorization and replication lag) is not covered.
- The daemon stores its refresh token in the OS keychain (service `nodespace.<tenant>`). In a sandbox without keychain access the write
  is skipped and the session is not persisted across a daemon restart (so restart/resume is not covered). On a machine where the
  write succeeds, remove the items afterwards: `security delete-generic-password -s nodespace.tenant_wsa`.
- Two devices are told apart by a `dev` claim in the anon key each daemon is started with, so one device can be cut off or
  delayed independently (`/__e2e/partition`, `/__e2e/delay`).

- One rig per machine: ports 55300-55305 and `$E2E` are fixed. `up` fetches `@grpc/grpc-js` from the npm registry once; wrangler telemetry is disabled.
- Step 5 only proves the confirmation gate for the nodes the database already holds at bind time; BLOCKED means a step timed out on a capability a named PR adds, so read the detail before trusting it.
- Profiles: `combo`/`final` (default) run everything; `574` is for a daemon predating the bind flow. `E2E_TENANT` and `DAEMON_RUST_LOG` override the workspace name and daemon log filter.

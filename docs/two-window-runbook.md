# Two-window NodeSpace Pro demo

Runs two Tauri windows (Alice + Bob) against two `nodespaced-pro`
daemons sharing one local SurrealDB cloud. Each user lives in their
own local SurrealKV; the cloud bridges them via `CloudSyncService`.

## What you'll see

- Two Tauri windows side-by-side with the real outliner UI.
- A **green sync pill** in the top-right of each, courtesy of the
  Pro capability probe finding `nodespace.pro.v1.CloudSyncService`
  on each daemon.
- Type a node in Alice's window → it appears in Bob's within ~1s.
- Edit in Bob → propagates back to Alice. Same for delete.

## Prereqs

- `nodespace-sync` and `nodespace-core` checked out as **siblings**
  (`~/nodespace/sync` and `~/nodespace/core` is the canonical
  layout).
- `bun install` already run in `nodespace-core` (one-time
  per fresh checkout).
- `surreal` CLI installed (`~/.surrealdb/surreal` on the demo
  machine — adjust `$PATH` if needed).
- macOS for browser PKCE callback. The PKCE sign-in flow assumes
  `open` is available to launch the system browser.

## One-command spin-up

From the **sync repo root**:

```bash
./scripts/run-two-daemons.sh
```

This brings up, in order:

1. `surreal start memory --bind 127.0.0.1:8001`
2. `sync-bootstrap` (idempotent — applies the cloud schema)
3. `cloud-worker` on `127.0.0.1:8787` (the OAuth PKCE broker)
4. `nodespaced-pro` for **alice** on `[::1]:50071`, with
   `--auto-signin` so the daemon's sync orchestrator boots already
   signed in (skips the PKCE flow for the demo)
5. `nodespaced-pro` for **bob** on `[::1]:50072`, same shape

Logs land in `/tmp/nodespace-demo/logs/`. PIDs in
`/tmp/nodespace-demo/*.pid`.

> **About `--auto-signin`:** This flag uses `dev-auth` (direct
> SurrealDB record-access signin) instead of PKCE. The PKCE pathway
> (`InitiateOAuth` → browser → cloud-worker → JWT) is wired and
> works, but interactively logging two users in via two browser
> windows during a demo is fiddly. For showcase purposes,
> `--auto-signin` is the right call. If you want to demo PKCE
> itself, drop the flag and click the **Sign in** pill in each
> window.

## Launch the two Tauri windows

Two `bun run dev:tauri` invocations fight over vite port 1420, so
the demo runs vite once and launches the two Tauri windows as plain
binaries pointing at the shared dev server.

**One-time (per fresh checkout): cold-build the no-default-features
binary** so the launches are instant:

```bash
cd ../core
cargo build --manifest-path packages/desktop-app/src-tauri/Cargo.toml \
    --bin nodespace-app --no-default-features
```

Allow ~20–30 minutes on first build on an M-series mac. Subsequent
builds are seconds.

**Terminal A — vite dev server (shared by both windows)**
```bash
cd ../core/packages/desktop-app
bunx vite dev --port 1420
```

**Terminal B — Alice's window**
```bash
cd ../core
NODESPACED_ADDR='[::1]:50071' NODESPACED_USER=alice \
    ./target/debug/nodespace-app
```

**Terminal C — Bob's window**
```bash
cd ../core
NODESPACED_ADDR='[::1]:50072' NODESPACED_USER=bob \
    ./target/debug/nodespace-app
```

The window titles will read `NodeSpace — alice` and `NodeSpace —
bob` so you can tell them apart.

The `NODESPACED_ADDR` env var tells the Tauri app to **skip its
in-process daemon** and dial the external `nodespaced-pro` instead.
That's the only switch — same Tauri binary, same Svelte frontend
that the community build uses, sync pill renders only when the Pro
capability probe succeeds. `NODESPACED_USER` is purely cosmetic (the
window title).

## Demo flow

1. Both windows boot. Pill turns green ("Synced") within ~3s.
2. In Alice's window, create a node: `hello from alice`.
3. Bob's window shows the node within ~1s.
4. Double-click the node in Bob, change to `edited by bob`, Enter.
5. Alice's window updates to match.
6. Either window: delete the node. Both windows clear it.

## Tear down

```bash
kill $(cat /tmp/nodespace-demo/*.pid 2>/dev/null)
rm -rf /tmp/nodespace-demo
```

Or just close the terminals — the daemons die with their parent
shells.

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| Pill never appears | NODESPACED_ADDR not set in the terminal that launched Tauri | Re-launch with `NODESPACED_ADDR='[::1]:50071' …`; check `lsof -i :50071` shows the daemon |
| Pill stays grey forever | Daemon's `--auto-signin` failed | Tail `/tmp/nodespace-demo/logs/nspro-alice.log` for the error |
| "External nodespaced connect failed" Tauri panic | Daemon not yet running when Tauri tried to dial | Run the script first, wait for "All services up", then launch Tauri |
| Two Tauri instances both run as same user | Both terminals share an env that hard-codes `NODESPACED_ADDR` | Set the env inline on the `bun run` invocation per terminal |
| Browser doesn't open on Sign-in click | macOS `open` failed | The daemon log will print the URL; paste it into a browser manually |

## What's not in this demo

- **Cross-machine sync.** Both daemons + the cloud + the worker run on
  the same machine. Pointing two real machines at a hosted
  SurrealDB Cloud + a hosted `cloud-worker` is the same code path,
  just different addresses.
- **Embeddings / semantic search.** `nodespaced-pro` doesn't ship the
  NLP engine; CRUD only. The embedded-mode community daemon does.
- **PKCE flow during the demo.** Wired but not used; see
  `--auto-signin` note above.

# Two-window NodeSpace Pro demo

Runs two Tauri windows (Alice + Bob) against two `nodespaced-pro`
daemons sharing one local SurrealDB cloud. Each user lives in their
own local SurrealKV; the cloud bridges them via `CloudSyncService`.
Each daemon binds a per-user Unix Domain Socket
(`/tmp/nodespace-demo/sockets/<user>.sock`); each Tauri window dials
one via the `NODESPACED_SOCKET` env var — the same env var the
production single-daemon path uses (ADR-033).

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
  layout — override with `CORE_ROOT=…` if yours differs).
- `bun install` already run in `nodespace-core` (one-time per
  fresh checkout). `bunx` must be on `$PATH`.
- `surreal` CLI installed.
- macOS for browser PKCE callback. The PKCE sign-in flow assumes
  `open` is available to launch the system browser.
- **`NODESPACE_SYNC_ROOT_PASS`** exported in your shell. The script
  fails fast if it's unset — there's no checked-in default so a
  demo password doesn't leak into a less-isolated context later.
  For local dev: `export NODESPACE_SYNC_ROOT_PASS=root`.

## One-command spin-up

From the **sync repo root**:

```bash
export NODESPACE_SYNC_ROOT_PASS=root         # one-time per shell
./scripts/run-two-daemons.sh                  # default: preserves prior state
RUN_CLEAN=1 ./scripts/run-two-daemons.sh      # wipe DBs + sockets first
```

The script preserves the previous run's SurrealKV state and socket
files by default, so a flaky propagation bug stays inspectable.
Pass `RUN_CLEAN=1` only when you want a known-empty slate.

The first run cold-builds `sync-bootstrap`, `cloud-worker`, and
`nodespaced-pro` from source — expect 5–10 minutes on a clean
cargo cache. Subsequent runs are seconds.

This brings up, in order:

1. `surreal start memory --bind 127.0.0.1:8001`
2. `sync-bootstrap` (idempotent — applies the cloud schema)
3. `cloud-worker` on `127.0.0.1:8787` (the OAuth PKCE broker)
4. `nodespaced-pro` for **alice** on
   `/tmp/nodespace-demo/sockets/alice.sock`, with `--auto-signin` so
   the daemon's sync orchestrator boots already signed in (skips
   the PKCE flow for the demo)
5. `nodespaced-pro` for **bob** on
   `/tmp/nodespace-demo/sockets/bob.sock`, same shape

Logs land in `/tmp/nodespace-demo/logs/`. PIDs in
`/tmp/nodespace-demo/*.pid`. Sockets in
`/tmp/nodespace-demo/sockets/`.

> **About `--auto-signin`:** This flag uses `dev-auth` (direct
> SurrealDB record-access signin) instead of PKCE. The PKCE pathway
> (`InitiateOAuth` → browser → cloud-worker → JWT) is wired and
> works, but interactively logging two users in via two browser
> windows during a demo is fiddly. For showcase purposes,
> `--auto-signin` is the right call. If you want to demo PKCE
> itself, drop the flag and click the **Sign in** pill in each
> window.

## Launch the two Tauri windows

Two parallel `bun run dev:tauri` invocations fight over vite's port
1420, so the demo runs one shared vite dev server and launches the
two Tauri windows as plain `nodespace-app` binaries pointing at it.
The script prints the exact commands when it finishes.

All `cd` commands below use `$CORE_ROOT` (default `../core`). Set
`CORE_ROOT` once in your shell if your sibling-repo layout differs:

```bash
export CORE_ROOT=~/work/nodespace-core   # only if not ../core
```

**One-time (per fresh checkout): cold-build the
no-default-features binary** so the launches are instant:

```bash
cd "$CORE_ROOT"
cargo build --manifest-path packages/desktop-app/src-tauri/Cargo.toml \
    --bin nodespace-app --no-default-features
```

Allow ~20–30 minutes on first build on an M-series mac. Subsequent
builds are seconds.

**Terminal A — vite dev server (shared by both windows)**
```bash
cd "$CORE_ROOT/packages/desktop-app"
bunx vite dev --port 1420
```

**Terminal B — Alice's window**
```bash
cd "$CORE_ROOT"
NODESPACED_SOCKET=/tmp/nodespace-demo/sockets/alice.sock \
    ./target/debug/nodespace-app
```

**Terminal C — Bob's window**
```bash
cd "$CORE_ROOT"
NODESPACED_SOCKET=/tmp/nodespace-demo/sockets/bob.sock \
    ./target/debug/nodespace-app
```

`NODESPACED_SOCKET` is the same env var the production
single-daemon path honors (ADR-033). Setting it per window is the
only difference between dev (two daemons, two windows) and
production (one daemon, one window).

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
shells. The script also removes stale socket files on next launch,
so a hard kill doesn't leave the bind path poisoned.

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| Pill never appears | `NODESPACED_SOCKET` not set in the terminal that launched Tauri | Re-launch with the env var inline; check `ls /tmp/nodespace-demo/sockets/` shows the path |
| Pill stays grey forever | Daemon's `--auto-signin` failed | Tail `/tmp/nodespace-demo/logs/nspro-alice.log` for the error |
| `bind unix socket … Address already in use` on daemon start | Stale socket from a previous run | `rm /tmp/nodespace-demo/sockets/<user>.sock` then re-run the script (or just rerun — the script wipes `$RUN_DIR/sockets` at startup) |
| Two Tauri instances both look like the same user | Both terminals share an env that hard-codes `NODESPACED_SOCKET` | Set the env inline on the binary launch per terminal |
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

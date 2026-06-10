# Two-device sync demo (real deployed infra)

Run NodeSpace Pro on **two physical machines** and watch notes sync between them
through Supabase, using the **real** sign-in path (the app's pill →
`https://pro.nodespace.ai` → Supabase Auth → JWT). This is the production path —
not the `--auto-signin` shortcut the same-machine
[`two-window-supabase-runbook.md`](./two-window-supabase-runbook.md) uses.

> The full path is live-verified: the `pro.nodespace.ai` PKCE round-trip
> (authorize → token → refresh) and two daemons syncing on a real-minted JWT both
> pass. This runbook is the literal two-machine demo on top of that.

## Prereqs (on EACH device)

1. **Repo** at the sibling layout (or set `NODESPACE_ROOT`):
   ```
   ~/nodespace/sync
   ~/nodespace/core
   ```
2. **`~/nodespace/.env`** containing at least:
   ```
   SUPABASE_ACCESS_TOKEN=<the project access token>
   SUPABASE_DB_PASSWORD=<…>     # not needed by this script, but the repo's other tools use it
   ```
   (`SUPABASE_ACCESS_TOKEN` is only used to read the *publishable* anon key. The
   `.env` is gitignored — copy it to the second machine securely.)
3. **Toolchain:** Rust (`cargo`), `bun`. macOS (the script launches `NodeSpace.app`).
4. **A Supabase account** to sign into. Use the **same** account on both devices —
   that's what makes them share the same notes. (To make a fresh account with a
   known password: `POST {SUPABASE_URL}/auth/v1/admin/users` with the service-role
   key, `{"email","password","email_confirm":true}`.)

## Steps

### On device A
```bash
cd ~/nodespace/sync
REBUILD_APP=1 bash scripts/device-sync.sh     # first run builds the app (slow, once)
```
- It builds the daemon (always) + the app (first run), starts the daemon, then
  opens the **NodeSpace** window.
- In the window, click the **sync pill / "Sign in"** → a browser opens to
  `https://pro.nodespace.ai/authorize` → enter your Supabase **email + password**.
- The pill should flip to **connected / Pro**.

### On device B
```bash
cd ~/nodespace/sync
REBUILD_APP=1 bash scripts/device-sync.sh
```
- Sign in with the **same** Supabase account.

### Verify sync
- Type a line in **device A**'s window. Within a second or two it appears in
  **device B**'s window (and vice-versa). Date pages, nesting, and ordering all
  carry over.

> Subsequent runs: drop `REBUILD_APP=1` (the app is already built) unless you
> pulled core/app changes — then rebuild once so the latest is baked in.

## Logs (for debugging a broken run later)

Every run writes a **durable, timestamped** dir per device:
```
~/nodespace/logs/device-sync/<device>/<YYYYmmdd-HHMMSS>/
  manifest.txt   # device, config, sync+core git commits, binary mtimes, RUST_LOG, pro.nodespace.ai /healthz
  daemon.log     # nodespaced-pro — sign-in, realtime connect, bind, sync, errors
  app.log        # the desktop app — gRPC connect, sign-in, WatchNodes stream
  run.log        # the script's own output
```
- `~/nodespace/logs/device-sync/<device>/latest` always points at the newest run.
- **Deeper traces:** `RUST_LOG=debug bash scripts/device-sync.sh`.
- **Collect/share** (run on the failing device):
  ```bash
  tar -czf device-logs.tgz -C ~/nodespace/logs/device-sync <device>/latest/
  ```
  Send `device-logs.tgz` from BOTH devices so the two sides can be correlated.

## Troubleshooting (what to grep in the logs)

| Symptom | Where to look | Likely cause |
|---|---|---|
| Pill won't connect / sign-in stalls | `app.log` (gRPC connect, sign-in), `daemon.log` `InitiateOAuth`/`Connected` | wrong account password; `pro.nodespace.ai` unreachable (check `manifest.txt → pro_healthz` should be 200) |
| Signed in but nothing syncs | `daemon.log` `realtime: connected, joining channels`; `membership reconcile gained=…` | not the same Supabase account on both; not the shared collection |
| `cross-device seed conflict` (ERROR) in `daemon.log` | expected on the **second** device | each install seeds its own PersonNode; only the first binds. Sync still works (rides the JWT). Not a failure. |
| `undecodable change … missing field` (rare) | `daemon.log` | a Realtime DELETE hiccup; skipped + reconciled by the sweep. Harmless. |
| Stale data / empty after reset | `manifest.txt` (db paths) | the script wipes per-device local state each run; cloud is the source of truth |

> The daemon talks to the **deployed** `pro.nodespace.ai` (release app default) —
> no local Worker is started. If you ever need the *local* worker path (debug
> builds → `127.0.0.1:8787`), that's a separate dev setup, not this runbook.

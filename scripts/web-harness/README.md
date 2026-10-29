# Web mode: the real Sync UI in your own browser

For when the machine that runs the daemon has no graphical session you can use (you reach it over SSH or a
tailnet). The real Sync components (the same ones as `scripts/ui-browser`, mounted with core's UI) run in YOUR
browser; a small bridge on the machine turns the page's calls into the daemon's gRPC calls, and your browser
does the sign-in itself.

```
your browser ──ssh -L──> bridge (127.0.0.1:47300) ──gRPC over the daemon socket──> nodespaced (debug build)
your browser ──ssh -L──> daemon's sign-in listener (127.0.0.1:47301, /cb)   <── the Worker redirects here
```

Debug builds only. A release daemon never reads the sign-in port variable, and nothing here is part of the app.

## The pieces

- **`NODESPACED_SYNC_LOOPBACK_PORT`** (debug daemon only, `nodespaced-sync/src/auth/pkce.rs`): the sign-in
  listener binds this fixed port on 127.0.0.1 instead of an ephemeral one, so your browser's redirect to
  `http://127.0.0.1:<port>/cb` can travel through `ssh -L`. A port from 1024 up; a port that is taken fails the
  sign-in with "the sign-in port N on 127.0.0.1 is already in use". The Worker's redirect check
  (`http://127.0.0.1:<port>/cb`) is unchanged. `scripts/loopback-port-guard.test.ts` holds it to debug builds.
- **`bridge.ts` + `commands.ts`**: `POST /invoke/<command>` (JSON arguments in, the plugin command's JSON result
  out; a command the plugin would reject answers 422 with the message as a JSON string, or `{ message, marker? }` for the collection admin commands), `GET /events`
  (Server-Sent Events: `sync:status`, `sync:conflict`, and `web:open`, the sign-in URL for your browser) and the
  static page. Every command in `app/plugin/build.rs` is served; `commands-agree.test.ts` fails if the plugin and
  the bridge differ in commands or argument names. `uninstall_sync` never runs the uninstaller (it answers a
  "not available in web mode" report).
- **`start-daemon.sh`**: starts a debug `nodespaced` in the foreground with a scratch home, a scratch socket, the
  fixed sign-in port and an `open` shim, so no browser ever opens on the machine's own screen.
- **`run.ts`** (`bun run web-harness`): builds the page, starts the bridge, prints the URL, the `ssh -L`
  commands and the daemon command.
- The page is `scripts/ui-browser/main.ts` with a switchable bridge: `http-bridge.ts` (default in web mode) or
  the mock (`?bridge=mock`). The browser simulation (`bun run test:ui-browser`) is built without the switch.

## Run it

Build the daemon once (debug build, heavy: queue behind other builds with your slot wrapper; from a fresh worktree):

```bash
git worktree add ../sync-worktrees/web-harness origin/main   # or any checkout of main
cd ../sync-worktrees/web-harness
bun install
cargo build -p nodespaced-sync            # target/debug/nodespaced
```

The page is built with core's toolchain: the pinned core checkout at `.core` (or `NODESPACE_CORE_DIR=<path>`)
with `bun install --ignore-scripts` run in it (see "The desktop app" in the repo README).

```bash
bun run web-harness            # prints the URL (with the token), the ssh -L commands and the daemon command
```

Then, on the machine, in another terminal, the daemon (the three values are the environment's; the anon key is public).
Either as variables, or from a file with the output of the cloud repo's `daemon-env`:

```bash
NODESPACED_SYNC_HOST=... NODESPACED_SYNC_SUPABASE_URL=... NODESPACED_SYNC_ANON_KEY=... bash scripts/web-harness/start-daemon.sh
WEB_HARNESS_ENV_FILE=/path/to/daemon-env.txt bash scripts/web-harness/start-daemon.sh
```

On your computer: the `ssh -L` command that was printed (page port + sign-in port), then the URL in your browser.
Click Sign in on the page: a blue bar offers "Open the sign-in page" (that link is the Worker's sign-in, opened in
your browser); after the provider step your browser lands on `http://127.0.0.1:47301/cb` (the tunnel to the daemon)
and the page follows the daemon's status (first-sync confirmation, People, ...).

Options: `--port` (page, default 47300), `--signin-port` (default 47301, must match `WEB_HARNESS_SIGNIN_PORT` for
the daemon), `--host <ip>` (listen on one address, for example the tailnet address; a wildcard address is
refused), `--allow-host <name[:port]>` (another Host name to accept, for example a MagicDNS name, or the local
port when you forward to a different one), `--state-dir`, `--core`.

## Security

The bridge can drive a signed-in daemon, and the machine may have other accounts on it:

- Listens on 127.0.0.1 unless `--host` names an address; never a wildcard address.
- A random 256-bit token (printed at start, in the URL fragment, so it is not sent to a server and not logged) is
  required in an `Authorization: Bearer` header on `/invoke` and `/events`; compared in constant time; 30 wrong
  tokens in a minute are answered with 429 (the right token is never throttled). The static page needs no token and holds no secret.
- Host header allow-list (127.0.0.1, localhost, [::1] with the bridge port, plus `--host` / `--allow-host`): a DNS-rebound
  page has another Host and is refused. An `Origin` header must be one of the same hosts; `Sec-Fetch-Site` must be
  same-origin or none; POSTs must be `application/json`; no CORS headers and no preflight are ever answered.
- Bodies are capped (64 KB), at most 8 event streams, arguments are checked by name and type, only the listed
  commands exist (no pass-through to the daemon).
- The sign-in URL comes from a file in the state directory (mode 0700) that must be a regular file owned by you,
  and only http(s) URLs are shown.
- The token is in the terminal that ran `bun run web-harness` and in your browser tab's session storage: close
  the tab and stop the bridge when you are done.

- Not isolated: the daemon stores the refresh token of a signed-in session in the macOS login keychain of the
  account that runs it (service `nodespace.<workspace schema>`), not under the scratch home. Use Sign out in the page
  when you are done (it removes it).
- `start-daemon.sh` accepts only a binary whose real path contains `/debug/` (and not `/release/` or inside a `.app`):
  a release daemon would ignore the scratch socket and home.
- The right token always passes; the failure throttle (30 wrong tokens a minute get 429) only slows guessing.

## Tests

- `bun test scripts/web-harness scripts/loopback-port-guard.test.ts`: the bridge against a fake daemon (access
  control, every command's mapping, the event relay), the plugin/bridge drift guard, the debug-only guard.
- `bun run test:web-harness`: the real page in headless Chromium, over the bridge, over a real debug daemon
  started by `start-daemon.sh`, against the e2e rig (`scripts/e2e/README.md`): sign-in through the fixed port
  with the rig's fake Google, first-sync confirmation, add person, a refusal, and a taken sign-in port.
  Needs the rig up (`CLOUD_REPO=<cloud checkout> scripts/e2e/run.sh up`), `. scripts/e2e/env.sh`,
  `CLOUD_REPO`, a built `target/debug/nodespaced` (or `WEB_HARNESS_DAEMON`), the core checkout and a Chromium
  (`PLAYWRIGHT_BROWSERS_PATH`). Screenshots go to `$UI_BROWSER_DIR` (a scratch directory).

## Limits

- It is not the Tauri app: window chrome, the Tauri shell, osascript (uninstall) and native notifications are not
  exercised. `current_status` and the plugin's error strings for transport failures are matched by hand
  (`commands.ts`), not generated from the plugin.
- One daemon, one bridge. Do not leave it running: nothing but the token stands between a local user and your
  signed-in daemon.

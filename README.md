# NodeSpace Sync

NodeSpace Sync is the add-on for [NodeSpace](https://github.com/NodeSpaceAI/nodespace-core) that keeps a
workspace in step across a person's devices and with their team. NodeSpace itself is local-first: your
notes live in a database on your own machine. Sync runs inside the `nodespaced` daemon and copies changes
between that local database and a **Supabase** project (Postgres, Realtime and PostgREST), with a cloud
**Worker** (Cloudflare) handling sign-in and the workspace's membership. It covers browser sign-in
(OAuth PKCE), pushing local edits to the cloud, pulling cloud edits into the local database, stopping
changes from echoing back, resolving conflicting edits (optimistic concurrency, later write wins), and
removing the local copy when a person loses access to a workspace.

This repository holds that sync layer, the Sync desktop app and the installer tooling. It builds on
`nodespace-core` through a pinned git revision.

## Who it is for

People who use NodeSpace on more than one device, or share a workspace with a team. To join a workspace you
are added by its owner or an admin, by email address; you then sign in through your browser.

## Get the app

Download the installer from **[sync.nodespace.ai](https://sync.nodespace.ai)**. Releases are published in
[NodeSpaceAI/nodespace-sync-releases](https://github.com/NodeSpaceAI/nodespace-sync-releases). The
installer is a macOS package for **Apple Silicon Macs only** (there is no Intel build), signed and
notarized by Apple; the download page shows its SHA-256 so you can compare it
(`shasum -a 256 NodeSpace-Sync.pkg`).

## Build and test

You need a Rust toolchain and [Bun](https://bun.sh).

```bash
bun install    # wires the pre-push test gate into this clone (once per clone)
cargo build -p nodespaced-sync --bin nodespaced
export NODESPACE_FORCE_CPU=1   # daemon tests load the embedding model on the CPU only
cargo test --workspace
cargo clippy --workspace -- -D warnings
cargo fmt -- --check
bun test       # the TypeScript tooling tests under scripts/
```

`NODESPACE_FORCE_CPU=1` keeps the embedding model off the GPU; the pre-push gate sets it for every command
it runs. The app crate (`app/`) needs core's built frontend in `.core/` to compile (see the next section);
without it the gate leaves that crate out and says so. The pre-push gate (`.githooks/pre-push`, installed by
`bun install`) runs the frontend import check, the standalone per-package builds, `cargo test --workspace`
and `cargo clippy --workspace` with warnings denied.

## Repository layout

- `src/` - the sync library crate (`nodespace-sync`): auth, push, pull, conflict handling, membership.
- `nodespaced-sync/` - the `nodespaced` daemon binary (crate `nodespaced-sync`).
- `app/` - the Sync desktop app; `app/plugin/` is its Tauri plugin and `app/frontend/` its Svelte interface.
- `update/` - the update helper crate.
- `scripts/` - build, installer, release, test-gate and end-to-end rig scripts, with their tests.
- `tests/`, `examples/` - integration tests and runnable examples.
- `canary/` - configuration for the nightly check against the next core revision.
- `reference/` - a verbatim copy of core's former sync code, kept for comparison; it is not built.

## Reporting a problem

Open an issue in the [GitHub Issues](https://github.com/NodeSpaceAI/nodespace-sync/issues) of this
repository. To report a security vulnerability, follow [`SECURITY.md`](SECURITY.md) instead. To propose a
change, read [`CONTRIBUTING.md`](CONTRIBUTING.md).

## The desktop app

`app/` is the NodeSpace Sync desktop app, assembled from core's extension points
("Core exposes generic extension points for the Sync app" and the "Extension points" guide, both in the
NodeSpace workspace). The Rust app crate
(`app/`) and the Sync Tauri plugin (`app/plugin/`, crate `tauri-plugin-nodespace-sync`) depend on
core's `nodespace-app-lib` and `nodespace-app-build` at the pinned core revision. Core's frontend is
built from a pinned core checkout at `.core/` with the Sync frontend (`app/frontend/`) injected through
`NODESPACE_EXTENSIONS`. The bundle's one daemon is this repo's `nodespaced`, supplied at core's
`binaries/nodespaced` sidecar path; core's CLI and skill installer are fetched from core's release.

```bash
git clone https://github.com/NodeSpaceAI/nodespace-core.git .core
git -C .core -c core.hooksPath=/dev/null checkout "$(grep -m1 -o 'rev = "[0-9a-f]*"' Cargo.toml | cut -d'"' -f2)"
CORE_RELEASE=v0.3.4 bun run build:app   # unsigned debug .app under target/debug/bundle/macos/
```

`bun run build:app` only compiles and bundles; it never launches the app or the daemon. The CLI and
skill installer come from the release named by `CORE_RELEASE` while the pin is not at a release tag
(local builds only). `app/tauri.conf.json` and `app/Info.sync.plist` are generated (core's config plus
`app/tauri.overlay.json`): `bun run gen:tauri-conf` after a core bump. The nightly canary
(`bun run canary`, see `CLAUDE.md`) runs these checks against the next core revision.

## Releasing the installer

The release workflow (`.github/workflows/release.yml`, manual dispatch; its header lists the variables
and secrets) builds, signs and notarizes the installer, publishes it to the public releases repository
and tags the built commit. Check the release on the rig before dispatching it: publishing is the
decision to offer it, and nothing asks again. The workflow's last job (`update-workers`, "Offer the release in the update banner") puts the release in
the app's update banner and on the download page with no manual step and no approval. It has three steps:
check the published release (published, the repository's latest, not a test build, and its package hashes
to the build's SHA-256), then set `SYNC_LATEST_VERSION` and `SYNC_LATEST_SHA256` on the dev Worker, then on
the production Worker (`sync.nodespace.ai`), adding the two variables when a Worker has none yet. The
Cloudflare tokens are repository secrets; the logs show them as `***`.

Only those two Worker variables change: the code is not uploaded and every other binding is inherited.
A change is refused unless one version serves all of a Worker's traffic and it is the latest. Afterwards
the bindings are read again and must have the same names and types; one new version must serve,
`/healthz` must answer, and `/sync/latest-version` and the page must show the new version. Any failure
after the change prints the version that served before and the `wrangler rollback` command for it. A
Worker already on the release, or on a newer one, is left alone, so the job can be re-run on its own.

A run with `skip_notarization` is a test build: the job is skipped and both Workers stay as they are.
If the job fails, the published release stays; fix the cause and re-run the job alone.

The same script is the fallback when the job cannot run (for example the tokens are unavailable). Run it
by hand in this order. `verify-release` first (read-only, no token); then `set`, which is a dry run that
prints what the Worker answers now and what would change, and applies the change only with `--execute`.
Do the dev Worker before the production one:

```bash
bun scripts/set-worker-latest-version.ts verify-release --repo <owner/name> --version <x.y.z> \
  --sha256 <the release's NodeSpace-Sync.pkg.sha256>
CLOUDFLARE_API_TOKEN=... bun scripts/set-worker-latest-version.ts set --account-id <id> --script cloud-worker \
  --origin https://sync.nodespace.ai --version <x.y.z> --sha256 <the release's NodeSpace-Sync.pkg.sha256>
# add --execute to apply
```

## Browser simulation of the Sync UI

`bun run test:ui-browser` renders the real Sync Svelte components (`app/frontend`) in headless Chromium and
walks the user journeys with screenshots: signed out, sign-in, bound workspace and role, the first-sync
confirmation (shown while a bound database has not confirmed; a database created by the sign-in skips it), People (add, remove, role change, refusals), conflict toast, suspended, removed, uninstall.
It asserts visible text, disabled states and that a destructive action does nothing before its
confirmation.

It does not start the app, the daemon or Tauri. The components are mounted in a minimal harness page
(`scripts/ui-browser/`) from the extension's own default export, with core's real UI primitives
(`@nodespace/extension-api/ui`) and core's Tailwind theme, over a mocked Tauri bridge
(`tauri-mock.ts`) that holds a small fake daemon. The mock refuses any command the plugin does not
register (the list is read from `app/plugin/build.rs`, the event names from `commands.rs`, the daemon
states from the proto), and a test requires a default handler for every registered command and for
nothing else, so command, event and state names cannot drift from the plugin (argument and reply shapes are checked only against the frontend's own types and the shared fixture). `list_workspaces` replies with the shared fixture in
`app/frontend/fixtures/`. The journeys next to core's first-launch wizard use the page variant `?shell`
(`scripts/ui-browser/wizard-shell.svelte`): core's real `ThemeProvider` and `OnboardingWizard` at the pin with the
Sync modal chrome in the shell's modal slot, as `app-shell.svelte` renders them, and core's onboarding commands
answered as on a fresh install (`control.host` in the mock). Core's whole app is in the next section.

Needs the pinned core checkout at `.core` (see "The desktop app"; or `NODESPACE_CORE_DIR=<path>`) with
`bun install --ignore-scripts` run in it. Core's `playwright` is used; install its Chromium into a scratch
cache, not your real one:

```bash
export PLAYWRIGHT_BROWSERS_PATH="${TMPDIR:-/tmp}/nodespace-sync-ui-browser/pw-browsers"   # also the default when unset
(cd .core && node node_modules/playwright/cli.js install chromium)
bun run test:ui-browser
```

Screenshots go to `$UI_BROWSER_SCREENS` (default `<tmpdir>/nodespace-sync-ui-browser/screens`, with an
`index.md`), never into the repo. It is not part of `bun test` (the file is not named `*.test.ts`).

To use the same components against a real daemon from your own browser (SSH-only machine), see
[`scripts/web-harness/README.md`](scripts/web-harness/README.md) (`bun run web-harness`).

## The Sync UI in core's real app shell

`bun run test:ui-app` builds core's desktop frontend at the pinned checkout with the Sync extension injected,
exactly as the app ships it (core's `bun run build` with `NODESPACE_EXTENSIONS`), and drives it in headless
Chromium: core's real shell, sidebar, Settings and Labs pages and first-launch wizard, with the Sync chrome and
settings sections in their real slots (production build, the core checkout at the pin). The Rust side is stood in by
`scripts/ui-app/tauri-shim.ts`, injected before the page loads:

- Tauri's own IPC mock (`@tauri-apps/api/mocks`, with its event plugin) carries `invoke` and the events;
- the Sync plugin's commands go to the browser simulation's fake daemon (`scripts/ui-browser/tauri-mock.ts`,
  the same presets and controls, `window.__mock`);
- core's own commands are answered by `scripts/ui-app/core-commands.ts` as on a fresh install (onboarding not
  done, a blank local person, the PATH "already configured", one empty database, the daemon healthy). A command it does not model
  answers null and is listed by `window.__uiApp.unanswered()`; every journey fails on one, and on any page error.

The journeys cover a fresh install (the wizard first, "Who are you?" then the PATH, the daemon's link and
signed-out report seconds later; Next, Skip, the close button and Escape on the wizard; the sign-in prompt after it; Sign in in Settings, Sync and in Labs), a
daemon that never answers, the sign-in, the first-sync confirmation, People, the conflict toast and the suspended
and removed notices. Screenshots go to `$UI_APP_SCREENS` (default `<tmpdir>/nodespace-sync-ui-app/screens`, with an
`index.md`). It needs what `test:ui-browser` needs.

`bun run test:ui-app:rig` runs the same app against a real daemon and the local end-to-end rig
(`scripts/e2e/README.md`): the plugin's commands go through the web harness bridge to a debug `nodespaced`, and the
sign-in goes through the cloud Worker's pages and the rig's identity provider in a second tab. It covers a fresh
install signed in for real (to the first-sync confirmation and a connected card with email, workspace and role),
People against the database, a second device for a member, a conflict that reaches the owner's screen as a toast,
the member's removed notice, and the operator suspending the workspace. The journeys run in order and provision
`tenant_uiapp` afresh. Run it with the rig's environment; for a second rig beside one that is already up, export
its variables first so that every command below talks to the same rig:

```bash
# export E2E_PORT_BASE=55400 CLOUD_REPO=<a cloud worktree of its own>   # only for a second rig
scripts/e2e/run.sh up
cargo build -p nodespaced-sync             # heavy: through your machine slot wrapper
bash -c '. scripts/e2e/env.sh && UI_APP_DAEMON=$PWD/target/debug/nodespaced bun run test:ui-app:rig'
scripts/e2e/run.sh down                    # when done
```

Screenshots go to `$UI_APP_SCREENS` (default `$E2E/ui-app-screens`). Both suites build into the core checkout
(`packages/desktop-app/build`), which must be at the pin: do not run them at the same time on one checkout. In the
rig suite the Sync plugin is the web harness bridge, linked to the daemon from the start, so the plugin's behaviour
before core connects it is covered by `test:ui-app` and the plugin's own tests, not here.

## Dev/test session shortcut

`NODESPACED_SYNC_ACCESS_TOKEN` starts a debug daemon's session from a pre-acquired access token
(with `--auto-signin`), for the headless rig scripts that cannot open a browser. It is compiled
only into debug builds: a release daemon has no such variable, flag or field. Even in a debug build
the daemon refuses to start while the variable is set and `NODESPACED_SYNC_SUPABASE_URL` names the
production project ref or `NODESPACED_SYNC_HOST` is `sync.nodespace.ai`. The rig scripts that mint
and inject the token (`scripts/two-daemon-smoke.sh`, `two-window-demo.sh`, `structural-sync-check.sh`,
`conflict-*-check.sh`) take a non-production project from `NS_SUPABASE_REF`; there is no default and
the production ref is refused (`scripts/lib/dev-ref.sh`). `scripts/device-sync.sh` is different on
purpose: it builds and launches the Sync app (`nodespace-sync-app`, via `scripts/build-sync-app.sh`), signs in through
the browser like a user (no token) and targets the production project;
do not copy its defaults into a script that injects the token.

## Documentation

This repo carries this `README.md`, `SECURITY.md`, `CONTRIBUTING.md` and `CLAUDE.md`. All architecture, decisions, and
runbooks live in the NodeSpace workspace; find a document by title with `nodespace node query --title-contains "<title>"` (`nodespace search` is semantic and needs an embedding model):

- Agent guide: [`CLAUDE.md`](CLAUDE.md)
- Cloud-sync design: "Cloud sync"
- Auth / identity model: "Sync identity model"
- Demo runbooks (two-device, two-window, membership UI): "Testing Sync on Two Devices and in Two Windows"
</content>

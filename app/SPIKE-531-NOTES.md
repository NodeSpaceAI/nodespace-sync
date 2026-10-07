# Spike #531: minimal NodeSpace Sync app from core v0.3.4

Throwaway branch `spike/531-sync-app-assembly`. Not for merge. Findings are in the comment on
nodespace-sync#531; this file is how to reproduce the build.

## What is here

| Path | What |
|---|---|
| `app/` | App crate `nodespace-sync-app`: `main.rs` calls core's `run` with `AppExtensions` (daemon profile `nodespaced-sync`, update source, the Sync plugin); `build.rs`; `capabilities/sync-window.json`; `tauri.overlay.json`; generated and committed `tauri.conf.json`; `Info.sync.plist` |
| `app/plugin/` | Crate `tauri-plugin-nodespace-sync`: one command `ping`, permission set `default` (needs `links = ...` so the app's `tauri_build` finds its permission files) |
| `app/frontend/` | The Sync frontend extension: one settings section; its vitest test; a svelte-check tsconfig example |
| `scripts/gen-sync-tauri-conf.ts` | Core's `tauri.conf.json` at the pinned checkout plus `app/tauri.overlay.json`; refuses a checkout whose HEAD is not the one rev every core pin names |
| `scripts/build-sync-app.sh` | The whole assembly, compile and bundle only |
| `scripts/check-core-lock-alignment.ts` | tauri family and tonic of this `Cargo.lock` equal core's `Cargo.lock` at the pin |
| `scripts/check-sync-frontend-imports.ts` | The Sync frontend imports only the extension API, `@tauri-apps/api`, `svelte` |

## Reproduce (never launches the app)

```
git clone --branch v0.3.4 https://github.com/NodeSpaceAI/nodespace-core.git .core   # or a symlink; must be the pinned rev
(cd .core && bun install --frozen-lockfile)
CORE=$PWD/.core bash scripts/build-sync-app.sh
```

The bundle is `target/debug/bundle/macos/NodeSpace.app`; its `Contents/MacOS/` holds
`nodespace-sync-app`, `nodespaced-sync`, `nodespace` and `nodespace-skill-installer`.
The embedding model is a placeholder in this spike (not downloaded).

## Measured (debug profile, Apple Silicon, machine shared and loaded, sccache warm for C/C++)

| Step | Time |
|---|---|
| core frontend build with the Sync extension (`bun run build`) | 22 s |
| `nodespaced-sync` debug build (cold sync target, registry crates downloaded) | 1 m 18 s |
| app crate and Tauri deps, `tauri build --debug --bundles app` | 41 s compile, 4 s bundle |
| core `build:skill` (includes compiling core's CLI example) | 1 m 00 s |
| core `nodespace` CLI debug build | 53 s |
| `cargo test -p nodespace-sync-app` | 25 s |
| core vitest (all 324 files, Sync tests included through `NODESPACE_EXTENSIONS`) | 102 s |

Disk: sync `target/` 5.6 GB, core checkout `target/` 3.9 GB, core `node_modules` 708 MB,
frontend `build/` 15 MB, the `.app` 289 MB (debug, no model).

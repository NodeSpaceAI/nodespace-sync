# Core's Pro code: reference copy

This directory is a copy of the Pro code that lived in nodespace-core, taken before core removed it.
It exists so the Pro app can be rebuilt in nodespace-sync from what core had.

**This is reference only.** It need not build and is not part of any build, test, lint, format or
type check in this repository. Nothing imports it. Do not fix, format or extend it here; new Pro
code goes in the Pro rebuild, which uses this copy as a guide.

## Where it comes from

| | |
|---|---|
| Repository | [NodeSpaceAI/nodespace-core](https://github.com/NodeSpaceAI/nodespace-core) |
| Commit | [`a7d2f93d37c9e27eb2a9d05d6eae25c8bff86ad5`](https://github.com/NodeSpaceAI/nodespace-core/tree/a7d2f93d37c9e27eb2a9d05d6eae25c8bff86ad5) (`main`, 2026-10-01 13:42:40 +0530, "Let an app crate supply its update source through AppExtensions") |
| Method | `git archive` of that commit; every file under `packages/` and `scripts/` is byte-identical to core at that commit |

Paths under this directory are core's repository paths. For example,
`packages/desktop-app/app-lib/src/commands/pro_sync.rs` here is core's file of the same path at
that commit. To see what changed in core since, run
`git -C <core checkout> diff a7d2f93d37c9e27eb2a9d05d6eae25c8bff86ad5 -- <path>`.

## What is here

- **Whole Pro files**: the Pro Tauri commands, the Pro daemon client, the Pro proto, the Pro bundle
  overlay, the Pro stores, services, plugin and UI, the Pro agent guidance, and their tests.
- **Shared files that carry Pro parts**, copied whole: core files where only some symbols are Pro,
  such as the app's startup wiring, edition branching, the data-model pieces for sync and access
  control, and `packages/skill/SKILL.md`. [`INDEX.md`](INDEX.md) lists the Pro symbols and line
  ranges in each one.
- **[`removed-before-snapshot/`](removed-before-snapshot)**: diffs of the core commits that removed
  Pro code between ADR-081's audit revision (`af8ddb6138e879230178930507569693bad13734`) and the
  commit above, such as the settings-node sync fields and their accessors. The removed code is in
  the `-` lines. [`INDEX.md`](INDEX.md) says what each diff covers.

[`INDEX.md`](INDEX.md) is the entry point: it maps every item of ADR-081 §4 to the file, line range
or diff that holds it.

## How this repository's tooling ignores it

| Tool | Why it does not see `reference/` |
|---|---|
| Cargo (`cargo build`, `test`, `clippy`, `fmt`) | The workspace lists its members explicitly and `exclude`s `reference`; the copied crate manifest is never loaded, and `cargo fmt` formats only member crates' module trees |
| Pre-push gate (`.githooks/pre-push`) | Runs `cargo test --workspace` only |
| `bun test` | `bunfig.toml` sets `[test] pathIgnorePatterns = ["reference/**"]` |
| TypeScript, ESLint, Prettier, Vitest, svelte-check | Not configured in this repository; there is no config whose globs could match |
| GitHub language statistics | `.gitattributes` marks `reference/**` as `linguist-vendored` |

## Decisions

- [ADR-081: Pro Is a Separate App Built From nodespace-sync; Core Ships No Pro Code](https://github.com/NodeSpaceAI/nodespace-docs/blob/main/decisions/081-pro-is-a-separate-app-core-ships-no-pro-code.md): section 4 is the inventory this copy covers; section 7 step 1 is this copy.
- [ADR-082: Core Extension Points for the Pro App](https://github.com/NodeSpaceAI/nodespace-docs/blob/main/decisions/082-core-extension-points-for-the-pro-app.md)
- [ADR-083: Pro-Owned State Leaves the Core Data Model](https://github.com/NodeSpaceAI/nodespace-docs/blob/main/decisions/083-pro-owned-state-leaves-the-core-data-model.md)
- [ADR-084: Core-to-Pro Upgrade and Install Flow](https://github.com/NodeSpaceAI/nodespace-docs/blob/main/decisions/084-core-to-pro-upgrade-and-install-flow.md)
- [ADR-085: AI-Chat Sync Policy in Pro](https://github.com/NodeSpaceAI/nodespace-docs/blob/main/decisions/085-ai-chat-sync-policy-in-pro.md)

ADR-083 and ADR-085 change what Pro rebuilds: Pro data moves to `extends` subtypes and Pro edge
fields instead of fields on core types, and AI chats stop syncing by default. Read this copy as
what core had, not as the target design.

When the Pro rebuild no longer needs this copy, delete the directory.

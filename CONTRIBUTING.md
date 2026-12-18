# Contributing

The project has not yet published a licence; please wait for it before sending a change. Issues,
questions and bug reports are welcome now.

## Proposing a change

1. Open an issue in this repository to describe the problem or the change and to discuss it first.
2. Send one focused pull request for one change. Keep unrelated edits out of it.
3. Every change is reviewed before it is merged.

## Checks a change must pass

Install the pre-push gate once per clone with `bun install`. Before you push, run the checks below,
with the embedding model kept on the CPU. The first three are what the project guide requires; the gate
runs the frontend import check, the standalone per-package builds, `cargo test --workspace` and
`cargo clippy --workspace` (warnings denied) on every push. Do not bypass it.

```bash
export NODESPACE_FORCE_CPU=1
cargo fmt -- --check
cargo clippy --workspace -- -D warnings
cargo test --workspace
```

Optional, when you change the tooling scripts: `bun test scripts/` (it needs no `.core/` checkout; a bare
`bun test` also runs the app frontend tests, which need one). The app crate needs core's built frontend
in `.core/`; see the README for how to set that up.

## Rules for the text of a change

- Do not put issue, pull request or ticket numbers in code, comments, documentation, commit messages or
  pull request descriptions. Describe the thing directly.
- Do not commit secrets: keys, tokens, passwords or `.env` files. Use `.env.example` as the template for
  local settings.

See [`README.md`](README.md) for how to build the project and the layout of the repository.

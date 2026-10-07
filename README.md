# nodespace-sync

The **private cloud-sync layer** for NodeSpace Sync. A Rust crate that runs inside the
`nodespaced` daemon and bridges the local NodeSpace database with **Supabase** (Postgres +
Realtime + PostgREST): OAuth PKCE auth, a local→cloud push path (PostgREST), a cloud→local
pull path (Supabase Realtime), echo prevention, OCC + LWW conflict resolution, and membership
reconcile with local wipe on access loss.

Part of an open-core model: `nodespace-core` (public, FSL) provides the full local-first
desktop app; this repo adds the proprietary sync layer and ships the `nodespaced` daemon (crate `nodespaced-sync`)
binary. It depends on `nodespace-core` via a pinned git rev; the public repo has zero
references to this one.

## Quick start

```bash
bun install    # wires the pre-push test gate into this clone (once per clone)
cargo build -p nodespaced-sync --bin nodespaced
cargo test
```

## Documentation

This repo carries only this `README.md` and `CLAUDE.md`. All architecture, decisions, and
runbooks live in `nodespace-docs`:

- Agent guide: [`CLAUDE.md`](CLAUDE.md)
- Cloud-sync design: [`architecture/cloud-sync.md`](../nodespace-docs/architecture/cloud-sync.md)
- Auth / identity model: [`architecture/pro-auth-identity-model.md`](../nodespace-docs/architecture/pro-auth-identity-model.md)
- Demo runbooks (two-device, two-window, membership UI): [`development/pro-sync-runbooks.md`](../nodespace-docs/development/pro-sync-runbooks.md)
</content>

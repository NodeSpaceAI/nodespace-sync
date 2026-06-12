# Sync polish — full-graph parity (epic #162)

Goal: every local mutation that survives a reload locally also survives a round-trip to another
device — not just node content, but the **graph structure**: parent/child hierarchy, **sibling
ordering**, edge lifecycle (create/move/delete), and all relationship types.

## The reframe (why "tasks/projects don't sync")

Node **content + `node_type` + the full `properties` JSON already round-trip, type-agnostically**
(`nodespaced-pro/src/cloud_sync.rs:462-473` push, `:1268-1273` pull — no per-type branching). So
"sync isn't in tasks/projects/other types" is mostly a **symptom of the hierarchy/ordering gap**,
not a per-type gap. Hierarchy lives in `has_child` **edges**; sibling order is a fractional
`{"order"}` value *inside the edge* — and that order is dropped end-to-end today.

Data model (libsql/SQLite — `core/CLAUDE.md` still says "SurrealDB", stale; fixed in S8):
- Node = one `node` row, **no parent/order columns** (`core/packages/core/src/db/schema.sql:5-16`).
- Hierarchy + order = edges in `relationship` table; `has_child` carries `{"order": <f64>}`
  (fractional index) in its `properties` (`schema.sql:22-36`, `db/fractional_ordering.rs`).

## Gap inventory (evidence-backed)

| # | Gap | Where | Ticket |
|---|-----|-------|--------|
| G1 | Sibling order dropped on push (`properties: {}` hardcoded) | `sync/src/push/supabase.rs:137` | S2 |
| G2 | Sibling order ignored on pull (append-at-end) | `cloud_sync.rs:1200-1214` | S2 |
| G3 | Pure reorder emits no core event | core `node_service/mod.rs:1944-1985` | S3 |
| G4 | Outdent/move-to-root emits no relationship event | core `mod.rs:1889-1900` | S3 |
| G5 | Reparent doesn't surface old-edge removal | core `mod.rs:1891` vs `sqlite_store.rs:1508-1520` | S3 |
| G6 | `RelationshipDeleted` dropped at push consumer | `sync/src/push/supabase.rs:240-245` | S4 |
| G7 | Edge-delete undecodable on pull (`missing in_node`, #105) | pull decode | S4 |
| G8 | `mentions`/custom edges not synced | `sync/src/push/supabase.rs:119-144` | S5 |
| G9 | No conflict model for edges | — | S6 |
| G10 | `lifecycle_status`/`title` local-only (trash/archive doesn't cross) | `cloud_sync.rs:439, 1264-1267` | S7 |

## Architecture decisions (picked — flagged for Anoop)

1. **Event shape:** reuse `RelationshipUpdated`/`RelationshipDeleted`; fill the missing emit spots
   rather than add new op events. Minimal change to the shared core event surface.
2. **Edge conflict model:** **LWW by `modified_at`** for `has_child` order (keep the edge `version`
   bump for change detection). Ordering is low-stakes; avoids OCC retry storms on rapid reorders.
3. **Scope:** generalize edge sync to be **relationship-type-agnostic** (covers `mentions` +
   custom/schema edges; `member_of` stays owned by the membership-RPC path). **Sync
   `lifecycle_status`** (trash/archive across devices); `title` stays local (derived).

> **Transition policy (per request):** where a ticket replaces existing logic, the old/counterpart
> path is **kept, gated, and commented** (`// TODO(sync-epic #162): remove <old> after epic`) rather
> than deleted — removed once the epic is Done. (Overrides the repo's usual delete-immediately rule
> for the duration of this epic.)

## Tickets (in order)

- **S1 #163** — Headless two-daemon structural-sync test harness (repro + regression).
  `scripts/structural-sync-check.sh` + `nodespaced-pro/examples/structural_sync_check.rs`. Drives
  create→insert-after→reparent→reorder→outdent on A, asserts the structure on B, prints a PASS/FAIL
  matrix. Known gaps tagged `blocked_by: S#` (don't fail the run until `STRICT=1`).
- **S2 #164** — Sync sibling order end-to-end (push carries `order`, pull applies it) [sync-only].
- **S3 #165** — Core emits relationship events for reorder + root transitions; sync consumes [core PR + sync].
- **S4 #166** — Edge-delete lifecycle end-to-end (push delete + fix pull decode #105).
- **S5 #167** — Generalize edge sync to all relationship types (mentions/custom).
- **S6 #168** — Edge conflict resolution: LWW-by-`modified_at` for has_child order.
- **S7 #169** — Sync `lifecycle_status` (trash/archive across devices).
- **S8 #170** — Docs polish: fix stale stack claim; document the edge-sync + conflict model.

## Sequencing

S1 → **S2** (ship the order fix first — sync-only, unblocks the most visible breakage) → S3 → S4 →
then S5/S6/S7 after the has_child path is solid. S8 anytime. Each ticket re-runs S1's harness; as
gaps close, their checks flip ✅ and move from `blocked_by: S#` to baseline (`STRICT=1` gate).

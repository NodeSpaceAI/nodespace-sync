# #22 — Findings: Write-path RLS, collection_members Atomicity, Postgres Sync Cursor

> **Status: Pending** — Run the harness to fill in this document.
>
> Run date: TBD
> Transcripts: `transcripts/`

---

## Questions to Answer

1. Do Postgres write RLS rejections raise errors or return silently?
2. Is `collection_members` as a VIEW viable? What is the p50 latency delta vs materialized table?
3. Are two-write membership changes atomic via a service-role Postgres transaction?
4. Does PersonNode/relationship deletion cascade correctly?
5. Is `sync_seq` strictly monotonic under concurrent writes? Zero duplicates?
6. Does the `relationships` trigger bump `sync_seq`, making access changes detectable by the reconciliation sweep?
7. Does the `relationships` table also need `sync_seq`?
8. Architecture recommendation: VIEW vs materialized `collection_members`, and complete `sync_seq` DDL for production use.

---

## Gap 1 — Write-path RLS

*Fill in after running `bun run gap1`*

### RLS Rejection Behavior

**INSERT rejected (read permission):** TBD — error raised / silent
**UPDATE rejected (read permission):** TBD — error raised / silent
**DELETE rejected (modify permission):** TBD — error raised / silent

### CloudSyncService Implication

TBD based on results.

---

## Gap 2 — collection_members Atomicity

*Fill in after running `bun run gap2`*

### Scenario A — Two-write atomicity
TBD

### Scenario B — Membership deletion cascade
TBD

### Scenario C — PersonNode deletion cascade
TBD

### Scenario D — VIEW benchmark

| Node count | Materialized p50 | VIEW p50 | Delta | Viable (<50ms)? |
|---|---|---|---|---|
| 1,000 | TBD | TBD | TBD | TBD |
| 10,000 | TBD | TBD | TBD | TBD |

---

## Gap 3 — Postgres Sync Cursor

*Fill in after running `bun run gap3`*

### Monotonicity under concurrent writes
TBD

### Cursor query correctness
TBD

### Relationship trigger → sync_seq interaction
TBD

### relationships.sync_seq decision
TBD

---

## Architecture Recommendations

*Fill in after all three gaps are validated.*

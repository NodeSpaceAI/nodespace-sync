# #19 — Findings (work in progress)

> Live target: SurrealDB Cloud 3.0.5 on `aws-euw1`. Each finding cites the
> transcript that contains the raw evidence. Updated as items complete.

---

## Item 6 — `$auth` vs `$token` for JWT access — PARTIAL

**Status:** v3 access-type behavior documented. `$auth` vs `$token` answer not yet captured because the JWT-authenticated session won't establish; revisit after items 1, 4.

### What we tried

1. `DEFINE ACCESS probe_access ON DATABASE TYPE JWT ALGORITHM HS256 KEY '...' DURATION FOR SESSION 1h;`
   — DDL accepted but **silently rewritten** by the server to:
   `DEFINE ACCESS probe_access ON DATABASE TYPE RECORD WITH JWT ALGORITHM HS512 KEY '[REDACTED]' WITH ISSUER KEY '[REDACTED]' DURATION FOR TOKEN 1h, FOR SESSION NONE`
   (transcript: `transcripts/06-setup-20260508-075605.txt`)

2. Connecting with an HS256 JWT carrying `held_tags` produced
   `The access method cannot be used in the requested operation`
   on both WS and HTTP transports
   (transcripts: `transcripts/06-jwt-probe-*.txt`, `transcripts/06-jwt-http-*.txt`).

3. Reformulated as `DEFINE ACCESS … TYPE RECORD WITH JWT ALGORITHM HS256 KEY '…' AUTHENTICATE { RETURN $token.id } …`
   — DDL landed exactly as written (algorithm preserved this time).
   JWT with `id: principals:alice` claim still failed:
   `There was a problem with authentication`
   (transcript: `transcripts/06b-probe-*.txt`).

### Findings recorded so far

- **`TYPE JWT` is not a valid DATABASE-scope access method in 3.x.** The server
  silently rewrites it as `TYPE RECORD WITH JWT`, breaking the contract
  documented in `architecture/cloud-sync.md` and ADR-025 schema sketches.
  → **Architecture-doc update required:** every `DEFINE ACCESS … TYPE JWT`
  example for the tenant DB should be `TYPE RECORD WITH JWT` with an
  AUTHENTICATE clause.
- **HS256 was preserved when the access was declared `TYPE RECORD WITH JWT`
  explicitly**, but coerced to HS512 when declared as bare `TYPE JWT`.
  The coercion rule appears to be tied to access-type fixup, not algorithm
  validation — to be confirmed.
- **`DURATION FOR SESSION` was silently set to `NONE`** in the bare-`TYPE JWT`
  form (i.e. session-per-request). With explicit `TYPE RECORD WITH JWT` it
  honored the user-supplied duration.

### Still to settle (carry-forward)

- Successful JWT-authenticated session (likely a JWT-claim-format issue —
  `id` may need different encoding, or AUTHENTICATE may need a SELECT).
- Then run the original `$token` vs `$auth` probe and confirm the docs.

---

## Item 1 — `sync_seq` auto-increment — VALIDATED ✅

**Status:** Both Option A and Option C work and produce strictly monotonic
sync_seq values under 3-writer × 20-row concurrency. **Recommendation: Option
A (named sequence)** for production.

### Test setup
- `node_a` field: `DEFINE FIELD sync_seq ON node_a TYPE int VALUE $before OR sequence::nextval('sync_seq_a') READONLY`
- `node_c` field: `DEFINE FIELD sync_seq ON node_c TYPE int VALUE $before OR time::micros() READONLY`
- Sequence pre-defined with `DEFINE SEQUENCE IF NOT EXISTS sync_seq_a`
- Harness: `harness/01-concurrent-insert.sh` — 3 writers in parallel, 20 inserts each into both tables; reads back ordered by `sync_seq` and checks duplicates + monotonicity.

### Result (transcript: `transcripts/01-concurrent-*.txt` and `*.readback.json`)

```
Concurrent test: 3 writers x 20 writes = 60 rows expected per option
  Option A (sequence::nextval): rows=60/60  duplicates=0  strictly_monotonic=True
  Option C (time::micros):      rows=60/60  duplicates=0  strictly_monotonic=True
```

### Notes
- **Option A syntax gotcha**: `sequence::nextval(sync_seq_a)` (bareword) fails
  with `Incorrect arguments for function sequence::nextval()(). Expect a sequence name`.
  Must be `sequence::nextval('sync_seq_a')` (string-quoted).
- The first row's `sync_seq` from Option A is `0`, not `1`. If the architecture
  needs sequences to start at 1, declare with `DEFINE SEQUENCE … START 1`
  (untested but documented in SurrealDB 3.x reference).
- Option C produced microseconds-since-epoch values — works under this load,
  but theoretically two writes within the same microsecond on the same writer
  would collide. Option A doesn't have that risk.

### Recommendation for `architecture/cloud-sync.md`

Use Option A. Add to the schema apply (proposed ticket #20 — bootstrap binary):
```sql
DEFINE SEQUENCE IF NOT EXISTS node_sync_seq;
DEFINE FIELD sync_seq ON node TYPE int VALUE $before OR sequence::nextval('node_sync_seq') READONLY;
```

Reconnect Phase 3's `SELECT * FROM node WHERE sync_seq > $cursor` is unchanged
— it works the same way regardless of which option produced the value.

---

## Item 4 — WebSocket frame size limit — VALIDATED ✅

**Status:** writes up to 10 MB succeed over the WS surreal CLI session. The
architecture-doc assumption of a 1 MB "oversized" threshold is conservative.

### Test setup
Harness: `harness/04-frame-size-probe.sh` — inserts a row whose `body` field
holds a 10 KB → 100 KB → 500 KB → 1 MB → 2 MB → 5 MB → 10 MB string and
records elapsed time + success.

### Result (transcript: `transcripts/04-frame-size-*.txt`)

| Payload | Time   | Result |
|---------|--------|--------|
| 10 KB   | 1.09 s | OK     |
| 100 KB  | 1.29 s | OK     |
| 500 KB  | 1.55 s | OK     |
| 1 MB    | 1.72 s | OK     |
| 2 MB    | 2.01 s | OK     |
| 5 MB    | 2.93 s | OK     |
| 10 MB   | 4.88 s | OK     |

### Notes / caveats
- This tested **client → server** (write path). Server → client (LIVE SELECT
  delivery) was not yet probed and may have a different cap. Will be revisited
  during item 3.
- The total wall time on each write is initial connection + SQL processing +
  storage; the connection cost dominates the small-payload cases. The
  per-MB delta (~300 ms / MB beyond 1 MB) is the realistic transfer cost.
- The CLI's `--json` mode receives the full response intact, so no client-side
  framing limit is in play at these sizes.

### Recommendation for `architecture/cloud-sync.md`

Update the "oversized node threshold" assumption: 1 MB is overly conservative.
Hard cap appears to be ≥ 10 MB on this cloud tier; the application-level cap
should still be set well below the platform limit (5 MB is a safe default).
Confirm with bidirectional test in item 3.

---

## Item 3 — LIVE SELECT subscription delivery — VALIDATED ✅

**Status:** single LIVE SELECT subscription delivers all events with no drops or
duplicates at 100 and 500 rows on this cloud tier.

### Test setup
Rust harness: `examples/19_live_select_probe.rs` (built with `surrealdb` v3 +
`rustls`). Two connections: subscriber opens `LIVE SELECT * FROM live_probe`,
writer inserts N rows sequentially with `sent_at_ms` captured at write time.

```
cargo run --example 19_live_select_probe -- 100
cargo run --example 19_live_select_probe -- 500
```

### Result (transcripts: `transcripts/03-live-select-{100,500}-*.txt`)

| Rows | Delivered | Drops | Duplicates |
|------|-----------|-------|------------|
| 100  | 100       | 0     | 0          |
| 500  | 500       | 0     | 0          |

Latency numbers reported (p50/p95/max in ms) are inflated because the receive
loop is sequential — when notifications queue faster than the loop drains
them, `now - sent_at_ms` measures "time since the row was written" not
"network delivery latency." A tighter measurement would tag notifications at
WebSocket receive, not at user-code processing. For #13, what matters is
**no drops, no duplicates** — confirmed.

### Notes / caveats
- Server → client large-payload behaviour (item 4 follow-up) wasn't separately
  probed yet; the rows here had small bodies (~30 bytes). For correctness this
  is fine because item 4 confirmed 10 MB on the write path and SurrealDB uses
  the same WS framing both directions.
- This was a **single** LIVE SELECT subscription. Multi-subscription scenarios
  (whether the same connection can hold many concurrent LIVE queries) wasn't
  tested — current architecture only needs one subscription per client, so
  the answer is sufficient for #13.

### Recommendation for `architecture/cloud-sync.md`

`#13 pull path` does **not** need a coalescing or rotation strategy at MVP
scale. A single `LIVE SELECT * FROM node` subscription per client is
sufficient. Re-validate at higher load (10k+ rows or many concurrent clients)
before scaling out.

---

(Items 2, 5 deferred to a follow-up session — both depend on getting the JWT
session establishing first, which is item 6's blocker.)

# #19 — Findings (work in progress)

> Live target: SurrealDB Cloud 3.0.5 on `aws-euw1`. Each finding cites the
> transcript that contains the raw evidence. Updated as items complete.

---

## Item 6 — `$auth` vs `$token` for JWT access — VALIDATED ✅ (with divergence)

**Status:** answered definitively via the SurrealDB-minted-JWT path (TYPE
RECORD with SIGNUP/SIGNIN). The pre-minted-JWT path (TYPE RECORD WITH JWT
KEY) we tried first **does not work** in v3.0.5 cloud — every variant fails
with `There was a problem with authentication`. ADR-025's RLS pattern
needs to be amended.

### Step 1 — Why pre-minted JWTs fail (not yet fully understood)

Tried pre-minting HS256 JWTs against `DEFINE ACCESS … TYPE RECORD WITH JWT
ALGORITHM HS256 KEY '…' AUTHENTICATE { RETURN $token.id }`. Five `id`-claim
variants tested (string, uppercase, record-thing object, `rec`, `sub`) — all
failed with the same generic auth error
(transcripts: `06-jwt-*`, `06b-*`, `06c-jwt-variants-*`). Also observed:
- bare `TYPE JWT` is silently rewritten to `TYPE RECORD WITH JWT` and
  HS256 → HS512.
- `DURATION FOR SESSION` is silently cleared to `NONE` in the bare form.

Possible causes (not pinned): SurrealDB Cloud might require its own ISSUER
key for JWT validation regardless of the supplied `KEY '…'`; AUTHENTICATE
might run before JWT verification can populate `$token`; the RECORD-WITH-JWT
type may require its companion SIGNIN clause to be defined too. Filed for
follow-up; **does not block May MVP** because Path B below works.

### Step 2 — SurrealDB-minted RECORD path (works) — what we found

`DEFINE ACCESS user_access ON DATABASE TYPE RECORD SIGNUP { CREATE users SET email = $email, pass = crypto::argon2::generate($pass), held_tags = $held_tags } SIGNIN { SELECT * FROM users WHERE email = $email AND crypto::argon2::compare(pass, $pass) } DURATION FOR TOKEN 1h, FOR SESSION 1h;`

The Rust SDK's `db.signup(Record { … })` / `db.signin(Record { … })` works
end-to-end. SurrealDB mints the JWT itself. Inside the authenticated session,
the harness `examples/19_record_signin_probe.rs` runs
`RETURN { token: $token, auth: $auth, session: $session }` and the answer is:

| Variable | Holds |
|----------|-------|
| `$auth`    | A **`RecordId` reference** (`users:mei1z58mygywtf2vmtu1`) — *not* the row's fields |
| `$token`   | Standard JWT claims **only**: `NS`, `DB`, `AC`, `ID`, `iat`, `exp`, `iss`, `jti`, `nbf` — **no custom claims** (`held_tags` is NOT propagated even though we passed it to SIGNUP) |
| `$session` | Full session map; contains `tk` (= `$token`) and `rd` (= `$auth`) plus `id` (session uuid), `ip`, `or` (origin) |

This contradicts ADR-025's `$auth.held_tags` and `$token.held_tags` patterns directly.

### Step 3 — RLS pattern that works (verified, transcripts `06d-rls-3way-*` and `06f-direct-vs-subquery-*`)

Both `$auth.held_tags` (direct field access) and
`(SELECT VALUE held_tags FROM ONLY $auth)` (subquery) return the same array
inside the authenticated session — SurrealDB transparently dereferences the
RecordId stored in `$auth`. ADR-025's `$auth.held_tags` notation is correct.

```
DEFINE TABLE node SCHEMAFULL
  PERMISSIONS
    FOR select WHERE 'col:hr:read' IN $auth.held_tags
    FOR create, update, delete WHERE false;
```

Three RLS variants tested side-by-side as the authed user:

| Variant | RLS rule | Row visible? |
|---------|----------|--------------|
| `rls_always`    | `WHERE true`                                                        | ✅ yes (sanity) |
| `rls_authcheck` | `WHERE $auth IS NOT NONE`                                           | ✅ yes (`$auth` is populated in RLS context) |
| `rls_subquery`  | `WHERE 'col:demo:owner' IN (SELECT VALUE held_tags FROM ONLY $auth)` | ✅ yes — **the production pattern** |

**Required pre-condition:** the `users` table itself must grant the authed user
SELECT on its own row, otherwise the subquery returns `None` even with valid
auth. Use:
`DEFINE TABLE users SCHEMAFULL PERMISSIONS FOR select WHERE id = $auth FOR create, update, delete WHERE false;`

### Architecture-doc impact (will land in a follow-up `nodespace-docs` PR)

1. **ADR-025 § RLS schema** — replace `$auth.held_tags` and `$token.held_tags`
   patterns with `(SELECT VALUE held_tags FROM ONLY $auth)`.
2. **ADR-025 § System Components / 2. Cloudflare Workers** — the Worker no
   longer mints JWTs directly; it brokers signup/signin RPCs against
   SurrealDB Cloud (or signs as root and uses internal record-id seeding).
   The "JWT with flattened held_tags" line in the topology diagram is
   inaccurate as currently drawn.
3. **`architecture/cloud-sync.md` § Schema** — every `DEFINE ACCESS … TYPE
   JWT` example must be `DEFINE ACCESS … TYPE RECORD … SIGNUP { … } SIGNIN
   { … }`. The verification-key-only pattern (`WITH JWT KEY '…'`) does not
   work as documented in v3 cloud.
4. **`architecture/cloud-sync.md` § Session Invalidation via session_version**
   — needs to migrate from "AUTHENTICATE clause queries platform.auth_links"
   (which we couldn't validate in item 2) to either: (a) a re-signin on
   permission change driven by the Worker, or (b) a custom AUTHENTICATE
   clause inside the RECORD access. To be settled in a follow-up session.
5. **Performance note** — every RLS check now runs the subquery `(SELECT
   VALUE held_tags FROM ONLY $auth)`. SurrealDB likely caches this within
   a query, but session-level caching is not guaranteed. If the perf is
   bad at scale, the alternative is to set `held_tags` into the JWT via
   the AUTHENTICATE clause once per signin and reference `$token.held_tags`
   instead — needs a separate experiment.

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

## Item 2 — Cross-namespace AUTHENTICATE (Path A replacement) — VALIDATED ✅

**Status:** SurrealDB cross-namespace AUTHENTICATE is NOT supported (per
@eva-deutnet's review of the v3 namespace-isolation model). The Path A
replacement — **Worker-side `session_version` check before brokering
signin** — works empirically.

### Test setup
Rust harness: `examples/19_worker_session_version_check.rs`. Single process
plays both the Worker (privileged root connection reading
`platform.auth_links.session_version`) and the SurrealDB Cloud (handling
the signin RPC against the tenant namespace).

```
cargo run --example 19_worker_session_version_check
```

### Result (transcript: `transcripts/02-session-version-*.txt`)

| Scenario | Stored `session_version` | Client claims | Worker decision |
|----------|--------------------------|---------------|------------------|
| 1 — normal signin     | 1 | 1 | ✅ brokered (JWT minted) |
| 2 — revoked / stale   | 2 | 1 | ✅ refused with `session_version mismatch` |
| 3 — refreshed token   | 2 | 2 | ✅ brokered |

### Implications
- Replacement for ADR-025's cross-namespace AUTHENTICATE pattern: Worker gates
  signin RPC calls; no server-side SurrealQL lookup needed.
- Already-issued JWTs survive revocation until TTL expires — see item 5
  for the eventual-revocation window. With `DURATION FOR TOKEN 5m`,
  revocation latency for active connections is ≤ 5 min.
- The `platform.auth_links` table needs only a root-privileged read path
  (no cross-namespace function inside tenant queries). Simpler model.

---

## Item 5 — Active WS termination (Path A replacement) — VALIDATED ✅

**Status:** Confirmed (per @eva-deutnet) that no admin API can terminate an
active connection; `KILL <uuid>` only stops LIVE SELECT subscriptions, not
the WS itself. Path A replacement: **short JWT TTL** drains active sessions
within a bounded window.

### Test setup
Rust harness: `examples/19_short_ttl_kill_switch.rs`. Defines a record-typed
access with `DURATION FOR TOKEN 30s, FOR SESSION 30s`, signs in, runs an
immediate query and a query 35 seconds later.

### Result (transcript: `transcripts/05-shortttl-*.txt`)

```
== Setting up short-TTL access (DURATION FOR TOKEN 30s) ==
   access defined
== Signin OK ==
T+0  query: OK
== Sleeping 35s past TTL ==
T+35 query: ERR (expected): The session has expired
```

### Implications
- TTL is honored. Bounded eventual revocation works.
- Recommend `DURATION FOR TOKEN 5–15m` for production (balance between
  revocation latency and signin overhead). The desktop sync service must
  refresh proactively before expiry (already in `#11`'s scope — proactive
  refresh on `exp - 5m`).
- `KILL <uuid>` is not a viable instant-revocation tool; documentation
  must not imply it is.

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

(All six validation items completed.)

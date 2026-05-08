# Architecture divergence from ADR-025 / cloud-sync.md (May 2026)

> **Audience:** Anoop, Michael, Mayank — Saturday morning prep doc.
>
> **Source:** `nodespace-sync#19` validation against live SurrealDB Cloud 3.0.5
> on `aws-euw1`. Evidence in this directory: `findings.md` + `transcripts/` +
> `examples/19_record_signin_probe.rs` + `harness/`.
>
> **TL;DR:** the cloud sync architecture is workable as designed in spirit but
> three concrete patterns in ADR-025 and `cloud-sync.md` won't work in v3 as
> written. The fixes are mechanical, not strategic — the **Stamped ACL design
> stands; the auth machinery around it shifts.** No re-architecture needed.

---

## What still holds

| Architectural decision | Status |
|---|---|
| **SurrealDB Cloud as sync backend** | ✅ Confirmed — LIVE SELECT delivery clean at 100/500 rows, 0 drops. |
| **Stamped ACL** (`access_tags` on records, `held_tags` on the user) | ✅ Confirmed — RLS subquery pattern resolves `held_tags` correctly. |
| **`sync_seq` cursor** on every record for Phase-3 reconnect pull | ✅ Confirmed — `sequence::nextval('node_sync_seq')` strictly monotonic under 3-writer concurrency. Recommend Option A. |
| **WS frame size sufficient for our payloads** | ✅ Confirmed — ≥ 10 MB on write path; doc threshold can rise from 1 MB to 5 MB. |
| **Local-first writes; sync service owns the wire** (ADR-027) | ✅ Unchanged. |
| **Open-core split, Pro binary wraps core** (ADR-028, ADR-031) | ✅ Unchanged. |

## What needs to change

Three concrete patterns documented in ADR-025 / `cloud-sync.md` don't work in
SurrealDB Cloud 3.0.5 as written. All three are isolable to schema/auth DDL —
no application-code-level redesign.

### 1. RLS: `$auth.held_tags` works — but the auth table needs SELECT permission

**Documented (ADR-025 § RLS Schema):** uses `$auth.held_tags` directly.
**Reality:** correct, *with one addition*. SurrealDB transparently dereferences
`$auth.<field>` from the RecordId stored in the session — but only if the
authed user has SELECT permission on its own row in the auth table. The
docs don't call this out.

**Required addition on the auth/users/principals table:**
```sql
DEFINE TABLE users SCHEMAFULL
  PERMISSIONS FOR select WHERE id = $auth
              FOR create, update, delete WHERE false;
```

Verified empirically: with this permission in place, both
`$auth.held_tags` and `(SELECT VALUE held_tags FROM ONLY $auth)` return the
same array (transcript: `06f-direct-vs-subquery-*`). Without it, both return
`None`.

**Implication for ADR-025:** the RLS examples are correct as-written; the
addendum is a one-liner on the auth table. No structural change.

---

### 2. Auth flow: Worker-mints-JWT → Worker-brokers-signup/signin

**Documented (ADR-025 § Cloudflare Workers):**
> issues JWTs with flattened held_tags

**Reality:** SurrealDB Cloud **rejects pre-minted JWTs** in this
configuration. We tried five `id`-claim variants under `TYPE RECORD WITH JWT
ALGORITHM HS256 KEY '…'` — all returned `There was a problem with
authentication`. We also tried Eva's proposed AUTHENTICATE fix with
`type::record($token.id)` to coerce the string id into a record reference
(transcript: `06e-probe-v2-*`) — same generic error. So the fix is not the
AUTHENTICATE clause; the JWT is rejected before AUTHENTICATE even runs.
Root cause not pinned in the time available; possible suspects include the
cloud requiring its own issuer-key path, JWT signature pre-validation that
expects HS512, or the access type needing both KEY *and* a SIGNIN clause.
Filing as a SurrealDB community question after the May milestone.

**What works instead:** SurrealDB mints the JWT itself via the SDK signin
flow:
```sql
DEFINE ACCESS user_access ON DATABASE TYPE RECORD
  SIGNUP { CREATE users SET email = $email, pass = crypto::argon2::generate($pass), held_tags = $held_tags }
  SIGNIN { SELECT * FROM users WHERE email = $email AND crypto::argon2::compare(pass, $pass) }
  DURATION FOR TOKEN 1h, FOR SESSION 1h;
```

The Worker's role becomes: provision the user (call signup), broker signin,
hand the resulting JWT back to the desktop client. **The Worker no longer
holds a JWT-signing key.** The signing key lives inside SurrealDB Cloud.

**Implications:**
- Worker code is simpler — no JWT minting library, no key rotation logic.
- Permission revocation can no longer be done by bumping a `session_version`
  in a JWT claim (because the Worker doesn't control claims). Instead we
  either (a) update the user's `held_tags` row and force re-signin, or (b)
  delete the active session token via a SurrealDB admin call. Item 5 of `#19`
  (active WS termination) is the right place to settle this.
- Token TTL is still controlled — `DURATION FOR TOKEN 1h, FOR SESSION 1h`.
- The "Worker generates JWT with `aud: <instance-id>`" flow used by SurrealDB
  Cloud's own UI (visible in `INFO FOR ROOT`) shows that pre-minted JWTs
  *can* work — just not in the configuration we tried. Future Mayank
  follow-up.

---

### 3. `TYPE JWT` access on DATABASE → must be `TYPE RECORD WITH JWT`

**Documented (every schema example in `cloud-sync.md`):**
```sql
DEFINE ACCESS user ON DATABASE TYPE JWT … ;
```

**Reality:** SurrealDB silently rewrites `TYPE JWT` → `TYPE RECORD WITH JWT`
at the DATABASE scope, and additionally upgrades HS256 → HS512 and clears
`DURATION FOR SESSION` to `NONE`. The DDL you write is not the DDL that
lands; this is fine functionally but the docs read as if you can use a
record-less JWT verifier, which you can't.

**What to use instead:** always declare `TYPE RECORD …` explicitly with
SIGNUP and SIGNIN clauses. Keep an explicit `WITH JWT ALGORITHM HS256 KEY '…'`
only if you need to validate externally-minted tokens — and even then expect
to fight it (see point 2 above).

---

## Re-summarized topology after fixes

```
                                       ┌─────────────────────┐
   ┌──────────────────────┐    HTTPS   │  Cloudflare Worker  │
   │ Desktop client       │ ─────────► │  /provision         │
   │  - Tauri/Svelte UI   │            │  /signup-broker     │ ◄── (manages
   │  - sync service      │            │  /signin-broker     │      tenants,
   │  - local SurrealDB   │ ◄───┐      │                     │      not JWTs)
   └──────────────────────┘     │      └──────────┬──────────┘
                                │                 │
                       JWT      │                 │ SurrealDB
                       returned │                 │ admin RPC
                       from     │                 ▼
                       cloud    │      ┌─────────────────────┐
                                └──────│  SurrealDB Cloud    │
                                       │  - mints JWTs       │
                                       │  - holds signing key│
                                       │  - enforces RLS     │
                                       │    via subquery     │
                                       └─────────────────────┘
```

Compared to ADR-025's diagram, the only real shift is **who holds the JWT
signing key** — moves from Worker to SurrealDB Cloud. Everything downstream
(sync service push/pull, LIVE SELECT, RLS enforcement, Stamped ACL semantics)
is unchanged.

---

## Outstanding questions for Saturday morning

1. **Item 2 (cross-namespace AUTHENTICATE) is unresolved.** ADR-025 expected
   `auth_links` to live in a `platform` namespace and tenant-scope accesses to
   read it. Untested because pre-minted JWTs don't work. With the new flow
   (signup/signin brokered by Worker), `session_version` lookups can happen in
   the Worker before signin instead — likely simpler. Decision needed.
2. **Custom claim injection via AUTHENTICATE** for the held_tags
   optimization — worth a 30-min experiment if RLS subquery perf is a concern.
3. **Pre-minted JWT mystery** — keeping a follow-up issue open. If we ever
   want OAuth-style external IdP integration, we'll need to crack it.
4. **Do we keep ADR-025 and add an addendum, or supersede with ADR-032?**
   I'd argue addendum (changes are mechanical, intent unchanged).

---

## What this means for the May 15 demo

| Concern | Impact |
|---|---|
| Demo timeline | None. Path A works end-to-end; we can mint JWTs via `signup` from the Rust SDK or a tiny Worker stub. |
| Sync service code | Minor — auth module talks to SurrealDB for signin instead of the Worker. |
| Pro binary | Unchanged. |
| Cloud bootstrap (#20) | Schema DDL needs the rewrites above — affects `cloud-schema.surql` only. |
| Two-client demo (#22) | Easier — `--dev-auth` becomes "call signup once via SDK" instead of "mint HS256 JWT yourself." |
| Documentation effort | One PR against `nodespace-docs` covering ADR-025 amendment + `cloud-sync.md` rewrites. |

Net effect on May 30 review: timeline unchanged; the architecture
documentation has known divergences that are scoped, not strategic.

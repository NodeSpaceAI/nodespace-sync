# Auto-sign-in identity model (epic #199, slice S1)

**Status:** design — ratify before S2/S3 code lands.
**Builds on:** Stage 1a identity reconciliation (#219, merged) — there is now exactly **one bound PersonNode per Supabase uid** on a device.

This document defines the **local person identity** that seamless auto-sign-in boots from:
what lives in the (replicated) PersonNode, what lives in the (local-only) OS keychain, and
how launch resolves "who am I" without a sign-in screen. S2 (keychain storage) and S3
(background auth) implement against this contract.

## Principle

> Nothing secret is ever written to the node graph or the libsql DB. The only secret is a
> **refresh/bootstrap token**, and it lives **only** in the OS keychain. The node carries a
> non-secret **reference** to that keychain item — never the token itself.

This mirrors the existing bind invariant: `mark_person_bound` deliberately does **not** write
the `supabase_uid` into the replicated node properties — the authoritative
`person_node_id ↔ supabase_uid` map stays server-side in `auth_identities`. S1 extends the same
discipline to the auth secret.

## Where each field lives

### PersonNode — `properties.person.*` (replicated, non-secret)
| Field | Meaning | Notes |
|---|---|---|
| `auth_status` | `"local"` → `"bound"` | existing; flipped by `mark_person_bound` |
| display name / profile | shown in UI | existing person fields |
| `keychain_ref` | **non-secret** stable id of the keychain item holding this identity's token | **new (S1)**; opaque string, e.g. a UUID; never the token |

`keychain_ref` is a lookup handle, not a credential — safe to replicate. It lets a device that
already holds the secret find it, and lets sign-out know which item to delete. A device that
does **not** hold the secret in its keychain simply can't auto-sign-in (it falls back to the
sign-in screen) — replicating the handle leaks nothing.

### OS keychain (local-only, **never** replicated) — S2
| Item | Meaning |
|---|---|
| token item | the Supabase **refresh/bootstrap token** (decision 2026-06-18: never a plaintext password) |

**Keying:** the keychain item is addressed by `service = "nodespace.<tenant_schema>"`,
`account = <user_id>` (the daemon's stable local-identity tag). The tenant schema in the service
makes it multi-tenant safe (distinct items per tenant — two tenants on one machine never collide).

The account is `user_id`, **not** `supabase_uid`, deliberately: the item is the *bootstrap* secret
read at launch **before any session/JWT exists**, so its key must be derivable from local config
alone — `(tenant_schema, user_id)` is, whereas `supabase_uid` requires an already-obtained token
(a chicken-and-egg). `keychain_ref` on the node is a non-secret correlation handle for the app/UI;
the daemon itself resolves the item directly from `(tenant_schema, user_id)`, so the addressing
contract is **(tenant_schema, user_id) → token item**.

### sync-state (local-only, non-secret) — existing
| Field | Meaning |
|---|---|
| `bound_person_id` | the bound PersonNode id for this device (the device identity guard) |

## Email

Sourced from the JWT (`auth.email()`), not stored as a secret. May be cached on the node
(display / the S4 membership gate); it is not a credential.

## Launch resolution ("who am I", S3 uses this)

```
sync-state.bound_person_id  ──▶  PersonNode (local DB)
                                   │
                                   ├─ auth_status == "bound"
                                   └─ properties.person.keychain_ref
                                                   │
                                                   ▼
                                   keychain[(tenant_schema, user_id)] = refresh token
                                                   │
                                                   ▼
                          refresh-token grant ─▶ session JWT ─▶ ensure_identity_bound
                                                                 (now reconciling, 1a) ─▶ sync
```

If any step is absent (no `bound_person_id`, no `keychain_ref`, no keychain item, or the token
is expired/revoked) → **fall through to the sign-in screen** (S4's gate decides), never a crash
or a spin. This is the existing pro-relogin posture.

## Invariants

1. **One identity per uid per device** — guaranteed by Stage 1a; `bound_person_id` is the guard.
2. **No secret in the graph/DB/logs** — only `keychain_ref` (a handle) is replicated; the token
   is keychain-only. Audited in S2.
3. **Sign-out is complete** — deleting the keychain item (S2) + clearing `bound_person_id`
   returns the device to the un-provisioned state; the replicated `keychain_ref` is harmless
   without the item.
4. **Idempotent** — a relaunch with a valid token re-derives the same identity; a relaunch
   without one degrades to sign-in.

## Decision: propagate the bound-flip to cloud (folds in the 1a follow-up)

Stage 1a surfaced that cloud person rows are not reliably `auth_status:"bound"` server-side
(the local flip in `mark_person_bound` was not always pushed), so a *pulled* person can still
read as `"local"` and be picked by `local_seed_person`. Adoption converges regardless, but the
model is cleaner if the cloud row is self-describing.

**S1 decision:** binding **should** push the `auth_status:"bound"` flip to the cloud node (it is
non-secret and already replicated), so a person that is bound to *some* uid reads as `"bound"`
everywhere. `keychain_ref` is likewise replicated. The authoritative uid mapping still stays in
`auth_identities` only. (Implemented as part of S2/S3 wiring, where the bind path is touched.)

## What this slice delivers

- This ratified spec (the contract S2/S3 build on).
- The `keychain_ref` field placement on the PersonNode and the keychain addressing tuple
  `(tenant_schema, user_id) → token item` (account = `user_id`, resolvable at launch).
- The launch-resolution sequence and the fall-through rule.
- The bound-flip-to-cloud decision.

No secret material is introduced by this slice; no code path is changed yet (S2 adds keychain
storage; S3 wires launch). The community/core build is unaffected.

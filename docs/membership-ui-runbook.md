# Collection membership UI — demo walkthrough (tenant_demo)

Drives the **full RBAC lifecycle through the desktop UI** on the `tenant_demo`
tenant: an admin restricts a collection, invites people by code and by email, an
invitee onboards via the Invitations inbox, gets `readOnly`, is promoted to
`modify`, requests to join another collection, is approved, and is finally
revoked (with a local wipe) — with last-admin protection enforced throughout.

This is the UI counterpart to the command-level RBAC coverage in
[`rbac-e2e.sql`](./rbac-e2e.sql): the same ADR-037 gates (`admin` / `modify` /
`readOnly`, last-admin protection, open-vs-restricted), exercised through the
membership UI shipped by epic #237 (slices S1–S5) instead of raw RPCs.

> **This runbook is executed manually on a real GUI** (two accounts, ideally two
> devices) — it cannot run headless. Capture the screenshots called out below at
> each **📸** marker; store them under `docs/img/membership-ui/`. The underlying
> command surface is already covered headless (`rbac-e2e.sql` + the daemon unit
> tests), so this walkthrough is the human-facing acceptance check.

## Cast & fixtures

| Role in demo | Account (tenant_demo, #206 seeds) | Notes |
|---|---|---|
| **Admin** | `demo@nodespace.dev` | owns the demo collections; drives the Collaboration view |
| **Invitee** | `user@nodespace.dev` | the person being invited / promoted / revoked |

- Tenant: **`tenant_demo`** (the per-tenant demo build from #206).
- Two windows/devices, each signed in as one account via the Pro pill
  (`pro.nodespace.ai` PKCE → Supabase Auth). See
  [`two-device-runbook.md`](./two-device-runbook.md) for the sign-in path.
- A test collection owned by the admin — call it **“Team Space”**. Create a few
  notes in it so `readOnly`/`modify` differences are visible.

## UI surfaces used

- **Collaboration tab** — open “Team Space”, then the **Collaboration** tab in the
  collection header (visible only in Pro). Members roster + (for admins) role
  controls, the **Invites** section, and the **Join requests** section.
- **Invitations inbox** — the Pro pill account menu → **Invitations** (also opens
  once automatically on a device's first sign-in). Redeem a code / request to join.

---

## Walkthrough

### 0. Baseline (both accounts)
1. Both windows signed in; the pill shows **Synced** (green) and “Signed in as …”.
2. Admin opens **Team Space** → **Collaboration** tab. Roster shows
   `demo@…` (you) as **Admin**. 📸 `00-roster-admin.png`

### 1. Restrict the collection (admin)
1. Restrict “Team Space” to members only (the existing restrict control).
2. **Verify:** `user@nodespace.dev`, not yet a member, cannot see or open the
   collection in their window. 📸 `01-restricted-invitee-cannot-see.png`

### 2. Invite by **code** (admin → invitee)
1. Collaboration → **Invites** → role **Viewer (readOnly)**, expiry **7 days**, no
   email → **Create invite**. A share **code** appears with **Copy code**.
   📸 `02-invite-code-created.png`
2. The invite is listed under **pending invites** with a **Revoke** button.
3. Hand the code to the invitee (out of band).

### 3. Onboard via the Invitations inbox (invitee)
1. Invitee: Pro pill → **Invitations** → paste the code → **Redeem**.
   Success message shown. 📸 `03-invitee-redeem-code.png`
2. **Verify:** “Team Space” appears in the invitee's sidebar as it syncs; the
   invitee can **open and read** notes but **cannot edit** (readOnly).
   📸 `04-invitee-readonly.png`
3. Admin's roster now lists `user@…` as **Viewer**. 📸 `05-roster-two-members.png`

### 4. Invite by **email** (admin) — auto-redeem path
1. As an alternative onboarding path: Invites → role **Viewer**, **email**
   `user@nodespace.dev` → **Create invite** (no code is surfaced — it's bound to
   the address).
2. **Verify:** on the invitee's next sign-in the email invite is **auto-redeemed**
   server-side (`redeem_my_invites`); the collection appears with no code entry.
   (If already a member from step 3, this is a no-op — invites never downgrade an
   existing tier.)

### 5. Promote to **modify** (admin)
1. Collaboration → roster → `user@…` role select → **Editor (modify)**.
   📸 `06-promote-to-editor.png`
2. **Verify:** the invitee can now **edit** notes in “Team Space”; edits sync back
   to the admin's window. 📸 `07-invitee-can-edit.png`

### 6. Request to join another collection (invitee → admin)
1. Admin creates a second restricted collection “Ops”.
2. Invitee: Pro pill → **Invitations** → **Request to join a collection** → paste
   the “Ops” collection id → **Request**. “Request sent” shown.
3. Admin: open “Ops” → Collaboration → **Join requests** → the request from
   `user@…` is listed. Choose role **Viewer** → **Approve**.
   📸 `08-approve-request.png`
4. **Verify:** the invitee gains readOnly access to “Ops”.

### 7. Last-admin protection (admin)
1. In a collection where `demo@…` is the **only** admin, try to (a) change your own
   role away from Admin, or (b) remove yourself.
2. **Verify:** blocked with **“You can't remove or demote the last admin of this
   collection.”** 📸 `09-last-admin-blocked.png`

### 8. Revoke access + local wipe (admin → invitee)
1. Collaboration → roster → `user@…` → **Remove** → **Confirm remove**.
   📸 `10-remove-member.png`
2. **Verify (invitee window):** “Team Space” disappears from the sidebar and its
   notes are wiped locally (the daemon's `lost` path); the invitee can no longer
   read or write it. 📸 `11-invitee-wiped.png`

### 9. Revoke a pending invite (admin)
1. Create another code invite, then **Revoke** it from the pending list before
   it's redeemed.
2. **Verify:** redeeming that code afterwards fails with “invalid or expired invite
   code”.

---

## Acceptance matrix (what this proves)

| Capability | Step | ADR-037 gate |
|---|---|---|
| Restrict collection | 1 | `enforce_restriction_admin` / `auto_admin_on_restrict` |
| Invite by code + redeem | 2–3 | `create_invite` / `accept_invite` |
| Invite by email + auto-redeem | 4 | `create_invite(email)` / `redeem_my_invites` |
| readOnly cannot write | 3–4 | `user_can_write_node` |
| Promote to modify → can write | 5 | `set_member` |
| Request-to-join → approve | 6 | `request_join` / `approve_request` |
| Last-admin protection | 7 | `enforce_last_admin` |
| Remove → local wipe | 8 | `remove_member` + daemon `lost` path |
| Revoke pending invite | 9 | `revoke_invite` |

All roster/role/invite/request operations run through the daemon gRPC surface
(`pro_*` Tauri commands → `CloudSyncService`), which forwards the signed-in JWT so
every gate above is enforced **server-side** — the UI adds no authority of its own.

## Sign-off

- [ ] Steps 0–9 pass on `tenant_demo` via the UI, two accounts.
- [ ] Screenshots captured under `docs/img/membership-ui/`.
- [ ] Community build spot-check: the same build with no Pro daemon shows **no**
      Collaboration tab and **no** Invitations item (membership UI is Pro-gated).

//! JWT claim decoding for the signed-in identity display and the bind step
//! (never authorization). The explicit bind itself lives in `bind.rs`.

/// Decode the `sub` (subject = Supabase user uid) claim from a JWT without
/// verifying the signature — the token already passed GoTrue and drives RLS;
/// we only need the uid it asserts. Returns `None` if the token is malformed.
/// Decode a string claim from a JWT payload. Unverified — GoTrue already signed
/// the token; the daemon only reads non-authoritative fields (`sub`, `email`) for
/// identity display / binding, never for an authorization decision (RLS does that
/// server-side against the verified token).
fn jwt_claim(jwt: &str, key: &str) -> Option<String> {
    use base64::Engine as _;
    let payload_b64 = jwt.split('.').nth(1)?;
    // Trust boundary: the payload is decoded WITHOUT verifying the JWT signature.
    // This is safe ONLY because the token is the daemon's own GoTrue-minted access
    // token — Supabase re-verifies its signature server-side on every request, so a
    // forged/tampered claim cannot grant cloud access; the worst it could do is
    // mislabel the LOCAL person↔uid map (identity display / bind), never widen
    // authorization. If a CLIENT-supplied JWT ever flows through this path, verify it
    // against the GoTrue JWKS before trusting any claim here.
    // JWT payloads are base64url; GoTrue emits them unpadded, but tolerate both.
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(payload_b64))
        .ok()?;
    let claims: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    claims.get(key).and_then(|v| v.as_str()).map(str::to_string)
}

/// The Supabase user id (`sub`) — the stable identity key for `auth_identities`.
pub fn jwt_subject(jwt: &str) -> Option<String> {
    jwt_claim(jwt, "sub")
}

/// The signed-in user's email (`email` claim), for the "signed in as <email>"
/// affordance (S6). `None` if absent or empty.
pub fn jwt_email(jwt: &str) -> Option<String> {
    jwt_claim(jwt, "email").filter(|s| !s.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodespace_sync::state::SyncStateManager;

    #[test]
    fn jwt_subject_decodes_sub_claim() {
        use base64::Engine as _;
        // header.payload.signature; payload = base64url({"sub":"...","role":"authenticated"}).
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"sub":"11111111-2222-3333-4444-555555555555","role":"authenticated"}"#);
        let jwt = format!("hdr.{payload}.sig");
        assert_eq!(
            jwt_subject(&jwt).as_deref(),
            Some("11111111-2222-3333-4444-555555555555")
        );
    }

    #[test]
    fn jwt_subject_rejects_malformed() {
        assert_eq!(jwt_subject("not-a-jwt"), None); // no second segment
        assert_eq!(jwt_subject("a.@@@.c"), None); // payload not base64
        assert_eq!(jwt_subject("hdr.e30.sig"), None); // payload {} has no `sub`
    }

    #[test]
    fn jwt_email_decodes_email_claim() {
        use base64::Engine as _;
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"sub":"u1","email":"mayank@nodespace.dev","role":"authenticated"}"#);
        assert_eq!(
            jwt_email(&format!("hdr.{payload}.sig")).as_deref(),
            Some("mayank@nodespace.dev")
        );
        // No `email` claim → None (UI shows nothing rather than an empty affordance).
        let no_email = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"sub":"u1"}"#);
        assert_eq!(jwt_email(&format!("hdr.{no_email}.sig")), None);
        assert_eq!(jwt_email("not-a-jwt"), None);
    }

    /// A later sign-in is told apart by the account the database is bound for: the
    /// same uid is the same account, another uid is not. A sign-out ends the
    /// session's person but keeps that account (it belongs to the binding), so the
    /// comparison still holds after it; only an unbind forgets the account.
    #[test]
    fn a_sign_in_is_told_apart_by_the_bound_account_across_a_sign_out() {
        let dir = tempfile::tempdir().unwrap();
        let mut st = SyncStateManager::load(dir.path().join("state.json")).unwrap();
        st.set_bound_person_id("person-prev", "uid-prev");
        assert_eq!(st.account_uid(), Some("uid-prev"));
        assert_ne!(st.account_uid(), Some("uid-new"));
        st.clear_bound_person_id();
        assert!(st.bound_person_id().is_none());
        assert_eq!(
            st.account_uid(),
            Some("uid-prev"),
            "a sign-out keeps the account"
        );
        st.clear_workspace_binding();
        assert_eq!(st.account_uid(), None, "an unbind forgets it");
    }
}

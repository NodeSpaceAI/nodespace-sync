//! Auth integration for the sync service (Supabase Auth / GoTrue, ADR-036).
//!
//! The user JWT that drives Postgres RLS is obtained either via the production
//! Worker-brokered OAuth PKCE flow (handled daemon-side) or the password grant
//! ([`supabase::sign_in_password`]); the refresh loop ([`refresh`]) keeps it
//! fresh. (The old SurrealDB `db.signin` dev path was removed with the SurrealDB
//! surface in T19.)

/// Supabase Auth (GoTrue) sign-in for the ADR-036 migration: the password grant
/// the slice and the orchestrator authenticate through.
pub mod supabase;

/// JWT-refresh loop (T9): keeps the shared access-token bus fresh past the
/// ~60-minute access-token lifetime so the pull/push identity never expires.
pub mod refresh;

/// Does this failure text say the cloud refused the request because the access token
/// expired (HTTP 401 with PostgREST's `PGRST303` or its "JWT expired" message; `PGRST301`
/// is a token that is invalid for another reason and does not count)? Matched on the rendered error chain: the request layers carry the status
/// and body in their messages, not in a typed error.
pub fn says_jwt_expired(text: &str) -> bool {
    text.contains("HTTP 401") && (text.contains("JWT expired") || text.contains("PGRST303"))
}

#[cfg(test)]
mod expired_tests {
    use super::says_jwt_expired;

    #[test]
    fn only_a_401_that_names_an_expired_token_counts() {
        let expired = r#"HTTP 401: {"code":"PGRST303","message":"JWT expired"}"#;
        assert!(says_jwt_expired(expired));
        assert!(says_jwt_expired(&format!(
            "the cloud refused (HTTP 401): {expired}"
        )));
        assert!(!says_jwt_expired(r#"HTTP 403: {"code":"42501"}"#));
        assert!(!says_jwt_expired("HTTP 401: invalid API key"));
        assert!(!says_jwt_expired(r#"HTTP 503: {"message":"JWT expired"}"#));
        // A token that is invalid for another reason, and a 401 that is not about a token.
        assert!(!says_jwt_expired(
            r#"HTTP 401: {"code":"PGRST301","message":"JWSError"}"#
        ));
        assert!(!says_jwt_expired("request 4010 failed: HTTP 503"));
    }
}

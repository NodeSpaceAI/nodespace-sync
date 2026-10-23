//! Supabase Auth — password grant.
//!
//! Minimal email/password → JWT sign-in against Supabase Auth (GoTrue), the
//! Supabase analogue of the SurrealDB [`super::dev`] signin. The returned
//! `access_token` is the user JWT that drives Postgres RLS for both the pull
//! ([`crate::pull::realtime`] `phx_join`) and push
//! ([`crate::push::postgrest`] `Authorization`) paths.
//!
//! Scope (validation slice / M1): just the password grant, enough to sign the
//! seeded `tenant_demo` users in. The full auth broker (PKCE, refresh, OAuth) is
//! the cloud-side T13 work; this is a forward seed of that surface, not its
//! replacement.

use std::time::Duration;

use anyhow::{bail, Context, Result};
use serde::Deserialize;

/// A non-success answer to a refresh grant, kept typed so the caller can tell a
/// dead refresh token (`400`/`401`) from "slow down" (`429`, with `Retry-After`)
/// or an outage (`5xx`) without parsing the message.
#[derive(Debug, thiserror::Error)]
#[error("supabase auth: refresh failed ({status}): {body}")]
pub struct RefreshRejected {
    pub status: reqwest::StatusCode,
    /// Raw `Retry-After` header value, if the server sent one.
    pub retry_after: Option<String>,
    pub body: String,
}

/// A successful Supabase Auth token response (the fields the sync paths use).
#[derive(Clone, Deserialize)]
pub struct SupabaseSession {
    /// The user JWT — carried in `phx_join` (pull) and `Authorization` (push).
    pub access_token: String,
    /// Refresh token for the eventual JWT-refresh loop (T9/T13). Captured now so
    /// callers don't have to re-parse the response later.
    #[serde(default)]
    pub refresh_token: Option<String>,
    /// Lifetime in seconds (typically 3600). Informational for the slice.
    #[serde(default)]
    pub expires_in: Option<i64>,
}

/// Tokens never reach a log through `{:?}`: only whether they are present.
impl std::fmt::Debug for SupabaseSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SupabaseSession")
            .field("access_token", &"<redacted>")
            .field(
                "refresh_token",
                &self.refresh_token.as_ref().map(|_| "<redacted>"),
            )
            .field("expires_in", &self.expires_in)
            .finish()
    }
}

/// Sign in with email + password via `POST /auth/v1/token?grant_type=password`.
///
/// `base_url` is the project URL (e.g. `https://abc.supabase.co`); `anon_key` is
/// the project anon/publishable key (the `apikey` header GoTrue requires).
pub async fn sign_in_password(
    base_url: &str,
    anon_key: &str,
    email: &str,
    password: &str,
) -> Result<SupabaseSession> {
    let url = format!(
        "{}/auth/v1/token?grant_type=password",
        base_url.trim_end_matches('/')
    );
    // Bound the request the same way the refresh path does: a hung auth endpoint
    // must not block sign-in forever. Uses the refresh timeout so both legs of the
    // token lifecycle fail fast identically.
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .context("supabase auth: build HTTP client")?;
    let resp = http
        .post(&url)
        .header("apikey", anon_key)
        .header("Content-Type", "application/json")
        .json(&serde_json::json!({ "email": email, "password": password }))
        .send()
        .await
        .context("supabase auth: password grant request")?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        // GoTrue returns the failure reason in the body (e.g. invalid grant);
        // surface it rather than a bare status so a bad seed is debuggable.
        bail!("supabase auth: sign-in failed ({status}): {body}");
    }
    serde_json::from_str(&body).context("supabase auth: decode token response")
}

/// Exchange a refresh token for a fresh session via
/// `POST /auth/v1/token?grant_type=refresh_token`.
///
/// GoTrue rotates the refresh token on every call, so the returned
/// [`SupabaseSession`] carries a *new* `refresh_token` that the caller must use
/// for the next refresh — replaying the old one fails. Drives the JWT-refresh
/// loop ([`super::refresh`]) that keeps the pull/push identity alive past the
/// ~60-minute access-token lifetime (T9).
///
/// Takes a shared `http` client so the caller can configure a request timeout
/// once — a hung refresh must not stall the refresh loop indefinitely.
pub async fn refresh_session(
    http: &reqwest::Client,
    base_url: &str,
    anon_key: &str,
    refresh_token: &str,
) -> Result<SupabaseSession> {
    let url = format!(
        "{}/auth/v1/token?grant_type=refresh_token",
        base_url.trim_end_matches('/')
    );
    let resp = http
        .post(&url)
        .header("apikey", anon_key)
        .header("Content-Type", "application/json")
        .json(&serde_json::json!({ "refresh_token": refresh_token }))
        .send()
        .await
        .context("supabase auth: refresh request")?;
    let status = resp.status();
    let retry_after = resp
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(RefreshRejected {
            status,
            retry_after,
            body,
        }
        .into());
    }
    serde_json::from_str(&body).context("supabase auth: decode refresh response")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_token_response_with_optional_fields() {
        let body = r#"{"access_token":"jwt-abc","refresh_token":"r1","expires_in":3600,"token_type":"bearer"}"#;
        let s: SupabaseSession = serde_json::from_str(body).unwrap();
        assert_eq!(s.access_token, "jwt-abc");
        assert_eq!(s.refresh_token.as_deref(), Some("r1"));
        assert_eq!(s.expires_in, Some(3600));
    }

    #[test]
    fn decodes_minimal_token_response() {
        // Only access_token is load-bearing; the rest must default cleanly.
        let s: SupabaseSession = serde_json::from_str(r#"{"access_token":"only"}"#).unwrap();
        assert_eq!(s.access_token, "only");
        assert!(s.refresh_token.is_none());
        assert!(s.expires_in.is_none());
    }

    #[test]
    fn debug_output_never_carries_the_tokens() {
        let s: SupabaseSession = serde_json::from_str(
            r#"{"access_token":"secret-access","refresh_token":"secret-refresh"}"#,
        )
        .unwrap();
        let shown = format!("{s:?}");
        assert!(
            !shown.contains("secret-access") && !shown.contains("secret-refresh"),
            "{shown}"
        );
    }
}

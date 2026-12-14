//! Sign-in helper shared by the examples.
//!
//! The examples run against a seeded test project, so they sign in with an
//! email and password. That grant lives here, not in the `nodespace_sync`
//! library, which offers only the provider sign-in.

// Each example uses a subset of this module.
#![allow(dead_code)]

use std::time::Duration;

use anyhow::{bail, Context, Result};
use nodespace_sync::auth::supabase::SupabaseSession;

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
    // A hung auth endpoint must not block sign-in forever.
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
        // GoTrue returns the failure reason in the body; surface it rather than
        // a bare status so a bad seed is debuggable.
        bail!("supabase auth: sign-in failed ({status}): {body}");
    }
    serde_json::from_str(&body).context("supabase auth: decode token response")
}

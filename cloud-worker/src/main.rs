//! Brokered OAuth PKCE auth server for NodeSpace Pro.
//!
//! ## Flow (RFC 7636-shaped, simplified for one-Worker-one-tenant)
//!
//! 1. Client picks a random `code_verifier`, computes
//!    `code_challenge = BASE64URL(SHA256(verifier))`, generates a
//!    random `state`, and opens the user's browser to
//!    `GET /authorize?...&code_challenge=…&state=…&redirect_uri=…`.
//! 2. The Worker renders a minimal HTML login form. The user enters
//!    email + password and submits.
//! 3. The Worker calls `nodespace_sync::auth::dev::signup_or_signin`
//!    against the configured SurrealDB endpoint, obtaining a JWT.
//! 4. The Worker stores `{ code, code_challenge, jwt, expires_at }`
//!    in an in-memory map keyed by a freshly-minted `code`, then
//!    302-redirects the browser to
//!    `redirect_uri?code=<code>&state=<state>`.
//! 5. Client (Tauri side, via its localhost listener) receives the
//!    code, then POSTs `{ code, code_verifier }` to `/token`.
//! 6. Worker verifies `SHA256(verifier) == challenge` and returns
//!    the JWT in a JSON response. The entry is consumed (single-use).
//!
//! No refresh tokens in this demo form — JWTs are short-lived but
//! the user just re-runs the flow when they expire. Production
//! would add `/refresh`.
//!
//! ## What this is NOT
//!
//! - Not a real IdP. There's no consent screen, no account creation
//!   flow beyond "sign in or sign up via dev-auth", no MFA.
//! - Not HTTPS-terminated. Bind only on `127.0.0.1` or behind a
//!   trusted reverse proxy.
//! - Not multi-tenant. One namespace + database per Worker process.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::Result;
use axum::extract::{Query, State};
use axum::http::{header, StatusCode};
use axum::response::{Html, IntoResponse, Redirect};
use axum::routing::{get, post};
use axum::{Form, Json, Router};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use clap::Parser;
use nodespace_sync::auth::dev::{signup_or_signin, DevAuthConfig};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use surrealdb::engine::any;
use tokio::sync::Mutex;
use tower_http::cors::{Any as CorsAny, CorsLayer};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug, Clone)]
#[command(name = "cloud-worker", about = "NodeSpace Pro PKCE auth Worker")]
struct Args {
    /// HTTP bind address.
    #[arg(long, env = "WORKER_BIND", default_value = "127.0.0.1:8787")]
    bind: SocketAddr,
    /// Upstream SurrealDB WebSocket endpoint used to broker signin.
    #[arg(
        long,
        env = "WORKER_DB_ENDPOINT",
        default_value = "ws://127.0.0.1:8001"
    )]
    db_endpoint: String,
    /// Cloud namespace.
    #[arg(long, env = "WORKER_NAMESPACE", default_value = "nodespace_demo")]
    namespace: String,
    /// Cloud database.
    #[arg(long, env = "WORKER_DATABASE", default_value = "main")]
    database: String,
    /// `held_tags` applied to the `person` row on first signup
    /// (comma-separated). Determines which collections the user
    /// can see. The Pro app picks the first `:owner` tag as the
    /// default collection.
    #[arg(
        long,
        env = "WORKER_HELD_TAGS",
        default_value = "col:demo:owner",
        value_delimiter = ','
    )]
    held_tags: Vec<String>,
    /// How long an issued `code` is valid before /token must consume
    /// it (seconds). Single-use either way.
    #[arg(long, env = "WORKER_CODE_TTL_SECS", default_value_t = 120)]
    code_ttl_secs: u64,
}

/// In-flight authorization code. Single-use, TTL-capped.
#[derive(Debug, Clone)]
struct PendingCode {
    code_challenge: String,
    jwt: String,
    expires_at: SystemTime,
}

#[derive(Clone)]
struct AppState {
    args: Args,
    pending: Arc<Mutex<HashMap<String, PendingCode>>>,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let args = Args::parse();
    info!(
        bind = %args.bind,
        db = %args.db_endpoint,
        namespace = %args.namespace,
        "cloud-worker: starting"
    );

    let state = AppState {
        args: args.clone(),
        pending: Arc::new(Mutex::new(HashMap::new())),
    };

    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/authorize", get(authorize_form).post(authorize_submit))
        .route("/token", post(token_exchange))
        .with_state(state)
        .layer(
            CorsLayer::new()
                .allow_origin(CorsAny)
                .allow_methods(CorsAny)
                .allow_headers(CorsAny),
        );

    let listener = tokio::net::TcpListener::bind(args.bind).await?;
    info!("cloud-worker: listening on http://{}", args.bind);
    axum::serve(listener, app).await?;
    Ok(())
}

async fn healthz() -> &'static str {
    "ok"
}

// --- GET /authorize -------------------------------------------------

#[derive(Debug, Deserialize)]
struct AuthorizeParams {
    response_type: Option<String>,
    code_challenge: String,
    /// Only S256 is supported; sent for forward compatibility.
    code_challenge_method: Option<String>,
    redirect_uri: String,
    state: String,
}

async fn authorize_form(Query(p): Query<AuthorizeParams>) -> impl IntoResponse {
    if let Some(method) = p.code_challenge_method.as_deref() {
        if method != "S256" {
            return (
                StatusCode::BAD_REQUEST,
                Html(format!(
                    "<h1>Unsupported code_challenge_method: {method}</h1>"
                )),
            )
                .into_response();
        }
    }
    if p.response_type.as_deref().is_some_and(|r| r != "code") {
        return (
            StatusCode::BAD_REQUEST,
            Html("<h1>response_type must be 'code'</h1>".to_string()),
        )
            .into_response();
    }
    Html(render_login_form(
        &p.code_challenge,
        &p.redirect_uri,
        &p.state,
    ))
    .into_response()
}

fn render_login_form(code_challenge: &str, redirect_uri: &str, state: &str) -> String {
    format!(
        r#"<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>NodeSpace Pro — Sign in</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, sans-serif; max-width: 380px; margin: 80px auto; padding: 0 24px; color: #1a1a1a; }}
  h1 {{ font-size: 20px; margin-bottom: 4px; }}
  p {{ color: #6b7280; margin-top: 0; font-size: 14px; }}
  form {{ margin-top: 28px; display: flex; flex-direction: column; gap: 12px; }}
  label {{ font-size: 13px; font-weight: 500; color: #374151; }}
  input {{ padding: 10px 12px; border: 1px solid #d1d5db; border-radius: 6px; font-size: 15px; }}
  input:focus {{ outline: 2px solid #2563eb; outline-offset: -1px; border-color: transparent; }}
  button {{ margin-top: 8px; padding: 10px 16px; border: 0; border-radius: 6px; background: #2563eb; color: white; font-weight: 600; font-size: 15px; cursor: pointer; }}
  button:hover {{ background: #1d4ed8; }}
  .meta {{ margin-top: 24px; font-size: 12px; color: #9ca3af; }}
</style></head>
<body>
  <h1>Sign in to NodeSpace Pro</h1>
  <p>New emails are auto-provisioned. Use any password to test.</p>
  <form method="POST" action="/authorize">
    <input type="hidden" name="code_challenge" value="{cc}" />
    <input type="hidden" name="redirect_uri" value="{ru}" />
    <input type="hidden" name="state" value="{st}" />
    <label for="email">Email</label>
    <input type="email" id="email" name="email" required autofocus />
    <label for="password">Password</label>
    <input type="password" id="password" name="password" required />
    <button type="submit">Sign in</button>
  </form>
  <div class="meta">Brokered by nodespace-cloud-worker · dev mode</div>
</body></html>"#,
        cc = html_escape(code_challenge),
        ru = html_escape(redirect_uri),
        st = html_escape(state),
    )
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

// --- POST /authorize ------------------------------------------------

#[derive(Debug, Deserialize)]
struct AuthorizeSubmit {
    email: String,
    password: String,
    code_challenge: String,
    redirect_uri: String,
    state: String,
}

async fn authorize_submit(
    State(state): State<AppState>,
    Form(f): Form<AuthorizeSubmit>,
) -> impl IntoResponse {
    match broker_signin(&state.args, &f.email, &f.password).await {
        Ok(jwt) => {
            let code = mint_code();
            let pending = PendingCode {
                code_challenge: f.code_challenge,
                jwt,
                expires_at: SystemTime::now() + Duration::from_secs(state.args.code_ttl_secs),
            };
            state.pending.lock().await.insert(code.clone(), pending);
            let url = format!(
                "{}?code={}&state={}",
                f.redirect_uri,
                urlencoding(&code),
                urlencoding(&f.state)
            );
            Redirect::to(&url).into_response()
        }
        Err(e) => {
            warn!(email = %f.email, error = %e, "broker_signin failed");
            (
                StatusCode::UNAUTHORIZED,
                Html(format!(
                    "<h1>Sign-in failed</h1><p>{}</p><p><a href=\"javascript:history.back()\">Back</a></p>",
                    html_escape(&e.to_string())
                )),
            )
                .into_response()
        }
    }
}

/// Broker the SurrealDB record-access signin. Establishes a fresh
/// short-lived `Surreal<Any>` handle, calls `signup_or_signin`, and
/// returns the resulting JWT as a string. The Worker does NOT cache
/// these handles — every signin opens a fresh connection. Cheap on
/// localhost; for prod a small pool would be appropriate.
async fn broker_signin(args: &Args, email: &str, password: &str) -> Result<String> {
    let db = any::connect(&args.db_endpoint).await?;
    db.use_ns(&args.namespace).use_db(&args.database).await?;
    let token = signup_or_signin(
        &db,
        &DevAuthConfig {
            email: email.to_string(),
            password: password.to_string(),
            held_tags: args.held_tags.clone(),
            access: "user_access".into(),
            namespace: args.namespace.clone(),
            database: args.database.clone(),
        },
    )
    .await?;
    // `Token` is `surrealdb::opt::auth::Jwt`; into_insecure_token exposes
    // the raw string we hand to the client. The client uses it as the
    // bearer for `db.authenticate(...)`.
    Ok(token.access.into_insecure_token())
}

// --- POST /token ----------------------------------------------------

#[derive(Debug, Deserialize)]
struct TokenRequest {
    code: String,
    code_verifier: String,
}

#[derive(Debug, Serialize)]
struct TokenResponse {
    access_token: String,
    token_type: &'static str,
    expires_in: u64,
}

async fn token_exchange(
    State(state): State<AppState>,
    Json(req): Json<TokenRequest>,
) -> impl IntoResponse {
    let pending = {
        let mut map = state.pending.lock().await;
        map.remove(&req.code)
    };
    let pending = match pending {
        Some(p) => p,
        None => return error_json(StatusCode::BAD_REQUEST, "invalid_grant", "unknown code"),
    };
    if SystemTime::now() > pending.expires_at {
        return error_json(StatusCode::BAD_REQUEST, "invalid_grant", "code expired");
    }
    if !verify_pkce(&req.code_verifier, &pending.code_challenge) {
        return error_json(
            StatusCode::BAD_REQUEST,
            "invalid_grant",
            "verifier does not match challenge",
        );
    }
    // 5min default — long enough for the demo, short enough to
    // exercise refresh once it lands.
    let body = TokenResponse {
        access_token: pending.jwt,
        token_type: "Bearer",
        expires_in: 300,
    };
    (StatusCode::OK, Json(body)).into_response()
}

fn error_json(status: StatusCode, error: &'static str, msg: &str) -> axum::response::Response {
    let payload = serde_json::json!({
        "error": error,
        "error_description": msg,
    });
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        payload.to_string(),
    )
        .into_response()
}

/// PKCE S256 verification: `BASE64URL(SHA256(verifier)) == challenge`.
fn verify_pkce(verifier: &str, challenge: &str) -> bool {
    let digest = Sha256::digest(verifier.as_bytes());
    let encoded = URL_SAFE_NO_PAD.encode(digest);
    encoded == challenge
}

/// Mint a fresh authorization code. UUID v4 + URL-safe encoding.
fn mint_code() -> String {
    use rand::RngCore;
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

fn urlencoding(s: &str) -> String {
    url::form_urlencoded::byte_serialize(s.as_bytes()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pkce_verify_matches_known_pair() {
        // Known-good PKCE pair (RFC 7636 § Appendix B).
        let verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
        let challenge = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
        assert!(verify_pkce(verifier, challenge));
    }

    #[test]
    fn pkce_verify_rejects_wrong_verifier() {
        assert!(!verify_pkce(
            "not-the-verifier",
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        ));
    }

    #[test]
    fn html_escape_protects_injection() {
        let raw = r#"<script>alert(1)</script>&"'"#;
        let escaped = html_escape(raw);
        assert!(!escaped.contains('<'));
        assert!(!escaped.contains('>'));
        assert!(!escaped.contains('"'));
        assert!(!escaped.contains('\''));
    }

    #[test]
    fn mint_code_produces_url_safe_unique_codes() {
        let a = mint_code();
        let b = mint_code();
        assert_ne!(a, b);
        // URL_SAFE_NO_PAD output: only [A-Za-z0-9_-]
        assert!(a
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'));
    }
}

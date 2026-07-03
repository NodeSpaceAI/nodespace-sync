//! OAuth PKCE client. Ported from
//! `archive/pro-app-monday/src-tauri/src/auth.rs` — the primitives
//! are identical (RFC 7636 S256, localhost callback listener,
//! `/token` exchange); only the trigger surface moves from a Tauri
//! command to the `InitiateOAuth` gRPC handler.

use anyhow::{anyhow, bail, Context, Result};
use base64::Engine;
use rand::RngCore;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

pub struct Pkce {
    pub worker_url: String,
    pub user_hint: String,
    pub timeout: Duration,
    /// Social OAuth provider to sign in with (e.g. `"google"`). Empty =
    /// the Worker-brokered email/password flow (the default).
    pub provider: String,
    /// Supabase project URL. Used only by the direct-provider flow
    /// (`provider` non-empty) to reach GoTrue's `/authorize` + `/token`.
    pub supabase_url: String,
    /// Supabase anon/publishable key — the `apikey` GoTrue's
    /// `grant_type=pkce` token exchange requires.
    pub anon_key: String,
}

pub struct PkceOutcome {
    pub jwt: String,
    /// Refresh token if the Worker `/token` response carried one.
    /// Today's happy-path Worker omits this — the refresh primitive
    /// in [`super::refresh`] surfaces `ReauthRequired` when refresh
    /// is needed and the token is absent. Becomes functional the
    /// moment the Worker grows the grant.
    pub refresh_token: Option<String>,
    /// Seconds until the access token expires. Absent on Workers
    /// that don't surface it — callers fall back to a conservative
    /// default when computing `expires_at`.
    pub expires_in: Option<i64>,
}

impl Pkce {
    pub async fn run(&self) -> Result<PkceOutcome> {
        if self.provider.is_empty() {
            self.run_worker().await
        } else {
            self.run_provider().await
        }
    }

    /// Worker-brokered email/password PKCE flow (the default). The Worker
    /// renders the login form, brokers the Supabase password grant, and
    /// hands an authorization code back to our loopback.
    async fn run_worker(&self) -> Result<PkceOutcome> {
        let verifier = generate_verifier();
        let challenge = challenge_from_verifier(&verifier);
        let state = random_b64(16);

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .context("bind localhost callback listener")?;
        let port = listener.local_addr()?.port();
        let redirect_uri = format!("http://127.0.0.1:{port}/cb");

        let authorize = build_authorize_url(
            &self.worker_url,
            &challenge,
            &state,
            &redirect_uri,
            &self.user_hint,
        )?;
        tracing::info!(url = %authorize, "PKCE: opening browser");
        if let Err(e) = webbrowser_open(&authorize) {
            tracing::warn!(error = %e, "could not open browser automatically; user must visit URL manually");
            eprintln!("Open this URL to sign in:\n  {authorize}");
        }

        let (code, returned_state) = tokio::time::timeout(self.timeout, accept_callback(&listener))
            .await
            .map_err(|_| anyhow!("PKCE callback timed out"))??;
        if returned_state != state {
            bail!("PKCE state mismatch");
        }

        let resp = exchange_code(&self.worker_url, &code, &verifier, &redirect_uri).await?;
        Ok(PkceOutcome {
            jwt: resp.access_token,
            refresh_token: resp.refresh_token,
            expires_in: resp.expires_in,
        })
    }

    /// Direct Supabase GoTrue social-provider OAuth (PKCE). GoTrue holds
    /// our `code_challenge` server-side, drives the provider (Google)
    /// round-trip, and redirects an authorization code back to our
    /// loopback; we exchange it via `grant_type=pkce` — which, unlike the
    /// Worker's password grant, returns a real refresh token.
    ///
    /// GoTrue only redirects to a `redirect_to` in the project's
    /// `uri_allow_list`, so the callback listener uses a fixed registered
    /// port rather than the Worker flow's ephemeral one.
    async fn run_provider(&self) -> Result<PkceOutcome> {
        let verifier = generate_verifier();
        let challenge = challenge_from_verifier(&verifier);

        let (listener, port) = bind_provider_callback().await?;
        let redirect_uri = format!("http://127.0.0.1:{port}/cb");

        let authorize = build_provider_authorize_url(
            &self.supabase_url,
            &self.provider,
            &challenge,
            &redirect_uri,
        )?;
        tracing::info!(url = %authorize, provider = %self.provider, "PKCE(provider): opening browser");
        if let Err(e) = webbrowser_open(&authorize) {
            tracing::warn!(error = %e, "could not open browser automatically; user must visit URL manually");
            eprintln!("Open this URL to sign in:\n  {authorize}");
        }

        // GoTrue's PKCE redirect carries only `?code=` (no round-tripped
        // `state`), so — unlike the Worker flow — there's no state to
        // verify; the single-shot loopback listener plus PKCE bind the
        // exchange.
        let code = tokio::time::timeout(self.timeout, accept_callback_code(&listener))
            .await
            .map_err(|_| anyhow!("PKCE callback timed out"))??;

        let resp = exchange_pkce_code(&self.supabase_url, &self.anon_key, &code, &verifier).await?;
        Ok(PkceOutcome {
            jwt: resp.access_token,
            refresh_token: resp.refresh_token,
            expires_in: resp.expires_in,
        })
    }
}

/// Loopback ports registered in the project's `uri_allow_list` for the
/// direct-provider callback. GoTrue refuses to redirect to an
/// unregistered `redirect_to`, so we can't use an ephemeral port here —
/// try this fixed set in order and take the first free one.
const PROVIDER_CALLBACK_PORTS: [u16; 3] = [47100, 47101, 47102];

async fn bind_provider_callback() -> Result<(TcpListener, u16)> {
    for port in PROVIDER_CALLBACK_PORTS {
        match TcpListener::bind(("127.0.0.1", port)).await {
            Ok(listener) => return Ok((listener, port)),
            Err(e) => {
                tracing::debug!(port, error = %e, "provider callback port busy, trying next")
            }
        }
    }
    bail!(
        "no free loopback callback port in {PROVIDER_CALLBACK_PORTS:?} — \
         close another in-progress sign-in and retry"
    )
}

fn build_provider_authorize_url(
    supabase_url: &str,
    provider: &str,
    challenge: &str,
    redirect_uri: &str,
) -> Result<String> {
    let mut url = url::Url::parse(supabase_url).context("parse supabase_url")?;
    url.path_segments_mut()
        .map_err(|_| anyhow!("supabase_url cannot be base"))?
        .extend(["auth", "v1", "authorize"]);
    url.query_pairs_mut()
        .append_pair("provider", provider)
        .append_pair("redirect_to", redirect_uri)
        .append_pair("code_challenge", challenge)
        .append_pair("code_challenge_method", "s256");
    Ok(url.to_string())
}

async fn exchange_pkce_code(
    supabase_url: &str,
    anon_key: &str,
    code: &str,
    verifier: &str,
) -> Result<TokenResponse> {
    let url = format!(
        "{}/auth/v1/token?grant_type=pkce",
        supabase_url.trim_end_matches('/')
    );
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()?;
    let resp = client
        .post(&url)
        .header("apikey", anon_key)
        .header("Authorization", format!("Bearer {anon_key}"))
        .json(&serde_json::json!({
            "auth_code": code,
            "code_verifier": verifier,
        }))
        .send()
        .await
        .context("POST /auth/v1/token?grant_type=pkce")?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!("GoTrue /token (pkce) returned {status}: {body}");
    }
    resp.json().await.context("decode GoTrue /token response")
}

fn build_authorize_url(
    worker_url: &str,
    challenge: &str,
    state: &str,
    redirect_uri: &str,
    user_hint: &str,
) -> Result<String> {
    let mut url = url::Url::parse(worker_url).context("parse worker_url")?;
    url.path_segments_mut()
        .map_err(|_| anyhow!("worker_url cannot be base"))?
        .push("authorize");
    url.query_pairs_mut()
        .append_pair("response_type", "code")
        .append_pair("code_challenge", challenge)
        .append_pair("code_challenge_method", "S256")
        .append_pair("state", state)
        .append_pair("redirect_uri", redirect_uri)
        .append_pair("user_hint", user_hint);
    Ok(url.to_string())
}

/// Accept one request on the loopback listener, reply with a
/// "you can close this window" page, and return the parsed request URL
/// so the caller can pull whatever query params its flow expects.
async fn read_callback_request(listener: &TcpListener) -> Result<url::Url> {
    let (stream, _peer) = listener.accept().await.context("accept callback")?;
    let (read, mut write) = stream.into_split();
    let mut reader = BufReader::new(read);
    let mut request_line = String::new();
    reader
        .read_line(&mut request_line)
        .await
        .context("read request line")?;
    let path = request_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| anyhow!("malformed callback request: {request_line:?}"))?
        .to_string();
    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line).await?;
        if n == 0 || line == "\r\n" || line == "\n" {
            break;
        }
    }

    let body = "<html><body><h2>Signed in.</h2><p>You can close this window.</p></body></html>";
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    let _ = write.write_all(response.as_bytes()).await;
    let _ = write.flush().await;

    url::Url::parse(&format!("http://127.0.0.1{path}")).context("parse callback URL")
}

/// Worker flow: expects the `?code=&state=` pair it minted.
async fn accept_callback(listener: &TcpListener) -> Result<(String, String)> {
    let parsed = read_callback_request(listener).await?;
    let mut code = None;
    let mut state = None;
    for (k, v) in parsed.query_pairs() {
        match k.as_ref() {
            "code" => code = Some(v.into_owned()),
            "state" => state = Some(v.into_owned()),
            "error" => bail!("authorize error: {v}"),
            _ => {}
        }
    }
    Ok((
        code.ok_or_else(|| anyhow!("callback missing code"))?,
        state.ok_or_else(|| anyhow!("callback missing state"))?,
    ))
}

/// Direct-provider flow: GoTrue's PKCE redirect carries `?code=` only.
async fn accept_callback_code(listener: &TcpListener) -> Result<String> {
    let parsed = read_callback_request(listener).await?;
    let mut code = None;
    for (k, v) in parsed.query_pairs() {
        match k.as_ref() {
            "code" => code = Some(v.into_owned()),
            "error" | "error_description" => bail!("provider authorize error: {v}"),
            _ => {}
        }
    }
    code.ok_or_else(|| anyhow!("callback missing code"))
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default)]
    refresh_token: Option<String>,
    #[serde(default)]
    expires_in: Option<i64>,
}

async fn exchange_code(
    worker_url: &str,
    code: &str,
    verifier: &str,
    redirect_uri: &str,
) -> Result<TokenResponse> {
    let url = format!("{}/token", worker_url.trim_end_matches('/'));
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()?;
    let resp = client
        .post(&url)
        .json(&serde_json::json!({
            "grant_type": "authorization_code",
            "code": code,
            "code_verifier": verifier,
            "redirect_uri": redirect_uri,
        }))
        .send()
        .await
        .context("POST /token")?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!("/token returned {status}: {body}");
    }
    resp.json().await.context("decode /token response")
}

fn generate_verifier() -> String {
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn challenge_from_verifier(verifier: &str) -> String {
    let digest = Sha256::digest(verifier.as_bytes());
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(digest)
}

fn random_b64(n: usize) -> String {
    let mut bytes = vec![0u8; n];
    rand::thread_rng().fill_bytes(&mut bytes);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn webbrowser_open(url: &str) -> Result<()> {
    let status = std::process::Command::new("open")
        .arg(url)
        .status()
        .context("spawn `open`")?;
    if !status.success() {
        bail!("`open {url}` exited with {status}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pkce_rfc7636_vector() {
        let verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
        let expected = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
        assert_eq!(challenge_from_verifier(verifier), expected);
    }

    #[test]
    fn provider_authorize_url_targets_gotrue_with_pkce() {
        let url = build_provider_authorize_url(
            "https://abc.supabase.co",
            "google",
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM",
            "http://127.0.0.1:47100/cb",
        )
        .expect("builds");
        let parsed = url::Url::parse(&url).unwrap();
        assert_eq!(parsed.path(), "/auth/v1/authorize");
        let q: std::collections::HashMap<_, _> = parsed.query_pairs().into_owned().collect();
        assert_eq!(q.get("provider").map(String::as_str), Some("google"));
        assert_eq!(
            q.get("redirect_to").map(String::as_str),
            Some("http://127.0.0.1:47100/cb")
        );
        assert_eq!(
            q.get("code_challenge").map(String::as_str),
            Some("E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM")
        );
        // GoTrue expects the lowercase method token.
        assert_eq!(
            q.get("code_challenge_method").map(String::as_str),
            Some("s256")
        );
    }

    #[test]
    fn provider_callback_ports_are_registered_in_allow_list() {
        // These must stay in lockstep with the project's uri_allow_list
        // (`http://127.0.0.1:{47100,47101,47102}/cb`) — GoTrue drops any
        // redirect_to that isn't allow-listed.
        assert_eq!(PROVIDER_CALLBACK_PORTS, [47100, 47101, 47102]);
    }
}

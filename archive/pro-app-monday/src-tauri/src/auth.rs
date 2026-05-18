//! OAuth PKCE client for the cloud-worker.
//!
//! Flow:
//! 1. Generate a random `code_verifier` and SHA-256 `code_challenge` (S256).
//! 2. Bind a one-shot TCP listener on `127.0.0.1:0` for the redirect.
//! 3. Open the worker's `/authorize` URL in the user's browser.
//! 4. Worker brokers `db.signup_or_signin`, stashes the JWT against the
//!    challenge, and 302s back to `http://127.0.0.1:<port>/cb?code=...&state=...`.
//! 5. We exchange `code + code_verifier` at `POST /token`, get the JWT,
//!    return it to the caller.
//!
//! Public clients only — no client secret. RFC 7636.

use anyhow::{anyhow, bail, Context, Result};
use base64::Engine;
use rand::RngCore;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

/// One end-to-end PKCE round-trip. Blocks until the user completes the
/// browser-side login (or `timeout` elapses).
pub struct Pkce {
    pub worker_url: String,
    pub user_hint: String,
    pub timeout: Duration,
}

pub struct PkceOutcome {
    pub jwt: String,
}

impl Pkce {
    pub async fn run(&self) -> Result<PkceOutcome> {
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

        let (code, returned_state) =
            tokio::time::timeout(self.timeout, accept_callback(&listener))
                .await
                .map_err(|_| anyhow!("PKCE callback timed out"))??;
        if returned_state != state {
            bail!("PKCE state mismatch");
        }

        let jwt = exchange_code(&self.worker_url, &code, &verifier, &redirect_uri).await?;
        Ok(PkceOutcome { jwt })
    }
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

async fn accept_callback(listener: &TcpListener) -> Result<(String, String)> {
    let (stream, _peer) = listener.accept().await.context("accept callback")?;
    let (read, mut write) = stream.into_split();
    let mut reader = BufReader::new(read);
    let mut request_line = String::new();
    reader
        .read_line(&mut request_line)
        .await
        .context("read request line")?;
    // request_line: "GET /cb?code=...&state=... HTTP/1.1"
    let path = request_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| anyhow!("malformed callback request: {request_line:?}"))?
        .to_string();
    // Drain the rest of the headers so the client gets a clean response.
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

    let full = format!("http://127.0.0.1{path}");
    let parsed = url::Url::parse(&full).context("parse callback URL")?;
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

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
}

async fn exchange_code(
    worker_url: &str,
    code: &str,
    verifier: &str,
    redirect_uri: &str,
) -> Result<String> {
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
    let parsed: TokenResponse = resp.json().await.context("decode /token response")?;
    Ok(parsed.access_token)
}

fn generate_verifier() -> String {
    // 32 random bytes → 43-char URL-safe-no-pad base64 (within RFC 7636 43..128).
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
    // macOS-only for the demo; we can swap for `open` crate later.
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
        // RFC 7636 Appendix B
        let verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
        let expected = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
        assert_eq!(challenge_from_verifier(verifier), expected);
    }
}

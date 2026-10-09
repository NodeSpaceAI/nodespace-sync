//! Worker PKCE sign-in — a from-scratch RFC 7636 S256 implementation and the
//! daemon's ONLY sign-in path (ADR-096 §3/§4). The daemon generates the code
//! verifier, challenge and state, binds an ephemeral loopback port on
//! `127.0.0.1`, opens the browser on the Worker's `/authorize` page, accepts
//! exactly one `GET /cb?code=&state=` whose state matches, and exchanges the code
//! at the Worker's `POST /token`. The `/token` response names the workspace the
//! code is bound to; the caller binds that workspace and no other. The trigger
//! surface is the `InitiateOAuth` gRPC handler.

use anyhow::{anyhow, bail, Context, Result};
use base64::Engine;
use rand::RngCore;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

/// An authorize URL's query string carries the `user_hint` (the user's email —
/// PII), the `code_challenge`, and the `state` nonce. None are secrets on their
/// own, but the email should not persist in the daemon log. Log only the
/// scheme+host+path so there is still an operational breadcrumb without the
/// query. The full URL is still surfaced to the user on stderr for manual
/// sign-in — that is user-facing, not a persisted log.
fn redacted_authorize_url(authorize: &str) -> String {
    match url::Url::parse(authorize) {
        Ok(u) => format!(
            "{}://{}{}",
            u.scheme(),
            u.host_str().unwrap_or(""),
            u.path()
        ),
        Err(_) => "<authorize-url>".to_string(),
    }
}

/// Fallback when the browser can't be opened automatically. Logs a redacted
/// breadcrumb, then echoes the full authorize URL **only when stderr is an
/// interactive terminal** — a dev running the daemon in the foreground who needs
/// to open it by hand. Under launchd the daemon's stderr is redirected to a
/// persistent log file (not a TTY), and the PKCE flow runs inside the daemon, so
/// the full URL — which carries the `user_hint` email — must never be written
/// there. Without the TTY gate this `eprintln!` would undo `redacted_authorize_url`
/// two lines up and re-leak the PII into the daemon log.
fn announce_manual_signin_url(authorize: &str, open_err: &dyn std::fmt::Display) {
    tracing::warn!(
        error = %open_err,
        url = %redacted_authorize_url(authorize),
        "could not open browser automatically; user must visit the authorize URL manually"
    );
    if std::io::IsTerminal::is_terminal(&std::io::stderr()) {
        eprintln!("Open this URL to sign in:\n  {authorize}");
    }
}

/// A Worker sign-in attempt. `worker_url` is the Worker's base URL, derived by
/// the daemon from `NODESPACED_SYNC_HOST` (never from a request field).
pub struct Pkce {
    pub worker_url: String,
    pub user_hint: String,
    pub timeout: Duration,
}

#[derive(Debug)]
pub struct PkceOutcome {
    pub jwt: String,
    /// Refresh token from the Worker `/token` response (the Supabase session's).
    pub refresh_token: Option<String>,
    /// Seconds until the access token expires. Absent on Workers
    /// that don't surface it — callers fall back to a conservative
    /// default when computing `expires_at`.
    pub expires_in: Option<i64>,
    /// The workspace (tenant schema) the single-use code was bound to in the
    /// browser. The daemon binds exactly this workspace.
    pub workspace: String,
}

/// Whether `schema` is a plausible workspace schema name: `tenant_` followed by
/// lowercase letters, digits or underscores, at most 63 bytes (Postgres'
/// identifier limit). The name becomes a keychain service (`nodespace.<schema>`)
/// and a PostgREST profile header, so a response naming anything else is refused
/// rather than trusted.
pub fn is_valid_tenant_schema(schema: &str) -> bool {
    schema.len() <= 63
        && schema
            .strip_prefix("tenant_")
            .is_some_and(|rest| !rest.is_empty())
        && schema
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

impl Pkce {
    /// The flow with an injectable "open the browser" step, so a test can play the
    /// Worker's sign-in pages against the real loopback listener.
    pub(crate) async fn run_with<F>(&self, open: F) -> Result<PkceOutcome>
    where
        F: FnOnce(&str) -> Result<()>,
    {
        let verifier = generate_verifier();
        let challenge = challenge_from_verifier(&verifier);
        let state = random_b64(16);

        let (listener, port) = bind_callback_listener().await?;
        let redirect_uri = format!("http://127.0.0.1:{port}/cb");

        let authorize = build_authorize_url(
            &self.worker_url,
            &challenge,
            &state,
            &redirect_uri,
            &self.user_hint,
        )?;
        tracing::info!(url = %redacted_authorize_url(&authorize), "PKCE: opening browser");
        open(&authorize)?;

        let code = tokio::time::timeout(self.timeout, accept_callback(&listener, &state))
            .await
            .map_err(|_| anyhow!("PKCE callback timed out"))??;

        let resp = exchange_code(&self.worker_url, &code, &verifier, &redirect_uri).await?;
        let workspace = resp.bound_workspace()?;
        if !is_valid_tenant_schema(workspace) {
            bail!("/token response does not name a valid workspace");
        }
        let workspace = workspace.to_string();
        Ok(PkceOutcome {
            jwt: resp.access_token,
            refresh_token: resp.refresh_token,
            expires_in: resp.expires_in,
            workspace,
        })
    }
}

/// Debug builds only: a fixed sign-in port, so a developer reaching this machine over
/// `ssh -L <port>:127.0.0.1:<port>` can let their own browser's redirect to
/// `http://127.0.0.1:<port>/cb` reach the daemon. Release builds do not read the variable.
#[cfg(debug_assertions)]
const LOOPBACK_PORT_ENV: &str = "NODESPACED_SYNC_LOOPBACK_PORT";

/// The fixed port the environment asks for, if any. An empty value means "not set"; anything
/// that is not a port from 1024 up is an error (never silently ignored: the person would
/// otherwise sign in on a port the tunnel does not forward).
#[cfg(debug_assertions)]
fn fixed_port_from_env(raw: Option<&str>) -> Result<Option<u16>> {
    let Some(raw) = raw.map(str::trim).filter(|r| !r.is_empty()) else {
        return Ok(None);
    };
    match raw.parse::<u16>() {
        Ok(port) if port >= 1024 => Ok(Some(port)),
        _ => bail!("{LOOPBACK_PORT_ENV} must be a port number from 1024 to 65535, got '{raw}'"),
    }
}

/// Bind the callback listener: an ephemeral port on `127.0.0.1` only — never a
/// wildcard address (the callback carries a single-use code). Release builds always
/// use an ephemeral port (a fixed set cannot carry concurrent attempts and is guessable
/// by a page probing for it); a debug build honours `NODESPACED_SYNC_LOOPBACK_PORT`.
async fn bind_callback_listener() -> Result<(TcpListener, u16)> {
    #[cfg(debug_assertions)]
    let fixed = fixed_port_from_env(std::env::var(LOOPBACK_PORT_ENV).ok().as_deref())?;
    #[cfg(not(debug_assertions))]
    let fixed = None;
    bind_callback_listener_on(fixed).await
}

async fn bind_callback_listener_on(fixed: Option<u16>) -> Result<(TcpListener, u16)> {
    let port = fixed.unwrap_or(0);
    let listener = TcpListener::bind(("127.0.0.1", port))
        .await
        .map_err(|e| match fixed {
            Some(port) if e.kind() == std::io::ErrorKind::AddrInUse => anyhow!(
                "the sign-in port {port} on 127.0.0.1 is already in use (another sign-in attempt, or another program); free it or pick another port"
            ),
            Some(port) => anyhow!("could not bind the sign-in port {port} on 127.0.0.1: {e}"),
            None => anyhow::Error::new(e).context("bind localhost callback listener"),
        })?;
    let port = listener.local_addr()?.port();
    Ok((listener, port))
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
    {
        let mut q = url.query_pairs_mut();
        q.append_pair("response_type", "code")
            .append_pair("code_challenge", challenge)
            .append_pair("code_challenge_method", "S256")
            .append_pair("state", state)
            .append_pair("redirect_uri", redirect_uri);
        if !user_hint.is_empty() {
            q.append_pair("user_hint", user_hint);
        }
    }
    Ok(url.to_string())
}

async fn write_http_response<W>(write: &mut W, status: &str, body: &str) -> std::io::Result<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len(),
    );
    write.write_all(response.as_bytes()).await?;
    write.flush().await
}

/// Wait for the genuine redirect on the loopback listener and return its code.
///
/// Only a `GET /cb` (the path exactly, nothing longer) that carries the `state`
/// this attempt sent is the callback. Everything else — a stray localhost probe,
/// a malicious page's `fetch`, a favicon poll, a `/cbx` lookalike, a callback
/// whose state does not match — is answered (`404` / `400`) and the listener
/// keeps accepting, so such a request can neither consume the one-shot callback
/// (a sign-in DoS) nor inject a code from another attempt (login CSRF). A
/// callback that carries the right state and an `error` ends the attempt.
async fn accept_callback(listener: &TcpListener, expected_state: &str) -> Result<String> {
    loop {
        let (stream, _peer) = listener.accept().await.context("accept callback")?;
        let (read, mut write) = stream.into_split();
        // Bounded: a local client that connects and sends nothing (or an endless
        // line) must not stall the real redirect behind it.
        let mut reader = BufReader::new(tokio::io::AsyncReadExt::take(read, 16 * 1024));

        let mut request_line = String::new();
        let head = tokio::time::timeout(Duration::from_secs(5), async {
            if reader.read_line(&mut request_line).await.is_err() || request_line.trim().is_empty()
            {
                return false;
            }
            // Drain the remaining request headers off the socket.
            loop {
                let mut line = String::new();
                match reader.read_line(&mut line).await {
                    Ok(0) => break,
                    Ok(_) if line == "\r\n" || line == "\n" => break,
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
            true
        })
        .await;
        if !matches!(head, Ok(true)) {
            continue; // dead, blank, oversized or stalled connection — keep waiting
        }

        let mut parts = request_line.split_whitespace();
        let method = parts.next().unwrap_or_default();
        let target = parts.next().unwrap_or_default();

        let url = match url::Url::parse(&format!("http://127.0.0.1{target}")) {
            Ok(u) if method == "GET" && u.path() == "/cb" => u,
            _ => {
                let _ = write_http_response(&mut write, "404 Not Found", "Not found.").await;
                continue;
            }
        };

        let mut code = None;
        let mut state = None;
        let mut error = None;
        for (k, v) in url.query_pairs() {
            match k.as_ref() {
                "code" => code = Some(v.into_owned()),
                "state" => state = Some(v.into_owned()),
                "error" => error = Some(v.into_owned()),
                _ => {}
            }
        }
        // A `/cb` request with neither code nor error is a probe, not the redirect.
        if code.is_none() && error.is_none() {
            let _ = write_http_response(&mut write, "404 Not Found", "Not found.").await;
            continue;
        }
        if state.as_deref() != Some(expected_state) {
            tracing::warn!("PKCE: ignoring a callback whose state does not match this attempt");
            let _ = write_http_response(&mut write, "400 Bad Request", "State mismatch.").await;
            continue;
        }
        if let Some(e) = error {
            let _ = write_http_response(&mut write, "400 Bad Request", "Sign-in failed.").await;
            bail!("authorize error: {e}");
        }
        let _ = write_http_response(
            &mut write,
            "200 OK",
            "<html><body><h2>Signed in.</h2><p>You can close this window.</p></body></html>",
        )
        .await;
        return code.ok_or_else(|| anyhow!("callback missing code"));
    }
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default)]
    refresh_token: Option<String>,
    #[serde(default)]
    expires_in: Option<i64>,
    /// The workspace (tenant schema) the exchanged code was bound to. The Worker
    /// names it twice, as `workspace` and as its alias `tenant_schema`; both keys
    /// are decoded separately (a serde `alias` would fail on the duplicate) and
    /// reconciled by [`TokenResponse::bound_workspace`].
    #[serde(default)]
    workspace: Option<String>,
    #[serde(default)]
    tenant_schema: Option<String>,
}

impl TokenResponse {
    /// The one workspace the reply names. Either key alone is accepted, both
    /// are accepted when equal, and a reply that names two different workspaces
    /// (or none) is refused: the daemon binds the named workspace and no other,
    /// so a disagreement is never resolved in favour of either key.
    fn bound_workspace(&self) -> Result<&str> {
        match (self.workspace.as_deref(), self.tenant_schema.as_deref()) {
            (Some(w), Some(t)) if w != t => {
                bail!("/token response names two different workspaces")
            }
            (Some(w), _) | (None, Some(w)) => Ok(w),
            (None, None) => bail!("/token response names no workspace"),
        }
    }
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

pub(crate) fn challenge_from_verifier(verifier: &str) -> String {
    let digest = Sha256::digest(verifier.as_bytes());
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(digest)
}

fn random_b64(n: usize) -> String {
    let mut bytes = vec![0u8; n];
    rand::thread_rng().fill_bytes(&mut bytes);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

/// Open the system browser on `authorize`; when it cannot be opened, announce the
/// URL for a developer in a terminal. Never fails the attempt.
pub(crate) fn open_system_browser(authorize: &str) -> Result<()> {
    if let Err(e) = webbrowser_open(authorize) {
        announce_manual_signin_url(authorize, &e);
    }
    Ok(())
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

    use crate::auth::fake_worker::{browser_redirect, parse_authorize, FakeWorker};
    use std::sync::{Arc, Mutex};

    #[test]
    fn pkce_rfc7636_vector() {
        let verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
        let expected = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
        assert_eq!(challenge_from_verifier(verifier), expected);
    }

    #[test]
    fn redacted_authorize_url_drops_query_pii() {
        let full = "https://sync.nodespace.ai/authorize?\
             user_hint=alice%40example.com&code_challenge=abc&state=nonce";
        let redacted = redacted_authorize_url(full);
        assert_eq!(redacted, "https://sync.nodespace.ai/authorize");
        assert!(!redacted.contains("user_hint"));
        assert!(!redacted.contains("example.com"));
        assert!(!redacted.contains("code_challenge"));
        assert!(!redacted.contains("state"));
        // An unparseable URL degrades to a placeholder, never echoing raw input.
        assert_eq!(redacted_authorize_url("not a url"), "<authorize-url>");
    }

    #[test]
    fn tenant_schema_names_are_validated() {
        for ok in ["tenant_acme", "tenant_public", "tenant_a1_b2"] {
            assert!(is_valid_tenant_schema(ok), "{ok} should be valid");
        }
        let too_long = format!("tenant_{}", "a".repeat(60));
        for bad in [
            "",
            "tenant_",
            "public",
            "Tenant_acme",
            "tenant_ACME",
            "tenant_a-b",
            "tenant_a.b",
            "tenant_a b",
            "../tenant_a",
            "tenant_a/../b",
            too_long.as_str(),
        ] {
            assert!(!is_valid_tenant_schema(bad), "{bad:?} should be refused");
        }
    }

    #[test]
    fn authorize_url_carries_s256_state_and_loopback_redirect() {
        let url = build_authorize_url(
            "https://sync.nodespace.ai",
            "CH",
            "ST",
            "http://127.0.0.1:5555/cb",
            "",
        )
        .unwrap();
        let a = parse_authorize(&url);
        assert_eq!(a.path, "/authorize");
        assert_eq!(a.challenge_method, "S256");
        assert_eq!(a.challenge, "CH");
        assert_eq!(a.state, "ST");
        assert_eq!(a.redirect_uri, "http://127.0.0.1:5555/cb");
        assert!(!url.contains("user_hint"), "an empty hint is omitted");
        let hinted = build_authorize_url("https://sync.nodespace.ai", "C", "S", "r", "me").unwrap();
        assert!(hinted.contains("user_hint=me"));
    }

    /// What the test browser saw: (path tried, status the daemon answered).
    type BrowserAnswers = tokio::task::JoinHandle<Vec<(String, u16)>>;

    fn pkce_for(worker: &FakeWorker, timeout: Duration) -> Pkce {
        Pkce {
            worker_url: worker.url.clone(),
            user_hint: String::new(),
            timeout,
        }
    }

    /// What the test "browser" does with the Worker's authorize URL.
    #[derive(Clone, Copy)]
    enum Browser {
        /// Redirect back with the code bound to `workspace` and the right state.
        Honest(&'static str),
        /// Redirect with a valid code but a state the daemon never sent.
        WrongState(&'static str),
        /// A valid code, bound to a different challenge than the daemon's.
        CodeForAnotherChallenge(&'static str),
    }

    /// Run a whole sign-in against the fake Worker; returns the outcome plus the
    /// authorize parameters the daemon produced.
    async fn sign_in(
        worker: &Arc<FakeWorker>,
        browser: Browser,
        timeout: Duration,
    ) -> (
        Result<PkceOutcome>,
        Arc<Mutex<Option<super::super::fake_worker::Authorize>>>,
    ) {
        let seen = Arc::new(Mutex::new(None));
        let seen_for_browser = seen.clone();
        let w = worker.clone();
        let result = pkce_for(worker, timeout)
            .run_with(move |url| {
                let a = parse_authorize(url);
                let (code, state) = match browser {
                    Browser::Honest(ws) => (w.issue_code(&a.challenge, ws), a.state.clone()),
                    Browser::WrongState(ws) => (w.issue_code(&a.challenge, ws), "forged".into()),
                    Browser::CodeForAnotherChallenge(ws) => {
                        (w.issue_code("some-other-challenge", ws), a.state.clone())
                    }
                };
                let redirect = a.redirect_uri.clone();
                *seen_for_browser.lock().unwrap() = Some(a);
                tokio::spawn(async move {
                    browser_redirect(&redirect, &format!("code={code}&state={state}")).await;
                });
                Ok(())
            })
            .await;
        (result, seen)
    }

    #[tokio::test]
    async fn sign_in_binds_exactly_the_workspace_the_code_names() {
        let worker = Arc::new(FakeWorker::start().await);
        let (out, seen) = sign_in(
            &worker,
            Browser::Honest("tenant_acme"),
            Duration::from_secs(10),
        )
        .await;
        let out = out.expect("sign-in succeeds");
        assert_eq!(out.workspace, "tenant_acme");
        assert_eq!(out.jwt, crate::auth::fake_worker::access_token());
        assert_eq!(out.refresh_token.as_deref(), Some("refresh-1"));

        // The daemon redeemed the code with the verifier behind the challenge it sent.
        let a = seen.lock().unwrap().take().expect("authorize url seen");
        assert_eq!(a.path, "/authorize");
        assert_eq!(a.challenge_method, "S256");
        let reqs = worker.token_requests();
        assert_eq!(reqs.len(), 1);
        assert_eq!(reqs[0]["grant_type"], "authorization_code");
        let verifier = reqs[0]["code_verifier"].as_str().unwrap();
        assert_eq!(challenge_from_verifier(verifier), a.challenge);
    }

    #[tokio::test]
    async fn state_mismatch_is_rejected_and_nothing_is_exchanged() {
        let worker = Arc::new(FakeWorker::start().await);
        let (out, _) = sign_in(
            &worker,
            Browser::WrongState("tenant_acme"),
            Duration::from_millis(800),
        )
        .await;
        let err = out.expect_err("a callback with a foreign state never completes the attempt");
        assert!(format!("{err}").contains("timed out"), "got: {err}");
        assert!(
            worker.token_requests().is_empty(),
            "a rejected callback must not reach /token"
        );
    }

    #[tokio::test]
    async fn a_foreign_state_cannot_burn_the_real_callback() {
        let worker = Arc::new(FakeWorker::start().await);
        let w = worker.clone();
        // The browser task reports what the daemon answered, so the assertions run
        // on the test task (a panic inside a spawned task would be swallowed).
        let answers: Arc<Mutex<Option<tokio::task::JoinHandle<u16>>>> = Arc::new(Mutex::new(None));
        let answers_in = answers.clone();
        let out = pkce_for(&worker, Duration::from_secs(10))
            .run_with(move |url| {
                let a = parse_authorize(url);
                let real = w.issue_code(&a.challenge, "tenant_acme");
                let attacker = w.issue_code(&a.challenge, "tenant_evil");
                *answers_in.lock().unwrap() = Some(tokio::spawn(async move {
                    let bad =
                        browser_redirect(&a.redirect_uri, &format!("code={attacker}&state=forged"))
                            .await;
                    browser_redirect(&a.redirect_uri, &format!("code={real}&state={}", a.state))
                        .await;
                    bad
                }));
                Ok(())
            })
            .await
            .expect("the genuine callback still wins");
        assert_eq!(out.workspace, "tenant_acme");
        let handle = answers.lock().unwrap().take().unwrap();
        assert_eq!(handle.await.unwrap(), 400, "the forged callback is refused");
        let reqs = worker.token_requests();
        assert_eq!(reqs.len(), 1, "only the genuine code was exchanged");
        assert_eq!(reqs[0]["code"], "code-1");
    }

    #[tokio::test]
    async fn callback_path_is_exactly_cb() {
        let worker = Arc::new(FakeWorker::start().await);
        let w = worker.clone();
        let answers: Arc<Mutex<Option<BrowserAnswers>>> = Arc::new(Mutex::new(None));
        let answers_in = answers.clone();
        let out = pkce_for(&worker, Duration::from_secs(10))
            .run_with(move |url| {
                let a = parse_authorize(url);
                let code = w.issue_code(&a.challenge, "tenant_acme");
                let base = a.redirect_uri.trim_end_matches("/cb").to_string();
                *answers_in.lock().unwrap() = Some(tokio::spawn(async move {
                    let q = format!("code={code}&state={}", a.state);
                    let mut seen = Vec::new();
                    for wrong in ["/cbx", "/cb/extra", "/", "/callback", "/CB"] {
                        let s = browser_redirect(&format!("{base}{wrong}"), &q).await;
                        seen.push((wrong.to_string(), s));
                    }
                    browser_redirect(&a.redirect_uri, &q).await;
                    seen
                }));
                Ok(())
            })
            .await
            .expect("only /cb completes the attempt");
        assert_eq!(out.workspace, "tenant_acme");
        let handle = answers.lock().unwrap().take().unwrap();
        let seen = handle.await.unwrap();
        for (path, status) in seen {
            assert_eq!(status, 404, "{path} must not be a callback");
        }
        assert_eq!(worker.token_requests().len(), 1);
    }

    #[tokio::test]
    async fn callback_listener_binds_loopback_on_an_ephemeral_port() {
        let (listener, port) = bind_callback_listener_on(None).await.unwrap();
        let addr = listener.local_addr().unwrap();
        assert!(addr.ip().is_loopback(), "bound to {addr}, not loopback");
        assert_eq!(addr.ip().to_string(), "127.0.0.1");
        assert_ne!(port, 0);
        assert!(
            !(47100..=47102).contains(&port),
            "the retired fixed provider ports must not be used"
        );
        // Concurrent attempts never collide: ports are chosen by the OS.
        let mut ports = std::collections::HashSet::new();
        let mut held = Vec::new();
        for _ in 0..8 {
            let (l, p) = bind_callback_listener_on(None).await.unwrap();
            assert!(ports.insert(p));
            held.push(l);
        }
    }

    #[cfg(debug_assertions)]
    #[test]
    fn the_fixed_port_setting_is_parsed_strictly() {
        assert_eq!(fixed_port_from_env(None).unwrap(), None);
        assert_eq!(fixed_port_from_env(Some("")).unwrap(), None);
        assert_eq!(fixed_port_from_env(Some(" 47200 ")).unwrap(), Some(47200));
        for bad in ["0", "80", "1023", "65536", "abc", "-1", "47200x"] {
            let err = fixed_port_from_env(Some(bad)).expect_err(bad);
            assert!(err.to_string().contains(LOOPBACK_PORT_ENV), "{err}");
        }
    }

    #[tokio::test]
    async fn a_fixed_port_is_bound_on_loopback_and_a_taken_one_is_refused_clearly() {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = probe.local_addr().unwrap().port();
        drop(probe);
        let (l, bound) = bind_callback_listener_on(Some(port)).await.unwrap();
        assert_eq!(bound, port);
        assert_eq!(l.local_addr().unwrap().ip().to_string(), "127.0.0.1");
        let err = bind_callback_listener_on(Some(port))
            .await
            .expect_err("taken");
        let text = err.to_string();
        assert!(
            text.contains("is already in use (another sign-in attempt")
                && text.contains(&port.to_string()),
            "{text}"
        );
        drop(l);
        assert!(
            bind_callback_listener_on(Some(port)).await.is_ok(),
            "free again once released"
        );
    }

    #[tokio::test]
    async fn redirect_uri_sent_to_the_worker_is_the_loopback_cb_address() {
        let worker = Arc::new(FakeWorker::start().await);
        let (out, seen) = sign_in(
            &worker,
            Browser::Honest("tenant_acme"),
            Duration::from_secs(10),
        )
        .await;
        out.expect("ok");
        let a = seen.lock().unwrap().take().unwrap();
        let u = url::Url::parse(&a.redirect_uri).unwrap();
        assert_eq!(u.scheme(), "http");
        assert_eq!(u.host_str(), Some("127.0.0.1"));
        assert_eq!(u.path(), "/cb");
        assert!(u.query().is_none() && u.fragment().is_none());
        assert!(!(47100..=47102).contains(&u.port().unwrap()));
    }

    #[tokio::test]
    async fn a_code_bound_to_another_challenge_yields_no_session() {
        let worker = Arc::new(FakeWorker::start().await);
        let (out, _) = sign_in(
            &worker,
            Browser::CodeForAnotherChallenge("tenant_acme"),
            Duration::from_secs(10),
        )
        .await;
        let err = out.expect_err("PKCE mismatch is refused by the Worker");
        assert!(format!("{err}").contains("400"), "got: {err}");
    }

    #[tokio::test]
    async fn a_token_response_without_a_valid_workspace_is_refused() {
        for bad in ["", "public", "tenant_", "Tenant_X", "tenant_a;drop", "../x"] {
            let worker = Arc::new(FakeWorker::start().await);
            let (out, _) = sign_in(&worker, Browser::Honest(bad), Duration::from_secs(10)).await;
            let err = out.expect_err(&format!("workspace {bad:?} must be refused"));
            assert!(
                format!("{err}").contains("valid workspace"),
                "{bad:?}: {err}"
            );
        }
    }

    use super::super::fake_worker::WorkspaceKeys;

    /// Sign in against a fake Worker that names the workspace the given way.
    async fn sign_in_with_keys(keys: WorkspaceKeys) -> (Result<PkceOutcome>, Arc<FakeWorker>) {
        let worker = Arc::new(FakeWorker::start().await);
        worker.set_workspace_keys(keys);
        let (out, _) = sign_in(
            &worker,
            Browser::Honest("tenant_acme"),
            Duration::from_secs(10),
        )
        .await;
        (out, worker)
    }

    #[tokio::test]
    async fn the_real_workers_reply_naming_both_keys_is_accepted() {
        let (out, _) = sign_in_with_keys(WorkspaceKeys::Both).await;
        assert_eq!(out.expect("both equal keys").workspace, "tenant_acme");
    }

    #[tokio::test]
    async fn a_reply_naming_only_workspace_is_accepted() {
        let (out, _) = sign_in_with_keys(WorkspaceKeys::OnlyWorkspace).await;
        assert_eq!(out.expect("workspace alone").workspace, "tenant_acme");
    }

    #[tokio::test]
    async fn a_reply_naming_only_tenant_schema_is_accepted() {
        let (out, _) = sign_in_with_keys(WorkspaceKeys::OnlyTenantSchema).await;
        assert_eq!(out.expect("tenant_schema alone").workspace, "tenant_acme");
    }

    #[tokio::test]
    async fn a_reply_naming_two_different_workspaces_is_refused() {
        // Both are individually valid names: the refusal is the disagreement.
        let (out, _) = sign_in_with_keys(WorkspaceKeys::Differing("tenant_evil".into())).await;
        let err = out.expect_err("a disagreeing reply binds nothing");
        assert!(format!("{err}").contains("two different"), "got: {err}");
    }

    #[tokio::test]
    async fn a_reply_naming_no_workspace_is_refused() {
        let (out, _) = sign_in_with_keys(WorkspaceKeys::Neither).await;
        let err = out.expect_err("no workspace, no bind");
        assert!(
            format!("{err}").contains("names no workspace"),
            "got: {err}"
        );
    }

    // ── loopback callback listener ──────────────────────────────────
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpStream;

    /// Fire a raw `GET <target>` at the listener and read the reply so
    /// the server's write completes cleanly.
    async fn send_get(addr: std::net::SocketAddr, target: &str) {
        let mut s = TcpStream::connect(addr).await.expect("connect");
        s.write_all(format!("GET {target} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes())
            .await
            .expect("write");
        let mut buf = [0u8; 512];
        let _ = s.read(&mut buf).await;
    }

    #[tokio::test]
    async fn accept_callback_bails_on_an_authentic_provider_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client =
            tokio::spawn(async move { send_get(addr, "/cb?error=access_denied&state=S").await });
        let err = accept_callback(&listener, "S")
            .await
            .expect_err("error path bails");
        assert!(format!("{err}").contains("access_denied"));
        client.await.unwrap();
    }

    #[tokio::test]
    async fn a_stalled_local_client_does_not_block_the_real_callback() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // Connects and sends nothing; held open for the whole test.
        let _stalled = TcpStream::connect(addr).await.unwrap();
        let client = tokio::spawn(async move { send_get(addr, "/cb?code=real&state=S").await });
        let got = tokio::time::timeout(Duration::from_secs(15), accept_callback(&listener, "S"))
            .await
            .expect("the stalled connection must time out, not block")
            .unwrap();
        assert_eq!(got, "real");
        client.await.unwrap();
    }

    #[tokio::test]
    async fn an_error_callback_with_a_foreign_state_does_not_end_the_attempt() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = tokio::spawn(async move {
            send_get(addr, "/cb?error=access_denied&state=forged").await;
            send_get(addr, "/cb?code=real&state=S").await;
        });
        assert_eq!(accept_callback(&listener, "S").await.unwrap(), "real");
        client.await.unwrap();
    }

    #[tokio::test]
    async fn callback_listener_survives_stray_probes() {
        // A wrong-path request, a wrong-method request, and a bare `/cb` probe
        // must NOT consume the one-shot callback — the genuine redirect still wins.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = tokio::spawn(async move {
            send_get(addr, "/favicon.ico").await; // wrong path
            send_get(addr, "/cb").await; // /cb but no code|error (probe)
            send_get(addr, "/cb?code=real&state=S").await; // the genuine callback
        });
        assert_eq!(accept_callback(&listener, "S").await.unwrap(), "real");
        client.await.unwrap();
    }
}

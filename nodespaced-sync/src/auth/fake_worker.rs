//! A fake Worker for tests: serves `POST /token` over loopback HTTP and records
//! every request. No network beyond `127.0.0.1`, no real Worker, no Supabase.
//! It also answers Supabase Auth's refresh grant (`POST /auth/v1/token`), so a
//! test can point the daemon's Supabase URL at it; those requests are recorded
//! apart from the Worker's (`refresh_requests`).
//!
//! It models the parts of the Worker the daemon depends on: a single-use code
//! bound to `{challenge, workspace}`; `S256(verifier) == challenge` checked at
//! exchange (a wrong verifier is refused and leaves the code intact); the response
//! naming the bound workspace; and a configurable answer to the refresh grant.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// A JWT-shaped access token carrying `sub` and `email` (unsigned: the daemon
/// reads claims for display and binding and never verifies the signature).
pub fn jwt(sub: &str, email: &str) -> String {
    use base64::Engine as _;
    let enc = |v: serde_json::Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(v.to_string())
    };
    format!(
        "{}.{}.sig",
        enc(serde_json::json!({"alg": "HS256", "typ": "JWT"})),
        enc(serde_json::json!({"sub": sub, "email": email}))
    )
}

/// The access token the fake Worker's `/token` answers with.
pub fn access_token() -> String {
    jwt("uid-1", "alice@example.test")
}

/// How the fake Worker names the bound workspace in its `/token` reply. The real
/// Worker (`session_json`) sends BOTH keys with the same value, so that is the
/// default; the other shapes exercise the daemon's tolerance and its refusals.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkspaceKeys {
    /// `workspace` and `tenant_schema`, equal (what the real Worker sends).
    Both,
    OnlyWorkspace,
    OnlyTenantSchema,
    /// `workspace` is the bound one; `tenant_schema` carries this other value.
    Differing(String),
    /// Neither key.
    Neither,
}

struct Inner {
    workspace_keys: WorkspaceKeys,
    /// The access token the code exchange answers with (the signed-in account).
    access_token: String,
    /// code -> (challenge, workspace)
    codes: HashMap<String, (String, String)>,
    requests: Vec<serde_json::Value>,
    /// `POST /auth/v1/token?grant_type=refresh_token` bodies (Supabase Auth's route).
    refresh_requests: Vec<serde_json::Value>,
    refresh_status: &'static str,
    refresh_body: String,
    /// While set, a refresh grant is recorded on arrival and answered only once this is
    /// cancelled ([`FakeWorker::release_refresh`]), with the answer configured by then.
    refresh_hold: Option<tokio_util::sync::CancellationToken>,
    /// What `POST /rest/v1/rpc/typed_wire_level` answers: the level this version of Sync
    /// requires, unless a test sets another.
    typed_wire_level: (&'static str, String),
    next_code: u32,
}

pub struct FakeWorker {
    /// Base URL, e.g. `http://127.0.0.1:PORT`.
    pub url: String,
    inner: Arc<Mutex<Inner>>,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for FakeWorker {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl FakeWorker {
    pub async fn start() -> Self {
        let inner = Arc::new(Mutex::new(Inner {
            workspace_keys: WorkspaceKeys::Both,
            access_token: access_token(),
            codes: HashMap::new(),
            requests: Vec::new(),
            refresh_requests: Vec::new(),
            refresh_status: "200 OK",
            refresh_body: r#"{"access_token":"refreshed-jwt","refresh_token":"refreshed-rt","expires_in":3600}"#
                .to_string(),
            refresh_hold: None,
            typed_wire_level: (
                "200 OK",
                nodespace_sync::typed_wire::REQUIRED_LEVEL.to_string(),
            ),
            next_code: 0,
        }));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let shared = inner.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    return;
                };
                let shared = shared.clone();
                tokio::spawn(async move { serve(sock, shared).await });
            }
        });
        Self {
            url: format!("http://127.0.0.1:{port}"),
            inner,
            handle,
        }
    }

    /// Answer the workspace's `typed_wire_level()` probe with `status` and `body`.
    pub fn set_typed_wire_level(&self, status: &'static str, body: &str) {
        self.inner.lock().unwrap().typed_wire_level = (status, body.to_string());
    }

    /// Mint a single-use code bound to `challenge` and `workspace` (what the
    /// Worker does after the person picked a workspace in the browser).
    pub fn issue_code(&self, challenge: &str, workspace: &str) -> String {
        let mut g = self.inner.lock().unwrap();
        g.next_code += 1;
        let code = format!("code-{}", g.next_code);
        g.codes
            .insert(code.clone(), (challenge.to_string(), workspace.to_string()));
        code
    }

    /// Every refresh-grant body received at the Supabase Auth route, in order.
    pub fn refresh_requests(&self) -> Vec<serde_json::Value> {
        self.inner.lock().unwrap().refresh_requests.clone()
    }

    /// Every `POST /token` body received so far, in order.
    pub fn token_requests(&self) -> Vec<serde_json::Value> {
        self.inner.lock().unwrap().requests.clone()
    }

    /// How the `/token` reply names the workspace from now on.
    pub fn set_workspace_keys(&self, keys: WorkspaceKeys) {
        self.inner.lock().unwrap().workspace_keys = keys;
    }

    /// The account the code exchange signs in from now on (an access token from
    /// [`jwt`]); [`access_token`] until set.
    pub fn set_access_token(&self, token: &str) {
        self.inner.lock().unwrap().access_token = token.to_string();
    }

    /// How the Supabase Auth refresh route answers from now on.
    pub fn set_refresh_response(&self, status_line: &'static str, body: &str) {
        let mut g = self.inner.lock().unwrap();
        g.refresh_status = status_line;
        g.refresh_body = body.to_string();
    }

    /// Hold every refresh grant from now on: it is recorded when it arrives
    /// ([`Self::refresh_requests`]) and answered at [`Self::release_refresh`], so a test
    /// can act while a refresh is in flight.
    pub fn hold_refresh(&self) {
        self.inner.lock().unwrap().refresh_hold = Some(tokio_util::sync::CancellationToken::new());
    }

    /// Answer the held refresh grants (with the answer set now) and stop holding.
    pub fn release_refresh(&self) {
        if let Some(hold) = self.inner.lock().unwrap().refresh_hold.take() {
            hold.cancel();
        }
    }
}

async fn serve(mut sock: tokio::net::TcpStream, shared: Arc<Mutex<Inner>>) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 2048];
    let header_end = loop {
        match sock.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
        if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break p + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let content_length: usize = head
        .lines()
        .find_map(|l| {
            l.to_ascii_lowercase()
                .strip_prefix("content-length:")
                .map(|v| v.trim().parse().unwrap_or(0))
        })
        .unwrap_or(0);
    while buf.len() - header_end < content_length {
        match sock.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    }
    let first = head.lines().next().unwrap_or_default();
    let (status, body) = if first.starts_with("POST /auth/v1/token?grant_type=refresh_token ") {
        let req: serde_json::Value =
            serde_json::from_slice(&buf[header_end..]).unwrap_or(serde_json::Value::Null);
        let hold = {
            let mut g = shared.lock().unwrap();
            g.refresh_requests.push(req);
            g.refresh_hold.clone()
        };
        if let Some(hold) = hold {
            hold.cancelled().await;
        }
        let g = shared.lock().unwrap();
        (g.refresh_status, g.refresh_body.clone())
    } else if first.starts_with("POST /token ") {
        let req: serde_json::Value =
            serde_json::from_slice(&buf[header_end..]).unwrap_or(serde_json::Value::Null);
        handle_token(&shared, req)
    } else if first.starts_with("POST /rest/v1/rpc/typed_wire_level ") {
        let g = shared.lock().unwrap();
        (g.typed_wire_level.0, g.typed_wire_level.1.clone())
    } else {
        ("404 Not Found", String::from("{}"))
    };
    let resp = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = sock.write_all(resp.as_bytes()).await;
    let _ = sock.flush().await;
}

fn handle_token(shared: &Arc<Mutex<Inner>>, req: serde_json::Value) -> (&'static str, String) {
    let mut g = shared.lock().unwrap();
    g.requests.push(req.clone());
    match req.get("grant_type").and_then(|v| v.as_str()) {
        Some("authorization_code") => {
            let code = req.get("code").and_then(|v| v.as_str()).unwrap_or("");
            let verifier = req
                .get("code_verifier")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let Some((challenge, workspace)) = g.codes.get(code).cloned() else {
                return ("400 Bad Request", r#"{"error":"invalid_grant"}"#.into());
            };
            if super::pkce::challenge_from_verifier(verifier) != challenge {
                // A wrong verifier is refused and leaves the code intact.
                return ("400 Bad Request", r#"{"error":"invalid_grant"}"#.into());
            }
            g.codes.remove(code);
            let mut body = serde_json::json!({
                "access_token": g.access_token.clone(),
                "refresh_token": "refresh-1",
                "token_type": "Bearer",
                "expires_in": 3600,
            });
            match g.workspace_keys.clone() {
                WorkspaceKeys::Both => {
                    body["workspace"] = workspace.clone().into();
                    body["tenant_schema"] = workspace.into();
                }
                WorkspaceKeys::OnlyWorkspace => body["workspace"] = workspace.into(),
                WorkspaceKeys::OnlyTenantSchema => body["tenant_schema"] = workspace.into(),
                WorkspaceKeys::Differing(other) => {
                    body["workspace"] = workspace.into();
                    body["tenant_schema"] = other.into();
                }
                WorkspaceKeys::Neither => {}
            }
            ("200 OK", body.to_string())
        }
        _ => (
            "400 Bad Request",
            r#"{"error":"unsupported_grant_type"}"#.into(),
        ),
    }
}

/// The parameters the daemon put on the Worker's `/authorize` URL.
#[derive(Debug)]
pub struct Authorize {
    pub path: String,
    pub challenge: String,
    pub challenge_method: String,
    pub state: String,
    pub redirect_uri: String,
}

pub fn parse_authorize(url: &str) -> Authorize {
    let u = url::Url::parse(url).expect("authorize url");
    let q: HashMap<String, String> = u.query_pairs().into_owned().collect();
    Authorize {
        path: u.path().to_string(),
        challenge: q.get("code_challenge").cloned().unwrap_or_default(),
        challenge_method: q.get("code_challenge_method").cloned().unwrap_or_default(),
        state: q.get("state").cloned().unwrap_or_default(),
        redirect_uri: q.get("redirect_uri").cloned().unwrap_or_default(),
    }
}

/// Play the browser's last step: `GET <redirect_uri>?<query>`; returns the status.
pub async fn browser_redirect(redirect_uri: &str, query: &str) -> u16 {
    let url = format!("{redirect_uri}?{query}");
    reqwest::get(&url)
        .await
        .map(|r| r.status().as_u16())
        .unwrap_or(0)
}

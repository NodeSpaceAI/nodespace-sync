//! A fake PostgREST for tests: serves canned answers over loopback HTTP and records
//! every request (method, path, headers, body). No network beyond `127.0.0.1`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// One request the fake received.
#[derive(Debug, Clone)]
pub struct Recorded {
    pub method: String,
    /// The request target, e.g. `/rest/v1/rpc/bind_identity`.
    pub path: String,
    /// Header names lower-cased.
    pub headers: Vec<(String, String)>,
    pub body: String,
}

impl Recorded {
    pub fn header(&self, name: &str) -> Option<&str> {
        let name = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(k, _)| *k == name)
            .map(|(_, v)| v.as_str())
    }

    pub fn json(&self) -> serde_json::Value {
        serde_json::from_str(&self.body).unwrap_or(serde_json::Value::Null)
    }
}

struct Inner {
    /// `rpc name` -> (status line, body).
    rpcs: HashMap<String, (String, String)>,
    /// `request target` (path and query) -> (status line, body), for non-rpc routes.
    routes: HashMap<String, (String, String)>,
    requests: Vec<Recorded>,
}

pub struct FakePostgrest {
    /// Base URL, e.g. `http://127.0.0.1:PORT`.
    pub url: String,
    inner: Arc<Mutex<Inner>>,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for FakePostgrest {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl FakePostgrest {
    pub async fn start() -> Self {
        let inner = Arc::new(Mutex::new(Inner {
            // A workspace at the level this version of Sync requires, unless a test says otherwise.
            rpcs: HashMap::from([(
                "typed_wire_level".to_string(),
                (
                    "200 OK".to_string(),
                    nodespace_sync::typed_wire::REQUIRED_LEVEL.to_string(),
                ),
            )]),
            routes: HashMap::new(),
            requests: Vec::new(),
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

    /// Answer `POST /rest/v1/rpc/<rpc>` with `status` (e.g. `"200 OK"`) and `body`.
    /// Any other request gets a 404.
    pub fn rpc(&self, rpc: &str, status: &str, body: &str) {
        self.inner
            .lock()
            .unwrap()
            .rpcs
            .insert(rpc.to_string(), (status.to_string(), body.to_string()));
    }

    /// Answer `POST <target>` (path and query, e.g. `/auth/v1/token?grant_type=refresh_token`)
    /// with `status` and `body`.
    pub fn route(&self, target: &str, status: &str, body: &str) {
        self.inner
            .lock()
            .unwrap()
            .routes
            .insert(target.to_string(), (status.to_string(), body.to_string()));
    }

    /// Every request so far, in order.
    pub fn requests(&self) -> Vec<Recorded> {
        self.inner.lock().unwrap().requests.clone()
    }

    /// The requests to `POST /rest/v1/rpc/<rpc>`.
    pub fn rpc_calls(&self, rpc: &str) -> Vec<Recorded> {
        let path = format!("/rest/v1/rpc/{rpc}");
        self.requests()
            .into_iter()
            .filter(|r| r.method == "POST" && r.path == path)
            .collect()
    }

    /// Every request that is not a discovery or bind call: anything that could carry
    /// the person's content to the workspace.
    pub fn writes_other_than_bind(&self) -> Vec<Recorded> {
        self.requests()
            .into_iter()
            .filter(|r| {
                !(r.path == "/rest/v1/rpc/bind_identity"
                    || r.path == "/rest/v1/rpc/my_tenant_memberships"
                    || r.path == "/rest/v1/rpc/typed_wire_level")
            })
            .collect()
    }
}

async fn serve(mut sock: tokio::net::TcpStream, shared: Arc<Mutex<Inner>>) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let (head, body) = loop {
        let n = sock.read(&mut chunk).await.unwrap_or(0);
        if n == 0 {
            return;
        }
        buf.extend_from_slice(&chunk[..n]);
        let text = String::from_utf8_lossy(&buf).to_string();
        if let Some(head_end) = text.find("\r\n\r\n") {
            let head = text[..head_end].to_string();
            let len = head
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.eq_ignore_ascii_case("content-length")
                        .then(|| v.trim().parse::<usize>().ok())?
                })
                .unwrap_or(0);
            if buf.len() >= head_end + 4 + len {
                let body =
                    String::from_utf8_lossy(&buf[head_end + 4..head_end + 4 + len]).to_string();
                break (head, body);
            }
        }
    };
    let mut lines = head.lines();
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let path = parts.next().unwrap_or_default().to_string();
    let headers = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
        .collect();
    let (status, resp_body) = {
        let mut g = shared.lock().unwrap();
        let answer = g.routes.get(&path).cloned().or_else(|| {
            path.strip_prefix("/rest/v1/rpc/")
                .and_then(|rpc| g.rpcs.get(rpc))
                .cloned()
        });
        g.requests.push(Recorded {
            method,
            path,
            headers,
            body,
        });
        answer.unwrap_or(("404 Not Found".to_string(), "{}".to_string()))
    };
    let resp = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{resp_body}",
        resp_body.len()
    );
    let _ = sock.write_all(resp.as_bytes()).await;
}

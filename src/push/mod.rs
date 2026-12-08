//! Push path — local → cloud (Supabase backend,
//! ADR-036).
//!
//! - [`postgrest`] — the PostgREST writer: OCC node writes, atomic
//!   node+`member_of` insert, relationship edges, and the silent-RLS-rejection
//!   classification into [`postgrest::WriteOutcome`]. Authenticated per-call as
//!   the acting user so Postgres RLS gates every write server-side.
//! - [`supabase`] — the consumer: subscribes to nodespace-core's
//!   `EventEnvelope` broadcast, runs the two-layer echo gate, resolves each node
//!   event to a cloud-row payload via an orchestrator-supplied closure, and
//!   dispatches to the writer.
//!
//! Postgres RLS replaces the client-side Stamped-ACL pass, so there is no
//! `access_tags` stamping here. This module depends on **no** nodespace-core
//! service.

pub mod postgrest;
pub mod supabase;

/// Max in-flight push RPCs during the unsynced sweep. Each node/edge push is an
/// independent, network-bound PostgREST round-trip (~one each), so overlapping them
/// turns a sequential few-per-second crawl (which made a large initial sync take
/// hours) into ~this many× the throughput. Kept moderate so a burst can't exhaust
/// the shared connection / hit rate limits.
///
/// Single source of truth: used by the orchestrator's outer fan-out across
/// parents and by [`crate::migration::push`]'s per-child edge fan-out, so the
/// nested concurrency is tuned in one place.
pub const PUSH_CONCURRENCY: usize = 24;

/// The id of the collection row older workspaces were seeded with ("Default Collection").
/// New workspaces have none: an unfiled root is a plain row with no `member_of` edge, and
/// the cloud removes the seeded row. This daemon never creates, files into, or deletes
/// from it; the id is kept only so a copy a device already holds locally (the row and the
/// `member_of` edges into it) is recognised and left alone, never pushed and never
/// treated as a cloud deletion.
pub const LEGACY_DEFAULT_COLLECTION_ID: &str = "c0000000-0000-0000-0000-000000000001";

/// The collection a node is filed into when it is first pushed as a root: the one named,
/// or `None` for an unfiled root (empty, absent, or the retired [`LEGACY_DEFAULT_COLLECTION_ID`]).
pub fn named_collection(collection: Option<&str>) -> Option<&str> {
    match collection {
        Some(c) if !c.is_empty() && c != LEGACY_DEFAULT_COLLECTION_ID => Some(c),
        _ => None,
    }
}

/// The collection a first push files a root into: the configured landing collection when
/// the note is filed there, else the first (by id) collection it is filed into on this
/// device, else the configured one, else none (unfiled). The retired default never counts.
///
/// "First by id" is not "most restrictive": this device cannot tell which of a note's
/// collections is restricted. A note filed in an open collection B and a restricted
/// collection A (B < A) goes in filed only into B, and an excluded member of A can read it
/// until A's own edge lands (the secondary membership is written afterwards). Closing that
/// needs the cloud's insert to take every collection, which it does not today.
pub fn landing_collection(configured: &str, mut filed: Vec<String>) -> Option<String> {
    filed.retain(|c| named_collection(Some(c)).is_some());
    filed.sort();
    let configured = named_collection(Some(configured));
    match configured {
        Some(c) if filed.iter().any(|f| f == c) => Some(c.to_string()),
        _ => filed
            .into_iter()
            .next()
            .or_else(|| configured.map(str::to_string)),
    }
}

/// [`landing_collection`] for a node, from its local memberships. The one resolution every
/// first push uses (the live push and the sweep). A failed read is an error, so the push is
/// offered again: it is never read as "filed nowhere", which would send the note unfiled.
pub async fn resolve_landing_collection(
    ns: &nodespace_core::NodeService,
    node_id: &str,
    configured: &str,
) -> anyhow::Result<Option<String>> {
    let filed = ns
        .store()
        .get_node_memberships(node_id)
        .await
        .map_err(|e| anyhow::anyhow!("memberships of {node_id}: {e}"))?;
    Ok(landing_collection(configured, filed))
}

/// The sibling `order` stored on this device for the `has_child` link from `parent` to
/// `child`: what a first push of the child sends with the link that goes in with it.
/// `None` for a root, an unknown parent, a link without an order or a failed read (the
/// link is then sent without one, and the edge push writes the order afterwards).
pub async fn local_parent_order(
    ns: &nodespace_core::NodeService,
    parent: &supabase::LocalParent,
    child: &str,
) -> Option<f64> {
    let supabase::LocalParent::Under(parent) = parent else {
        return None;
    };
    ns.store()
        .get_relationship_record(parent, child, "has_child")
        .await
        .ok()
        .flatten()
        .and_then(|record| {
            record
                .properties
                .get("order")
                .and_then(serde_json::Value::as_f64)
        })
}

pub use postgrest::{InsertNodeOutcome, PostgrestConfig, PostgrestWriter, WriteOutcome};
pub use supabase::{PushNode, SupabasePushConsumer};

/// Minimal scripted HTTP/1.1 responder for exercising the PostgREST writer
/// against canned status/body sequences without a live Supabase. Test-only.
#[cfg(test)]
pub(crate) mod test_server {
    use std::sync::{Arc, Mutex};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// Chooses the `(status, body)` for the `n`-th request (1-based, counted
    /// per path) to `path`.
    pub type Script = dyn Fn(usize, &str) -> (u16, String) + Send + Sync;

    /// Spawn a scripted server; returns its base URL and the ordered request
    /// paths it served. Each connection serves one request then closes
    /// (`Connection: close`), so the client reconnects per call — no keep-alive
    /// parsing needed.
    pub async fn spawn(script: Arc<Script>) -> (String, Arc<Mutex<Vec<String>>>) {
        let (base, seen, _requests) = spawn_recording(script).await;
        (base, seen)
    }

    /// One request as the server received it: the raw head (request line plus
    /// headers) and the body.
    #[derive(Debug, Clone)]
    pub struct Recorded {
        pub head: String,
        pub body: String,
    }

    impl Recorded {
        /// The value of header `name` (case-insensitive), if sent.
        pub fn header(&self, name: &str) -> Option<&str> {
            self.head.lines().find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.trim().eq_ignore_ascii_case(name).then(|| v.trim())
            })
        }
    }

    /// [`Script`] that also picks response headers (`name`, `value`).
    pub type HeaderScript =
        dyn Fn(usize, &str) -> (u16, Vec<(String, String)>, String) + Send + Sync;

    /// [`spawn`], additionally returning every request's head and body in the
    /// order served, for tests that assert on what was sent.
    pub async fn spawn_recording(
        script: Arc<Script>,
    ) -> (String, Arc<Mutex<Vec<String>>>, Arc<Mutex<Vec<Recorded>>>) {
        spawn_recording_with_headers(Arc::new(move |nth, path| {
            let (status, body) = script(nth, path);
            (status, Vec::new(), body)
        }))
        .await
    }

    /// [`spawn_recording`] for a script that also sets response headers (a PostgREST
    /// `Content-Range`, say).
    pub async fn spawn_recording_with_headers(
        script: Arc<HeaderScript>,
    ) -> (String, Arc<Mutex<Vec<String>>>, Arc<Mutex<Vec<Recorded>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_srv = seen.clone();
        let requests: Arc<Mutex<Vec<Recorded>>> = Arc::new(Mutex::new(Vec::new()));
        let requests_srv = requests.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let script = script.clone();
                let seen = seen_srv.clone();
                let requests = requests_srv.clone();
                tokio::spawn(async move {
                    // Read the head, then drain the Content-Length body so the
                    // client never sees a reset mid-request.
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 1024];
                    let header_end = loop {
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                        if let Some(pos) = find_subslice(&buf, b"\r\n\r\n") {
                            break pos + 4;
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
                    let content_length = head
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().ok())?
                        })
                        .unwrap_or(0);
                    while buf.len() < header_end + content_length {
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    }
                    // Request path = second token of the request line.
                    let path = head
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("")
                        .to_string();
                    let body_end = buf.len().min(header_end + content_length);
                    requests.lock().expect("requests lock").push(Recorded {
                        head: head.clone(),
                        body: String::from_utf8_lossy(&buf[header_end..body_end]).to_string(),
                    });
                    let nth = {
                        let mut s = seen.lock().expect("seen lock");
                        s.push(path.clone());
                        s.iter().filter(|p| p.as_str() == path).count()
                    };
                    let (status, headers, body) = script(nth, &path);
                    let extra: String = headers
                        .iter()
                        .map(|(k, v)| format!("{k}: {v}\r\n"))
                        .collect();
                    let resp = format!(
                        "HTTP/1.1 {status} Scripted\r\nContent-Type: application/json\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len(),
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        (format!("http://{addr}"), seen, requests)
    }

    fn find_subslice(hay: &[u8], needle: &[u8]) -> Option<usize> {
        hay.windows(needle.len()).position(|w| w == needle)
    }
}

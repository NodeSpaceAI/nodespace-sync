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
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_srv = seen.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let script = script.clone();
                let seen = seen_srv.clone();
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
                    let nth = {
                        let mut s = seen.lock().expect("seen lock");
                        s.push(path.clone());
                        s.iter().filter(|p| p.as_str() == path).count()
                    };
                    let (status, body) = script(nth, &path);
                    let resp = format!(
                        "HTTP/1.1 {status} Scripted\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len(),
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        (format!("http://{addr}"), seen)
    }

    fn find_subslice(hay: &[u8], needle: &[u8]) -> Option<usize> {
        hay.windows(needle.len()).position(|w| w == needle)
    }
}

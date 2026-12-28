//! The cloud's retained text of deleted notes, read through `get_deleted_text`.
//!
//! The cloud keeps the text of a deleted note for a short window. A device whose pushed
//! edit another device's delete took reads it here, so the Saved copy carries what the
//! cloud held. The read is best effort: an RPC that is absent (a tenant without the
//! retention migration answers 404), an HTTP error, a transport failure or an unreadable
//! answer all mean "nothing to recover from the cloud", never a failed sync round. Every
//! one of those failures, an unreadable 200 body included, pauses further calls for a
//! while, so a tenant that keeps failing costs one request per pause, not one per row.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nodespace_sync::pull::membership::call_membership_rpc;
use serde::Deserialize;
use tokio::sync::watch;
use tracing::{debug, info};

/// The most ids the cloud function takes in one call.
pub(super) const MAX_IDS_PER_CALL: usize = 100;

const RPC: &str = "get_deleted_text";

/// After the RPC answered 404 (a tenant without the retention migration) no call is made
/// for this long.
const ABSENT_WINDOW: Duration = Duration::from_secs(600);
/// After a transport fault, a timeout, a server/auth error or an unreadable answer no call
/// is made for this long.
const FAULT_COOLDOWN: Duration = Duration::from_secs(60);
/// The longest one call may take when a single note's copy waits on it (the per-row apply).
pub(super) const SINGLE_CALL_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Deserialize)]
struct RetainedRow {
    id: String,
    #[serde(default)]
    content: String,
}

/// Where the reader gets "now" from; a test replaces it with a clock it moves by hand.
type Clock = Arc<dyn Fn() -> Instant + Send + Sync>;

/// Reads retained text with the signed-in session's current token.
#[derive(Clone)]
pub struct RetainedTextReader {
    http: reqwest::Client,
    base_url: String,
    anon_key: String,
    schema: String,
    token: watch::Receiver<String>,
    /// The first failed read is logged at info; later ones at debug.
    logged: Arc<AtomicBool>,
    /// No call before this instant (see [`ABSENT_WINDOW`], [`FAULT_COOLDOWN`]).
    paused_until: Arc<Mutex<Option<Instant>>>,
    absent_window: Duration,
    fault_cooldown: Duration,
    /// The longest one call may take when a single note's copy waits on it.
    single_call_timeout: Duration,
    clock: Clock,
}

impl RetainedTextReader {
    pub fn new(
        base_url: String,
        anon_key: String,
        schema: String,
        token: watch::Receiver<String>,
    ) -> Self {
        let http = nodespace_sync::device_registry::workspace_client_builder()
            .timeout(std::time::Duration::from_secs(15))
            .build()
            .unwrap_or_default();
        Self {
            http,
            base_url,
            anon_key,
            schema,
            token,
            logged: Arc::new(AtomicBool::new(false)),
            paused_until: Arc::new(Mutex::new(None)),
            absent_window: ABSENT_WINDOW,
            fault_cooldown: FAULT_COOLDOWN,
            single_call_timeout: SINGLE_CALL_TIMEOUT,
            clock: Arc::new(Instant::now),
        }
    }

    /// For a test: a shorter single-call timeout than the five seconds.
    #[cfg(test)]
    pub(super) fn with_single_call_timeout(mut self, timeout: Duration) -> Self {
        self.single_call_timeout = timeout;
        self
    }

    /// The longest one call may take when a single note's copy waits on it (the per-row apply).
    pub(super) fn single_call_timeout(&self) -> Duration {
        self.single_call_timeout
    }

    fn paused(&self) -> bool {
        let g = self.paused_until.lock().unwrap_or_else(|p| p.into_inner());
        g.is_some_and(|until| (self.clock)() < until)
    }

    fn pause_for(&self, d: Duration) {
        *self.paused_until.lock().unwrap_or_else(|p| p.into_inner()) = Some((self.clock)() + d);
    }

    fn note_failure(&self, what: &str) {
        if self.logged.swap(true, Ordering::Relaxed) {
            debug!(
                reason = what,
                "retained text unavailable: keeping the local copy"
            );
        } else {
            info!(
                reason = what,
                "retained text unavailable from the cloud: Saved copies keep the text this device pushed"
            );
        }
    }

    /// The retained text of each id the cloud answers for, in batches of at most
    /// [`MAX_IDS_PER_CALL`]. An id the cloud does not answer, an empty text, and every
    /// failure are simply missing from the result.
    #[cfg(test)]
    pub(super) async fn read(&self, ids: &[String]) -> HashMap<String, String> {
        self.read_within(ids, None).await
    }

    /// [`Self::read`] with each call bounded by `timeout` (none: the client's own).
    /// While the RPC is known absent or the cloud is in a fault cooldown, nothing is
    /// sent and the answer is empty at once.
    pub(super) async fn read_within(
        &self,
        ids: &[String],
        timeout: Option<Duration>,
    ) -> HashMap<String, String> {
        let mut out = HashMap::new();
        let mut unique: Vec<&String> = Vec::new();
        let mut seen = HashSet::new();
        for id in ids {
            if seen.insert(id) {
                unique.push(id);
            }
        }
        for batch in unique.chunks(MAX_IDS_PER_CALL) {
            if self.paused() {
                break;
            }
            let jwt = self.token.borrow().clone();
            let args = serde_json::json!({ "p_ids": batch });
            let call = call_membership_rpc(
                &self.http,
                &self.base_url,
                &self.anon_key,
                &self.schema,
                &jwt,
                RPC,
                &args,
            );
            let answer = match timeout {
                Some(t) => tokio::time::timeout(t, call)
                    .await
                    .unwrap_or_else(|_| Err(anyhow::anyhow!("get_deleted_text timed out"))),
                None => call.await,
            };
            let (status, body) = match answer {
                Ok(r) => r,
                Err(_) => {
                    self.note_failure("request failed");
                    self.pause_for(self.fault_cooldown);
                    break;
                }
            };
            if status == 404 {
                self.note_failure("the cloud has no get_deleted_text");
                self.pause_for(self.absent_window);
                break;
            }
            if !(200..300).contains(&status) {
                self.note_failure(&format!("HTTP {status}"));
                self.pause_for(self.fault_cooldown);
                break;
            }
            let Ok(rows) = serde_json::from_str::<Vec<RetainedRow>>(&body) else {
                self.note_failure("unreadable answer");
                self.pause_for(self.fault_cooldown);
                break;
            };
            for row in rows {
                if !row.content.is_empty() && batch.iter().any(|id| **id == row.id) {
                    out.insert(row.id, row.content);
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cloud_sync::fake_postgrest::FakePostgrest;

    async fn reader(fake: &FakePostgrest) -> RetainedTextReader {
        let rx = watch::channel("jwt-1".to_string()).1;
        RetainedTextReader::new(fake.url.clone(), "anon".into(), "tenant_x".into(), rx)
    }

    #[tokio::test]
    async fn reads_rows_and_sends_the_profile_headers() {
        let fake = FakePostgrest::start().await;
        fake.rpc(
            RPC,
            "200 OK",
            r#"[{"id":"a","node_type":"text","content":"kept","version":3,"deleted_at":"2026-11-01T00:00:00Z","retained_until":"2026-11-08T00:00:00Z"},
                {"id":"zz","node_type":"text","content":"not asked","version":1,"deleted_at":"x","retained_until":"y"},
                {"id":"b","node_type":"text","content":"","version":1,"deleted_at":"x","retained_until":"y"}]"#,
        );
        let got = reader(&fake)
            .await
            .read(&["a".into(), "b".into(), "c".into()])
            .await;
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(got["a"], "kept");
        let calls = fake.rpc_calls(RPC);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].header("accept-profile"), Some("tenant_x"));
        assert_eq!(calls[0].header("authorization"), Some("Bearer jwt-1"));
        assert_eq!(calls[0].json()["p_ids"], serde_json::json!(["a", "b", "c"]));
    }

    #[tokio::test]
    async fn ids_go_in_batches_of_at_most_a_hundred() {
        let fake = FakePostgrest::start().await;
        fake.rpc(RPC, "200 OK", "[]");
        let ids: Vec<String> = (0..250).map(|i| format!("n{i}")).collect();
        let got = reader(&fake).await.read(&ids).await;
        assert!(got.is_empty());
        let sizes: Vec<usize> = fake
            .rpc_calls(RPC)
            .iter()
            .map(|c| c.json()["p_ids"].as_array().unwrap().len())
            .collect();
        assert_eq!(sizes, vec![100, 100, 50]);
    }

    /// A tenant without the retention migration answers 404 (PGRST202): nothing comes
    /// back and nothing fails; so do server errors and garbage.
    #[tokio::test]
    async fn an_absent_or_failing_rpc_yields_nothing() {
        // each failure on its own reader: the first one starts a pause
        for (status, body) in [
            ("404 Not Found", r#"{"code":"PGRST202"}"#),
            ("401 Unauthorized", "{}"),
            ("403 Forbidden", "{}"),
            ("500 Internal Server Error", r#"{"message":"boom"}"#),
        ] {
            let fake = FakePostgrest::start().await;
            fake.rpc(RPC, status, body);
            assert!(reader(&fake).await.read(&["a".into()]).await.is_empty());
        }
        let fake = FakePostgrest::start().await;
        fake.rpc(RPC, "200 OK", "not json");
        assert!(reader(&fake).await.read(&["a".into()]).await.is_empty());
        let dead = RetainedTextReader::new(
            "http://127.0.0.1:1".into(),
            "anon".into(),
            "s".into(),
            watch::channel(String::new()).1,
        );
        assert!(dead.read(&["a".into()]).await.is_empty());
    }

    /// A 404 stops further requests for the window; a fault stops them for the
    /// cooldown, after which a call is made again.
    #[tokio::test]
    async fn an_absent_rpc_and_a_fault_pause_further_calls() {
        // absent: the second and third reads send nothing
        let fake = FakePostgrest::start().await;
        let r = reader(&fake).await;
        for _ in 0..3 {
            assert!(r.read(&["a".into()]).await.is_empty());
        }
        assert_eq!(fake.requests().len(), 1, "one request, then paused");

        // fault: paused for the cooldown, then asked again
        let fake = FakePostgrest::start().await;
        fake.rpc(RPC, "500 Internal Server Error", "{}");
        let mut r = reader(&fake).await;
        let clock = ManualClock::new();
        r.clock = clock.clock();
        r.read(&["a".into()]).await;
        r.read(&["a".into()]).await;
        assert_eq!(
            fake.rpc_calls(RPC).len(),
            1,
            "no request inside the cooldown"
        );
        clock.advance(FAULT_COOLDOWN - Duration::from_secs(1));
        r.read(&["a".into()]).await;
        assert_eq!(fake.rpc_calls(RPC).len(), 1, "still inside the cooldown");
        clock.advance(Duration::from_secs(2));
        fake.rpc(RPC, "200 OK", r#"[{"id":"a","content":"back"}]"#);
        let got = r.read(&["a".into()]).await;
        assert_eq!(fake.rpc_calls(RPC).len(), 2, "asked again after it");
        assert_eq!(got["a"], "back");

        // the absent window also ends
        let fake = FakePostgrest::start().await;
        let mut r = reader(&fake).await;
        let clock = ManualClock::new();
        r.clock = clock.clock();
        r.read(&["a".into()]).await;
        clock.advance(ABSENT_WINDOW - Duration::from_secs(1));
        r.read(&["a".into()]).await;
        assert_eq!(fake.requests().len(), 1, "still inside the window");
        clock.advance(Duration::from_secs(2));
        r.read(&["a".into()]).await;
        assert_eq!(fake.requests().len(), 2);
    }

    /// A tenant that keeps answering 200 with a body that cannot be read costs one request
    /// per cooldown, not one per batch or per row; it is asked again after the cooldown.
    #[tokio::test]
    async fn an_unreadable_answer_pauses_further_calls() {
        let fake = FakePostgrest::start().await;
        fake.rpc(RPC, "200 OK", "not json");
        let mut r = reader(&fake).await;
        let clock = ManualClock::new();
        r.clock = clock.clock();
        let ids: Vec<String> = (0..250).map(|i| format!("n{i}")).collect();
        assert!(r.read(&ids).await.is_empty());
        assert_eq!(
            fake.rpc_calls(RPC).len(),
            1,
            "the first batch stops the rest"
        );
        for _ in 0..5 {
            assert!(r.read(&["a".into()]).await.is_empty());
        }
        assert_eq!(fake.rpc_calls(RPC).len(), 1, "paused: no request per row");
        clock.advance(FAULT_COOLDOWN + Duration::from_secs(1));
        fake.rpc(RPC, "200 OK", r#"[{"id":"a","content":"back"}]"#);
        assert_eq!(r.read(&["a".into()]).await["a"], "back");
        assert_eq!(fake.rpc_calls(RPC).len(), 2);
    }

    /// A clock the test moves by hand, in place of sleeping through a pause.
    struct ManualClock(Arc<Mutex<Instant>>);

    impl ManualClock {
        fn new() -> Self {
            Self(Arc::new(Mutex::new(Instant::now())))
        }
        fn clock(&self) -> Clock {
            let now = self.0.clone();
            Arc::new(move || *now.lock().unwrap())
        }
        fn advance(&self, by: Duration) {
            *self.0.lock().unwrap() += by;
        }
    }

    /// A call that hangs is cut at the given timeout and starts the cooldown.
    #[tokio::test]
    async fn a_hung_call_is_cut_at_the_timeout() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((s, _)) = l.accept().await {
                held.push(s);
            }
        });
        let r =
            RetainedTextReader::new(url, "a".into(), "s".into(), watch::channel(String::new()).1);
        let t = Instant::now();
        let got = r
            .read_within(&["a".into()], Some(Duration::from_millis(200)))
            .await;
        assert!(got.is_empty());
        assert!(t.elapsed() < Duration::from_secs(3));
        assert!(r.paused());
    }

    #[test]
    fn a_single_notes_call_is_bounded_at_five_seconds() {
        let r = RetainedTextReader::new(
            "http://127.0.0.1:1".into(),
            "a".into(),
            "s".into(),
            watch::channel(String::new()).1,
        );
        assert_eq!(r.single_call_timeout(), Duration::from_secs(5));
    }
}

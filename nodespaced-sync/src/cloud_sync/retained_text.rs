//! The cloud's retained text of deleted notes, read through `get_deleted_text`.
//!
//! The cloud keeps the text of a deleted note for a short window. A device whose pushed
//! edit another device's delete took reads it here, so the Saved copy carries what the
//! cloud held. The read is best effort: an RPC that is absent (a tenant without the
//! retention migration answers 404), an HTTP error, a transport failure or an unreadable
//! answer all mean "nothing to recover from the cloud", never a failed sync round.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use nodespace_sync::pull::membership::call_membership_rpc;
use serde::Deserialize;
use tokio::sync::watch;
use tracing::{debug, info};

/// The most ids the cloud function takes in one call.
pub(super) const MAX_IDS_PER_CALL: usize = 100;

const RPC: &str = "get_deleted_text";

#[derive(Debug, Deserialize)]
struct RetainedRow {
    id: String,
    #[serde(default)]
    content: String,
}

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
}

impl RetainedTextReader {
    pub fn new(
        base_url: String,
        anon_key: String,
        schema: String,
        token: watch::Receiver<String>,
    ) -> Self {
        let http = reqwest::Client::builder()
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
        }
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
    pub(super) async fn read(&self, ids: &[String]) -> HashMap<String, String> {
        let mut out = HashMap::new();
        let mut unique: Vec<&String> = Vec::new();
        let mut seen = HashSet::new();
        for id in ids {
            if seen.insert(id) {
                unique.push(id);
            }
        }
        for batch in unique.chunks(MAX_IDS_PER_CALL) {
            let jwt = self.token.borrow().clone();
            let args = serde_json::json!({ "p_ids": batch });
            let (status, body) = match call_membership_rpc(
                &self.http,
                &self.base_url,
                &self.anon_key,
                &self.schema,
                &jwt,
                RPC,
                &args,
            )
            .await
            {
                Ok(r) => r,
                Err(_) => {
                    self.note_failure("request failed");
                    continue;
                }
            };
            if !(200..300).contains(&status) {
                self.note_failure(&format!("HTTP {status}"));
                continue;
            }
            let Ok(rows) = serde_json::from_str::<Vec<RetainedRow>>(&body) else {
                self.note_failure("unreadable answer");
                continue;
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
        let fake = FakePostgrest::start().await;
        // no rpc registered: the fake answers 404
        let r = reader(&fake).await;
        assert!(r.read(&["a".into()]).await.is_empty());
        fake.rpc(RPC, "500 Internal Server Error", r#"{"message":"boom"}"#);
        assert!(r.read(&["a".into()]).await.is_empty());
        fake.rpc(RPC, "200 OK", "not json");
        assert!(r.read(&["a".into()]).await.is_empty());
        assert_eq!(fake.rpc_calls(RPC).len(), 3);
        let dead = RetainedTextReader::new(
            "http://127.0.0.1:1".into(),
            "anon".into(),
            "s".into(),
            watch::channel(String::new()).1,
        );
        assert!(dead.read(&["a".into()]).await.is_empty());
    }
}

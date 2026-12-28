//! The cloud's typed-wire capability (ADR-083, ADR-105).
//!
//! The wire has one shape: a person is a `person`, a collection is a `collection`, Sync's
//! state is the declared bare field in the type's own bucket (a collection's
//! `owner_person_id`; a person carries none), and a `member_of` edge carries its tier at `sync.permission` only.
//! A workspace speaks it from `typed_wire_level() >= 3` ([`REQUIRED_LEVEL`]).
//!
//! A workspace that answers a lower level, or has no such function, is not written to in
//! any other shape: [`TypedWire::standing`] says `Behind` and every writer that sends a row
//! or an edge refuses (see `PostgrestWriter::require_upgraded`), and a session start pauses
//! with a pill message. A workspace that cannot be asked, once the last answer is older
//! than [`ANSWER_TTL`], is `Unknown` and is treated the same way until a probe answers.

use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::Value;
use tracing::{debug, info};

/// The lowest `typed_wire_level()` at which the cloud reads the shape a device holds: the
/// types `person` and `collection`, the declared state fields under their bare names,
/// `sync.permission` alone on a `member_of` edge. Below it (level 2 is the cloud of
/// migration 33's first form, which reads a prefixed owner) nothing is written.
pub const REQUIRED_LEVEL: i64 = 3;

/// The lowest `typed_wire_level()` at which the cloud takes every kind of relationship
/// between two nodes (not only `has_child`, `member_of` and `mentions`) and carries the
/// properties of an edge. Held separately from [`REQUIRED_LEVEL`]: a workspace at level 3
/// still takes everything else this build writes, and only the other kinds of edge wait.
pub const EDGE_LEVEL: i64 = 4;

const PROBE_TIMEOUT: Duration = Duration::from_secs(15);

/// How long an answer is trusted. An older one is asked for again before a row or an edge
/// is written, and when the workspace cannot be asked nothing is written: a workspace
/// taken back to an older level (or one this session has lost touch with) would read the
/// bare shape wrongly (a private collection as open to every member).
pub const ANSWER_TTL: Duration = Duration::from_secs(60);

/// The least time between two probes made because a write found the answer stale and
/// the last probe could not be answered. Keeps a down cloud from costing a probe per write.
pub const REPROBE_GAP: Duration = Duration::from_secs(5);

/// What one capability probe found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Probe {
    /// The cloud answered with this level.
    Level(i64),
    /// The cloud has no `typed_wire_level()` (the migration is not applied).
    Absent,
    /// The cloud could not be asked (transport fault, expired token, 5xx). Says
    /// nothing about the schema.
    Unreachable(String),
}

/// Where the workspace stands as far as this handle knows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Standing {
    /// A fresh answer of [`REQUIRED_LEVEL`] or more.
    Upgraded,
    /// A fresh answer below [`REQUIRED_LEVEL`] (0 when the function is absent).
    Behind(i64),
    /// No answer yet, or the last one is older than [`ANSWER_TTL`].
    Unknown,
}

#[derive(Debug)]
struct Inner {
    level: AtomicI64,
    notice_given: AtomicBool,
    /// When the workspace last answered (a level, or that it has no such function); `None`
    /// before any answer. A probe that could not be answered does not count.
    answered_at: Mutex<Option<Instant>>,
    /// When a probe was last made because a write found the answer stale ([`REPROBE_GAP`]).
    last_reprobe: Mutex<Option<Instant>>,
    /// The last probe was refused because the access token expired; cleared by any answer.
    sign_in_expired: AtomicBool,
    /// Held while a writer asks the workspace again, so writers that find the answer stale
    /// at the same moment wait for that one answer instead of failing or asking too.
    probe_turn: tokio::sync::Mutex<()>,
}

impl Default for Inner {
    fn default() -> Self {
        Self {
            level: AtomicI64::new(0),
            notice_given: AtomicBool::new(false),
            answered_at: Mutex::new(None),
            last_reprobe: Mutex::new(None),
            sign_in_expired: AtomicBool::new(false),
            probe_turn: tokio::sync::Mutex::new(()),
        }
    }
}

/// The capability of the workspace this session is connected to, shared by every
/// writer of the session. A fresh handle has no answer: closed.
#[derive(Debug, Clone, Default)]
pub struct TypedWire(Arc<Inner>);

impl TypedWire {
    /// A handle already at `level`, answered just now (tests, and callers that know the
    /// answer).
    pub fn with_level(level: i64) -> Self {
        let wire = Self::default();
        wire.set_level(level);
        wire
    }

    /// The level the last successful probe reported; 0 before any, and after an
    /// answer that the function is absent.
    pub fn level(&self) -> i64 {
        self.0.level.load(Ordering::SeqCst)
    }

    /// Did the last probe fail because the cloud said the access token expired?
    pub fn sign_in_expired(&self) -> bool {
        self.0.sign_in_expired.load(Ordering::SeqCst)
    }

    pub fn set_level(&self, level: i64) {
        self.0.sign_in_expired.store(false, Ordering::SeqCst);
        self.0.level.store(level, Ordering::SeqCst);
        if let Ok(mut at) = self.0.answered_at.lock() {
            *at = Some(Instant::now());
        }
    }

    /// Is the last answer older than [`ANSWER_TTL`]? True when there has been none.
    pub fn answer_is_stale(&self) -> bool {
        self.0
            .answered_at
            .lock()
            .map(|at| at.is_none_or(|t| t.elapsed() >= ANSWER_TTL))
            .unwrap_or(true)
    }

    /// Make the last answer look `by` older than it is (tests: a stale answer without
    /// waiting for one).
    #[doc(hidden)]
    pub fn backdate_answer(&self, by: Duration) {
        if let Ok(mut at) = self.0.answered_at.lock() {
            *at = at.map(|t| t.checked_sub(by).unwrap_or(t));
        }
    }

    /// May a probe be made now because a write found the answer stale ([`REPROBE_GAP`])?
    /// Says yes at most once per gap, and records that it did.
    pub fn claim_reprobe(&self) -> bool {
        let Ok(mut last) = self.0.last_reprobe.lock() else {
            return false;
        };
        if last.is_none_or(|t| t.elapsed() >= REPROBE_GAP) {
            *last = Some(Instant::now());
            true
        } else {
            false
        }
    }

    /// The turn to ask the workspace again: held while a writer probes, so the writers that
    /// found the answer stale together find the new one when they get their turn.
    pub async fn probe_turn(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.0.probe_turn.lock().await
    }

    /// Where the workspace stands: [`Standing::Unknown`] when the answer is missing or
    /// stale, otherwise whether the fresh answer reaches [`REQUIRED_LEVEL`].
    pub fn standing(&self) -> Standing {
        self.standing_at(REQUIRED_LEVEL)
    }

    /// [`Self::standing`] against `required` instead of [`REQUIRED_LEVEL`] (the kinds of
    /// edge that need [`EDGE_LEVEL`]).
    pub fn standing_at(&self, required: i64) -> Standing {
        if self.answer_is_stale() {
            Standing::Unknown
        } else if self.level() >= required {
            Standing::Upgraded
        } else {
            Standing::Behind(self.level())
        }
    }

    /// Has the workspace answered [`REQUIRED_LEVEL`] or more (the answer's age aside)?
    /// Gates the work that only makes sense against such a workspace (the AI-chat
    /// collection); writers use [`Self::standing`].
    pub fn is_upgraded(&self) -> bool {
        self.level() >= REQUIRED_LEVEL
    }

    /// Take a probe's answer. A level below [`REQUIRED_LEVEL`] and an absent function are
    /// logged at info once per handle; an unreachable cloud leaves the last answer
    /// standing, without refreshing it (a dropped connection says nothing about the
    /// schema, and the answer grows stale).
    pub fn record(&self, probe: &Probe, schema: &str) {
        match probe {
            Probe::Level(level) => {
                self.set_level(*level);
                if *level < REQUIRED_LEVEL {
                    self.log_behind(schema, Some(*level));
                }
            }
            Probe::Absent => {
                self.set_level(0);
                self.log_behind(schema, None);
            }
            Probe::Unreachable(why) => {
                self.0
                    .sign_in_expired
                    .store(crate::auth::says_jwt_expired(why), Ordering::SeqCst);
                debug!(schema, error = %why, "typed-wire probe: the workspace could not be asked; keeping the last answer");
            }
        }
    }

    /// True the first time it is asked on this handle, false after.
    fn claim_notice(&self) -> bool {
        !self.0.notice_given.swap(true, Ordering::SeqCst)
    }

    fn log_behind(&self, schema: &str, level: Option<i64>) {
        if self.claim_notice() {
            info!(
                schema,
                level = ?level,
                required = REQUIRED_LEVEL,
                "the workspace has not been upgraded for this version of Sync: nothing is written \
                 to it until its schema is updated"
            );
        }
    }

    /// `edge` as the workspace reads it: a `member_of` edge carries its tier at
    /// `sync.permission` only. A top-level `permission` (an edge this device pulled or built
    /// with both tiers) is removed, and its value becomes the `sync.permission` when that is
    /// missing. Borrowed when nothing changes.
    pub fn conform_edge(edge: &Value) -> Cow<'_, Value> {
        if edge.get("relationship_type").and_then(Value::as_str) != Some("member_of")
            || edge
                .get("properties")
                .and_then(Value::as_object)
                .is_none_or(|p| !p.contains_key("permission"))
        {
            return Cow::Borrowed(edge);
        }
        let mut owned = edge.clone();
        if let Some(props) = owned.get_mut("properties").and_then(Value::as_object_mut) {
            let top = props.remove("permission");
            let has_sync_tier = props
                .get("sync")
                .and_then(Value::as_object)
                .is_some_and(|s| s.contains_key("permission"));
            if let (Some(top), false) = (top, has_sync_tier) {
                let sync = props
                    .entry("sync".to_string())
                    .or_insert_with(|| Value::Object(serde_json::Map::new()));
                if !sync.is_object() {
                    *sync = Value::Object(serde_json::Map::new());
                }
                if let Some(sync) = sync.as_object_mut() {
                    sync.insert("permission".to_string(), top);
                }
            }
        }
        Cow::Owned(owned)
    }
}

/// Ask the workspace for its `typed_wire_level()`.
pub async fn probe(base_url: &str, anon_key: &str, schema: &str, jwt: &str) -> Probe {
    let http = match crate::device_registry::workspace_client_builder()
        .timeout(PROBE_TIMEOUT)
        .build()
    {
        Ok(http) => http,
        Err(e) => return Probe::Unreachable(format!("http client: {e}")),
    };
    let resp = http
        .post(crate::push::postgrest::rpc_url(
            base_url,
            "typed_wire_level",
        ))
        .header("apikey", anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Content-Profile", schema)
        .json(&serde_json::json!({}))
        .send()
        .await;
    match resp {
        Ok(resp) => {
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            classify(status, &body)
        }
        Err(e) => Probe::Unreachable(e.to_string()),
    }
}

/// Read a probe's HTTP answer.
pub fn classify(status: u16, body: &str) -> Probe {
    if (200..300).contains(&status) {
        return match serde_json::from_str::<Value>(body) {
            Ok(Value::Number(n)) => match n.as_i64() {
                Some(level) => Probe::Level(level),
                None => Probe::Unreachable(format!("unreadable level: {body}")),
            },
            // A scalar function may come back wrapped in an array by an older gateway.
            Ok(Value::Array(rows)) if rows.len() == 1 && rows[0].is_i64() => {
                Probe::Level(rows[0].as_i64().unwrap_or(0))
            }
            _ => Probe::Unreachable(format!("unreadable level: {body}")),
        };
    }
    // PostgREST answers an unknown function with 404 and PGRST202; Postgres itself
    // with 42883 (undefined_function).
    if status == 404 || body.contains("PGRST202") || body.contains("42883") {
        return Probe::Absent;
    }
    Probe::Unreachable(format!("HTTP {status}: {body}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// An answer refused as an expired token marks the handle; the next answer of any kind
    /// clears it, and a refusal for another reason does not set it.
    #[test]
    fn the_expired_sign_in_mark_clears_on_a_later_answer() {
        let wire = TypedWire::default();
        assert!(!wire.sign_in_expired());
        wire.record(
            &classify(401, r#"{"code":"PGRST303","message":"JWT expired"}"#),
            "t",
        );
        assert!(wire.sign_in_expired());
        wire.record(&classify(503, "unavailable"), "t");
        assert!(!wire.sign_in_expired(), "another refusal is not an expiry");
        wire.record(&classify(401, "HTTP 401 JWT expired"), "t");
        assert!(wire.sign_in_expired());
        wire.record(&Probe::Level(REQUIRED_LEVEL), "t");
        assert!(!wire.sign_in_expired());
    }

    /// The edge level is above the level every other write needs: a workspace that answers
    /// the older level is upgraded for rows and behind for the other kinds of edge.
    #[test]
    fn the_edge_level_is_asked_separately_from_the_required_level() {
        let wire = TypedWire::with_level(REQUIRED_LEVEL);
        assert_eq!(wire.standing(), Standing::Upgraded);
        assert_eq!(
            wire.standing_at(EDGE_LEVEL),
            Standing::Behind(REQUIRED_LEVEL)
        );
        wire.set_level(EDGE_LEVEL);
        assert_eq!(wire.standing_at(EDGE_LEVEL), Standing::Upgraded);
        assert_eq!(wire.standing(), Standing::Upgraded);
        assert_eq!(
            TypedWire::default().standing_at(EDGE_LEVEL),
            Standing::Unknown
        );
    }

    #[test]
    fn a_fresh_handle_is_unknown_and_only_the_required_level_is_upgraded() {
        let wire = TypedWire::default();
        assert_eq!(wire.standing(), Standing::Unknown);
        assert!(!wire.is_upgraded());
        for behind in [0, 1, 2] {
            wire.set_level(behind);
            assert_eq!(wire.standing(), Standing::Behind(behind));
            assert!(!wire.is_upgraded());
        }
        wire.set_level(REQUIRED_LEVEL);
        assert_eq!(wire.standing(), Standing::Upgraded);
        wire.set_level(REQUIRED_LEVEL + 1);
        assert_eq!(wire.standing(), Standing::Upgraded);
    }

    /// An answer older than the time it is trusted is no answer: the standing is unknown
    /// whatever level it reported, so a writer asks again and, if it cannot, refuses.
    #[test]
    fn a_stale_answer_is_unknown_whatever_it_said() {
        for level in [0, 2, 3] {
            let wire = TypedWire::with_level(level);
            wire.backdate_answer(ANSWER_TTL + Duration::from_secs(1));
            assert!(wire.answer_is_stale());
            assert_eq!(wire.standing(), Standing::Unknown, "level {level}");
        }
        let fresh = TypedWire::with_level(3);
        fresh.backdate_answer(ANSWER_TTL - Duration::from_secs(5));
        assert_eq!(fresh.standing(), Standing::Upgraded);
    }

    #[test]
    fn the_probe_answer_is_read_from_the_http_reply() {
        assert_eq!(classify(200, "3"), Probe::Level(3));
        assert_eq!(classify(200, "0"), Probe::Level(0));
        assert_eq!(classify(200, "[2]"), Probe::Level(2));
        assert_eq!(classify(404, "{}"), Probe::Absent);
        assert_eq!(
            classify(
                404,
                r#"{"code":"PGRST202","message":"Could not find the function"}"#
            ),
            Probe::Absent
        );
        assert_eq!(classify(400, r#"{"code":"42883"}"#), Probe::Absent);
        for (status, body) in [(401, "jwt expired"), (503, ""), (200, "\"one\""), (200, "")] {
            assert!(
                matches!(classify(status, body), Probe::Unreachable(_)),
                "{status} {body}"
            );
        }
    }

    #[test]
    fn the_notice_that_the_workspace_is_behind_is_given_once() {
        let wire = TypedWire::default();
        assert!(wire.claim_notice());
        assert!(!wire.claim_notice());
        assert!(!wire.clone().claim_notice());
        wire.record(&Probe::Absent, "t");
        wire.record(&Probe::Level(0), "t");
        assert!(!wire.claim_notice());
    }

    #[tokio::test]
    async fn the_probe_posts_to_the_tenant_function_with_the_schema_profile() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/rpc/typed_wire_level" => (200, "3".to_string()),
            _ => (500, format!("unexpected {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        assert_eq!(
            probe(&base, "anon", "tenant_x", "jwt").await,
            Probe::Level(3)
        );
        {
            let seen = requests.lock().unwrap();
            assert!(seen[0]
                .head
                .starts_with("POST /rest/v1/rpc/typed_wire_level"));
            let head = seen[0].head.to_ascii_lowercase();
            assert!(head.contains("content-profile: tenant_x"), "{head}");
            assert!(head.contains("authorization: bearer jwt"), "{head}");
            assert!(head.contains("apikey: anon"), "{head}");
        }
        assert!(matches!(
            probe("http://127.0.0.1:1", "anon", "tenant_x", "jwt").await,
            Probe::Unreachable(_)
        ));
    }

    /// A dropped connection says nothing about the schema: the last answer stays but is not
    /// refreshed, so it goes stale and the standing becomes unknown.
    #[test]
    fn an_unreachable_cloud_keeps_the_last_answer_without_refreshing_it() {
        let wire = TypedWire::default();
        wire.record(&Probe::Level(3), "t");
        assert_eq!(wire.standing(), Standing::Upgraded);
        wire.backdate_answer(ANSWER_TTL + Duration::from_secs(1));
        wire.record(&Probe::Unreachable("down".into()), "t");
        assert_eq!(wire.level(), 3, "the last answer stands");
        assert_eq!(
            wire.standing(),
            Standing::Unknown,
            "an unreachable probe does not renew the answer"
        );
        wire.record(&Probe::Absent, "t");
        assert_eq!(wire.standing(), Standing::Behind(0));
        wire.record(&Probe::Level(2), "t");
        assert_eq!(wire.standing(), Standing::Behind(2));
    }

    #[test]
    fn a_reprobe_is_claimed_once_per_gap() {
        let wire = TypedWire::default();
        assert!(wire.claim_reprobe());
        assert!(!wire.claim_reprobe());
        assert!(!wire.clone().claim_reprobe());
    }

    /// A `member_of` edge carries its tier at `sync.permission` only; other edges and
    /// edges already in that shape are untouched.
    #[test]
    fn a_member_edge_carries_its_tier_at_the_sync_path_only() {
        let both = json!({
            "relationship_type": "member_of",
            "properties": { "permission": "modify", "sync": { "permission": "modify" } }
        });
        let out = TypedWire::conform_edge(&both).into_owned();
        assert!(out["properties"].get("permission").is_none(), "{out}");
        assert_eq!(out["properties"]["sync"]["permission"], "modify");
        // A top-level tier alone becomes the sync tier.
        let top =
            json!({ "relationship_type": "member_of", "properties": { "permission": "readOnly" } });
        let out = TypedWire::conform_edge(&top).into_owned();
        assert!(out["properties"].get("permission").is_none());
        assert_eq!(out["properties"]["sync"]["permission"], "readOnly");
        // The sync tier wins over a different top-level one.
        let differ = json!({
            "relationship_type": "member_of",
            "properties": { "permission": "admin", "sync": { "permission": "modify" } }
        });
        assert_eq!(
            TypedWire::conform_edge(&differ)["properties"]["sync"]["permission"],
            "modify"
        );
        // Nothing to change: borrowed.
        let sync_only = json!({ "relationship_type": "member_of", "properties": { "sync": { "permission": "modify" } } });
        assert!(matches!(
            TypedWire::conform_edge(&sync_only),
            Cow::Borrowed(_)
        ));
        let has_child = json!({ "relationship_type": "has_child", "properties": { "permission": "x", "order": 1.0 } });
        assert!(matches!(
            TypedWire::conform_edge(&has_child),
            Cow::Borrowed(_)
        ));
    }
}

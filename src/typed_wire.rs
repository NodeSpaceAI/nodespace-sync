//! The cloud's typed-wire capability and the node type names that go on the wire
//! (ADR-083).
//!
//! A device holds a person as `person` and a collection as `collection` (sync#992,
//! ADR-105). Until the cloud change, the workspace names a collection `sync-collection`
//! on the wire, and only when it reports `typed_wire_level() >= 1` (the tenant schema
//! that accepts the type family): a cloud that has not applied that migration would
//! treat a `sync-collection` row as an ordinary, editable node, so this daemon fails
//! closed until the probe has answered with at least [`REQUIRED_LEVEL`].
//!
//! The wire names are decided in one place, [`TypedWire::wire_type`]: a person is
//! always `person` on the wire, and a collection (either name) is `sync-collection`
//! when the cloud is typed-capable and `collection` otherwise. Every writer that sends a
//! node row passes it through [`TypedWire::conform_row`], which also writes Sync's state fields in the bucket
//! the workspace reads them from ([`crate::node_kinds::properties_to_wire`]).

use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::Value;
use tracing::{debug, info};

use crate::node_kinds::{COLLECTION, PERSON, WIRE_SYNC_COLLECTION, WIRE_SYNC_PERSON};

/// The lowest `typed_wire_level()` at which the cloud accepts the type family.
pub const REQUIRED_LEVEL: i64 = 1;

/// The lowest `typed_wire_level()` at which the cloud reads the shape a device holds
/// (the declared state fields under their bare names, the types `person` and `collection`,
/// `sync.permission` alone). Level 2 is the cloud of migration 33, which reads the owner at
/// the prefixed key this build does not send: against it this build uses the legacy shape,
/// which that cloud refuses, and never sends a bare owner to it (a private collection would
/// read as open to every member).
pub const PLUGIN_LEVEL: i64 = 3;

/// The shape Sync's per-node state takes on the wire for one workspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireShape {
    /// The workspace reads the subtype names and buckets (`sync-collection`,
    /// `properties.sync-collection.owner_person_id`) and both edge tiers.
    Legacy,
    /// The workspace reads what a device holds.
    Plugin,
}

const PROBE_TIMEOUT: Duration = Duration::from_secs(15);

/// How long an answer of [`PLUGIN_LEVEL`] or more is trusted for a write that names a
/// private collection's owner in the place only such a workspace reads. An older answer
/// is asked for again first, and when the workspace cannot be asked the write is sent in
/// the legacy shape: a workspace taken back to level 1 (or one this session has lost
/// touch with) would otherwise read a collection with a declared owner and no legacy one
/// as open to every member. The other writes carry no owner and do not wait for it.
pub const ANSWER_TTL: Duration = Duration::from_secs(60);

/// The least time between two probes made because a write was refused as a refusal of
/// this person's standing while the legacy shape was in use (the workspace may have moved
/// on since the last answer). Short against the minimum gap after which a repeated
/// refusal drops a node, so the refusal that would drop it is always preceded by a probe.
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

#[derive(Debug)]
struct Inner {
    level: AtomicI64,
    notice_given: AtomicBool,
    /// When the workspace last answered (a level, or that it has no such function); `None`
    /// before any answer. A probe that could not be answered does not count.
    answered_at: Mutex<Option<Instant>>,
    /// When a probe was last made because a write was refused ([`REPROBE_GAP`]).
    last_reprobe: Mutex<Option<Instant>>,
}

impl Default for Inner {
    fn default() -> Self {
        Self {
            level: AtomicI64::new(0),
            notice_given: AtomicBool::new(false),
            answered_at: Mutex::new(None),
            last_reprobe: Mutex::new(None),
        }
    }
}

/// The capability of the workspace this session is connected to, shared by every
/// writer of the session. A fresh handle reads level 0: closed.
#[derive(Debug, Clone, Default)]
pub struct TypedWire(Arc<Inner>);

impl TypedWire {
    /// A handle already at `level` (tests, and callers that know the answer).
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

    pub fn set_level(&self, level: i64) {
        self.0.level.store(level, Ordering::SeqCst);
        if let Ok(mut at) = self.0.answered_at.lock() {
            *at = Some(Instant::now());
        }
    }

    /// Is the last answer older than the time it is trusted for a write that names an
    /// owner ([`ANSWER_TTL`])? True when there has been none.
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

    /// May a probe be made now because a write was refused ([`REPROBE_GAP`])? Says yes
    /// at most once per gap, and records that it did.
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

    /// Does the cloud accept the `sync-*` names?
    pub fn is_typed(&self) -> bool {
        self.level() >= REQUIRED_LEVEL
    }

    /// The shape this workspace reads: [`WireShape::Plugin`] from [`PLUGIN_LEVEL`], the
    /// legacy shape below it, and for a handle no probe has answered.
    pub fn shape(&self) -> WireShape {
        if self.level() >= PLUGIN_LEVEL {
            WireShape::Plugin
        } else {
            WireShape::Legacy
        }
    }

    /// Take a probe's answer. An absent function closes the handle and is logged at
    /// info once per handle; an unreachable cloud leaves the last answer standing
    /// (a dropped connection says nothing about the schema).
    pub fn record(&self, probe: &Probe, schema: &str) {
        match probe {
            Probe::Level(level) => {
                self.set_level(*level);
                if *level < REQUIRED_LEVEL {
                    self.log_below_required(schema, Some(*level));
                }
            }
            Probe::Absent => {
                self.set_level(0);
                self.log_below_required(schema, None);
            }
            Probe::Unreachable(why) => {
                debug!(schema, error = %why, "typed-wire probe: the workspace could not be asked; keeping the last answer");
            }
        }
    }

    /// True the first time it is asked on this handle, false after.
    fn claim_notice(&self) -> bool {
        !self.0.notice_given.swap(true, Ordering::SeqCst)
    }

    fn log_below_required(&self, schema: &str, level: Option<i64>) {
        if self.claim_notice() {
            info!(
                schema,
                level = ?level,
                required = REQUIRED_LEVEL,
                "the workspace does not accept the Sync subtypes yet: collections stay plain \
                 `collection` locally and on the wire until its schema is updated"
            );
        }
    }

    /// The type name `local` goes by on the wire.
    pub fn wire_type<'a>(&self, local: &'a str) -> &'a str {
        self.wire_type_as(self.shape(), local)
    }

    /// [`Self::wire_type`] for a shape the caller has already settled on.
    pub fn wire_type_as<'a>(&self, shape: WireShape, local: &'a str) -> &'a str {
        match local {
            PERSON | WIRE_SYNC_PERSON => PERSON,
            // The shape a device holds: a collection is `collection` on the wire too.
            COLLECTION | WIRE_SYNC_COLLECTION if shape == WireShape::Plugin => COLLECTION,
            COLLECTION | WIRE_SYNC_COLLECTION if self.is_typed() => WIRE_SYNC_COLLECTION,
            WIRE_SYNC_COLLECTION => COLLECTION,
            other => other,
        }
    }

    /// `properties` as this workspace reads them: the legacy buckets at
    /// [`WireShape::Legacy`] ([`crate::node_kinds::properties_to_wire`]); at
    /// [`WireShape::Plugin`] the state fields in the type's own bucket, with no bucket
    /// of the subtypes left (a live one becomes the key, a retired mark is dropped:
    /// [`crate::node_kinds::properties_from_wire`]). Borrowed when nothing changes.
    fn properties_on_wire<'a>(shape: WireShape, properties: &'a Value) -> Cow<'a, Value> {
        match shape {
            WireShape::Legacy => crate::node_kinds::properties_to_wire(properties),
            WireShape::Plugin => crate::node_kinds::properties_from_wire(properties),
        }
    }

    /// `edge` as this workspace reads it. Unchanged for a workspace that reads the legacy
    /// shape (the edge keeps both tiers). For one that reads the shape a device holds, a
    /// `member_of` edge carries its tier at `sync.permission` only: a top-level
    /// `permission` (an edge this device pulled before the workspace moved on) is
    /// removed, and its value becomes the `sync.permission` when that is missing. Borrowed
    /// when nothing changes.
    pub fn conform_edge<'a>(&self, edge: &'a Value) -> Cow<'a, Value> {
        self.conform_edge_as(self.shape(), edge)
    }

    /// [`Self::conform_edge`] for a shape the caller has already settled on.
    pub fn conform_edge_as<'a>(&self, shape: WireShape, edge: &'a Value) -> Cow<'a, Value> {
        if shape != WireShape::Plugin
            || edge.get("relationship_type").and_then(Value::as_str) != Some("member_of")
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

    /// A PATCH body for an existing cloud row. Like [`Self::conform_row`], except that a
    /// collection is never renamed down (a device names it `collection`, the chat
    /// collection `sync-collection`): while the workspace is not known to accept the
    /// type family the `node_type` is left out, so a content edit cannot downgrade a
    /// row the cloud already holds under the subtype name (it may be a private
    /// collection, or another device may have typed it).
    pub fn conform_patch<'a>(&self, patch: &'a Value) -> Cow<'a, Value> {
        self.conform_patch_as(self.shape(), patch)
    }

    /// [`Self::conform_patch`] for a shape the caller has already settled on.
    pub fn conform_patch_as<'a>(&self, shape: WireShape, patch: &'a Value) -> Cow<'a, Value> {
        if patch
            .get("node_type")
            .and_then(Value::as_str)
            .is_some_and(crate::node_kinds::is_collection)
            && !self.is_typed()
        {
            let mut owned = patch.clone();
            if let Some(map) = owned.as_object_mut() {
                map.remove("node_type");
            }
            return Cow::Owned(self.conform_row_as(shape, &owned).into_owned());
        }
        self.conform_row_as(shape, patch)
    }

    /// `row` as the workspace reads it: its `node_type` set to the wire name, and its
    /// properties carrying Sync's per-node state in the workspace's bucket
    /// ([`crate::node_kinds::properties_to_wire`]). Borrowed when nothing changes.
    pub fn conform_row<'a>(&self, row: &'a Value) -> Cow<'a, Value> {
        self.conform_row_as(self.shape(), row)
    }

    /// [`Self::conform_row`] for a shape the caller has already settled on.
    pub fn conform_row_as<'a>(&self, shape: WireShape, row: &'a Value) -> Cow<'a, Value> {
        let local = row.get("node_type").and_then(Value::as_str);
        let wire = local.map(|l| self.wire_type_as(shape, l));
        let type_changes = local.zip(wire).is_some_and(|(l, w)| l != w);
        let properties = row
            .get("properties")
            .map(|p| Self::properties_on_wire(shape, p));
        let properties_change = matches!(properties, Some(Cow::Owned(_)));
        if !type_changes && !properties_change {
            return Cow::Borrowed(row);
        }
        let mut owned = row.clone();
        if let Some(wire) = wire.filter(|_| type_changes) {
            owned["node_type"] = Value::String(wire.to_string());
        }
        if let Some(Cow::Owned(props)) = properties {
            owned["properties"] = props;
        }
        Cow::Owned(owned)
    }
}

/// Ask the workspace for its `typed_wire_level()`.
pub async fn probe(base_url: &str, anon_key: &str, schema: &str, jwt: &str) -> Probe {
    let http = match reqwest::Client::builder().timeout(PROBE_TIMEOUT).build() {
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

    #[test]
    fn a_fresh_handle_is_closed_and_a_level_of_one_opens_it() {
        let wire = TypedWire::default();
        assert!(!wire.is_typed());
        wire.set_level(1);
        assert!(wire.is_typed());
        wire.set_level(0);
        assert!(!wire.is_typed());
    }

    #[test]
    fn a_person_is_a_person_on_the_wire_and_a_collection_follows_the_capability() {
        let closed = TypedWire::default();
        let open = TypedWire::with_level(1);
        for wire in [&closed, &open] {
            assert_eq!(wire.wire_type("sync-person"), "person");
            assert_eq!(wire.wire_type("person"), "person");
            assert_eq!(wire.wire_type("text"), "text");
        }
        for local in ["collection", "sync-collection"] {
            assert_eq!(closed.wire_type(local), "collection", "{local}");
            assert_eq!(open.wire_type(local), "sync-collection", "{local}");
        }
    }

    #[test]
    fn a_device_collection_row_is_sent_as_sync_collection_to_a_typed_workspace() {
        let device = json!({ "id": "c", "node_type": "collection", "content": "x" });
        let open = TypedWire::with_level(1).conform_row(&device).into_owned();
        assert_eq!(open["node_type"], "sync-collection");
        assert_eq!(device["node_type"], "collection", "the input is untouched");
        assert!(matches!(
            TypedWire::default().conform_row(&device),
            Cow::Borrowed(_)
        ));
    }

    #[test]
    fn a_row_is_rewritten_only_when_its_name_changes() {
        let closed = TypedWire::default();
        let row = json!({ "id": "c", "node_type": "sync-collection", "content": "x" });
        let out = closed.conform_row(&row);
        assert_eq!(out["node_type"], "collection");
        assert_eq!(out["content"], "x");
        assert_eq!(
            row["node_type"], "sync-collection",
            "the input is untouched"
        );

        let text = json!({ "id": "t", "node_type": "text" });
        assert!(matches!(closed.conform_row(&text), Cow::Borrowed(_)));
        let patch = json!({ "content": "no type in a content patch" });
        assert!(matches!(closed.conform_row(&patch), Cow::Borrowed(_)));
        let person = json!({ "node_type": "sync-person" });
        assert_eq!(
            TypedWire::with_level(1).conform_row(&person)["node_type"],
            "person"
        );
    }

    /// A content patch of a collection, under either name, never carries a downgraded
    /// name: below level one the `node_type` is left out, so the cloud row keeps its type.
    #[test]
    fn a_patch_of_a_collection_never_downgrades_the_cloud_row() {
        let patch = json!({ "node_type": "sync-collection", "content": "T2" });
        let closed = TypedWire::default().conform_patch(&patch).into_owned();
        assert!(closed.get("node_type").is_none(), "{closed}");
        assert_eq!(closed["content"], "T2");
        let open = TypedWire::with_level(1).conform_patch(&patch);
        assert_eq!(open["node_type"], "sync-collection");
        let plain = json!({ "node_type": "collection", "content": "P" });
        // A device patches under `collection`: below level one that must not name a type
        // either, or it could rename a row the cloud holds as `sync-collection` down.
        assert!(TypedWire::default()
            .conform_patch(&plain)
            .get("node_type")
            .is_none());
        assert_eq!(
            TypedWire::with_level(1).conform_patch(&plain)["node_type"],
            "sync-collection"
        );
    }

    #[test]
    fn the_probe_answer_is_read_from_the_http_reply() {
        assert_eq!(classify(200, "1"), Probe::Level(1));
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
    fn the_notice_that_the_workspace_is_not_ready_is_given_once() {
        let wire = TypedWire::default();
        assert!(wire.claim_notice());
        assert!(!wire.claim_notice());
        // The clones the writers hold share it.
        assert!(!wire.clone().claim_notice());
        // Recording answers does not bring it back.
        wire.record(&Probe::Absent, "t");
        wire.record(&Probe::Level(0), "t");
        assert!(!wire.claim_notice());
    }

    #[tokio::test]
    async fn the_probe_posts_to_the_tenant_function_with_the_schema_profile() {
        use crate::push::test_server;
        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/rpc/typed_wire_level" => (200, "1".to_string()),
            _ => (500, format!("unexpected {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        assert_eq!(
            probe(&base, "anon", "tenant_x", "jwt").await,
            Probe::Level(1)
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
        // A closed port is not an answer about the schema.
        assert!(matches!(
            probe("http://127.0.0.1:1", "anon", "tenant_x", "jwt").await,
            Probe::Unreachable(_)
        ));
    }

    #[test]
    fn an_unreachable_cloud_keeps_the_last_answer_and_an_absent_function_closes_it() {
        let wire = TypedWire::default();
        wire.record(&Probe::Level(1), "t");
        assert!(wire.is_typed());
        wire.record(&Probe::Unreachable("down".into()), "t");
        assert!(wire.is_typed(), "a dropped connection says nothing");
        wire.record(&Probe::Absent, "t");
        assert!(!wire.is_typed());
        wire.record(&Probe::Level(0), "t");
        assert!(!wire.is_typed());
    }

    /// Sync's state fields leave in the bucket the workspace reads, for a row and for a
    /// patch, whatever the capability says; a row without them is left as it is.
    #[test]
    fn a_row_and_a_patch_carry_the_plugin_keys_in_the_workspaces_bucket() {
        for wire in [TypedWire::default(), TypedWire::with_level(1)] {
            let row = json!({
                "id": "c", "node_type": "collection", "content": "x",
                "properties": { "collection": { "owner_person_id": "p-1" } }
            });
            let out = wire.conform_row(&row);
            assert_eq!(
                out["node_type"],
                if wire.is_typed() {
                    "sync-collection"
                } else {
                    "collection"
                }
            );
            assert_eq!(
                out["properties"],
                json!({ "sync-collection": { "owner_person_id": "p-1" } })
            );
            assert!(row["properties"]["collection"]["owner_person_id"] == "p-1");
            let patch = json!({
                "node_type": "person",
                "properties": { "person": { "auth_status": "bound" } }
            });
            assert_eq!(
                wire.conform_patch(&patch)["properties"],
                json!({ "sync-person": { "auth_status": "bound" } })
            );
            let plain = json!({ "node_type": "text", "properties": { "text": {} } });
            assert!(matches!(wire.conform_row(&plain), Cow::Borrowed(_)));
        }
        // A patch that is not to rename a subtype down still converts its properties.
        let closed = TypedWire::default();
        let patch = json!({
            "node_type": "sync-collection",
            "properties": { "collection": { "owner_person_id": "p-1" } }
        });
        let out = closed.conform_patch(&patch);
        assert!(out.get("node_type").is_none());
        assert_eq!(
            out["properties"]["sync-collection"]["owner_person_id"],
            "p-1"
        );
    }

    // ---- the two wire shapes, by level (sync #1017, stage 1) ------------------------

    /// What a device builds for a private collection: the owner as a state field.
    fn device_private_collection() -> Value {
        json!({
            "id": "c1", "node_type": "collection", "content": "Mine",
            "properties": { "collection": { "description": "d", "owner_person_id": "p-1" } }
        })
    }

    /// The row as the shared row builder leaves it (the legacy shape, then adapted by level).
    fn built_private_collection() -> Value {
        json!({
            "id": "c1", "node_type": "sync-collection", "content": "Mine",
            "properties": {
                "collection": { "description": "d" },
                "sync-collection": { "owner_person_id": "p-1" }
            }
        })
    }

    #[test]
    fn the_shape_follows_the_level_and_a_fresh_handle_speaks_the_legacy_one() {
        assert_eq!(TypedWire::default().shape(), WireShape::Legacy);
        for level in [i64::MIN, -1, 0, 1, 2] {
            assert_eq!(
                TypedWire::with_level(level).shape(),
                WireShape::Legacy,
                "{level}"
            );
        }
        for level in [3, 4, i64::MAX] {
            assert_eq!(
                TypedWire::with_level(level).shape(),
                WireShape::Plugin,
                "{level}"
            );
        }
        assert_eq!(
            PLUGIN_LEVEL, 3,
            "level 2 is the cloud that reads the prefixed owner"
        );
    }

    /// The leak this change must never open: a workspace that reads the legacy shape takes
    /// a collection with no legacy owner for an open one, so a declared owner must never
    /// reach it, on any write path, at any level below the plugin level.
    #[test]
    fn no_legacy_level_ever_puts_a_plugin_owner_on_the_wire() {
        for level in [0, 1, 2] {
            let wire = TypedWire::with_level(level);
            for ty in [
                "collection",
                "sync-collection",
                "person",
                "sync-person",
                "text",
            ] {
                let row = json!({
                    "id": "n", "node_type": ty, "content": "x",
                    "properties": {
                        "collection": { "owner_person_id": "p-1" },
                        "person": { "auth_status": "bound" },
                    }
                });
                let sent = wire.conform_row(&row).to_string();
                assert!(
                    !crate::node_kinds::state_in_core_bucket(&sent),
                    "{level} {ty}: {sent}"
                );
                let patch = wire.conform_patch(&row).to_string();
                assert!(
                    !crate::node_kinds::state_in_core_bucket(&patch),
                    "{level} {ty}: {patch}"
                );
            }
            let device = device_private_collection();
            let out = wire.conform_row(&device);
            assert_eq!(
                out["node_type"],
                if level == 1 || level == 2 {
                    "sync-collection"
                } else {
                    "collection"
                }
            );
            assert_eq!(
                out["properties"]["sync-collection"]["owner_person_id"],
                "p-1"
            );
        }
    }

    #[test]
    fn a_plugin_level_collection_is_a_collection_with_the_owner_as_a_plugin_key() {
        let wire = TypedWire::with_level(PLUGIN_LEVEL);
        for row in [device_private_collection(), built_private_collection()] {
            let out = wire.conform_row(&row).into_owned();
            assert_eq!(out["node_type"], "collection");
            assert_eq!(
                out["properties"],
                json!({ "collection": { "description": "d", "owner_person_id": "p-1" } })
            );
            let sent = out.to_string();
            assert!(
                !sent.contains("sync-collection") && !sent.contains("sync-person"),
                "{sent}"
            );
        }
        let patch = json!({ "node_type": "sync-collection", "content": "T2" });
        assert_eq!(wire.conform_patch(&patch)["node_type"], "collection");
        // A row that names nothing of Sync's is untouched.
        let plain = json!({ "id": "t", "node_type": "text", "content": "x", "properties": {} });
        assert!(matches!(wire.conform_row(&plain), Cow::Borrowed(_)));
        let device = json!({ "id": "c", "node_type": "collection", "content": "x",
            "properties": { "collection": { "description": "d" } } });
        assert!(matches!(wire.conform_row(&device), Cow::Borrowed(_)));
    }

    #[test]
    fn a_plugin_level_person_is_a_person_and_no_bucket_of_the_subtypes_is_sent() {
        let wire = TypedWire::with_level(PLUGIN_LEVEL);
        let built = json!({
            "node_type": "sync-person", "content": "Ann",
            "properties": { "sync-person": { "auth_status": "bound" } }
        });
        let out = wire.conform_row(&built).into_owned();
        assert_eq!(out["node_type"], "person");
        assert_eq!(
            out["properties"],
            json!({ "person": { "auth_status": "bound" } })
        );
        // The marks a move leaves on a node that once held a subtype bucket are not sent:
        // a workspace that reads this shape refuses a write that carries the bucket.
        for mark in [Value::Null, Value::Bool(false)] {
            let retired = json!({
                "node_type": "collection", "content": "x",
                "properties": { "collection": {}, "sync-collection": mark }
            });
            let out = wire.conform_row(&retired).to_string();
            assert!(!out.contains("sync-collection"), "{out}");
        }
        // A bucket still holding its field becomes the key and the bucket goes.
        let live = json!({
            "node_type": "collection", "content": "x",
            "properties": { "sync-collection": { "owner_person_id": "p-9" } }
        });
        let out = wire.conform_row(&live).into_owned();
        assert_eq!(
            out["properties"],
            json!({ "collection": { "owner_person_id": "p-9" } })
        );
    }

    /// The level can only be read from the workspace: a fresh handle, an absent function
    /// and a probe that cannot be answered all speak the legacy shape and never send the
    /// owner key; an unreachable cloud after an answer of 2 keeps that answer.
    #[test]
    fn a_level_that_cannot_be_read_fails_closed_to_the_legacy_shape() {
        let wire = TypedWire::default();
        wire.record(&Probe::Unreachable("timeout".into()), "t");
        assert_eq!(wire.shape(), WireShape::Legacy);
        let sent = wire.conform_row(&device_private_collection()).to_string();
        assert!(!crate::node_kinds::state_in_core_bucket(&sent), "{sent}");

        wire.record(&Probe::Level(PLUGIN_LEVEL), "t");
        assert_eq!(wire.shape(), WireShape::Plugin);
        wire.record(&Probe::Unreachable("5xx".into()), "t");
        assert_eq!(
            wire.shape(),
            WireShape::Plugin,
            "a dropped connection says nothing"
        );

        wire.record(&Probe::Absent, "t");
        assert_eq!(wire.shape(), WireShape::Legacy);
        wire.record(&Probe::Level(PLUGIN_LEVEL), "t");
        wire.record(&Probe::Level(1), "t");
        assert_eq!(
            wire.shape(),
            WireShape::Legacy,
            "a workspace taken back reads the old shape"
        );
        assert_eq!(classify(200, "3"), Probe::Level(3));
        assert_eq!(classify(200, "[3]"), Probe::Level(3));
        assert!(matches!(classify(200, "two"), Probe::Unreachable(_)));
    }

    #[test]
    fn a_member_edge_carries_its_tier_at_the_sync_path_only_from_the_plugin_level() {
        let edge = json!({
            "id": "e", "in_node": "c", "out_node": "n", "relationship_type": "member_of",
            "properties": { "permission": "readOnly", "sync": { "permission": "readOnly" } }
        });
        for level in [0, 1] {
            assert!(
                matches!(
                    TypedWire::with_level(level).conform_edge(&edge),
                    Cow::Borrowed(_)
                ),
                "level {level} leaves the edge as it is"
            );
        }
        let plugin = TypedWire::with_level(PLUGIN_LEVEL);
        assert_eq!(
            plugin.conform_edge(&edge)["properties"],
            json!({ "sync": { "permission": "readOnly" } })
        );
        // An edge pulled before the workspace moved on may hold the top-level tier alone:
        // it moves to the Sync path, never to a wider one.
        let only_top = json!({
            "relationship_type": "member_of", "properties": { "permission": "readOnly" }
        });
        assert_eq!(
            plugin.conform_edge(&only_top)["properties"],
            json!({ "sync": { "permission": "readOnly" } })
        );
        // The Sync path wins when both exist and disagree.
        let both = json!({
            "relationship_type": "member_of",
            "properties": { "permission": "admin", "sync": { "permission": "modify" } }
        });
        assert_eq!(
            plugin.conform_edge(&both)["properties"],
            json!({ "sync": { "permission": "modify" } })
        );
        // Other edges and edges with no tier are untouched.
        let child = json!({ "relationship_type": "has_child", "properties": { "order": 1.0 } });
        assert!(matches!(plugin.conform_edge(&child), Cow::Borrowed(_)));
        let bare = json!({ "relationship_type": "member_of" });
        assert!(matches!(plugin.conform_edge(&bare), Cow::Borrowed(_)));
    }

    #[test]
    fn an_answer_is_stale_until_one_is_given_and_after_the_time_it_is_trusted() {
        let wire = TypedWire::default();
        assert!(wire.answer_is_stale(), "no answer yet");
        wire.record(&Probe::Level(PLUGIN_LEVEL), "t");
        assert!(!wire.answer_is_stale());
        wire.backdate_answer(ANSWER_TTL);
        assert!(wire.answer_is_stale());
        // A probe that could not be answered does not make the old answer fresh.
        wire.record(&Probe::Unreachable("down".into()), "t");
        assert!(wire.answer_is_stale());
        assert_eq!(wire.level(), PLUGIN_LEVEL, "and does not change it either");
        // An answer that the function is absent is an answer.
        wire.record(&Probe::Absent, "t");
        assert!(!wire.answer_is_stale());
        wire.backdate_answer(ANSWER_TTL);
        wire.record(&Probe::Level(1), "t");
        assert!(!wire.answer_is_stale());
        assert!(!TypedWire::with_level(PLUGIN_LEVEL).answer_is_stale());
    }

    #[test]
    fn a_probe_for_a_refused_write_is_claimed_once_per_gap() {
        let wire = TypedWire::with_level(1);
        assert!(wire.claim_reprobe());
        assert!(
            !wire.claim_reprobe(),
            "a second refusal inside the gap does not probe"
        );
        // The gap is shared by every clone of the handle: one per session, not per writer.
        let other = wire.clone();
        assert!(!other.claim_reprobe());
        // The gap is short against the time after which a repeated refusal drops a node.
        assert!(REPROBE_GAP < crate::conflict_handling::RLS_REPEAT_MIN_GAP);
    }

    /// A caller that has settled the shape gets that shape whatever the handle says now.
    #[test]
    fn a_row_a_patch_and_an_edge_follow_the_shape_the_caller_settled_on() {
        let wire = TypedWire::with_level(PLUGIN_LEVEL);
        let device = device_private_collection();
        let legacy = wire.conform_row_as(WireShape::Legacy, &device).into_owned();
        assert_eq!(legacy["node_type"], "sync-collection");
        assert_eq!(
            legacy["properties"]["sync-collection"]["owner_person_id"],
            "p-1"
        );
        assert!(!crate::node_kinds::state_in_core_bucket(
            &legacy.to_string()
        ));
        let patch = wire
            .conform_patch_as(WireShape::Legacy, &device)
            .into_owned();
        assert!(!crate::node_kinds::state_in_core_bucket(&patch.to_string()));
        let edge = json!({ "relationship_type": "member_of",
            "properties": { "permission": "modify", "sync": { "permission": "modify" } } });
        assert!(matches!(
            wire.conform_edge_as(WireShape::Legacy, &edge),
            Cow::Borrowed(_)
        ));
        assert!(matches!(
            wire.conform_edge_as(WireShape::Plugin, &edge),
            Cow::Owned(_)
        ));
        assert_eq!(
            wire.wire_type_as(WireShape::Legacy, "collection"),
            "sync-collection"
        );
        assert_eq!(
            wire.wire_type_as(WireShape::Plugin, "collection"),
            "collection"
        );
    }
}

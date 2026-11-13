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
//! node row passes it through [`TypedWire::conform_row`], which also writes Sync's `plugin:` keys in the bucket
//! the workspace reads them from ([`crate::node_kinds::properties_to_wire`]).

use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tracing::{debug, info};

use crate::node_kinds::{COLLECTION, PERSON, WIRE_SYNC_COLLECTION, WIRE_SYNC_PERSON};

/// The lowest `typed_wire_level()` at which the cloud accepts the type family.
pub const REQUIRED_LEVEL: i64 = 1;

const PROBE_TIMEOUT: Duration = Duration::from_secs(15);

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

#[derive(Debug, Default)]
struct Inner {
    level: AtomicI64,
    notice_given: AtomicBool,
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
    }

    /// Does the cloud accept the `sync-*` names?
    pub fn is_typed(&self) -> bool {
        self.level() >= REQUIRED_LEVEL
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
        match local {
            PERSON | WIRE_SYNC_PERSON => PERSON,
            COLLECTION | WIRE_SYNC_COLLECTION if self.is_typed() => WIRE_SYNC_COLLECTION,
            WIRE_SYNC_COLLECTION => COLLECTION,
            other => other,
        }
    }

    /// A PATCH body for an existing cloud row. Like [`Self::conform_row`], except that a
    /// collection is never renamed down (a device names it `collection`, the chat
    /// collection `sync-collection`): while the workspace is not known to accept the
    /// type family the `node_type` is left out, so a content edit cannot downgrade a
    /// row the cloud already holds under the subtype name (it may be a private
    /// collection, or another device may have typed it).
    pub fn conform_patch<'a>(&self, patch: &'a Value) -> Cow<'a, Value> {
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
            return Cow::Owned(self.conform_row(&owned).into_owned());
        }
        self.conform_row(patch)
    }

    /// `row` as the workspace reads it: its `node_type` set to the wire name, and its
    /// properties carrying Sync's per-node state in the workspace's bucket
    /// ([`crate::node_kinds::properties_to_wire`]). Borrowed when nothing changes.
    pub fn conform_row<'a>(&self, row: &'a Value) -> Cow<'a, Value> {
        let local = row.get("node_type").and_then(Value::as_str);
        let wire = local.map(|l| self.wire_type(l));
        let type_changes = local.zip(wire).is_some_and(|(l, w)| l != w);
        let properties = row
            .get("properties")
            .map(crate::node_kinds::properties_to_wire);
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

    /// Sync's `plugin:` keys leave in the bucket the workspace reads, for a row and for a
    /// patch, whatever the capability says; a row without them is left as it is.
    #[test]
    fn a_row_and_a_patch_carry_the_plugin_keys_in_the_workspaces_bucket() {
        for wire in [TypedWire::default(), TypedWire::with_level(1)] {
            let row = json!({
                "id": "c", "node_type": "collection", "content": "x",
                "properties": { "collection": { "plugin:owner_person_id": "p-1" } }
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
            assert!(row["properties"]["collection"]["plugin:owner_person_id"] == "p-1");
            let patch = json!({
                "node_type": "person",
                "properties": { "person": { "plugin:auth_status": "bound" } }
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
            "properties": { "collection": { "plugin:owner_person_id": "p-1" } }
        });
        let out = closed.conform_patch(&patch);
        assert!(out.get("node_type").is_none());
        assert_eq!(
            out["properties"]["sync-collection"]["owner_person_id"],
            "p-1"
        );
    }
}

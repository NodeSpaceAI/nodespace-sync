//! Phoenix-channels wire protocol for Supabase Realtime.
//!
//! Pure (no I/O) message construction + decoding. The connection runner in
//! [`super`] drives these over a websocket. Keeping the protocol pure
//! makes the encode/decode logic unit-testable without a live socket.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// Phoenix protocol version carried in the websocket URL.
pub const PHX_VSN: &str = "1.0.0";
/// Topic of the heartbeat pseudo-channel.
pub const PHX_HEARTBEAT_TOPIC: &str = "phoenix";

/// A Phoenix channel message (both directions). `ref` is renamed because it is
/// a Rust keyword.
///
/// `join_ref` names the channel instance a message belongs to: the ref of the
/// `phx_join` that opened it. The client sends it on every message to a channel, as
/// the Supabase and Phoenix JavaScript clients do, so the server keeps it for the
/// channel and stamps it as the `ref` of the `phx_close` / `phx_error` that later
/// ends that instance. That is what lets the client tell the close of a channel it
/// already left from the close of the one it has just joined on the same topic.
/// Without it the server keeps no join ref and every close arrives with a null `ref`.
/// The server does not send `join_ref` back in this protocol version.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PhxMessage {
    pub topic: String,
    pub event: String,
    pub payload: Value,
    #[serde(rename = "ref")]
    pub msg_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub join_ref: Option<String>,
}

impl PhxMessage {
    pub fn encode(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    pub fn decode(text: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(text)
    }
}

/// Build the Realtime websocket URL from a Supabase project URL + anon key.
/// `https://x.supabase.co` → `wss://x.supabase.co/realtime/v1/websocket?...`.
pub fn build_ws_url(supabase_url: &str, anon_key: &str) -> String {
    let base = supabase_url
        .trim_end_matches('/')
        .replacen("https://", "wss://", 1)
        .replacen("http://", "ws://", 1);
    format!("{base}/realtime/v1/websocket?apikey={anon_key}&vsn={PHX_VSN}")
}

/// Channel topic for a schema-qualified table: `realtime:{schema}:{table}`.
pub fn channel_topic(schema: &str, table: &str) -> String {
    format!("realtime:{schema}:{table}")
}

/// `phx_join` for a table channel: carries the user JWT as `access_token` and a
/// `postgres_changes` subscription for all events on `schema.table`. RLS is then
/// evaluated per-subscriber at broadcast time against that JWT (ADR-036).
pub fn join_message(schema: &str, table: &str, jwt: &str, msg_ref: &str) -> PhxMessage {
    PhxMessage {
        topic: channel_topic(schema, table),
        event: "phx_join".to_string(),
        payload: json!({
            "config": {
                "broadcast": { "self": false },
                "presence": { "key": "" },
                "postgres_changes": [{ "event": "*", "schema": schema, "table": table }]
            },
            "access_token": jwt
        }),
        msg_ref: Some(msg_ref.to_string()),
        // The join opens the instance its own ref names.
        join_ref: Some(msg_ref.to_string()),
    }
}

/// `phx_leave` for the channel instance `join_ref` on `topic`.
pub fn leave_message(topic: &str, msg_ref: &str, join_ref: Option<&str>) -> PhxMessage {
    PhxMessage {
        topic: topic.to_string(),
        event: "phx_leave".to_string(),
        payload: json!({}),
        msg_ref: Some(msg_ref.to_string()),
        join_ref: join_ref.map(str::to_string),
    }
}

/// `access_token` for the joined channel instance `join_ref` on `topic`: hands the
/// channel a refreshed token without leaving it. Supabase Realtime verifies the token,
/// re-binds the channel's `postgres_changes` subscription to its claims and keeps the
/// channel open, answering nothing; a token it refuses ends the channel (a `system`
/// error, then `phx_close`), which the client handles like any channel the server ends.
pub fn access_token_message(topic: &str, jwt: &str, msg_ref: &str, join_ref: &str) -> PhxMessage {
    PhxMessage {
        topic: topic.to_string(),
        event: "access_token".to_string(),
        payload: json!({ "access_token": jwt }),
        msg_ref: Some(msg_ref.to_string()),
        join_ref: Some(join_ref.to_string()),
    }
}

/// Heartbeat message (topic `phoenix`, event `heartbeat`). Supabase closes an
/// idle socket after ~30s, so this is sent on a 25s cadence.
pub fn heartbeat_message(msg_ref: &str) -> PhxMessage {
    PhxMessage {
        topic: PHX_HEARTBEAT_TOPIC.to_string(),
        event: "heartbeat".to_string(),
        payload: json!({}),
        msg_ref: Some(msg_ref.to_string()),
        join_ref: None,
    }
}

/// Kind of row change in a `postgres_changes` event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeKind {
    Insert,
    Update,
    Delete,
}

impl ChangeKind {
    fn parse(s: &str) -> Option<Self> {
        match s {
            "INSERT" => Some(Self::Insert),
            "UPDATE" => Some(Self::Update),
            "DELETE" => Some(Self::Delete),
            _ => None,
        }
    }
}

/// A decoded `postgres_changes` row change. Transport-level shape — mapping to
/// the pull pipeline's `RemoteChange` (node vs relationship) is the apply leg's
/// job (T5).
#[derive(Debug, Clone)]
pub struct PostgresChange {
    pub schema: String,
    pub table: String,
    pub kind: ChangeKind,
    /// New row image (INSERT / UPDATE). `null` for DELETE.
    pub record: Value,
    /// Old row image (UPDATE / DELETE under REPLICA IDENTITY FULL). `null` for
    /// INSERT.
    pub old_record: Value,
    /// Server commit timestamp, if present.
    pub commit_timestamp: Option<String>,
    /// What the server reports it could not deliver with this change; empty when the
    /// change arrived whole. For a row over its `max_record_bytes` (1 MiB by default)
    /// Realtime sends `Error 413: Payload Too Large` and leaves out of `record` and
    /// `old_record` every column whose value is longer than 64 bytes, so a long note
    /// arrives without its `content`.
    pub errors: Vec<String>,
}

/// Status of a `phx_reply`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyStatus {
    Ok,
    Error,
}

/// An inbound message classified into the unit the client loop reacts to.
#[derive(Debug, Clone)]
pub enum Inbound {
    /// `phx_reply` to one of our refs (join / leave / heartbeat).
    Reply {
        msg_ref: Option<String>,
        status: ReplyStatus,
        response: Value,
    },
    /// A row change to apply.
    Change(PostgresChange),
    /// `system` event, e.g. `{"message":"Subscribed to PostgreSQL","status":"ok"}`.
    System(Value),
    /// The server closed (`phx_close`) or errored (`phx_error`) a channel after
    /// the join. `join_ref` is the join ref of the channel instance that ended (the
    /// message's `ref`), `None` when the server sent none.
    ChannelEnded {
        topic: String,
        event: String,
        join_ref: Option<String>,
    },
    /// Anything we don't act on (presence, unknown event).
    Other { event: String },
}

/// Classify a raw Phoenix message into an [`Inbound`].
pub fn classify(msg: &PhxMessage) -> Inbound {
    match msg.event.as_str() {
        "phx_reply" => {
            let status = match msg.payload.get("status").and_then(Value::as_str) {
                Some("ok") => ReplyStatus::Ok,
                _ => ReplyStatus::Error,
            };
            let response = msg.payload.get("response").cloned().unwrap_or(Value::Null);
            Inbound::Reply {
                msg_ref: msg.msg_ref.clone(),
                status,
                response,
            }
        }
        "postgres_changes" => match decode_change(&msg.payload) {
            Some(change) => Inbound::Change(change),
            None => Inbound::Other {
                event: msg.event.clone(),
            },
        },
        "system" => Inbound::System(msg.payload.clone()),
        "phx_close" | "phx_error" => Inbound::ChannelEnded {
            topic: msg.topic.clone(),
            event: msg.event.clone(),
            join_ref: msg.msg_ref.clone(),
        },
        other => Inbound::Other {
            event: other.to_string(),
        },
    }
}

/// Decode the `data` block of a `postgres_changes` payload. Returns `None` if
/// the shape is unrecognized (logged + ignored by the caller).
///
/// `schema`/`table` fall back to empty strings when absent (fine for transport).
/// T5: the apply leg should reject empty-schema/table changes rather than route
/// them, since it dispatches on `table` to the node/relationship path.
pub fn decode_change(payload: &Value) -> Option<PostgresChange> {
    let data = payload.get("data")?;
    let kind = ChangeKind::parse(data.get("type")?.as_str()?)?;
    Some(PostgresChange {
        schema: data
            .get("schema")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        table: data
            .get("table")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        kind,
        record: data.get("record").cloned().unwrap_or(Value::Null),
        old_record: data.get("old_record").cloned().unwrap_or(Value::Null),
        commit_timestamp: data
            .get("commit_timestamp")
            .and_then(Value::as_str)
            .map(str::to_string),
        errors: decode_errors(data.get("errors")),
    })
}

/// The `errors` of a change. Realtime sends `null` when there are none and a list of
/// strings otherwise; any other value counts as an error, so an unexpected shape is
/// never read as a whole row.
fn decode_errors(errors: Option<&Value>) -> Vec<String> {
    match errors {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|e| e.as_str().map_or_else(|| e.to_string(), str::to_string))
            .collect(),
        Some(other) => vec![other.to_string()],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ws_url_swaps_scheme_and_appends_params() {
        let url = build_ws_url("https://abc.supabase.co", "anon123");
        assert_eq!(
            url,
            "wss://abc.supabase.co/realtime/v1/websocket?apikey=anon123&vsn=1.0.0"
        );
        // trailing slash trimmed, http → ws
        assert!(build_ws_url("http://localhost:54321/", "k")
            .starts_with("ws://localhost:54321/realtime"));
    }

    #[test]
    fn topic_is_schema_qualified() {
        assert_eq!(
            channel_topic("tenant_demo", "nodes"),
            "realtime:tenant_demo:nodes"
        );
    }

    #[test]
    fn join_carries_jwt_and_postgres_changes_subscription() {
        let m = join_message("tenant_demo", "nodes", "jwt.abc", "7");
        assert_eq!(m.event, "phx_join");
        assert_eq!(m.topic, "realtime:tenant_demo:nodes");
        assert_eq!(m.msg_ref.as_deref(), Some("7"));
        assert_eq!(m.payload["access_token"], "jwt.abc");
        let sub = &m.payload["config"]["postgres_changes"][0];
        assert_eq!(sub["event"], "*");
        assert_eq!(sub["schema"], "tenant_demo");
        assert_eq!(sub["table"], "nodes");
    }

    #[test]
    fn heartbeat_and_leave_shapes() {
        let h = heartbeat_message("3");
        assert_eq!(h.topic, "phoenix");
        assert_eq!(h.event, "heartbeat");
        let l = leave_message("realtime:tenant_demo:nodes", "4", Some("1"));
        assert_eq!(l.event, "phx_leave");
        assert_eq!(l.topic, "realtime:tenant_demo:nodes");
        assert_eq!(l.join_ref.as_deref(), Some("1"));
        // A heartbeat belongs to no channel, so it carries no join ref on the wire.
        assert!(!h.encode().unwrap().contains("join_ref"));
    }

    /// A join names itself as the channel instance, and a token refresh names the
    /// instance it is for, so the server applies it to that channel and not to a
    /// later one on the same topic.
    #[test]
    fn join_and_access_token_carry_the_join_ref() {
        let j = join_message("s", "t", "jwt.old", "7");
        let wire: Value = serde_json::from_str(&j.encode().unwrap()).unwrap();
        assert_eq!(wire["join_ref"], "7");
        assert_eq!(wire["ref"], "7");

        let a = access_token_message("realtime:s:t", "jwt.new", "9", "7");
        let wire: Value = serde_json::from_str(&a.encode().unwrap()).unwrap();
        assert_eq!(wire["event"], "access_token");
        assert_eq!(wire["topic"], "realtime:s:t");
        assert_eq!(wire["payload"]["access_token"], "jwt.new");
        assert_eq!(wire["ref"], "9");
        assert_eq!(wire["join_ref"], "7");
    }

    #[test]
    fn round_trips_through_encode_decode() {
        let m = join_message("s", "t", "j", "1");
        let wire = m.encode().unwrap();
        // `ref` is the on-wire key, not `msg_ref`.
        assert!(wire.contains("\"ref\":\"1\""));
        let back = PhxMessage::decode(&wire).unwrap();
        assert_eq!(back.event, "phx_join");
        assert_eq!(back.msg_ref.as_deref(), Some("1"));
    }

    #[test]
    fn classify_join_ok_reply() {
        let raw = r#"{"topic":"realtime:s:t","event":"phx_reply","ref":"1","payload":{"status":"ok","response":{}}}"#;
        let msg = PhxMessage::decode(raw).unwrap();
        match classify(&msg) {
            Inbound::Reply {
                msg_ref, status, ..
            } => {
                assert_eq!(msg_ref.as_deref(), Some("1"));
                assert_eq!(status, ReplyStatus::Ok);
            }
            other => panic!("expected Reply, got {other:?}"),
        }
    }

    #[test]
    fn classify_error_reply() {
        let raw = r#"{"topic":"realtime:s:t","event":"phx_reply","ref":"2","payload":{"status":"error","response":{"reason":"nope"}}}"#;
        let msg = PhxMessage::decode(raw).unwrap();
        assert!(matches!(
            classify(&msg),
            Inbound::Reply {
                status: ReplyStatus::Error,
                ..
            }
        ));
    }

    #[test]
    fn decode_insert_change() {
        let raw = r#"{
            "topic":"realtime:tenant_demo:nodes","event":"postgres_changes","ref":null,
            "payload":{"ids":[1],"data":{
                "schema":"tenant_demo","table":"nodes","type":"INSERT",
                "record":{"id":"abc","content":"hi"},"old_record":null,
                "commit_timestamp":"2026-06-03T00:00:00Z"}}}"#;
        let msg = PhxMessage::decode(raw).unwrap();
        match classify(&msg) {
            Inbound::Change(c) => {
                assert_eq!(c.kind, ChangeKind::Insert);
                assert_eq!(c.schema, "tenant_demo");
                assert_eq!(c.table, "nodes");
                assert_eq!(c.record["content"], "hi");
                assert!(c.old_record.is_null());
                assert_eq!(c.commit_timestamp.as_deref(), Some("2026-06-03T00:00:00Z"));
            }
            other => panic!("expected Change, got {other:?}"),
        }
    }

    #[test]
    fn decode_update_and_delete_carry_old_record() {
        let upd = r#"{"topic":"t","event":"postgres_changes","ref":null,"payload":{"data":{
            "schema":"s","table":"nodes","type":"UPDATE",
            "record":{"id":"a","v":2},"old_record":{"id":"a","v":1}}}}"#;
        let msg = PhxMessage::decode(upd).unwrap();
        let Inbound::Change(c) = classify(&msg) else {
            panic!("expected change")
        };
        assert_eq!(c.kind, ChangeKind::Update);
        assert_eq!(c.old_record["v"], 1);
        assert_eq!(c.record["v"], 2);

        let del = r#"{"topic":"t","event":"postgres_changes","ref":null,"payload":{"data":{
            "schema":"s","table":"nodes","type":"DELETE",
            "record":null,"old_record":{"id":"a"}}}}"#;
        let msg = PhxMessage::decode(del).unwrap();
        let Inbound::Change(c) = classify(&msg) else {
            panic!("expected change")
        };
        assert_eq!(c.kind, ChangeKind::Delete);
        assert_eq!(c.old_record["id"], "a");
        assert!(c.record.is_null());
    }

    #[test]
    fn classify_system_and_unknown() {
        let sys = r#"{"topic":"realtime:s:t","event":"system","ref":null,"payload":{"status":"ok","message":"Subscribed to PostgreSQL"}}"#;
        assert!(matches!(
            classify(&PhxMessage::decode(sys).unwrap()),
            Inbound::System(_)
        ));
        let other = r#"{"topic":"realtime:s:t","event":"presence_state","ref":null,"payload":{}}"#;
        assert!(matches!(
            classify(&PhxMessage::decode(other).unwrap()),
            Inbound::Other { .. }
        ));
    }

    #[test]
    fn classify_channel_close_and_error() {
        for event in ["phx_close", "phx_error"] {
            let raw = format!(
                r#"{{"topic":"realtime:s:t","event":"{event}","ref":null,"payload":{{}}}}"#
            );
            assert!(matches!(
                classify(&PhxMessage::decode(&raw).unwrap()),
                Inbound::ChannelEnded { join_ref: None, .. }
            ));
        }
        // The server stamps the ended instance's join ref as the message's `ref`.
        let raw = r#"{"topic":"realtime:s:t","event":"phx_close","ref":"7","payload":{}}"#;
        match classify(&PhxMessage::decode(raw).unwrap()) {
            Inbound::ChannelEnded { join_ref, .. } => assert_eq!(join_ref.as_deref(), Some("7")),
            other => panic!("expected ChannelEnded, got {other:?}"),
        }
    }

    /// The `errors` Realtime attaches to a change it could not carry whole are kept;
    /// `null` (what it sends otherwise), an empty list and an absent field mean none.
    #[test]
    fn decode_change_keeps_the_errors_the_server_reports() {
        let raw = r#"{"topic":"realtime:s:nodes","event":"postgres_changes","ref":null,
            "payload":{"ids":[1],"data":{
                "schema":"s","table":"nodes","type":"UPDATE",
                "columns":[{"name":"id","type":"text"},{"name":"content","type":"text"}],
                "record":{"id":"a","version":2},"old_record":{"id":"a"},
                "commit_timestamp":"2026-10-24T10:05:00.000Z",
                "errors":["Error 413: Payload Too Large"]}}}"#;
        let Inbound::Change(c) = classify(&PhxMessage::decode(raw).unwrap()) else {
            panic!("expected change")
        };
        assert_eq!(c.errors, vec!["Error 413: Payload Too Large".to_string()]);

        let with = |errors: Value| {
            json!({"data":{"type":"INSERT","schema":"s","table":"nodes",
                "record":{"id":"a"},"errors":errors}})
        };
        assert!(decode_change(&with(Value::Null)).unwrap().errors.is_empty());
        assert!(decode_change(&with(json!([]))).unwrap().errors.is_empty());
        let absent =
            json!({"data":{"type":"INSERT","schema":"s","table":"nodes","record":{"id":"a"}}});
        assert!(decode_change(&absent).unwrap().errors.is_empty());
        assert_eq!(
            decode_change(&with(json!("unexpected"))).unwrap().errors,
            vec!["\"unexpected\"".to_string()]
        );
        assert_eq!(
            decode_change(&with(json!([413]))).unwrap().errors,
            vec!["413".to_string()]
        );
    }

    #[test]
    fn decode_change_rejects_unknown_type() {
        let bad = json!({"data":{"type":"TRUNCATE","schema":"s","table":"t"}});
        assert!(decode_change(&bad).is_none());
    }
}

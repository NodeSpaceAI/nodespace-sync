//! The Sync daemon's per-database state on the settings node (ADR-083 §2, §3, §8).
//!
//! Core keeps the `database-settings` singleton and knows nothing of Sync. This
//! build adds `sync-database-settings`, a subtype of `database-settings` that
//! declares `sync_enabled`, `auth_status`, `bound_tenant_schema` and
//! `bound_tenant_collection` with Sync's own validation. The singleton is
//! retyped to the subtype the first time Sync writes one of those fields, and
//! `required_extensions` then lists `sync`, so a daemon that does not declare
//! the extension refuses to open the database instead of misreading it.
//!
//! Reads work on either type: a database Sync has not written to yet is
//! unbound, with sync disabled and the `local` auth status.
//!
//! The registry keeps a mirror of the binding in its opaque extension keys,
//! because the one-database-per-tenant check must see a tenant before the
//! database that holds it is opened.

use std::collections::BTreeMap;
use std::sync::Arc;

use nodespace_core::behaviors::NodeBehavior;
use nodespace_core::models::{Node, NodeUpdate, ValidationError as NodeValidationError};
use nodespace_core::services::{NodeService, NodeServiceError};
use nodespace_daemon::DaemonExtensions;
use nodespace_sync::device_local::SETTINGS_NODE_ID;
use serde_json::{json, Map, Value};

/// The extension id this build declares: what `required_extensions` lists on a
/// database Sync has written to.
pub const SYNC_EXTENSION_ID: &str = "sync";

/// The subtype of `database-settings` that holds Sync's per-database state. It
/// is also the key of the subtype's property bucket.
pub const SYNC_SETTINGS_TYPE: &str = "sync-database-settings";

/// The core type the subtype extends.
const BASE_SETTINGS_TYPE: &str = "database-settings";

/// The auth status before sign-in, and after sign-out.
pub const AUTH_LOCAL: &str = "local";

/// The auth status while the database is bound to a signed-in identity.
pub const AUTH_CONNECTED: &str = "connected";

/// Registry extension key mirroring `bound_tenant_schema`.
const REGISTRY_SCHEMA_KEY: &str = "sync_bound_tenant_schema";

/// Registry extension key mirroring `bound_tenant_collection`.
const REGISTRY_COLLECTION_KEY: &str = "sync_bound_tenant_collection";

/// The bucket `properties` hold a field in: the subtype's own, or, for a write
/// that did not normalize flat properties, the top level.
fn bucket(properties: &Value) -> &Value {
    properties
        .get(SYNC_SETTINGS_TYPE)
        .filter(|b| b.is_object())
        .unwrap_or(properties)
}

/// Validation for `sync-database-settings`. Core validates the base type's
/// fields through the `extends` chain; this adds Sync's.
pub struct SyncDatabaseSettingsBehavior;

impl NodeBehavior for SyncDatabaseSettingsBehavior {
    fn type_name(&self) -> &'static str {
        SYNC_SETTINGS_TYPE
    }

    /// `auth_status` is `local` or `connected`, `sync_enabled` a boolean and the
    /// bound tenant fields strings. A null clears a field.
    fn validate(&self, node: &Node) -> Result<(), NodeValidationError> {
        let bucket = bucket(&node.properties);

        if let Some(status) = bucket.get("auth_status").filter(|v| !v.is_null()) {
            match status.as_str() {
                Some(AUTH_LOCAL | AUTH_CONNECTED) => {}
                _ => {
                    return Err(NodeValidationError::InvalidProperties(format!(
                        "Invalid auth_status {status}: must be one of {AUTH_LOCAL}, {AUTH_CONNECTED}"
                    )));
                }
            }
        }
        if let Some(enabled) = bucket.get("sync_enabled").filter(|v| !v.is_null()) {
            if !enabled.is_boolean() {
                return Err(NodeValidationError::InvalidProperties(
                    "sync_enabled must be a boolean".to_string(),
                ));
            }
        }
        for field in ["bound_tenant_schema", "bound_tenant_collection"] {
            if let Some(value) = bucket.get(field).filter(|v| !v.is_null()) {
                if !value.is_string() {
                    return Err(NodeValidationError::InvalidProperties(format!(
                        "{field} must be a string"
                    )));
                }
            }
        }
        Ok(())
    }

    fn supports_markdown(&self) -> bool {
        false
    }

    /// Settings carry no semantic content; they are not embedded for search.
    fn get_embeddable_content(&self, _node: &Node) -> Option<String> {
        None
    }

    /// Settings do not contribute to parent embeddings.
    fn get_parent_contribution(&self, _node: &Node) -> Option<String> {
        None
    }
}

/// What this build adds to the daemon: the `sync` extension id and the
/// behaviour of `sync-database-settings` (ADR-082 §5).
pub fn daemon_extensions() -> DaemonExtensions {
    DaemonExtensions::none()
        .supported_extension(SYNC_EXTENSION_ID)
        .behavior(Arc::new(SyncDatabaseSettingsBehavior))
}

fn failure(context: &str, error: impl std::fmt::Display) -> NodeServiceError {
    NodeServiceError::InitializationError(format!("{context}: {error}"))
}

/// The schema of `sync-database-settings`, as `create_schema` takes it.
fn schema_params() -> Value {
    let field = |name: &str, field_type: &str| {
        json!({ "name": name, "type": field_type, "protection": "user", "indexed": false })
    };
    json!({
        "name": SYNC_SETTINGS_TYPE,
        "extends": BASE_SETTINGS_TYPE,
        "fields": [
            field("sync_enabled", "boolean"),
            field("auth_status", "text"),
            field("bound_tenant_schema", "text"),
            field("bound_tenant_collection", "text"),
        ]
    })
}

/// Create the subtype's schema in this database if it is not there yet. A
/// behaviour alone does not make a type known: until the schema exists, a node
/// cannot be retyped to it.
async fn ensure_schema(ns: &Arc<NodeService>) -> Result<(), NodeServiceError> {
    if ns.get_node(SYNC_SETTINGS_TYPE).await?.is_some() {
        return Ok(());
    }
    match nodespace_core::schema::handle_create_schema(ns, schema_params()).await {
        Ok(_) => Ok(()),
        // A concurrent writer created it between the check and the create.
        Err(_) if ns.get_node(SYNC_SETTINGS_TYPE).await?.is_some() => Ok(()),
        Err(e) => Err(failure("create the sync-database-settings schema", e)),
    }
}

/// The `required_extensions` the settings node lists, with `sync` added.
fn required_extensions_with_sync(node: &Node) -> Vec<Value> {
    let mut ids: Vec<Value> = node
        .properties
        .get(BASE_SETTINGS_TYPE)
        .and_then(|b| b.get("required_extensions"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if !ids.iter().any(|v| v.as_str() == Some(SYNC_EXTENSION_ID)) {
        ids.push(json!(SYNC_EXTENSION_ID));
    }
    ids
}

/// Write `fields` on the settings singleton as `sync-database-settings`,
/// retyping it first when it is still a plain `database-settings` node. Fields
/// the write does not name keep their values. A database that is already
/// bound, or that another extension marked, keeps its `required_extensions`
/// entries and gains `sync`.
async fn write_fields(
    ns: &Arc<NodeService>,
    fields: Vec<(&str, Value)>,
) -> Result<(), NodeServiceError> {
    let node = ns.get_node(SETTINGS_NODE_ID).await?.ok_or_else(|| {
        failure(
            "cannot update sync settings",
            "the settings singleton was not found",
        )
    })?;
    let mut properties = Map::new();
    let update = if node.node_type == SYNC_SETTINGS_TYPE {
        NodeUpdate::new()
    } else {
        ensure_schema(ns).await?;
        properties.insert(
            "required_extensions".to_string(),
            Value::Array(required_extensions_with_sync(&node)),
        );
        properties.insert("sync_enabled".to_string(), json!(false));
        properties.insert("auth_status".to_string(), json!(AUTH_LOCAL));
        NodeUpdate::new().with_node_type(SYNC_SETTINGS_TYPE.to_string())
    };
    for (name, value) in fields {
        properties.insert(name.to_string(), value);
    }
    ns.update_node(
        &node.id,
        node.version,
        update.with_properties(Value::Object(properties)),
    )
    .await?;
    Ok(())
}

/// The value of `field` in the Sync bucket of the settings node, or `None` when
/// the node is not a `sync-database-settings` node or does not hold the field.
async fn read_field(ns: &NodeService, field: &str) -> Result<Option<Value>, NodeServiceError> {
    let Some(node) = ns.get_node(SETTINGS_NODE_ID).await? else {
        return Ok(None);
    };
    if node.node_type != SYNC_SETTINGS_TYPE {
        return Ok(None);
    }
    Ok(node
        .properties
        .get(SYNC_SETTINGS_TYPE)
        .and_then(|b| b.get(field))
        .filter(|v| !v.is_null())
        .cloned())
}

/// Read whether cloud sync is enabled for this database. `false` until Sync
/// writes it: an un-opted-in database never leaves the device.
pub async fn get_sync_enabled(ns: &NodeService) -> Result<bool, NodeServiceError> {
    Ok(read_field(ns, "sync_enabled")
        .await?
        .and_then(|v| v.as_bool())
        .unwrap_or(false))
}

/// Enable or disable cloud sync for this database.
pub async fn set_sync_enabled(
    ns: &Arc<NodeService>,
    enabled: bool,
) -> Result<(), NodeServiceError> {
    write_fields(ns, vec![("sync_enabled", json!(enabled))]).await
}

/// Read the auth status, `local` or `connected`. `local` until Sync writes it.
pub async fn get_auth_status(ns: &NodeService) -> Result<String, NodeServiceError> {
    Ok(read_field(ns, "auth_status")
        .await?
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_else(|| AUTH_LOCAL.to_string()))
}

/// Set the auth status. A value other than `local` or `connected` is refused by
/// the subtype's behaviour.
pub async fn set_auth_status(ns: &Arc<NodeService>, status: &str) -> Result<(), NodeServiceError> {
    write_fields(ns, vec![("auth_status", json!(status))]).await
}

/// Read the cloud tenant (schema and collection) this database is bound to.
/// `Some` only when both are present and non-empty; `None` for an unbound
/// database.
pub async fn get_bound_tenant(
    ns: &NodeService,
) -> Result<Option<(String, String)>, NodeServiceError> {
    let text = |value: Option<Value>| {
        value
            .and_then(|v| v.as_str().map(str::to_string))
            .filter(|s| !s.is_empty())
    };
    let schema = text(read_field(ns, "bound_tenant_schema").await?);
    let collection = text(read_field(ns, "bound_tenant_collection").await?);
    Ok(schema.zip(collection))
}

/// Bind this database to a cloud tenant. The sync fields the write does not name
/// are kept.
pub async fn set_bound_tenant(
    ns: &Arc<NodeService>,
    schema: &str,
    collection: &str,
) -> Result<(), NodeServiceError> {
    write_fields(
        ns,
        vec![
            ("bound_tenant_schema", json!(schema)),
            ("bound_tenant_collection", json!(collection)),
        ],
    )
    .await
}

/// The registry extension entries that mirror a binding, for
/// `DatabaseManager::set_extensions`. `None` for both removes the mirror.
pub fn registry_binding_entries(
    schema: Option<String>,
    collection: Option<String>,
) -> Vec<(String, Option<String>)> {
    vec![
        (REGISTRY_SCHEMA_KEY.to_string(), schema),
        (REGISTRY_COLLECTION_KEY.to_string(), collection),
    ]
}

/// The tenant schema the registry mirrors, from a database entry's extension keys.
pub fn registry_bound_schema(extensions: &BTreeMap<String, String>) -> Option<&str> {
    extensions.get(REGISTRY_SCHEMA_KEY).map(String::as_str)
}

/// The tenant collection the registry mirrors, from a database entry's extension keys.
pub fn registry_bound_collection(extensions: &BTreeMap<String, String>) -> Option<&str> {
    extensions.get(REGISTRY_COLLECTION_KEY).map(String::as_str)
}

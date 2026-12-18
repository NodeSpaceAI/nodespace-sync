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
        for field in ["bound_tenant_schema", "bound_tenant_collection", "db_stamp"] {
            if let Some(value) = bucket.get(field).filter(|v| !v.is_null()) {
                if !value.is_string() {
                    return Err(NodeValidationError::InvalidProperties(format!(
                        "{field} must be a string"
                    )));
                }
            }
        }
        if let Some(value) = bucket.get("db_generation").filter(|v| !v.is_null()) {
            if !value.is_u64() {
                return Err(NodeValidationError::InvalidProperties(
                    "db_generation must be a non-negative integer".to_string(),
                ));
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
/// behaviour of `sync-database-settings` (ADR-082 §5), and the Sync client id
/// as a reserved one: Sync's own writer is in-process and never presents it, so
/// any gRPC client that sends it as `x-ns-client-id` (a CLI, an agent, the app)
/// is refused instead of being treated as the Sync service. The writes made on this device
/// are by the person signed in to the database's workspace, who is also the current person ("me") of
/// that database (see [`crate::write_author`]), and
/// the comments that person may not change are locked (see [`crate::comment_editors`]).
pub fn daemon_extensions() -> DaemonExtensions {
    crate::sync_types::register(
        DaemonExtensions::none()
            .supported_extension(SYNC_EXTENSION_ID)
            .behavior(Arc::new(SyncDatabaseSettingsBehavior))
            .reserved_client_id(nodespace_sync::echo::SYNC_SERVICE_CLIENT_ID)
            .write_author(Arc::new(crate::write_author::SignedInPerson))
            .current_person(Arc::new(crate::write_author::SignedInPerson))
            .comment_editors(Arc::new(crate::comment_editors::SignedInEditors)),
    )
}

fn failure(context: &str, error: impl std::fmt::Display) -> NodeServiceError {
    NodeServiceError::InitializationError(format!("{context}: {error}"))
}

/// The schema of `sync-database-settings`, as `create_schema` takes it.
pub(crate) fn schema_params() -> Value {
    let field = |name: &str, field_type: &str| json!({ "name": name, "type": field_type, "protection": "user", "indexed": false });
    json!({
        "name": SYNC_SETTINGS_TYPE,
        "extends": BASE_SETTINGS_TYPE,
        "fields": [
            field("sync_enabled", "boolean"),
            field("auth_status", "text"),
            field("bound_tenant_schema", "text"),
            field("bound_tenant_collection", "text"),
            field("db_stamp", "text"),
            field("db_generation", "number"),
        ]
    })
}

/// Create the subtype's schema in this database if it is not there yet, and add the fields
/// an older build's copy of it lacks (a database bound before `db_stamp` and `db_generation`
/// were declared). A behaviour alone does not make a type known: until the schema exists, a
/// node cannot be retyped to it.
pub(crate) async fn ensure_schema(ns: &Arc<NodeService>) -> Result<(), NodeServiceError> {
    if ns.get_node(SYNC_SETTINGS_TYPE).await?.is_some() {
        return add_missing_fields(ns).await;
    }
    match nodespace_core::schema::handle_create_schema(ns, schema_params()).await {
        Ok(_) => Ok(()),
        // A concurrent writer created it between the check and the create.
        Err(_) if ns.get_node(SYNC_SETTINGS_TYPE).await?.is_some() => add_missing_fields(ns).await,
        Err(e) => Err(failure("create the sync-database-settings schema", e)),
    }
}

/// Add the fields of [`schema_params`] the existing schema does not declare.
async fn add_missing_fields(ns: &Arc<NodeService>) -> Result<(), NodeServiceError> {
    // Under the declaration lock: two sessions starting together would each find the field
    // missing and the second add would be refused as a name clash with the first.
    let _one_at_a_time = crate::sync_types::DECLARE_LOCK.lock().await;
    let Some(schema) = ns.get_schema_node(SYNC_SETTINGS_TYPE).await? else {
        return Ok(());
    };
    let missing: Vec<Value> = schema_params()["fields"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|f| {
            let name = f["name"].as_str().unwrap_or_default();
            !schema.fields.iter().any(|have| have.name == name)
        })
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    nodespace_core::schema::handle_update_schema(
        ns,
        json!({ "schema_id": SYNC_SETTINGS_TYPE, "add_fields": missing }),
    )
    .await
    .map(|_| ())
    .map_err(|e| {
        failure(
            "add the missing fields to the sync-database-settings schema",
            e,
        )
    })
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
async fn write_fields_once(
    ns: &Arc<NodeService>,
    fields: &[(&str, Value)],
) -> Result<(), NodeServiceError> {
    // The settings record is the daemon's: no person is its author.
    let ns = &crate::write_author::as_the_daemon(ns);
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
        // Declare Sync's person/collection fields first: a refusal (a name clash)
        // leaves the singleton as it was, so the database stays unbound.
        crate::sync_types::declare_state_fields(ns).await?;
        ensure_schema(ns).await?;
        crate::sync_types::ensure_erased_person_schema_or_warn(ns).await;
        properties.insert(
            "required_extensions".to_string(),
            Value::Array(required_extensions_with_sync(&node)),
        );
        properties.insert("sync_enabled".to_string(), json!(false));
        properties.insert("auth_status".to_string(), json!(AUTH_LOCAL));
        NodeUpdate::new().with_node_type(SYNC_SETTINGS_TYPE.to_string())
    };
    for (name, value) in fields {
        properties.insert((*name).to_string(), value.clone());
    }
    ns.update_node(
        &node.id,
        node.version,
        update.with_properties(Value::Object(properties)),
    )
    .await?;
    Ok(())
}

/// How many times a write re-reads the singleton after losing an optimistic
/// version check to a concurrent writer.
const WRITE_ATTEMPTS: usize = 4;

/// [`write_fields_once`], re-read and retried when a concurrent writer moved the
/// singleton's version between the read and the write. Several daemon paths write
/// it right after sign-in (auth status, consent, binding), and each write names
/// only its own fields, so re-applying it on the fresh node is safe.
async fn write_fields(
    ns: &Arc<NodeService>,
    fields: Vec<(&str, Value)>,
) -> Result<(), NodeServiceError> {
    let mut attempt = 1;
    loop {
        match write_fields_once(ns, &fields).await {
            Err(NodeServiceError::VersionConflict { .. }) if attempt < WRITE_ATTEMPTS => {
                attempt += 1;
            }
            result => return result,
        }
    }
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
/// The app reads the status from the settings node itself; the daemon only
/// writes it, so this reader serves the tests.
#[cfg(test)]
pub async fn get_auth_status(ns: &NodeService) -> Result<String, NodeServiceError> {
    Ok(read_field(ns, "auth_status")
        .await?
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_else(|| AUTH_LOCAL.to_string()))
}

/// Set the auth status. A value other than `local` or `connected` is refused by
/// the subtype's behaviour.
pub async fn set_auth_status(ns: &Arc<NodeService>, status: &str) -> Result<(), NodeServiceError> {
    let _serialised = AUTH_STATUS_LOCK.lock().await;
    write_fields(ns, vec![("auth_status", json!(status))]).await
}

/// Serialises every write of `auth_status` with the session's "connected" write, so the check
/// "is this session still live" and the write it guards cannot be separated by an unbind or a
/// sign-out. Whoever ends a session cancels its token FIRST and writes `local` second.
pub(crate) static AUTH_STATUS_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The session's `connected` write: made only while `cancel` (the session's token) is not
/// cancelled, checked under [`AUTH_STATUS_LOCK`]. Returns whether it wrote. A session that was
/// cancelled while it was starting (an unbind or a sign-out) never leaves `connected` behind
/// the `local` those write after cancelling it.
pub async fn set_connected_unless_cancelled(
    ns: &Arc<NodeService>,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<bool, NodeServiceError> {
    set_connected_after(ns, cancel, std::future::ready(())).await
}

/// [`set_connected_unless_cancelled`] after `before_lock` has run (a test holds the write
/// back with it to reproduce an unbind that lands first).
async fn set_connected_after(
    ns: &Arc<NodeService>,
    cancel: &tokio_util::sync::CancellationToken,
    before_lock: impl std::future::Future<Output = ()>,
) -> Result<bool, NodeServiceError> {
    before_lock.await;
    let _serialised = AUTH_STATUS_LOCK.lock().await;
    if cancel.is_cancelled() {
        return Ok(false);
    }
    write_fields(ns, vec![("auth_status", json!(AUTH_CONNECTED))]).await?;
    Ok(true)
}

/// Read the cloud tenant this database is bound to: the workspace schema and the
/// landing collection. `Some` whenever a schema is bound; the collection is empty
/// for a workspace bound without a landing collection (the sign-in bind creates
/// none). `None` for an unbound database.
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
    Ok(schema.map(|schema| (schema, collection.unwrap_or_default())))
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

/// The stamp this database carries for the sync state that tracks it (see
/// [`nodespace_sync::state::SyncStateData::db_stamp`]), or `None` when it holds none.
/// The field is written with the other Sync fields on the settings node, and the subtype's
/// schema declares it: core takes only the fields a type declares.
pub async fn get_db_stamp(ns: &NodeService) -> Result<Option<String>, NodeServiceError> {
    Ok(read_field(ns, "db_stamp")
        .await?
        .and_then(|v| v.as_str().map(str::to_string))
        .filter(|s| !s.is_empty()))
}

/// Write the stamp the sync state tracks this database by.
pub async fn set_db_stamp(ns: &Arc<NodeService>, stamp: &str) -> Result<(), NodeServiceError> {
    write_fields(ns, vec![("db_stamp", json!(stamp))]).await
}

/// The write generation this database carries (see
/// [`nodespace_sync::state::SyncStateData::db_generation`]), or `None` when it holds none.
pub async fn get_db_generation(ns: &NodeService) -> Result<Option<u64>, NodeServiceError> {
    Ok(read_field(ns, "db_generation")
        .await?
        .and_then(|v| v.as_u64()))
}

/// Write the write generation the sync state tracks this database by.
pub async fn set_db_generation(
    ns: &Arc<NodeService>,
    generation: u64,
) -> Result<(), NodeServiceError> {
    write_fields(ns, vec![("db_generation", json!(generation))]).await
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

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use nodespace_core::SqliteStore;
    use nodespace_daemon::{DatabaseManager, DatabaseRequiresExtensions, SharedContext};
    use std::path::{Path, PathBuf};

    /// The daemon's shared context with no model, no environment and no network:
    /// what `build_shared_services` yields when no model file exists, built by
    /// hand so a test reads neither the user's home nor the model path.
    pub(crate) fn hermetic_context(extensions: DaemonExtensions) -> SharedContext {
        let (_tx, model) = tokio::sync::watch::channel(None);
        SharedContext {
            pty_manager: Arc::new(nodespace_agent::pty::PtySessionManager::new()),
            model,
            has_model: false,
            scheduler: Arc::new(nodespace_core::services::EmbeddingScheduler::new()),
            subtree_gate_factory: Arc::new(std::sync::OnceLock::new()),
            local_agent: nodespace_daemon::SharedLocalAgent::new(),
            // No session runs here: a homes directory under the temp dir and no person home,
            // so nothing reads the user's home.
            acp_sessions: Arc::new(nodespace_daemon::services::acp_sessions::AcpSessions::new(
                std::env::temp_dir().join("nodespace-sync-test-acp-homes"),
                None,
            )),
            extensions,
            serving_ended: tokio_util::sync::CancellationToken::new(),
        }
    }

    pub(crate) async fn manager_in(dir: &Path, extensions: DaemonExtensions) -> DatabaseManager {
        DatabaseManager::load(dir.join("databases.toml"), hermetic_context(extensions))
            .await
            .unwrap()
    }

    /// A node service over a fresh database file, with this build's behaviours.
    async fn node_service(path: PathBuf) -> Arc<NodeService> {
        let mut store = Arc::new(SqliteStore::new(path).await.unwrap());
        Arc::new(
            NodeService::new_with_extensions(&mut store, daemon_extensions().data())
                .await
                .unwrap(),
        )
    }

    async fn settings(ns: &NodeService) -> Node {
        ns.get_node(SETTINGS_NODE_ID).await.unwrap().unwrap()
    }

    /// A closed database file whose settings node requires `ids`, marked through
    /// the core library the way an extension marks one.
    pub(crate) async fn database_requiring(dir: &Path, name: &str, ids: &[&str]) -> PathBuf {
        let path = dir.join(format!("{name}.sqlite"));
        {
            let mut store = Arc::new(SqliteStore::new(path.clone()).await.unwrap());
            let ns = NodeService::new(&mut store).await.unwrap();
            let node = ns.get_node(SETTINGS_NODE_ID).await.unwrap().unwrap();
            ns.update_node(
                &node.id,
                node.version,
                NodeUpdate::new().with_properties(json!({ "required_extensions": ids })),
            )
            .await
            .unwrap();
        }
        path
    }

    /// The ids a database open was refused for, or `None` when it opened.
    async fn refused_for(manager: &DatabaseManager, path: PathBuf) -> Option<Vec<String>> {
        let id = manager.register(path).await.unwrap().id;
        match manager.get_or_open(&id).await {
            Ok(_) => None,
            Err(err) => Some(
                DatabaseRequiresExtensions::find_in(&err)
                    .unwrap_or_else(|| panic!("a required-extensions refusal, got {err:#}"))
                    .unsupported
                    .clone(),
            ),
        }
    }

    /// The stamp is written on the settings node, read back, and renewed; a database that
    /// never held one reads as none. It does not disturb the other Sync fields.
    #[tokio::test]
    async fn the_database_stamp_round_trips_beside_the_other_fields() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path().join("db.sqlite")).await;
        assert_eq!(get_db_stamp(&ns).await.unwrap(), None);

        set_sync_enabled(&ns, true).await.unwrap();
        set_db_stamp(&ns, "stamp-1").await.unwrap();
        assert_eq!(get_db_stamp(&ns).await.unwrap().as_deref(), Some("stamp-1"));
        set_db_stamp(&ns, "stamp-2").await.unwrap();
        assert_eq!(get_db_stamp(&ns).await.unwrap().as_deref(), Some("stamp-2"));
        assert!(
            get_sync_enabled(&ns).await.unwrap(),
            "other fields are kept"
        );
    }

    #[test]
    fn the_extensions_this_build_declares_are_valid() {
        let extensions = daemon_extensions();
        assert_eq!(extensions.check(), Ok(()));
        assert_eq!(extensions.supported_extensions(), [SYNC_EXTENSION_ID]);
        assert!(extensions
            .data()
            .behavior_registry()
            .unwrap()
            .get(SYNC_SETTINGS_TYPE)
            .is_some());
    }

    /// A `CreateNode` request presenting `client_id` as its `x-ns-client-id`.
    fn create_as(
        client_id: &str,
    ) -> tonic::Request<nodespace_daemon::nodespace::CreateNodeRequest> {
        let mut request = tonic::Request::new(nodespace_daemon::nodespace::CreateNodeRequest {
            node_type: "text".into(),
            content: format!("written as {client_id}"),
            properties: "{}".into(),
            ..Default::default()
        });
        request
            .metadata_mut()
            .insert("x-ns-client-id", client_id.parse().unwrap());
        request
    }

    /// The daemon as `main` assembles it (this build's extensions, a database
    /// opened through the manager, the node API a request reaches): a local
    /// client presenting the Sync client id is refused with `PERMISSION_DENIED`
    /// and another id is served, while Sync's own in-process writer, which never
    /// goes through that routing, writes under the Sync id.
    #[tokio::test]
    async fn a_request_presenting_the_sync_client_id_is_refused() {
        use nodespace_daemon::nodespace::node_service_server::NodeService as _;

        let dir = tempfile::tempdir().unwrap();
        let manager = manager_in(dir.path(), daemon_extensions()).await;
        let path = database_requiring(dir.path(), "mine", &[]).await;
        let id = manager.register(path).await.unwrap().id;
        let database = manager.get_or_open(&id).await.unwrap();
        let grpc = &database.node_service_grpc;

        let refused = grpc
            .create_node(create_as(nodespace_sync::echo::SYNC_SERVICE_CLIENT_ID))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::PermissionDenied, "{refused:?}");
        grpc.create_node(create_as("window")).await.unwrap();

        nodespace_sync::echo::replicated_apply_service(&grpc.node_service())
            .create_node(Node::new("text".into(), "pulled".into(), json!({})))
            .await
            .expect("Sync's own in-process writer is unaffected");
    }

    #[test]
    fn the_sync_client_id_is_reserved() {
        assert_eq!(
            daemon_extensions().reserved_client_ids(),
            [nodespace_sync::echo::SYNC_SERVICE_CLIENT_ID]
        );
    }

    /// A database that lists `sync` opens in a daemon that declares it, and the
    /// same database is refused, for `sync` alone, by one that does not.
    #[tokio::test]
    async fn a_database_requiring_sync_opens_only_where_sync_is_declared() {
        let dir = tempfile::tempdir().unwrap();
        let marked = database_requiring(dir.path(), "marked", &[SYNC_EXTENSION_ID]).await;
        let mixed = database_requiring(dir.path(), "mixed", &[SYNC_EXTENSION_ID, "other"]).await;

        let sync_dir = tempfile::tempdir().unwrap();
        let with_sync = manager_in(sync_dir.path(), daemon_extensions()).await;
        assert_eq!(refused_for(&with_sync, marked.clone()).await, None);
        assert_eq!(
            refused_for(&with_sync, mixed).await,
            Some(vec!["other".to_string()]),
            "an id the daemon does not declare is still refused, alone"
        );

        let core_dir = tempfile::tempdir().unwrap();
        let without = manager_in(core_dir.path(), DaemonExtensions::none()).await;
        assert_eq!(
            refused_for(&without, marked).await,
            Some(vec![SYNC_EXTENSION_ID.to_string()])
        );
    }

    /// The daemon starts on a scratch home with no model and no network, opens a
    /// database through its manager, and the settings subtype round-trips: every
    /// field reads back, survives a close and reopen, and marks the database so a
    /// daemon without `sync` refuses it.
    #[tokio::test]
    async fn the_settings_subtype_round_trips_through_a_daemon_database() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scratch.sqlite");
        let manager = manager_in(dir.path(), daemon_extensions()).await;
        let id = manager
            .create("Scratch".into(), Some(path.clone()))
            .await
            .unwrap()
            .id;
        let ns = manager
            .get_or_open(&id)
            .await
            .unwrap()
            .node_service_grpc
            .node_service();

        // Unbound and untouched: the defaults, on the plain core type.
        assert!(!get_sync_enabled(&ns).await.unwrap());
        assert_eq!(get_auth_status(&ns).await.unwrap(), AUTH_LOCAL);
        assert_eq!(get_bound_tenant(&ns).await.unwrap(), None);
        assert_eq!(settings(&ns).await.node_type, BASE_SETTINGS_TYPE);

        set_bound_tenant(&ns, "tenant_a", "collection-a")
            .await
            .unwrap();
        set_sync_enabled(&ns, true).await.unwrap();
        set_auth_status(&ns, AUTH_CONNECTED).await.unwrap();

        let node = settings(&ns).await;
        assert_eq!(node.node_type, SYNC_SETTINGS_TYPE);
        assert_eq!(
            node.properties[SYNC_SETTINGS_TYPE],
            json!({
                "sync_enabled": true,
                "auth_status": "connected",
                "bound_tenant_schema": "tenant_a",
                "bound_tenant_collection": "collection-a",
            })
        );
        assert_eq!(
            node.properties[BASE_SETTINGS_TYPE]["required_extensions"],
            json!([SYNC_EXTENSION_ID])
        );
        assert!(get_sync_enabled(&ns).await.unwrap());
        assert_eq!(get_auth_status(&ns).await.unwrap(), AUTH_CONNECTED);
        assert_eq!(
            get_bound_tenant(&ns).await.unwrap(),
            Some(("tenant_a".to_string(), "collection-a".to_string()))
        );

        // A write names only its own fields: the others keep their values.
        set_sync_enabled(&ns, false).await.unwrap();
        assert_eq!(
            get_bound_tenant(&ns).await.unwrap(),
            Some(("tenant_a".to_string(), "collection-a".to_string()))
        );
        assert_eq!(get_auth_status(&ns).await.unwrap(), AUTH_CONNECTED);

        // Close, reopen on a new manager: the state is in the file.
        drop(ns);
        manager.shutdown_all().await;
        drop(manager);
        let reopened = self::manager_in(dir.path(), daemon_extensions()).await;
        let reopened_id = reopened.register(path.clone()).await.unwrap().id;
        let ns = reopened
            .get_or_open(&reopened_id)
            .await
            .unwrap()
            .node_service_grpc
            .node_service();
        assert!(!get_sync_enabled(&ns).await.unwrap());
        assert_eq!(get_auth_status(&ns).await.unwrap(), AUTH_CONNECTED);
        assert_eq!(
            get_bound_tenant(&ns).await.unwrap(),
            Some(("tenant_a".to_string(), "collection-a".to_string()))
        );
        drop(ns);
        reopened.shutdown_all().await;
        drop(reopened);

        // The file now says it needs `sync`: a daemon without it refuses it.
        let core_dir = tempfile::tempdir().unwrap();
        let without = manager_in(core_dir.path(), DaemonExtensions::none()).await;
        assert_eq!(
            refused_for(&without, path).await,
            Some(vec![SYNC_EXTENSION_ID.to_string()])
        );
    }

    /// The subtype's behaviour refuses a value outside its vocabulary, and the
    /// refused write leaves the node as it was.
    #[tokio::test]
    async fn the_subtype_behaviour_refuses_invalid_values() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path().join("db")).await;
        set_sync_enabled(&ns, true).await.unwrap();
        let before = settings(&ns).await;

        let bad_status = set_auth_status(&ns, "bound").await.unwrap_err();
        assert!(
            bad_status.to_string().contains("auth_status"),
            "{bad_status}"
        );
        let bad_flag = write_fields(&ns, vec![("sync_enabled", json!("yes"))])
            .await
            .unwrap_err();
        assert!(bad_flag.to_string().contains("sync_enabled"), "{bad_flag}");
        let bad_tenant = write_fields(&ns, vec![("bound_tenant_schema", json!(7))])
            .await
            .unwrap_err();
        assert!(
            bad_tenant.to_string().contains("bound_tenant_schema"),
            "{bad_tenant}"
        );

        let after = settings(&ns).await;
        assert_eq!(after.version, before.version);
        assert_eq!(after.properties, before.properties);

        // A null clears a field instead of failing validation.
        write_fields(&ns, vec![("bound_tenant_schema", Value::Null)])
            .await
            .unwrap();
        assert_eq!(get_bound_tenant(&ns).await.unwrap(), None);
    }

    /// A workspace bound without a landing collection is bound: the schema alone
    /// is enough, and the collection reads back empty.
    #[tokio::test]
    async fn a_schema_without_a_collection_is_a_binding() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path().join("schema-only.sqlite")).await;
        set_bound_tenant(&ns, "tenant_a", "").await.unwrap();
        assert_eq!(
            get_bound_tenant(&ns).await.unwrap(),
            Some(("tenant_a".to_string(), String::new()))
        );
        // Unbinding clears it.
        set_bound_tenant(&ns, "", "").await.unwrap();
        assert_eq!(get_bound_tenant(&ns).await.unwrap(), None);
    }

    /// The first Sync write retypes a database another extension already marked:
    /// that entry stays, and `sync` joins it.
    #[tokio::test]
    async fn the_first_write_keeps_the_entries_already_required() {
        let dir = tempfile::tempdir().unwrap();
        let path = database_requiring(dir.path(), "marked", &["other"]).await;
        let ns = node_service(path).await;

        set_sync_enabled(&ns, true).await.unwrap();

        assert_eq!(
            settings(&ns).await.properties[BASE_SETTINGS_TYPE]["required_extensions"],
            json!(["other", SYNC_EXTENSION_ID])
        );
    }

    /// The first Sync write declares Sync's `system` field on collection (and nothing on
    /// person), in the same step that adds `sync` to `required_extensions`.
    #[tokio::test]
    async fn the_first_write_declares_the_collection_field_only() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path().join("db")).await;
        for schema in ["person", "collection"] {
            let node = ns.get_schema_node(schema).await.unwrap().unwrap();
            assert!(node.custom_fields.is_empty(), "{schema} before the bind");
        }
        set_sync_enabled(&ns, true).await.unwrap();
        let person = ns.get_schema_node("person").await.unwrap().unwrap();
        let collection = ns.get_schema_node("collection").await.unwrap().unwrap();
        assert!(person.custom_fields.is_empty(), "a person declares nothing");
        assert_eq!(
            collection
                .custom_fields
                .iter()
                .map(|f| f.name.as_str())
                .collect::<Vec<_>>(),
            ["owner_person_id"]
        );
        assert!(
            collection
                .custom_fields
                .iter()
                .all(|f| f.protection
                    == nodespace_core::models::schema::SchemaProtectionLevel::System)
        );
        // A second write declares nothing again.
        set_sync_enabled(&ns, false).await.unwrap();
        assert_eq!(
            ns.get_schema_node("collection")
                .await
                .unwrap()
                .unwrap()
                .custom_fields
                .len(),
            1
        );
    }

    /// A database that already declares the name is not taken over: the write fails with the
    /// clash reported, and the settings node is untouched (still a plain `database-settings`
    /// node that requires no extension), so the database stays unbound.
    #[tokio::test]
    async fn a_name_clash_refuses_the_bind_and_leaves_the_database_unbound() {
        for (schema, name) in [("collection", "owner_person_id")] {
            let dir = tempfile::tempdir().unwrap();
            let ns = node_service(dir.path().join("db")).await;
            nodespace_core::schema::handle_update_schema(
                &ns,
                json!({ "schema_id": schema, "add_fields": [{ "name": name, "type": "text" }] }),
            )
            .await
            .unwrap();

            let error = set_sync_enabled(&ns, true)
                .await
                .expect_err("a clash refuses the bind")
                .to_string();
            assert!(error.contains(name) && error.contains(schema), "{error}");
            let node = settings(&ns).await;
            assert_eq!(node.node_type, BASE_SETTINGS_TYPE, "still unbound");
            assert!(
                node.properties[BASE_SETTINGS_TYPE]["required_extensions"]
                    .as_array()
                    .is_none_or(|ids| !ids.contains(&json!(SYNC_EXTENSION_ID))),
                "sync is not required: {}",
                node.properties
            );
            assert!(get_bound_tenant(&ns).await.unwrap().is_none());
            assert!(ns.get_node(SYNC_SETTINGS_TYPE).await.unwrap().is_none());
        }
    }

    /// The `connected` write waits for the lock every `auth_status` write takes: while another
    /// writer holds it the write does not happen.
    #[tokio::test]
    async fn the_connected_write_takes_the_auth_status_lock() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path().join("db")).await;
        let live = tokio_util::sync::CancellationToken::new();
        let held = AUTH_STATUS_LOCK.lock().await;
        let mut write = Box::pin(set_connected_unless_cancelled(&ns, &live));
        tokio::select! {
            _ = &mut write => panic!("the connected write did not wait for the lock"),
            _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {}
        }
        drop(held);
        assert!(write.await.unwrap());
    }

    /// The session's `connected` write that lands after an unbind or a sign-out (which cancel the
    /// session and then write `local`) must not leave `connected` behind: the write is held back
    /// until the unbind has finished and then sees the cancelled session.
    #[tokio::test]
    async fn a_connected_write_that_lands_after_the_unbind_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path().join("db")).await;
        set_auth_status(&ns, AUTH_CONNECTED).await.unwrap();
        let session = tokio_util::sync::CancellationToken::new();

        let late = {
            let (ns, session) = (ns.clone(), session.clone());
            tokio::spawn(async move {
                set_connected_after(
                    &ns,
                    &session,
                    tokio::time::sleep(std::time::Duration::from_millis(150)),
                )
                .await
            })
        };
        // The unbind: cancel the session first, then write local.
        session.cancel();
        set_auth_status(&ns, AUTH_LOCAL).await.unwrap();

        assert!(
            !late.await.unwrap().unwrap(),
            "the late write did not happen"
        );
        assert_eq!(get_auth_status(&ns).await.unwrap(), AUTH_LOCAL);
        // A live session still writes.
        let live = tokio_util::sync::CancellationToken::new();
        assert!(set_connected_unless_cancelled(&ns, &live).await.unwrap());
        assert_eq!(get_auth_status(&ns).await.unwrap(), AUTH_CONNECTED);
    }

    /// The subtype's schema is created, and creating it again is harmless.
    #[tokio::test]
    async fn the_schema_is_created_and_creating_it_again_is_harmless() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path().join("db")).await;
        assert!(ns.get_node(SYNC_SETTINGS_TYPE).await.unwrap().is_none());
        ensure_schema(&ns).await.unwrap();
        ensure_schema(&ns).await.unwrap();
        assert!(ns.get_node(SYNC_SETTINGS_TYPE).await.unwrap().is_some());
    }

    /// Concurrent first writes, which race for the plain node's version, all land:
    /// the loser re-reads and re-applies its own fields.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_writes_all_land() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path().join("db")).await;

        let writers = [
            tokio::spawn({
                let ns = ns.clone();
                async move { set_sync_enabled(&ns, true).await }
            }),
            tokio::spawn({
                let ns = ns.clone();
                async move { set_auth_status(&ns, AUTH_CONNECTED).await }
            }),
            tokio::spawn({
                let ns = ns.clone();
                async move { set_bound_tenant(&ns, "tenant_c", "collection-c").await }
            }),
        ];
        for writer in writers {
            writer.await.unwrap().unwrap();
        }

        assert!(get_sync_enabled(&ns).await.unwrap());
        assert_eq!(get_auth_status(&ns).await.unwrap(), AUTH_CONNECTED);
        assert_eq!(
            get_bound_tenant(&ns).await.unwrap(),
            Some(("tenant_c".to_string(), "collection-c".to_string()))
        );
    }

    /// The registry mirror: set, read back from the entry's extension keys, and
    /// removed again with `None`.
    #[test]
    fn the_settings_schema_is_one_of_the_extensions_device_local_schemas() {
        assert!(nodespace_sync::device_local::is_extension_schema_id(
            SYNC_SETTINGS_TYPE
        ));
    }

    #[tokio::test]
    async fn the_registry_mirror_sets_and_clears_the_binding() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mirrored.sqlite");
        let manager = manager_in(dir.path(), daemon_extensions()).await;
        let id = manager
            .create("Mirrored".into(), Some(path))
            .await
            .unwrap()
            .id;
        let entry = || async { manager.list().await.databases.remove(0).entry };

        assert_eq!(registry_bound_schema(&entry().await.extensions), None);
        manager
            .set_extensions(
                &id,
                &registry_binding_entries(Some("tenant_m".into()), Some("c-m".into())),
            )
            .await
            .unwrap();
        assert_eq!(
            registry_bound_schema(&entry().await.extensions),
            Some("tenant_m")
        );
        manager
            .set_extensions(&id, &registry_binding_entries(None, None))
            .await
            .unwrap();
        assert!(entry().await.extensions.is_empty());
    }
}

//! The Sync subtypes of core's person and collection, and the Sync field on
//! `member_of` edges (ADR-083 §2, sync#529).
//!
//! - `sync-person` extends `person` and declares one field, `auth_status`: whether the
//!   person is still `local` or is `bound` to the workspace's account.
//! - `sync-collection` extends `collection` and declares `owner_person_id`, the
//!   person a private collection belongs to.
//! - `member_of` edges gain `properties.sync.permission`, the member's tier.
//!
//! Besides registering the behaviours, the schemas and the edge field, this module
//! moves a bound database to the subtypes ([`normalize`], [`RetypeBeforePush`],
//! [`local_type_for_cloud`]). All of it is gated twice: it only touches a database
//! that is bound to a workspace, and only once the workspace reports that it accepts
//! the type family (`nodespace_sync::typed_wire`). A database that is not bound, or
//! whose workspace does not report the family, holds no `sync-person` or
//! `sync-collection` node, and reads, writes and syncs exactly as before.
//!
//! A retype changes a node's type name and nothing else. It bumps the node's local
//! version (core's update does), so a retype of a node whose content the cloud
//! already holds records that node as converged at the new version: the push sweep
//! selects by version, and would otherwise send every retyped node again.
//!
//! To undo a retype on a database, `NodeUpdate::new().with_node_type("collection")`
//! (or `"person"`) on each node is its own inverse; a developer can run it with the
//! `nodespace` CLI. A device that ran a version with the subtypes cannot go back to
//! a version without them.

use std::collections::HashMap;
use std::sync::Arc;

use nodespace_core::behaviors::{CollectionNodeBehavior, NodeBehavior, PersonNodeBehavior};
use nodespace_core::extensions::EdgeFieldDeclaration;
use nodespace_core::models::schema::{EdgeField, EnumValue, SchemaFieldType};
use nodespace_core::models::{Node, NodeUpdate, ValidationError as NodeValidationError};
use nodespace_core::services::{NodeService, NodeServiceError};
use nodespace_daemon::DaemonExtensions;
use nodespace_sync::node_kinds::{COLLECTION, PERSON};
use nodespace_sync::state::SyncStateManager;
use nodespace_sync::typed_wire::TypedWire;
use serde_json::{json, Value};
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::sync_settings::SYNC_EXTENSION_ID;

/// The subtype of `person`. It is also the key of the subtype's property bucket.
pub const SYNC_PERSON_TYPE: &str = nodespace_sync::node_kinds::SYNC_PERSON;

/// The subtype of `collection`. It is also the key of the subtype's property bucket.
pub const SYNC_COLLECTION_TYPE: &str = nodespace_sync::node_kinds::SYNC_COLLECTION;

/// The field of `sync-collection` that names the owning person of a private collection.
pub const OWNER_PERSON_FIELD: &str = "owner_person_id";

/// The field of `sync-person` that records whether the person is bound to an account.
/// Its values (`local`/`bound`) are not the vocabulary of the settings node's
/// `auth_status` (`local`/`connected`).
///
/// DO NOT wire a production writer before deciding: (1) local-only versus synced. As
/// synced content, a stale `local` from one device can overwrite a `bound` written by
/// another. (2) 0.1.4 interop: a 0.1.4 device demotes a person row that carries a
/// non-empty `sync-person` bucket. Every writer today is `#[cfg(test)]`.
pub const AUTH_STATUS_FIELD: &str = "auth_status";

/// The values of `auth_status`: a person not yet bound, and a bound one.
pub const AUTH_LOCAL: &str = "local";
pub const AUTH_BOUND: &str = "bound";

/// The permission tiers a `member_of` edge carries at `properties.sync.permission`:
/// exactly the values the tenant schema accepts.
pub const PERMISSION_TIERS: [&str; 3] = ["admin", "modify", "readOnly"];

/// The key of the legacy restriction flag, removed from the design (ADR-037 §2).
const LEGACY_RESTRICTION_FLAG: &str = "restrictedToMembers";

/// The bucket `properties` hold a subtype's fields in: its own, or, for a write
/// that did not normalize flat properties, the top level.
fn bucket<'a>(properties: &'a Value, type_name: &str) -> &'a Value {
    properties
        .get(type_name)
        .filter(|b| b.is_object())
        .unwrap_or(properties)
}

/// Validation for `sync-person`. Core validates the person fields through the
/// `extends` chain; the subtype adds `auth_status`, and nothing else.
pub struct SyncPersonBehavior;

impl NodeBehavior for SyncPersonBehavior {
    fn type_name(&self) -> &'static str {
        SYNC_PERSON_TYPE
    }

    /// `auth_status` is null, `local` or `bound`, and it is the only field the
    /// subtype's bucket holds.
    fn validate(&self, node: &Node) -> Result<(), NodeValidationError> {
        match node.properties.get(SYNC_PERSON_TYPE) {
            None | Some(Value::Null) => Ok(()),
            Some(Value::Object(fields)) => {
                if let Some(other) = fields.keys().find(|k| k.as_str() != AUTH_STATUS_FIELD) {
                    return Err(NodeValidationError::InvalidProperties(format!(
                        "{other} is not a field of {SYNC_PERSON_TYPE}"
                    )));
                }
                match fields.get(AUTH_STATUS_FIELD) {
                    None | Some(Value::Null) => Ok(()),
                    Some(v) if is_auth_status(v) => Ok(()),
                    Some(v) => Err(NodeValidationError::InvalidProperties(format!(
                        "Invalid {AUTH_STATUS_FIELD} {v}: must be one of {AUTH_LOCAL}, {AUTH_BOUND}"
                    ))),
                }
            }
            Some(_) => Err(NodeValidationError::InvalidProperties(format!(
                "{SYNC_PERSON_TYPE} must be an object"
            ))),
        }
    }

    fn supports_markdown(&self) -> bool {
        PersonNodeBehavior.supports_markdown()
    }

    fn get_embeddable_content(&self, node: &Node) -> Option<String> {
        PersonNodeBehavior.get_embeddable_content(node)
    }

    fn get_parent_contribution(&self, node: &Node) -> Option<String> {
        PersonNodeBehavior.get_parent_contribution(node)
    }
}

/// Is `value` one of the two `auth_status` values?
fn is_auth_status(value: &Value) -> bool {
    matches!(value.as_str(), Some(AUTH_LOCAL | AUTH_BOUND))
}

/// Validation for `sync-collection`. Core validates the collection's name through
/// the `extends` chain; this adds the `owner_person_id` rules.
pub struct SyncCollectionBehavior;

impl NodeBehavior for SyncCollectionBehavior {
    fn type_name(&self) -> &'static str {
        SYNC_COLLECTION_TYPE
    }

    /// `owner_person_id` is null or a non-empty string, and it is the only field
    /// the subtype's bucket holds. The legacy `restrictedToMembers` flag is
    /// refused: a collection is private because it has an owner (ADR-037 §2).
    fn validate(&self, node: &Node) -> Result<(), NodeValidationError> {
        let own_bucket = node.properties.get(SYNC_COLLECTION_TYPE);
        let bucket = bucket(&node.properties, SYNC_COLLECTION_TYPE);

        if bucket.get(LEGACY_RESTRICTION_FLAG).is_some() {
            return Err(NodeValidationError::InvalidProperties(format!(
                "{LEGACY_RESTRICTION_FLAG} is not a field of {SYNC_COLLECTION_TYPE}: a collection \
                 is private when it has an {OWNER_PERSON_FIELD} (ADR-037 section 2)"
            )));
        }
        if let Some(owner) = bucket.get(OWNER_PERSON_FIELD).filter(|v| !v.is_null()) {
            if owner.as_str().is_none_or(|s| s.trim().is_empty()) {
                return Err(NodeValidationError::InvalidProperties(format!(
                    "{OWNER_PERSON_FIELD} must be a non-empty string"
                )));
            }
        }
        if let Some(Value::Object(fields)) = own_bucket {
            if let Some(other) = fields.keys().find(|k| k.as_str() != OWNER_PERSON_FIELD) {
                return Err(NodeValidationError::InvalidProperties(format!(
                    "{other} is not a field of {SYNC_COLLECTION_TYPE}"
                )));
            }
        }
        Ok(())
    }

    fn supports_markdown(&self) -> bool {
        CollectionNodeBehavior.supports_markdown()
    }

    fn get_embeddable_content(&self, node: &Node) -> Option<String> {
        CollectionNodeBehavior.get_embeddable_content(node)
    }

    fn get_parent_contribution(&self, node: &Node) -> Option<String> {
        CollectionNodeBehavior.get_parent_contribution(node)
    }
}

/// The `permission` field Sync adds to `member_of` edges, in the `sync` bucket of
/// the edge's properties. Optional: a content membership carries no tier. The
/// top-level `permission` key of the compatibility window is not part of the
/// bucket and is left alone by core.
fn permission_declaration() -> EdgeFieldDeclaration {
    let permission = EdgeField {
        name: "permission".to_string(),
        field_type: SchemaFieldType::Enum,
        core_values: Some(
            PERMISSION_TIERS
                .iter()
                .map(|tier| EnumValue::new(*tier, *tier))
                .collect(),
        ),
        indexed: None,
        required: None,
        default: None,
        target_type: None,
        description: None,
    };
    EdgeFieldDeclaration::new("member_of", SYNC_EXTENSION_ID, vec![permission])
}

/// `extensions` with the two behaviours and the edge field added.
pub fn register(extensions: DaemonExtensions) -> DaemonExtensions {
    extensions
        .behavior(Arc::new(SyncPersonBehavior))
        .behavior(Arc::new(SyncCollectionBehavior))
        .edge_fields(permission_declaration())
}

/// The schema of `sync-person`, as `create_schema` takes it.
fn person_schema_params() -> Value {
    json!({
        "name": SYNC_PERSON_TYPE,
        "extends": nodespace_sync::node_kinds::PERSON,
        "fields": [
            { "name": AUTH_STATUS_FIELD, "type": "text", "protection": "user", "indexed": false }
        ]
    })
}

/// The schema of `sync-collection`, as `create_schema` takes it.
fn collection_schema_params() -> Value {
    json!({
        "name": SYNC_COLLECTION_TYPE,
        "extends": nodespace_sync::node_kinds::COLLECTION,
        "fields": [
            { "name": OWNER_PERSON_FIELD, "type": "text", "protection": "user", "indexed": false }
        ]
    })
}

/// Cut the bucket of subtype `ty` in `properties` down to what the subtype accepts:
/// a `sync-collection` keeps its `owner_person_id` when that is a non-empty string, a
/// `sync-person` keeps its `auth_status` when that is `local` or `bound`, and each loses
/// every other key (and the bucket itself when nothing is left).
pub fn cut_subtype_bucket(ty: &str, properties: &mut Value) {
    let Some(map) = properties.as_object_mut() else {
        return;
    };
    let (field, valid): (&str, fn(&Value) -> bool) = match ty {
        SYNC_COLLECTION_TYPE => (OWNER_PERSON_FIELD, |o| {
            o.as_str().is_some_and(|s| !s.trim().is_empty())
        }),
        SYNC_PERSON_TYPE => (AUTH_STATUS_FIELD, is_auth_status),
        _ => {
            map.remove(ty);
            return;
        }
    };
    let kept = map
        .get(ty)
        .and_then(|b| b.get(field))
        .filter(|v| valid(v))
        .cloned();
    match kept {
        Some(v) => {
            map.insert(ty.to_string(), json!({ field: v }));
        }
        None => {
            map.remove(ty);
        }
    }
}

/// The node type core gives a schema node.
const SCHEMA_NODE_TYPE: &str = "schema";

/// Does the database hold the schema named `name`: a node of that id that is a schema?
async fn has_schema(ns: &Arc<NodeService>, name: &str) -> Result<bool, NodeServiceError> {
    Ok(ns
        .get_node(name)
        .await?
        .is_some_and(|n| n.node_type == SCHEMA_NODE_TYPE))
}

/// Create the two schemas in this database where they are not there yet. A
/// behaviour alone does not make a type known: until its schema exists, a node
/// cannot be given the type. Idempotent, and tolerant of a concurrent creator.
pub async fn ensure_schemas(ns: &Arc<NodeService>) -> Result<(), NodeServiceError> {
    for (name, params) in [
        (SYNC_PERSON_TYPE, person_schema_params()),
        (SYNC_COLLECTION_TYPE, collection_schema_params()),
    ] {
        match ns.get_node(name).await? {
            Some(existing) if existing.node_type == SCHEMA_NODE_TYPE => {
                if name == SYNC_PERSON_TYPE {
                    add_missing_auth_status_field(ns).await?;
                }
                continue;
            }
            // A node of another type under the subtype's name is not its schema:
            // never adopted, and the schema cannot be created over it.
            Some(existing) => {
                return Err(NodeServiceError::InitializationError(format!(
                    "a {} node is named {name}, so the {name} schema cannot be created",
                    existing.node_type
                )))
            }
            None => {}
        }
        match nodespace_core::schema::handle_create_schema(ns, params).await {
            Ok(_) => {}
            // A concurrent writer created it between the check and the create.
            Err(_) if has_schema(ns, name).await? => {}
            Err(e) => {
                return Err(NodeServiceError::InitializationError(format!(
                    "create the {name} schema: {e}"
                )))
            }
        }
    }
    Ok(())
}

/// A database created before `sync-person` had `auth_status` holds the schema with no
/// field. Add the field to it, and change nothing else. Idempotent: a schema that
/// declares the field is left alone, and a concurrent adder is tolerated.
async fn add_missing_auth_status_field(ns: &Arc<NodeService>) -> Result<(), NodeServiceError> {
    let declared = |schema: &nodespace_core::models::SchemaNode| {
        schema.fields.iter().any(|f| f.name == AUTH_STATUS_FIELD)
    };
    let Some(schema) = ns.get_schema_node(SYNC_PERSON_TYPE).await? else {
        return Ok(());
    };
    if declared(&schema) {
        return Ok(());
    }
    let field = person_schema_params()["fields"][0].clone();
    let params = json!({ "schema_id": SYNC_PERSON_TYPE, "add_fields": [field] });
    match nodespace_core::schema::handle_update_schema(ns, params).await {
        Ok(_) => Ok(()),
        Err(_)
            if ns
                .get_schema_node(SYNC_PERSON_TYPE)
                .await?
                .is_some_and(|s| declared(&s)) =>
        {
            Ok(())
        }
        Err(e) => Err(NodeServiceError::InitializationError(format!(
            "add {AUTH_STATUS_FIELD} to the {SYNC_PERSON_TYPE} schema: {e}"
        ))),
    }
}

/// How many times a retype re-reads a node after losing the optimistic version
/// check to a concurrent writer.
const RETYPE_ATTEMPTS: usize = 4;

/// What one [`normalize`] pass did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Normalized {
    /// The database is not bound to a workspace: nothing was touched.
    pub unbound: bool,
    /// Collections retyped to `sync-collection`.
    pub collections: usize,
    /// The bound person was retyped to `sync-person`.
    pub person: bool,
    /// Nodes that could not be retyped this pass; the next pass tries them again.
    pub failed: usize,
}

/// May a collection be retyped: a workspace collection, that is not the retired default
/// collection, the settings node or a built-in item.
fn is_workspace_node(node: &Node) -> bool {
    nodespace_sync::migration::push::is_migratable_id(&node.id)
        && node.id != nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID
        && !nodespace_sync::built_in_policy::is_built_in_root(node)
}

/// Retype node `id` from `from` to `to`, and nothing else.
///
/// Returns the node as written, or `None` when it is gone or is no longer a `from`
/// node (a pass that already ran, or a concurrent one): so a pass is idempotent and a
/// crash between two nodes loses nothing, the next pass finds the rest by their type.
///
/// A node the cloud already holds with the content it has here, and that has no
/// edit or move waiting to be pushed, is recorded as converged at the version the
/// retype lands on, after the write. A crash between the write and the record leaves
/// the node unmarked, and the push sweep then finds the cloud row equal in content
/// and writes nothing, so the only cost is one read. The record is never made
/// before the write: it would hide an edit made in between.
async fn retype_node(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    id: &str,
    from: &str,
    to: &str,
) -> Result<Option<Node>, NodeServiceError> {
    let mut attempt = 1;
    loop {
        let Some(node) = ns.get_node(id).await? else {
            return Ok(None);
        };
        if node.node_type != from {
            return Ok(None);
        }
        let settled = {
            let st = sync_state.lock().await;
            st.get_node_state(id)
                .is_some_and(|n| n.last_synced_cloud_version > 0)
                && st
                    .find_unsynced_nodes(&HashMap::from([(
                        id.to_string(),
                        node.version.max(0) as u64,
                    )]))
                    .is_empty()
        };
        match ns
            .update_node(
                id,
                node.version,
                NodeUpdate::new().with_node_type(to.to_string()),
            )
            .await
        {
            Ok(updated) => {
                if settled {
                    let mut st = sync_state.lock().await;
                    st.mark_converged(id, updated.version.max(0) as u64);
                    // A node synced before this device kept the content it last synced
                    // has no base, and the retype's version bump would then read as a
                    // local edit against a peer's next change. It is unedited (it is
                    // settled), and the digest ignores the retype, so the digest of the
                    // row as it was is its base.
                    if st
                        .get_node_state(id)
                        .is_some_and(|n| n.synced_content.is_none())
                    {
                        let cloud_version = st
                            .get_node_state(id)
                            .map_or(0, |n| n.last_synced_cloud_version);
                        st.record_synced_content(
                            id,
                            nodespace_sync::merge::fingerprint_of_node(&node),
                            cloud_version,
                        );
                    }
                }
                return Ok(Some(updated));
            }
            Err(NodeServiceError::VersionConflict { .. }) if attempt < RETYPE_ATTEMPTS => {
                attempt += 1;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Move a bound database to the subtypes: create their schemas, retype every
/// `collection` to `sync-collection` and the bound person to `sync-person`.
///
/// Called only for a workspace that reports the type family, at the start of every
/// session (a database upgraded from a version without the subtypes is converted at
/// its first start). Idempotent and resumable: each node is its own write, and a node
/// that is already retyped is not found again. A database that is not bound is left
/// alone. Contacts and the seeded person stay `person`; the retired default
/// collection, built-in items and the settings node are not touched.
pub async fn normalize(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) -> Result<Normalized, NodeServiceError> {
    let mut report = Normalized::default();
    if crate::sync_settings::get_bound_tenant(ns).await?.is_none() {
        report.unbound = true;
        return Ok(report);
    }
    ensure_schemas(ns).await?;

    for node in ns.query_nodes_by_type(COLLECTION, true).await? {
        if node.node_type != COLLECTION || !is_workspace_node(&node) {
            continue;
        }
        match retype_node(ns, sync_state, &node.id, COLLECTION, SYNC_COLLECTION_TYPE).await {
            Ok(Some(_)) => report.collections += 1,
            Ok(None) => {}
            Err(e) => {
                warn!(node_id = %node.id, error = %e, "could not retype a collection to sync-collection; it is tried again next session");
                report.failed += 1;
            }
        }
    }

    let bound_person = sync_state
        .lock()
        .await
        .bound_person_id()
        .map(str::to_string);
    if let Some(person) = bound_person {
        match retype_node(ns, sync_state, &person, PERSON, SYNC_PERSON_TYPE).await {
            Ok(retyped) => report.person = retyped.is_some(),
            Err(e) => {
                warn!(node_id = %person, error = %e, "could not retype the bound person to sync-person; it is tried again next session");
                report.failed += 1;
            }
        }
    }

    if report.collections > 0 || report.person {
        if let Err(e) = sync_state.lock().await.save() {
            warn!(error = %e, "could not save the sync state after retyping; the push sweep reads the cloud before it writes");
        }
        info!(
            collections = report.collections,
            person = report.person,
            "moved the database to the Sync subtypes"
        );
    }
    Ok(report)
}

/// The retype a collection gets right before its first push.
///
/// Collections made by core's UI, CLI and agent are plain `collection` nodes; core
/// does not know the subtype. Before such a collection is sent for the first time it is
/// retyped here, so its first push already carries `sync-collection` and the cloud
/// never holds a plain name for it. A collection this device has already pushed is
/// left to [`normalize`], which records it as converged.
#[derive(Clone)]
pub struct RetypeBeforePush {
    /// The service the retype is written through: tagged as the Sync service, so the
    /// write is not pushed as an edit of its own.
    pub local: Arc<NodeService>,
    pub sync_state: Arc<Mutex<SyncStateManager>>,
    pub typed_wire: TypedWire,
}

impl RetypeBeforePush {
    /// `node` retyped, when it is a collection to retype now; `None` leaves it as it is.
    pub async fn apply(&self, node: &Node) -> Option<Node> {
        if !self.typed_wire.is_typed() || node.node_type != COLLECTION || !is_workspace_node(node) {
            return None;
        }
        let pushed_before = self
            .sync_state
            .lock()
            .await
            .get_node_state(&node.id)
            .is_some_and(|n| n.last_synced_cloud_version > 0);
        if pushed_before {
            return None;
        }
        // Never in a database that is not bound.
        match crate::sync_settings::get_bound_tenant(&self.local).await {
            Ok(Some(_)) => {}
            _ => return None,
        }
        let result = async {
            ensure_schemas(&self.local).await?;
            retype_node(
                &self.local,
                &self.sync_state,
                &node.id,
                COLLECTION,
                SYNC_COLLECTION_TYPE,
            )
            .await
        }
        .await;
        match result {
            Ok(retyped) => retyped,
            Err(e) => {
                warn!(node_id = %node.id, error = %e, "could not retype a collection before its first push; it is sent under its plain name");
                None
            }
        }
    }
}

/// The type a cloud row is applied under on this device.
///
/// A cloud row typed `collection` is applied as `sync-collection` once the database
/// holds the subtype (its schema exists, or the node already is one): without this an
/// apply would retype a normalized node back down on every pull. A cloud
/// `sync-collection` (or `sync-person`) row creates the schemas first, so a fresh
/// database can hold it. A person row stays `sync-person` when the local node is.
pub async fn local_type_for_cloud(
    ns: &Arc<NodeService>,
    cloud_type: &str,
    existing_type: Option<&str>,
) -> Result<String, NodeServiceError> {
    match cloud_type {
        SYNC_COLLECTION_TYPE | SYNC_PERSON_TYPE => {
            ensure_schemas(ns).await?;
            Ok(cloud_type.to_string())
        }
        COLLECTION => {
            if existing_type == Some(SYNC_COLLECTION_TYPE)
                || has_schema(ns, SYNC_COLLECTION_TYPE).await?
            {
                Ok(SYNC_COLLECTION_TYPE.to_string())
            } else {
                Ok(COLLECTION.to_string())
            }
        }
        PERSON if existing_type == Some(SYNC_PERSON_TYPE) => Ok(SYNC_PERSON_TYPE.to_string()),
        other => Ok(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync_settings::daemon_extensions;
    use nodespace_core::models::NodeUpdate;
    use nodespace_core::SqliteStore;

    async fn node_service(dir: &std::path::Path) -> Arc<NodeService> {
        let mut store = Arc::new(SqliteStore::new(dir.join("db")).await.unwrap());
        Arc::new(
            NodeService::new_with_extensions(&mut store, daemon_extensions().data())
                .await
                .unwrap(),
        )
    }

    async fn create(ns: &NodeService, node_type: &str, content: &str, props: Value) -> Node {
        let id = ns
            .create_node(Node::new(node_type.into(), content.into(), props))
            .await
            .unwrap();
        ns.get_node(&id).await.unwrap().unwrap()
    }

    async fn retype(ns: &NodeService, node: &Node, to: &str) -> Result<(), NodeServiceError> {
        ns.update_node(
            &node.id,
            node.version,
            NodeUpdate::new().with_node_type(to.to_string()),
        )
        .await
        .map(|_| ())
    }

    fn node_of(node_type: &str, props: Value) -> Node {
        Node::new(node_type.into(), "Team".into(), props)
    }

    async fn edge(ns: &NodeService, member: &str, collection: &str) -> Option<Value> {
        ns.store()
            .get_relationship_record(member, collection, "member_of")
            .await
            .unwrap()
            .map(|r| r.properties)
    }

    /// The daemon's extensions pass core's startup check and carry both
    /// behaviours; the edge field's presence is proven by the T10 tests.
    #[test]
    fn extensions_check_passes_and_registers_both_behaviours() {
        let extensions = daemon_extensions();
        extensions
            .check()
            .expect("the daemon's extensions are valid");
        extensions
            .data()
            .check()
            .expect("the data extensions are valid");
        let registry = extensions.data().behavior_registry().unwrap();
        for name in [
            SYNC_PERSON_TYPE,
            SYNC_COLLECTION_TYPE,
            "sync-database-settings",
        ] {
            assert!(registry.get(name).is_some(), "{name} is registered");
        }
    }

    #[test]
    fn sync_collection_validates_owner_and_rejects_flag() {
        let b = SyncCollectionBehavior;
        let ok = |props: Value| b.validate(&node_of(SYNC_COLLECTION_TYPE, props));
        assert!(ok(json!({})).is_ok());
        assert!(ok(json!({ "sync-collection": { "owner_person_id": "p1" } })).is_ok());
        assert!(ok(json!({ "sync-collection": { "owner_person_id": null } })).is_ok());
        // Flat properties, as a write that did not normalize them holds them.
        assert!(ok(json!({ "owner_person_id": "p1" })).is_ok());

        for bad in [json!(""), json!("  "), json!(3), json!(true)] {
            let r = ok(json!({ "sync-collection": { "owner_person_id": bad } }));
            assert!(
                r.is_err_and(|e| e.to_string().contains("owner_person_id")),
                "{bad}"
            );
        }
        let unknown = ok(json!({ "sync-collection": { "colour": "red" } }));
        assert!(unknown.is_err_and(|e| e.to_string().contains("colour")));
        for flagged in [
            json!({ "sync-collection": { "restrictedToMembers": true } }),
            json!({ "restrictedToMembers": true }),
        ] {
            let r = ok(flagged);
            assert!(
                r.is_err_and(|e| e.to_string().contains("ADR-037")),
                "the legacy flag is refused"
            );
        }
    }

    #[test]
    fn sync_person_validates_auth_status() {
        let b = SyncPersonBehavior;
        let ok = |props: Value| b.validate(&node_of(SYNC_PERSON_TYPE, props));
        assert!(ok(json!({})).is_ok());
        assert!(ok(json!({ "sync-person": {} })).is_ok());
        assert!(ok(json!({ "person": { "email": "a@b.co" } })).is_ok());
        assert!(ok(json!({ "sync-person": { "auth_status": "local" } })).is_ok());
        assert!(ok(json!({ "sync-person": { "auth_status": "bound" } })).is_ok());
        assert!(ok(json!({ "sync-person": { "auth_status": null } })).is_ok());
        let r = ok(json!({ "sync-person": { "auth_status": "connected" } }));
        assert!(r.is_err_and(|e| e.to_string().contains("auth_status")));
        let r = ok(json!({ "sync-person": { "nickname": "x" } }));
        assert!(r.is_err_and(|e| e.to_string().contains("not a field")));
    }

    /// `auth_status` is a stored, validated field of `sync-person`: core keeps it in the
    /// subtype's bucket next to the person fields, and refuses a value outside
    /// `local`/`bound` or a field the subtype does not declare.
    #[tokio::test]
    async fn sync_person_stores_auth_status_and_core_refuses_other_values() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        ensure_schemas(&ns).await.unwrap();
        let p = create(
            &ns,
            SYNC_PERSON_TYPE,
            "",
            json!({ "person": { "first_name": "Ada" }, "sync-person": { "auth_status": "local" } }),
        )
        .await;
        assert_eq!(p.properties["sync-person"]["auth_status"], "local");
        assert_eq!(p.properties["person"]["first_name"], "Ada");

        let set = |v: Value| {
            ns.update_node(
                &p.id,
                p.version,
                NodeUpdate {
                    properties: Some(json!({ "sync-person": v })),
                    ..Default::default()
                },
            )
        };
        assert!(set(json!({ "auth_status": "connected" })).await.is_err());
        assert!(set(json!({ "nickname": "x" })).await.is_err());
        let bound = set(json!({ "auth_status": "bound" })).await.unwrap();
        assert_eq!(bound.properties["sync-person"]["auth_status"], "bound");
    }

    /// The `sync-person` schema declares `auth_status` (the field core lists for the
    /// type), and `sync-collection` does not.
    #[tokio::test]
    async fn the_sync_person_schema_declares_auth_status() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        ensure_schemas(&ns).await.unwrap();
        let person = ns.get_node(SYNC_PERSON_TYPE).await.unwrap().unwrap();
        let collection = ns.get_node(SYNC_COLLECTION_TYPE).await.unwrap().unwrap();
        let text = |n: &Node| serde_json::to_string(&n.properties).unwrap();
        assert!(
            text(&person).contains(AUTH_STATUS_FIELD),
            "{}",
            text(&person)
        );
        assert!(!text(&collection).contains(AUTH_STATUS_FIELD));
    }

    /// A database whose `sync-person` schema was created without `auth_status` gets the
    /// field on the next `ensure_schemas`, and nothing else changes; a second pass is a
    /// no-op.
    #[tokio::test]
    async fn an_existing_sync_person_schema_gets_auth_status_added() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        // The schema as an earlier version created it: no field.
        nodespace_core::schema::handle_create_schema(
            &ns,
            json!({ "name": SYNC_PERSON_TYPE, "extends": PERSON, "fields": [] }),
        )
        .await
        .unwrap();
        let fields = |ns: &Arc<NodeService>| {
            let ns = ns.clone();
            async move {
                ns.get_schema_node(SYNC_PERSON_TYPE)
                    .await
                    .unwrap()
                    .unwrap()
                    .fields
                    .into_iter()
                    .map(|f| f.name)
                    .collect::<Vec<_>>()
            }
        };
        assert!(fields(&ns).await.is_empty());

        ensure_schemas(&ns).await.unwrap();
        assert_eq!(fields(&ns).await, vec![AUTH_STATUS_FIELD.to_string()]);
        let schema = ns.get_schema_node(SYNC_PERSON_TYPE).await.unwrap().unwrap();
        assert_eq!(schema.extends.as_deref(), Some(PERSON));

        ensure_schemas(&ns).await.unwrap();
        assert_eq!(fields(&ns).await, vec![AUTH_STATUS_FIELD.to_string()]);
        // And a person can now be given a status.
        let p = create(
            &ns,
            SYNC_PERSON_TYPE,
            "",
            json!({ "sync-person": { "auth_status": "bound" } }),
        )
        .await;
        assert_eq!(p.properties["sync-person"]["auth_status"], "bound");
    }

    /// A pulled row is cut down to what the subtype accepts: a valid `auth_status`
    /// stays, an invalid one and every other key goes, and a bucket left empty goes too.
    #[test]
    fn cut_subtype_bucket_keeps_only_a_valid_auth_status() {
        let cut = |ty: &str, mut p: Value| {
            cut_subtype_bucket(ty, &mut p);
            p
        };
        let p = |v: Value| json!({ "person": { "email": "a@b.co" }, "sync-person": v });
        assert_eq!(
            cut(
                SYNC_PERSON_TYPE,
                p(json!({ "auth_status": "bound", "x": 1 }))
            ),
            p(json!({ "auth_status": "bound" }))
        );
        for bad in [
            json!({ "auth_status": "connected" }),
            json!({ "auth_status": 3 }),
            json!({ "x": 1 }),
            json!({}),
        ] {
            assert_eq!(
                cut(SYNC_PERSON_TYPE, p(bad)),
                json!({ "person": { "email": "a@b.co" } })
            );
        }
        // The other subtype's bucket is cut by its own rule.
        assert_eq!(
            cut(
                SYNC_COLLECTION_TYPE,
                json!({ "sync-collection": { "owner_person_id": "p", "auth_status": "bound" } })
            ),
            json!({ "sync-collection": { "owner_person_id": "p" } })
        );
    }

    /// `auth_status` is content: it is compared like any other field (through
    /// `merge::same_content`, never by string equality). The retype to `sync-person`
    /// alone, which adds an empty bucket, is not a change, and a person goes by `person`
    /// on the wire, so the typed local row and the plain cloud row of one status agree.
    #[test]
    fn auth_status_is_part_of_the_content_fingerprint() {
        let fp = |ty: &str, props: Value| {
            nodespace_sync::merge::content_fingerprint(ty, "", &props, "active")
        };
        let person = json!({ "first_name": "Ada" });
        let plain = fp("person", json!({ "person": person }));
        let empty = fp(
            SYNC_PERSON_TYPE,
            json!({ "person": person, "sync-person": {} }),
        );
        assert!(nodespace_sync::merge::same_content(&plain, &empty));
        let local = fp(
            SYNC_PERSON_TYPE,
            json!({ "person": person, "sync-person": { "auth_status": "local" } }),
        );
        let bound = fp(
            SYNC_PERSON_TYPE,
            json!({ "person": person, "sync-person": { "auth_status": "bound" } }),
        );
        let bound_on_the_wire = fp(
            "person",
            json!({ "person": person, "sync-person": { "auth_status": "bound" } }),
        );
        assert!(!nodespace_sync::merge::same_content(&plain, &bound));
        assert!(!nodespace_sync::merge::same_content(&local, &bound));
        assert!(nodespace_sync::merge::same_content(
            &bound,
            &bound_on_the_wire
        ));
    }

    /// Retyping a collection to the subtype keeps core's own fields in the
    /// `collection` bucket and leaves the subtype's bucket empty; a query for
    /// `collection` still lists it.
    #[tokio::test]
    async fn retype_collection_keeps_base_fields_and_rebuckets() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        ensure_schemas(&ns).await.unwrap();
        let c = create(&ns, "collection", "Team", json!({ "description": "Ours" })).await;

        retype(&ns, &c, SYNC_COLLECTION_TYPE).await.unwrap();

        let after = ns.get_node(&c.id).await.unwrap().unwrap();
        assert_eq!(after.node_type, SYNC_COLLECTION_TYPE);
        assert_eq!(after.properties["collection"]["description"], "Ours");
        let own = after.properties.get(SYNC_COLLECTION_TYPE);
        assert!(
            own.is_none_or(|b| b.as_object().is_none_or(|o| o.is_empty())),
            "{own:?}"
        );
        let listed = ns.query_nodes_by_type("collection", false).await.unwrap();
        assert!(listed.iter().any(|n| n.id == c.id));
    }

    /// The owner lands in the subtype's bucket on a retype and is judged by the
    /// subtype's behaviour: the legacy flag is refused.
    #[tokio::test]
    async fn retype_collection_applies_owner_and_refuses_flag() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        ensure_schemas(&ns).await.unwrap();
        let c = create(&ns, "collection", "Mine", json!({})).await;

        let refused = ns
            .update_node(
                &c.id,
                c.version,
                NodeUpdate::new()
                    .with_node_type(SYNC_COLLECTION_TYPE.to_string())
                    .with_properties(json!({ "restrictedToMembers": true })),
            )
            .await;
        assert!(refused.is_err(), "{refused:?}");
        assert_eq!(
            ns.get_node(&c.id).await.unwrap().unwrap().node_type,
            "collection"
        );

        ns.update_node(
            &c.id,
            c.version,
            NodeUpdate::new()
                .with_node_type(SYNC_COLLECTION_TYPE.to_string())
                .with_properties(json!({ "owner_person_id": "p-1" })),
        )
        .await
        .unwrap();
        let after = ns.get_node(&c.id).await.unwrap().unwrap();
        assert_eq!(
            after.properties[SYNC_COLLECTION_TYPE][OWNER_PERSON_FIELD],
            "p-1"
        );
    }

    /// Creating the schemas twice, and after a retype, is a no-op; a concurrent
    /// creator is tolerated; the types stay unknown until the schemas exist.
    #[tokio::test]
    async fn ensure_schemas_is_idempotent_and_gates_the_types() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        let c = create(&ns, "collection", "Team", json!({})).await;
        assert!(
            retype(&ns, &c, SYNC_COLLECTION_TYPE).await.is_err(),
            "without its schema the type is unknown"
        );

        ensure_schemas(&ns).await.unwrap();
        retype(&ns, &c, SYNC_COLLECTION_TYPE).await.unwrap();
        ensure_schemas(&ns).await.unwrap();
        let (a, b) = tokio::join!(ensure_schemas(&ns), ensure_schemas(&ns));
        a.unwrap();
        b.unwrap();
        assert_eq!(
            ns.get_node(&c.id).await.unwrap().unwrap().node_type,
            SYNC_COLLECTION_TYPE
        );
    }

    /// A person retyped to `sync-person` (a schema whose one field is `auth_status`) is still a
    /// person to core: its email stays in the `person` bucket and a query for
    /// `person` lists it. Other persons and collections are not touched.
    #[tokio::test]
    async fn sync_person_is_accepted_and_listed_as_a_person() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        ensure_schemas(&ns).await.unwrap();
        let bound = create(
            &ns,
            "person",
            "",
            json!({ "first_name": "Ada", "email": "ada@example.com" }),
        )
        .await;
        let seed = create(&ns, "person", "", json!({ "first_name": "Seed" })).await;

        retype(&ns, &bound, SYNC_PERSON_TYPE).await.unwrap();

        let after = ns.get_node(&bound.id).await.unwrap().unwrap();
        assert_eq!(after.node_type, SYNC_PERSON_TYPE);
        assert_eq!(after.properties["person"]["email"], "ada@example.com");
        let people = ns.query_nodes_by_type("person", false).await.unwrap();
        assert!(people.iter().any(|n| n.id == bound.id));
        assert_eq!(
            ns.get_node(&seed.id).await.unwrap().unwrap().node_type,
            "person"
        );
    }

    /// Registering the behaviours and the edge field retypes nothing and creates
    /// no schema: a database that never retypes keeps every node as it was.
    #[tokio::test]
    async fn registration_alone_changes_no_data() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        let person = create(&ns, "person", "", json!({ "first_name": "Ada" })).await;
        let coll = create(&ns, "collection", "Team", json!({})).await;
        for name in [SYNC_PERSON_TYPE, SYNC_COLLECTION_TYPE] {
            assert!(
                ns.get_node(name).await.unwrap().is_none(),
                "no {name} schema"
            );
        }
        assert_eq!(
            ns.get_node(&person.id).await.unwrap().unwrap().node_type,
            "person"
        );
        assert_eq!(
            ns.get_node(&coll.id).await.unwrap().unwrap().node_type,
            "collection"
        );
    }

    #[tokio::test]
    async fn member_of_edge_with_sync_permission_validates() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        let coll = create(&ns, "collection", "Team", json!({})).await;
        for (i, tier) in PERMISSION_TIERS.iter().enumerate() {
            let member = create(&ns, "text", &format!("n{i}"), json!({})).await;
            let props = json!({ "sync": { "permission": tier } });
            ns.create_relationship(&member.id, "member_of", &coll.id, props.clone())
                .await
                .unwrap();
            assert_eq!(
                edge(&ns, &member.id, &coll.id).await.unwrap()["sync"],
                props["sync"]
            );
        }
    }

    #[tokio::test]
    async fn invalid_permission_value_refused_by_core() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        let coll = create(&ns, "collection", "Team", json!({})).await;
        let member = create(&ns, "text", "n", json!({})).await;
        for bad in [
            json!({ "sync": { "permission": "boss" } }),
            json!({ "sync": { "permission": "Admin" } }),
            json!({ "sync": { "permission": 1 } }),
            json!({ "sync": { "tier": "admin" } }),
        ] {
            let r = ns
                .create_relationship(&member.id, "member_of", &coll.id, bad.clone())
                .await;
            assert!(r.is_err(), "{bad} must be refused");
        }
        assert!(edge(&ns, &member.id, &coll.id).await.is_none());
    }

    #[tokio::test]
    async fn top_level_permission_is_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        let coll = create(&ns, "collection", "Team", json!({})).await;
        let member = create(&ns, "text", "n", json!({})).await;
        // The compatibility-window shape: the tier at both paths, and a legacy
        // top-level value core does not validate.
        let props = json!({ "permission": "boss", "sync": { "permission": "admin" } });
        ns.create_relationship(&member.id, "member_of", &coll.id, props.clone())
            .await
            .unwrap();
        let stored = edge(&ns, &member.id, &coll.id).await.unwrap();
        assert_eq!(stored["permission"], "boss");
        assert_eq!(stored["sync"]["permission"], "admin");
    }

    /// The sync-path-first read of the tier: both tiers written by the push are
    /// accepted by the declaration, so the local edge and the wire agree.
    #[tokio::test]
    async fn edge_written_at_both_paths_reads_back_from_the_sync_path_first() {
        use nodespace_sync::push::postgrest::MemberPermission;
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        let coll = create(&ns, "collection", "Team", json!({})).await;
        for tier in PERMISSION_TIERS {
            let member = create(&ns, "text", "n", json!({})).await;
            let props = json!({ "permission": tier, "sync": { "permission": tier } });
            ns.create_relationship(&member.id, "member_of", &coll.id, props)
                .await
                .unwrap();
            let stored = edge(&ns, &member.id, &coll.id).await.unwrap();
            let read = MemberPermission::from_edge_properties(&stored)
                .unwrap()
                .unwrap();
            assert_eq!(read.as_str(), tier);
        }
    }

    // ── The retype of a bound database ────────────────────────────────────────

    const TENANT: &str = "tenant_test";

    async fn bound_service(dir: &std::path::Path) -> Arc<NodeService> {
        let ns = node_service(dir).await;
        crate::sync_settings::set_bound_tenant(&ns, TENANT, "")
            .await
            .unwrap();
        ns
    }

    fn state_in(dir: &std::path::Path) -> Arc<Mutex<SyncStateManager>> {
        Arc::new(Mutex::new(
            SyncStateManager::load(dir.join("state.json")).unwrap(),
        ))
    }

    async fn type_of(ns: &NodeService, id: &str) -> String {
        ns.get_node(id).await.unwrap().unwrap().node_type
    }

    async fn local_versions(ns: &NodeService, ids: &[&str]) -> HashMap<String, u64> {
        let mut out = HashMap::new();
        for id in ids {
            let v = ns.get_node(id).await.unwrap().unwrap().version;
            out.insert((*id).to_string(), v as u64);
        }
        out
    }

    /// A pass retypes every collection and the bound person, and a second pass finds
    /// nothing. Contacts and the seeded person keep `person`.
    #[tokio::test]
    async fn normalize_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let ns = bound_service(dir.path()).await;
        let state = state_in(dir.path());
        let a = create(&ns, "collection", "A", json!({})).await;
        let b = create(&ns, "collection", "B", json!({ "description": "kept" })).await;
        let bound = create(&ns, "person", "", json!({ "first_name": "Ada" })).await;
        let contact = create(&ns, "person", "", json!({ "first_name": "Contact" })).await;
        let note = create(&ns, "text", "a note", json!({})).await;
        state.lock().await.set_bound_person_id(&bound.id, "uid-1");

        let first = normalize(&ns, &state).await.unwrap();
        assert_eq!(
            first,
            Normalized {
                unbound: false,
                collections: 2,
                person: true,
                failed: 0
            }
        );
        for id in [&a.id, &b.id] {
            assert_eq!(type_of(&ns, id).await, SYNC_COLLECTION_TYPE);
        }
        assert_eq!(type_of(&ns, &bound.id).await, SYNC_PERSON_TYPE);
        assert_eq!(type_of(&ns, &contact.id).await, "person");
        assert_eq!(type_of(&ns, &note.id).await, "text");
        let b_after = ns.get_node(&b.id).await.unwrap().unwrap();
        assert_eq!(b_after.properties["collection"]["description"], "kept");
        assert_eq!(b_after.content, "B");
        assert_eq!(b_after.version, b.version + 1, "one version, no more");

        let second = normalize(&ns, &state).await.unwrap();
        assert_eq!(
            second,
            Normalized {
                unbound: false,
                collections: 0,
                person: false,
                failed: 0
            }
        );
        assert_eq!(
            ns.get_node(&b.id).await.unwrap().unwrap().version,
            b.version + 1,
            "the second pass writes nothing"
        );
    }

    /// A pass cut short (a crash after some nodes) leaves the rest as they were, and
    /// the next pass finishes them: each node is its own write and a retyped node is
    /// not found again.
    #[tokio::test]
    async fn normalize_resumes_after_a_partial_pass() {
        let dir = tempfile::tempdir().unwrap();
        let ns = bound_service(dir.path()).await;
        let state = state_in(dir.path());
        let mut ids = Vec::new();
        for i in 0..5 {
            ids.push(
                create(&ns, "collection", &format!("C{i}"), json!({}))
                    .await
                    .id,
            );
        }
        ensure_schemas(&ns).await.unwrap();
        // The crash: two of the five were retyped.
        for id in &ids[..2] {
            retype_node(&ns, &state, id, COLLECTION, SYNC_COLLECTION_TYPE)
                .await
                .unwrap()
                .unwrap();
        }
        let report = normalize(&ns, &state).await.unwrap();
        assert_eq!(report.collections, 3, "only the rest is retyped");
        for id in &ids {
            assert_eq!(type_of(&ns, id).await, SYNC_COLLECTION_TYPE);
        }
    }

    /// A database that is not bound is left exactly as it is: no schema, no retype.
    #[tokio::test]
    async fn normalize_never_touches_an_unbound_database() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        let state = state_in(dir.path());
        let c = create(&ns, "collection", "Mine", json!({})).await;
        let p = create(&ns, "person", "", json!({})).await;
        state.lock().await.set_bound_person_id(&p.id, "uid");

        let report = normalize(&ns, &state).await.unwrap();
        assert!(report.unbound);
        assert_eq!(report.collections, 0);
        assert_eq!(type_of(&ns, &c.id).await, "collection");
        assert_eq!(type_of(&ns, &p.id).await, "person");
        for name in [SYNC_PERSON_TYPE, SYNC_COLLECTION_TYPE] {
            assert!(
                ns.get_node(name).await.unwrap().is_none(),
                "no {name} schema"
            );
        }
        assert_eq!(
            c.version,
            ns.get_node(&c.id).await.unwrap().unwrap().version
        );
    }

    /// The retired default collection, a built-in item and the member's seeded person
    /// are never retyped; neither is a person that is not the bound one.
    #[tokio::test]
    async fn normalize_leaves_the_default_collection_built_ins_and_the_seed() {
        let dir = tempfile::tempdir().unwrap();
        let ns = bound_service(dir.path()).await;
        let state = state_in(dir.path());
        let legacy = Node::new_with_id(
            nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID.to_string(),
            "collection".into(),
            "Default Collection".into(),
            json!({}),
        );
        ns.create_node(legacy).await.unwrap();
        let built_in = create(&ns, "collection", "Seeded", json!({ "_seed": { "k": 1 } })).await;
        let seed = create(&ns, "person", "", json!({ "first_name": "Seed" })).await;
        let real = create(&ns, "collection", "Real", json!({})).await;
        state.lock().await.set_bind_record("ws", Some(&seed.id));

        let report = normalize(&ns, &state).await.unwrap();
        assert_eq!(report.collections, 1);
        assert!(!report.person, "no bound person");
        assert_eq!(
            type_of(&ns, nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID).await,
            "collection"
        );
        assert_eq!(type_of(&ns, &built_in.id).await, "collection");
        assert_eq!(type_of(&ns, &seed.id).await, "person");
        assert_eq!(type_of(&ns, &real.id).await, SYNC_COLLECTION_TYPE);
    }

    /// The retype of a node the cloud already holds must not make it a push
    /// candidate: it is recorded as converged at the version the retype lands on. A
    /// node with an edit still to push, and one never pushed, stay candidates.
    #[tokio::test]
    async fn retype_alone_is_not_a_push_candidate() {
        let dir = tempfile::tempdir().unwrap();
        let ns = bound_service(dir.path()).await;
        let state = state_in(dir.path());
        let synced = create(&ns, "collection", "Synced", json!({})).await;
        let edited = create(&ns, "collection", "Edited", json!({})).await;
        let fresh = create(&ns, "collection", "Fresh", json!({})).await;
        {
            let mut st = state.lock().await;
            st.mark_synced(&synced.id, synced.version as u64);
            // Pushed at its creation version, then edited here: an edit is owed.
            st.mark_synced(&edited.id, edited.version as u64);
        }
        ns.update_node(
            &edited.id,
            edited.version,
            NodeUpdate::new().with_content("Edited again".into()),
        )
        .await
        .unwrap();
        let ids = [synced.id.as_str(), edited.id.as_str(), fresh.id.as_str()];
        assert_eq!(
            {
                let mut u = state
                    .lock()
                    .await
                    .find_unsynced_nodes(&local_versions(&ns, &ids).await);
                u.sort();
                u
            },
            {
                let mut e = vec![edited.id.clone(), fresh.id.clone()];
                e.sort();
                e
            },
            "before the retype"
        );

        normalize(&ns, &state).await.unwrap();

        let mut unsynced = state
            .lock()
            .await
            .find_unsynced_nodes(&local_versions(&ns, &ids).await);
        unsynced.sort();
        let mut expect = vec![edited.id.clone(), fresh.id.clone()];
        expect.sort();
        assert_eq!(
            unsynced, expect,
            "the retyped synced node is not a candidate; the owed edit and the unpushed node are"
        );
        // And a later edit of the retyped node is found again.
        let now = ns.get_node(&synced.id).await.unwrap().unwrap();
        ns.update_node(
            &synced.id,
            now.version,
            NodeUpdate::new().with_content("Renamed".into()),
        )
        .await
        .unwrap();
        assert!(state
            .lock()
            .await
            .find_unsynced_nodes(&local_versions(&ns, &ids).await)
            .contains(&synced.id));
    }

    /// The first push of a plain collection is preceded by its retype, but only for a
    /// typed workspace, a bound database, a collection this device never pushed.
    #[tokio::test]
    async fn plain_collection_is_retyped_before_first_push() {
        let dir = tempfile::tempdir().unwrap();
        let ns = bound_service(dir.path()).await;
        let state = state_in(dir.path());
        let fresh = create(&ns, "collection", "New", json!({})).await;
        let pushed = create(&ns, "collection", "Pushed", json!({})).await;
        let note = create(&ns, "text", "n", json!({})).await;
        state.lock().await.mark_synced(&pushed.id, 1);
        let retype = |level: i64| RetypeBeforePush {
            local: ns.clone(),
            sync_state: state.clone(),
            typed_wire: TypedWire::with_level(level),
        };

        // A workspace that does not report the type family: nothing happens, and the
        // subtype's schema is not even created.
        assert!(retype(0).apply(&fresh).await.is_none());
        assert_eq!(type_of(&ns, &fresh.id).await, "collection");
        assert!(ns.get_node(SYNC_COLLECTION_TYPE).await.unwrap().is_none());

        assert!(retype(1).apply(&pushed).await.is_none(), "already pushed");
        assert!(retype(1).apply(&note).await.is_none(), "not a collection");
        let retyped = retype(1).apply(&fresh).await.expect("retyped");
        assert_eq!(retyped.node_type, SYNC_COLLECTION_TYPE);
        assert_eq!(retyped.version, fresh.version + 1);
        assert_eq!(type_of(&ns, &fresh.id).await, SYNC_COLLECTION_TYPE);
        assert_eq!(type_of(&ns, &pushed.id).await, "collection");
        // Once retyped it is not retyped again.
        assert!(retype(1).apply(&retyped).await.is_none());
    }

    #[tokio::test]
    async fn retype_before_push_does_nothing_in_an_unbound_database() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        let state = state_in(dir.path());
        let c = create(&ns, "collection", "Local", json!({})).await;
        let retype = RetypeBeforePush {
            local: ns.clone(),
            sync_state: state,
            typed_wire: TypedWire::with_level(1),
        };
        assert!(retype.apply(&c).await.is_none());
        assert_eq!(type_of(&ns, &c.id).await, "collection");
        assert!(ns.get_node(SYNC_COLLECTION_TYPE).await.unwrap().is_none());
    }

    /// The type a cloud row is applied under.
    #[tokio::test]
    async fn cloud_rows_are_applied_up_to_the_subtype() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;

        // A database that holds no subtype yet applies a plain cloud collection as it is.
        assert_eq!(
            local_type_for_cloud(&ns, "collection", None).await.unwrap(),
            "collection"
        );
        assert!(ns.get_node(SYNC_COLLECTION_TYPE).await.unwrap().is_none());
        // A cloud sync-collection row creates the schemas first, then keeps its type.
        assert_eq!(
            local_type_for_cloud(&ns, "sync-collection", None)
                .await
                .unwrap(),
            "sync-collection"
        );
        assert!(ns.get_node(SYNC_COLLECTION_TYPE).await.unwrap().is_some());
        // With the subtype in place a plain cloud collection is applied up.
        assert_eq!(
            local_type_for_cloud(&ns, "collection", None).await.unwrap(),
            "sync-collection"
        );
        // A person row stays a sync-person only where it already is one.
        assert_eq!(
            local_type_for_cloud(&ns, "person", Some("sync-person"))
                .await
                .unwrap(),
            "sync-person"
        );
        assert_eq!(
            local_type_for_cloud(&ns, "person", Some("person"))
                .await
                .unwrap(),
            "person"
        );
        assert_eq!(
            local_type_for_cloud(&ns, "person", None).await.unwrap(),
            "person"
        );
        assert_eq!(
            local_type_for_cloud(&ns, "text", None).await.unwrap(),
            "text"
        );
    }

    /// The legacy restriction flag in a collection's `collection` bucket (a row written
    /// before the flag left the design) is not the subtype's business: its validator
    /// reads only its own bucket, so a `sync-collection` carrying the key there is
    /// accepted, and the same key in the subtype's own bucket is still refused. (Core's
    /// own `collection` schema refuses the key on every write, so no such row can be
    /// made locally; the validator must not be the second place that refuses it.)
    #[test]
    fn legacy_flag_in_the_collection_bucket_is_not_refused_by_the_subtype() {
        let b = SyncCollectionBehavior;
        let node = |props: Value| node_of(SYNC_COLLECTION_TYPE, props);
        let legacy = json!({
            "collection": { "restrictedToMembers": true, "description": "d" },
            "sync-collection": { "owner_person_id": "p-1" },
        });
        assert!(b.validate(&node(legacy)).is_ok());
        assert!(b
            .validate(&node(
                json!({ "collection": { "restrictedToMembers": true } })
            ))
            .is_ok());
        assert!(b
            .validate(&node(
                json!({ "sync-collection": { "restrictedToMembers": true } })
            ))
            .is_err());
    }

    /// The subtypes' schemas are device-local scaffolding like the settings schema:
    /// the push sweep, the apply path and the built-in policy all key on this list.
    #[test]
    fn the_subtype_schemas_are_device_local() {
        for name in [SYNC_PERSON_TYPE, SYNC_COLLECTION_TYPE] {
            assert!(nodespace_sync::device_local::is_extension_schema_id(name));
        }
    }

    /// A database in the shape the previous version left: plain collections, content
    /// filed into them, a person edge carrying the tier at the top level, a bound
    /// person. Opened by this version, the types are the only thing that changes.
    #[tokio::test]
    async fn an_old_database_is_converted_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let ns = bound_service(dir.path()).await;
        let state = state_in(dir.path());
        let team = create(&ns, "collection", "Team", json!({ "description": "d" })).await;
        let side = create(&ns, "collection", "Side", json!({})).await;
        let note = create(&ns, "text", "filed note", json!({})).await;
        let me = create(&ns, "person", "", json!({ "first_name": "Ada" })).await;
        ns.create_relationship(&note.id, "member_of", &team.id, json!({}))
            .await
            .unwrap();
        ns.create_relationship(
            &me.id,
            "member_of",
            &team.id,
            json!({ "permission": "admin" }),
        )
        .await
        .unwrap();
        state.lock().await.set_bound_person_id(&me.id, "uid-1");
        state
            .lock()
            .await
            .mark_synced(&team.id, team.version as u64);
        let note_edge = edge(&ns, &note.id, &team.id).await;
        let person_edge = edge(&ns, &me.id, &team.id).await;
        let note_before = ns.get_node(&note.id).await.unwrap().unwrap();

        let report = normalize(&ns, &state).await.unwrap();
        assert_eq!(
            (report.collections, report.person, report.failed),
            (2, true, 0)
        );

        assert_eq!(type_of(&ns, &team.id).await, SYNC_COLLECTION_TYPE);
        assert_eq!(type_of(&ns, &side.id).await, SYNC_COLLECTION_TYPE);
        assert_eq!(type_of(&ns, &me.id).await, SYNC_PERSON_TYPE);
        let team_after = ns.get_node(&team.id).await.unwrap().unwrap();
        assert_eq!(team_after.content, "Team");
        assert_eq!(team_after.properties["collection"]["description"], "d");
        // Edges are untouched, the top-level tier included.
        assert_eq!(edge(&ns, &note.id, &team.id).await, note_edge);
        assert_eq!(edge(&ns, &me.id, &team.id).await, person_edge);
        assert_eq!(person_edge.as_ref().unwrap()["permission"], "admin");
        // Content nodes are not touched at all.
        let note_after = ns.get_node(&note.id).await.unwrap().unwrap();
        assert_eq!(note_after.version, note_before.version);
        assert_eq!(note_after.modified_at, note_before.modified_at);
        // The note's membership record is still there.
        let membership = ns
            .store()
            .get_relationship_record(&note.id, &team.id, "member_of")
            .await
            .unwrap();
        assert!(membership.is_some());
        // The retype is its own inverse.
        retype_node(&ns, &state, &team.id, SYNC_COLLECTION_TYPE, COLLECTION)
            .await
            .unwrap();
        assert_eq!(type_of(&ns, &team.id).await, "collection");
    }
    /// A node synced by a build that kept no synced content has no base; its retype
    /// records the digest of the row as it was, so the version bump the retype makes is
    /// not read as an edit against a peer's next change.
    #[tokio::test]
    async fn a_retype_of_a_settled_node_records_the_content_it_last_synced() {
        let dir = tempfile::tempdir().unwrap();
        let ns = bound_service(dir.path()).await;
        let state = state_in(dir.path());
        ensure_schemas(&ns).await.unwrap();
        let team = create(&ns, "collection", "Team", json!({})).await;
        let edited = create(&ns, "collection", "Edited", json!({})).await;
        {
            let mut st = state.lock().await;
            st.mark_synced(&team.id, team.version as u64);
            st.mark_synced(&edited.id, edited.version as u64);
        }
        ns.update_node(
            &edited.id,
            edited.version,
            NodeUpdate::new().with_content("Edited again".into()),
        )
        .await
        .unwrap();

        normalize(&ns, &state).await.unwrap();

        let st = state.lock().await;
        assert_eq!(
            st.get_node_state(&team.id)
                .and_then(|n| n.synced_content.clone()),
            Some(nodespace_sync::merge::fingerprint_of_node(&team))
        );
        // A node with an edit still to push has no content in common to record.
        assert!(st
            .get_node_state(&edited.id)
            .is_some_and(|n| n.synced_content.is_none()));
    }

    /// A node that merely carries a subtype's name is not its schema: it is neither
    /// adopted nor written over.
    #[tokio::test]
    async fn a_node_named_like_a_subtype_is_not_adopted_as_its_schema() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        // The service refuses such an id, so the node is written through the store.
        let squatter = Node {
            id: SYNC_COLLECTION_TYPE.to_string(),
            ..Node::new("text".into(), "squatter".into(), json!({}))
        };
        ns.store().create_node(squatter, None, None).await.unwrap();
        assert!(ensure_schemas(&ns).await.is_err());
        assert!(!has_schema(&ns, SYNC_COLLECTION_TYPE).await.unwrap());
        assert_eq!(
            local_type_for_cloud(&ns, "collection", None).await.unwrap(),
            "collection",
            "no schema, so a plain collection is not applied up"
        );
    }
}

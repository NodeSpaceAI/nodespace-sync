//! Where Sync keeps its per-node state (ADR-105), and the Sync field on
//! `member_of` edges (ADR-083 §2).
//!
//! A collection is a `collection`, before and after a database is bound; binding retypes
//! nothing. Sync's state on a collection is one `system` custom field (ADR-112 section 12),
//! declared when the database is taken over ([`declare_state_fields`]) and stored under its
//! bare name in the core type's own bucket:
//!
//! - `owner_person_id` on a collection: the person a private collection belongs
//!   to (`nodespace_sync::node_kinds::OWNER_PERSON_ID`). The cloud reads it.
//!
//! A person carries no Sync state. Which person the database is bound to is held in Sync's
//! own state file, and the cloud reads no per-person marker.
//!
//! - `member_of` edges gain `properties.sync.permission`, the member's tier.
//!
//! A device that ran the version with the `sync-person` and `sync-collection` subtypes
//! holds nodes of those types. [`migrate_legacy_subtypes`] moves each to its core type
//! with the state field and removes the two schemas, so nothing of the subtypes is
//! left and no reader of their names remains.

use std::collections::HashMap;
use std::ops::Not;
use std::sync::Arc;

use nodespace_core::extensions::EdgeFieldDeclaration;
use nodespace_core::models::schema::{
    EdgeField, EnumValue, SchemaField, SchemaFieldType, SchemaProtectionLevel,
};
use nodespace_core::models::{Node, NodeUpdate};
use nodespace_core::services::{NodeService, NodeServiceError};
use nodespace_daemon::DaemonExtensions;
use nodespace_sync::node_kinds::{
    properties_from_legacy_buckets, retire_legacy_buckets, COLLECTION, LEGACY_SYNC_COLLECTION,
    LEGACY_SYNC_PERSON, OWNER_PERSON_ID, PERSON,
};
use nodespace_sync::state::SyncStateManager;
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::sync_settings::SYNC_EXTENSION_ID;

/// The permission tiers a `member_of` edge carries at `properties.sync.permission`:
/// exactly the values the tenant schema accepts.
pub const PERMISSION_TIERS: [&str; 3] = ["admin", "modify", "readOnly"];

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

/// Does this database hold the erased-person schema Sync makes: `None` when no node has its id,
/// `Some(true)` when the node is exactly that schema (named as Sync names it, extending `person`,
/// with no field of its own), and `Some(false)` when something else holds the id (a schema a user
/// made, say), which is then left alone.
async fn holds_erased_person_schema(
    ns: &Arc<NodeService>,
) -> Result<Option<bool>, NodeServiceError> {
    use nodespace_sync::erased_person::LOCAL_TYPE;
    let Some(node) = ns.get_node(LOCAL_TYPE).await? else {
        return Ok(None);
    };
    Ok(Some(
        node.node_type == "schema"
            && node.content == nodespace_sync::erased_person::CLOUD_TYPE
            && node
                .properties
                .get("fields")
                .and_then(|f| f.as_array())
                .is_none_or(|f| f.is_empty())
            && ns
                .type_is_a(LOCAL_TYPE, nodespace_core::models::CoreNodeType::Person)
                .await?,
    ))
}

/// Is this the first failure to declare the erased-person type that `database` has had in this
/// process: each database is told of it once.
fn first_erased_person_failure(database: &str) -> bool {
    static WARNED: std::sync::Mutex<Option<std::collections::HashSet<String>>> =
        std::sync::Mutex::new(None);
    WARNED
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get_or_insert_with(Default::default)
        .insert(database.to_string())
}

/// [`first_erased_person_failure`] for the database `ns` holds, keyed by where it is stored.
fn first_erased_person_failure_of(ns: &Arc<NodeService>) -> bool {
    first_erased_person_failure(&ns.store().path().display().to_string())
}

/// [`ensure_erased_person_schema`] for a caller that must not fail for it (a bind, a session
/// start): a failure is logged, once for each database, and the placeholder row is then set
/// aside as refused when it is pulled.
pub(crate) async fn ensure_erased_person_schema_or_warn(ns: &Arc<NodeService>) {
    if let Err(e) = ensure_erased_person_schema(ns).await {
        if first_erased_person_failure_of(ns) {
            warn!(error = %e, "the erased-person type could not be declared; a placeholder row is set aside until it can");
        }
    }
}

/// Create the type the device holds the erased-person placeholder under (see
/// `nodespace_sync::erased_person`), a kind of `person` with no field of its own, if this
/// database has not got it: without the schema a row of the type is not a person, and cannot
/// be the author of a comment. Run when Sync takes a database over and at each session start of
/// a database it owns.
pub(crate) async fn ensure_erased_person_schema(
    ns: &Arc<NodeService>,
) -> Result<(), NodeServiceError> {
    use nodespace_sync::erased_person::{cloud_type_of, LOCAL_TYPE};
    match holds_erased_person_schema(ns).await? {
        Some(true) => return Ok(()),
        Some(false) => {
            return Err(NodeServiceError::InitializationError(format!(
                "a node other than a schema extending person already holds the id {LOCAL_TYPE}"
            )))
        }
        None => {}
    }
    let _one_at_a_time = DECLARE_LOCK.lock().await;
    if holds_erased_person_schema(ns).await? == Some(true) {
        return Ok(());
    }
    // Core derives the type's id from the name given, as kebab-case: `deleted_person` is
    // `deleted-person`, which is [`LOCAL_TYPE`].
    let params =
        serde_json::json!({ "name": cloud_type_of(LOCAL_TYPE), "extends": PERSON, "fields": [] });
    match nodespace_core::schema::handle_create_schema(ns, params).await {
        Ok(_) => Ok(()),
        Err(_) if holds_erased_person_schema(ns).await? == Some(true) => Ok(()),
        Err(e) => Err(NodeServiceError::InitializationError(format!(
            "create the {LOCAL_TYPE} schema: {e}"
        ))),
    }
}

/// `extensions` with the edge field added.
pub fn register(extensions: DaemonExtensions) -> DaemonExtensions {
    extensions.edge_fields(permission_declaration())
}

/// The field Sync declares at bind, and the core type it lives on: `owner_person_id` on
/// `collection`, a `system` custom field (ADR-112 section 12), so the agent, the UI and the CLI
/// cannot declare, change, remove or write it.
fn state_field_declarations() -> [(&'static str, SchemaField); 1] {
    let owner_person_id = SchemaField {
        name: OWNER_PERSON_ID.to_string(),
        friendly_name: "Owner".to_string(),
        field_type: SchemaFieldType::Text,
        protection: SchemaProtectionLevel::System,
        description: Some(
            "The person a private collection belongs to; empty for a collection open to \
             every member. Maintained by Sync."
                .to_string(),
        ),
        ..SchemaField::default()
    };
    [(COLLECTION, owner_person_id)]
}

/// Serialises declarations: two concurrent first writes would each find the field
/// undeclared and the second would then be refused as a name clash with the first.
pub(crate) static DECLARE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Declare Sync's state field on core's `collection` schema, through
/// core's path for an extension's `system` declarations. Run when Sync takes a database
/// over, before `sync` is added to `required_extensions`: a name the database already
/// declares on the type (a core field, a user's field, a relationship) is refused by
/// core, and the error names it, so the caller reports it and leaves the database
/// unbound. Declaring a field Sync declared before, with the same type, changes nothing.
pub async fn declare_state_fields(ns: &Arc<NodeService>) -> Result<(), NodeServiceError> {
    // Steady state (every session start of a bound database): one read, no lock, no write.
    if state_fields_declared(ns).await? {
        return Ok(());
    }
    let _one_at_a_time = DECLARE_LOCK.lock().await;
    // Read the schema first, so a clash is reported before anything is declared.
    check_state_fields(ns).await?;
    for (schema, field) in state_field_declarations() {
        let name = field.name.clone();
        nodespace_core::schema::declare_system_custom_fields(ns, schema, vec![field])
            .await
            .map_err(|e| {
                NodeServiceError::InitializationError(format!(
                    "Sync cannot take this database over: declaring '{name}' on '{schema}' was \
                     refused: {e}"
                ))
            })?;
    }
    Ok(())
}

/// Is Sync's state field declared as Sync's own `system` field already?
async fn state_fields_declared(ns: &Arc<NodeService>) -> Result<bool, NodeServiceError> {
    for (schema_id, field) in state_field_declarations() {
        let Some(schema) = ns.get_schema_node(schema_id).await? else {
            return Ok(false);
        };
        let ours = schema.custom_fields.iter().any(|f| {
            f.name == field.name
                && f.protection == SchemaProtectionLevel::System
                && f.field_type == field.field_type
        });
        if !ours {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Does the core schema already declare Sync's name as something other than Sync's own
/// `system` field? Reads the schema and changes nothing; the error names the clash.
pub async fn check_state_fields(ns: &Arc<NodeService>) -> Result<(), NodeServiceError> {
    let mut clashes = Vec::new();
    for (schema_id, field) in state_field_declarations() {
        let Some(schema) = ns.get_schema_node(schema_id).await? else {
            continue;
        };
        let ours = |f: &&SchemaField| {
            f.name == field.name
                && f.protection == SchemaProtectionLevel::System
                && f.field_type == field.field_type
        };
        let taken = schema.fields.iter().any(|f| f.name == field.name)
            || schema
                .custom_fields
                .iter()
                .any(|f| f.name == field.name && ours(&f).not());
        if taken {
            clashes.push(format!("'{}' on '{schema_id}'", field.name));
        }
    }
    if clashes.is_empty() {
        Ok(())
    } else {
        Err(NodeServiceError::InitializationError(format!(
            "Sync cannot take this database over: {} already declared (not by Sync); nothing was declared",
            clashes.join(" and ")
        )))
    }
}

/// Test databases: the fields a test's nodes carry that a bare core type does not declare
/// (core takes only the fields a type declares, ADR-112), added the way a user adds a field.
#[cfg(test)]
pub(crate) async fn declare_test_fields(ns: &Arc<NodeService>) {
    for (schema, name, field_type) in [
        ("text", "mine", "boolean"),
        ("text", "flag", "text"),
        ("text", "mood", "text"),
        ("date", "note", "text"),
        ("task", "stage", "text"),
        ("task", "deadline", "text"),
    ] {
        nodespace_core::schema::handle_update_schema(
            ns,
            serde_json::json!({
                "schema_id": schema,
                "add_fields": [{ "name": name, "type": field_type }]
            }),
        )
        .await
        .unwrap_or_else(|e| panic!("declare {schema}.{name}: {e}"));
    }
}

/// Test databases for code that is not about the `system` guard: the Sync field declared
/// as an ordinary (`user`) field, so a fixture node can carry it. The tests of the guard and
/// of the bind use `declare_state_fields`, which declares it `system`.
#[cfg(test)]
pub(crate) async fn declare_state_fixture(ns: &Arc<NodeService>) {
    for (schema, name) in [("collection", OWNER_PERSON_ID)] {
        nodespace_core::schema::handle_update_schema(
            ns,
            serde_json::json!({
                "schema_id": schema,
                "add_fields": [{ "name": name, "type": "text" }]
            }),
        )
        .await
        .unwrap_or_else(|e| panic!("declare {schema}.{name}: {e}"));
    }
}

/// Remove the state field the legacy subtype `legacy` declared on itself, so the core type
/// can declare it (core refuses a name a schema further down the chain declares).
pub(crate) async fn drop_subtype_state_field(
    ns: &Arc<NodeService>,
    legacy: &str,
) -> Result<(), NodeServiceError> {
    // Only the collection's field is declared by a core type now; a `sync-person` schema keeps
    // its own copy until the schema is removed.
    if legacy == LEGACY_SYNC_PERSON {
        return Ok(());
    }
    let field = OWNER_PERSON_ID;
    let declared = ns
        .get_schema_node(legacy)
        .await?
        .is_some_and(|schema| schema.fields.iter().any(|f| f.name == field));
    if !declared {
        return Ok(());
    }
    nodespace_core::schema::handle_update_schema(
        ns,
        serde_json::json!({ "schema_id": legacy, "remove_fields": [field], "force": true }),
    )
    .await
    .map(|_| ())
    .map_err(|e| {
        NodeServiceError::InitializationError(format!(
            "cannot remove '{field}' from the legacy schema '{legacy}': {e}"
        ))
    })
}

/// Make a database that Sync already owns ready for this build, at the start of a session:
/// the settings subtype's schema gains the fields it lacks, Sync's two state fields are
/// declared on `collection` (a database bound by an earlier build never had
/// it, and the first-write path only declares for a database it takes over), the values
/// the build before ADR-112 stored under the prefixed keys move to the bare ones, and a
/// database from the subtype version is moved to core's types. A database Sync has not taken
/// over is left alone: its first Sync write does all of it. An `Err` means the database
/// cannot be used by this build (for example a name clash) and the caller must say so.
pub async fn prepare_database(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) -> Result<Migrated, NodeServiceError> {
    // Converting an older database's Sync state changes no one's content: the nodes keep
    // the authors they had.
    let ns = &crate::write_author::as_the_daemon(ns);
    let owned = ns
        .get_node(nodespace_sync::device_local::SETTINGS_NODE_ID)
        .await?
        .is_some_and(|n| n.node_type == crate::sync_settings::SYNC_SETTINGS_TYPE);
    if !owned {
        return migrate_legacy_subtypes(ns, sync_state).await;
    }
    crate::sync_settings::ensure_schema(ns).await?;
    ensure_erased_person_schema_or_warn(ns).await;
    check_state_fields(ns).await?;
    for subtype in [LEGACY_SYNC_COLLECTION, LEGACY_SYNC_PERSON] {
        drop_subtype_state_field(ns, subtype).await?;
    }
    declare_state_fields(ns).await?;
    let mut report = migrate_legacy_subtypes(ns, sync_state).await?;
    let moved = migrate_prefixed_state(ns, sync_state).await?;
    report.prefixed_moved = moved.0;
    report.failed += moved.1;
    Ok(report)
}

/// Move the value a node holds under a prefixed key (the build before ADR-112) to the bare
/// key, inside core's scope for `system` fields, and retire the prefixed key. Returns
/// `(moved, failed)`; a node that fails is tried again at the next session.
async fn migrate_prefixed_state(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) -> Result<(usize, usize), NodeServiceError> {
    let (mut moved, mut failed) = (0, 0);
    for ty in [COLLECTION] {
        for node in ns.query_nodes_by_type(ty, true).await? {
            if !nodespace_sync::node_kinds::holds_prefixed_state(&node.properties) {
                continue;
            }
            match convert_node(ns, sync_state, &node.id, ty, ty).await {
                Ok(Some(_)) => moved += 1,
                Ok(None) => {}
                Err(e) => {
                    warn!(node_id = %node.id, error = %e, "could not move a node's Sync state to the bare key; it is tried again next session");
                    failed += 1;
                }
            }
        }
    }
    if moved > 0 {
        info!(moved, "moved Sync's person and collection state from the prefixed keys to the declared fields");
    }
    Ok((moved, failed))
}

/// How many times a conversion re-reads a node after losing the optimistic version
/// check to a concurrent writer.
const CONVERT_ATTEMPTS: usize = 4;

/// What one [`migrate_legacy_subtypes`] pass did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Migrated {
    /// Nodes moved from `sync-collection` to `collection`.
    pub collections: usize,
    /// Nodes moved from `sync-person` to `person`.
    pub persons: usize,
    /// Legacy schemas removed.
    pub schemas_removed: usize,
    /// Nodes whose state moved from a prefixed key to the declared field.
    pub prefixed_moved: usize,
    /// Nodes or schemas that could not be moved this pass; the next session tries again.
    pub failed: usize,
}

/// Move node `id` from the legacy type `from` to its core type `to`, carrying the
/// subtype bucket's field to its state field and changing nothing else.
///
/// Returns the node as written, or `None` when it is gone or is no longer a `from` node
/// (a pass that already ran, or a concurrent one): so a pass is idempotent and a crash
/// between two nodes loses nothing, the next pass finds the rest by their type.
///
/// A node the cloud already holds with the content it has here, and that has no edit or
/// move waiting to be pushed, is recorded as converged at the version the write lands
/// on, after the write: the content fingerprint reads the state field as the
/// workspace's bucket field, so the write changes no digest, and the push sweep, which
/// selects by version, would otherwise send every converted node again. A crash between
/// the write and the record leaves the node unmarked, and the sweep then finds the cloud
/// row equal in content and writes nothing, so the only cost is one read. The record is
/// never made before the write: it would hide an edit made in between.
async fn convert_node(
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
        let mut properties = properties_from_legacy_buckets(&node.properties).into_owned();
        retire_legacy_buckets(&node.properties, &mut properties);
        let update = NodeUpdate {
            properties: Some(properties),
            ..NodeUpdate::new().with_node_type(to.to_string())
        };
        match ns
            .maintaining_system_fields(ns.update_node(id, node.version, update))
            .await
        {
            Ok(updated) => {
                if settled {
                    let mut st = sync_state.lock().await;
                    st.mark_converged(id, updated.version.max(0) as u64);
                    // A node synced before this device kept the content it last synced
                    // has no base, and the version bump would then read as a local edit
                    // against a peer's next change. It is unedited (it is settled), and
                    // the digest ignores the conversion, so the digest of the row as it
                    // was is its base.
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
            Err(NodeServiceError::VersionConflict { .. }) if attempt < CONVERT_ATTEMPTS => {
                attempt += 1;
            }
            Err(e) => return Err(e),
        }
    }
}

/// The node type core gives a schema node.
const SCHEMA_NODE_TYPE: &str = "schema";

/// Does the database hold the schema `name`: a node of that id that is a schema?
async fn has_schema(ns: &Arc<NodeService>, name: &str) -> Result<bool, NodeServiceError> {
    Ok(ns
        .get_node(name)
        .await?
        .is_some_and(|n| n.node_type == SCHEMA_NODE_TYPE))
}

/// Does a schema other than `legacy` extend it (a user-defined subtype)? Its nodes are of
/// a type that extends the legacy one, so deleting `legacy` would orphan them.
async fn has_dependent_schema(
    ns: &Arc<NodeService>,
    legacy: &str,
) -> Result<bool, NodeServiceError> {
    for schema in ns.query_nodes_by_type(SCHEMA_NODE_TYPE, true).await? {
        if schema.id == legacy {
            continue;
        }
        if ns
            .get_schema_node(&schema.id)
            .await?
            .is_some_and(|s| s.extends.as_deref() == Some(legacy))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Move a database that ran the subtype version to core's types: every `sync-collection`
/// becomes a `collection` and every `sync-person` a `person`, each keeping the field of
/// its subtype bucket as the state field; then the two legacy schemas are removed.
///
/// Called when the daemon starts (for its default database) and at the start of every
/// session (for the database the session syncs). Idempotent and resumable:
/// each node is its own write, a converted node is not found again, and a schema is
/// removed only when no node of its type is left (so a pass cut short, or a node that
/// could not be converted, never leaves a node of a type with no schema). A database
/// that never held the subtypes costs two queries and changes nothing.
pub async fn migrate_legacy_subtypes(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) -> Result<Migrated, NodeServiceError> {
    let mut report = Migrated::default();
    let mut declared = false;
    for (legacy, core) in [
        (LEGACY_SYNC_COLLECTION, COLLECTION),
        (LEGACY_SYNC_PERSON, PERSON),
    ] {
        if !has_schema(ns, legacy).await? {
            continue;
        }
        // The moved nodes carry the fields: a database that ran the subtype version
        // declared neither on the core type, and core refuses an undeclared key. The
        // subtypes declared their own copy of the field, which core refuses a second
        // declaration of up the chain, so those copies go first: the stored values stay
        // and are moved to the core type's field below.
        if !declared {
            // Check first, then drop, then declare: a clash on the core types must not cost
            // the subtypes their copy of the field.
            check_state_fields(ns).await?;
            for subtype in [LEGACY_SYNC_COLLECTION, LEGACY_SYNC_PERSON] {
                drop_subtype_state_field(ns, subtype).await?;
            }
            declare_state_fields(ns).await?;
            declared = true;
        }
        let mut remaining = 0usize;
        for node in ns.query_nodes_by_type(legacy, true).await? {
            if node.node_type != legacy {
                continue;
            }
            match convert_node(ns, sync_state, &node.id, legacy, core).await {
                Ok(Some(_)) if legacy == LEGACY_SYNC_COLLECTION => report.collections += 1,
                Ok(Some(_)) => report.persons += 1,
                Ok(None) => {}
                Err(e) => {
                    warn!(node_id = %node.id, error = %e, legacy, "could not move a node of a removed Sync subtype to its core type; it is tried again next session");
                    report.failed += 1;
                    remaining += 1;
                }
            }
        }
        if remaining > 0 || has_dependent_schema(ns, legacy).await? {
            continue;
        }
        // Every node is converted, so the schema describes nothing: remove it, so the
        // Types and Views list shows no second kind of person or collection.
        match ns.get_node(legacy).await? {
            Some(schema) if schema.node_type == SCHEMA_NODE_TYPE => {
                match ns.delete_node(legacy, schema.version).await {
                    Ok(_) => report.schemas_removed += 1,
                    Err(e) => {
                        warn!(schema = legacy, error = %e, "could not remove a Sync subtype's schema; it is tried again next session");
                        report.failed += 1;
                    }
                }
            }
            _ => {}
        }
    }
    if report.collections + report.persons + report.schemas_removed > 0 {
        if let Err(e) = sync_state.lock().await.save() {
            warn!(error = %e, "could not save the sync state after the move; the push sweep reads the cloud before it writes");
        }
        info!(
            collections = report.collections,
            persons = report.persons,
            schemas = report.schemas_removed,
            "moved the database from the Sync subtypes to core's person and collection"
        );
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync_settings::daemon_extensions;
    use nodespace_core::SqliteStore;
    use nodespace_sync::node_kinds::{owner_person_id_of, with_owner_person_id, OWNER_PERSON_ID};
    use serde_json::{json, Value};

    async fn node_service(dir: &std::path::Path) -> Arc<NodeService> {
        let mut store = Arc::new(SqliteStore::new(dir.join("db")).await.unwrap());
        Arc::new(
            NodeService::new_with_extensions(&mut store, daemon_extensions().data())
                .await
                .unwrap(),
        )
    }

    async fn create(ns: &NodeService, node_type: &str, content: &str, props: Value) -> Node {
        // A fixture node may carry Sync's `system` fields: written as Sync writes them.
        let id = ns
            .maintaining_system_fields(ns.create_node(Node::new(
                node_type.into(),
                content.into(),
                props,
            )))
            .await
            .unwrap();
        ns.get_node(&id).await.unwrap().unwrap()
    }

    async fn edge(ns: &NodeService, member: &str, collection: &str) -> Option<Value> {
        ns.store()
            .get_relationship_record(member, collection, "member_of")
            .await
            .unwrap()
            .map(|r| r.properties)
    }

    /// The daemon's extensions pass core's startup check and register the settings
    /// subtype only: the person and collection subtypes are gone.
    #[test]
    fn extensions_check_passes_and_registers_no_person_or_collection_subtype() {
        let extensions = daemon_extensions();
        extensions
            .check()
            .expect("the daemon's extensions are valid");
        extensions
            .data()
            .check()
            .expect("the data extensions are valid");
        let registry = extensions.data().behavior_registry().unwrap();
        assert!(registry.get("sync-database-settings").is_some());
        for gone in ["sync-person", "sync-collection"] {
            assert!(registry.get(gone).is_none(), "{gone} is not registered");
        }
    }

    /// Core keeps `owner_person_id` on a `collection` node in the core type's bucket and lists
    /// the person and the collection under their core type.
    #[tokio::test]
    async fn core_stores_the_declared_state_fields_on_its_own_types() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        declare_state_fields(&ns).await.unwrap();
        let person = create(
            &ns,
            "person",
            "",
            json!({ "person": { "first_name": "Ada" } }),
        )
        .await;
        let coll = create(
            &ns,
            "collection",
            "Mine",
            json!({ "collection": { OWNER_PERSON_ID: person.id } }),
        )
        .await;
        assert_eq!(person.node_type, "person");
        assert_eq!(coll.node_type, "collection");
        assert_eq!(
            owner_person_id_of(&coll.properties),
            Some(person.id.as_str())
        );
        assert_eq!(person.properties["person"]["first_name"], "Ada");
        let people: Vec<String> = ns
            .query_nodes_by_type("person", false)
            .await
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect();
        assert!(people.contains(&person.id));
        let colls: Vec<String> = ns
            .query_nodes_by_type("collection", false)
            .await
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect();
        assert!(colls.contains(&coll.id));
        // No second type exists in the database for either kind.
        for name in ["sync-person", "sync-collection"] {
            assert!(
                ns.get_node(name).await.unwrap().is_none(),
                "no {name} schema"
            );
        }
    }

    /// The vocabulary is held by Sync's own writer: an empty owner is refused, and what it
    /// writes core stores as given.
    #[tokio::test]
    async fn sync_writers_refuse_a_value_outside_the_vocabulary() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        declare_state_fields(&ns).await.unwrap();
        let coll = create(&ns, "collection", "Mine", json!({})).await;
        for bad in ["", "  "] {
            assert!(with_owner_person_id(&json!({}), bad).is_err(), "{bad:?}");
        }
        let props = with_owner_person_id(&coll.properties, "p-1").unwrap();
        let updated = ns
            .maintaining_system_fields(ns.update_node(
                &coll.id,
                coll.version,
                NodeUpdate {
                    properties: Some(props),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
        assert_eq!(owner_person_id_of(&updated.properties), Some("p-1"));
        assert_eq!(updated.node_type, "collection");
    }

    /// A database as it is at a fresh start: neither schema declares a Sync field.
    #[tokio::test]
    async fn a_fresh_database_declares_no_sync_field() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        for schema in ["person", "collection"] {
            let node = ns.get_schema_node(schema).await.unwrap().unwrap();
            assert!(
                node.fields
                    .iter()
                    .chain(node.custom_fields.iter())
                    .all(|f| f.name != "auth_status" && f.name != OWNER_PERSON_ID),
                "{schema} declares no Sync field before a bind"
            );
        }
    }

    /// Declaring puts `owner_person_id` on collection in `custom_fields` as a `system` field,
    /// and nothing at all on person; declaring again is a no-op. The declared field's value is
    /// written only through core's path for `system` fields: a user-facing write of it is
    /// refused, the maintaining path lands it.
    #[tokio::test]
    async fn declaring_the_state_field_makes_one_system_custom_field_only_sync_writes() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        declare_state_fields(&ns).await.unwrap();
        declare_state_fields(&ns).await.unwrap();

        let person = ns.get_schema_node("person").await.unwrap().unwrap();
        assert!(
            person.custom_fields.is_empty(),
            "a person declares nothing of Sync's: {:?}",
            person.custom_fields
        );
        let coll = ns.get_schema_node("collection").await.unwrap().unwrap();
        let owner: Vec<_> = coll
            .custom_fields
            .iter()
            .filter(|f| f.name == OWNER_PERSON_ID)
            .collect();
        assert_eq!(owner.len(), 1);
        assert_eq!(owner[0].protection, SchemaProtectionLevel::System);
        assert!(
            coll.fields.iter().all(|f| f.name != OWNER_PERSON_ID),
            "not in the core field list"
        );

        // A user-facing write of the value is refused.
        let plain = create(&ns, "collection", "Mine", json!({})).await;
        let refused = ns
            .update_node(
                &plain.id,
                plain.version,
                NodeUpdate::new()
                    .with_properties(json!({ "collection": { OWNER_PERSON_ID: "p-1" } })),
            )
            .await
            .expect_err("a user-facing update of a system field is refused");
        assert!(refused.to_string().contains(OWNER_PERSON_ID), "{refused}");

        // Sync's own write lands, under the bare name in the core bucket.
        let updated = ns
            .maintaining_system_fields(
                ns.update_node(
                    &plain.id,
                    plain.version,
                    NodeUpdate::new()
                        .with_properties(json!({ "collection": { OWNER_PERSON_ID: "p-1" } })),
                ),
            )
            .await
            .unwrap();
        assert_eq!(updated.properties["collection"][OWNER_PERSON_ID], "p-1");
        assert_eq!(owner_person_id_of(&updated.properties), Some("p-1"));
        // A person's `auth_status` is no field of any type: even Sync's own path refuses it.
        let bad = ns
            .maintaining_system_fields(ns.create_node(Node::new(
                "person".into(),
                String::new(),
                json!({ "person": { "auth_status": "bound" } }),
            )))
            .await;
        assert!(bad.is_err(), "no person field named auth_status exists");
    }

    /// A database an earlier build already bound: the settings schema lacks `db_stamp` and
    /// `db_generation`, the collection declares nothing, and a collection holds its state under
    /// the prefixed key. The session start makes it ready: the missing fields are added (so the
    /// stamp and generation write instead of failing), the state field is declared, and the
    /// prefixed value moves to the bare key. The person gets no declaration.
    #[tokio::test]
    async fn a_database_bound_by_an_earlier_build_is_made_ready_at_the_session_start() {
        use crate::sync_settings::{
            get_db_generation, get_db_stamp, set_db_generation, set_db_stamp, SYNC_SETTINGS_TYPE,
        };
        use nodespace_sync::device_local::SETTINGS_NODE_ID;
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        let state = state_in(dir.path());
        // The settings subtype as the earlier build created it: four fields.
        nodespace_core::schema::handle_create_schema(
            &ns,
            json!({
                "name": SYNC_SETTINGS_TYPE,
                "extends": "database-settings",
                "fields": [
                    { "name": "sync_enabled", "type": "boolean", "protection": "user", "indexed": false },
                    { "name": "auth_status", "type": "text", "protection": "user", "indexed": false },
                    { "name": "bound_tenant_schema", "type": "text", "protection": "user", "indexed": false },
                    { "name": "bound_tenant_collection", "type": "text", "protection": "user", "indexed": false }
                ]
            }),
        )
        .await
        .unwrap();
        let settings = ns.get_node(SETTINGS_NODE_ID).await.unwrap().unwrap();
        ns.update_node(
            SETTINGS_NODE_ID,
            settings.version,
            NodeUpdate::new()
                .with_node_type(SYNC_SETTINGS_TYPE.to_string())
                .with_properties(json!({ "required_extensions": ["sync"], "sync_enabled": true })),
        )
        .await
        .unwrap();
        // Its person and collection hold the state under the prefixed keys, as the earlier
        // core accepted them (written beneath validation, as that build's store held them).
        let person = create(
            &ns,
            "person",
            "",
            json!({ "person": { "first_name": "Ada" } }),
        )
        .await;
        let coll = create(&ns, "collection", "Mine", json!({})).await;
        for (node, bucket, key, value) in [(&coll, "collection", "plugin:owner_person_id", "p-1")] {
            let mut props = node.properties.clone();
            props[bucket] = props
                .get(bucket)
                .cloned()
                .filter(Value::is_object)
                .unwrap_or_else(|| json!({}));
            props[bucket][key] = json!(value);
            ns.store()
                .update_node(
                    &node.id,
                    NodeUpdate::new().with_properties(props),
                    None,
                    nodespace_sync::echo::REPLICATED_APPLY_WRITE_CONTEXT,
                )
                .await
                .unwrap();
        }

        // Before: the writes the restore check relies on fail.
        assert!(set_db_stamp(&ns, "stamp").await.is_err());
        assert!(set_db_generation(&ns, 1).await.is_err());

        let report = prepare_database(&ns, &state).await.unwrap();
        assert_eq!(report.prefixed_moved, 1);
        assert_eq!(report.failed, 0);

        set_db_stamp(&ns, "stamp").await.unwrap();
        set_db_generation(&ns, 7).await.unwrap();
        assert_eq!(get_db_stamp(&ns).await.unwrap().as_deref(), Some("stamp"));
        assert_eq!(get_db_generation(&ns).await.unwrap(), Some(7));
        let node = ns.get_schema_node("collection").await.unwrap().unwrap();
        assert!(node
            .custom_fields
            .iter()
            .any(|f| f.name == OWNER_PERSON_ID && f.protection == SchemaProtectionLevel::System));
        let person_schema = ns.get_schema_node("person").await.unwrap().unwrap();
        assert!(
            person_schema.custom_fields.is_empty(),
            "a person declares nothing"
        );
        let person = ns.get_node(&person.id).await.unwrap().unwrap();
        let coll = ns.get_node(&coll.id).await.unwrap().unwrap();
        assert_eq!(owner_person_id_of(&coll.properties), Some("p-1"));
        assert!(!nodespace_sync::node_kinds::holds_prefixed_state(
            &person.properties
        ));
        assert!(!nodespace_sync::node_kinds::holds_prefixed_state(
            &coll.properties
        ));
        assert_eq!(person.properties["person"]["first_name"], "Ada");
        // Core cannot remove a stored key, so the prefixed one may still sit beside the bare
        // one; what is pushed carries the bare key alone and the writer accepts it.
        for node in [&person, &coll] {
            let row = nodespace_sync::migration::push::node_row(node);
            assert!(!row["properties"].to_string().contains("plugin:"), "{row}");
            assert!(
                nodespace_sync::node_kinds::retired_shape(
                    row["node_type"].as_str().unwrap(),
                    &row["properties"]
                )
                .is_none(),
                "{row}"
            );
        }
        let row = nodespace_sync::migration::push::node_row(&coll);
        assert_eq!(row["properties"]["collection"]["owner_person_id"], "p-1");
        // Again: nothing left to do.
        let again = prepare_database(&ns, &state).await.unwrap();
        assert_eq!(again.prefixed_moved, 0);
    }

    /// A name the database already declares on the collection is refused by core and
    /// reported, naming the field and the type; the check changes nothing.
    #[tokio::test]
    async fn a_name_clash_on_the_collection_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        nodespace_core::schema::handle_update_schema(
            &ns,
            json!({
                "schema_id": "collection",
                "add_fields": [{ "name": OWNER_PERSON_ID, "type": "text" }]
            }),
        )
        .await
        .expect("a user may add a custom field of that name");
        let error = declare_state_fields(&ns)
            .await
            .expect_err("the clash refuses the declaration")
            .to_string();
        assert!(
            error.contains(OWNER_PERSON_ID) && error.contains("collection"),
            "the report names the field and the type: {error}"
        );
        assert!(check_state_fields(&ns).await.is_err());
    }

    /// A user's own `auth_status` field on a person is no clash: Sync declares nothing there,
    /// so the database is taken over.
    #[tokio::test]
    async fn a_users_auth_status_field_on_a_person_does_not_block_the_takeover() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        nodespace_core::schema::handle_update_schema(
            &ns,
            json!({
                "schema_id": "person",
                "add_fields": [{ "name": "auth_status", "type": "text" }]
            }),
        )
        .await
        .expect("a user may add a custom field of that name");
        check_state_fields(&ns).await.unwrap();
        declare_state_fields(&ns).await.unwrap();
        let person = ns.get_schema_node("person").await.unwrap().unwrap();
        assert!(person
            .custom_fields
            .iter()
            .any(|f| f.name == "auth_status" && f.protection != SchemaProtectionLevel::System));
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

    // ── A database that ran the subtype version ───────────────────────────────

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

    /// The two schemas the previous version registered, created the way it created them: each
    /// declares its own copy of the state field, unless the core type already declares it (a
    /// database this build bound before the subtypes were moved), which core would refuse.
    async fn create_legacy_schemas(ns: &Arc<NodeService>) {
        let declared = |core: &'static str, name: &'static str| {
            let ns = ns.clone();
            async move {
                ns.get_schema_node(core)
                    .await
                    .unwrap()
                    .unwrap()
                    .custom_fields
                    .iter()
                    .any(|f| f.name == name)
            }
        };
        let own_fields = |on_core: bool, name: &str| {
            if on_core {
                json!([])
            } else {
                json!([{ "name": name, "type": "text", "protection": "user", "indexed": false }])
            }
        };
        for params in [
            json!({
                "name": "sync-person",
                "extends": "person",
                "fields": own_fields(false, "auth_status")
            }),
            json!({
                "name": "sync-collection",
                "extends": "collection",
                "fields": own_fields(declared("collection", OWNER_PERSON_ID).await, OWNER_PERSON_ID)
            }),
        ] {
            nodespace_core::schema::handle_create_schema(ns, params)
                .await
                .unwrap();
        }
    }

    /// A database in the shape the previous version left: a bound person and two
    /// collections (one private) typed as the subtypes, a note filed into a collection,
    /// a person edge carrying the tier.
    async fn legacy_database(ns: &Arc<NodeService>) -> (Node, Node, Node, Node) {
        create_legacy_schemas(ns).await;
        let me = create(
            ns,
            "sync-person",
            "",
            json!({ "person": { "first_name": "Ada", "email": "ada@example.com" },
                    "sync-person": { "auth_status": "bound" } }),
        )
        .await;
        let team = create(
            ns,
            "sync-collection",
            "Team",
            json!({ "collection": { "description": "d" }, "sync-collection": {} }),
        )
        .await;
        let mine = create(
            ns,
            "sync-collection",
            "Mine",
            json!({ "sync-collection": { "owner_person_id": me.id } }),
        )
        .await;
        let note = create(ns, "text", "filed note", json!({})).await;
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
        (me, team, mine, note)
    }

    /// Converting a database that ran the subtype version is the daemon's housekeeping: with
    /// a person signed in, the converted person and collections (another member's among
    /// them) gain no author, while the person's own write does.
    #[tokio::test]
    async fn converting_an_older_database_records_no_author() {
        crate::cloud_sync::tests::libsql_first();
        let dir = tempfile::tempdir().unwrap();
        let ns = bound_service(dir.path()).await;
        let state = state_in(dir.path());
        let (them, team, mine, _note) = legacy_database(&ns).await;
        let signed_in = create(&ns, "person", "", json!({})).await;
        {
            let mut st = state.lock().await;
            st.set_bound_person_id(&signed_in.id, "uid-me");
            crate::write_author::follow(ns.store().path(), &st);
        }
        let modifier = |id: String| {
            let ns = ns.clone();
            async move {
                ns.get_related_nodes(&id, "modified_by", "out")
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|n| n.id)
                    .collect::<Vec<_>>()
            }
        };

        prepare_database(&ns, &state).await.unwrap();

        for node in [&them, &team, &mine] {
            assert_eq!(
                type_of(&ns, &node.id).await,
                node.node_type.trim_start_matches("sync-")
            );
            assert!(
                modifier(node.id.clone()).await.is_empty(),
                "the conversion recorded the signed-in person as the modifier of {}",
                node.id
            );
        }
        let own = create(&ns, "text", "mine", json!({})).await;
        assert_eq!(modifier(own.id).await, vec![signed_in.id.clone()]);
    }

    /// A database that ran the subtype version is moved to core's types, keeping every
    /// value: the person and both collections get their core type back, the subtype
    /// buckets become the state fields, the other fields, edges and content nodes are
    /// untouched, the two schemas are gone, and a second pass finds nothing.
    #[tokio::test]
    async fn a_database_that_ran_the_subtype_version_is_moved_to_core_types() {
        let dir = tempfile::tempdir().unwrap();
        let ns = bound_service(dir.path()).await;
        let state = state_in(dir.path());
        let (me, team, mine, note) = legacy_database(&ns).await;
        let note_edge = edge(&ns, &note.id, &team.id).await;
        let person_edge = edge(&ns, &me.id, &team.id).await;
        let note_before = ns.get_node(&note.id).await.unwrap().unwrap();

        let report = migrate_legacy_subtypes(&ns, &state).await.unwrap();
        assert_eq!(
            report,
            Migrated {
                collections: 2,
                persons: 1,
                schemas_removed: 2,
                failed: 0,
                ..Default::default()
            }
        );

        assert_eq!(type_of(&ns, &me.id).await, "person");
        assert_eq!(type_of(&ns, &team.id).await, "collection");
        assert_eq!(type_of(&ns, &mine.id).await, "collection");
        let me_after = ns.get_node(&me.id).await.unwrap().unwrap();
        assert!(
            me_after.properties["person"].get("auth_status").is_none(),
            "a person carries no Sync state: the old bucket's status is dropped"
        );
        assert_eq!(me_after.properties["person"]["first_name"], "Ada");
        assert_eq!(me_after.properties["person"]["email"], "ada@example.com");
        assert!(
            me_after.properties["sync-person"].is_null(),
            "the old bucket is retired"
        );
        let team_after = ns.get_node(&team.id).await.unwrap().unwrap();
        assert_eq!(team_after.content, "Team");
        assert_eq!(team_after.properties["collection"]["description"], "d");
        assert!(team_after.properties["sync-collection"].is_null());
        assert_eq!(
            owner_person_id_of(&type_checked_props(&ns, &mine.id).await),
            Some(me.id.as_str())
        );
        // Edges are untouched, the top-level tier included; content nodes are not written.
        assert_eq!(edge(&ns, &note.id, &team.id).await, note_edge);
        assert_eq!(edge(&ns, &me.id, &team.id).await, person_edge);
        assert_eq!(person_edge.as_ref().unwrap()["permission"], "admin");
        let note_after = ns.get_node(&note.id).await.unwrap().unwrap();
        assert_eq!(note_after.version, note_before.version);
        assert_eq!(note_after.modified_at, note_before.modified_at);
        // The two schemas are gone, so no list shows a second kind of person or collection.
        for name in ["sync-person", "sync-collection"] {
            assert!(
                ns.get_node(name).await.unwrap().is_none(),
                "{name} schema removed"
            );
        }
        // Nothing has a legacy type name any more.
        for name in ["sync-person", "sync-collection"] {
            assert!(ns.query_nodes_by_type(name, true).await.unwrap().is_empty());
        }
        // A second pass is a no-op.
        assert_eq!(
            migrate_legacy_subtypes(&ns, &state).await.unwrap(),
            Migrated::default()
        );
    }

    async fn type_checked_props(ns: &NodeService, id: &str) -> Value {
        ns.get_node(id).await.unwrap().unwrap().properties
    }

    /// The move changes no node's content as the cloud sees it: the digest of a node
    /// before and after is the same, so a peer's newer edit is not held back as a local
    /// edit and the cloud row (which still carries the workspace's bucket) matches.
    #[tokio::test]
    async fn the_move_does_not_change_a_nodes_content_fingerprint() {
        let dir = tempfile::tempdir().unwrap();
        let ns = bound_service(dir.path()).await;
        let state = state_in(dir.path());
        let (me, team, mine, _) = legacy_database(&ns).await;
        let mut before = HashMap::new();
        for n in [&me, &team, &mine] {
            before.insert(
                n.id.clone(),
                nodespace_sync::merge::fingerprint_of_node(
                    &ns.get_node(&n.id).await.unwrap().unwrap(),
                ),
            );
        }
        migrate_legacy_subtypes(&ns, &state).await.unwrap();
        for n in [&me, &team, &mine] {
            let after = nodespace_sync::merge::fingerprint_of_node(
                &ns.get_node(&n.id).await.unwrap().unwrap(),
            );
            assert!(
                nodespace_sync::merge::same_content(&before[&n.id], &after),
                "{} digests the same after the move",
                n.id
            );
        }
    }

    /// A database that never held the subtypes costs a lookup and changes nothing, bound
    /// or not.
    #[tokio::test]
    async fn a_database_without_the_subtypes_is_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        let state = state_in(dir.path());
        let person = create(
            &ns,
            "person",
            "",
            json!({ "person": { "first_name": "Ada" } }),
        )
        .await;
        let coll = create(&ns, "collection", "Team", json!({})).await;
        assert_eq!(
            migrate_legacy_subtypes(&ns, &state).await.unwrap(),
            Migrated::default()
        );
        assert_eq!(
            ns.get_node(&person.id).await.unwrap().unwrap().version,
            person.version
        );
        assert_eq!(
            ns.get_node(&coll.id).await.unwrap().unwrap().version,
            coll.version
        );
    }

    /// A legacy collection with nothing in its subtype bucket and no core bucket (the
    /// shape core gives a subtype node created with no fields) is moved like any other:
    /// the write that retires its bucket is read by core as stored properties.
    #[tokio::test]
    async fn a_legacy_collection_with_an_empty_bucket_and_no_fields_is_moved() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        let state = state_in(dir.path());
        create_legacy_schemas(&ns).await;
        let odd = create(
            &ns,
            "sync-collection",
            "Odd",
            json!({ "sync-collection": {} }),
        )
        .await;
        let report = migrate_legacy_subtypes(&ns, &state).await.unwrap();
        assert_eq!(report.failed, 0);
        assert_eq!(type_of(&ns, &odd.id).await, "collection");
        assert!(ns.get_node("sync-collection").await.unwrap().is_none());
    }

    /// A legacy schema is removed only when no node of its type is left: a node core
    /// refuses to move keeps the schema (and stays a `sync-collection`), the pass reports
    /// it as failed, a healthy sibling is still moved, and the next pass, once the node can
    /// be moved, converts it and removes the schema.
    #[tokio::test]
    async fn a_legacy_schema_stays_while_a_node_cannot_be_moved() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        let state = state_in(dir.path());
        create_legacy_schemas(&ns).await;
        // A collection with no name (written straight to the store: the node service
        // refuses to create one): core refuses it once it is a `collection`.
        let nameless = Node::new("sync-collection".into(), "".into(), json!({}));
        let bad = ns.store().create_node(nameless, None, None).await.unwrap();
        let good = create(&ns, "sync-collection", "Fine", json!({})).await;

        let first = migrate_legacy_subtypes(&ns, &state).await.unwrap();
        assert_eq!(first.failed, 1, "{first:?}");
        assert_eq!(first.collections, 1);
        assert_eq!(type_of(&ns, &bad.id).await, "sync-collection");
        assert_eq!(type_of(&ns, &good.id).await, "collection");
        assert!(
            ns.get_node("sync-collection").await.unwrap().is_some(),
            "the schema stays while a node of its type is left"
        );

        let now = ns.get_node(&bad.id).await.unwrap().unwrap();
        ns.update_node(
            &bad.id,
            now.version,
            NodeUpdate::new().with_content("Named".into()),
        )
        .await
        .unwrap();
        let second = migrate_legacy_subtypes(&ns, &state).await.unwrap();
        assert_eq!(second.failed, 0, "{second:?}");
        assert_eq!(type_of(&ns, &bad.id).await, "collection");
        assert!(ns.get_node("sync-collection").await.unwrap().is_none());
    }

    /// A user-defined type that extends a legacy type keeps the schema it extends: its
    /// nodes are not orphaned, and the legacy nodes themselves are still moved.
    #[tokio::test]
    async fn a_legacy_schema_a_user_type_extends_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        let state = state_in(dir.path());
        create_legacy_schemas(&ns).await;
        nodespace_core::schema::handle_create_schema(
            &ns,
            json!({ "name": "team-space", "extends": "sync-collection", "fields": [] }),
        )
        .await
        .unwrap();
        let legacy = create(&ns, "sync-collection", "Old", json!({})).await;

        let report = migrate_legacy_subtypes(&ns, &state).await.unwrap();

        assert_eq!(report.failed, 0, "{report:?}");
        assert_eq!(type_of(&ns, &legacy.id).await, "collection");
        assert!(ns.get_node("sync-collection").await.unwrap().is_some());
        assert!(ns.get_node("team-space").await.unwrap().is_some());
        // The unrelated person schema, with nothing extending it, is removed.
        assert!(ns.get_node("sync-person").await.unwrap().is_none());
    }

    /// The move needs no session: a database that is not bound and has no sign-in (what a
    /// signed-out daemon holds at start) is moved the same way.
    #[tokio::test]
    async fn the_move_needs_no_bound_database_or_session() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        assert!(crate::sync_settings::get_bound_tenant(&ns)
            .await
            .unwrap()
            .is_none());
        let state = state_in(dir.path());
        let (me, team, mine, _) = legacy_database(&ns).await;
        let report = migrate_legacy_subtypes(&ns, &state).await.unwrap();
        assert_eq!(
            (report.collections, report.persons, report.failed),
            (2, 1, 0)
        );
        for id in [&me.id, &team.id, &mine.id] {
            assert!(["person", "collection"].contains(&type_of(&ns, id).await.as_str()));
        }
    }

    /// The move of a node the cloud already holds must not make it a push candidate: it
    /// is recorded as converged at the version the write lands on. A node with an edit
    /// still to push, and one never pushed, stay candidates.
    #[tokio::test]
    async fn the_move_alone_is_not_a_push_candidate() {
        let dir = tempfile::tempdir().unwrap();
        let ns = bound_service(dir.path()).await;
        let state = state_in(dir.path());
        create_legacy_schemas(&ns).await;
        let synced = create(&ns, "sync-collection", "Synced", json!({})).await;
        let edited = create(&ns, "sync-collection", "Edited", json!({})).await;
        let fresh = create(&ns, "sync-collection", "Fresh", json!({})).await;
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
        let mut expect = vec![edited.id.clone(), fresh.id.clone()];
        expect.sort();

        migrate_legacy_subtypes(&ns, &state).await.unwrap();
        for id in ids {
            assert_eq!(type_of(&ns, id).await, "collection", "{id} is moved");
        }

        let mut unsynced = state
            .lock()
            .await
            .find_unsynced_nodes(&local_versions(&ns, &ids).await);
        unsynced.sort();
        assert_eq!(
            unsynced, expect,
            "the moved synced node is not a candidate; the owed edit and the unpushed node are"
        );
        // And a later edit of the moved node is found again.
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

    /// A node synced by a build that kept no synced content has no base; its move records
    /// the digest of the row as it was, so the version bump is not read as an edit against
    /// a peer's next change.
    #[tokio::test]
    async fn the_move_of_a_settled_node_records_the_content_it_last_synced() {
        let dir = tempfile::tempdir().unwrap();
        let ns = bound_service(dir.path()).await;
        let state = state_in(dir.path());
        create_legacy_schemas(&ns).await;
        let team = create(&ns, "sync-collection", "Team", json!({})).await;
        let edited = create(&ns, "sync-collection", "Edited", json!({})).await;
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

        migrate_legacy_subtypes(&ns, &state).await.unwrap();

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

    /// The placeholder type is made once, as a kind of `person`, and stays on the device: the
    /// gate withholds the node and its schema, and no list of people Sync builds names it.
    /// (Core's own queries for `person` include every subtype, so they include it.)
    #[tokio::test]
    async fn the_erased_person_type_is_a_device_only_kind_of_person() {
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        ensure_erased_person_schema(&ns).await.unwrap();
        ensure_erased_person_schema(&ns).await.unwrap();
        let local = nodespace_sync::erased_person::LOCAL_TYPE;
        let schema = ns.get_node(local).await.unwrap().unwrap();
        assert_eq!(schema.node_type, "schema");
        assert!(nodespace_sync::device_local::is_extension_schema_id(
            &schema.id
        ));
        assert!(ns
            .type_is_a(local, nodespace_core::models::CoreNodeType::Person)
            .await
            .unwrap());

        let placeholder = create(&ns, local, "", json!({})).await;
        let person = create(&ns, "person", "", json!({})).await;
        let gate = nodespace_sync::built_in_policy::BuiltInGate::new(ns.clone());
        assert!(gate.withholds_node(&placeholder.id).await, "never pushed");
        assert!(gate.withholds_node(&schema.id).await, "nor its schema");
        assert!(!gate.withholds_node(&person.id).await, "a person is pushed");
        assert!(!nodespace_sync::node_kinds::is_person(local));
    }

    /// The type is made when Sync takes the database over, and again at a session start when it
    /// is missing: each call site, not only the function.
    #[tokio::test]
    async fn the_erased_person_schema_is_made_at_the_bind_and_at_a_session_start() {
        let local = nodespace_sync::erased_person::LOCAL_TYPE;
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        assert!(ns.get_node(local).await.unwrap().is_none());
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        assert!(
            ns.get_node(local).await.unwrap().is_some(),
            "made at the bind"
        );

        let held = ns.get_node(local).await.unwrap().unwrap();
        ns.delete_node(local, held.version).await.unwrap();
        assert!(ns.get_node(local).await.unwrap().is_none());
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("state.json")).unwrap(),
        ));
        prepare_database(&ns, &state).await.unwrap();
        assert!(
            ns.get_node(local).await.unwrap().is_some(),
            "made at a session start"
        );
    }

    /// Another node holding the id is left alone: the placeholder type is not declared, the
    /// error names it, and a caller that must not fail for it carries on.
    #[tokio::test]
    async fn another_node_holding_the_placeholder_id_is_left_alone() {
        let local = nodespace_sync::erased_person::LOCAL_TYPE;
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        nodespace_core::schema::handle_create_schema(
            &ns,
            json!({ "name": "deleted person", "fields": [] }),
        )
        .await
        .unwrap();
        assert!(!ns
            .type_is_a(local, nodespace_core::models::CoreNodeType::Person)
            .await
            .unwrap());
        assert!(ensure_erased_person_schema(&ns).await.is_err());
        ensure_erased_person_schema_or_warn(&ns).await;
        // A schema a user made, that extends person under the same id, is left alone too.
        let other = tempfile::tempdir().unwrap();
        let ns2 = node_service(other.path()).await;
        nodespace_core::schema::handle_create_schema(
            &ns2,
            json!({ "name": "deleted person", "extends": "person", "fields": [] }),
        )
        .await
        .unwrap();
        assert!(ns2
            .type_is_a(local, nodespace_core::models::CoreNodeType::Person)
            .await
            .unwrap());
        assert!(ensure_erased_person_schema(&ns2).await.is_err());
        // The user's schema is still the user's: not replaced, not renamed.
        assert_eq!(
            ns2.get_node(local).await.unwrap().unwrap().content,
            "deleted person"
        );
        assert!(!ns
            .type_is_a(local, nodespace_core::models::CoreNodeType::Person)
            .await
            .unwrap());
    }

    /// A schema named as Sync names it is still not Sync's when it has a field of its own, or
    /// does not extend person: each is left alone and refused.
    #[tokio::test]
    async fn a_schema_of_the_placeholder_name_with_another_shape_is_left_alone() {
        let local = nodespace_sync::erased_person::LOCAL_TYPE;
        for (shape, extends_person) in [
            (
                json!({ "extends": "person", "fields": [{ "name": "nick", "type": "text" }] }),
                true,
            ),
            (json!({ "fields": [] }), false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let ns = node_service(dir.path()).await;
            let mut params = shape;
            params["name"] = json!("deleted_person");
            nodespace_core::schema::handle_create_schema(&ns, params)
                .await
                .unwrap();
            assert_eq!(
                ns.type_is_a(local, nodespace_core::models::CoreNodeType::Person)
                    .await
                    .unwrap(),
                extends_person
            );
            assert!(ensure_erased_person_schema(&ns).await.is_err());
        }
    }

    /// The warning is kept for each database by where it is stored: two databases each warn
    /// once, and one database twice warns once.
    #[tokio::test]
    async fn the_failure_warning_is_keyed_by_the_database_that_failed() {
        let (one, two) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (first, second) = (
            node_service(one.path()).await,
            node_service(two.path()).await,
        );
        assert!(first_erased_person_failure_of(&first));
        assert!(!first_erased_person_failure_of(&first));
        assert!(first_erased_person_failure_of(&second));
        assert!(!first_erased_person_failure_of(&second));
    }

    /// A failure to declare the type is told once for each database, not once for the process.
    #[test]
    fn a_failure_declaring_the_erased_person_type_is_told_once_for_each_database() {
        assert!(first_erased_person_failure("database-one"));
        assert!(!first_erased_person_failure("database-one"));
        assert!(first_erased_person_failure("database-two"));
        assert!(!first_erased_person_failure("database-two"));
    }

    /// The legacy schemas stay device-local scaffolding until the move removes them: the
    /// push sweep, the apply path and the built-in policy all key on this list.
    #[test]
    fn the_legacy_schemas_are_device_local_until_removed() {
        for name in ["sync-person", "sync-collection", "sync-database-settings"] {
            assert!(nodespace_sync::device_local::is_extension_schema_id(name));
        }
    }

    /// What this build declares on core types at bind, and the wire level it needs. Kept in
    /// `tests/fixtures/next_build_schema.json`; `scripts/check-previous-release.ts` has the
    /// previous release open a database that carries it. `UPDATE_FIXTURE=1` rewrites it.
    #[test]
    fn the_schema_this_build_declares_matches_the_compatibility_fixture() {
        let state_fields: Vec<Value> = state_field_declarations()
            .into_iter()
            .map(|(schema, field)| json!({ "schema": schema, "field": field }))
            .collect();
        let rendered = serde_json::to_string_pretty(&json!({
            "state_fields": state_fields,
            "settings_schema": crate::sync_settings::schema_params(),
            "required_wire_level": nodespace_sync::typed_wire::REQUIRED_LEVEL,
        }))
        .unwrap()
            + "\n";
        let path = format!(
            "{}/tests/fixtures/next_build_schema.json",
            env!("CARGO_MANIFEST_DIR")
        );
        if std::env::var("UPDATE_FIXTURE").is_ok() {
            std::fs::write(&path, &rendered).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            rendered,
            "the fixture of what this build declares at bind is stale (UPDATE_FIXTURE=1 rewrites it)"
        );
    }

    /// A database as the previous release left it (`PREVIOUS_RELEASE_SCHEMA`, a file the
    /// previous release's harness writes: its state fields, its settings schema, the wire
    /// level it needs) opens in this build: Sync takes it over without an error and reads a
    /// workspace at the previous release's level as upgraded. Skipped when the variable is
    /// unset (it is set by `bun run check:previous-release`).
    #[tokio::test]
    async fn a_database_the_previous_release_wrote_opens_here() {
        let Ok(path) = std::env::var("PREVIOUS_RELEASE_SCHEMA") else {
            return;
        };
        let fixture: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        nodespace_core::schema::handle_create_schema(&ns, fixture["settings_schema"].clone())
            .await
            .unwrap();
        for entry in fixture["state_fields"].as_array().unwrap() {
            let field: SchemaField = serde_json::from_value(entry["field"].clone()).unwrap();
            nodespace_core::schema::declare_system_custom_fields(
                &ns,
                entry["schema"].as_str().unwrap(),
                vec![field],
            )
            .await
            .unwrap();
        }
        crate::sync_settings::set_sync_enabled(&ns, true)
            .await
            .unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("sync_state.json")).unwrap(),
        ));
        let opened = prepare_database(&ns, &state).await;
        println!(
            "COMPAT_SCHEMA new_opens_previous ok={} {opened:?}",
            opened.is_ok()
        );
        assert!(opened.is_ok(), "{opened:?}");
        let level = fixture["required_wire_level"].as_i64().unwrap();
        assert_eq!(
            nodespace_sync::typed_wire::TypedWire::with_level(level).standing(),
            nodespace_sync::typed_wire::Standing::Upgraded,
            "a workspace at wire level {level} (what the previous release needs) is not upgraded for this build"
        );
    }
}

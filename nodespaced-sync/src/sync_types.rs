//! The Sync subtypes of core's person and collection, and the Sync field on
//! `member_of` edges (ADR-083 §2, sync#529).
//!
//! - `sync-person` extends `person` and declares no field of its own.
//! - `sync-collection` extends `collection` and declares `owner_person_id`, the
//!   person a private collection belongs to.
//! - `member_of` edges gain `properties.sync.permission`, the member's tier.
//!
//! This module only registers the behaviours, the schemas and the edge field.
//! Nothing here retypes a node: a database that holds no `sync-person` or
//! `sync-collection` node reads, writes and syncs exactly as before. The schemas
//! are created by [`ensure_schemas`], which no startup path calls yet.

use std::sync::Arc;

use nodespace_core::behaviors::{CollectionNodeBehavior, NodeBehavior, PersonNodeBehavior};
use nodespace_core::extensions::EdgeFieldDeclaration;
use nodespace_core::models::schema::{EdgeField, EnumValue, SchemaFieldType};
use nodespace_core::models::{Node, ValidationError as NodeValidationError};
use nodespace_core::services::{NodeService, NodeServiceError};
use nodespace_daemon::DaemonExtensions;
use serde_json::{json, Value};

use crate::sync_settings::SYNC_EXTENSION_ID;

/// The subtype of `person`. It is also the key of the subtype's property bucket.
pub const SYNC_PERSON_TYPE: &str = nodespace_sync::node_kinds::SYNC_PERSON;

/// The subtype of `collection`. It is also the key of the subtype's property bucket.
pub const SYNC_COLLECTION_TYPE: &str = nodespace_sync::node_kinds::SYNC_COLLECTION;

/// The field of `sync-collection` that names the owning person of a private collection.
pub const OWNER_PERSON_FIELD: &str = "owner_person_id";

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
/// `extends` chain; the subtype adds no field, so its own bucket, when present,
/// is empty.
pub struct SyncPersonBehavior;

impl NodeBehavior for SyncPersonBehavior {
    fn type_name(&self) -> &'static str {
        SYNC_PERSON_TYPE
    }

    fn validate(&self, node: &Node) -> Result<(), NodeValidationError> {
        match node.properties.get(SYNC_PERSON_TYPE) {
            None | Some(Value::Null) => Ok(()),
            Some(Value::Object(fields)) if fields.is_empty() => Ok(()),
            Some(_) => Err(NodeValidationError::InvalidProperties(format!(
                "{SYNC_PERSON_TYPE} has no fields of its own"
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

/// The schema of `sync-person`, as `create_schema` takes it: no field.
#[cfg_attr(not(test), allow(dead_code))]
fn person_schema_params() -> Value {
    json!({ "name": SYNC_PERSON_TYPE, "extends": nodespace_sync::node_kinds::PERSON, "fields": [] })
}

/// The schema of `sync-collection`, as `create_schema` takes it.
#[cfg_attr(not(test), allow(dead_code))]
fn collection_schema_params() -> Value {
    json!({
        "name": SYNC_COLLECTION_TYPE,
        "extends": nodespace_sync::node_kinds::COLLECTION,
        "fields": [
            { "name": OWNER_PERSON_FIELD, "type": "text", "protection": "user", "indexed": false }
        ]
    })
}

/// Create the two schemas in this database where they are not there yet. A
/// behaviour alone does not make a type known: until its schema exists, a node
/// cannot be given the type. Idempotent, and tolerant of a concurrent creator.
#[cfg_attr(not(test), allow(dead_code))]
pub async fn ensure_schemas(ns: &Arc<NodeService>) -> Result<(), NodeServiceError> {
    for (name, params) in [
        (SYNC_PERSON_TYPE, person_schema_params()),
        (SYNC_COLLECTION_TYPE, collection_schema_params()),
    ] {
        if ns.get_node(name).await?.is_some() {
            continue;
        }
        match nodespace_core::schema::handle_create_schema(ns, params).await {
            Ok(_) => {}
            // A concurrent writer created it between the check and the create.
            Err(_) if ns.get_node(name).await?.is_some() => {}
            Err(e) => {
                return Err(NodeServiceError::InitializationError(format!(
                    "create the {name} schema: {e}"
                )))
            }
        }
    }
    Ok(())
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
    fn sync_person_has_no_fields() {
        let b = SyncPersonBehavior;
        let ok = |props: Value| b.validate(&node_of(SYNC_PERSON_TYPE, props));
        assert!(ok(json!({})).is_ok());
        assert!(ok(json!({ "sync-person": {} })).is_ok());
        assert!(ok(json!({ "person": { "email": "a@b.co" } })).is_ok());
        let r = ok(json!({ "sync-person": { "auth_status": "connected" } }));
        assert!(r.is_err_and(|e| e.to_string().contains("no fields")));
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

    /// A person retyped to `sync-person` (a schema with no field) is still a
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
}

//! A custom field or relationship a row depends on travels with the row.
//!
//! Core's schemas are device-only in Sync, so a custom field a person adds to a built-in
//! type (`decision.work_status`) exists on that device alone. A row carrying a value for it
//! reaches every other device, and core refuses it there: the key is undeclared. The writer
//! therefore sends the declaration inside the row, under the bookkeeping key [`KEY`], and a
//! receiving device declares it (before the row is applied) when it does not have it.
//!
//! ```json
//! "_declares": { "v": 1,
//!   "fields":        [ { "schema": "decision", "field": { "name": "work_status", ... } } ],
//!   "relationships": [ { "schema": "decision", "relationship": { "name": "described_by", ... } } ] }
//! ```
//!
//! The key starts with `_`, which core accepts in every type without a declaration and hides
//! from every read surface (a device that does not know it keeps it as an inert key). This
//! build never stores it: it is added to the body of a row being sent ([`attach`]) and
//! removed from a row being read ([`without_declarations`]), so it is never part of a
//! node's content, never fingerprinted and never edited.
//!
//! Rules a receiving device follows ([`declare`]):
//! - Only a `user` custom field of a built-in type and a relationship are declared; the
//!   protection of the incoming definition is ignored, never trusted.
//! - A name the row's type already declares is never changed. Same definition: nothing to do.
//!   A different one (a clash) changes nothing and is reported as a [`Problem`], which the
//!   caller turns into a named status.
//! - An extensible enum that lacks values the sender's definition lists takes them.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

use nodespace_core::models::schema::{
    EnumValue, RelationshipCardinality, RelationshipDirection, SchemaField, SchemaFieldType,
    SchemaProtectionLevel, SchemaRelationship,
};
use nodespace_core::schema::{FieldValueAddition, UpdateSchemaParams};
use nodespace_core::services::{NodeService, NodeServiceError};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The bookkeeping key a declaration travels under, at the top of a row's `properties`.
pub const KEY: &str = "_declares";

/// The version of the declaration format. A reader that does not know a version reads
/// nothing from it and reports the row (never guesses).
pub const VERSION: u32 = 1;

/// A custom field a row's value depends on.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FieldDeclaration {
    /// The built-in type that declares the field (the owner of the bucket the value is in).
    pub schema: String,
    pub field: SchemaField,
}

/// A relationship a type declares.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelationshipDeclaration {
    pub schema: String,
    pub relationship: SchemaRelationship,
}

/// What a row carries under [`KEY`].
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Declarations {
    pub v: u32,
    #[serde(default)]
    pub fields: Vec<FieldDeclaration>,
    #[serde(default)]
    pub relationships: Vec<RelationshipDeclaration>,
}

impl Declarations {
    fn is_empty(&self) -> bool {
        self.fields.is_empty() && self.relationships.is_empty()
    }
}

/// A declaration this device could not take over. The row is not applied (the caller parks it)
/// and the person is told which definition, and why.
#[derive(Debug, Clone, PartialEq)]
pub struct Problem {
    /// The type the name belongs to.
    pub schema: String,
    /// The field or relationship name (a plain identifier, or empty when none could be read).
    pub name: String,
    /// What to tell the person (no row text, no values).
    pub detail: String,
    /// `true` when the name is defined differently here: nothing was changed.
    pub clash: bool,
}

/// The text a parked row's reason starts with when it waits on a declaration this device
/// could not take over; the status names these apart from fields nobody has declared.
pub const PROBLEM_PREFIX: &str = "declaration: ";

impl Problem {
    /// The reason a parked row stores: starts with [`PROBLEM_PREFIX`], then one line the status
    /// shows.
    pub fn reason(&self) -> String {
        format!("{PROBLEM_PREFIX}{}", self.status_line())
    }

    /// One line for the status pill.
    pub fn status_line(&self) -> String {
        let what = if self.name.is_empty() {
            self.schema.clone()
        } else {
            format!("{}.{}", self.schema, self.name)
        };
        if self.clash {
            format!(
                "{what} is defined differently here and on another device ({}); nothing was changed",
                self.detail
            )
        } else {
            format!("{what} could not be declared here ({})", self.detail)
        }
    }
}

/// `properties` without the declaration key. Borrowed when there is none.
pub fn without_declarations(properties: &Value) -> Cow<'_, Value> {
    match properties.as_object() {
        Some(map) if map.contains_key(KEY) => {
            let mut map = map.clone();
            map.remove(KEY);
            Cow::Owned(Value::Object(map))
        }
        _ => Cow::Borrowed(properties),
    }
}

/// Does a row's `properties` carry a declaration?
pub fn carries_declarations(properties: &Value) -> bool {
    properties.get(KEY).is_some()
}

/// The declaration a row carries. `None`: it carries none. `Some(Err)`: it carries one this
/// build cannot read (a newer format, a field definition it does not know).
pub fn read(properties: &Value) -> Option<Result<Declarations, String>> {
    let raw = properties.get(KEY)?;
    Some(
        serde_json::from_value::<Declarations>(raw.clone())
            .map_err(|e| format!("the definition sent with the item cannot be read: {e}"))
            .and_then(|d| {
                if d.v == VERSION {
                    Ok(d)
                } else {
                    Err(format!(
                        "the definition sent with the item is in format {} and this version of Sync reads format {VERSION}",
                        d.v
                    ))
                }
            }),
    )
}

/// The relationships core's own seed declares on each built-in type: those are the same on every
/// device of one core version and are never sent.
fn seeded_relationships() -> &'static HashMap<String, HashSet<String>> {
    static SEEDED: OnceLock<HashMap<String, HashSet<String>>> = OnceLock::new();
    SEEDED.get_or_init(|| {
        nodespace_core::models::core_schemas::get_core_schemas()
            .into_iter()
            .map(|s| {
                (
                    s.envelope.id.clone(),
                    s.relationships.iter().map(|r| r.name.clone()).collect(),
                )
            })
            .collect()
    })
}

/// The declarations the row about to be sent depends on: the `user` custom fields of the built-in
/// types in `node_type`'s chain that the row carries a value for, and the relationships those
/// types declare beyond core's own seed. `None` when there are none (the row is sent exactly
/// as it is).
pub async fn collect(
    ns: &NodeService,
    node_type: &str,
    properties: &Value,
) -> Result<Option<Declarations>, NodeServiceError> {
    let chain = ns.resolve_type_chain(node_type).await?;
    let mut out = Declarations {
        v: VERSION,
        ..Declarations::default()
    };
    for schema_id in &chain {
        let Some(schema) = ns.get_schema_node(schema_id).await? else {
            continue;
        };
        if schema.is_core {
            let held = properties.get(schema_id).and_then(Value::as_object);
            for field in &schema.custom_fields {
                if field.protection == SchemaProtectionLevel::User
                    && held.is_some_and(|bucket| bucket.contains_key(&field.name))
                {
                    out.fields.push(FieldDeclaration {
                        schema: schema_id.clone(),
                        field: field.clone(),
                    });
                }
            }
        }
        let seeded = seeded_relationships().get(schema_id);
        for rel in &schema.relationships {
            if !seeded.is_some_and(|names| names.contains(&rel.name)) {
                out.relationships.push(RelationshipDeclaration {
                    schema: schema_id.clone(),
                    relationship: rel.clone(),
                });
            }
        }
    }
    if out.is_empty() {
        return Ok(None);
    }
    out.fields
        .sort_by(|a, b| (&a.schema, &a.field.name).cmp(&(&b.schema, &b.field.name)));
    out.relationships
        .sort_by(|a, b| (&a.schema, &a.relationship.name).cmp(&(&b.schema, &b.relationship.name)));
    Ok(Some(out))
}

/// Put `declarations` under [`KEY`] in the `properties` of a cloud row about to be sent. A row
/// whose `properties` is not an object is left as it is.
pub fn attach(row: &mut Value, declarations: &Declarations) {
    if let Some(Value::Object(props)) = row.get_mut("properties") {
        if let Ok(value) = serde_json::to_value(declarations) {
            props.insert(KEY.to_string(), value);
        }
    }
}

/// What [`declare`] did.
#[derive(Debug, Default, PartialEq)]
pub struct Declared {
    /// Fields and relationships added to a schema here.
    pub added: usize,
    /// Values added to an extensible enum.
    pub values_added: usize,
    /// Definitions this device could not take over.
    pub problems: Vec<Problem>,
}

fn values_of(field: &SchemaField) -> Vec<&EnumValue> {
    field
        .core_values
        .iter()
        .flatten()
        .chain(field.user_values.iter().flatten())
        .collect()
}

fn same_relationship(a: &SchemaRelationship, b: &SchemaRelationship) -> bool {
    a.target_type == b.target_type
        && a.direction == b.direction
        && a.cardinality == b.cardinality
        && a.reverse_name == b.reverse_name
        && a.reverse_cardinality == b.reverse_cardinality
}

fn describe_direction(d: &RelationshipDirection) -> &'static str {
    match d {
        RelationshipDirection::Out => "out",
        RelationshipDirection::In => "in",
    }
}

fn describe_cardinality(c: &RelationshipCardinality) -> &'static str {
    match c {
        RelationshipCardinality::One => "one",
        RelationshipCardinality::Many => "many",
    }
}

fn describe_relationship(r: &SchemaRelationship) -> String {
    format!(
        "{} {} to {} (reads back as {}, {})",
        describe_direction(&r.direction),
        describe_cardinality(&r.cardinality),
        r.target_type.as_deref().unwrap_or("any type"),
        r.reverse_name,
        describe_cardinality(&r.reverse_cardinality)
    )
}

/// A plain identifier, which is all a status line shows of a name a peer chose.
fn plain(name: &str) -> String {
    if !name.is_empty()
        && name.len() <= 64
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
    {
        name.to_string()
    } else {
        String::new()
    }
}

/// Declare what `declarations` (read from a row of `row_type`) names and this device lacks.
/// Never changes a definition this device already has. Reads before it writes, so a row
/// whose declarations are all present costs reads only.
pub async fn declare(
    ns: &std::sync::Arc<NodeService>,
    row_type: &str,
    d: &Declarations,
) -> Declared {
    let mut done = Declared::default();
    let (fields, owners, chain) = match ns.resolve_field_owners(row_type).await {
        Ok(x) => x,
        Err(e) => {
            done.problems.push(Problem {
                schema: row_type.to_string(),
                name: String::new(),
                detail: format!("this device could not read the type: {e}"),
                clash: false,
            });
            return done;
        }
    };
    for entry in &d.fields {
        let name = plain(&entry.field.name);
        let problem = |detail: String, clash: bool| Problem {
            schema: plain(&entry.schema),
            name: name.clone(),
            detail,
            clash,
        };
        let Some(schema) = ns.get_schema_node(&entry.schema).await.ok().flatten() else {
            done.problems
                .push(problem("this device has no such type".into(), false));
            continue;
        };
        if !schema.is_core {
            // A user-defined type's fields travel with its own schema node.
            continue;
        }
        if !chain.contains(&entry.schema) {
            done.problems.push(problem(
                format!(
                    "the item is of type {row_type}, which does not extend {}",
                    plain(&entry.schema)
                ),
                false,
            ));
            continue;
        }
        match fields.iter().find(|f| f.name == entry.field.name) {
            None => {
                let mut field = entry.field.clone();
                field.protection = SchemaProtectionLevel::User;
                match nodespace_core::schema::update_schema(
                    ns,
                    UpdateSchemaParams {
                        schema_id: entry.schema.clone(),
                        add_fields: Some(vec![field]),
                        ..Default::default()
                    },
                )
                .await
                {
                    Ok(_) => done.added += 1,
                    Err(e) => done.problems.push(problem(e.to_string(), false)),
                }
            }
            Some(local) => {
                if local.field_type != entry.field.field_type {
                    done.problems.push(problem(
                        format!(
                            "here it is {}, there it is {}",
                            local.field_type, entry.field.field_type
                        ),
                        true,
                    ));
                    continue;
                }
                if entry.field.field_type != SchemaFieldType::Enum {
                    continue;
                }
                let have: HashSet<&str> =
                    values_of(local).iter().map(|v| v.value.as_str()).collect();
                let missing: Vec<EnumValue> = values_of(&entry.field)
                    .into_iter()
                    .filter(|v| !have.contains(v.value.as_str()))
                    .cloned()
                    .collect();
                if missing.is_empty() {
                    continue;
                }
                let extensible = local.protection == SchemaProtectionLevel::User
                    && local.extensible == Some(true);
                let names: Vec<&str> = missing.iter().map(|v| v.value.as_str()).collect();
                if !extensible {
                    done.problems.push(problem(
                        format!("there it also allows {}", names.join(", ")),
                        true,
                    ));
                    continue;
                }
                let owner = owners
                    .get(&local.name)
                    .cloned()
                    .unwrap_or_else(|| entry.schema.clone());
                let count = missing.len();
                match nodespace_core::schema::update_schema(
                    ns,
                    UpdateSchemaParams {
                        schema_id: owner,
                        add_field_values: Some(vec![FieldValueAddition {
                            field: local.name.clone(),
                            values: missing,
                        }]),
                        ..Default::default()
                    },
                )
                .await
                {
                    Ok(_) => done.values_added += count,
                    Err(e) => done.problems.push(problem(e.to_string(), false)),
                }
            }
        }
    }
    for entry in &d.relationships {
        let name = plain(&entry.relationship.name);
        let problem = |detail: String, clash: bool| Problem {
            schema: plain(&entry.schema),
            name: name.clone(),
            detail,
            clash,
        };
        let Some(_) = ns.get_schema_node(&entry.schema).await.ok().flatten() else {
            done.problems
                .push(problem("this device has no such type".into(), false));
            continue;
        };
        if !chain.contains(&entry.schema) {
            done.problems.push(problem(
                format!(
                    "the item is of type {row_type}, which does not extend {}",
                    plain(&entry.schema)
                ),
                false,
            ));
            continue;
        }
        let mut local: Option<SchemaRelationship> = None;
        for id in &chain {
            if let Some(s) = ns.get_schema_node(id).await.ok().flatten() {
                if let Some(r) = s
                    .relationships
                    .iter()
                    .find(|r| r.name == entry.relationship.name)
                {
                    local = Some(r.clone());
                    break;
                }
            }
        }
        match local {
            Some(local) if same_relationship(&local, &entry.relationship) => {}
            Some(local) => done.problems.push(problem(
                format!(
                    "here: {}; there: {}",
                    describe_relationship(&local),
                    describe_relationship(&entry.relationship)
                ),
                true,
            )),
            None => {
                match nodespace_core::schema::update_schema(
                    ns,
                    UpdateSchemaParams {
                        schema_id: entry.schema.clone(),
                        add_relationships: Some(vec![entry.relationship.clone()]),
                        ..Default::default()
                    },
                )
                .await
                {
                    Ok(_) => done.added += 1,
                    Err(e) => done.problems.push(problem(e.to_string(), false)),
                }
            }
        }
    }
    done
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodespace_core::SqliteStore;
    use serde_json::json;
    use std::sync::Arc;

    async fn device() -> (tempfile::TempDir, Arc<NodeService>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut store = Arc::new(
            SqliteStore::new(dir.path().join("db"))
                .await
                .expect("store"),
        );
        let ns = NodeService::new(&mut store).await.expect("node service");
        (dir, Arc::new(ns))
    }

    async fn update(ns: &Arc<NodeService>, params: Value) {
        nodespace_core::schema::handle_update_schema(ns, params)
            .await
            .expect("update_schema");
    }

    fn status_field(values: &[&str], extensible: bool) -> Value {
        json!({
            "name": "work_status", "type": "enum",
            "coreValues": values.iter().map(|v| json!({"value": v, "label": v})).collect::<Vec<_>>(),
            "extensible": extensible,
        })
    }

    async fn declare_on_a(ns: &Arc<NodeService>) {
        update(
            ns,
            json!({ "schema_id": "decision", "add_fields": [status_field(&["open", "done"], false)] }),
        )
        .await;
    }

    fn decision_props(value: &str) -> Value {
        json!({ "decision": { "work_status": value } })
    }

    #[tokio::test]
    async fn a_row_carries_the_user_field_it_has_a_value_for_and_nothing_else() {
        let (_d, a) = device().await;
        assert!(collect(&a, "decision", &decision_props("open"))
            .await
            .unwrap()
            .is_none());
        declare_on_a(&a).await;
        let d = collect(&a, "decision", &decision_props("open"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(d.fields.len(), 1);
        assert_eq!(d.fields[0].schema, "decision");
        assert_eq!(d.fields[0].field.name, "work_status");
        assert!(
            d.relationships.is_empty(),
            "core's own relationships are never sent"
        );
        // No value for it: nothing depends on the field, so nothing is sent.
        assert!(collect(&a, "decision", &json!({ "decision": {} }))
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn a_fresh_device_declares_the_field_and_the_row_then_applies() {
        let (_da, a) = device().await;
        let (_db, b) = device().await;
        declare_on_a(&a).await;
        let d = collect(&a, "decision", &decision_props("open"))
            .await
            .unwrap()
            .unwrap();
        // Before: core on B refuses the value (the failure this exists to prevent).
        let refused = b
            .create_node(nodespace_core::Node::new(
                "decision".into(),
                "x".into(),
                decision_props("open"),
            ))
            .await;
        assert!(refused.is_err());
        let done = declare(&b, "decision", &d).await;
        assert_eq!(
            done,
            Declared {
                added: 1,
                values_added: 0,
                problems: vec![]
            }
        );
        let id = b
            .create_node(nodespace_core::Node::new(
                "decision".into(),
                "x".into(),
                decision_props("open"),
            ))
            .await
            .expect("applies once declared");
        assert!(b.get_node(&id).await.unwrap().is_some());
        // The declared field is a user field, never over what is there, and again is a no-op.
        let again = declare(&b, "decision", &d).await;
        assert_eq!(again, Declared::default());
        let schema = b.get_schema_node("decision").await.unwrap().unwrap();
        let f = schema
            .custom_fields
            .iter()
            .find(|f| f.name == "work_status")
            .unwrap();
        assert_eq!(f.protection, SchemaProtectionLevel::User);
    }

    #[tokio::test]
    async fn the_protection_a_peer_claims_is_not_taken() {
        let (_da, a) = device().await;
        let (_db, b) = device().await;
        declare_on_a(&a).await;
        let mut d = collect(&a, "decision", &decision_props("open"))
            .await
            .unwrap()
            .unwrap();
        d.fields[0].field.protection = SchemaProtectionLevel::System;
        declare(&b, "decision", &d).await;
        let schema = b.get_schema_node("decision").await.unwrap().unwrap();
        let f = schema
            .custom_fields
            .iter()
            .find(|f| f.name == "work_status")
            .unwrap();
        assert_eq!(f.protection, SchemaProtectionLevel::User);
    }

    #[tokio::test]
    async fn a_different_type_is_a_clash_that_changes_nothing() {
        let (_da, a) = device().await;
        let (_db, b) = device().await;
        declare_on_a(&a).await;
        update(
            &b,
            json!({ "schema_id": "decision", "add_fields": [{ "name": "work_status", "type": "text" }] }),
        )
        .await;
        let d = collect(&a, "decision", &decision_props("open"))
            .await
            .unwrap()
            .unwrap();
        let done = declare(&b, "decision", &d).await;
        assert_eq!(done.added, 0);
        assert_eq!(done.problems.len(), 1);
        let p = &done.problems[0];
        assert!(p.clash);
        assert_eq!(
            (p.schema.as_str(), p.name.as_str()),
            ("decision", "work_status")
        );
        assert!(p
            .status_line()
            .contains("decision.work_status is defined differently"));
        assert!(p.reason().starts_with(PROBLEM_PREFIX));
        let schema = b.get_schema_node("decision").await.unwrap().unwrap();
        let f = schema
            .custom_fields
            .iter()
            .find(|f| f.name == "work_status")
            .unwrap();
        assert_eq!(
            f.field_type,
            SchemaFieldType::Text,
            "the local definition is untouched"
        );
    }

    #[tokio::test]
    async fn two_plain_types_that_differ_are_a_clash() {
        let (_da, a) = device().await;
        let (_db, b) = device().await;
        update(&a, json!({ "schema_id": "decision", "add_fields": [{ "name": "effort", "type": "number" }] })).await;
        update(&b, json!({ "schema_id": "decision", "add_fields": [{ "name": "effort", "type": "text" }] })).await;
        let d = collect(&a, "decision", &json!({ "decision": { "effort": 3 } }))
            .await
            .unwrap()
            .unwrap();
        let done = declare(&b, "decision", &d).await;
        assert!(
            done.problems.len() == 1 && done.problems[0].clash,
            "{done:?}"
        );
        assert!(
            done.problems[0].detail.contains("here it is text"),
            "{done:?}"
        );
    }

    #[tokio::test]
    async fn an_enum_with_values_the_local_field_cannot_take_is_a_clash_and_an_extensible_one_takes_them(
    ) {
        let (_da, a) = device().await;
        declare_on_a(&a).await;
        let d = collect(&a, "decision", &decision_props("open"))
            .await
            .unwrap()
            .unwrap();

        let (_db, fixed) = device().await;
        update(
            &fixed,
            json!({ "schema_id": "decision", "add_fields": [status_field(&["open"], false)] }),
        )
        .await;
        let done = declare(&fixed, "decision", &d).await;
        assert!(
            done.problems.len() == 1 && done.problems[0].clash,
            "{done:?}"
        );

        let (_dc, open) = device().await;
        update(
            &open,
            json!({ "schema_id": "decision", "add_fields": [status_field(&["open"], true)] }),
        )
        .await;
        let done = declare(&open, "decision", &d).await;
        assert!(done.problems.is_empty(), "{done:?}");
        assert_eq!(done.values_added, 1);
    }

    #[tokio::test]
    async fn a_relationship_is_declared_and_a_different_one_is_a_clash() {
        let (_da, a) = device().await;
        let (_db, b) = device().await;
        let rel = |card: &str| {
            json!({ "name": "described_by", "targetType": "text", "direction": "out", "cardinality": card,
                    "reverseName": "describes", "reverseCardinality": "many" })
        };
        update(
            &a,
            json!({ "schema_id": "decision", "add_relationships": [rel("many")] }),
        )
        .await;
        let d = collect(&a, "decision", &json!({ "decision": {} }))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(d.relationships.len(), 1);
        assert_eq!(declare(&b, "decision", &d).await.added, 1);
        assert_eq!(
            declare(&b, "decision", &d).await,
            Declared::default(),
            "idempotent"
        );

        let (_dc, c) = device().await;
        update(
            &c,
            json!({ "schema_id": "decision", "add_relationships": [rel("one")] }),
        )
        .await;
        let done = declare(&c, "decision", &d).await;
        assert_eq!(done.problems.len(), 1);
        assert!(done.problems[0].clash);
        assert!(
            done.problems[0].detail.contains("here: out one"),
            "{:?}",
            done.problems[0]
        );
    }

    #[tokio::test]
    async fn a_removed_field_is_no_longer_sent_and_a_peer_keeps_what_it_has() {
        let (_da, a) = device().await;
        let (_db, b) = device().await;
        declare_on_a(&a).await;
        let d = collect(&a, "decision", &decision_props("open"))
            .await
            .unwrap()
            .unwrap();
        declare(&b, "decision", &d).await;
        update(
            &a,
            json!({ "schema_id": "decision", "remove_fields": ["work_status"], "force": true }),
        )
        .await;
        assert!(collect(&a, "decision", &decision_props("open"))
            .await
            .unwrap()
            .is_none());
        let schema = b.get_schema_node("decision").await.unwrap().unwrap();
        assert!(
            schema.custom_fields.iter().any(|f| f.name == "work_status"),
            "removal does not travel"
        );
    }

    #[test]
    fn the_key_is_added_to_a_row_body_and_stripped_from_a_pulled_one() {
        let d = Declarations {
            v: VERSION,
            ..Declarations::default()
        };
        let mut row = json!({ "properties": { "decision": { "a": 1 } } });
        attach(&mut row, &d);
        assert!(carries_declarations(&row["properties"]));
        assert_eq!(
            *without_declarations(&row["properties"]),
            json!({ "decision": { "a": 1 } })
        );
        assert!(matches!(
            without_declarations(&json!({ "x": 1 })),
            Cow::Borrowed(_)
        ));
        assert!(read(&row["properties"]).unwrap().is_ok());
        let mut newer = row.clone();
        newer["properties"][KEY]["v"] = json!(2);
        assert!(read(&newer["properties"]).unwrap().is_err());
    }
}

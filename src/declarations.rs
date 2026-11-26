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
    /// A relationship, not a field: its rows do not depend on it, so it is reported in the
    /// log and never holds a row.
    pub relationship: bool,
}

/// The most entries (fields and relationships) one row may carry a definition for, and the most
/// bytes the definition may take. A peer chooses both, so both are bounded: a larger one parks
/// the row with a named status and declares nothing.
///
/// The sender publishes at most this much ([`collect`] drops the entries past it, in a fixed order).
/// A receiver applies the cap to what it is MISSING (a device that already declares everything a
/// row names takes the row whatever its size); only a definition that is itself larger than
/// [`RAW_MAX_ENTRIES`] / [`RAW_MAX_BYTES`] is refused unread, so a peer cannot make a device read
/// the schemas thousands of times.
pub const MAX_ENTRIES: usize = 32;
pub const MAX_BYTES: usize = 16 * 1024;
pub const RAW_MAX_ENTRIES: usize = 1024;
pub const RAW_MAX_BYTES: usize = 1024 * 1024;

/// The longest text of a peer's or core's wording shown in a status line.
const MAX_DETAIL: usize = 120;

/// `text` as one short plain line: control characters become spaces, then it is cut.
fn bounded(text: &str) -> String {
    let flat: String = text
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let mut out: String = flat.chars().take(MAX_DETAIL).collect();
    if flat.chars().count() > MAX_DETAIL {
        out.push_str("...");
    }
    out
}

/// Is the definition a row carries absurdly large (see [`RAW_MAX_ENTRIES`], [`RAW_MAX_BYTES`])?
/// Refused unread. What a device is missing is capped separately, in [`declare`].
pub fn too_large(properties: &Value) -> Option<Problem> {
    let raw = properties.get(KEY)?;
    let entries = ["fields", "relationships"]
        .iter()
        .filter_map(|k| raw.get(k).and_then(Value::as_array))
        .map(Vec::len)
        .sum::<usize>();
    (entries > RAW_MAX_ENTRIES || raw.to_string().len() > RAW_MAX_BYTES).then(too_large_problem)
}

fn too_large_problem() -> Problem {
    Problem {
        schema: String::new(),
        name: String::new(),
        detail: "the definition sent with the item is too large".to_string(),
        clash: false,
        relationship: false,
    }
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
        let what = match (self.schema.is_empty(), self.name.is_empty()) {
            (true, _) => "a definition".to_string(),
            (false, true) => self.schema.clone(),
            (false, false) => format!("{}.{}", self.schema, self.name),
        };
        let detail = bounded(&self.detail);
        if self.clash {
            format!(
                "{what} is defined differently here and on another device ({detail}); nothing was changed"
            )
        } else {
            format!("{what} could not be declared here ({detail})")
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
        // A user-defined type travels as a node, so the types a peer needs are not sent for it.
        if !schema.is_core {
            continue;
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
    trim_to_cap(&mut out);
    Ok(if out.is_empty() { None } else { Some(out) })
}

/// Keep what a row may carry ([`MAX_ENTRIES`] entries, [`MAX_BYTES`] bytes): the entries are in
/// name order, so the ones past the cap are dropped from the end, relationships before fields. A
/// device that then lacks a dropped field parks the row as for any field nobody has declared.
fn trim_to_cap(d: &mut Declarations) {
    let before = d.fields.len() + d.relationships.len();
    d.fields.truncate(MAX_ENTRIES);
    d.relationships
        .truncate(MAX_ENTRIES.saturating_sub(d.fields.len()));
    while serde_json::to_string(&*d).map_or(0, |t| t.len()) > MAX_BYTES && !d.is_empty() {
        if d.relationships.pop().is_none() {
            d.fields.pop();
        }
    }
    let after = d.fields.len() + d.relationships.len();
    if after < before {
        tracing::warn!(kept = after, dropped = before - after, "a row carries more custom definitions than one row may send; the rest are not sent with it");
    }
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

/// One write `declare` has checked and is ready to make.
enum Action {
    Field(String, SchemaField),
    Values(String, FieldValueAddition),
    Relationship(String, SchemaRelationship),
}

/// Is what this device would have to declare more than one row may send?
fn missing_too_large(actions: &[Action]) -> bool {
    let size = |a: &Action| match a {
        Action::Field(_, f) => serde_json::to_string(f).map_or(0, |t| t.len()),
        Action::Values(_, v) => v.values.iter().map(|x| x.value.len() + x.label.len()).sum(),
        Action::Relationship(_, r) => serde_json::to_string(r).map_or(0, |t| t.len()),
    };
    actions.len() > MAX_ENTRIES || actions.iter().map(size).sum::<usize>() > MAX_BYTES
}

async fn write(ns: &std::sync::Arc<NodeService>, action: Action, done: &mut Declared) {
    let (_schema, params, values, problem) = match action {
        Action::Field(schema, field) => (
            schema.clone(),
            UpdateSchemaParams {
                schema_id: schema.clone(),
                add_fields: Some(vec![field.clone()]),
                ..Default::default()
            },
            0,
            Problem {
                schema,
                name: plain(&field.name),
                detail: String::new(),
                clash: false,
                relationship: false,
            },
        ),
        Action::Values(schema, addition) => {
            let count = addition.values.len();
            let name = plain(&addition.field);
            (
                schema.clone(),
                UpdateSchemaParams {
                    schema_id: schema.clone(),
                    add_field_values: Some(vec![addition]),
                    ..Default::default()
                },
                count,
                Problem {
                    schema,
                    name,
                    detail: String::new(),
                    clash: false,
                    relationship: false,
                },
            )
        }
        Action::Relationship(schema, rel) => (
            schema.clone(),
            UpdateSchemaParams {
                schema_id: schema.clone(),
                add_relationships: Some(vec![rel.clone()]),
                ..Default::default()
            },
            0,
            Problem {
                schema,
                name: plain(&rel.name),
                detail: String::new(),
                clash: false,
                relationship: true,
            },
        ),
    };
    match nodespace_core::schema::update_schema(ns, params).await {
        Ok(_) if values > 0 => done.values_added += values,
        Ok(_) => done.added += 1,
        Err(e) => done.problems.push(Problem {
            detail: e.to_string(),
            ..problem
        }),
    }
}

/// Declare what `declarations` (read from a row of `row_type`) names and this device lacks.
/// Never changes a definition this device already has. Every definition is checked against the
/// schemas as they stand BEFORE anything is written, and the fields are declared only if all of
/// them pass (the relationships likewise, as a separate group: a row does not depend on them),
/// so a clash leaves the type exactly as it was. Core can still refuse a write it accepted on
/// the check (for instance a relationship to a type that has just gone); the entries before it
/// stay declared and the refusal is reported. Reads only when all definitions are present.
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
                relationship: false,
            });
            return done;
        }
    };
    let mut field_actions = Vec::new();
    let mut field_problems = Vec::new();
    for entry in &d.fields {
        let name = plain(&entry.field.name);
        let problem = |detail: String, clash: bool| Problem {
            schema: plain(&entry.schema),
            name: name.clone(),
            detail,
            clash,
            relationship: false,
        };
        let Some(schema) = ns.get_schema_node(&entry.schema).await.ok().flatten() else {
            field_problems.push(problem("this device has no such type".into(), false));
            continue;
        };
        if !schema.is_core {
            // A user-defined type's fields travel with its own schema node.
            continue;
        }
        if !chain.contains(&entry.schema) {
            field_problems.push(problem(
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
                field_actions.push(Action::Field(entry.schema.clone(), field));
            }
            Some(local) => {
                if local.field_type != entry.field.field_type {
                    field_problems.push(problem(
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
                if !extensible {
                    let names: Vec<&str> = missing.iter().map(|v| v.value.as_str()).collect();
                    field_problems.push(problem(
                        format!("there it also allows {}", names.join(", ")),
                        true,
                    ));
                    continue;
                }
                let owner = owners
                    .get(&local.name)
                    .cloned()
                    .unwrap_or_else(|| entry.schema.clone());
                field_actions.push(Action::Values(
                    owner,
                    FieldValueAddition {
                        field: local.name.clone(),
                        values: missing,
                    },
                ));
            }
        }
    }
    if field_problems.is_empty() && missing_too_large(&field_actions) {
        field_problems.push(too_large_problem());
    }
    if field_problems.is_empty() {
        for action in field_actions {
            write(ns, action, &mut done).await;
        }
    } else {
        done.problems.extend(field_problems);
    }

    let mut rel_actions = Vec::new();
    let mut rel_problems = Vec::new();
    for entry in &d.relationships {
        let name = plain(&entry.relationship.name);
        let problem = |detail: String, clash: bool| Problem {
            schema: plain(&entry.schema),
            name: name.clone(),
            detail,
            clash,
            relationship: true,
        };
        // A user-defined type's relationships are not sent; one that arrives is ignored.
        match ns.get_schema_node(&entry.schema).await.ok().flatten() {
            Some(s) if s.is_core => {}
            _ => continue,
        }
        if !chain.contains(&entry.schema) {
            rel_problems.push(problem(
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
            Some(local) => rel_problems.push(problem(
                format!(
                    "here: {}; there: {}",
                    describe_relationship(&local),
                    describe_relationship(&entry.relationship)
                ),
                true,
            )),
            None => rel_actions.push(Action::Relationship(
                entry.schema.clone(),
                entry.relationship.clone(),
            )),
        }
    }
    if rel_problems.is_empty() && missing_too_large(&rel_actions) {
        rel_problems.push(Problem {
            relationship: true,
            ..too_large_problem()
        });
    }
    if rel_problems.is_empty() {
        for action in rel_actions {
            write(ns, action, &mut done).await;
        }
    } else {
        done.problems.extend(rel_problems);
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

    #[tokio::test]
    async fn a_user_defined_type_sends_and_takes_no_relationship_definition() {
        let (_da, a) = device().await;
        let made = nodespace_core::schema::handle_create_schema(
            &a,
            json!({ "name": "Invoice", "fields": [{ "name": "amount", "type": "text" }] }),
        )
        .await
        .unwrap();
        let id = made["schemaId"].as_str().unwrap().to_string();
        update(
            &a,
            json!({ "schema_id": id, "add_relationships": [{ "name": "billed_to", "targetType": "text",
                "direction": "out", "cardinality": "one", "reverseName": "bills", "reverseCardinality": "many" }] }),
        )
        .await;
        assert!(collect(&a, &id, &json!({ id.clone(): {} }))
            .await
            .unwrap()
            .is_none());
        // One that arrives anyway is ignored, with or without the type here.
        let (_db, b) = device().await;
        let d = Declarations {
            v: VERSION,
            fields: vec![],
            relationships: vec![RelationshipDeclaration {
                schema: id.clone(),
                relationship: a.get_schema_node(&id).await.unwrap().unwrap().relationships[0]
                    .clone(),
            }],
        };
        assert_eq!(declare(&b, &id, &d).await, Declared::default());
        assert_eq!(declare(&a, &id, &d).await, Declared::default());
    }

    #[tokio::test]
    async fn a_clash_declares_none_of_the_fields_and_a_relationship_problem_holds_no_row() {
        let (_da, a) = device().await;
        let (_db, b) = device().await;
        update(
            &a,
            json!({ "schema_id": "decision", "add_fields": [
            { "name": "effort", "type": "number" }, { "name": "owner_note", "type": "text" }] }),
        )
        .await;
        update(&b, json!({ "schema_id": "decision", "add_fields": [{ "name": "effort", "type": "text" }] })).await;
        let d = collect(
            &a,
            "decision",
            &json!({ "decision": { "effort": 1, "owner_note": "x" } }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(d.fields.len(), 2);
        let done = declare(&b, "decision", &d).await;
        assert_eq!(
            done.added, 0,
            "owner_note is not declared when effort clashes"
        );
        let schema = b.get_schema_node("decision").await.unwrap().unwrap();
        assert!(!schema.custom_fields.iter().any(|f| f.name == "owner_note"));
        assert!(done.problems.iter().all(|p| !p.relationship));
    }

    #[test]
    fn an_oversized_definition_is_named_and_shown_text_is_bounded() {
        let many = json!({ KEY: { "v": 1, "relationships": [],
            "fields": (0..=RAW_MAX_ENTRIES).map(|i| json!({ "schema": "decision", "field": { "name": format!("f{i}"), "type": "text" } })).collect::<Vec<_>>() } });
        let p = too_large(&many).expect("too many entries");
        assert!(p.status_line().contains("too large"));
        let big = json!({ KEY: { "v": 1, "fields": [], "relationships": [], "pad": "x".repeat(RAW_MAX_BYTES) } });
        assert!(too_large(&big).is_some(), "too many bytes");
        assert!(
            too_large(&json!({ KEY: { "v": 1, "fields": [], "relationships": [] } })).is_none()
        );
        let long = Problem {
            schema: "decision".into(),
            name: "work_status".into(),
            detail: format!("a\nb{}", "z".repeat(5000)),
            clash: true,
            relationship: false,
        };
        let line = long.status_line();
        assert!(line.len() < 400 && !line.contains('\n'), "{}", line.len());
        assert!(long.reason().len() < 420);
    }

    #[tokio::test]
    async fn the_local_only_flag_of_a_definition_travels_and_a_stripped_value_sends_none() {
        let (_da, a) = device().await;
        let (_db, b) = device().await;
        update(&a, json!({ "schema_id": "decision", "add_fields": [{ "name": "scratch", "type": "text", "localOnly": true }] })).await;
        // The value is removed from the row before the writer sees it, so nothing is sent for it.
        assert!(collect(&a, "decision", &json!({ "decision": {} }))
            .await
            .unwrap()
            .is_none());
        let d = collect(&a, "decision", &json!({ "decision": { "scratch": "v" } }))
            .await
            .unwrap()
            .unwrap();
        assert!(d.fields[0].field.local_only);
        declare(&b, "decision", &d).await;
        let schema = b.get_schema_node("decision").await.unwrap().unwrap();
        assert!(
            schema
                .custom_fields
                .iter()
                .find(|f| f.name == "scratch")
                .unwrap()
                .local_only
        );
    }

    fn text_fields(n: usize) -> Vec<Value> {
        (0..n)
            .map(|i| json!({ "name": format!("f{i:03}"), "type": "text" }))
            .collect()
    }

    #[tokio::test]
    async fn the_sender_publishes_at_most_the_cap_in_a_fixed_order() {
        let (_d, a) = device().await;
        update(
            &a,
            json!({ "schema_id": "decision", "add_fields": text_fields(MAX_ENTRIES + 8) }),
        )
        .await;
        let held: serde_json::Map<String, Value> = (0..MAX_ENTRIES + 8)
            .map(|i| (format!("f{i:03}"), json!("v")))
            .collect();
        let props = json!({ "decision": held });
        let d = collect(&a, "decision", &props).await.unwrap().unwrap();
        assert_eq!(d.fields.len(), MAX_ENTRIES);
        assert_eq!(d.fields[0].field.name, "f000", "the first names are kept");
        assert!(serde_json::to_string(&d).unwrap().len() <= MAX_BYTES);
        let again = collect(&a, "decision", &props).await.unwrap().unwrap();
        assert_eq!(
            serde_json::to_string(&d).unwrap(),
            serde_json::to_string(&again).unwrap()
        );
    }

    #[tokio::test]
    async fn a_device_that_already_declares_everything_takes_a_large_definition_and_one_missing_too_much_does_not(
    ) {
        let (_da, a) = device().await;
        let (_db, have) = device().await;
        let (_dc, lack) = device().await;
        let n = MAX_ENTRIES + 8;
        update(
            &a,
            json!({ "schema_id": "decision", "add_fields": text_fields(n) }),
        )
        .await;
        update(
            &have,
            json!({ "schema_id": "decision", "add_fields": text_fields(n) }),
        )
        .await;
        let big = Declarations {
            v: VERSION,
            fields: a
                .get_schema_node("decision")
                .await
                .unwrap()
                .unwrap()
                .custom_fields
                .into_iter()
                .map(|field| FieldDeclaration {
                    schema: "decision".into(),
                    field,
                })
                .collect(),
            relationships: vec![],
        };
        assert_eq!(big.fields.len(), n);
        assert_eq!(declare(&have, "decision", &big).await, Declared::default());
        let done = declare(&lack, "decision", &big).await;
        assert_eq!(done.added, 0);
        assert!(
            done.problems.len() == 1 && done.problems[0].status_line().contains("too large"),
            "{done:?}"
        );
        let schema = lack.get_schema_node("decision").await.unwrap().unwrap();
        assert!(schema.custom_fields.is_empty(), "nothing declared");
    }

    #[tokio::test]
    async fn the_sender_also_keeps_to_the_byte_cap() {
        let (_d, a) = device().await;
        let fields: Vec<Value> = (0..20)
            .map(|i| json!({ "name": format!("g{i:02}"), "type": "text", "description": "d".repeat(2000) }))
            .collect();
        update(&a, json!({ "schema_id": "decision", "add_fields": fields })).await;
        let held: serde_json::Map<String, Value> =
            (0..20).map(|i| (format!("g{i:02}"), json!("v"))).collect();
        let d = collect(&a, "decision", &json!({ "decision": held }))
            .await
            .unwrap()
            .unwrap();
        assert!(!d.fields.is_empty() && d.fields.len() < 20);
        assert!(serde_json::to_string(&d).unwrap().len() <= MAX_BYTES);
    }
}

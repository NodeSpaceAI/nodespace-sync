//! Field-wise merge of one note that two devices changed while apart.
//!
//! A note carries two independent kinds of state: its **content** (text, properties,
//! type, lifecycle) and its **place** in the outline (the parent `has_child` edge).
//! Core bumps a node's version and `modified_at` for BOTH kinds of change (a move
//! writes the node row too), so comparing node versions or node times cannot tell
//! which kind changed. Treating the node as one unit let a move wipe out a text edit
//! made on another device, and a text edit send a move back, depending on which side
//! pushed first.
//!
//! The two kinds are decided separately here:
//!
//! * **Content** is a three-way merge against the content the device last synced with
//!   the cloud (its [fingerprint](content_fingerprint), kept in the per-node sync
//!   state). A side that still holds the base content did not edit it, so the other
//!   side's content stands without any conflict. Only when both sides changed it does
//!   last-writer-wins by `modified_at` apply, with the loser journaled.
//! * **Place** is decided from the parent edges' own timestamps, never the nodes'
//!   (see [`structural_verdict`]).
//!
//! The fingerprint only ever errs towards "edited": a missing or outdated one reads as
//! a local edit, which is the behaviour before the merge existed.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::push::supabase::{local_parent_edge_wins, LocalParent};

/// Append `value` to `out` as canonical JSON: object keys sorted at every depth, so
/// two equal values serialise identically whatever order their keys were built in.
fn write_canonical(value: &Value, out: &mut String) {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            out.push('{');
            for (i, key) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String(key.clone()).to_string());
                out.push(':');
                write_canonical(&map[key], out);
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_canonical(item, out);
            }
            out.push(']');
        }
        other => out.push_str(&other.to_string()),
    }
}

/// A stable digest of everything a pushed node row replicates as content: its type,
/// text, properties (as pushed: the machine-bound ones already stripped) and
/// lifecycle. The same inputs always give the same digest on every device, and a node
/// digests as it did under the builds that held Sync's state fields in the subtype
/// buckets (a digest recorded as "last synced" before an upgrade still matches).
pub fn content_fingerprint(
    node_type: &str,
    content: &str,
    properties: &Value,
    lifecycle_status: &str,
) -> String {
    let mut canonical = String::new();
    canonical.push('[');
    // The digest is taken over the form earlier builds recorded their digests in (see
    // `node_kinds::digest_properties`), so an unchanged node keeps its digest.
    let properties = crate::node_kinds::digest_properties(properties);
    for part in [
        Value::String(crate::node_kinds::digest_node_type(node_type).to_owned()),
        Value::String(content.to_owned()),
        properties.into_owned(),
        Value::String(lifecycle_status.to_owned()),
    ] {
        write_canonical(&part, &mut canonical);
        canonical.push(',');
    }
    canonical.push(']');
    let digest = Sha256::digest(canonical.as_bytes());
    let whole: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    // The digest of the text alone rides after a dot, so "did the TEXT change" can be
    // told from "did anything change" (a checkbox, an archive) with no second store.
    format!("{whole}.{}", text_digest(content))
}

/// A digest of a note's text alone.
fn text_digest(content: &str) -> String {
    Sha256::digest(content.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// The part of a fingerprint that identifies the whole content: everything before the dot.
/// A fingerprint stored by a build before the text digest existed is only this part (64
/// hex characters, made the same way), so it compares equal to a new one of the same
/// content.
fn hash_part(fingerprint: &str) -> &str {
    fingerprint
        .split_once('.')
        .map_or(fingerprint, |(whole, _)| whole)
}

/// Do two fingerprints stand for the same content (type, text, properties, lifecycle)?
/// Compare fingerprints with this, never with `==`: a stored one may be in the old
/// format, and it must not read as a change of a note nobody touched.
pub fn same_content(a: &str, b: &str) -> bool {
    hash_part(a) == hash_part(b)
}

/// Does the fingerprint carry a digest of the text alone (the current format)?
pub fn has_text_part(fingerprint: &str) -> bool {
    fingerprint.contains('.')
}

/// Do two fingerprints carry the same text (whatever else differs)? Fingerprints
/// without a text part (not produced by [`content_fingerprint`]) are compared whole.
pub fn same_text(a: &str, b: &str) -> bool {
    match (a.split_once('.'), b.split_once('.')) {
        (Some((_, x)), Some((_, y))) => x == y,
        _ => a == b,
    }
}

/// The fingerprint of a cloud-shaped node row (what `node_row` builds, or what a
/// probe reads back). `None` when the row lacks one of the content columns.
pub fn fingerprint_of_row(row: &Value) -> Option<String> {
    Some(fingerprint_of_cloud_columns(
        row.get("node_type")?.as_str()?,
        row.get("content")?.as_str()?,
        row.get("properties")?,
        row.get("lifecycle_status")?.as_str()?,
    ))
}

/// The fingerprint of the content columns of a row read from the cloud. A person row an
/// earlier build wrote can still hold the retired status (`plugin:auth_status`, or a bare
/// `auth_status` of `local` / `bound`), which no local node carries: it is left out here
/// as it is when a row is built, so the two forms of one person compare equal.
pub fn fingerprint_of_cloud_columns(
    node_type: &str,
    content: &str,
    properties: &Value,
    lifecycle_status: &str,
) -> String {
    content_fingerprint(
        node_type,
        content,
        &crate::declarations::without_declarations(&crate::node_kinds::without_dead_person_state(
            &crate::node_kinds::without_schema_definition_extras(node_type, properties),
        )),
        lifecycle_status,
    )
}

/// The fingerprint of a local node, as it would be pushed.
pub fn fingerprint_of_node(node: &nodespace_core::Node) -> String {
    // The properties as they are pushed (the machine-bound ones stripped).
    let row = crate::migration::push::node_row(node);
    content_fingerprint(
        &node.node_type,
        &node.content,
        row.get("properties").unwrap_or(&Value::Null),
        &node.lifecycle_status,
    )
}

/// How the content of a note that both sides hold at different content resolves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContentMerge {
    /// Both sides hold the same content: there is no content to merge, only the place
    /// can differ.
    Same,
    /// This device still holds the content it last synced: it edited nothing, so the
    /// cloud's content stands. Nothing is pushed and nothing is lost.
    TakeCloud,
    /// The cloud still holds the content this device last synced: only this device
    /// edited it, so its content stands whatever the clocks say.
    PushLocal,
    /// Both sides changed the content (or the base is unknown): last-writer-wins by
    /// `modified_at`, the loser journaled.
    Conflict,
}

/// Three-way merge of content fingerprints. `base` is the fingerprint this device
/// last synced; `local` and `cloud` are the current sides.
pub fn merge_content(base: Option<&str>, local: &str, cloud: &str) -> ContentMerge {
    if same_content(local, cloud) {
        return ContentMerge::Same;
    }
    match base {
        Some(base) if same_content(local, base) && !same_content(cloud, base) => {
            ContentMerge::TakeCloud
        }
        Some(base) if same_content(cloud, base) && !same_content(local, base) => {
            ContentMerge::PushLocal
        }
        _ => ContentMerge::Conflict,
    }
}

/// Did this device move the note since it last synced it? Core bumps a node's version
/// for a move as it does for a text edit, so the version alone cannot say: but a row
/// whose version is past the one it was last confirmed at while its content is still
/// exactly the synced content carries no edit, so what bumped it was a change of place.
/// A row that also changed text says nothing about its place and counts as not moved
/// (a loss is then simply not recorded as a lost move; the text decides on its own).
pub fn moved_without_edit(
    synced_content: Option<&str>,
    local_content: &str,
    local_version: u64,
    confirmed_local_version: u64,
) -> bool {
    synced_content.is_some_and(|synced| same_content(synced, local_content))
        && local_version > confirmed_local_version
}

/// How the place of a note that sits under different parents locally and in the cloud
/// resolves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StructuralVerdict {
    /// Same parent on both sides, or nothing readable to compare.
    Nothing,
    /// This device's move is the newer one: the cloud's parent edge is moved to it.
    LocalWins,
    /// The cloud's parent edge is the newer one: the device adopts it (the
    /// relationship replay moves the note locally).
    CloudWins,
}

/// Decide the place of a note from its parent edges. Compares the LOCAL edge's own
/// `modified_at` with the age of the CLOUD edge (when its writer made the move, else
/// when the cloud wrote it); a node's time conflates content and place and is never
/// used. A move to the root leaves no local edge to time: it wins exactly when the
/// cloud's current parent edge is one this device already knew (`cloud_edge_known`),
/// i.e. the cloud has not changed since this device last saw it, so the difference
/// is this device's own move; an edge it never saw is another device's newer move.
///
/// A local parent edge the cloud gave this device (`local_edge_local_only` false) is no
/// move made here and never wins. A tie or missing evidence declines (see
/// [`local_parent_edge_wins`]).
pub fn structural_verdict(
    local_parent: &LocalParent,
    cloud_parent: Option<&str>,
    local_edge_modified_at: Option<DateTime<Utc>>,
    cloud_edge_at: Option<DateTime<Utc>>,
    cloud_edge_known: bool,
    local_edge_local_only: bool,
) -> StructuralVerdict {
    match local_parent {
        LocalParent::Unknown => StructuralVerdict::Nothing,
        LocalParent::Under(parent) if Some(parent.as_str()) == cloud_parent => {
            StructuralVerdict::Nothing
        }
        LocalParent::Root if cloud_parent.is_none() => StructuralVerdict::Nothing,
        LocalParent::Root => {
            if cloud_edge_known {
                StructuralVerdict::LocalWins
            } else {
                StructuralVerdict::CloudWins
            }
        }
        // The local parent edge is one the cloud gave this device: the cloud has since
        // moved the note elsewhere and this device did not, whatever the edge's local
        // time says (applying or reordering an edge bumps it).
        LocalParent::Under(_) if !local_edge_local_only => StructuralVerdict::CloudWins,
        LocalParent::Under(_) => {
            if local_parent_edge_wins(local_edge_modified_at, cloud_edge_at) {
                StructuralVerdict::LocalWins
            } else {
                StructuralVerdict::CloudWins
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ts(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    /// The same for a field a user-defined type declares itself: once the daemon has
    /// resolved the type's chain, the fingerprint (and the row it is taken over) never
    /// carries it.
    #[test]
    fn a_user_types_local_only_change_does_not_change_a_nodes_fingerprint() {
        let ty = "user-type-fingerprint";
        crate::local_only::remember_chain(
            ty,
            Some(crate::local_only::resolved_chain(
                &[nodespace_core::models::SchemaField {
                    name: "secret_path".into(),
                    local_only: true,
                    ..Default::default()
                }],
                &std::collections::HashMap::from([("secret_path".to_string(), ty.to_string())]),
                vec![ty.to_string()],
            )),
        );
        let node = |path: &str| {
            nodespace_core::Node::new_with_id(
                "u1".into(),
                ty.into(),
                "note".into(),
                json!({ ty: {"secret_path": path, "label": "l"} }),
            )
        };
        assert_eq!(
            fingerprint_of_node(&node("/a")),
            fingerprint_of_node(&node("/b"))
        );
        let row = crate::migration::push::node_row(&node("/a"));
        assert_eq!(row["properties"], json!({ ty: {"label": "l"} }));
        crate::local_only::remember_chain(ty, None);
    }

    /// A note whose only change is a `localOnly` property counts as unedited: the
    /// fingerprint is of the row as pushed, which never carries those properties.
    #[test]
    fn a_local_only_change_does_not_change_a_nodes_fingerprint() {
        let node = |transcript: &str| {
            nodespace_core::Node::new_with_id(
                "pty".into(),
                "ai-chat-pty".into(),
                "chat".into(),
                json!({"summary": "s", "transcript": transcript}),
            )
        };
        assert_eq!(
            fingerprint_of_node(&node("one")),
            fingerprint_of_node(&node("two"))
        );
        let mut changed = node("one");
        changed.properties = json!({"summary": "edited", "transcript": "one"});
        assert_ne!(
            fingerprint_of_node(&node("one")),
            fingerprint_of_node(&changed)
        );
    }

    #[test]
    fn the_fingerprint_ignores_key_order_and_sees_every_content_column() {
        let a = content_fingerprint(
            "text",
            "hi",
            &json!({"a": 1, "b": {"x": 1, "y": 2}}),
            "active",
        );
        let b = content_fingerprint(
            "text",
            "hi",
            &json!({"b": {"y": 2, "x": 1}, "a": 1}),
            "active",
        );
        assert_eq!(a, b);
        assert_ne!(
            a,
            content_fingerprint(
                "task",
                "hi",
                &json!({"a": 1, "b": {"x": 1, "y": 2}}),
                "active"
            )
        );
        assert_ne!(
            a,
            content_fingerprint(
                "text",
                "ho",
                &json!({"a": 1, "b": {"x": 1, "y": 2}}),
                "active"
            )
        );
        assert_ne!(
            a,
            content_fingerprint(
                "text",
                "hi",
                &json!({"a": 2, "b": {"x": 1, "y": 2}}),
                "active"
            )
        );
        assert_ne!(
            a,
            content_fingerprint(
                "text",
                "hi",
                &json!({"a": 1, "b": {"x": 1, "y": 2}}),
                "archived"
            )
        );
    }

    #[test]
    fn a_row_fingerprints_like_its_columns() {
        let row = json!({"node_type": "text", "content": "hi", "properties": {}, "lifecycle_status": "active", "id": "n"});
        assert_eq!(
            fingerprint_of_row(&row).unwrap(),
            content_fingerprint("text", "hi", &json!({}), "active")
        );
        assert!(fingerprint_of_row(&json!({"content": "hi"})).is_none());
    }

    #[test]
    fn the_side_that_kept_the_base_content_yields() {
        assert_eq!(merge_content(Some("b"), "b", "c"), ContentMerge::TakeCloud);
        assert_eq!(merge_content(Some("b"), "l", "b"), ContentMerge::PushLocal);
    }

    #[test]
    fn both_sides_changed_or_no_base_is_a_conflict() {
        assert_eq!(merge_content(Some("b"), "l", "c"), ContentMerge::Conflict);
        assert_eq!(merge_content(None, "l", "c"), ContentMerge::Conflict);
        assert_eq!(merge_content(None, "b", "c"), ContentMerge::Conflict);
    }

    #[test]
    fn equal_sides_have_no_content_to_merge() {
        assert_eq!(merge_content(Some("b"), "x", "x"), ContentMerge::Same);
        assert_eq!(merge_content(None, "x", "x"), ContentMerge::Same);
    }

    #[test]
    fn only_an_unedited_row_past_its_confirmed_version_has_moved() {
        assert!(moved_without_edit(Some("b"), "b", 3, 2));
        assert!(
            !moved_without_edit(Some("b"), "b", 2, 2),
            "nothing happened since the sync"
        );
        assert!(
            !moved_without_edit(Some("b"), "x", 3, 2),
            "the text changed: ambiguous"
        );
        assert!(!moved_without_edit(None, "b", 3, 2), "no base");
    }

    #[test]
    fn the_newer_parent_edge_decides_the_place() {
        let local = LocalParent::Under("b".into());
        let old = Some(ts("2026-01-01T00:00:00Z"));
        let new = Some(ts("2026-01-02T00:00:00Z"));
        assert_eq!(
            structural_verdict(&local, Some("a"), new, old, false, true),
            StructuralVerdict::LocalWins
        );
        assert_eq!(
            structural_verdict(&local, Some("a"), old, new, true, true),
            StructuralVerdict::CloudWins,
            "a known cloud edge does not override the edge times for a parent"
        );
        assert_eq!(
            structural_verdict(&local, Some("b"), old, new, false, true),
            StructuralVerdict::Nothing
        );
        assert_eq!(
            structural_verdict(&local, Some("a"), old, None, false, true),
            StructuralVerdict::CloudWins,
            "missing evidence declines"
        );
    }

    #[test]
    fn a_local_parent_edge_the_cloud_gave_this_device_is_no_move_made_here() {
        let local = LocalParent::Under("b".into());
        let old = Some(ts("2026-01-01T00:00:00Z"));
        let new = Some(ts("2026-01-02T00:00:00Z"));
        // Its local time is later (applying or reordering an edge bumps it), but the
        // cloud moved the note and this device did not.
        assert_eq!(
            structural_verdict(&local, Some("a"), new, old, false, false),
            StructuralVerdict::CloudWins
        );
        assert_eq!(
            structural_verdict(&local, Some("a"), new, old, false, true),
            StructuralVerdict::LocalWins
        );
    }

    #[test]
    fn unknown_parents_and_root_moves() {
        assert_eq!(
            structural_verdict(&LocalParent::Unknown, Some("a"), None, None, true, true),
            StructuralVerdict::Nothing
        );
        assert_eq!(
            structural_verdict(&LocalParent::Root, None, None, None, true, true),
            StructuralVerdict::Nothing
        );
        assert_eq!(
            structural_verdict(&LocalParent::Root, Some("a"), None, None, true, true),
            StructuralVerdict::LocalWins
        );
        assert_eq!(
            structural_verdict(&LocalParent::Root, Some("a"), None, None, false, true),
            StructuralVerdict::CloudWins
        );
    }

    #[test]
    fn the_text_part_tells_a_text_edit_from_any_other_change() {
        let base = content_fingerprint("text", "hi", &json!({}), "active");
        let prop = content_fingerprint("text", "hi", &json!({"done": true}), "active");
        let archived = content_fingerprint("text", "hi", &json!({}), "archived");
        let edited = content_fingerprint("text", "hello", &json!({}), "active");
        assert_ne!(base, prop);
        assert!(same_text(&base, &prop));
        assert!(same_text(&base, &archived));
        assert!(!same_text(&base, &edited));
        // A fingerprint without a text part is compared whole.
        assert!(same_text("x", "x") && !same_text("x", "y"));
    }

    /// A fingerprint stored before the text digest existed is the hash part alone; it
    /// stands for the same content as the new one and is never read as a change.
    #[test]
    fn an_old_format_fingerprint_equals_the_new_one_of_the_same_content() {
        let new = content_fingerprint("text", "hi", &json!({}), "active");
        let old = new.split_once('.').unwrap().0.to_string();
        assert_eq!(old.len(), 64);
        assert!(same_content(&old, &new) && same_content(&new, &old));
        assert!(!has_text_part(&old) && has_text_part(&new));
        let other = content_fingerprint("text", "hello", &json!({}), "active");
        assert!(!same_content(&old, &other));

        // The three-way merge with an old base: untouched here / elsewhere, as before.
        assert_eq!(merge_content(Some(&old), &new, &new), ContentMerge::Same);
        assert_eq!(
            merge_content(Some(&old), &new, &other),
            ContentMerge::TakeCloud
        );
        assert_eq!(
            merge_content(Some(&old), &other, &new),
            ContentMerge::PushLocal
        );
        let third = content_fingerprint("text", "third", &json!({}), "active");
        assert_eq!(
            merge_content(Some(&old), &other, &third),
            ContentMerge::Conflict
        );
        // A move of an untouched note.
        assert!(moved_without_edit(Some(&old), &new, 5, 3));
        assert!(!moved_without_edit(Some(&old), &other, 5, 3));
    }

    /// A node digests as it did when Sync's state fields were held in the subtype buckets:
    /// the digest recorded as "last synced" by an earlier build still matches the same node
    /// held with the declared fields, so an upgrade makes no node look edited.
    #[test]
    fn a_digest_recorded_by_an_earlier_build_still_matches_the_same_node() {
        let now = content_fingerprint(
            "collection",
            "Team",
            &json!({ "collection": { "description": "d", "owner_person_id": "p" } }),
            "active",
        );
        let recorded = content_fingerprint(
            "collection",
            "Team",
            &json!({ "collection": { "description": "d" }, "sync-collection": { "owner_person_id": "p" } }),
            "active",
        );
        assert!(same_content(&now, &recorded));
        // A person carries no Sync state now: the status an earlier build kept in its
        // `sync-person` bucket is not content.
        let person = content_fingerprint(
            "person",
            "",
            &json!({ "person": { "first_name": "Ada" } }),
            "active",
        );
        let person_recorded = content_fingerprint(
            "person",
            "",
            &json!({ "person": { "first_name": "Ada" }, "sync-person": { "auth_status": "bound" } }),
            "active",
        );
        assert!(same_content(&person, &person_recorded));
        // An empty or retired subtype bucket is not content.
        let plain = content_fingerprint(
            "collection",
            "Team",
            &json!({ "collection": { "description": "d" } }),
            "active",
        );
        let marked = content_fingerprint(
            "collection",
            "Team",
            &json!({ "collection": { "description": "d" }, "sync-collection": null }),
            "active",
        );
        assert!(same_content(&plain, &marked));
    }

    /// The owner and the status are content, and a different kind is a different node.
    #[test]
    fn the_state_fields_and_the_kind_are_content() {
        let plain = content_fingerprint(
            "collection",
            "Team",
            &json!({ "collection": { "description": "d" } }),
            "active",
        );
        let owned = content_fingerprint(
            "collection",
            "Team",
            &json!({ "collection": { "description": "d", "owner_person_id": "p" } }),
            "active",
        );
        let other_owner = content_fingerprint(
            "collection",
            "Team",
            &json!({ "collection": { "description": "d", "owner_person_id": "q" } }),
            "active",
        );
        assert!(!same_content(&plain, &owned), "an owner is content");
        assert!(!same_content(&owned, &other_owner), "the owner is content");
        assert!(same_text(&plain, &owned), "the text did not change");
        let other_kind = content_fingerprint(
            "person",
            "Team",
            &json!({ "collection": { "description": "d" } }),
            "active",
        );
        assert!(
            !same_content(&plain, &other_kind),
            "a different kind is a different node"
        );
        let bound = content_fingerprint(
            "person",
            "",
            &json!({ "person": { "auth_status": "bound" } }),
            "active",
        );
        let local_status = content_fingerprint(
            "person",
            "",
            &json!({ "person": { "auth_status": "local" } }),
            "active",
        );
        assert!(!same_content(&bound, &local_status));
    }

    #[test]
    fn a_cloud_row_holding_the_retired_person_status_fingerprints_as_the_local_person() {
        let local = content_fingerprint(
            "person",
            "",
            &json!({ "person": { "first_name": "Ada" } }),
            "active",
        );
        for retired in [
            json!({ "person": { "first_name": "Ada", "auth_status": "bound" } }),
            json!({ "person": { "first_name": "Ada", "auth_status": "local" } }),
            json!({ "person": { "first_name": "Ada", "plugin:auth_status": "bound" } }),
        ] {
            let row = json!({ "node_type": "person", "content": "", "properties": retired,
                              "lifecycle_status": "active" });
            assert_eq!(fingerprint_of_row(&row).as_deref(), Some(local.as_str()));
        }
        // A user's own field of that name holding another value is content.
        let own = json!({ "node_type": "person", "content": "", "lifecycle_status": "active",
                          "properties": { "person": { "first_name": "Ada", "auth_status": "away" } } });
        assert_ne!(fingerprint_of_row(&own).as_deref(), Some(local.as_str()));
    }
}

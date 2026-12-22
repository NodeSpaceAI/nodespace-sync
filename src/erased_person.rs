//! The placeholder the workspace leaves for an erased person, as this device holds it.
//!
//! The workspace names the type `deleted-person`, which is the type a device holds it under
//! ([`LOCAL_TYPE`]): a kind of `person` that Sync declares (see `nodespaced-sync`'s
//! `ensure_erased_person_schema`), so a row in that shape is taken as it is. A workspace not yet
//! converted still names the type `deleted_person`, which core cannot hold (it accepts only
//! kebab-case type names); that older shape is still read, mapped to [`LOCAL_TYPE`] at the one
//! place a pulled row is applied, until every workspace has been converted. The placeholder's id
//! is the workspace's own (a UUID the same
//! on every device), so authors that name it need no mapping. It stays on the device: it is
//! never pushed (see `built_in_policy::is_device_only_root`), and it is not one of
//! [`crate::node_kinds::PERSON_KINDS`], so no list of people Sync builds names it.
//!
//! Everything about the mapping is here: [`local_type_of`] and [`cloud_type_of`] are the pair,
//! and [`localize`] applies it to a pulled row.

use serde_json::{json, Value};

use crate::pull::supabase::SupabaseNode;

/// The type of the placeholder in the workspace.
pub const CLOUD_TYPE: &str = "deleted_person";

/// The type the device holds it under: a kind of `person`.
pub const LOCAL_TYPE: &str = "deleted-person";

/// The name the workspace gives its content: `deleted_` and the pseudonym token.
const CONTENT_PREFIX: &str = "deleted_";

/// The device's type for the workspace's `cloud_type`: the placeholder's is mapped, any other
/// is kept.
pub fn local_type_of(cloud_type: &str) -> &str {
    if cloud_type == CLOUD_TYPE {
        LOCAL_TYPE
    } else {
        cloud_type
    }
}

/// The workspace's type for the device's `local_type`: the inverse of [`local_type_of`].
pub fn cloud_type_of(local_type: &str) -> &str {
    if local_type == LOCAL_TYPE {
        CLOUD_TYPE
    } else {
        local_type
    }
}

/// Why a row of the placeholder's type cannot be taken.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Malformed(pub String);

impl std::fmt::Display for Malformed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "an erased-person placeholder row is malformed: {}",
            self.0
        )
    }
}

/// Is `token` what the workspace refuses to erase without: 12 lower-case hex digits?
fn is_token(token: &str) -> bool {
    token.len() == 12
        && token
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// `row` as the device holds it: for a row of the placeholder's type, the same row under
/// [`LOCAL_TYPE`] with no properties and no content (core's person takes its name from its
/// fields and allows no content; the placeholder has none); any other row, unchanged.
/// A placeholder row whose token is not 12 lower-case hex digits, or is missing or not a string
/// in its properties, or whose content does not name the same token, is refused, never applied;
/// a row already typed [`LOCAL_TYPE`] (the workspace's current shape) is taken as it is when its
/// id is a UUID, and refused otherwise.
pub fn localize(row: &SupabaseNode) -> Result<SupabaseNode, Malformed> {
    // The workspace's current shape is already the device's type, with a UUID id: taken as it
    // is, with no mapping, under the id it sends (the same on every device).
    if row.node_type == LOCAL_TYPE {
        if uuid::Uuid::parse_str(&row.id).is_err() {
            return Err(Malformed("its id is not a UUID".into()));
        }
        let mut local = row.clone();
        local.properties = json!({});
        local.content = String::new();
        return Ok(local);
    }
    if row.node_type != CLOUD_TYPE {
        return Ok(row.clone());
    }
    let named = row.content.strip_prefix(CONTENT_PREFIX).unwrap_or_default();
    if !is_token(named) {
        return Err(Malformed("its content does not name a token".into()));
    }
    let held = row
        .properties
        .get(CLOUD_TYPE)
        .and_then(|b| b.get("token"))
        .and_then(Value::as_str);
    if held != Some(named) {
        return Err(Malformed(
            "its token is missing, not a string, or not the one in its content".into(),
        ));
    }
    let mut local = row.clone();
    local.node_type = LOCAL_TYPE.to_string();
    local.properties = json!({});
    local.content = String::new();
    Ok(local)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(content: &str, token: Option<Value>) -> SupabaseNode {
        let properties = match token {
            Some(t) => json!({ CLOUD_TYPE: { "token": t } }),
            None => json!({}),
        };
        serde_json::from_value(json!({
            "id": "6f1f2a0e-2d4b-4a39-9a55-0c7d1e5b8a11", "node_type": CLOUD_TYPE,
            "content": content, "properties": properties, "version": 1,
        }))
        .unwrap()
    }

    #[test]
    fn the_type_pair_round_trips_and_leaves_other_types_alone() {
        assert_eq!(local_type_of(CLOUD_TYPE), LOCAL_TYPE);
        assert_eq!(cloud_type_of(LOCAL_TYPE), CLOUD_TYPE);
        assert_eq!(cloud_type_of(local_type_of(CLOUD_TYPE)), CLOUD_TYPE);
        for other in ["person", "text", "deleted", "deleted-persons"] {
            assert_eq!(local_type_of(other), other);
            assert_eq!(cloud_type_of(other), other);
        }
        assert_eq!(crate::node_kinds::PERSON_KINDS, ["person"]);
    }

    #[test]
    fn a_placeholder_row_is_held_under_the_local_type_with_its_own_id() {
        let local = localize(&row("deleted_0123456789ab", Some(json!("0123456789ab")))).unwrap();
        assert_eq!(local.node_type, LOCAL_TYPE);
        assert_eq!(local.id, "6f1f2a0e-2d4b-4a39-9a55-0c7d1e5b8a11");
        // Another token (another row, another id) stays another node, and the same row maps
        // to the same node every time.
        let mut other = row("deleted_ba9876543210", Some(json!("ba9876543210")));
        other.id = "0b2c6a1e-7d11-4c0a-8f3e-5d9a4e21c7b3".into();
        let other = localize(&other).unwrap();
        assert_ne!(local.id, other.id);
        assert_eq!(
            localize(&row("deleted_0123456789ab", Some(json!("0123456789ab"))))
                .unwrap()
                .id,
            local.id
        );
    }

    #[test]
    fn a_row_of_another_type_is_unchanged() {
        let mut person = row("x", None);
        person.node_type = "person".into();
        assert_eq!(localize(&person).unwrap().node_type, "person");
    }

    #[test]
    fn a_malformed_token_is_refused_without_a_panic() {
        for content in [
            "",
            "deleted_",
            "deleted_0123",
            "deleted_0123456789AB",
            "deleted_0123456789abc",
            "deleted_0123456789gz",
            "0123456789ab",
            "deleted_\u{e9}\u{e9}\u{e9}\u{e9}\u{e9}\u{e9}",
        ] {
            // The token property matches the content, so only the content's own check refuses it.
            let token = json!(content.trim_start_matches("deleted_"));
            assert!(localize(&row(content, Some(token))).is_err(), "{content:?}");
        }
        assert!(localize(&row("deleted_0123456789ab", Some(json!("ba9876543210")))).is_err());
        // A token that is missing, or not a string, is refused too.
        assert!(localize(&row("deleted_0123456789ab", None)).is_err());
        assert!(localize(&row("deleted_0123456789ab", Some(json!(7)))).is_err());
    }

    /// The workspace's placeholder in its current shape: already the device's type, a UUID id.
    fn current_row(id: &str) -> SupabaseNode {
        serde_json::from_value(json!({
            "id": id, "node_type": LOCAL_TYPE, "content": "Erased person",
            "properties": {}, "version": 1,
        }))
        .unwrap()
    }

    #[test]
    fn a_placeholder_in_the_current_shape_is_taken_with_no_mapping_and_its_id_as_sent() {
        for id in [
            "6f1f2a0e-2d4b-4a39-9a55-0c7d1e5b8a11",
            "5e0bb067-8315-8925-8739-f882f8aafc8c",
        ] {
            let local = localize(&current_row(id)).unwrap();
            assert_eq!(local.node_type, LOCAL_TYPE);
            assert_eq!(local.id, id);
            // Core's person allows no content.
            assert!(local.content.is_empty());
            assert_eq!(local.properties, json!({}));
        }
    }

    #[test]
    fn a_placeholder_in_the_current_shape_with_an_id_that_is_not_a_uuid_is_refused() {
        for id in [
            "",
            "deleted_0123456789ab",
            "not-a-uuid",
            "6f1f2a0e2d4b4a399a550c7d1e5b8a11x",
        ] {
            assert!(localize(&current_row(id)).is_err(), "{id:?}");
        }
    }
}

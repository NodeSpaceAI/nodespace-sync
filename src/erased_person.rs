//! The placeholder the workspace leaves for an erased person, as this device holds it.
//!
//! The workspace names the type `deleted_person`. Core accepts only kebab-case type names, so
//! a device cannot hold a node of that type, and could not take it as the author of a comment.
//! A device holds it under [`LOCAL_TYPE`] instead, a kind of `person` that Sync declares
//! (see `nodespaced-sync`'s `ensure_erased_person_schema`), and maps the type at the one place a
//! pulled row is applied. The placeholder's id is the workspace's own (a random UUID the same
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
/// so is a row already typed [`LOCAL_TYPE`], which the workspace never holds.
pub fn localize(row: &SupabaseNode) -> Result<SupabaseNode, Malformed> {
    // The workspace never holds the device's type: a row typed so is not the placeholder.
    if row.node_type == LOCAL_TYPE {
        return Err(Malformed("the workspace has no such type".into()));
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
        // So is a row typed with the device's own type.
        let mut local = row("", None);
        local.node_type = LOCAL_TYPE.into();
        assert!(localize(&local).is_err());
    }
}

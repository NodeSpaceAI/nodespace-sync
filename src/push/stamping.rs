//! Access-tag stamping for the push path.
//!
//! `nodespace-core::Node` has no `access_tags` field — the local DB
//! stays Core-shaped. The cloud `node` table, however, requires a
//! non-empty `access_tags` array on every row (ADR-025 § Stamped-ACL).
//! This module owns the boundary translation: given a Core-shaped node
//! about to be pushed, produce the `Vec<String>` of tags the cloud
//! write needs.
//!
//! ## MVP rule (#28)
//!
//! `tags = [user_tag] ++ default_collection_tags`
//!
//! Both come from [`SyncStampConfig`], which is hydrated either from
//! env vars (the MVP path) or — once #11 (OAuth PKCE) lands — from the
//! authed session's `$auth.held_tags`. Per-node UI selection of which
//! collection a node belongs to is out of scope (would require
//! `nodespace-core` changes the May 2026 freeze rules out).
//!
//! ## Empty-tag rejection
//!
//! Cloud RLS silently rejects writes whose `access_tags` is empty (#31
//! finding: `status: OK, result: []`). The stamper therefore treats an
//! empty result as a hard error before the payload ever leaves the
//! daemon — fail loud at the boundary rather than fail silent at the
//! cloud.

use std::env;

use nodespace_core::Node;
use thiserror::Error;

/// Configuration for the stamping pass. Hydrated either from env vars
/// (MVP) or from the authed `$auth.held_tags` row (#11).
#[derive(Debug, Clone)]
pub struct SyncStampConfig {
    /// User-scoped tag, always stamped on every node — typically the
    /// `person` record id from the authed session (e.g.
    /// `user:alice-uuid`).
    pub user_tag: String,
    /// Collection-scoped tags applied to every node by default. Future
    /// iterations will replace this with per-node mapping from a UI
    /// selection; for the MVP demo all nodes go into the same set of
    /// collections.
    pub default_collection_tags: Vec<String>,
}

/// Env-var name carrying the user tag.
pub const ENV_USER_TAG: &str = "NODESPACE_SYNC_USER_TAG";
/// Env-var name carrying a comma-separated list of collection tags.
pub const ENV_COLLECTION_TAGS: &str = "NODESPACE_SYNC_COLLECTION_TAGS";

#[derive(Debug, Error)]
pub enum StampingError {
    /// `NODESPACE_SYNC_USER_TAG` was missing or empty.
    #[error("missing required env var {0} (or value was empty)")]
    MissingUserTag(&'static str),
    /// `tags_for` produced an empty `Vec` — cloud RLS would reject the
    /// write silently, so we reject it at the boundary instead.
    #[error("computed access_tags is empty for node {node_id}; cloud RLS would reject")]
    EmptyTags { node_id: String },
}

/// Pure boundary translator: Core-shaped `Node` → cloud `access_tags`.
///
/// Stateless apart from its [`SyncStampConfig`]. The orchestrator
/// (#15) wires one instance per sync session and reuses it for every
/// outbound node.
#[derive(Debug, Clone)]
pub struct AccessTagStamper {
    config: SyncStampConfig,
}

impl AccessTagStamper {
    pub fn new(config: SyncStampConfig) -> Self {
        Self { config }
    }

    /// Load from env vars. Errors when `NODESPACE_SYNC_USER_TAG` is
    /// unset/empty — there is no sensible default for "who is this
    /// user". `NODESPACE_SYNC_COLLECTION_TAGS` is optional; empty means
    /// the node will only carry the user tag (still a valid non-empty
    /// `access_tags`, so RLS will accept it for writes the user owns).
    pub fn from_env() -> Result<Self, StampingError> {
        let user_tag = env::var(ENV_USER_TAG)
            .ok()
            .filter(|s| !s.trim().is_empty())
            .ok_or(StampingError::MissingUserTag(ENV_USER_TAG))?;
        let default_collection_tags = env::var(ENV_COLLECTION_TAGS)
            .ok()
            .map(|s| parse_csv_tags(&s))
            .unwrap_or_default();
        Ok(Self::new(SyncStampConfig {
            user_tag,
            default_collection_tags,
        }))
    }

    /// Path A constructor: derive `user_tag` from the authed `person`
    /// record id (e.g. `person:alice-uuid` → `user:alice-uuid`) and
    /// pick `default_collection_tags` from the first `:owner`-suffixed
    /// entry in `held_tags`. Falls back to env-var collection tags
    /// when `held_tags` carries no owner-level membership.
    ///
    /// The `person_record_id` argument is the bare key portion of the
    /// SurrealDB Thing — the caller should have stripped the table
    /// prefix already (`person:alice-uuid` → `alice-uuid`).
    pub fn from_held_tags(
        person_record_id: &str,
        held_tags: &[String],
    ) -> Result<Self, StampingError> {
        let trimmed = person_record_id.trim();
        if trimmed.is_empty() {
            return Err(StampingError::MissingUserTag("person_record_id"));
        }
        let user_tag = format!("user:{trimmed}");
        let default_collection_tags = held_tags
            .iter()
            .filter_map(|t| t.strip_suffix(":owner").map(str::to_string))
            .collect::<Vec<_>>();
        Ok(Self::new(SyncStampConfig {
            user_tag,
            default_collection_tags,
        }))
    }

    pub fn config(&self) -> &SyncStampConfig {
        &self.config
    }

    /// Compute `access_tags` for `node`.
    ///
    /// MVP rule: `[user_tag] ++ default_collection_tags`, deduplicated
    /// while preserving first-seen order so the user tag always comes
    /// first (matches the convention RLS clauses scan with).
    ///
    /// Returns [`StampingError::EmptyTags`] if the result would be
    /// empty — should be impossible given a non-empty `user_tag`
    /// invariant on [`SyncStampConfig`], but we check defensively
    /// rather than risk a silent cloud rejection.
    pub fn tags_for(&self, node: &Node) -> Result<Vec<String>, StampingError> {
        let mut out: Vec<String> =
            Vec::with_capacity(1 + self.config.default_collection_tags.len());
        let push_unique = |out: &mut Vec<String>, t: &str| {
            let t = t.trim();
            if !t.is_empty() && !out.iter().any(|e| e == t) {
                out.push(t.to_string());
            }
        };
        push_unique(&mut out, &self.config.user_tag);
        for t in &self.config.default_collection_tags {
            push_unique(&mut out, t);
        }
        if out.is_empty() {
            return Err(StampingError::EmptyTags {
                node_id: node.id.clone(),
            });
        }
        Ok(out)
    }
}

fn parse_csv_tags(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    fn fake_node(id: &str) -> Node {
        Node {
            id: id.to_string(),
            node_type: "text".into(),
            content: "hello".into(),
            version: 1,
            created_at: Utc::now(),
            modified_at: Utc::now(),
            properties: serde_json::json!({}),
            mentions: vec![],
            mentioned_in: vec![],
            member_of: vec![],
            title: None,
            lifecycle_status: "active".into(),
        }
    }

    /// MVP rule: `user_tag + default_collection_tags`, user tag first.
    #[test]
    fn tags_for_combines_user_and_collection_tags() {
        let stamper = AccessTagStamper::new(SyncStampConfig {
            user_tag: "user:alice".into(),
            default_collection_tags: vec!["col:demo".into(), "col:eng".into()],
        });
        let tags = stamper.tags_for(&fake_node("n1")).unwrap();
        assert_eq!(tags, vec!["user:alice", "col:demo", "col:eng"]);
    }

    /// User-tag-only is acceptable — RLS still grants write on rows the
    /// user owns. The result is non-empty so the empty-tag guard does
    /// not fire.
    #[test]
    fn tags_for_user_only_is_valid() {
        let stamper = AccessTagStamper::new(SyncStampConfig {
            user_tag: "user:alice".into(),
            default_collection_tags: vec![],
        });
        let tags = stamper.tags_for(&fake_node("n1")).unwrap();
        assert_eq!(tags, vec!["user:alice"]);
    }

    /// Deduplication keeps the user tag in front and removes a
    /// repeated collection entry without altering remaining order.
    #[test]
    fn tags_for_deduplicates_preserving_first_seen_order() {
        let stamper = AccessTagStamper::new(SyncStampConfig {
            user_tag: "user:alice".into(),
            default_collection_tags: vec![
                "col:demo".into(),
                "user:alice".into(),
                "col:demo".into(),
                "col:eng".into(),
            ],
        });
        let tags = stamper.tags_for(&fake_node("n1")).unwrap();
        assert_eq!(tags, vec!["user:alice", "col:demo", "col:eng"]);
    }

    /// Whitespace-only entries are dropped before the empty-tag check.
    /// A config with all-whitespace tags collapses to `EmptyTags`.
    #[test]
    fn tags_for_rejects_all_whitespace_config() {
        let stamper = AccessTagStamper::new(SyncStampConfig {
            user_tag: "   ".into(),
            default_collection_tags: vec!["".into(), "   ".into()],
        });
        let err = stamper.tags_for(&fake_node("n1")).unwrap_err();
        match err {
            StampingError::EmptyTags { node_id } => assert_eq!(node_id, "n1"),
            other => panic!("expected EmptyTags, got {other:?}"),
        }
    }

    /// `from_env` requires `NODESPACE_SYNC_USER_TAG`; collection list
    /// is optional and parsed CSV-style.
    #[test]
    fn from_env_reads_user_and_collection_tags() {
        // SAFETY: this test owns the env vars it sets and restores
        // them at the end; tests are isolated by unique var names is
        // not possible since the env-var names are part of the public
        // API. Run cargo test with `--test-threads=1` if flaking.
        let _guard = EnvGuard::set(&[
            (ENV_USER_TAG, Some("user:alice")),
            (ENV_COLLECTION_TAGS, Some("col:demo, col:eng ,, col:ops")),
        ]);
        let s = AccessTagStamper::from_env().unwrap();
        assert_eq!(s.config().user_tag, "user:alice");
        assert_eq!(
            s.config().default_collection_tags,
            vec!["col:demo", "col:eng", "col:ops"]
        );
    }

    #[test]
    fn from_env_errors_when_user_tag_missing() {
        let _guard = EnvGuard::set(&[
            (ENV_USER_TAG, None),
            (ENV_COLLECTION_TAGS, Some("col:demo")),
        ]);
        let err = AccessTagStamper::from_env().unwrap_err();
        assert!(matches!(err, StampingError::MissingUserTag(_)));
    }

    #[test]
    fn from_env_errors_when_user_tag_empty() {
        let _guard = EnvGuard::set(&[(ENV_USER_TAG, Some("   ")), (ENV_COLLECTION_TAGS, None)]);
        let err = AccessTagStamper::from_env().unwrap_err();
        assert!(matches!(err, StampingError::MissingUserTag(_)));
    }

    /// Path A: `from_held_tags` derives `user_tag` from the person
    /// record id and picks `:owner`-suffixed entries as default
    /// collections.
    #[test]
    fn from_held_tags_extracts_user_and_owner_collections() {
        let s = AccessTagStamper::from_held_tags(
            "alice-uuid",
            &[
                "col:demo:owner".to_string(),
                "col:eng:modify".to_string(),
                "col:ops:owner".to_string(),
            ],
        )
        .unwrap();
        assert_eq!(s.config().user_tag, "user:alice-uuid");
        // `:modify` tag is dropped — owner level only for the MVP default.
        assert_eq!(
            s.config().default_collection_tags,
            vec!["col:demo", "col:ops"]
        );
    }

    #[test]
    fn from_held_tags_rejects_empty_person_id() {
        let err = AccessTagStamper::from_held_tags("   ", &[]).unwrap_err();
        assert!(matches!(err, StampingError::MissingUserTag(_)));
    }

    /// Env-var collection list with only commas / whitespace collapses
    /// to an empty `Vec` (which is fine — user tag still satisfies the
    /// non-empty invariant).
    #[test]
    fn parse_csv_tags_drops_empty_and_whitespace_entries() {
        assert_eq!(parse_csv_tags(""), Vec::<String>::new());
        assert_eq!(parse_csv_tags(" , , "), Vec::<String>::new());
        assert_eq!(parse_csv_tags("a,b , c"), vec!["a", "b", "c"]);
    }

    /// Tiny RAII helper so env-var-touching tests don't bleed into each
    /// other. Captures the prior values on construction and restores
    /// them on drop.
    struct EnvGuard {
        prev: Vec<(&'static str, Option<String>)>,
    }

    impl EnvGuard {
        fn set(pairs: &[(&'static str, Option<&str>)]) -> Self {
            let prev = pairs.iter().map(|(k, _)| (*k, env::var(k).ok())).collect();
            for (k, v) in pairs {
                match v {
                    Some(val) => env::set_var(k, val),
                    None => env::remove_var(k),
                }
            }
            Self { prev }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (k, v) in &self.prev {
                match v {
                    Some(val) => env::set_var(k, val),
                    None => env::remove_var(k),
                }
            }
        }
    }
}

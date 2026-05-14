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
    #[error(
        "computed access_tags is empty for node {node_id} (user_tag={user_tag:?}, \
         default_collection_tags={default_collection_tags:?}); cloud RLS would reject"
    )]
    EmptyTags {
        node_id: String,
        user_tag: String,
        default_collection_tags: Vec<String>,
    },
    /// `tags_for` was about to produce a user-tag-only output. The cloud
    /// `node` RLS clause for CREATE/UPDATE requires `array::any(access_tags,
    /// |$t| $t + ":modify" IN $auth.held_tags OR $t + ":owner" IN
    /// $auth.held_tags)` — under Path A signup, `held_tags` typically
    /// carries `col:<x>:owner` entries but no guaranteed `user:<id>:*`
    /// entry, so a `[user:<id>]`-only payload would be silently dropped
    /// by RLS (the #31 failure mode this module exists to prevent).
    /// Treat as a hard error at the stamping boundary.
    #[error(
        "node {node_id}: stamper would produce a user-tag-only access_tags = [{user_tag:?}]; \
         at least one collection tag is required (cloud RLS rejects user-tag-only writes \
         unless the user's held_tags carries `{user_tag}:modify` or `{user_tag}:owner`)"
    )]
    MissingCollectionTag { node_id: String, user_tag: String },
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
    /// user". `NODESPACE_SYNC_COLLECTION_TAGS` is optional at config
    /// time, but [`Self::tags_for`] enforces at least one collection
    /// tag at stamping time — a user-tag-only payload would be
    /// silently dropped by cloud RLS unless `held_tags` happens to
    /// carry `user:<id>:owner` / `user:<id>:modify`, which Path A
    /// signup does not guarantee. So setting the collection-tags env
    /// is effectively required for any write to succeed.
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
    /// pick `default_collection_tags` from **every** `:owner`-suffixed
    /// entry in `held_tags`.
    ///
    /// **Divergence from #28 spec.** The original ticket says "first
    /// owner-level tag in `held_tags`"; we pick all owner-level
    /// entries instead. The demo path realistically has a user in
    /// multiple collections (each as its own member of `held_tags`),
    /// and producing the union here means the stamper doesn't have to
    /// be reconstructed when the user switches collection context.
    /// Documented so the next reader doesn't "fix" it.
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
    /// **What `node` is actually used for.** The MVP only reads
    /// `node.id` (it appears in the error variants for triage). Tag
    /// derivation is per-stamper-instance, not per-node. The full
    /// `&Node` signature is kept for forward compatibility — the
    /// post-MVP per-node collection-mapping feature will read
    /// additional fields.
    ///
    /// Errors:
    /// - [`StampingError::MissingCollectionTag`] when the computed
    ///   result would be user-tag-only. Cloud RLS would silently
    ///   drop the write in that case (see error variant docs).
    /// - [`StampingError::EmptyTags`] when both the user tag and all
    ///   collection tags are empty/whitespace — defensive guard
    ///   against a [`SyncStampConfig`] that slipped through with no
    ///   usable values.
    pub fn tags_for(&self, node: &Node) -> Result<Vec<String>, StampingError> {
        let mut out: Vec<String> =
            Vec::with_capacity(1 + self.config.default_collection_tags.len());
        // O(n²) dedup is fine here: n ≤ 1 + |default_collection_tags|,
        // typically < 10 in practice — a HashSet would be heavier than
        // the inner-loop scan.
        let push_unique = |out: &mut Vec<String>, t: &str| {
            let t = t.trim();
            if !t.is_empty() && !out.iter().any(|e| e == t) {
                out.push(t.to_string());
            }
        };
        push_unique(&mut out, &self.config.user_tag);
        let user_tag_pushed = !out.is_empty();
        for t in &self.config.default_collection_tags {
            push_unique(&mut out, t);
        }
        if out.is_empty() {
            return Err(StampingError::EmptyTags {
                node_id: node.id.clone(),
                user_tag: self.config.user_tag.clone(),
                default_collection_tags: self.config.default_collection_tags.clone(),
            });
        }
        // Reject user-tag-only outputs: cloud RLS requires
        // `array::any(access_tags, |$t| ($t + ":modify") IN
        // $auth.held_tags OR ($t + ":owner") IN $auth.held_tags)`, and
        // Path A signup does not guarantee a `user:<id>:owner` entry.
        if user_tag_pushed && out.len() == 1 {
            return Err(StampingError::MissingCollectionTag {
                node_id: node.id.clone(),
                user_tag: self.config.user_tag.clone(),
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

    /// A user-tag-only payload is rejected at the boundary. Cloud RLS
    /// would silently drop it unless `held_tags` happens to carry
    /// `user:<id>:owner` / `user:<id>:modify`, which Path A signup
    /// does not guarantee. Fail loud here rather than fail silent on
    /// cloud.
    #[test]
    fn tags_for_rejects_user_tag_only_output() {
        let stamper = AccessTagStamper::new(SyncStampConfig {
            user_tag: "user:alice".into(),
            default_collection_tags: vec![],
        });
        let err = stamper.tags_for(&fake_node("n1")).unwrap_err();
        match err {
            StampingError::MissingCollectionTag { node_id, user_tag } => {
                assert_eq!(node_id, "n1");
                assert_eq!(user_tag, "user:alice");
            }
            other => panic!("expected MissingCollectionTag, got {other:?}"),
        }
    }

    /// Whitespace-only collection entries collapse to the user-tag-only
    /// case and trip the same `MissingCollectionTag` guard.
    #[test]
    fn tags_for_rejects_whitespace_only_collection_tags() {
        let stamper = AccessTagStamper::new(SyncStampConfig {
            user_tag: "user:alice".into(),
            default_collection_tags: vec!["".into(), "   ".into()],
        });
        let err = stamper.tags_for(&fake_node("n1")).unwrap_err();
        assert!(matches!(err, StampingError::MissingCollectionTag { .. }));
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
            StampingError::EmptyTags {
                node_id,
                user_tag,
                default_collection_tags,
            } => {
                assert_eq!(node_id, "n1");
                assert_eq!(user_tag, "   ");
                assert_eq!(default_collection_tags, vec!["", "   "]);
            }
            other => panic!("expected EmptyTags, got {other:?}"),
        }
    }

    /// `EmptyTags` carries the misconfigured user/collection values so
    /// the operator sees them directly in the log rather than needing
    /// a follow-up env-dump.
    #[test]
    fn empty_tags_error_message_contains_config_context() {
        let stamper = AccessTagStamper::new(SyncStampConfig {
            user_tag: "".into(),
            default_collection_tags: vec![],
        });
        let err = stamper.tags_for(&fake_node("n9")).unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("n9"), "{msg}");
        assert!(msg.contains("user_tag"), "{msg}");
    }

    /// `from_env` requires `NODESPACE_SYNC_USER_TAG`; collection list
    /// is optional and parsed CSV-style.
    ///
    /// `#[serial]` (from `serial_test`) coordinates the env-touching
    /// tests so they don't race each other — `env::set_var` mutates
    /// process-global state and would otherwise produce intermittent
    /// flakes under cargo's default parallel test runner.
    #[test]
    #[serial_test::serial(env)]
    fn from_env_reads_user_and_collection_tags() {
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
    #[serial_test::serial(env)]
    fn from_env_errors_when_user_tag_missing() {
        let _guard = EnvGuard::set(&[
            (ENV_USER_TAG, None),
            (ENV_COLLECTION_TAGS, Some("col:demo")),
        ]);
        let err = AccessTagStamper::from_env().unwrap_err();
        assert!(matches!(err, StampingError::MissingUserTag(_)));
    }

    #[test]
    #[serial_test::serial(env)]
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

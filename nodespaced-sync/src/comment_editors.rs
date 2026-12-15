//! Which comments the person signed in to a database's workspace may change: core's
//! `CommentEditors` hook, so the app offers Edit and Delete only where the workspace keeps
//! the change.
//!
//! The rule is the workspace's own (the tenant schema's `comment_editable`): a comment or a
//! reply may be changed by its author, by the workspace owner, or by a person holding the
//! admin tier in every restricted collection the note its thread is on is in or under, when
//! there is at least one. Everything else is locked. The person is the one the daemon names
//! as the author of local writes (`crate::write_author`): the sync state's bound person.
//!
//! The rule reads only what this device holds, never the network:
//!
//! - the person's role, kept in the sync state by the last status check that proved the
//!   workspace active (`cloud_sync::status`);
//! - the database: the note's parents and the collections it and they are filed in, each
//!   collection's private owner, and the tier on the person's own `member_of` edges
//!   (`properties.sync.permission` as the workspace reads it, plus the older top-level
//!   `permission` key; `modify` when neither is there).
//!
//! A collection is restricted when it names a private owner or the signed-in person is a
//! member of it. The workspace counts a collection with a registered person as a member, and
//! it shows the members of a restricted collection only to its own members: so a device holds
//! a membership in a restricted collection only if its person is a member, and the people
//! it holds as members of a collection the person is not in are members of an open one
//! (contacts filed there), which the workspace does not count. Where the device lags the
//! workspace (a membership not delivered yet), the rule errs toward unlocking.
//!
//! When it cannot decide, it locks nothing, and a change the workspace then refuses is
//! refused there: an unbound database, nobody signed in, a role not read yet, a note this
//! device does not hold, or a failed read. A comment that records no author is never locked,
//! so a person keeps Edit on comments written before authors were recorded.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, RwLock, Weak};

use nodespace_core::extensions::{CommentEditors, ShownComment};
use nodespace_core::models::Node;
use nodespace_core::services::{NodeService, NodeServiceError};
use nodespace_sync::node_kinds::{is_collection, is_person, names_an_owner};
use nodespace_sync::push::LEGACY_DEFAULT_COLLECTION_ID;
use nodespace_sync::state::{SyncStateManager, WorkspaceRole};

/// The tier a `member_of` edge carries when it names none.
const DEFAULT_TIER: &str = "modify";
const ADMIN_TIER: &str = "admin";

/// What a loaded sync state shares with the rule: its bound person and the role read for them.
struct SignedIn {
    person: Weak<RwLock<Option<String>>>,
    role: Weak<RwLock<Option<WorkspaceRole>>>,
}

static SIGNED_IN: LazyLock<RwLock<HashMap<PathBuf, SignedIn>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// Decide the comments of the database at `db_file` for the person `state` names as signed
/// in, replacing any state named for it before.
pub fn follow(db_file: &Path, state: &SyncStateManager) {
    let signed_in = SignedIn {
        person: Arc::downgrade(&state.bound_person_handle()),
        role: Arc::downgrade(&state.workspace_role_handle()),
    };
    SIGNED_IN
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .insert(db_file.to_path_buf(), signed_in);
}

/// The signed-in person of the database at `database` and whether they are the workspace
/// owner; `None` when nobody is signed in or their role was not read yet.
fn signed_in(database: &Path) -> Option<(String, bool)> {
    let registry = SIGNED_IN.read().unwrap_or_else(|e| e.into_inner());
    let entry = registry.get(database)?;
    let person = entry
        .person
        .upgrade()?
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone()?;
    let role = entry
        .role
        .upgrade()?
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
        .filter(|role| role.person_id == person)?;
    Some((person, role.is_owner()))
}

/// The hook core asks on each comments read.
pub struct SignedInEditors;

#[async_trait::async_trait]
impl CommentEditors for SignedInEditors {
    async fn locked(&self, service: &NodeService, comments: &[ShownComment]) -> HashSet<String> {
        let Some((me, owner)) = signed_in(service.store().path()) else {
            return HashSet::new();
        };
        if owner {
            return HashSet::new();
        }
        match locked_for(service, &me, comments).await {
            Ok(locked) => locked,
            Err(e) => {
                tracing::warn!(error = %e, "comment rule: a read failed; no comment is locked");
                HashSet::new()
            }
        }
    }
}

/// The comments of `comments` that `me`, who is not the workspace owner, may not change.
async fn locked_for(
    ns: &NodeService,
    me: &str,
    comments: &[ShownComment],
) -> Result<HashSet<String>, NodeServiceError> {
    let others: Vec<&ShownComment> = comments
        .iter()
        .filter(|c| c.author_id.as_deref().is_some_and(|author| author != me))
        .collect();
    if others.is_empty() {
        return Ok(HashSet::new());
    }
    let mut walk = Walk::new(ns, me).await?;
    let mut locked = HashSet::new();
    for comment in others {
        if walk.decide(&comment.node_id).await? == Some(false) {
            locked.insert(comment.id.clone());
        }
    }
    Ok(locked)
}

/// One read's walk over the database, remembering what it has learned.
struct Walk<'a> {
    ns: &'a NodeService,
    /// The tier of each `member_of` edge from the person, by collection.
    tiers: HashMap<String, String>,
    /// What is directly above each node looked at: its parent and, for a node that is not a
    /// person, the collections it is filed in. Read once per node in a call, so a page with
    /// many commented blocks reads each shared ancestor once.
    above: HashMap<String, Vec<Node>>,
    /// What each note looked at decided: may the person change its comments (`None`: the
    /// note is not on this device).
    notes: HashMap<String, Option<bool>>,
}

impl<'a> Walk<'a> {
    async fn new(ns: &'a NodeService, me: &str) -> Result<Self, NodeServiceError> {
        let tiers = ns
            .get_related_nodes_with_edges(me, "member_of", "out")
            .await?
            .into_iter()
            .map(|(collection, edge)| (collection.id, tier_of(&edge).to_string()))
            .collect();
        Ok(Self {
            ns,
            tiers,
            above: HashMap::new(),
            notes: HashMap::new(),
        })
    }

    /// May the person change the comments on `note_id`, as a collection admin? `None` when
    /// this device does not hold the note.
    async fn decide(&mut self, note_id: &str) -> Result<Option<bool>, NodeServiceError> {
        if let Some(known) = self.notes.get(note_id) {
            return Ok(*known);
        }
        let decided = match self.ns.get_node(note_id).await? {
            Some(note) => Some(self.admin_of_every_restriction(note).await?),
            None => None,
        };
        self.notes.insert(note_id.to_string(), decided);
        Ok(decided)
    }

    /// Is `note` in or under a restricted collection, and does the person hold the admin
    /// tier in each one? The walk goes up through parents and through the collections a node
    /// is filed in; a person's own memberships do not put anything under a collection.
    async fn admin_of_every_restriction(&mut self, note: Node) -> Result<bool, NodeServiceError> {
        let mut seen = HashSet::from([note.id.clone()]);
        let mut pending = vec![note];
        let mut any_restricted = false;
        while let Some(node) = pending.pop() {
            if is_collection(&node.node_type) && node.id != LEGACY_DEFAULT_COLLECTION_ID {
                if self.tiers.get(&node.id).map(String::as_str) == Some(ADMIN_TIER) {
                    // An admin is a member, so the collection is restricted.
                    any_restricted = true;
                } else if self.is_restricted(&node) {
                    return Ok(false);
                }
            }
            for next in self.above(&node).await? {
                if seen.insert(next.id.clone()) {
                    pending.push(next.clone());
                }
            }
        }
        Ok(any_restricted)
    }

    /// The nodes directly above `node`, read once per call.
    async fn above(&mut self, node: &Node) -> Result<&[Node], NodeServiceError> {
        if !self.above.contains_key(&node.id) {
            let mut above: Vec<Node> = self.ns.get_parent(&node.id).await?.into_iter().collect();
            if !is_person(&node.node_type) {
                above.extend(
                    self.ns
                        .get_related_nodes(&node.id, "member_of", "out")
                        .await?,
                );
            }
            self.above.insert(node.id.clone(), above);
        }
        Ok(self.above.get(&node.id).map_or(&[], Vec::as_slice))
    }

    /// Is `collection` restricted, as far as this device can tell: it names a private owner,
    /// or the signed-in person is a member of it (see the module documentation for why other
    /// people's memberships do not count).
    fn is_restricted(&self, collection: &Node) -> bool {
        names_an_owner(&collection.properties) || self.tiers.contains_key(&collection.id)
    }
}

/// The tier a `member_of` edge's properties carry: Sync's field, else the top-level key an
/// older edge holds, else [`DEFAULT_TIER`].
fn tier_of(edge: &serde_json::Value) -> &str {
    edge.get("sync")
        .and_then(|sync| sync.get("permission"))
        .or_else(|| edge.get("permission"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or(DEFAULT_TIER)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodespace_core::{CreateNodeParams, InsertPositionOwned};
    use serde_json::json;
    use tokio::sync::Mutex;

    /// A bound database as the daemon assembles it (this build's extensions, the database
    /// opened through the manager, its sync state loaded), with three people, a document in
    /// a restricted collection `team` (the peer is a member), a note under that document, and
    /// on the note the peer's comment and reply, the signed-in person's own comment, and a
    /// comment that records no author.
    struct Rig {
        _dir: tempfile::TempDir,
        ns: Arc<NodeService>,
        state: Arc<Mutex<SyncStateManager>>,
        me: String,
        doc: String,
        note: String,
        team: String,
        peers: Vec<String>,
        mine: String,
        unauthored: String,
    }

    async fn create(ns: &NodeService, node_type: &str, properties: serde_json::Value) -> String {
        // A person takes its name from its fields, never its content.
        let content = if is_person(node_type) { "" } else { "x" };
        ns.create_node(Node::new(node_type.into(), content.into(), properties))
            .await
            .unwrap()
    }

    async fn member(ns: &NodeService, person: &str, collection: &str, tier: Option<&str>) {
        let properties = tier.map_or(json!({}), |t| json!({ "sync": { "permission": t } }));
        ns.create_relationship(person, "member_of", collection, properties)
            .await
            .unwrap();
    }

    impl Rig {
        async fn new() -> Self {
            crate::cloud_sync::tests::libsql_first();
            let dir = tempfile::tempdir().unwrap();
            let manager = crate::sync_settings::tests::manager_in(
                dir.path(),
                crate::sync_settings::daemon_extensions(),
            )
            .await;
            let path =
                crate::sync_settings::tests::database_requiring(dir.path(), "bound", &[]).await;
            let id = manager.register(path).await.unwrap().id;
            let ns = manager
                .get_or_open(&id)
                .await
                .unwrap()
                .node_service_grpc
                .node_service();
            let db_file = manager
                .list()
                .await
                .databases
                .into_iter()
                .find(|l| l.entry.id == id)
                .unwrap()
                .entry
                .path;
            let state = crate::cloud_sync::load_sync_state_for_db(
                &dir.path().join("state"),
                "alice",
                id.as_str(),
                &db_file,
            )
            .await
            .unwrap();

            let me = create(&ns, "person", json!({})).await;
            let peer = create(&ns, "person", json!({})).await;
            let team = create(&ns, "collection", json!({})).await;
            member(&ns, &peer, &team, Some("modify")).await;
            let doc = create(&ns, "text", json!({})).await;
            ns.create_relationship(&doc, "member_of", &team, json!({}))
                .await
                .unwrap();
            let note = ns
                .create_node_with_parent(CreateNodeParams {
                    id: None,
                    node_type: "text".into(),
                    content: "a note".into(),
                    parent_id: Some(doc.clone()),
                    position: InsertPositionOwned::End,
                    properties: json!({}),
                    lifecycle_status: None,
                })
                .await
                .unwrap();

            let unauthored = ns.create_comment(&note, "before", None).await.unwrap();
            state.lock().await.set_bound_person_id(&peer, "uid-peer");
            let theirs = ns.create_comment(&note, "theirs", None).await.unwrap();
            let reply = ns.reply_to_comment(&theirs, "their reply").await.unwrap();
            state.lock().await.set_bound_person_id(&me, "uid-me");
            let mine = ns.create_comment(&note, "mine", None).await.unwrap();
            let rig = Self {
                _dir: dir,
                ns,
                state,
                me,
                doc,
                note,
                team,
                peers: vec![theirs, reply],
                mine,
                unauthored,
            };
            rig.role("member").await;
            rig
        }

        async fn role(&self, role: &str) {
            self.state
                .lock()
                .await
                .set_workspace_role(Some(WorkspaceRole {
                    person_id: self.me.clone(),
                    role: role.into(),
                }));
        }

        /// The ids the app is told it may not change, read as the app reads them.
        async fn locked(&self) -> HashSet<String> {
            self.ns
                .get_comments(&self.note)
                .await
                .unwrap()
                .into_iter()
                .flat_map(|thread| thread.locked)
                .collect()
        }

        fn peers(&self) -> HashSet<String> {
            self.peers.iter().cloned().collect()
        }
    }

    /// A member who is neither the owner nor an admin of the note's restricted collection may
    /// not change another person's comment or reply; their own and one with no recorded author
    /// stay changeable.
    #[tokio::test]
    async fn another_persons_comment_and_reply_are_locked_for_a_member() {
        let rig = Rig::new().await;
        member(&rig.ns, &rig.me, &rig.team, Some("modify")).await;
        let locked = rig.locked().await;
        assert_eq!(locked, rig.peers());
        assert!(!locked.contains(&rig.mine));
        assert!(!locked.contains(&rig.unauthored));
    }

    /// A note in no restricted collection: only its authors and the owner change its
    /// comments, so a person who is an admin elsewhere is still locked out.
    #[tokio::test]
    async fn a_note_in_no_restricted_collection_is_locked_for_everyone_else() {
        let rig = Rig::new().await;
        let elsewhere = create(&rig.ns, "collection", json!({})).await;
        member(&rig.ns, &rig.me, &elsewhere, Some("admin")).await;
        let open = create(&rig.ns, "collection", json!({})).await;
        let loose = create(&rig.ns, "text", json!({})).await;
        rig.ns
            .create_relationship(&loose, "member_of", &open, json!({}))
            .await
            .unwrap();
        let writer = create(&rig.ns, "person", json!({})).await;
        rig.state
            .lock()
            .await
            .set_bound_person_id(&writer, "uid-writer");
        let theirs = rig.ns.create_comment(&loose, "theirs", None).await.unwrap();
        rig.state
            .lock()
            .await
            .set_bound_person_id(&rig.me, "uid-me");
        let locked: HashSet<String> = rig
            .ns
            .get_comments(&loose)
            .await
            .unwrap()
            .into_iter()
            .flat_map(|t| t.locked)
            .collect();
        assert_eq!(locked, HashSet::from([theirs]));
    }

    /// The workspace owner may change every comment.
    #[tokio::test]
    async fn the_owner_sees_no_locked_comments() {
        let rig = Rig::new().await;
        rig.role("owner").await;
        assert!(rig.locked().await.is_empty());
    }

    /// An admin of every restricted collection above the note may change every comment on
    /// it; an admin of only some of them may not.
    #[tokio::test]
    async fn an_admin_of_every_restricted_collection_above_the_note_sees_no_locked_comments() {
        let rig = Rig::new().await;
        member(&rig.ns, &rig.me, &rig.team, Some("admin")).await;
        assert!(rig.locked().await.is_empty());

        // The document is also filed in a second restricted collection, where the person is
        // only an editor.
        let second = create(&rig.ns, "collection", json!({})).await;
        member(&rig.ns, &rig.me, &second, Some("modify")).await;
        rig.ns
            .create_relationship(&rig.doc, "member_of", &second, json!({}))
            .await
            .unwrap();
        assert_eq!(rig.locked().await, rig.peers());

        // Filed instead in another restricted collection the person administers: nothing is
        // locked again.
        let third = create(&rig.ns, "collection", json!({})).await;
        member(&rig.ns, &rig.me, &third, Some("admin")).await;
        rig.ns
            .delete_relationship(&rig.doc, "member_of", &second)
            .await
            .unwrap();
        rig.ns
            .create_relationship(&rig.doc, "member_of", &third, json!({}))
            .await
            .unwrap();
        assert!(rig.locked().await.is_empty());
    }

    /// A collection whose only person members are contacts is open: the workspace does not
    /// count it, so an admin of the note's restricted collection may still change every
    /// comment on it.
    #[tokio::test]
    async fn a_collection_with_only_contacts_as_members_does_not_restrict() {
        let rig = Rig::new().await;
        member(&rig.ns, &rig.me, &rig.team, Some("admin")).await;
        let contacts = create(&rig.ns, "collection", json!({})).await;
        let contact = create(&rig.ns, "person", json!({})).await;
        member(&rig.ns, &contact, &contacts, None).await;
        rig.ns
            .create_relationship(&rig.doc, "member_of", &contacts, json!({}))
            .await
            .unwrap();
        assert!(rig.locked().await.is_empty());
    }

    /// A page with many commented notes under one shared document is decided once per
    /// ancestor: the peer's comment on each is locked for a member.
    #[tokio::test]
    async fn every_note_of_a_page_is_decided() {
        let rig = Rig::new().await;
        member(&rig.ns, &rig.me, &rig.team, Some("modify")).await;
        let mut shown = Vec::new();
        for i in 0..20 {
            let note = rig
                .ns
                .create_node_with_parent(CreateNodeParams {
                    id: None,
                    node_type: "text".into(),
                    content: format!("block {i}"),
                    parent_id: Some(rig.doc.clone()),
                    position: InsertPositionOwned::End,
                    properties: json!({}),
                    lifecycle_status: None,
                })
                .await
                .unwrap();
            shown.push(ShownComment {
                id: format!("c{i}"),
                author_id: Some("someone".into()),
                node_id: note,
                reply_to: None,
            });
        }
        let locked = SignedInEditors.locked(&rig.ns, &shown).await;
        assert_eq!(locked.len(), 20);
    }

    /// A comment with no recorded author is never locked, whoever reads it.
    #[tokio::test]
    async fn a_comment_with_no_recorded_author_is_not_locked() {
        let rig = Rig::new().await;
        let locked = rig.locked().await;
        assert!(!locked.is_empty(), "the rule is in force: {locked:?}");
        assert!(!locked.contains(&rig.unauthored));
    }

    /// Nothing is locked when the rule cannot decide: nobody signed in, the role not read
    /// yet, or a role read for another person.
    #[tokio::test]
    async fn nothing_is_locked_when_the_person_or_their_role_is_unknown() {
        let rig = Rig::new().await;
        assert!(!rig.locked().await.is_empty(), "the rule is in force");

        rig.state.lock().await.set_workspace_role(None);
        assert!(rig.locked().await.is_empty(), "role not read");

        rig.state
            .lock()
            .await
            .set_workspace_role(Some(WorkspaceRole {
                person_id: "someone-else".into(),
                role: "member".into(),
            }));
        assert!(rig.locked().await.is_empty(), "role of another person");

        rig.role("member").await;
        rig.state.lock().await.clear_bound_person_id();
        assert!(rig.locked().await.is_empty(), "signed out");
    }

    /// A database with no sync state loaded (an unbound one) locks nothing, even for a
    /// comment another person wrote.
    #[tokio::test]
    async fn an_unbound_database_locks_nothing() {
        let rig = Rig::new().await;
        let dir = tempfile::tempdir().unwrap();
        let manager = crate::sync_settings::tests::manager_in(
            dir.path(),
            crate::sync_settings::daemon_extensions(),
        )
        .await;
        let path = crate::sync_settings::tests::database_requiring(dir.path(), "local", &[]).await;
        let id = manager.register(path).await.unwrap().id;
        let ns = manager
            .get_or_open(&id)
            .await
            .unwrap()
            .node_service_grpc
            .node_service();
        let shown = ShownComment {
            id: rig.peers[0].clone(),
            author_id: Some("someone".into()),
            node_id: rig.note.clone(),
            reply_to: None,
        };
        assert!(SignedInEditors
            .locked(&ns, std::slice::from_ref(&shown))
            .await
            .is_empty());
        // The same comment shown for the bound database is locked: the rule is in force.
        assert_eq!(
            SignedInEditors.locked(&rig.ns, &[shown]).await,
            HashSet::from([rig.peers[0].clone()])
        );
    }

    /// A note this device does not hold decides nothing.
    #[tokio::test]
    async fn a_note_not_on_this_device_locks_nothing() {
        let rig = Rig::new().await;
        let shown = ShownComment {
            id: "c".into(),
            author_id: Some("someone".into()),
            node_id: "00000000-0000-4000-8000-0000000000ff".into(),
            reply_to: None,
        };
        assert!(SignedInEditors.locked(&rig.ns, &[shown]).await.is_empty());
    }

    #[test]
    fn a_tier_is_read_from_sync_then_the_top_level_then_defaults_to_modify() {
        assert_eq!(
            tier_of(&json!({ "sync": { "permission": "admin" } })),
            "admin"
        );
        assert_eq!(tier_of(&json!({ "permission": "readOnly" })), "readOnly");
        assert_eq!(tier_of(&json!({})), "modify");
    }
}

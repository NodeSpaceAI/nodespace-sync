//! Who a write made on this device is by: the person signed in to the database's
//! workspace.
//!
//! Core records `created_by` and `modified_by` on a node only when the build names an
//! author for the database's writes (`WriteAuthor`). Sync names the person of the
//! signed-in session (the sync state's bound person), so a comment, a reply or an edit
//! made here carries the author the workspace stamps on its row when it is pushed.
//! Nothing is named while nobody is signed in: a sign-out clears the bound person of every
//! database (`CloudSyncSvc::forget_signed_in_person`). Nothing is named either for a bound
//! database whose sync state this daemon has not loaded yet. A change applied from another
//! device is written with `skip_author_links` (`nodespace_sync::echo::replicated_apply_service`),
//! so core does not ask: it keeps the authors it arrived with. The daemon's own housekeeping
//! (the settings record, the conversion of an older database's Sync state, restoring the
//! local seeded person) is written through [`as_the_daemon`], so it is nobody's either.
//!
//! Core asks inside the write transaction, so the answer comes from memory: each loaded
//! sync state shares its bound person with this registry, keyed by the database file's
//! path as the daemon opens it.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, RwLock, Weak};

use nodespace_core::extensions::{CurrentPerson, WriteAuthor};
use nodespace_core::NodeService;

/// The bound person of each database whose sync state is loaded. Weak: a state that is
/// dropped (its database left the registry) names nobody.
type Registry = RwLock<HashMap<PathBuf, Weak<RwLock<Option<String>>>>>;

static BOUND_PEOPLE: LazyLock<Registry> = LazyLock::new(|| RwLock::new(HashMap::new()));

/// Name the bound person `bound_person` (a sync state's
/// [`nodespace_sync::state::SyncStateManager::bound_person_handle`]) as the author of the
/// writes made to the database at `db_file`, replacing any state named for it before.
pub fn follow(db_file: &Path, bound_person: &Arc<RwLock<Option<String>>>) {
    BOUND_PEOPLE
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .insert(db_file.to_path_buf(), Arc::downgrade(bound_person));
}

/// `ns` for a write the daemon makes on its own account: core records no author for it,
/// so a node keeps the creator and last modifier the people who wrote it gave it. Its other
/// write rules stay those of `ns`.
pub fn as_the_daemon(ns: &NodeService) -> Arc<NodeService> {
    Arc::new(nodespace_sync::echo::unauthored_service(ns))
}

/// The person signed in to the database at `database`, or none: the answer to both
/// questions core asks (who wrote this, and who "me" is).
fn signed_in_person(database: &Path) -> Option<String> {
    let bound = BOUND_PEOPLE
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get(database)?
        .upgrade()?;
    let person = bound.read().unwrap_or_else(|e| e.into_inner());
    person.clone()
}

/// The author core asks about for each write: the person signed in to the database's
/// workspace, or none. It is also who core resolves the current person ("me",
/// `current_person`) to; with nobody signed in core falls back to the local person.
pub struct SignedInPerson;

impl WriteAuthor for SignedInPerson {
    fn author(&self, database: &Path) -> Option<String> {
        signed_in_person(database)
    }
}

impl CurrentPerson for SignedInPerson {
    fn current_person(&self, database: &Path) -> Option<String> {
        signed_in_person(database)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodespace_core::models::{Node, NodeUpdate};
    use nodespace_core::NodeService;
    use serde_json::json;

    async fn related(ns: &NodeService, id: &str, relationship: &str) -> Vec<String> {
        ns.get_related_nodes(id, relationship, "out")
            .await
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect()
    }

    async fn person(ns: &NodeService, first_name: &str) -> String {
        ns.create_node(Node::new(
            "person".into(),
            String::new(),
            json!({ "person": { "first_name": first_name } }),
        ))
        .await
        .unwrap()
    }

    /// The daemon as `main` assembles it (this build's extensions, a database opened through
    /// the manager, its sync state loaded for the registry's path): a comment, a reply and an
    /// edit made here record the signed-in person as their author, nothing is recorded while
    /// nobody is signed in, and a change applied from another device records nobody here.
    #[tokio::test]
    async fn a_comment_reply_and_edit_made_here_record_the_signed_in_person() {
        crate::cloud_sync::tests::libsql_first();
        let dir = tempfile::tempdir().unwrap();
        let manager = crate::sync_settings::tests::manager_in(
            dir.path(),
            crate::sync_settings::daemon_extensions(),
        )
        .await;
        let path = crate::sync_settings::tests::database_requiring(dir.path(), "mine", &[]).await;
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

        let me = person(&ns, "Me").await;
        let peer = person(&ns, "Peer").await;
        let target = ns
            .create_node(Node::new("text".into(), "a note".into(), json!({})))
            .await
            .unwrap();

        // Signed out: nobody is named.
        let before = ns.create_comment(&target, "before", None).await.unwrap();
        assert!(related(&ns, &before, "created_by").await.is_empty());

        state.lock().await.set_bound_person_id(&me, "uid-me");
        let comment = ns.create_comment(&target, "a comment", None).await.unwrap();
        let reply = ns.reply_to_comment(&comment, "a reply").await.unwrap();
        for id in [&comment, &reply] {
            assert_eq!(related(&ns, id, "created_by").await, vec![me.clone()]);
            assert_eq!(related(&ns, id, "modified_by").await, vec![me.clone()]);
        }

        // The settings record is the daemon's: writing it names nobody.
        crate::sync_settings::set_auth_status(&ns, "connected")
            .await
            .unwrap();
        assert!(related(
            &ns,
            nodespace_sync::device_local::SETTINGS_NODE_ID,
            "modified_by"
        )
        .await
        .is_empty());

        // An edit applied from another device is not this person's: core is not asked, so the
        // comment keeps the modifier it had, whoever is signed in here.
        state.lock().await.set_bound_person_id(&peer, "uid-peer");
        let version = ns.get_node(&comment).await.unwrap().unwrap().version;
        nodespace_sync::echo::replicated_apply_service(&ns)
            .update_node(
                &comment,
                version,
                NodeUpdate::new().with_content("edited elsewhere".into()),
            )
            .await
            .unwrap();
        assert_eq!(
            related(&ns, &comment, "modified_by").await,
            vec![me.clone()]
        );

        // An edit made here is by whoever is signed in now.
        let version = ns.get_node(&reply).await.unwrap().unwrap().version;
        ns.edit_comment(&reply, version, "edited here")
            .await
            .unwrap();
        assert_eq!(related(&ns, &reply, "created_by").await, vec![me.clone()]);
        assert_eq!(
            related(&ns, &reply, "modified_by").await,
            vec![peer.clone()]
        );

        // Signed out again: nobody is named.
        state.lock().await.clear_bound_person_id();
        let after = ns.create_comment(&target, "after", None).await.unwrap();
        assert!(related(&ns, &after, "created_by").await.is_empty());
    }

    /// On a Sync device "me" is the signed-in person: the core resolves the current person
    /// to them, and to the local person while nobody is signed in.
    #[tokio::test]
    async fn the_current_person_is_the_signed_in_person() {
        crate::cloud_sync::tests::libsql_first();
        let dir = tempfile::tempdir().unwrap();
        let manager = crate::sync_settings::tests::manager_in(
            dir.path(),
            crate::sync_settings::daemon_extensions(),
        )
        .await;
        let path = crate::sync_settings::tests::database_requiring(dir.path(), "mine", &[]).await;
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

        let local = ns.get_local_person().await.unwrap().unwrap().id;
        let signed_in = person(&ns, "Signed In").await;

        // Nobody signed in: the local person.
        assert_eq!(ns.current_person().await.unwrap().unwrap().id, local);

        state.lock().await.set_bound_person_id(&signed_in, "uid-me");
        assert_eq!(ns.current_person().await.unwrap().unwrap().id, signed_in);

        state.lock().await.clear_bound_person_id();
        assert_eq!(ns.current_person().await.unwrap().unwrap().id, local);
    }

    /// The hook answers with the bound person of the database asked about, and none for a
    /// database no state follows.
    #[test]
    fn the_current_person_hook_follows_the_bound_person() {
        crate::cloud_sync::tests::libsql_first();
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("followed.sqlite");
        let mut state =
            nodespace_sync::state::SyncStateManager::load(dir.path().join("s.json")).unwrap();
        assert_eq!(SignedInPerson.current_person(&db_file), None);
        follow(&db_file, &state.bound_person_handle());
        assert_eq!(SignedInPerson.current_person(&db_file), None);
        state.set_bound_person_id("person-me", "uid-me");
        assert_eq!(
            SignedInPerson.current_person(&db_file).as_deref(),
            Some("person-me")
        );
        assert_eq!(
            SignedInPerson.current_person(&dir.path().join("other.sqlite")),
            None
        );
    }

    /// A state that was dropped (its database left the registry) names nobody.
    #[tokio::test]
    async fn a_dropped_state_names_nobody() {
        crate::cloud_sync::tests::libsql_first();
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("gone.sqlite");
        let mut state =
            nodespace_sync::state::SyncStateManager::load(dir.path().join("s.json")).unwrap();
        state.set_bound_person_id("person-me", "uid-me");
        follow(&db_file, &state.bound_person_handle());
        assert_eq!(
            SignedInPerson.author(&db_file).as_deref(),
            Some("person-me")
        );
        drop(state);
        assert_eq!(SignedInPerson.author(&db_file), None);
    }

    // ---- authors of plain notes and tasks (separate block) ----

    /// A plain text note and a task, created and then edited here, record the signed-in
    /// person as creator and modifier; written while signed out they record nobody.
    #[tokio::test]
    async fn a_plain_note_and_a_task_made_and_edited_here_record_the_signed_in_person() {
        crate::cloud_sync::tests::libsql_first();
        let dir = tempfile::tempdir().unwrap();
        let manager = crate::sync_settings::tests::manager_in(
            dir.path(),
            crate::sync_settings::daemon_extensions(),
        )
        .await;
        let path = crate::sync_settings::tests::database_requiring(dir.path(), "mine", &[]).await;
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
        let me = person(&ns, "Me").await;
        let peer = person(&ns, "Peer").await;

        let new_task = |content: &str| {
            Node::new(
                "task".into(),
                content.into(),
                json!({ "task": { "status": "open" } }),
            )
        };
        let edit = |ns: Arc<NodeService>, id: String, content: &'static str| async move {
            let version = ns.get_node(&id).await.unwrap().unwrap().version;
            ns.update_node(&id, version, NodeUpdate::new().with_content(content.into()))
                .await
                .unwrap();
        };

        // Signed out: created and edited, nobody is named.
        let note_out = ns
            .create_node(Node::new("text".into(), "out".into(), json!({})))
            .await
            .unwrap();
        let task_out = ns.create_node(new_task("out task")).await.unwrap();
        for id in [&note_out, &task_out] {
            edit(ns.clone(), id.clone(), "edited out").await;
            assert!(related(&ns, id, "created_by").await.is_empty());
            assert!(related(&ns, id, "modified_by").await.is_empty());
        }

        // Signed in: both are by me, then an edit by someone else changes only the modifier.
        state.lock().await.set_bound_person_id(&me, "uid-me");
        let note = ns
            .create_node(Node::new("text".into(), "a note".into(), json!({})))
            .await
            .unwrap();
        let task = ns.create_node(new_task("a task")).await.unwrap();
        for id in [&note, &task] {
            assert_eq!(related(&ns, id, "created_by").await, vec![me.clone()]);
            assert_eq!(related(&ns, id, "modified_by").await, vec![me.clone()]);
        }
        state.lock().await.set_bound_person_id(&peer, "uid-peer");
        for id in [&note, &task] {
            edit(ns.clone(), id.clone(), "edited by the peer").await;
            assert_eq!(related(&ns, id, "created_by").await, vec![me.clone()]);
            assert_eq!(related(&ns, id, "modified_by").await, vec![peer.clone()]);
        }
    }
}

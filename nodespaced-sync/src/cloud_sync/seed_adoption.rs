//! Adopting a member's local seeded person into the workspace person node they are
//! bound to (same email = same person).
//!
//! A member binds the person node `add_person` created for their address, never the
//! local person seeded with the database (ADR-096 section 5). The "Who are you?"
//! step usually gives that seeded person the same email the member then signs in
//! with, so pulling the workspace person would put two active people with one email
//! in the database and core would journal a `unique_field_collision` that nothing
//! ever resolves.
//!
//! The two nodes are one human, so the seed is retired in two steps, both idempotent
//! and both safe to repeat after a crash:
//!
//! 1. **Archive** the seed before the workspace person is pulled. Core's duplicate
//!    scan looks at active nodes only, so the pull creates no collision.
//! 2. **Merge** the seed into the workspace person once that person is local: core's
//!    `merge_nodes` re-points every edge of the seed (the device-local `has_role`
//!    edge, mentions) to the workspace person, unions the seed's properties onto it
//!    (the workspace person wins every tie) and keeps the archived seed, so nothing
//!    is destroyed. An open collision record of the pair is closed in the same
//!    transaction, which also cleans up databases that already carry one.
//!
//! The workspace person row cannot be edited by its member (the cloud keeps person
//! rows creator-scoped), so whatever the union added there is local-only: the new
//! local version is recorded as synced and is never pushed.
//!
//! A seed with no email (the first-run step was skipped) is the person in front of
//! the database and is adopted the same way; a seed whose email differs from the
//! bound person's is somebody else and is left alone.

use std::sync::Arc;

use anyhow::{anyhow, Context};
use nodespace_core::models::{ConflictKind, ConflictStatus};
use nodespace_core::{Node, NodeService, NodeUpdate};
use nodespace_sync::state::SyncStateManager;
use tokio::sync::Mutex;
use tracing::{info, warn};

/// What one adoption pass did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Adoption {
    /// No bound person, no recorded seed (the owner, a fresh bind) or the seed is gone.
    NotApplicable,
    /// Already adopted on an earlier pass.
    AlreadyAdopted,
    /// The seed has another email: a different person, nothing to do.
    Distinct,
    /// The seed is the same person and is archived, but the workspace person is not
    /// local yet; the merge runs on the pass after the pull.
    Pending,
    /// The seed was merged into the workspace person.
    Adopted {
        /// Open collision records closed by the merge.
        closed_conflict: bool,
        properties_merged: u32,
        edges_repointed: u32,
    },
}

/// When a pass runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    /// Before the session pulls anything: the workspace person may not be local yet.
    SessionStart,
    /// After a catch-up replay: the workspace person is local if the cloud has it. A
    /// seed archived ahead of it is given back when it did not arrive, so the
    /// person's identity is never left archived by a pull that brought nothing.
    AfterReplay,
}

/// The lower-cased, trimmed `person.email` of `node`, if it has a non-empty one.
fn person_email(node: &Node) -> Option<String> {
    node.properties
        .get("person")
        .and_then(|p| p.get("email"))
        .and_then(|v| v.as_str())
        .map(|e| e.trim().to_lowercase())
        .filter(|e| !e.is_empty())
}

/// Retire the member's local seeded person into the bound person. `account_email` is
/// the signed-in account's verified email; it stands in for the workspace person's
/// email until that person has been pulled (the allowed-email entry, hence the
/// workspace person, carries that same address).
pub(crate) async fn adopt_local_seed(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    account_email: Option<&str>,
    phase: Phase,
) -> anyhow::Result<Adoption> {
    let (bound, seed) = {
        let st = sync_state.lock().await;
        if st.local_seed_adopted() {
            return Ok(Adoption::AlreadyAdopted);
        }
        (
            st.bound_person_id().map(str::to_string),
            st.local_seed_person_id().map(str::to_string),
        )
    };
    let (Some(bound), Some(seed)) = (bound, seed) else {
        return Ok(Adoption::NotApplicable);
    };
    if bound == seed {
        return Ok(Adoption::NotApplicable);
    }
    let Some(seed_node) = ns
        .get_node(&seed)
        .await
        .map_err(|e| anyhow!("read the local seeded person: {e}"))?
        .filter(|n| nodespace_sync::node_kinds::is_person(&n.node_type))
    else {
        return Ok(Adoption::NotApplicable);
    };
    // The seeded person is "the person in front of this database". With the same
    // email as the bound person it is that person; with no email at all (the
    // first-run step was skipped) nothing says otherwise and it is that person too.
    // A different email is somebody else and is left alone.
    let cloud = ns
        .get_node(&bound)
        .await
        .map_err(|e| anyhow!("read the bound person: {e}"))?
        .filter(|n| nodespace_sync::node_kinds::is_person(&n.node_type));
    if cloud.is_none() && phase == Phase::AfterReplay {
        // The replay brought no workspace person: do not leave the seed archived.
        return restore_seed(ns, &seed_node, Adoption::Pending).await;
    }
    if let Some(seed_email) = person_email(&seed_node) {
        let cloud_email = match &cloud {
            Some(c) => person_email(c),
            None => account_email
                .map(|e| e.trim().to_lowercase())
                .filter(|e| !e.is_empty()),
        };
        match cloud_email {
            Some(e) if e == seed_email => {}
            Some(_) => return restore_seed(ns, &seed_node, Adoption::Distinct).await,
            None if cloud.is_some() => {
                return restore_seed(ns, &seed_node, Adoption::Distinct).await
            }
            None => return Ok(Adoption::Pending),
        }
    }

    // Step 1: out of the duplicate scan before the workspace person lands. A seed with
    // no email cannot collide, so it waits for the workspace person instead.
    let can_collide = person_email(&seed_node).is_some();
    if seed_node.lifecycle_status != "archived" && (can_collide || cloud.is_some()) {
        ns.update_node(
            &seed,
            seed_node.version,
            NodeUpdate::new().with_lifecycle_status("archived".to_string()),
        )
        .await
        .map_err(|e| anyhow!("archive the local seeded person: {e}"))?;
        info!(seed = %seed, "seed adoption: archived the local seeded person (same email as the bound person)");
    }
    let Some(cloud) = cloud else {
        return Ok(Adoption::Pending);
    };

    // Step 2: merge into the workspace person, closing the pair's open collision.
    let conflict_id = ns
        .list_conflicts(
            Some(ConflictStatus::Open),
            Some(ConflictKind::UniqueFieldCollision),
            None,
        )
        .await
        .map_err(|e| anyhow!("list conflicts: {e}"))?
        .into_iter()
        .find(|r| r.node_ids.contains(&seed) && r.node_ids.contains(&bound))
        .map(|r| r.id);
    let merged = ns
        .merge_nodes(&cloud.id, &seed, conflict_id.as_deref())
        .await
        .map_err(|e| anyhow!("merge the local seeded person into the bound person: {e}"))?;

    // The union raised the local version of a row the member cannot write in the
    // cloud (person rows are creator-scoped): keep it local, never push it. Marked
    // on every merge, not only the one that added properties, so a pass repeated
    // after a crash between the merge and this save still covers the bump. A later
    // cloud edit of the row is applied by the normal version rule; the archived seed
    // keeps whatever the union put on it.
    let after_version = ns
        .get_node(&bound)
        .await
        .ok()
        .flatten()
        .map(|n| n.version.max(0) as u64);
    let mut st = sync_state.lock().await;
    if let Some(v) = after_version {
        st.mark_synced(&bound, v);
    }
    st.set_local_seed_adopted(true);
    st.save().context("persist the seed adoption")?;
    info!(
        seed = %seed,
        bound = %bound,
        properties_merged = merged.properties_merged,
        edges_repointed = merged.edges_repointed,
        closed_conflict = conflict_id.is_some(),
        "seed adoption: merged the local seeded person into the bound person"
    );
    Ok(Adoption::Adopted {
        closed_conflict: conflict_id.is_some(),
        properties_merged: merged.properties_merged,
        edges_repointed: merged.edges_repointed,
    })
}

/// Give an archived seed back (it was archived ahead of a workspace person that did
/// not turn out to be the same person, or did not arrive) and answer `outcome`.
async fn restore_seed(
    ns: &Arc<NodeService>,
    seed: &Node,
    outcome: Adoption,
) -> anyhow::Result<Adoption> {
    if seed.lifecycle_status == "archived" {
        ns.update_node(
            &seed.id,
            seed.version,
            NodeUpdate::new().with_lifecycle_status("active".to_string()),
        )
        .await
        .map_err(|e| anyhow!("restore the local seeded person: {e}"))?;
        info!(seed = %seed.id, "seed adoption: gave the local seeded person back (no matching workspace person)");
    }
    Ok(outcome)
}

/// Give the member's seeded person back when the bound session ended (unbind, removal)
/// before it was adopted. Session start archives the seed ahead of the workspace person;
/// without the pass that merges or restores it, a database left local-only would keep
/// its own person archived and invisible. Nothing happens when the seed was adopted,
/// is not archived, or the workspace person is already local (restoring it would put
/// two active people with one email in the database; the bind that comes next runs the
/// adoption again). A seed the person archived deliberately during the session cannot be
/// told from the session-start archive, so it is restored too. Best effort: an error is logged and the unbind or wipe goes on.
pub(crate) async fn restore_unadopted_seed(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
) {
    // Putting the seed back is the daemon's doing, not the signed-in person's.
    let ns = &crate::write_author::as_the_daemon(ns);
    let (bound, seed) = {
        let st = sync_state.lock().await;
        if st.local_seed_adopted() {
            return;
        }
        (
            // Survives a sign-out, which clears the bound id but keeps the person the
            // database bound.
            st.local_person_id().map(str::to_string),
            st.local_seed_person_id().map(str::to_string),
        )
    };
    let Some(seed) = seed else { return };
    let result = async {
        if let Some(bound) = bound.as_deref().filter(|b| *b != seed) {
            let cloud_is_local = ns
                .get_node(bound)
                .await
                .map_err(|e| anyhow!("read the bound person: {e}"))?
                .is_some_and(|n| nodespace_sync::node_kinds::is_person(&n.node_type));
            if cloud_is_local {
                return Ok(());
            }
        }
        let Some(seed_node) = ns
            .get_node(&seed)
            .await
            .map_err(|e| anyhow!("read the local seeded person: {e}"))?
            .filter(|n| nodespace_sync::node_kinds::is_person(&n.node_type))
        else {
            return Ok(());
        };
        restore_seed(ns, &seed_node, Adoption::NotApplicable)
            .await
            .map(|_| ())
    }
    .await;
    if let Err(e) = result {
        warn!(error = %e, "seed adoption: could not give the local seeded person back");
    }
}

/// [`adopt_local_seed`] for call sites that must never fail the sync: an error is
/// logged and the next pass retries.
pub(crate) async fn adopt_local_seed_best_effort(
    ns: &Arc<NodeService>,
    sync_state: &Arc<Mutex<SyncStateManager>>,
    account_email: Option<&str>,
    phase: Phase,
) -> Adoption {
    match adopt_local_seed(ns, sync_state, account_email, phase).await {
        Ok(a) => a,
        Err(e) => {
            warn!(error = %e, "seed adoption failed — sync unaffected, retried on the next pass");
            Adoption::NotApplicable
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cloud_sync::apply::apply_node_upsert;
    use nodespace_core::db::SqliteStore;
    use nodespace_sync::state::SyncStateManager;
    use serde_json::json;

    const CLOUD: &str = "00000000-0000-4000-8000-00000000c10d";
    const EMAIL: &str = "member@example.com";

    struct Rig {
        _dir: tempfile::TempDir,
        ns: Arc<NodeService>,
        state: Arc<Mutex<SyncStateManager>>,
        seed: String,
    }

    /// A fresh home whose seeded local person was given `seed_email` (what the
    /// "Who are you?" step does) and a name, bound as a member to person `CLOUD`.
    async fn rig(seed_email: Option<&str>) -> Rig {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Arc::new(SqliteStore::new(dir.path().join("db")).await.unwrap());
        let ns = Arc::new(NodeService::new(&mut store).await.unwrap());
        let seed = super::super::bind::first_local_person(&ns)
            .await
            .unwrap()
            .expect("seeded person");
        let mut person = json!({ "first_name": "Wizard Name" });
        if let Some(e) = seed_email {
            person["email"] = json!(e);
        }
        ns.update_node(
            &seed.id,
            seed.version,
            NodeUpdate::new().with_properties(json!({ "person": person })),
        )
        .await
        .unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("s.json")).unwrap(),
        ));
        {
            let mut st = state.lock().await;
            st.set_bound_person_id(CLOUD, "uid-1");
            st.set_bind_record("W", Some(&seed.id));
            st.save().unwrap();
        }
        Rig {
            _dir: dir,
            ns,
            state,
            seed: seed.id,
        }
    }

    /// The workspace person `add_person` created (email only), as a pull applies it.
    async fn pull_cloud_person(ns: &Arc<NodeService>, email: &str) {
        let node = nodespace_core::Node::new_with_id(
            CLOUD.into(),
            "person".into(),
            String::new(),
            json!({ "person": { "email": email } }),
        );
        apply_node_upsert(ns, CLOUD, &node, 1, None).await.unwrap();
    }

    async fn open_collisions(ns: &Arc<NodeService>) -> usize {
        ns.list_conflicts(
            Some(ConflictStatus::Open),
            Some(ConflictKind::UniqueFieldCollision),
            None,
        )
        .await
        .unwrap()
        .len()
    }

    const SETTINGS: &str = "database-settings-singleton";

    /// The defect itself: without the adoption the pull of the workspace person
    /// journals a collision with the seed that nothing ever closes.
    #[tokio::test]
    async fn without_adoption_the_pull_leaves_an_open_email_collision() {
        let r = rig(Some(EMAIL)).await;
        pull_cloud_person(&r.ns, EMAIL).await;
        assert_eq!(open_collisions(&r.ns).await, 1);
    }

    #[tokio::test]
    async fn adopting_before_the_pull_creates_no_collision_and_the_merge_follows_the_pull() {
        let r = rig(Some(EMAIL)).await;
        // Session start: the workspace person is not local yet; the account's
        // address stands in for its email. Mixed case and padding still match.
        let first = adopt_local_seed(
            &r.ns,
            &r.state,
            Some("  Member@Example.com "),
            Phase::SessionStart,
        )
        .await
        .unwrap();
        assert_eq!(first, Adoption::Pending);
        let seed = r.ns.get_node(&r.seed).await.unwrap().unwrap();
        assert_eq!(seed.lifecycle_status, "archived");

        pull_cloud_person(&r.ns, EMAIL).await;
        assert_eq!(
            open_collisions(&r.ns).await,
            0,
            "the pull created no collision"
        );

        let done = adopt_local_seed(&r.ns, &r.state, None, Phase::SessionStart)
            .await
            .unwrap();
        assert!(matches!(done, Adoption::Adopted { .. }), "{done:?}");
        assert_eq!(open_collisions(&r.ns).await, 0);

        // The workspace person kept its email and gained the seed's local-only name.
        let cloud = r.ns.get_node(CLOUD).await.unwrap().unwrap();
        assert_eq!(cloud.properties["person"]["email"], EMAIL);
        assert_eq!(cloud.properties["person"]["first_name"], "Wizard Name");
        // The device-local ownership edge now hangs off the workspace person.
        assert_eq!(
            r.ns.store()
                .count_edges_between(CLOUD, SETTINGS)
                .await
                .unwrap(),
            1
        );
        // The seed is archived, not destroyed, and stays excluded from pushing.
        let seed = r.ns.get_node(&r.seed).await.unwrap().unwrap();
        assert_eq!(seed.lifecycle_status, "archived");
        // The local-only union is never pushed (the cloud row is not editable by the member).
        let st = r.state.lock().await;
        let local_versions =
            std::collections::HashMap::from([(CLOUD.to_string(), cloud.version as u64)]);
        assert!(st.find_unsynced_nodes(&local_versions).is_empty());
        assert!(st.local_seed_adopted());
        drop(st);
        // Once adopted, later passes do nothing.
        assert_eq!(
            adopt_local_seed(&r.ns, &r.state, None, Phase::SessionStart)
                .await
                .unwrap(),
            Adoption::AlreadyAdopted
        );
    }

    /// A database that already carries the open collision (a build before this fix):
    /// the next pass merges the pair and closes the record.
    #[tokio::test]
    async fn an_already_open_collision_is_merged_and_closed() {
        let r = rig(Some(EMAIL)).await;
        pull_cloud_person(&r.ns, EMAIL).await;
        assert_eq!(open_collisions(&r.ns).await, 1);

        let out = adopt_local_seed(&r.ns, &r.state, None, Phase::SessionStart)
            .await
            .unwrap();
        assert!(
            matches!(
                out,
                Adoption::Adopted {
                    closed_conflict: true,
                    ..
                }
            ),
            "{out:?}"
        );
        assert_eq!(open_collisions(&r.ns).await, 0);
        let all = r.ns.list_conflicts(None, None, None).await.unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].status, ConflictStatus::Resolved);
    }

    /// Re-applying the cloud row (reconnect replay, a second sign-in) after the
    /// adoption neither reopens a conflict nor loses the local-only name.
    #[tokio::test]
    async fn pulling_the_workspace_person_again_stays_clean() {
        let r = rig(Some(EMAIL)).await;
        adopt_local_seed(&r.ns, &r.state, Some(EMAIL), Phase::SessionStart)
            .await
            .unwrap();
        pull_cloud_person(&r.ns, EMAIL).await;
        adopt_local_seed(&r.ns, &r.state, None, Phase::SessionStart)
            .await
            .unwrap();

        pull_cloud_person(&r.ns, EMAIL).await;
        assert_eq!(open_collisions(&r.ns).await, 0);
        let cloud = r.ns.get_node(CLOUD).await.unwrap().unwrap();
        assert_eq!(cloud.properties["person"]["first_name"], "Wizard Name");
    }

    /// A different address is a different person: the seed stays active and local.
    #[tokio::test]
    async fn a_seed_with_another_email_is_left_alone() {
        let r = rig(Some("someone.else@example.com")).await;
        assert_eq!(
            adopt_local_seed(&r.ns, &r.state, Some(EMAIL), Phase::SessionStart)
                .await
                .unwrap(),
            Adoption::Distinct
        );
        pull_cloud_person(&r.ns, EMAIL).await;
        assert_eq!(
            adopt_local_seed(&r.ns, &r.state, None, Phase::SessionStart)
                .await
                .unwrap(),
            Adoption::Distinct
        );
        let seed = r.ns.get_node(&r.seed).await.unwrap().unwrap();
        assert_eq!(seed.lifecycle_status, "active");
        assert!(!r.state.lock().await.local_seed_adopted());
    }

    /// The wizard was skipped: the blank seed is the person in front of the database
    /// and is folded into the workspace person (no duplicate, no collision).
    #[tokio::test]
    async fn a_seed_without_an_email_is_adopted_too() {
        let r = rig(None).await;
        assert_eq!(
            adopt_local_seed(&r.ns, &r.state, None, Phase::SessionStart)
                .await
                .unwrap(),
            Adoption::Pending
        );
        pull_cloud_person(&r.ns, EMAIL).await;
        assert_eq!(open_collisions(&r.ns).await, 0);
        let out = adopt_local_seed(&r.ns, &r.state, None, Phase::SessionStart)
            .await
            .unwrap();
        assert!(matches!(out, Adoption::Adopted { .. }), "{out:?}");
        let seed = r.ns.get_node(&r.seed).await.unwrap().unwrap();
        assert_eq!(seed.lifecycle_status, "archived");
        let cloud = r.ns.get_node(CLOUD).await.unwrap().unwrap();
        assert_eq!(cloud.properties["person"]["email"], EMAIL);
    }

    /// Nothing to compare against yet (no workspace person, no account address):
    /// the seed is not touched.
    #[tokio::test]
    async fn with_no_address_to_compare_nothing_is_archived() {
        let r = rig(Some(EMAIL)).await;
        assert_eq!(
            adopt_local_seed(&r.ns, &r.state, None, Phase::SessionStart)
                .await
                .unwrap(),
            Adoption::Pending
        );
        let seed = r.ns.get_node(&r.seed).await.unwrap().unwrap();
        assert_eq!(seed.lifecycle_status, "active");
    }

    /// The owner binds their own seeded person: no seed is recorded, nothing happens.
    #[tokio::test]
    async fn the_owner_has_no_seed_to_adopt() {
        let r = rig(Some(EMAIL)).await;
        {
            let mut st = r.state.lock().await;
            st.clear_bind_record();
            st.clear_local_seed();
            st.set_bound_person_id(&r.seed, "uid-1");
            st.set_bind_record("W", None);
            assert_eq!(st.local_seed_person_id(), None);
        }
        assert_eq!(
            adopt_local_seed(&r.ns, &r.state, Some(EMAIL), Phase::SessionStart)
                .await
                .unwrap(),
            Adoption::NotApplicable
        );
        let seed = r.ns.get_node(&r.seed).await.unwrap().unwrap();
        assert_eq!(seed.lifecycle_status, "active");
    }

    /// A plain join audit: what core seeds on first start (its person, settings
    /// node, schemas, skills, plays, date pages) against a populated workspace
    /// (the default collection, the owner's person, another member, ordinary
    /// content). None of it may journal a conflict, for a seed with or without an
    /// email. Only `person.email` is a unique field in core, and the one local
    /// person is the seed handled above; the cloud's default collection has no
    /// local namesake.
    #[tokio::test]
    async fn a_plain_join_journals_no_conflict_of_any_kind() {
        for seed_email in [None, Some(EMAIL)] {
            let r = rig(seed_email).await;
            assert!(
                r.ns.query_nodes_by_type("collection", true)
                    .await
                    .unwrap()
                    .is_empty(),
                "core seeds no local collection that could share a name with a workspace one"
            );
            adopt_local_seed(&r.ns, &r.state, Some(EMAIL), Phase::SessionStart)
                .await
                .unwrap();
            for (id, ty, content, props) in [
                (
                    "c0000000-0000-0000-0000-000000000001",
                    "collection",
                    "Default Collection",
                    json!({}),
                ),
                (
                    "00000000-0000-4000-8000-0000000000a1",
                    "person",
                    "",
                    json!({"person": {"email": "owner@example.com"}}),
                ),
                (
                    "00000000-0000-4000-8000-0000000000a2",
                    "person",
                    "",
                    json!({"person": {"email": "other@example.com"}}),
                ),
                (
                    "00000000-0000-4000-8000-0000000000a3",
                    "text",
                    "a shared note",
                    json!({}),
                ),
            ] {
                let node =
                    nodespace_core::Node::new_with_id(id.into(), ty.into(), content.into(), props);
                apply_node_upsert(&r.ns, id, &node, 1, None).await.unwrap();
            }
            pull_cloud_person(&r.ns, EMAIL).await;
            adopt_local_seed(&r.ns, &r.state, None, Phase::SessionStart)
                .await
                .unwrap();
            let all = r.ns.list_conflicts(None, None, None).await.unwrap();
            assert!(all.is_empty(), "seed {seed_email:?}: {all:?}");
        }
    }

    /// The session ended after the seed was archived and before any pass restored it:
    /// the database's own person is given back, but only while nothing else carries
    /// its identity.
    #[tokio::test]
    async fn an_unadopted_archived_seed_is_given_back_when_the_session_ends() {
        let r = rig(Some(EMAIL)).await;
        adopt_local_seed(&r.ns, &r.state, Some(EMAIL), Phase::SessionStart)
            .await
            .unwrap();
        assert_eq!(
            r.ns.get_node(&r.seed)
                .await
                .unwrap()
                .unwrap()
                .lifecycle_status,
            "archived"
        );

        restore_unadopted_seed(&r.ns, &r.state).await;

        assert_eq!(
            r.ns.get_node(&r.seed)
                .await
                .unwrap()
                .unwrap()
                .lifecycle_status,
            "active"
        );
    }

    #[tokio::test]
    async fn the_seed_stays_archived_when_it_was_adopted_or_the_workspace_person_is_local() {
        // The workspace person is already local: restoring would duplicate the email.
        let r = rig(Some(EMAIL)).await;
        adopt_local_seed(&r.ns, &r.state, Some(EMAIL), Phase::SessionStart)
            .await
            .unwrap();
        pull_cloud_person(&r.ns, EMAIL).await;
        restore_unadopted_seed(&r.ns, &r.state).await;
        assert_eq!(
            r.ns.get_node(&r.seed)
                .await
                .unwrap()
                .unwrap()
                .lifecycle_status,
            "archived"
        );
        assert_eq!(open_collisions(&r.ns).await, 0);

        // Adopted: the merge already retired it.
        let done = adopt_local_seed(&r.ns, &r.state, None, Phase::SessionStart)
            .await
            .unwrap();
        assert!(matches!(done, Adoption::Adopted { .. }));
        restore_unadopted_seed(&r.ns, &r.state).await;
        assert_eq!(
            r.ns.get_node(&r.seed)
                .await
                .unwrap()
                .unwrap()
                .lifecycle_status,
            "archived"
        );
    }

    /// After a sign-out the bound id is cleared but the database still holds the
    /// workspace person it bound: the seed is not restored beside it.
    #[tokio::test]
    async fn a_signed_out_database_with_the_workspace_person_local_keeps_the_seed_archived() {
        let r = rig(Some(EMAIL)).await;
        adopt_local_seed(&r.ns, &r.state, Some(EMAIL), Phase::SessionStart)
            .await
            .unwrap();
        pull_cloud_person(&r.ns, EMAIL).await;
        {
            let mut st = r.state.lock().await;
            st.clear_bound_person_id();
            st.save().unwrap();
        }
        restore_unadopted_seed(&r.ns, &r.state).await;
        assert_eq!(
            r.ns.get_node(&r.seed)
                .await
                .unwrap()
                .unwrap()
                .lifecycle_status,
            "archived"
        );
        assert_eq!(open_collisions(&r.ns).await, 0);
    }

    /// Signed out before the workspace person ever arrived: nothing else carries the
    /// identity, so the seed comes back.
    #[tokio::test]
    async fn a_signed_out_database_without_the_workspace_person_gets_the_seed_back() {
        let r = rig(Some(EMAIL)).await;
        adopt_local_seed(&r.ns, &r.state, Some(EMAIL), Phase::SessionStart)
            .await
            .unwrap();
        {
            let mut st = r.state.lock().await;
            st.clear_bound_person_id();
            st.save().unwrap();
        }
        restore_unadopted_seed(&r.ns, &r.state).await;
        assert_eq!(
            r.ns.get_node(&r.seed)
                .await
                .unwrap()
                .unwrap()
                .lifecycle_status,
            "active"
        );
    }

    /// The workspace person turns out to be someone else (the account's address was an
    /// alias): the seed archived ahead of it is given back.
    #[tokio::test]
    async fn an_archived_seed_is_given_back_when_the_workspace_person_differs() {
        let r = rig(Some(EMAIL)).await;
        adopt_local_seed(&r.ns, &r.state, Some(EMAIL), Phase::SessionStart)
            .await
            .unwrap();
        assert_eq!(
            r.ns.get_node(&r.seed)
                .await
                .unwrap()
                .unwrap()
                .lifecycle_status,
            "archived"
        );
        pull_cloud_person(&r.ns, "alias@example.com").await;
        let out = adopt_local_seed(&r.ns, &r.state, None, Phase::AfterReplay)
            .await
            .unwrap();
        assert_eq!(out, Adoption::Distinct);
        assert_eq!(
            r.ns.get_node(&r.seed)
                .await
                .unwrap()
                .unwrap()
                .lifecycle_status,
            "active"
        );
        assert!(!r.state.lock().await.local_seed_adopted());
    }

    /// The replay brought no workspace person (offline, a failed pull): the seed
    /// archived at session start is not left archived.
    #[tokio::test]
    async fn an_archived_seed_is_given_back_when_the_replay_brings_no_workspace_person() {
        let r = rig(Some(EMAIL)).await;
        adopt_local_seed(&r.ns, &r.state, Some(EMAIL), Phase::SessionStart)
            .await
            .unwrap();
        let out = adopt_local_seed(&r.ns, &r.state, None, Phase::AfterReplay)
            .await
            .unwrap();
        assert_eq!(out, Adoption::Pending);
        assert_eq!(
            r.ns.get_node(&r.seed)
                .await
                .unwrap()
                .unwrap()
                .lifecycle_status,
            "active"
        );
        // The next session archives it again and the pull then merges it.
        adopt_local_seed(&r.ns, &r.state, Some(EMAIL), Phase::SessionStart)
            .await
            .unwrap();
        pull_cloud_person(&r.ns, EMAIL).await;
        assert_eq!(open_collisions(&r.ns).await, 0);
        let done = adopt_local_seed(&r.ns, &r.state, None, Phase::AfterReplay)
            .await
            .unwrap();
        assert!(matches!(done, Adoption::Adopted { .. }), "{done:?}");
    }

    /// A seed with no email cannot collide, so it is not archived ahead of the pull.
    #[tokio::test]
    async fn a_blank_seed_waits_for_the_workspace_person_before_it_is_archived() {
        let r = rig(None).await;
        adopt_local_seed(&r.ns, &r.state, Some(EMAIL), Phase::SessionStart)
            .await
            .unwrap();
        assert_eq!(
            r.ns.get_node(&r.seed)
                .await
                .unwrap()
                .unwrap()
                .lifecycle_status,
            "active"
        );
    }

    /// A pass repeated after a crash between the merge and the saved flag (nothing new
    /// to merge) still marks the version bump as synced, so it is never pushed.
    #[tokio::test]
    async fn a_repeated_merge_still_marks_the_version_synced() {
        let r = rig(Some(EMAIL)).await;
        adopt_local_seed(&r.ns, &r.state, Some(EMAIL), Phase::SessionStart)
            .await
            .unwrap();
        pull_cloud_person(&r.ns, EMAIL).await;
        // The merge committed but the process died before the flag and the mark.
        r.ns.merge_nodes(CLOUD, &r.seed, None).await.unwrap();
        let version = r.ns.get_node(CLOUD).await.unwrap().unwrap().version as u64;
        let local_versions = std::collections::HashMap::from([(CLOUD.to_string(), version)]);
        assert!(!r
            .state
            .lock()
            .await
            .find_unsynced_nodes(&local_versions)
            .is_empty());
        adopt_local_seed(&r.ns, &r.state, None, Phase::AfterReplay)
            .await
            .unwrap();
        assert!(r
            .state
            .lock()
            .await
            .find_unsynced_nodes(&local_versions)
            .is_empty());
    }
}

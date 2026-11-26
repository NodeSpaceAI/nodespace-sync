//! Keeps a sync session on the `NodeService` its database is served by.
//!
//! The daemon closes a database that has had no request for a while and builds a new
//! `NodeService`, with new event channels, when the next request opens it again. A
//! session started on the old service keeps listening to a channel nothing writes to:
//! edits made after the reopen never reach the push consumer. The orchestrator itself
//! has no way to tell (the old service stays usable), so the session runs under a
//! supervisor that asks the database manager which service the database is on now and,
//! when it is another one, ends the session and starts a new one on it. A new session
//! begins with the full catch-up (cursor replay, unsynced push sweep, lost-delete
//! detection), so an edit made between the reopen and the swap is sent by the sweep.
//!
//! Asking the manager also counts as a request for the database, which keeps a bound
//! database from going idle while a session runs on it.

use std::sync::Arc;
use std::time::Duration;

use nodespace_core::NodeService;
use nodespace_daemon::DatabaseManager;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info};

/// How often the supervisor checks which service the database is on. The manager's own
/// change notice wakes it at once on a reopen; this covers a missed wake and keeps the
/// database inside the manager's idle window (five minutes).
pub(super) const RESOLVE_INTERVAL: Duration = Duration::from_secs(30);

/// Where to ask which `NodeService` serves a session's database.
#[derive(Clone)]
pub struct ServiceSource {
    pub manager: Arc<DatabaseManager>,
    pub db_id: String,
}

impl ServiceSource {
    pub fn new(manager: Arc<DatabaseManager>, db_id: impl Into<String>) -> Self {
        Self {
            manager,
            db_id: db_id.into(),
        }
    }

    /// The service the database is on now, opening the database if it was closed. `None`
    /// when it cannot be resolved or opened (removed, unreadable): the session is left
    /// as it is, whoever removed the database ends it.
    async fn current(&self) -> Option<Arc<NodeService>> {
        let id = self
            .manager
            .resolve_database_id(Some(self.db_id.as_str()))
            .await
            .ok()?;
        match self.manager.get_or_open(&id).await {
            Ok(services) => Some(services.node_service_grpc.node_service()),
            Err(e) => {
                debug!(database = %self.db_id, error = %e, "reattach: the database could not be opened");
                None
            }
        }
    }
}

/// Run `start` on `initial`, and again on each new service the database is on, until
/// `cancel` fires. `start` must run the session under the token it is given and return
/// at once; the supervisor cancels that token to end the session it replaces.
pub(super) async fn supervise<F>(
    source: ServiceSource,
    initial: Arc<NodeService>,
    cancel: CancellationToken,
    interval: Duration,
    start: F,
) where
    F: Fn(Arc<NodeService>, CancellationToken),
{
    let mut changes = source.manager.subscribe_changes();
    let mut tick = tokio::time::interval(interval);
    tick.tick().await;
    let mut current = initial;
    loop {
        let session = cancel.child_token();
        start(current.clone(), session.clone());
        let next = loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    session.cancel();
                    return;
                }
                _ = tick.tick() => {}
                changed = changes.changed() => {
                    if changed.is_err() {
                        // The manager is gone: nothing can reopen the database.
                        cancel.cancelled().await;
                        session.cancel();
                        return;
                    }
                }
            }
            if cancel.is_cancelled() {
                session.cancel();
                return;
            }
            match source.current().await {
                Some(ns) if !Arc::ptr_eq(&ns, &current) => break ns,
                _ => {}
            }
        };
        info!(
            database = %source.db_id,
            "reattach: the database was reopened on a new service; restarting its sync session on it"
        );
        session.cancel();
        current = next;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodespace_core::{DomainEvent, Node};
    use std::sync::Mutex;

    async fn manager_with_db(
        dir: &std::path::Path,
    ) -> (Arc<DatabaseManager>, String, Arc<NodeService>) {
        let (shared, _task) =
            nodespace_daemon::build_shared_services(crate::sync_settings::daemon_extensions())
                .await
                .unwrap();
        let manager = Arc::new(
            DatabaseManager::load(dir.join("databases.toml"), shared.context)
                .await
                .unwrap(),
        );
        // A default database, so the one under test is neither default nor active.
        manager
            .ensure_default_registered("Default".into(), dir.join("default.db"))
            .await
            .unwrap();
        let entry = manager.create("bound".into(), None).await.unwrap();
        let id = entry.id.to_string();
        let ns = service_of(&manager, &id).await;
        (manager, id, ns)
    }

    async fn service_of(manager: &DatabaseManager, id: &str) -> Arc<NodeService> {
        let id = manager.resolve_database_id(Some(id)).await.unwrap();
        manager
            .get_or_open(&id)
            .await
            .unwrap()
            .node_service_grpc
            .node_service()
    }

    /// What a session's live push consumer sees: the ids of the nodes the service it
    /// was started on announced as updated.
    #[derive(Clone, Default)]
    struct Seen(Arc<Mutex<Vec<String>>>);

    impl Seen {
        fn contains(&self, id: &str) -> bool {
            self.0.lock().unwrap().iter().any(|s| s == id)
        }
        /// A stand-in consumer: listens to the event channel of the service it is
        /// started on, like the push consumer does, until its session ends.
        fn starter(&self) -> impl Fn(Arc<NodeService>, CancellationToken) {
            let seen = self.0.clone();
            move |ns, session| {
                let mut events = ns.subscribe_to_events();
                let seen = seen.clone();
                tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            _ = session.cancelled() => return,
                            ev = events.recv() => match ev {
                                Ok(env) => {
                                    if let DomainEvent::NodeUpdated { node_id, .. } = env.event {
                                        seen.lock().unwrap().push(node_id);
                                    }
                                }
                                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                                Err(_) => return,
                            }
                        }
                    }
                });
            }
        }
    }

    async fn create_text(ns: &NodeService, text: &str) -> Node {
        let node = Node::new("text".into(), text.into(), serde_json::json!({}));
        let id = ns.create_node(node).await.unwrap();
        ns.get_node(&id).await.unwrap().unwrap()
    }

    async fn edit(manager: &DatabaseManager, db: &str, node_id: &str, text: &str) {
        let ns = service_of(manager, db).await;
        let node = ns.get_node(node_id).await.unwrap().unwrap();
        ns.update_node(
            node_id,
            node.version,
            nodespace_core::NodeUpdate {
                content: Some(text.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    async fn until(cond: impl Fn() -> bool) -> bool {
        for _ in 0..100 {
            if cond() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        cond()
    }

    async fn evict(manager: &DatabaseManager, db: &str) {
        let id = manager.resolve_database_id(Some(db)).await.unwrap();
        assert!(manager.close(&id).await, "the database was open");
    }

    const FAST: Duration = Duration::from_millis(100);

    /// The bug: after the database is closed and reopened, an edit made through the new
    /// service reaches the consumer the session runs.
    #[tokio::test]
    async fn an_edit_after_an_eviction_reaches_the_live_consumer() {
        let dir = tempfile::tempdir().unwrap();
        let (manager, id, ns) = manager_with_db(dir.path()).await;
        let node = create_text(&ns, "one").await;
        let seen = Seen::default();
        let cancel = CancellationToken::new();
        tokio::spawn(supervise(
            ServiceSource::new(manager.clone(), id.clone()),
            ns,
            cancel.clone(),
            FAST,
            seen.starter(),
        ));
        tokio::time::sleep(Duration::from_millis(200)).await;

        edit(&manager, &id, &node.id, "before").await;
        assert!(until(|| seen.contains(&node.id)).await);
        seen.0.lock().unwrap().clear();

        evict(&manager, &id).await;
        // The database reopens on a new service (a request, or the supervisor's own
        // check) and the supervisor moves the session onto it.
        let _ = service_of(&manager, &id).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        edit(&manager, &id, &node.id, "after the eviction").await;
        assert!(
            until(|| seen.contains(&node.id)).await,
            "the consumer must be on the reopened service"
        );
        cancel.cancel();
    }

    /// Two evictions in a row: the session follows the database each time.
    #[tokio::test]
    async fn two_evictions_in_a_row_still_reach_the_live_consumer() {
        let dir = tempfile::tempdir().unwrap();
        let (manager, id, ns) = manager_with_db(dir.path()).await;
        let node = create_text(&ns, "one").await;
        let seen = Seen::default();
        let cancel = CancellationToken::new();
        tokio::spawn(supervise(
            ServiceSource::new(manager.clone(), id.clone()),
            ns,
            cancel.clone(),
            FAST,
            seen.starter(),
        ));
        for round in 0..2 {
            tokio::time::sleep(Duration::from_millis(200)).await;
            evict(&manager, &id).await;
            seen.0.lock().unwrap().clear();
            // Wait for the supervisor to follow before editing: the live path alone.
            tokio::time::sleep(Duration::from_millis(500)).await;
            edit(&manager, &id, &node.id, &format!("round {round}")).await;
            assert!(
                until(|| seen.contains(&node.id)).await,
                "eviction {round}: edit not seen"
            );
        }
        cancel.cancel();
    }

    /// An edit made while the database is closed (a CLI call reopens it) is made on the
    /// new service before the session is on it: the new session is started and the edit
    /// is left for its catch-up, so the test checks the session is on the new service
    /// and that a second edit lands live.
    #[tokio::test]
    async fn an_edit_that_reopens_the_database_is_followed_by_a_session_on_the_new_service() {
        let dir = tempfile::tempdir().unwrap();
        let (manager, id, ns) = manager_with_db(dir.path()).await;
        let node = create_text(&ns, "one").await;
        let starts = Arc::new(Mutex::new(Vec::<Arc<NodeService>>::new()));
        let cancel = CancellationToken::new();
        let recorded = starts.clone();
        tokio::spawn(supervise(
            ServiceSource::new(manager.clone(), id.clone()),
            ns.clone(),
            cancel.clone(),
            FAST,
            move |ns, _session| recorded.lock().unwrap().push(ns),
        ));
        tokio::time::sleep(Duration::from_millis(200)).await;
        evict(&manager, &id).await;
        // The very edit that reopens the database.
        edit(&manager, &id, &node.id, "while closed").await;
        let reopened = service_of(&manager, &id).await;
        assert!(
            until(|| starts
                .lock()
                .unwrap()
                .last()
                .is_some_and(|s| Arc::ptr_eq(s, &reopened)))
            .await,
            "a session is started on the service the database is on now"
        );
        assert!(!Arc::ptr_eq(&ns, &reopened));
        cancel.cancel();
    }

    /// A session that is not replaced keeps running: the service is not swapped while
    /// the database stays open.
    #[tokio::test]
    async fn an_open_database_keeps_its_session() {
        let dir = tempfile::tempdir().unwrap();
        let (manager, id, ns) = manager_with_db(dir.path()).await;
        let count = Arc::new(Mutex::new(0usize));
        let counted = count.clone();
        let cancel = CancellationToken::new();
        tokio::spawn(supervise(
            ServiceSource::new(manager.clone(), id.clone()),
            ns,
            cancel.clone(),
            FAST,
            move |_ns, _session| *counted.lock().unwrap() += 1,
        ));
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(*count.lock().unwrap(), 1);
        cancel.cancel();
    }

    /// Cancelling the session ends the one running under it.
    #[tokio::test]
    async fn cancelling_the_supervisor_ends_the_running_session() {
        let dir = tempfile::tempdir().unwrap();
        let (manager, id, ns) = manager_with_db(dir.path()).await;
        let token = Arc::new(Mutex::new(None::<CancellationToken>));
        let held = token.clone();
        let cancel = CancellationToken::new();
        tokio::spawn(supervise(
            ServiceSource::new(manager.clone(), id.clone()),
            ns,
            cancel.clone(),
            FAST,
            move |_ns, session| *held.lock().unwrap() = Some(session),
        ));
        tokio::time::sleep(Duration::from_millis(200)).await;
        cancel.cancel();
        let session = token.lock().unwrap().clone().expect("started");
        assert!(until(|| session.is_cancelled()).await);
    }

    /// A swap ends the session it replaces and leaves exactly one live, whatever the
    /// old session did with its token.
    #[tokio::test]
    async fn a_reattach_cancels_the_previous_session_and_leaves_one_live() {
        let dir = tempfile::tempdir().unwrap();
        let (manager, id, ns) = manager_with_db(dir.path()).await;
        let tokens = Arc::new(Mutex::new(Vec::<CancellationToken>::new()));
        let recorded = tokens.clone();
        let cancel = CancellationToken::new();
        tokio::spawn(supervise(
            ServiceSource::new(manager.clone(), id.clone()),
            ns,
            cancel.clone(),
            FAST,
            move |_ns, session| recorded.lock().unwrap().push(session),
        ));
        for swaps in 1..=2usize {
            tokio::time::sleep(Duration::from_millis(200)).await;
            evict(&manager, &id).await;
            let _ = service_of(&manager, &id).await;
            assert!(until(|| tokens.lock().unwrap().len() == swaps + 1).await);
            tokio::time::sleep(Duration::from_millis(300)).await;
            let all = tokens.lock().unwrap().clone();
            assert_eq!(all.len(), swaps + 1, "one session per service");
            let live = all.iter().filter(|t| !t.is_cancelled()).count();
            assert_eq!(live, 1, "exactly one live session after {swaps} swap(s)");
            assert!(
                !all.last().unwrap().is_cancelled(),
                "the newest is the live one"
            );
        }
        cancel.cancel();
    }
}

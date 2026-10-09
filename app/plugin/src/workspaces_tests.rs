//! `list_workspaces` against an in-process fake daemon (a hand-written tonic service over
//! `tokio::io::duplex`; no socket, no network, no real daemon). They hold that the six discovery
//! columns reach the frontend under the names it reads, and that the workspace this database is
//! bound to is the one marked `current`.

use std::convert::Infallible;
use std::io;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use hyper_util::rt::TokioIo;
use tauri::test::{mock_app, MockRuntime};
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_stream::StreamExt;
use tonic::codegen::{http, BoxFuture};
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Request, Response, Status};
use tower::service_fn;

use crate::pb::{
    ActivateDatabaseRequest, ActivateDatabaseResponse, GetIdentityRequest, GetIdentityResponse,
    ListWorkspacesRequest, ListWorkspacesResponse, WorkspaceInfo,
};
use crate::workspaces;

#[derive(Default)]
struct Fake {
    rows: Mutex<Vec<WorkspaceInfo>>,
    /// The bound person node id `GetIdentity` answers with.
    identity: Mutex<String>,
    /// The refusal `ListWorkspaces` answers with, when set.
    refuse_list: Mutex<Option<Status>>,
    /// Whether `GetIdentity` fails.
    identity_fails: Mutex<bool>,
    /// The ids `ActivateDatabase` was called with, in order.
    activated: Mutex<Vec<String>>,
    /// The refusal `ActivateDatabase` answers with, when set.
    refuse_activate: Mutex<Option<Status>>,
}

#[derive(Clone)]
struct FakeService(Arc<Fake>);

impl tonic::server::NamedService for FakeService {
    const NAME: &'static str = "nodespace.sync.v1.CloudSyncService";
}

macro_rules! unary {
    ($fake:expr, $request:expr, $req:ty, $resp:ty, |$f:ident| $body:expr) => {{
        struct Svc(Arc<Fake>);
        impl tonic::server::UnaryService<$req> for Svc {
            type Response = $resp;
            type Future = BoxFuture<Response<$resp>, Status>;
            fn call(&mut self, _request: Request<$req>) -> Self::Future {
                let $f = self.0.clone();
                Box::pin(async move { $body })
            }
        }
        let fake = $fake;
        Box::pin(async move {
            Ok(
                tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                    .unary(Svc(fake), $request)
                    .await,
            )
        })
    }};
}

impl tower::Service<http::Request<tonic::body::BoxBody>> for FakeService {
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<tonic::body::BoxBody>) -> Self::Future {
        let fake = self.0.clone();
        match request.uri().path() {
            "/nodespace.sync.v1.CloudSyncService/ListWorkspaces" => unary!(
                fake,
                request,
                ListWorkspacesRequest,
                ListWorkspacesResponse,
                |f| {
                    if let Some(status) = f.refuse_list.lock().unwrap().clone() {
                        return Err(status);
                    }
                    Ok(Response::new(ListWorkspacesResponse {
                        workspaces: f.rows.lock().unwrap().clone(),
                        selection: 0,
                        auto_selected: None,
                    }))
                }
            ),
            "/nodespace.sync.v1.CloudSyncService/GetIdentity" => unary!(
                fake,
                request,
                GetIdentityRequest,
                GetIdentityResponse,
                |f| {
                    if *f.identity_fails.lock().unwrap() {
                        return Err(Status::unavailable("identity unavailable"));
                    }
                    Ok(Response::new(GetIdentityResponse {
                        person_node_id: f.identity.lock().unwrap().clone(),
                        email: "me@example.com".into(),
                    }))
                }
            ),
            "/nodespace.sync.v1.CloudSyncService/ActivateDatabase" => {
                struct Svc(Arc<Fake>);
                impl tonic::server::UnaryService<ActivateDatabaseRequest> for Svc {
                    type Response = ActivateDatabaseResponse;
                    type Future = BoxFuture<Response<ActivateDatabaseResponse>, Status>;
                    fn call(&mut self, request: Request<ActivateDatabaseRequest>) -> Self::Future {
                        let f = self.0.clone();
                        Box::pin(async move {
                            f.activated
                                .lock()
                                .unwrap()
                                .push(request.into_inner().database_id);
                            if let Some(status) = f.refuse_activate.lock().unwrap().clone() {
                                return Err(status);
                            }
                            Ok(Response::new(ActivateDatabaseResponse {
                                synced: true,
                                schema: "tenant_b".into(),
                            }))
                        })
                    }
                }
                Box::pin(async move {
                    Ok(
                        tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                            .unary(Svc(fake), request)
                            .await,
                    )
                })
            }
            other => {
                let other = other.to_string();
                Box::pin(async move {
                    panic!("the workspace tests call no other RPC, got {other}");
                })
            }
        }
    }
}

fn connected() -> (Arc<Fake>, tauri::AppHandle<MockRuntime>) {
    let fake = Arc::new(Fake::default());
    let (pipes, incoming) = mpsc::unbounded_channel();
    tokio::spawn(
        Server::builder()
            .add_service(FakeService(fake.clone()))
            .serve_with_incoming(UnboundedReceiverStream::new(incoming).map(Ok::<_, io::Error>)),
    );
    let channel: Channel = Endpoint::from_static("http://fake-daemon.invalid")
        .connect_with_connector_lazy(service_fn(move |_| {
            let (client, server) = tokio::io::duplex(1 << 16);
            let _ = pipes.send(server);
            async move { Ok::<_, io::Error>(TokioIo::new(client)) }
        }));
    let app = mock_app();
    let handle = app.handle().clone();
    crate::connect(&handle, move || {
        let channel = channel.clone();
        Box::pin(async move { channel })
    });
    std::mem::forget(app);
    (fake, handle)
}

fn row(schema: &str, name: &str, person: &str, source: &str) -> WorkspaceInfo {
    WorkspaceInfo {
        tenant_schema: schema.into(),
        display_name: name.into(),
        person_node_id: person.into(),
        role: "tenant_admin".into(),
        status: "active".into(),
        source: source.into(),
        database_id: String::new(),
        active: false,
    }
}

/// The JSON the frontend receives is the fixture the frontend's own tests render the account
/// card from (`app/frontend/fixtures/list-workspaces.json`): a renamed or dropped field fails
/// here or there, not silently in the card.
#[tokio::test]
async fn the_rows_reach_the_frontend_as_the_fixture_its_tests_use() {
    let (fake, app) = connected();
    *fake.rows.lock().unwrap() = vec![
        WorkspaceInfo {
            database_id: "db-acme".into(),
            active: true,
            ..row("tenant_acme", "Acme Inc", "p1", "bound")
        },
        WorkspaceInfo {
            role: "member".into(),
            ..row("tenant_other", "Other Co", "p9", "bound")
        },
    ];
    *fake.identity.lock().unwrap() = "p1".into();
    let rows = workspaces::list_workspaces(app).await.unwrap();
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../../frontend/fixtures/list-workspaces.json")).unwrap();
    assert_eq!(serde_json::to_value(&rows).unwrap(), fixture);
}

#[tokio::test]
async fn the_workspace_the_database_is_bound_to_is_the_one_marked_current() {
    let (fake, app) = connected();
    // Two workspaces the person has an identity in: `source` cannot tell them apart.
    *fake.rows.lock().unwrap() = vec![
        row("tenant_a", "Alpha", "pa", "bound"),
        row("tenant_b", "Beta", "pb", "bound"),
        row("tenant_c", "Gamma", "", "entry"),
    ];
    *fake.identity.lock().unwrap() = "pb".into();
    let rows = workspaces::list_workspaces(app).await.unwrap();
    let current: Vec<_> = rows
        .iter()
        .filter(|w| w.current)
        .map(|w| w.tenant_schema.as_str())
        .collect();
    assert_eq!(current, vec!["tenant_b"]);
    assert_eq!(rows.len(), 3, "every row is returned, current or not");
}

#[tokio::test]
async fn an_empty_identity_marks_no_row_even_when_a_row_has_no_person_node_yet() {
    let (fake, app) = connected();
    // The owner's first bind: the person node is in neither the row nor the identity.
    *fake.rows.lock().unwrap() = vec![row("tenant_new", "New", "", "owner")];
    let rows = workspaces::list_workspaces(app).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(!rows[0].current);
}

#[tokio::test]
async fn a_failed_identity_read_still_returns_the_rows_unmarked() {
    let (fake, app) = connected();
    *fake.rows.lock().unwrap() = vec![row("tenant_a", "Alpha", "pa", "bound")];
    *fake.identity.lock().unwrap() = "pa".into();
    *fake.identity_fails.lock().unwrap() = true;
    let rows = workspaces::list_workspaces(app).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(!rows[0].current);
}

#[tokio::test]
async fn a_refusal_comes_back_as_the_daemons_message_alone() {
    let (fake, app) = connected();
    *fake.refuse_list.lock().unwrap() =
        Some(Status::unauthenticated("no session token — sign in first"));
    let err = workspaces::list_workspaces(app).await.unwrap_err();
    assert_eq!(err, "no session token — sign in first");
}

#[tokio::test]
async fn list_workspaces_fails_cleanly_before_the_daemon_is_connected() {
    let app = mock_app();
    assert_eq!(
        workspaces::list_workspaces(app.handle().clone()).await,
        Err("the Sync daemon is not connected yet".to_string())
    );
}

#[tokio::test]
async fn each_row_carries_the_local_database_of_its_workspace() {
    let (fake, app) = connected();
    *fake.rows.lock().unwrap() = vec![
        WorkspaceInfo {
            database_id: "db-a".into(),
            active: true,
            ..row("tenant_a", "Alpha", "pa", "bound")
        },
        WorkspaceInfo {
            database_id: "db-b".into(),
            ..row("tenant_b", "Beta", "pb", "bound")
        },
        row("tenant_c", "Gamma", "", "entry"),
    ];
    let rows = workspaces::list_workspaces(app).await.unwrap();
    let seen: Vec<_> = rows
        .iter()
        .map(|w| (w.database_id.as_str(), w.active))
        .collect();
    assert_eq!(seen, vec![("db-a", true), ("db-b", false), ("", false)]);
}

#[tokio::test]
async fn switching_activates_the_database_of_the_workspace() {
    let (fake, app) = connected();
    workspaces::switch_workspace(app, "db-b".into())
        .await
        .unwrap();
    assert_eq!(*fake.activated.lock().unwrap(), vec!["db-b".to_string()]);
}

#[tokio::test]
async fn switching_to_a_workspace_without_a_database_is_refused_and_never_deactivates_sync() {
    let (fake, app) = connected();
    for id in ["", "   "] {
        let err = workspaces::switch_workspace(app.clone(), id.into())
            .await
            .unwrap_err();
        assert!(err.contains("Sign in to it first"), "{err}");
    }
    // An empty id would reach the daemon as "deactivate": it must never be sent.
    assert!(fake.activated.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_refused_switch_comes_back_as_the_daemons_message_alone() {
    let (fake, app) = connected();
    *fake.refuse_activate.lock().unwrap() = Some(Status::not_found("unknown database db-x"));
    let err = workspaces::switch_workspace(app, "db-x".into())
        .await
        .unwrap_err();
    assert_eq!(err, "unknown database db-x");
}

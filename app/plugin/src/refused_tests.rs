//! The refused-relationship commands against an in-process fake daemon (a hand-written tonic
//! service over `tokio::io::duplex`; no socket, no network, no real daemon). They hold that the
//! list hands every field through in the daemon's order with its total, that a dismissal names
//! its edge and "Dismiss all" asks once, and that a refusal reaches the frontend as the
//! daemon's message alone.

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
    DismissAllRefusedRelationshipsRequest, DismissAllRefusedRelationshipsResponse,
    DismissRefusedRelationshipRequest, DismissRefusedRelationshipResponse,
    ListRefusedRelationshipsRequest, ListRefusedRelationshipsResponse, RefusedRelationship,
};
use crate::refused;

#[derive(Default)]
struct Fake {
    answer: Mutex<ListRefusedRelationshipsResponse>,
    refuse: Mutex<Option<Status>>,
    dismissed: Mutex<Vec<String>>,
    dismissed_all: Mutex<u32>,
}

#[derive(Clone)]
struct FakeService(Arc<Fake>);

impl tonic::server::NamedService for FakeService {
    const NAME: &'static str = "nodespace.sync.v1.CloudSyncService";
}

/// The refusal the fake answers with, when one is set.
fn refusal(fake: &Fake) -> Option<Status> {
    fake.refuse.lock().unwrap().clone()
}

struct ListSvc(Arc<Fake>);

impl tonic::server::UnaryService<ListRefusedRelationshipsRequest> for ListSvc {
    type Response = ListRefusedRelationshipsResponse;
    type Future = BoxFuture<Response<ListRefusedRelationshipsResponse>, Status>;
    fn call(&mut self, _request: Request<ListRefusedRelationshipsRequest>) -> Self::Future {
        let fake = self.0.clone();
        Box::pin(async move {
            if let Some(status) = refusal(&fake) {
                return Err(status);
            }
            Ok(Response::new(fake.answer.lock().unwrap().clone()))
        })
    }
}

struct DismissSvc(Arc<Fake>);

impl tonic::server::UnaryService<DismissRefusedRelationshipRequest> for DismissSvc {
    type Response = DismissRefusedRelationshipResponse;
    type Future = BoxFuture<Response<DismissRefusedRelationshipResponse>, Status>;
    fn call(&mut self, request: Request<DismissRefusedRelationshipRequest>) -> Self::Future {
        let fake = self.0.clone();
        Box::pin(async move {
            if let Some(status) = refusal(&fake) {
                return Err(status);
            }
            let edge_id = request.into_inner().edge_id;
            let dismissed = edge_id == "edge-1";
            fake.dismissed.lock().unwrap().push(edge_id);
            Ok(Response::new(DismissRefusedRelationshipResponse {
                dismissed,
            }))
        })
    }
}

struct DismissAllSvc(Arc<Fake>);

impl tonic::server::UnaryService<DismissAllRefusedRelationshipsRequest> for DismissAllSvc {
    type Response = DismissAllRefusedRelationshipsResponse;
    type Future = BoxFuture<Response<DismissAllRefusedRelationshipsResponse>, Status>;
    fn call(&mut self, _request: Request<DismissAllRefusedRelationshipsRequest>) -> Self::Future {
        let fake = self.0.clone();
        Box::pin(async move {
            if let Some(status) = refusal(&fake) {
                return Err(status);
            }
            *fake.dismissed_all.lock().unwrap() += 1;
            Ok(Response::new(DismissAllRefusedRelationshipsResponse {
                dismissed: 3,
            }))
        })
    }
}

fn unary<S, Q>(
    svc: S,
    request: http::Request<tonic::body::BoxBody>,
) -> BoxFuture<http::Response<tonic::body::BoxBody>, Infallible>
where
    S: tonic::server::UnaryService<Q> + Send + 'static,
    S::Response: prost::Message + 'static,
    S::Future: Send,
    Q: prost::Message + Default + Send + 'static,
{
    Box::pin(async move {
        Ok(
            tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                .unary(svc, request)
                .await,
        )
    })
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
            "/nodespace.sync.v1.CloudSyncService/ListRefusedRelationships" => {
                unary(ListSvc(fake), request)
            }
            "/nodespace.sync.v1.CloudSyncService/DismissRefusedRelationship" => {
                unary(DismissSvc(fake), request)
            }
            "/nodespace.sync.v1.CloudSyncService/DismissAllRefusedRelationships" => {
                unary(DismissAllSvc(fake), request)
            }
            other => {
                let other = other.to_string();
                Box::pin(async move {
                    panic!("the refused relationship tests call no other RPC, got {other}");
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

fn row(n: u32) -> RefusedRelationship {
    RefusedRelationship {
        edge_id: format!("edge-{n}"),
        rel_type: "tasks".into(),
        from_id: format!("from-{n}"),
        to_id: format!("to-{n}"),
        from_title: format!("From {n}"),
        to_title: String::new(),
        reason: "this device could not apply it: not defined".into(),
    }
}

#[tokio::test]
async fn the_list_comes_back_in_the_daemons_order_with_every_field_and_the_total() {
    let (fake, app) = connected();
    *fake.answer.lock().unwrap() = ListRefusedRelationshipsResponse {
        relationships: vec![row(2), row(1)],
        total: 5,
    };
    let got = refused::list_refused_relationships(app).await.unwrap();
    assert_eq!(got.total, 5);
    assert_eq!(
        got.relationships,
        vec![
            refused::RefusedRelationship {
                edge_id: "edge-2".into(),
                rel_type: "tasks".into(),
                from_id: "from-2".into(),
                to_id: "to-2".into(),
                from_title: "From 2".into(),
                to_title: String::new(),
                reason: "this device could not apply it: not defined".into(),
            },
            refused::RefusedRelationship {
                edge_id: "edge-1".into(),
                rel_type: "tasks".into(),
                from_id: "from-1".into(),
                to_id: "to-1".into(),
                from_title: "From 1".into(),
                to_title: String::new(),
                reason: "this device could not apply it: not defined".into(),
            },
        ]
    );
}

#[tokio::test]
async fn dismissing_names_the_edge_and_dismiss_all_asks_once() {
    let (fake, app) = connected();
    assert!(
        refused::dismiss_refused_relationship(app.clone(), "edge-1".into())
            .await
            .unwrap()
    );
    assert!(
        !refused::dismiss_refused_relationship(app.clone(), "edge-9".into())
            .await
            .unwrap()
    );
    assert_eq!(
        fake.dismissed.lock().unwrap().clone(),
        vec!["edge-1", "edge-9"]
    );
    assert_eq!(
        refused::dismiss_all_refused_relationships(app)
            .await
            .unwrap(),
        3
    );
    assert_eq!(*fake.dismissed_all.lock().unwrap(), 1);
}

#[tokio::test]
async fn a_refusal_reaches_the_frontend_as_the_daemons_message_alone() {
    let (fake, app) = connected();
    *fake.refuse.lock().unwrap() = Some(Status::internal("could not read the sync state: x"));
    assert_eq!(
        refused::list_refused_relationships(app.clone())
            .await
            .unwrap_err(),
        "could not read the sync state: x"
    );
    assert_eq!(
        refused::dismiss_refused_relationship(app.clone(), "edge-1".into())
            .await
            .unwrap_err(),
        "could not read the sync state: x"
    );
    assert_eq!(
        refused::dismiss_all_refused_relationships(app)
            .await
            .unwrap_err(),
        "could not read the sync state: x"
    );
    assert!(fake.dismissed.lock().unwrap().is_empty());
}

#[tokio::test]
async fn it_fails_cleanly_before_the_daemon_is_connected() {
    let app = mock_app();
    assert!(refused::list_refused_relationships(app.handle().clone())
        .await
        .is_err());
}

//! The saved-copies command against an in-process fake daemon (a hand-written tonic service
//! over `tokio::io::duplex`; no socket, no network, no real daemon). They hold that the
//! command asks for the newest copies, hands every field of every copy through, keeps the
//! daemon's order and total, and reports a refusal as the daemon's message alone.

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
    ClearSavedCopiesRequest, ClearSavedCopiesResponse, DeleteSavedCopyRequest,
    DeleteSavedCopyResponse, ListSavedCopiesRequest, ListSavedCopiesResponse, SavedCopy,
};
use crate::saved_copies;

/// The limits the fake received, in order; what it answers with; the refusal it answers
/// with, when set.
#[derive(Default)]
struct Fake {
    limits: Mutex<Vec<u32>>,
    answer: Mutex<ListSavedCopiesResponse>,
    refuse: Mutex<Option<Status>>,
    /// The entry ids the fake was asked to delete, and how many times it was asked to clear.
    deleted: Mutex<Vec<String>>,
    cleared: Mutex<u32>,
}

#[derive(Clone)]
struct FakeService(Arc<Fake>);

impl tonic::server::NamedService for FakeService {
    const NAME: &'static str = "nodespace.sync.v1.CloudSyncService";
}

struct Svc(Arc<Fake>);

impl tonic::server::UnaryService<ListSavedCopiesRequest> for Svc {
    type Response = ListSavedCopiesResponse;
    type Future = BoxFuture<Response<ListSavedCopiesResponse>, Status>;
    fn call(&mut self, request: Request<ListSavedCopiesRequest>) -> Self::Future {
        let fake = self.0.clone();
        Box::pin(async move {
            fake.limits.lock().unwrap().push(request.into_inner().limit);
            if let Some(status) = fake.refuse.lock().unwrap().clone() {
                return Err(status);
            }
            Ok(Response::new(fake.answer.lock().unwrap().clone()))
        })
    }
}

struct DeleteSvc(Arc<Fake>);

impl tonic::server::UnaryService<DeleteSavedCopyRequest> for DeleteSvc {
    type Response = DeleteSavedCopyResponse;
    type Future = BoxFuture<Response<DeleteSavedCopyResponse>, Status>;
    fn call(&mut self, request: Request<DeleteSavedCopyRequest>) -> Self::Future {
        let fake = self.0.clone();
        Box::pin(async move {
            if let Some(status) = fake.refuse.lock().unwrap().clone() {
                return Err(status);
            }
            fake.deleted
                .lock()
                .unwrap()
                .push(request.into_inner().entry_id);
            Ok(Response::new(DeleteSavedCopyResponse { removed: 1 }))
        })
    }
}

struct ClearSvc(Arc<Fake>);

impl tonic::server::UnaryService<ClearSavedCopiesRequest> for ClearSvc {
    type Response = ClearSavedCopiesResponse;
    type Future = BoxFuture<Response<ClearSavedCopiesResponse>, Status>;
    fn call(&mut self, _request: Request<ClearSavedCopiesRequest>) -> Self::Future {
        let fake = self.0.clone();
        Box::pin(async move {
            if let Some(status) = fake.refuse.lock().unwrap().clone() {
                return Err(status);
            }
            *fake.cleared.lock().unwrap() += 1;
            Ok(Response::new(ClearSavedCopiesResponse { removed: 7 }))
        })
    }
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
            "/nodespace.sync.v1.CloudSyncService/ListSavedCopies" => Box::pin(async move {
                Ok(
                    tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                        .unary(Svc(fake), request)
                        .await,
                )
            }),
            "/nodespace.sync.v1.CloudSyncService/DeleteSavedCopy" => Box::pin(async move {
                Ok(
                    tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                        .unary(DeleteSvc(fake), request)
                        .await,
                )
            }),
            "/nodespace.sync.v1.CloudSyncService/ClearSavedCopies" => Box::pin(async move {
                Ok(
                    tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                        .unary(ClearSvc(fake), request)
                        .await,
                )
            }),
            other => {
                let other = other.to_string();
                Box::pin(async move {
                    panic!("the saved copies tests call no other RPC, got {other}");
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

fn copy(kind: &str, node: &str) -> SavedCopy {
    SavedCopy {
        entry_id: format!("entry-{node}"),
        kind: kind.into(),
        when: "2026-10-12T10:00:00+00:00".into(),
        node_id: node.into(),
        title: format!("title of {node}"),
        text: format!("text of {node}\nsecond line"),
        text_truncated: node == "cut",
        cause: if kind == "superseded_edit" {
            "occ".into()
        } else {
            "unsynced_at_removal".into()
        },
        reason: if kind == "superseded_edit" {
            String::new()
        } else {
            "never_synced".into()
        },
        workspace: if kind == "superseded_edit" {
            String::new()
        } else {
            "Acme".into()
        },
    }
}

#[tokio::test]
async fn the_copies_come_back_in_the_daemons_order_with_every_field_and_the_total() {
    let (fake, app) = connected();
    *fake.answer.lock().unwrap() = ListSavedCopiesResponse {
        copies: vec![
            copy("unsynced_note_at_removal", "cut"),
            copy("superseded_edit", "b"),
        ],
        total: 9,
    };
    let got = saved_copies::list_saved_copies(app).await.unwrap();
    assert_eq!(got.total, 9);
    assert_eq!(got.copies.len(), 2);
    assert_eq!(
        got.copies[0],
        saved_copies::SavedCopy {
            entry_id: "entry-cut".into(),
            kind: "unsynced_note_at_removal".into(),
            when: "2026-10-12T10:00:00+00:00".into(),
            node_id: "cut".into(),
            title: "title of cut".into(),
            text: "text of cut\nsecond line".into(),
            text_truncated: true,
            cause: "unsynced_at_removal".into(),
            reason: "never_synced".into(),
            workspace: "Acme".into(),
        }
    );
    assert_eq!(got.copies[1].node_id, "b");
    assert_eq!(got.copies[1].kind, "superseded_edit");
    assert_eq!(got.copies[1].cause, "occ");
    assert!(!got.copies[1].text_truncated);
}

#[tokio::test]
async fn an_empty_journal_is_an_empty_list() {
    let (_fake, app) = connected();
    let got = saved_copies::list_saved_copies(app).await.unwrap();
    assert!(got.copies.is_empty());
    assert_eq!(got.total, 0);
}

#[tokio::test]
async fn it_asks_the_daemon_for_the_newest_hundred() {
    let (fake, app) = connected();
    saved_copies::list_saved_copies(app).await.unwrap();
    assert_eq!(fake.limits.lock().unwrap().clone(), vec![100]);
}

#[tokio::test]
async fn a_refusal_reaches_the_frontend_as_the_daemons_message_alone() {
    let (fake, app) = connected();
    *fake.refuse.lock().unwrap() = Some(Status::internal("could not read the saved copies: x"));
    let err = saved_copies::list_saved_copies(app).await.unwrap_err();
    assert_eq!(err, "could not read the saved copies: x");
}

#[tokio::test]
async fn it_fails_cleanly_before_the_daemon_is_connected() {
    let app = mock_app();
    assert!(saved_copies::list_saved_copies(app.handle().clone())
        .await
        .is_err());
}

#[tokio::test]
async fn deleting_a_copy_names_its_entry_and_reports_how_many_went() {
    let (fake, app) = connected();
    let removed = saved_copies::delete_saved_copy(app, "entry-b".into())
        .await
        .unwrap();
    assert_eq!(removed, 1);
    assert_eq!(fake.deleted.lock().unwrap().clone(), vec!["entry-b"]);
}

#[tokio::test]
async fn clearing_asks_the_daemon_once_and_reports_how_many_went() {
    let (fake, app) = connected();
    assert_eq!(saved_copies::clear_saved_copies(app).await.unwrap(), 7);
    assert_eq!(*fake.cleared.lock().unwrap(), 1);
}

#[tokio::test]
async fn a_refused_delete_or_clear_reaches_the_frontend_as_the_daemons_message() {
    let (fake, app) = connected();
    *fake.refuse.lock().unwrap() = Some(Status::internal("could not delete the saved copy: x"));
    assert_eq!(
        saved_copies::delete_saved_copy(app.clone(), "e".into())
            .await
            .unwrap_err(),
        "could not delete the saved copy: x"
    );
    assert_eq!(
        saved_copies::clear_saved_copies(app).await.unwrap_err(),
        "could not delete the saved copy: x"
    );
    assert!(fake.deleted.lock().unwrap().is_empty());
}

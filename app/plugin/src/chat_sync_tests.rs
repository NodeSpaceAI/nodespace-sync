//! The "Sync AI chats" commands against an in-process fake daemon (a hand-written tonic
//! service over `tokio::io::duplex`; no socket, no network, no real daemon). They hold that the
//! commands pass their arguments through unchanged, report the daemon's value (an unknown one
//! as not read, never as on) and hand a refusal back as the daemon's message alone.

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

use crate::chat_sync;
use crate::pb::{ChatSyncInfo, GetChatSyncRequest, SetChatSyncRequest};

/// What the fake received, in order, as `rpc:arguments`; the value it answers with; the
/// refusal every call answers with, when set.
#[derive(Default)]
struct Fake {
    seen: Mutex<Vec<String>>,
    answer_value: Mutex<i32>,
    refuse: Mutex<Option<Status>>,
}

#[derive(Clone)]
struct FakeService(Arc<Fake>);

impl tonic::server::NamedService for FakeService {
    const NAME: &'static str = "nodespace.sync.v1.CloudSyncService";
}

impl Fake {
    // `tonic::Status` is the error type a gRPC handler returns, so it cannot be boxed here.
    #[allow(clippy::result_large_err)]
    fn reply(&self, rpc: &str, args: String) -> Result<ChatSyncInfo, Status> {
        self.seen.lock().unwrap().push(format!("{rpc}:{args}"));
        if let Some(status) = self.refuse.lock().unwrap().clone() {
            return Err(status);
        }
        Ok(ChatSyncInfo {
            value: *self.answer_value.lock().unwrap(),
            upload_count: 3,
            private_collection_ready: true,
            workspace_name: "Acme".into(),
        })
    }
}

macro_rules! unary {
    ($fake:expr, $request:expr, $req:ty, |$r:ident| $body:expr) => {{
        struct Svc(Arc<Fake>);
        impl tonic::server::UnaryService<$req> for Svc {
            type Response = ChatSyncInfo;
            type Future = BoxFuture<Response<ChatSyncInfo>, Status>;
            fn call(&mut self, request: Request<$req>) -> Self::Future {
                let fake = self.0.clone();
                Box::pin(async move {
                    let $r = request.into_inner();
                    let (rpc, args): (&str, String) = $body;
                    fake.reply(rpc, args).map(Response::new)
                })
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
            "/nodespace.sync.v1.CloudSyncService/GetChatSync" => {
                unary!(fake, request, GetChatSyncRequest, |_r| (
                    "get_chat_sync",
                    String::new()
                ))
            }
            "/nodespace.sync.v1.CloudSyncService/SetChatSync" => {
                unary!(fake, request, SetChatSyncRequest, |r| (
                    "set_chat_sync",
                    format!("{}|{}", r.enabled, r.confirmed_upload_count)
                ))
            }
            other => {
                let other = other.to_string();
                Box::pin(async move {
                    panic!("the chat sync tests call no other RPC, got {other}");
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

fn set_value(fake: &Fake, value: crate::pb::chat_sync_info::Value) {
    *fake.answer_value.lock().unwrap() = value as i32;
}

#[tokio::test]
async fn get_reports_the_daemons_value_and_what_turning_on_uploads() {
    use crate::pb::chat_sync_info::Value;
    for (value, expected) in [
        (Value::Off, "off"),
        (Value::On, "on"),
        (Value::Unread, "unread"),
    ] {
        let (fake, app) = connected();
        set_value(&fake, value);
        let got = chat_sync::get_chat_sync(app).await.unwrap();
        assert_eq!(
            got,
            chat_sync::ChatSync {
                value: expected.into(),
                upload_count: 3,
                private_collection_ready: true,
                workspace_name: "Acme".into(),
            }
        );
        assert_eq!(fake.seen.lock().unwrap().clone(), vec!["get_chat_sync:"]);
    }
}

/// A value this plugin does not know is reported as not read, never as on: the frontend must
/// not offer to turn off, or show as on, something it cannot name.
#[tokio::test]
async fn an_unknown_value_is_never_reported_as_on() {
    let (fake, app) = connected();
    *fake.answer_value.lock().unwrap() = 99;
    let got = chat_sync::get_chat_sync(app).await.unwrap();
    assert_eq!(got.value, "unread");
}

#[tokio::test]
async fn set_passes_the_choice_and_the_confirmed_count_through_unchanged() {
    use crate::pb::chat_sync_info::Value;
    let (fake, app) = connected();
    set_value(&fake, Value::On);
    let got = chat_sync::set_chat_sync(app.clone(), true, 7)
        .await
        .unwrap();
    assert_eq!(got.value, "on");
    set_value(&fake, Value::Off);
    let got = chat_sync::set_chat_sync(app, false, 0).await.unwrap();
    assert_eq!(got.value, "off");
    assert_eq!(
        fake.seen.lock().unwrap().clone(),
        vec!["set_chat_sync:true|7", "set_chat_sync:false|0"]
    );
}

#[tokio::test]
async fn a_refusal_reaches_the_frontend_as_the_daemons_message_alone() {
    let (fake, app) = connected();
    *fake.refuse.lock().unwrap() = Some(Status::failed_precondition(
        "confirm the upload of 2 chats before turning on Sync AI chats",
    ));
    let err = chat_sync::set_chat_sync(app.clone(), true, 0)
        .await
        .unwrap_err();
    assert_eq!(
        err,
        "confirm the upload of 2 chats before turning on Sync AI chats"
    );
    let err = chat_sync::get_chat_sync(app).await.unwrap_err();
    assert!(!err.contains("FailedPrecondition"), "{err}");
}

#[tokio::test]
async fn both_commands_fail_cleanly_before_the_daemon_is_connected() {
    let app = mock_app();
    let handle = app.handle().clone();
    assert!(chat_sync::get_chat_sync(handle.clone()).await.is_err());
    assert!(chat_sync::set_chat_sync(handle, true, 0).await.is_err());
}

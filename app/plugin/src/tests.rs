//! The plugin's tests run against an in-process fake daemon: a hand-written tonic service for
//! the RPCs the plugin calls, reached over `tokio::io::duplex` (no socket, no network, no
//! model, no real daemon, nothing registered with the OS).

use std::collections::VecDeque;
use std::convert::Infallible;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use hyper_util::rt::TokioIo;
use tauri::test::{mock_app, MockRuntime};
use tauri::Listener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::codegen::{http, BoxFuture};
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Request, Response, Status};
use tower::service_fn;

use crate::commands::{
    self, forward_conflicts, forward_status, SyncStatus, Timing, CONFLICT_EVENT, STATUS_EVENT,
};
use crate::pb::conflict_notification::Cause;
use crate::pb::sync_status_event::State;
use crate::pb::{
    BindChoice, BindTenantRequest, BindTenantResponse, CancelSignInRequest, CancelSignInResponse,
    ConfirmBindRequest, ConfirmBindResponse, ConfirmFirstSyncRequest, ConfirmFirstSyncResponse,
    ConflictNotification, InitiateOAuthRequest, InitiateOAuthResponse, SignOutRequest,
    SignOutResponse, SyncStatusEvent, WatchConflictsRequest, WatchSyncStatusRequest,
};

type EventStream = Pin<Box<dyn Stream<Item = Result<SyncStatusEvent, Status>> + Send>>;

/// What one `WatchSyncStatus` call yields, then whether the stream stays open.
struct Watch {
    events: Vec<Result<SyncStatusEvent, Status>>,
    stays_open: bool,
}

/// How the fake answers one `WatchSyncStatus` call.
enum Script {
    Stream(Watch),
    Refuse(Box<Status>),
}

#[derive(Default)]
struct Fake {
    /// One script per call; a call with none left gets an open, silent stream.
    watches: Mutex<VecDeque<Script>>,
    watch_calls: AtomicUsize,
    sign_out_result: Mutex<Option<Status>>,
    sign_out_calls: AtomicUsize,
    /// The refusal `InitiateOAuth` answers with; unset means it starts an attempt.
    initiate_result: Mutex<Option<Status>>,
    /// The requests `InitiateOAuth` received.
    initiate_requests: Mutex<Vec<InitiateOAuthRequest>>,
    /// The refusal `CancelSignIn` answers with, and the answer when it does not refuse.
    cancel_result: Mutex<Option<Status>>,
    cancel_was_in_progress: AtomicBool,
    cancel_requests: Mutex<Vec<CancelSignInRequest>>,
    /// The refusal `BindTenant` answers with; unset means it succeeds.
    bind_result: Mutex<Option<Status>>,
    /// The requests `BindTenant` received.
    bind_requests: Mutex<Vec<BindTenantRequest>>,
    /// The refusal `ConfirmFirstSync` answers with; unset means it succeeds.
    confirm_result: Mutex<Option<Status>>,
    confirm_calls: AtomicUsize,
    /// The owner details the last `ConfirmFirstSync` carried.
    confirm_details: Mutex<Option<crate::pb::OwnerDetails>>,
    /// The choices `ConfirmBind` received.
    bind_choices: Mutex<Vec<i32>>,
    /// One script per `WatchConflicts` call (events, then the stream stays open or ends).
    conflict_watches: Mutex<VecDeque<(Vec<ConflictNotification>, bool)>>,
    conflict_watch_calls: AtomicUsize,
    /// Which mutating calls arrived, in order: "bind" and "sign_out".
    order: Mutex<Vec<&'static str>>,
}

impl Fake {
    fn script(&self, script: Script) {
        self.watches.lock().unwrap().push_back(script);
    }

    fn next_watch(&self) -> Result<EventStream, Box<Status>> {
        self.watch_calls.fetch_add(1, Ordering::SeqCst);
        let script = match self.watches.lock().unwrap().pop_front() {
            Some(Script::Stream(watch)) => watch,
            Some(Script::Refuse(status)) => return Err(status),
            None => Watch {
                events: vec![],
                stays_open: true,
            },
        };
        let events = tokio_stream::iter(script.events);
        Ok(if script.stays_open {
            Box::pin(events.chain(tokio_stream::pending()))
        } else {
            Box::pin(events)
        })
    }
}

#[derive(Clone)]
struct FakeService(Arc<Fake>);

impl tonic::server::NamedService for FakeService {
    const NAME: &'static str = "nodespace.sync.v1.CloudSyncService";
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
            "/nodespace.sync.v1.CloudSyncService/WatchSyncStatus" => {
                struct Svc(Arc<Fake>);
                impl tonic::server::ServerStreamingService<WatchSyncStatusRequest> for Svc {
                    type Response = SyncStatusEvent;
                    type ResponseStream = EventStream;
                    type Future = BoxFuture<Response<EventStream>, Status>;
                    fn call(&mut self, _: Request<WatchSyncStatusRequest>) -> Self::Future {
                        let fake = self.0.clone();
                        Box::pin(async move {
                            fake.next_watch()
                                .map(Response::new)
                                .map_err(|status| *status)
                        })
                    }
                }
                Box::pin(async move {
                    Ok(
                        tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                            .server_streaming(Svc(fake), request)
                            .await,
                    )
                })
            }
            "/nodespace.sync.v1.CloudSyncService/SignOut" => {
                struct Svc(Arc<Fake>);
                impl tonic::server::UnaryService<SignOutRequest> for Svc {
                    type Response = SignOutResponse;
                    type Future = BoxFuture<Response<SignOutResponse>, Status>;
                    fn call(&mut self, _: Request<SignOutRequest>) -> Self::Future {
                        let fake = self.0.clone();
                        Box::pin(async move {
                            fake.sign_out_calls.fetch_add(1, Ordering::SeqCst);
                            fake.order.lock().unwrap().push("sign_out");
                            match fake.sign_out_result.lock().unwrap().clone() {
                                Some(status) => Err(status),
                                None => Ok(Response::new(SignOutResponse {})),
                            }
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
            "/nodespace.sync.v1.CloudSyncService/CancelSignIn" => {
                struct Svc(Arc<Fake>);
                impl tonic::server::UnaryService<CancelSignInRequest> for Svc {
                    type Response = CancelSignInResponse;
                    type Future = BoxFuture<Response<CancelSignInResponse>, Status>;
                    fn call(&mut self, request: Request<CancelSignInRequest>) -> Self::Future {
                        let fake = self.0.clone();
                        Box::pin(async move {
                            fake.cancel_requests
                                .lock()
                                .unwrap()
                                .push(request.into_inner());
                            match fake.cancel_result.lock().unwrap().clone() {
                                Some(status) => Err(status),
                                None => Ok(Response::new(CancelSignInResponse {
                                    was_in_progress: fake
                                        .cancel_was_in_progress
                                        .load(Ordering::SeqCst),
                                })),
                            }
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
            "/nodespace.sync.v1.CloudSyncService/InitiateOAuth" => {
                struct Svc(Arc<Fake>);
                impl tonic::server::UnaryService<InitiateOAuthRequest> for Svc {
                    type Response = InitiateOAuthResponse;
                    type Future = BoxFuture<Response<InitiateOAuthResponse>, Status>;
                    fn call(&mut self, request: Request<InitiateOAuthRequest>) -> Self::Future {
                        let fake = self.0.clone();
                        Box::pin(async move {
                            fake.initiate_requests
                                .lock()
                                .unwrap()
                                .push(request.into_inner());
                            match fake.initiate_result.lock().unwrap().clone() {
                                Some(status) => Err(status),
                                None => Ok(Response::new(InitiateOAuthResponse {
                                    attempt_id: "attempt-1".into(),
                                })),
                            }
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
            "/nodespace.sync.v1.CloudSyncService/BindTenant" => {
                struct Svc(Arc<Fake>);
                impl tonic::server::UnaryService<BindTenantRequest> for Svc {
                    type Response = BindTenantResponse;
                    type Future = BoxFuture<Response<BindTenantResponse>, Status>;
                    fn call(&mut self, request: Request<BindTenantRequest>) -> Self::Future {
                        let fake = self.0.clone();
                        Box::pin(async move {
                            fake.bind_requests
                                .lock()
                                .unwrap()
                                .push(request.into_inner());
                            fake.order.lock().unwrap().push("bind");
                            match fake.bind_result.lock().unwrap().clone() {
                                Some(status) => Err(status),
                                None => Ok(Response::new(BindTenantResponse::default())),
                            }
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
            "/nodespace.sync.v1.CloudSyncService/ConfirmFirstSync" => {
                struct Svc(Arc<Fake>);
                impl tonic::server::UnaryService<ConfirmFirstSyncRequest> for Svc {
                    type Response = ConfirmFirstSyncResponse;
                    type Future = BoxFuture<Response<ConfirmFirstSyncResponse>, Status>;
                    fn call(&mut self, req: Request<ConfirmFirstSyncRequest>) -> Self::Future {
                        let fake = self.0.clone();
                        Box::pin(async move {
                            fake.confirm_calls.fetch_add(1, Ordering::SeqCst);
                            *fake.confirm_details.lock().unwrap() = req.into_inner().owner_details;
                            match fake.confirm_result.lock().unwrap().clone() {
                                Some(status) => Err(status),
                                None => Ok(Response::new(ConfirmFirstSyncResponse {})),
                            }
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
            "/nodespace.sync.v1.CloudSyncService/ConfirmBind" => {
                struct Svc(Arc<Fake>);
                impl tonic::server::UnaryService<ConfirmBindRequest> for Svc {
                    type Response = ConfirmBindResponse;
                    type Future = BoxFuture<Response<ConfirmBindResponse>, Status>;
                    fn call(&mut self, req: Request<ConfirmBindRequest>) -> Self::Future {
                        let fake = self.0.clone();
                        Box::pin(async move {
                            fake.bind_choices
                                .lock()
                                .unwrap()
                                .push(req.into_inner().choice);
                            match fake.confirm_result.lock().unwrap().clone() {
                                Some(status) => Err(status),
                                None => Ok(Response::new(ConfirmBindResponse {})),
                            }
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
            "/nodespace.sync.v1.CloudSyncService/WatchConflicts" => {
                struct Svc(Arc<Fake>);
                impl tonic::server::ServerStreamingService<WatchConflictsRequest> for Svc {
                    type Response = ConflictNotification;
                    type ResponseStream =
                        Pin<Box<dyn Stream<Item = Result<ConflictNotification, Status>> + Send>>;
                    type Future = BoxFuture<Response<Self::ResponseStream>, Status>;
                    fn call(&mut self, _: Request<WatchConflictsRequest>) -> Self::Future {
                        let fake = self.0.clone();
                        Box::pin(async move {
                            fake.conflict_watch_calls.fetch_add(1, Ordering::SeqCst);
                            let (events, stays_open) = fake
                                .conflict_watches
                                .lock()
                                .unwrap()
                                .pop_front()
                                .unwrap_or((vec![], true));
                            let events = tokio_stream::iter(events.into_iter().map(Ok));
                            let stream: Self::ResponseStream = if stays_open {
                                Box::pin(events.chain(tokio_stream::pending()))
                            } else {
                                Box::pin(events)
                            };
                            Ok(Response::new(stream))
                        })
                    }
                }
                Box::pin(async move {
                    Ok(
                        tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                            .server_streaming(Svc(fake), request)
                            .await,
                    )
                })
            }
            _ => Box::pin(async {
                Ok(http::Response::builder()
                    .status(200)
                    .header("grpc-status", "12")
                    .header("content-type", "application/grpc")
                    .body(tonic::codegen::empty_body())
                    .unwrap())
            }),
        }
    }
}

/// A channel to `fake`, served in this process over an in-memory pipe.
fn channel_to(fake: &Arc<Fake>) -> Channel {
    let (pipes, incoming) = mpsc::unbounded_channel();
    tokio::spawn(
        Server::builder()
            .add_service(FakeService(fake.clone()))
            .serve_with_incoming(UnboundedReceiverStream::new(incoming).map(Ok::<_, io::Error>)),
    );
    Endpoint::from_static("http://fake-daemon.invalid").connect_with_connector_lazy(service_fn(
        move |_| {
            let (client, server) = tokio::io::duplex(1 << 16);
            let _ = pipes.send(server);
            async move { Ok::<_, io::Error>(TokioIo::new(client)) }
        },
    ))
}

fn event(state: State, email: &str) -> SyncStatusEvent {
    SyncStatusEvent {
        state: state as i32,
        detail: String::new(),
        user_email: email.into(),
        first_sync: None,
        bind_choice: None,
        reason: 0,
        workspace: String::new(),
    }
}

fn open(events: Vec<SyncStatusEvent>) -> Script {
    Script::Stream(Watch {
        events: events.into_iter().map(Ok).collect(),
        stays_open: true,
    })
}

/// A mock app whose plugin is connected to `fake`.
fn app_connected_to(fake: &Arc<Fake>) -> tauri::AppHandle<MockRuntime> {
    let handle = app_not_connected();
    connect_to(&handle, fake);
    handle
}

/// A mock app whose plugin core has not connected yet (its daemon start attempt still runs).
fn app_not_connected() -> tauri::AppHandle<MockRuntime> {
    let app = mock_app();
    let handle = app.handle().clone();
    // The mock app must outlive the test body; leaking one per test is fine.
    std::mem::forget(app);
    handle
}

/// What core's daemon-ready hook does: hands the plugin its source of the channel to `fake`.
fn connect_to(handle: &tauri::AppHandle<MockRuntime>, fake: &Arc<Fake>) {
    let channel = channel_to(fake);
    crate::connect(handle, move || {
        let channel = channel.clone();
        Box::pin(async move { channel })
    });
}

/// Collects the payloads of `sync:status` events.
fn collect_status_events(
    app: &tauri::AppHandle<MockRuntime>,
) -> mpsc::UnboundedReceiver<serde_json::Value> {
    let (tx, rx) = mpsc::unbounded_channel();
    app.listen(STATUS_EVENT, move |event| {
        let _ = tx.send(serde_json::from_str(event.payload()).expect("a JSON payload"));
    });
    rx
}

async fn next_event(rx: &mut mpsc::UnboundedReceiver<serde_json::Value>) -> serde_json::Value {
    tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .expect("a sync:status event arrives")
        .expect("the listener is alive")
}

// ─── The status shape ────────────────────────────────────────────────────────────────────

#[test]
fn a_status_carries_the_state_number_its_name_and_the_signed_in_email() {
    let status = SyncStatus::from(event(State::AuthRequired, "a@example.com"));
    assert_eq!(status.state, State::AuthRequired as i32);
    assert_eq!(status.state_name, "AUTH_REQUIRED");
    assert_eq!(status.user_email, "a@example.com");
}

#[test]
fn a_status_carries_the_workspace_the_session_is_on() {
    let mut on = event(State::Connected, "a@example.com");
    on.workspace = "tenant_acme".into();
    assert_eq!(SyncStatus::from(on).workspace, "tenant_acme");
    let json = serde_json::to_value(SyncStatus::from(event(State::AuthRequired, ""))).unwrap();
    assert_eq!(json["workspace"], "");
}

#[test]
fn the_first_sync_prompt_reaches_the_frontend_with_its_state() {
    let mut awaiting = event(State::AwaitingFirstSyncConfirmation, "a@example.com");
    awaiting.first_sync = Some(crate::pb::FirstSyncPrompt {
        workspace_name: "Acme Inc".into(),
        node_count: 42,
        owner_details: Some(crate::pb::OwnerDetails {
            first_name: "Ada".into(),
            last_name: "Example".into(),
            email: "ada@example.com".into(),
        }),
    });
    let status = SyncStatus::from(awaiting);
    assert_eq!(status.state_name, "AWAITING_FIRST_SYNC_CONFIRMATION");
    let prompt = status.first_sync.expect("the prompt is forwarded");
    assert_eq!(
        (prompt.workspace_name.as_str(), prompt.node_count),
        ("Acme Inc", 42)
    );
    let owner = prompt
        .owner_details
        .expect("the owner details are forwarded");
    assert_eq!(
        (
            owner.first_name.as_str(),
            owner.last_name.as_str(),
            owner.email.as_str()
        ),
        ("Ada", "Example", "ada@example.com")
    );
    assert!(SyncStatus::from(event(State::Connected, ""))
        .first_sync
        .is_none());
}

#[test]
fn the_bind_choice_prompt_reaches_the_frontend_with_its_state() {
    let mut awaiting = event(State::AwaitingBindChoice, "");
    awaiting.bind_choice = Some(crate::pb::BindChoicePrompt {
        workspace_name: "Acme Inc".into(),
        owner_first_bind: true,
        current_database_name: "Mine".into(),
    });
    let status = SyncStatus::from(awaiting);
    assert_eq!(status.state_name, "AWAITING_BIND_CHOICE");
    let prompt = status.bind_choice.expect("the prompt is forwarded");
    assert_eq!(
        (
            prompt.workspace_name.as_str(),
            prompt.owner_first_bind,
            prompt.current_database_name.as_str()
        ),
        ("Acme Inc", true, "Mine")
    );
    assert!(SyncStatus::from(event(State::Connected, ""))
        .bind_choice
        .is_none());
}

#[test]
fn a_state_number_this_plugin_does_not_know_is_named_unknown() {
    let status = SyncStatus::from(SyncStatusEvent {
        state: 999,
        ..Default::default()
    });
    assert_eq!((status.state, status.state_name.as_str()), (999, "UNKNOWN"));
}

#[test]
fn every_status_reason_reaches_the_frontend_by_its_proto_name() {
    use crate::pb::sync_status_event::Reason;
    let mut seen = 0;
    for number in 0..64 {
        let Ok(reason) = Reason::try_from(number) else {
            continue;
        };
        let status = SyncStatus::from(SyncStatusEvent {
            reason: number,
            ..Default::default()
        });
        assert_eq!(status.reason, number);
        assert_eq!(status.reason_name, reason.as_str_name());
        seen += 1;
    }
    assert!(
        seen >= 8,
        "the proto defines the reasons the frontend knows"
    );
    let removed = SyncStatus::from(SyncStatusEvent {
        state: State::Evicted as i32,
        detail: "any wording at all".into(),
        reason: Reason::Removed as i32,
        ..Default::default()
    });
    assert_eq!(removed.reason_name, "REMOVED");
}

#[test]
fn a_status_reason_this_plugin_does_not_know_is_named_unknown() {
    let status = SyncStatus::from(SyncStatusEvent {
        reason: 999,
        ..Default::default()
    });
    assert_eq!(
        (status.reason, status.reason_name.as_str()),
        (999, "UNKNOWN")
    );
}

#[test]
fn the_status_the_frontend_receives_has_a_reason_and_a_reason_name_field() {
    let json = serde_json::to_value(SyncStatus::from(SyncStatusEvent::default())).unwrap();
    assert_eq!(json["reason_name"], "REASON_UNSPECIFIED");
    assert_eq!(json["reason"], 0);
}

// ─── Commands before the daemon link exists ──────────────────────────────────────────────

#[tokio::test]
async fn every_command_fails_cleanly_before_the_daemon_is_connected() {
    let app = mock_app();
    let handle = app.handle().clone();
    let not_connected = "the Sync daemon is not connected yet";
    assert_eq!(
        commands::current_status(handle.clone()).await,
        Err(not_connected.into())
    );
    assert_eq!(
        commands::sign_in(handle.clone()).await,
        Err(not_connected.into())
    );
    assert_eq!(
        commands::cancel_sign_in(handle.clone()).await,
        Err(not_connected.into())
    );
    assert_eq!(
        commands::sign_out(handle.clone()).await,
        Err(not_connected.into())
    );
    assert_eq!(
        commands::sign_out_and_unbind(handle.clone()).await,
        Err(not_connected.into())
    );
    assert_eq!(
        commands::confirm_first_sync(handle.clone(), None).await,
        Err(not_connected.into())
    );
    assert_eq!(
        commands::confirm_bind(handle.clone(), "start_fresh".into()).await,
        Err(not_connected.into())
    );
    // And a rebuild notice before connect is harmless.
    crate::channel_rebuilt(&handle);
}

// ─── Subscriptions asked before core connects the plugin ──────────────────────────────────
//
// Core connects the plugin to the daemon only after its daemon start attempt; on a first launch
// the webview mounts the Sync UI, which subscribes, seconds before that.

#[tokio::test]
async fn a_status_subscription_asked_before_the_daemon_is_connected_starts_at_connect() {
    let fake = Arc::new(Fake::default());
    fake.script(open(vec![event(State::AuthRequired, "")]));
    let app = app_not_connected();
    let mut events = collect_status_events(&app);

    assert_eq!(commands::subscribe_status(app.clone()).await, Ok(()));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(fake.watch_calls.load(Ordering::SeqCst), 0);
    assert!(
        events.try_recv().is_err(),
        "nothing is forwarded before connect"
    );

    connect_to(&app, &fake);

    // The forwarder's first event is the daemon's current state: the frontend needs no new call.
    assert_eq!(next_event(&mut events).await["state_name"], "AUTH_REQUIRED");
    // A later subscribe (a component mounted after connect) starts no second forwarder.
    commands::subscribe_status(app).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(fake.watch_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_conflict_subscription_asked_before_the_daemon_is_connected_starts_at_connect() {
    let fake = Arc::new(Fake::default());
    fake.conflict_watches
        .lock()
        .unwrap()
        .push_back((vec![conflict("n1", Cause::Occ)], true));
    let app = app_not_connected();
    let mut events = collect_conflicts(&app);

    assert_eq!(commands::subscribe_conflicts(app.clone()).await, Ok(()));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(fake.conflict_watch_calls.load(Ordering::SeqCst), 0);

    connect_to(&app, &fake);

    assert_eq!(next_event(&mut events).await["node_id"], "n1");
    assert_eq!(fake.conflict_watch_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn connecting_starts_only_the_forwarders_the_frontend_asked_for() {
    let fake = Arc::new(Fake::default());
    fake.script(open(vec![event(State::Connected, "")]));
    let app = app_not_connected();
    let mut events = collect_status_events(&app);
    commands::subscribe_status(app.clone()).await.unwrap();

    connect_to(&app, &fake);

    next_event(&mut events).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(fake.watch_calls.load(Ordering::SeqCst), 1);
    // No conflict subscription was asked for: no conflict stream is opened.
    assert_eq!(fake.conflict_watch_calls.load(Ordering::SeqCst), 0);

    // And with nothing asked for, connecting opens nothing at all.
    let quiet = Arc::new(Fake::default());
    connect_to(&app_not_connected(), &quiet);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(quiet.watch_calls.load(Ordering::SeqCst), 0);
    assert_eq!(quiet.conflict_watch_calls.load(Ordering::SeqCst), 0);
}

// ─── current_status ──────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn current_status_is_the_first_event_the_daemon_pushes() {
    let fake = Arc::new(Fake::default());
    fake.script(open(vec![
        event(State::Connected, "me@example.com"),
        event(State::Syncing, ""),
    ]));
    let app = app_connected_to(&fake);

    let status = commands::current_status(app)
        .await
        .unwrap()
        .expect("a status");

    assert_eq!(status.state_name, "CONNECTED");
    assert_eq!(status.user_email, "me@example.com");
}

#[tokio::test(start_paused = true)]
async fn current_status_is_none_when_the_daemon_stays_silent() {
    let fake = Arc::new(Fake::default()); // an open stream that never yields
    let app = app_connected_to(&fake);

    assert_eq!(commands::current_status(app).await, Ok(None));
}

#[tokio::test]
async fn current_status_is_none_when_the_daemon_ends_the_stream_without_an_event() {
    let fake = Arc::new(Fake::default());
    fake.script(Script::Stream(Watch {
        events: vec![],
        stays_open: false,
    }));
    let app = app_connected_to(&fake);

    assert_eq!(commands::current_status(app).await, Ok(None));
}

#[tokio::test]
async fn current_status_reports_a_daemon_error() {
    let fake = Arc::new(Fake::default());
    fake.script(Script::Refuse(Box::new(Status::unavailable(
        "daemon is starting",
    ))));
    let app = app_connected_to(&fake);

    let error = commands::current_status(app).await.unwrap_err();

    assert!(
        error.contains("WatchSyncStatus failed") && error.contains("daemon is starting"),
        "{error}"
    );
}

// ─── sign_out ────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn sign_out_calls_the_daemon_once() {
    let fake = Arc::new(Fake::default());
    let app = app_connected_to(&fake);

    commands::sign_out(app).await.unwrap();

    assert_eq!(fake.sign_out_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn sign_out_reports_a_daemon_error() {
    let fake = Arc::new(Fake::default());
    *fake.sign_out_result.lock().unwrap() = Some(Status::internal("keychain locked"));
    let app = app_connected_to(&fake);

    let error = commands::sign_out(app).await.unwrap_err();

    assert!(
        error.contains("SignOut failed") && error.contains("keychain locked"),
        "{error}"
    );
}

// ─── sign_in ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn sign_in_starts_one_attempt_and_sends_nothing_about_the_person() {
    let fake = Arc::new(Fake::default());
    let app = app_connected_to(&fake);

    let attempt = commands::sign_in(app).await.unwrap();

    assert_eq!(attempt, "attempt-1");
    // No host, provider, email or password travels with the request: it is the empty message.
    assert_eq!(
        *fake.initiate_requests.lock().unwrap(),
        vec![InitiateOAuthRequest::default()]
    );
}

#[tokio::test]
async fn sign_in_reports_a_daemon_error() {
    let fake = Arc::new(Fake::default());
    *fake.initiate_result.lock().unwrap() = Some(Status::failed_precondition("no sync host"));
    let app = app_connected_to(&fake);

    let error = commands::sign_in(app).await.unwrap_err();

    assert!(
        error.contains("InitiateOAuth failed") && error.contains("no sync host"),
        "{error}"
    );
}

// ─── cancel_sign_in ──────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn cancel_sign_in_asks_the_daemon_to_cancel_and_reports_whether_one_was_running() {
    let fake = Arc::new(Fake::default());
    let app = app_connected_to(&fake);

    // Nothing in progress: the call succeeds and says so.
    assert_eq!(commands::cancel_sign_in(app.clone()).await, Ok(false));
    fake.cancel_was_in_progress.store(true, Ordering::SeqCst);
    assert_eq!(commands::cancel_sign_in(app).await, Ok(true));
    assert_eq!(
        *fake.cancel_requests.lock().unwrap(),
        vec![CancelSignInRequest::default(); 2]
    );
}

#[tokio::test]
async fn cancel_sign_in_reports_a_daemon_error() {
    let fake = Arc::new(Fake::default());
    *fake.cancel_result.lock().unwrap() = Some(Status::internal("boom"));
    let app = app_connected_to(&fake);

    let error = commands::cancel_sign_in(app).await.unwrap_err();

    assert!(
        error.contains("CancelSignIn failed") && error.contains("boom"),
        "{error}"
    );
}

// ─── sign_out_and_unbind ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn sign_out_and_unbind_unbinds_first_then_signs_out() {
    let fake = Arc::new(Fake::default());
    let app = app_connected_to(&fake);

    commands::sign_out_and_unbind(app).await.unwrap();

    // The empty bind request is the unbind; it runs first because it needs the session.
    assert_eq!(
        *fake.bind_requests.lock().unwrap(),
        vec![BindTenantRequest::default()]
    );
    assert_eq!(*fake.order.lock().unwrap(), vec!["bind", "sign_out"]);
}

#[tokio::test]
async fn a_failed_unbind_signs_nothing_out_so_the_person_can_retry() {
    let fake = Arc::new(Fake::default());
    *fake.bind_result.lock().unwrap() = Some(Status::internal("registry locked"));
    let app = app_connected_to(&fake);

    let error = commands::sign_out_and_unbind(app).await.unwrap_err();

    assert!(
        error.contains("BindTenant (unbind) failed") && error.contains("registry locked"),
        "{error}"
    );
    assert_eq!(fake.sign_out_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn sign_out_and_unbind_reports_a_failed_sign_out_after_the_unbind() {
    let fake = Arc::new(Fake::default());
    *fake.sign_out_result.lock().unwrap() = Some(Status::internal("keychain locked"));
    let app = app_connected_to(&fake);

    let error = commands::sign_out_and_unbind(app).await.unwrap_err();

    assert!(error.contains("SignOut failed"), "{error}");
    assert_eq!(*fake.order.lock().unwrap(), vec!["bind", "sign_out"]);
}

// ─── The status subscription ─────────────────────────────────────────────────────────────

#[tokio::test]
async fn subscribing_forwards_each_daemon_event_as_a_sync_status_event() {
    let fake = Arc::new(Fake::default());
    fake.script(open(vec![
        event(State::AuthRequired, ""),
        event(State::Connected, "me@example.com"),
    ]));
    let app = app_connected_to(&fake);
    let mut events = collect_status_events(&app);

    commands::subscribe_status(app).await.unwrap();

    let first = next_event(&mut events).await;
    assert_eq!(first["state_name"], "AUTH_REQUIRED");
    let second = next_event(&mut events).await;
    assert_eq!(
        (second["state_name"].as_str(), second["user_email"].as_str()),
        (Some("CONNECTED"), Some("me@example.com"))
    );
}

#[tokio::test]
async fn subscribing_twice_runs_one_forwarder() {
    let fake = Arc::new(Fake::default());
    fake.script(open(vec![event(State::Connected, "")]));
    let app = app_connected_to(&fake);
    let mut events = collect_status_events(&app);

    commands::subscribe_status(app.clone()).await.unwrap();
    commands::subscribe_status(app.clone()).await.unwrap();
    next_event(&mut events).await;
    // A second forwarder would have opened a second stream by now.
    tokio::time::sleep(Duration::from_millis(200)).await;

    assert_eq!(fake.watch_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_rebuilt_channel_makes_the_forwarder_open_the_stream_again() {
    let fake = Arc::new(Fake::default());
    fake.script(open(vec![event(State::Connected, "")]));
    fake.script(open(vec![event(State::Syncing, "")]));
    let app = app_connected_to(&fake);
    let mut events = collect_status_events(&app);
    commands::subscribe_status(app.clone()).await.unwrap();
    assert_eq!(next_event(&mut events).await["state_name"], "CONNECTED");

    crate::channel_rebuilt(&app);

    // No DISCONNECTED flash on a rebuild: the next event is the new stream's.
    assert_eq!(next_event(&mut events).await["state_name"], "SYNCING");
    assert_eq!(fake.watch_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_stream_that_ends_shows_disconnected_and_is_opened_again() {
    let fake = Arc::new(Fake::default());
    fake.script(Script::Stream(Watch {
        events: vec![Ok(event(State::Connected, ""))],
        stays_open: false,
    }));
    fake.script(open(vec![event(State::Syncing, "")]));
    let app = app_connected_to(&fake);
    let mut events = collect_status_events(&app);

    let task = tokio::spawn(forward_status(
        app.clone(),
        Timing {
            subscribe: Duration::from_secs(5),
            backoff: Duration::from_millis(10),
        },
    ));

    assert_eq!(next_event(&mut events).await["state_name"], "CONNECTED");
    let gone = next_event(&mut events).await;
    assert_eq!(gone["state_name"], "DISCONNECTED");
    assert_eq!(gone["detail"], "status stream ended");
    assert_eq!(next_event(&mut events).await["state_name"], "SYNCING");
    task.abort();
}

#[tokio::test]
async fn a_failed_subscribe_shows_disconnected_and_is_retried() {
    let fake = Arc::new(Fake::default());
    fake.script(Script::Refuse(Box::new(Status::unavailable("starting"))));
    fake.script(open(vec![event(State::Connected, "")]));
    let app = app_connected_to(&fake);
    let mut events = collect_status_events(&app);

    let task = tokio::spawn(forward_status(
        app.clone(),
        Timing {
            subscribe: Duration::from_secs(5),
            backoff: Duration::from_millis(10),
        },
    ));

    let failed = next_event(&mut events).await;
    assert_eq!(failed["state_name"], "DISCONNECTED");
    assert!(failed["detail"].as_str().unwrap().contains("starting"));
    assert_eq!(next_event(&mut events).await["state_name"], "CONNECTED");
    task.abort();
}

#[tokio::test]
async fn an_outage_is_reported_once_not_on_every_retry() {
    let fake = Arc::new(Fake::default());
    for _ in 0..3 {
        fake.script(Script::Refuse(Box::new(Status::unavailable("down"))));
    }
    fake.script(open(vec![event(State::Connected, "")]));
    let app = app_connected_to(&fake);
    let mut events = collect_status_events(&app);

    let task = tokio::spawn(forward_status(
        app.clone(),
        Timing {
            subscribe: Duration::from_secs(5),
            backoff: Duration::from_millis(10),
        },
    ));

    assert_eq!(next_event(&mut events).await["state_name"], "DISCONNECTED");
    // The two further failed retries emit nothing: the next event is the recovery.
    assert_eq!(next_event(&mut events).await["state_name"], "CONNECTED");
    assert_eq!(fake.watch_calls.load(Ordering::SeqCst), 4);
    task.abort();
}

// ─── The first-sync confirmation ─────────────────────────────────────────────────────────

#[tokio::test]
async fn confirm_first_sync_calls_the_daemon_once() {
    let fake = Arc::new(Fake::default());
    let app = app_connected_to(&fake);

    commands::confirm_first_sync(app, None).await.unwrap();

    assert_eq!(fake.confirm_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn confirm_first_sync_carries_the_owner_details_to_the_daemon() {
    let fake = Arc::new(Fake::default());
    let app = app_connected_to(&fake);

    commands::confirm_first_sync(
        app,
        Some(commands::OwnerDetails {
            first_name: "Ada".into(),
            last_name: "Example".into(),
            email: "ada@example.com".into(),
        }),
    )
    .await
    .unwrap();

    let sent = fake.confirm_details.lock().unwrap().clone().unwrap();
    assert_eq!(
        (sent.first_name, sent.last_name, sent.email),
        ("Ada".into(), "Example".into(), "ada@example.com".into())
    );
}

#[tokio::test]
async fn confirm_first_sync_without_details_sends_none() {
    let fake = Arc::new(Fake::default());
    let app = app_connected_to(&fake);

    commands::confirm_first_sync(app, None).await.unwrap();

    assert!(fake.confirm_details.lock().unwrap().is_none());
}

#[tokio::test]
async fn confirm_first_sync_reports_the_daemons_refusal() {
    let fake = Arc::new(Fake::default());
    *fake.confirm_result.lock().unwrap() = Some(Status::failed_precondition("nothing to confirm"));
    let app = app_connected_to(&fake);

    let error = commands::confirm_first_sync(app, None).await.unwrap_err();

    assert!(error.contains("ConfirmFirstSync failed"), "{error}");
    assert!(error.contains("nothing to confirm"), "{error}");
}

// ─── The bind choice ─────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn confirm_bind_sends_the_choice_the_person_made() {
    let fake = Arc::new(Fake::default());
    let app = app_connected_to(&fake);

    commands::confirm_bind(app.clone(), "start_fresh".into())
        .await
        .unwrap();
    commands::confirm_bind(app, "use_current".into())
        .await
        .unwrap();

    assert_eq!(
        *fake.bind_choices.lock().unwrap(),
        vec![BindChoice::StartFresh as i32, BindChoice::UseCurrent as i32]
    );
}

#[tokio::test]
async fn confirm_bind_refuses_an_unknown_choice_without_calling_the_daemon() {
    let fake = Arc::new(Fake::default());
    let app = app_connected_to(&fake);

    let error = commands::confirm_bind(app, "merge".into())
        .await
        .unwrap_err();

    assert!(error.contains("unknown bind choice"), "{error}");
    assert!(fake.bind_choices.lock().unwrap().is_empty());
}

#[tokio::test]
async fn confirm_bind_reports_the_daemons_refusal() {
    let fake = Arc::new(Fake::default());
    *fake.confirm_result.lock().unwrap() = Some(Status::failed_precondition("no sign-in waiting"));
    let app = app_connected_to(&fake);

    let error = commands::confirm_bind(app, "start_fresh".into())
        .await
        .unwrap_err();

    assert!(error.contains("ConfirmBind failed"), "{error}");
    assert!(error.contains("no sign-in waiting"), "{error}");
}

// ─── The conflict subscription ───────────────────────────────────────────────────────────

fn conflict(node: &str, cause: Cause) -> ConflictNotification {
    ConflictNotification {
        node_id: node.into(),
        cause: cause as i32,
        detected_at: "2026-10-08T09:00:00Z".into(),
    }
}

fn collect_conflicts(
    app: &tauri::AppHandle<MockRuntime>,
) -> mpsc::UnboundedReceiver<serde_json::Value> {
    let (tx, rx) = mpsc::unbounded_channel();
    app.listen(CONFLICT_EVENT, move |event| {
        let _ = tx.send(serde_json::from_str(event.payload()).expect("a JSON payload"));
    });
    rx
}

#[test]
fn a_conflict_carries_the_node_the_cause_name_and_the_time() {
    let occ = crate::Conflict::from(conflict("n1", Cause::Occ));
    assert_eq!(
        (
            occ.node_id.as_str(),
            occ.cause.as_str(),
            occ.detected_at.as_str()
        ),
        ("n1", "OCC", "2026-10-08T09:00:00Z")
    );
    assert_eq!(
        crate::Conflict::from(conflict("n", Cause::DeleteWins)).cause,
        "DELETE_WINS"
    );
    assert_eq!(
        crate::Conflict::from(conflict("n", Cause::Rls)).cause,
        "RLS"
    );
    assert_eq!(
        crate::Conflict::from(conflict("n", Cause::UnsyncedAtRemoval)).cause,
        "UNSYNCED_AT_REMOVAL"
    );
    assert_eq!(
        crate::Conflict::from(conflict("n", Cause::PushedEditLost)).cause,
        "PUSHED_EDIT_LOST"
    );
    let unknown = ConflictNotification {
        cause: 99,
        ..Default::default()
    };
    assert_eq!(crate::Conflict::from(unknown).cause, "UNSPECIFIED");
}

#[tokio::test]
async fn subscribing_to_conflicts_forwards_each_notification_as_a_sync_conflict_event() {
    let fake = Arc::new(Fake::default());
    fake.conflict_watches.lock().unwrap().push_back((
        vec![conflict("n1", Cause::Occ), conflict("n2", Cause::Rls)],
        true,
    ));
    let app = app_connected_to(&fake);
    let mut events = collect_conflicts(&app);

    commands::subscribe_conflicts(app.clone()).await.unwrap();
    commands::subscribe_conflicts(app).await.unwrap();

    let first = next_event(&mut events).await;
    assert_eq!(
        (first["node_id"].as_str(), first["cause"].as_str()),
        (Some("n1"), Some("OCC"))
    );
    let second = next_event(&mut events).await;
    assert_eq!(
        (second["node_id"].as_str(), second["cause"].as_str()),
        (Some("n2"), Some("RLS"))
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    // Twice subscribed, one forwarder.
    assert_eq!(fake.conflict_watch_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_conflict_stream_that_ends_is_opened_again() {
    let fake = Arc::new(Fake::default());
    {
        let mut scripts = fake.conflict_watches.lock().unwrap();
        scripts.push_back((vec![conflict("n1", Cause::Occ)], false));
        scripts.push_back((vec![conflict("n2", Cause::DeleteWins)], true));
    }
    let app = app_connected_to(&fake);
    let mut events = collect_conflicts(&app);

    let task = tokio::spawn(forward_conflicts(
        app.clone(),
        Timing {
            subscribe: Duration::from_secs(5),
            backoff: Duration::from_millis(10),
        },
    ));

    assert_eq!(next_event(&mut events).await["node_id"], "n1");
    let second = next_event(&mut events).await;
    assert_eq!(
        (second["node_id"].as_str(), second["cause"].as_str()),
        (Some("n2"), Some("DELETE_WINS"))
    );
    task.abort();
}

#[tokio::test]
async fn a_rebuilt_channel_makes_the_conflict_forwarder_open_the_stream_again() {
    let fake = Arc::new(Fake::default());
    {
        let mut scripts = fake.conflict_watches.lock().unwrap();
        scripts.push_back((vec![conflict("n1", Cause::Occ)], true));
        scripts.push_back((vec![conflict("n2", Cause::Occ)], true));
    }
    let app = app_connected_to(&fake);
    let mut events = collect_conflicts(&app);
    commands::subscribe_conflicts(app.clone()).await.unwrap();
    assert_eq!(next_event(&mut events).await["node_id"], "n1");

    crate::channel_rebuilt(&app);

    assert_eq!(next_event(&mut events).await["node_id"], "n2");
    assert_eq!(fake.conflict_watch_calls.load(Ordering::SeqCst), 2);
}

// ─── Permissions ─────────────────────────────────────────────────────────────────────────

/// A command in build.rs that the default permission set does not grant is unreachable from
/// the frontend; one the set grants that build.rs does not list is a typo Tauri would reject
/// only at build time. Both directions are checked.
#[test]
fn the_default_permission_set_grants_exactly_the_commands_build_rs_lists() {
    let build_rs = include_str!("../build.rs");
    let list = build_rs
        .split("const COMMANDS: &[&str] = &[")
        .nth(1)
        .and_then(|rest| rest.split("];").next())
        .expect("build.rs has a COMMANDS list");
    let mut commands: Vec<String> = list
        .split(',')
        .map(|c| c.trim().trim_matches('"').replace('_', "-"))
        .filter(|c| !c.is_empty())
        .map(|c| format!("allow-{c}"))
        .collect();
    commands.sort();

    let default: toml::Table = include_str!("../permissions/default.toml")
        .parse()
        .expect("default.toml is TOML");
    let mut granted: Vec<String> = default["default"]["permissions"]
        .as_array()
        .expect("a permissions array")
        .iter()
        .map(|p| p.as_str().expect("a string").to_string())
        .collect();
    granted.sort();

    assert_eq!(granted, commands);
}

/// A command listed in build.rs (so it has a permission) but missing from the plugin's
/// `generate_handler!` answers "command not found" at run time, which the frontend's silent
/// fallbacks hide. The two lists must name the same commands.
#[test]
fn the_invoke_handler_registers_exactly_the_commands_build_rs_lists() {
    let build_rs = include_str!("../build.rs");
    let list = build_rs
        .split("const COMMANDS: &[&str] = &[")
        .nth(1)
        .and_then(|rest| rest.split("];").next())
        .expect("build.rs has a COMMANDS list");
    let mut listed: Vec<String> = list
        .split(',')
        .map(|c| c.trim().trim_matches('"').to_string())
        .filter(|c| !c.is_empty())
        .collect();
    listed.sort();
    assert!(!listed.is_empty(), "the COMMANDS list parsed to nothing");

    let lib_rs = include_str!("lib.rs");
    let handler = lib_rs
        .split("tauri::generate_handler![")
        .nth(1)
        .and_then(|rest| rest.split(']').next())
        .expect("lib.rs has a generate_handler! list");
    let mut registered: Vec<String> = handler
        .split(',')
        .map(|c| c.trim().rsplit("::").next().unwrap_or("").to_string())
        .filter(|c| !c.is_empty())
        .collect();
    registered.sort();

    assert_eq!(registered, listed);
}

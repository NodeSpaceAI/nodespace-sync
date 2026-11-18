//! The collection admin commands against an in-process fake daemon (a hand-written tonic service over
//! `tokio::io::duplex`; no socket, no network, no real daemon). They hold that the commands pass
//! their arguments through unchanged and hand a refusal back as the daemon's message alone.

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

use crate::collections;
use crate::pb::{
    CollectionAdminState, GetCollectionAdminStateRequest, ListMembersRequest, ListMembersResponse,
    Member, MembershipAck, OpenCollectionToEveryoneRequest, RemoveMemberRequest, SetMemberRequest,
};

/// What the fake received, in order, as `rpc:arguments`.
#[derive(Default)]
struct Fake {
    seen: Mutex<Vec<String>>,
    /// The refusal every call answers with; unset means each answers with its sample reply.
    refuse: Mutex<Option<Status>>,
}

impl Fake {
    fn answer<T>(&self, rpc: &str, args: String, reply: T) -> Result<Response<T>, Box<Status>> {
        self.seen.lock().unwrap().push(format!("{rpc}:{args}"));
        match self.refuse.lock().unwrap().clone() {
            Some(status) => Err(Box::new(status)),
            None => Ok(Response::new(reply)),
        }
    }
    fn seen(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }
}

#[derive(Clone)]
struct FakeService(Arc<Fake>);

impl tonic::server::NamedService for FakeService {
    const NAME: &'static str = "nodespace.sync.v1.CloudSyncService";
}

macro_rules! unary {
    ($fake:expr, $request:expr, $req:ty, $resp:ty, |$r:ident| $body:expr) => {{
        struct Svc(Arc<Fake>);
        impl tonic::server::UnaryService<$req> for Svc {
            type Response = $resp;
            type Future = BoxFuture<Response<$resp>, Status>;
            fn call(&mut self, request: Request<$req>) -> Self::Future {
                let fake = self.0.clone();
                Box::pin(async move {
                    let $r = request.into_inner();
                    let (rpc, args, reply): (&str, String, $resp) = $body;
                    fake.answer(rpc, args, reply).map_err(|status| *status)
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
            "/nodespace.sync.v1.CloudSyncService/ListMembers" => {
                unary!(
                    fake,
                    request,
                    ListMembersRequest,
                    ListMembersResponse,
                    |r| (
                        "list_members",
                        r.collection_id,
                        ListMembersResponse {
                            members: vec![Member {
                                person_id: "p-1".into(),
                                permission: "readOnly".into(),
                            }],
                            stakeholder_gate_allows_caller: Some(false),
                        }
                    )
                )
            }
            "/nodespace.sync.v1.CloudSyncService/SetMember" => {
                unary!(fake, request, SetMemberRequest, MembershipAck, |r| (
                    "set_member",
                    format!("{}|{}|{}", r.collection_id, r.person_id, r.permission),
                    MembershipAck {
                        detail: "ok".into(),
                        ..Default::default()
                    }
                ))
            }
            "/nodespace.sync.v1.CloudSyncService/RemoveMember" => {
                unary!(fake, request, RemoveMemberRequest, MembershipAck, |r| (
                    "remove_member",
                    format!("{}|{}", r.collection_id, r.person_id),
                    MembershipAck {
                        detail: "ok".into(),
                        ..Default::default()
                    }
                ))
            }
            "/nodespace.sync.v1.CloudSyncService/OpenCollectionToEveryone" => {
                unary!(
                    fake,
                    request,
                    OpenCollectionToEveryoneRequest,
                    MembershipAck,
                    |r| (
                        "open_collection_to_everyone",
                        r.collection_id,
                        MembershipAck {
                            detail: "ok".into(),
                            ..Default::default()
                        }
                    )
                )
            }
            "/nodespace.sync.v1.CloudSyncService/GetCollectionAdminState" => {
                unary!(
                    fake,
                    request,
                    GetCollectionAdminStateRequest,
                    CollectionAdminState,
                    |r| {
                        // The collection id names the one flag that is set ("only-3"), so a
                        // swap of any two fields shows; any other id sets none.
                        let on = r
                            .collection_id
                            .strip_prefix("only-")
                            .and_then(|n| n.parse::<usize>().ok())
                            .unwrap_or(usize::MAX);
                        (
                            "collection_admin_state",
                            r.collection_id,
                            CollectionAdminState {
                                caller_is_admin: on == 0,
                                has_active_admin: on == 1,
                                is_restricted: on == 2,
                                is_private: on == 3,
                                caller_may_restrict: on == 4,
                                caller_is_backstop: on == 5,
                            },
                        )
                    }
                )
            }
            other => {
                let other = other.to_string();
                Box::pin(async move {
                    panic!("the collection tests call no other RPC, got {other}");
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

#[tokio::test]
async fn list_members_returns_the_roster_and_the_gate_answer() {
    let (fake, app) = connected();
    let roster = collections::list_members(app, "c-1".into()).await.unwrap();
    assert_eq!(roster.members.len(), 1);
    assert_eq!(roster.members[0].person_id, "p-1");
    assert_eq!(roster.members[0].permission, "readOnly");
    assert_eq!(roster.stakeholder_gate_allows_caller, Some(false));
    assert_eq!(fake.seen(), vec!["list_members:c-1"]);
}

#[tokio::test]
async fn set_and_remove_member_pass_their_arguments_through() {
    let (fake, app) = connected();
    collections::set_member(app.clone(), "c-1".into(), "p-2".into(), "modify".into())
        .await
        .unwrap();
    collections::remove_member(app, "c-1".into(), "p-2".into())
        .await
        .unwrap();
    assert_eq!(
        fake.seen(),
        vec!["set_member:c-1|p-2|modify", "remove_member:c-1|p-2"]
    );
}

#[tokio::test]
async fn open_collection_to_everyone_passes_the_collection_through() {
    let (fake, app) = connected();
    collections::open_collection_to_everyone(app, "c-9".into())
        .await
        .unwrap();
    assert_eq!(fake.seen(), vec!["open_collection_to_everyone:c-9"]);
}

#[tokio::test]
async fn collection_admin_state_maps_each_flag() {
    let (fake, app) = connected();
    for on in 0..6usize {
        let s = collections::collection_admin_state(app.clone(), format!("only-{on}"))
            .await
            .unwrap();
        let got = [
            s.caller_is_admin,
            s.has_active_admin,
            s.is_restricted,
            s.is_private,
            s.caller_may_restrict,
            s.caller_is_backstop,
        ];
        let want: Vec<bool> = (0..6).map(|i| i == on).collect();
        assert_eq!(got.to_vec(), want, "only flag {on} is set");
    }
    assert_eq!(fake.seen().len(), 6);
    assert_eq!(fake.seen()[3], "collection_admin_state:only-3");
}

#[tokio::test]
async fn a_refusal_comes_back_as_the_daemons_message_alone() {
    let (fake, app) = connected();
    *fake.refuse.lock().unwrap() = Some(Status::permission_denied(
        "not authorized to open collection c-1",
    ));
    let err = collections::open_collection_to_everyone(app.clone(), "c-1".into())
        .await
        .unwrap_err();
    assert_eq!(err.message, "not authorized to open collection c-1");

    *fake.refuse.lock().unwrap() = Some(Status::failed_precondition(
        "cannot remove the last admin of collection c-1",
    ));
    let err = collections::remove_member(app, "c-1".into(), "p-1".into())
        .await
        .unwrap_err();
    assert_eq!(
        err.message,
        "cannot remove the last admin of collection c-1"
    );
}

/// A refusal of the caller's standing (the daemon answers it PERMISSION_DENIED, whichever
/// SQLSTATE or `access_refused` hint the database sent) carries the stable marker, on every
/// collection command, so the UI does not have to match the database's wording.
#[tokio::test]
async fn a_refusal_of_standing_carries_the_access_refused_marker_on_every_command() {
    let (fake, app) = connected();
    *fake.refuse.lock().unwrap() = Some(Status::permission_denied("wording that may change"));
    let marked = |e: &collections::CollectionAdminError| {
        assert_eq!(e.marker, Some("access_refused"));
        assert_eq!(e.message, "wording that may change");
    };
    marked(
        &collections::list_members(app.clone(), "c".into())
            .await
            .unwrap_err(),
    );
    marked(
        &collections::set_member(app.clone(), "c".into(), "p".into(), "admin".into())
            .await
            .unwrap_err(),
    );
    marked(
        &collections::remove_member(app.clone(), "c".into(), "p".into())
            .await
            .unwrap_err(),
    );
    marked(
        &collections::open_collection_to_everyone(app.clone(), "c".into())
            .await
            .unwrap_err(),
    );
    marked(
        &collections::collection_admin_state(app, "c".into())
            .await
            .unwrap_err(),
    );
}

/// The other refusals (a trigger's last-admin refusal, bad input, a fault) are not refusals of
/// standing and carry no marker.
#[tokio::test]
async fn other_refusals_carry_no_marker() {
    let (fake, app) = connected();
    for status in [
        Status::failed_precondition("cannot remove the last admin of collection c-1"),
        Status::invalid_argument("invalid permission: boss"),
        Status::internal("boom"),
        Status::unauthenticated("not signed in"),
    ] {
        *fake.refuse.lock().unwrap() = Some(status);
        let err = collections::remove_member(app.clone(), "c".into(), "p".into())
            .await
            .unwrap_err();
        assert_eq!(err.marker, None, "{}", err.message);
    }
}

/// The status the daemon answers a refusal with, carrying the database's hint on its metadata.
fn refused_with_hint(status: Status, hint: &str) -> Status {
    let mut status = status;
    status
        .metadata_mut()
        .insert("x-nodespace-refusal-hint", hint.parse().unwrap());
    status
}

/// The hint the daemon puts on a refusal reaches the frontend next to the message, on every
/// collection command and whatever the gRPC code, so the dialog can tell the refusals apart
/// without matching the database's wording. A refusal of standing keeps its marker as well.
#[tokio::test]
async fn the_refusal_hint_reaches_the_frontend_on_every_command() {
    let (fake, app) = connected();
    for (status, marker, hint) in [
        (
            refused_with_hint(Status::failed_precondition("words"), "last_member"),
            None,
            "last_member",
        ),
        (
            refused_with_hint(Status::failed_precondition("words"), "holds_chat_nodes"),
            None,
            "holds_chat_nodes",
        ),
        (
            refused_with_hint(
                Status::permission_denied("words"),
                "private_collection_owner",
            ),
            Some("access_refused"),
            "private_collection_owner",
        ),
    ] {
        *fake.refuse.lock().unwrap() = Some(status);
        let seen = |e: collections::CollectionAdminError| {
            assert_eq!(e.hint.as_deref(), Some(hint));
            assert_eq!(e.marker, marker, "{hint}");
            assert_eq!(e.message, "words");
        };
        seen(
            collections::list_members(app.clone(), "c".into())
                .await
                .unwrap_err(),
        );
        seen(
            collections::set_member(app.clone(), "c".into(), "p".into(), "admin".into())
                .await
                .unwrap_err(),
        );
        seen(
            collections::remove_member(app.clone(), "c".into(), "p".into())
                .await
                .unwrap_err(),
        );
        seen(
            collections::open_collection_to_everyone(app.clone(), "c".into())
                .await
                .unwrap_err(),
        );
        seen(
            collections::collection_admin_state(app.clone(), "c".into())
                .await
                .unwrap_err(),
        );
    }
}

/// A status without a hint, or with a value that is not a stable hint token (a daemon is not
/// trusted to have filtered it), leaves the failure without one.
#[tokio::test]
async fn a_missing_or_malformed_hint_is_left_out() {
    let (fake, app) = connected();
    let too_long = "a".repeat(65);
    // A NUL byte cannot be tested here: tonic refuses it in a metadata value, so the
    // plugin can never be handed one.
    for hint in [
        "Perhaps you meant something",
        "Last_Member",
        "",
        "a b",
        "last-member",
        too_long.as_str(),
    ] {
        *fake.refuse.lock().unwrap() = Some(
            match hint.parse::<tonic::metadata::MetadataValue<tonic::metadata::Ascii>>() {
                Ok(value) => {
                    let mut status = Status::failed_precondition("words");
                    status
                        .metadata_mut()
                        .insert("x-nodespace-refusal-hint", value);
                    status
                }
                Err(_) => Status::failed_precondition("words"),
            },
        );
        let err = collections::remove_member(app.clone(), "c".into(), "p".into())
            .await
            .unwrap_err();
        assert_eq!(err.hint, None, "{hint:?}");
    }
    *fake.refuse.lock().unwrap() = Some(Status::failed_precondition("words"));
    let err = collections::remove_member(app, "c".into(), "p".into())
        .await
        .unwrap_err();
    assert_eq!(err.hint, None);
}

/// The token cap is exact: a hint of 64 bytes is read, one byte more is not, and a hyphen, a
/// space or an upper-case letter at the cap's length leaves it out.
#[test]
fn the_hint_cap_is_exact_and_the_charset_is_lowercase_letters_digits_and_underscore() {
    let at_cap = "a".repeat(64);
    let status = refused_with_hint(Status::failed_precondition("words"), &at_cap);
    assert_eq!(
        crate::people::refusal_hint(&status).as_deref(),
        Some(at_cap.as_str())
    );
    let mixed = format!("{}_0", "z".repeat(62));
    assert_eq!(mixed.len(), 64);
    let status = refused_with_hint(Status::failed_precondition("words"), &mixed);
    assert_eq!(
        crate::people::refusal_hint(&status).as_deref(),
        Some(mixed.as_str()),
        "digits and underscores count"
    );
    for bad in [
        "a".repeat(65),
        format!("{}-", "a".repeat(63)),
        format!("{} ", "a".repeat(63)),
        format!("{}A", "a".repeat(63)),
    ] {
        let status = refused_with_hint(Status::failed_precondition("words"), &bad);
        assert_eq!(crate::people::refusal_hint(&status), None, "{bad:?}");
    }
}

/// The hint is a key of its own on what the frontend receives, absent when there is none.
#[test]
fn the_failure_serializes_the_hint_only_when_there_is_one() {
    let hinted =
        collections::CollectionAdminError::plain("no").with_hint(Some("last_member".to_string()));
    assert_eq!(
        serde_json::to_value(&hinted).unwrap(),
        serde_json::json!({ "message": "no", "hint": "last_member" })
    );
    let both = collections::CollectionAdminError::standing("no")
        .with_hint(Some("private_collection_owner".to_string()));
    assert_eq!(
        serde_json::to_value(&both).unwrap(),
        serde_json::json!({ "message": "no", "marker": "access_refused", "hint": "private_collection_owner" })
    );
    let none = collections::CollectionAdminError::plain("no").with_hint(None);
    assert_eq!(
        serde_json::to_value(&none).unwrap(),
        serde_json::json!({ "message": "no" })
    );
}

/// What the frontend receives: `{ message, marker }`, with no `marker` key when there is none.
#[test]
fn the_failure_serializes_as_message_and_marker() {
    let marked = collections::CollectionAdminError::standing("no");
    assert_eq!(
        serde_json::to_value(&marked).unwrap(),
        serde_json::json!({ "message": "no", "marker": "access_refused" })
    );
    let plain = collections::CollectionAdminError::plain("other");
    assert_eq!(
        serde_json::to_value(&plain).unwrap(),
        serde_json::json!({ "message": "other" })
    );
}

/// An app newer than its daemon calls an RPC the daemon does not have: the daemon answers
/// UNIMPLEMENTED at once and the command says to update instead of showing a bare code.
#[tokio::test]
async fn a_daemon_that_lacks_the_call_is_reported_as_needing_an_update() {
    let (fake, app) = connected();
    *fake.refuse.lock().unwrap() = Some(Status::unimplemented(""));
    let started = std::time::Instant::now();
    let err = collections::open_collection_to_everyone(app.clone(), "c-1".into())
        .await
        .unwrap_err();
    assert_eq!(err.message, collections::NOT_SUPPORTED);
    let err = collections::collection_admin_state(app.clone(), "c-1".into())
        .await
        .unwrap_err();
    assert_eq!(err.message, collections::NOT_SUPPORTED);
    let err = collections::list_members(app.clone(), "c-1".into())
        .await
        .unwrap_err();
    assert_eq!(err.message, collections::NOT_SUPPORTED);
    let err = collections::set_member(app.clone(), "c-1".into(), "p".into(), "admin".into())
        .await
        .unwrap_err();
    assert_eq!(err.message, collections::NOT_SUPPORTED);
    let err = collections::remove_member(app.clone(), "c-1".into(), "p".into())
        .await
        .unwrap_err();
    assert_eq!(err.message, collections::NOT_SUPPORTED);
    assert!(
        started.elapsed() < std::time::Duration::from_secs(5),
        "it must not hang"
    );

    // The daemon's own UNIMPLEMENTED (a workspace without the function) keeps its text.
    *fake.refuse.lock().unwrap() = Some(Status::unimplemented(
        "this workspace does not support collection admin yet",
    ));
    let err = collections::collection_admin_state(app, "c-1".into())
        .await
        .unwrap_err();
    assert_eq!(
        err.message,
        "this workspace does not support collection admin yet"
    );
}

#[tokio::test]
async fn every_collection_command_fails_cleanly_before_the_daemon_is_connected() {
    let app = mock_app();
    let handle = app.handle().clone();
    let none = collections::CollectionAdminError::plain("the Sync daemon is not connected yet");
    assert_eq!(
        collections::list_members(handle.clone(), "c".into()).await,
        Err(none.clone())
    );
    assert_eq!(
        collections::set_member(handle.clone(), "c".into(), "p".into(), "admin".into()).await,
        Err(none.clone())
    );
    assert_eq!(
        collections::remove_member(handle.clone(), "c".into(), "p".into()).await,
        Err(none.clone())
    );
    assert_eq!(
        collections::open_collection_to_everyone(handle.clone(), "c".into()).await,
        Err(none.clone())
    );
    assert_eq!(
        collections::collection_admin_state(handle, "c".into()).await,
        Err(none)
    );
}

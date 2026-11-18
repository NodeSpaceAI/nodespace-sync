//! The People commands against an in-process fake daemon (a hand-written tonic service over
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

use crate::pb::{
    AddPersonRequest, AddPersonResponse, GetCachedPeopleRequest, GetCachedPeopleResponse,
    IntentInfo, IntentRef, ListIntentsRequest, ListIntentsResponse, ListPeopleRequest,
    ListPeopleResponse, ListTenantMembersRequest, ListTenantMembersResponse, MembershipAck,
    PersonEntry, RemovePersonRequest, RemovePersonResponse, SetPersonRoleRequest, TenantMember,
};
use crate::people;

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
            "/nodespace.sync.v1.CloudSyncService/ListPeople" => {
                unary!(fake, request, ListPeopleRequest, ListPeopleResponse, |_r| (
                    "list_people",
                    String::new(),
                    ListPeopleResponse {
                        people: vec![PersonEntry {
                            email: "a@example.com".into(),
                            role: "tenant_admin".into(),
                            status: "active".into(),
                            claimed: true,
                            person_node_id: "p-a".into(),
                        }],
                    }
                ))
            }
            "/nodespace.sync.v1.CloudSyncService/ListTenantMembers" => {
                unary!(
                    fake,
                    request,
                    ListTenantMembersRequest,
                    ListTenantMembersResponse,
                    |_r| (
                        "list_tenant_members",
                        String::new(),
                        ListTenantMembersResponse {
                            members: vec![TenantMember {
                                person_id: "p-1".into(),
                                email: "a@example.com".into(),
                                role: "tenant_admin".into(),
                                status: "active".into(),
                            }],
                        }
                    )
                )
            }
            "/nodespace.sync.v1.CloudSyncService/AddPerson" => {
                unary!(fake, request, AddPersonRequest, AddPersonResponse, |r| (
                    "add_person",
                    format!("{}|{}", r.email, r.role),
                    AddPersonResponse {
                        outcome: state_outcome(&r.email, "added"),
                        email: r.email.to_lowercase(),
                        role: r.role,
                        person_node_id: "p-2".into(),
                        intent_id: format!("i-{}", r.email),
                        intent_state: state_of(&r.email),
                    }
                ))
            }
            "/nodespace.sync.v1.CloudSyncService/RemovePerson" => {
                unary!(
                    fake,
                    request,
                    RemovePersonRequest,
                    RemovePersonResponse,
                    |r| (
                        "remove_person",
                        r.email.clone(),
                        RemovePersonResponse {
                            outcome: state_outcome(&r.email, "removed"),
                            intent_id: format!("i-{}", r.email),
                            intent_state: state_of(&r.email),
                            email: r.email,
                            person_node_id: "p-2".into(),
                        }
                    )
                )
            }
            "/nodespace.sync.v1.CloudSyncService/SetPersonRole" => {
                unary!(fake, request, SetPersonRoleRequest, MembershipAck, |r| (
                    "set_person_role",
                    format!("{}|{}", r.person_id, r.role),
                    MembershipAck {
                        detail: "ok".into(),
                        intent_id: format!("i-{}", r.person_id),
                        intent_state: state_of(&r.person_id),
                    }
                ))
            }
            "/nodespace.sync.v1.CloudSyncService/ListIntents" => {
                unary!(
                    fake,
                    request,
                    ListIntentsRequest,
                    ListIntentsResponse,
                    |_r| (
                        "list_intents",
                        String::new(),
                        ListIntentsResponse {
                            intents: vec![intent("i-1", "pending")],
                        }
                    )
                )
            }
            "/nodespace.sync.v1.CloudSyncService/CancelIntent" => {
                unary!(fake, request, IntentRef, IntentInfo, |r| (
                    "cancel_intent",
                    r.intent_id.clone(),
                    intent(&r.intent_id, "cancelled")
                ))
            }
            "/nodespace.sync.v1.CloudSyncService/ConfirmIntent" => {
                unary!(fake, request, IntentRef, IntentInfo, |r| (
                    "confirm_intent",
                    r.intent_id.clone(),
                    intent(&r.intent_id, "pending")
                ))
            }
            "/nodespace.sync.v1.CloudSyncService/DiscardIntent" => {
                unary!(fake, request, IntentRef, IntentInfo, |r| (
                    "discard_intent",
                    r.intent_id.clone(),
                    intent(&r.intent_id, "cancelled")
                ))
            }
            "/nodespace.sync.v1.CloudSyncService/GetCachedPeople" => {
                unary!(
                    fake,
                    request,
                    GetCachedPeopleRequest,
                    GetCachedPeopleResponse,
                    |_r| (
                        "get_cached_people",
                        String::new(),
                        GetCachedPeopleResponse {
                            has_people: true,
                            people_read_at_ms: 1_700_000_000_000,
                            people: vec![PersonEntry {
                                email: "a@example.com".into(),
                                role: "member".into(),
                                status: "active".into(),
                                claimed: false,
                                person_node_id: "p-a".into(),
                            }],
                            has_roster: false,
                            ..Default::default()
                        }
                    )
                )
            }
            other => {
                let other = other.to_string();
                Box::pin(async move {
                    panic!("the People tests call no other RPC, got {other}");
                })
            }
        }
    }
}

fn intent(id: &str, state: &str) -> IntentInfo {
    IntentInfo {
        intent_id: id.into(),
        kind: "add_person".into(),
        target_address: "a@example.com".into(),
        role: "member".into(),
        state: state.into(),
        attempts: 2,
        retries: 1,
        last_error_kind: "transient".into(),
        created_at_ms: 5,
        next_attempt_at_ms: 9,
        ..Default::default()
    }
}

/// The intent state the fake daemon answers for a target named like `pending-...`,
/// `held-...` or `cancelled-...`; anything else was applied.
fn state_of(target: &str) -> String {
    let t = target.to_lowercase();
    for (prefix, state) in [
        ("pending", "pending"),
        ("held", "needs_confirmation"),
        ("cancelled", "cancelled"),
        ("sending", "sending"),
    ] {
        if t.starts_with(prefix) {
            return state.into();
        }
    }
    "applied".into()
}

fn state_outcome(target: &str, applied: &str) -> String {
    match state_of(target).as_str() {
        "applied" => applied.into(),
        "pending" | "sending" => "queued".into(),
        other => other.into(),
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
async fn list_people_carries_the_person_node_id_of_each_entry() {
    let (_fake, app) = connected();
    let people = people::list_people(app).await.unwrap();
    assert_eq!(
        people,
        vec![people::Person {
            email: "a@example.com".into(),
            role: "tenant_admin".into(),
            status: "active".into(),
            claimed: true,
            person_node_id: "p-a".into(),
        }]
    );
}

#[tokio::test]
async fn list_tenant_members_carries_the_person_ids() {
    let (_fake, app) = connected();
    let members = people::list_tenant_members(app).await.unwrap();
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].person_id, "p-1");
    assert_eq!(members[0].email, "a@example.com");
    assert_eq!(members[0].role, "tenant_admin");
}

#[tokio::test]
async fn add_person_passes_the_email_and_role_through_and_returns_the_outcome() {
    let (fake, app) = connected();
    let added = people::add_person(app, "New@Example.com".into(), "member".into())
        .await
        .unwrap();
    assert_eq!(added.outcome, "added");
    assert_eq!(added.email, "new@example.com");
    assert_eq!(added.person_node_id, "p-2");
    // The plugin does not normalise: the database is the authority.
    assert_eq!(fake.seen(), vec!["add_person:New@Example.com|member"]);
}

#[tokio::test]
async fn remove_person_passes_the_email_through() {
    let (fake, app) = connected();
    let removed = people::remove_person(app, "b@example.com".into())
        .await
        .unwrap();
    assert_eq!(removed.outcome, "removed");
    assert_eq!(fake.seen(), vec!["remove_person:b@example.com"]);
}

#[tokio::test]
async fn set_person_role_keys_the_call_by_person_id() {
    let (fake, app) = connected();
    people::set_person_role(app, "p-1".into(), "member".into())
        .await
        .unwrap();
    assert_eq!(fake.seen(), vec!["set_person_role:p-1|member"]);
}

#[tokio::test]
async fn a_refusal_comes_back_as_the_daemons_message_alone() {
    let (fake, app) = connected();
    *fake.refuse.lock().unwrap() = Some(Status::permission_denied(
        "only the workspace owner may add a tenant admin",
    ));
    let err = people::add_person(app.clone(), "x@example.com".into(), "tenant_admin".into())
        .await
        .unwrap_err();
    assert_eq!(err, "only the workspace owner may add a tenant admin");

    *fake.refuse.lock().unwrap() = Some(Status::already_exists(
        "This person is already in the workspace.",
    ));
    let err = people::add_person(app.clone(), "x@example.com".into(), "member".into())
        .await
        .unwrap_err();
    assert_eq!(err, "This person is already in the workspace.");

    *fake.refuse.lock().unwrap() = Some(Status::not_found("no tenant identity for that person"));
    let err = people::set_person_role(app, "p-9".into(), "member".into())
        .await
        .unwrap_err();
    assert_eq!(err, "no tenant identity for that person");
}

#[test]
fn a_refusal_without_a_message_names_its_code() {
    let text = people::refusal(&Status::permission_denied(""));
    assert!(text.contains("PermissionDenied"), "{text}");
}

#[tokio::test]
async fn every_people_command_fails_cleanly_before_the_daemon_is_connected() {
    let app = mock_app();
    let handle = app.handle().clone();
    let none = "the Sync daemon is not connected yet".to_string();
    assert_eq!(people::list_people(handle.clone()).await, Err(none.clone()));
    assert_eq!(
        people::list_tenant_members(handle.clone()).await,
        Err(none.clone())
    );
    assert_eq!(
        people::add_person(handle.clone(), "a@b.co".into(), "member".into()).await,
        Err(none.clone())
    );
    assert_eq!(
        people::remove_person(handle.clone(), "a@b.co".into()).await,
        Err(none.clone())
    );
    assert_eq!(
        people::set_person_role(handle.clone(), "p".into(), "member".into()).await,
        Err(none.clone())
    );
    assert_eq!(
        people::list_intents(handle.clone()).await,
        Err(none.clone())
    );
    assert_eq!(
        people::cancel_intent(handle.clone(), "i".into()).await,
        Err(none.clone())
    );
    assert_eq!(people::get_cached_people(handle).await, Err(none));
}

#[tokio::test]
async fn a_change_that_was_only_saved_comes_back_as_such_with_its_state_never_as_done() {
    let (_fake, app) = connected();
    for (target, state, outcome) in [
        ("pending@example.com", "pending", "queued"),
        ("sending@example.com", "sending", "queued"),
        (
            "held@example.com",
            "needs_confirmation",
            "needs_confirmation",
        ),
        ("cancelled@example.com", "cancelled", "cancelled"),
        ("ok@example.com", "applied", "added"),
    ] {
        let added = people::add_person(app.clone(), target.into(), "member".into())
            .await
            .unwrap();
        assert_eq!(added.intent_state, state, "add {target}");
        assert_eq!(added.outcome, outcome, "add {target}");
        assert_eq!(added.intent_id, format!("i-{target}"));
        let removed = people::remove_person(app.clone(), target.into())
            .await
            .unwrap();
        assert_eq!(removed.intent_state, state, "remove {target}");
        assert_eq!(removed.intent_id, format!("i-{target}"));
        let role = people::set_person_role(app.clone(), target.into(), "member".into())
            .await
            .unwrap();
        assert_eq!(role.intent_state, state, "role {target}");
        assert_eq!(role.intent_id, format!("i-{target}"));
    }
}

#[tokio::test]
async fn the_saved_change_commands_pass_the_id_through_and_return_the_daemons_description() {
    let (fake, app) = connected();
    let list = people::list_intents(app.clone()).await.unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].intent_id, "i-1");
    assert_eq!(list[0].state, "pending");
    assert_eq!(list[0].last_error_kind, "transient");
    assert_eq!((list[0].attempts, list[0].retries), (2, 1));
    assert_eq!(list[0].next_attempt_at_ms, 9);
    let c = people::cancel_intent(app.clone(), "i-7".into())
        .await
        .unwrap();
    assert_eq!(
        (c.intent_id.as_str(), c.state.as_str()),
        ("i-7", "cancelled")
    );
    let c = people::confirm_intent(app.clone(), "i-8".into())
        .await
        .unwrap();
    assert_eq!((c.intent_id.as_str(), c.state.as_str()), ("i-8", "pending"));
    people::discard_intent(app, "i-9".into()).await.unwrap();
    assert_eq!(
        fake.seen(),
        vec![
            "list_intents:",
            "cancel_intent:i-7",
            "confirm_intent:i-8",
            "discard_intent:i-9"
        ]
    );
}

#[tokio::test]
async fn the_cached_people_carry_their_read_time_and_a_list_never_read_is_none() {
    let (_fake, app) = connected();
    let cached = people::get_cached_people(app).await.unwrap();
    let list = cached.people.expect("people were read");
    assert_eq!(list.read_at_ms, 1_700_000_000_000);
    assert_eq!(list.rows[0].email, "a@example.com");
    assert!(!list.rows[0].claimed);
    assert!(cached.roster.is_none());
}

#[tokio::test]
async fn a_refused_saved_change_call_is_the_daemons_message() {
    let (fake, app) = connected();
    *fake.refuse.lock().unwrap() = Some(Status::failed_precondition(
        "It is being sent; you can undo it afterwards.",
    ));
    assert_eq!(
        people::cancel_intent(app.clone(), "i-1".into())
            .await
            .unwrap_err(),
        "It is being sent; you can undo it afterwards."
    );
    *fake.refuse.lock().unwrap() = Some(Status::unauthenticated(
        "Sign in to see the saved people list.",
    ));
    assert_eq!(
        people::get_cached_people(app).await.unwrap_err(),
        "Sign in to see the saved people list."
    );
}

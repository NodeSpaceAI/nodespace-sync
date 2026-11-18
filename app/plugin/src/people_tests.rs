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
    AddPersonRequest, AddPersonResponse, ListPeopleRequest, ListPeopleResponse,
    ListTenantMembersRequest, ListTenantMembersResponse, MembershipAck, PersonEntry,
    RemovePersonRequest, RemovePersonResponse, SetPersonRoleRequest, TenantMember,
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
                        intent_state: state_of(&r.email),
                        ..Default::default()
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
                            intent_state: state_of(&r.email),
                            email: r.email,
                            person_node_id: "p-2".into(),
                            ..Default::default()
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
                        intent_state: state_of(&r.person_id),
                        ..Default::default()
                    }
                ))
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
        people::set_person_role(handle, "p".into(), "member".into()).await,
        Err(none)
    );
}

#[tokio::test]
async fn a_change_that_was_only_saved_held_or_cancelled_is_an_error_not_a_success() {
    let (_fake, app) = connected();
    for (target, want) in [
        ("pending@example.com", "not been sent yet"),
        ("sending@example.com", "not been sent yet"),
        ("held@example.com", "needs your confirmation"),
        ("cancelled@example.com", "cancelled"),
    ] {
        let e = crate::people::add_person(app.clone(), target.into(), "member".into())
            .await
            .unwrap_err();
        assert!(e.contains(want), "add {target}: {e}");
        assert!(
            target != "pending@example.com" || e.contains("not in the workspace yet"),
            "{e}"
        );
        let e = crate::people::remove_person(app.clone(), target.into())
            .await
            .unwrap_err();
        assert!(e.contains(want), "remove {target}: {e}");
        assert!(
            target != "pending@example.com" || e.contains("still has access"),
            "{e}"
        );
        let e = crate::people::set_person_role(app.clone(), target.into(), "member".into())
            .await
            .unwrap_err();
        assert!(e.contains(want), "role {target}: {e}");
        assert!(
            target != "pending@example.com" || e.contains("role has not changed"),
            "{e}"
        );
    }
    // An applied change is a success, as before.
    assert!(
        crate::people::add_person(app.clone(), "ok@example.com".into(), "member".into())
            .await
            .is_ok()
    );
    assert!(
        crate::people::remove_person(app.clone(), "ok@example.com".into())
            .await
            .is_ok()
    );
    assert!(
        crate::people::set_person_role(app, "p-1".into(), "member".into())
            .await
            .is_ok()
    );
}

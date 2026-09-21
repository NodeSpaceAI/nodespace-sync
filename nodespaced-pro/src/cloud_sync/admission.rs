//! Email → Supabase-uid resolution for the tenant-admission "initiate" flow
//! (sync#479, cloud#157/PR#160).
//!
//! `initiate_admission` is deliberately keyed on the invitee's stable Supabase
//! auth uid, never on email (ADR-066: email on a `PersonNode` is a claim, not
//! an identity key — matching admission on the email string anywhere would
//! silently promote a claim into an authentication key). So before the daemon
//! can call it on behalf of "invite someone by the email address I know", it
//! must resolve that email to a uid. No tenant-schema RPC can do this:
//! `auth.users` isn't reachable through PostgREST (it's not an exposed
//! schema), and every existing SECURITY DEFINER RPC only ever reads the
//! tenant's own already-bound roster. This hits a dedicated cloud-worker
//! endpoint instead — the one surface that holds the Supabase Admin API
//! service-role secret.
//!
//! The daemon adds no authorization of its own here, same as every other
//! membership call: it forwards the caller's own session JWT, and the worker
//! independently re-verifies the caller is an ACTIVE member of the named
//! tenant before ever touching the Admin API.

use tonic::Status;

/// `POST {worker}/admission/resolve-invitee` — resolve `email` to its Supabase
/// auth uid, scoped to `schema`'s tenant (the worker re-checks the caller's own
/// active membership in `schema` before doing the lookup). Returns the uid on
/// a 200, or a gRPC status mapped from the worker's response:
/// - 401 -> Unauthenticated (bad/expired session)
/// - 403 -> PermissionDenied (caller isn't an active member of this tenant)
/// - 404 -> NotFound (no Supabase account with that email)
/// - 429 -> ResourceExhausted (rate-limited)
/// - anything else -> Unavailable (transient/misconfigured upstream)
pub(super) async fn resolve_invitee_uid(
    http: &reqwest::Client,
    worker_url: &str,
    jwt: &str,
    schema: &str,
    email: &str,
) -> Result<String, Status> {
    let url = format!(
        "{}/admission/resolve-invitee",
        worker_url.trim_end_matches('/')
    );
    let resp = http
        .post(&url)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Content-Type", "application/json")
        .json(&serde_json::json!({ "schema": schema, "email": email }))
        .send()
        .await
        .map_err(|e| Status::unavailable(format!("resolve-invitee: {e}")))?;
    let status = resp.status().as_u16();
    let body = resp.text().await.unwrap_or_default();

    if status == 200 {
        return serde_json::from_str::<serde_json::Value>(&body)
            .ok()
            .and_then(|v| v.get("uid").and_then(|u| u.as_str()).map(str::to_string))
            .ok_or_else(|| Status::internal("resolve-invitee: 200 response without a uid"));
    }

    // The worker's error shape mirrors GoTrue: {"error": "...", "error_description": "..."}.
    let err: serde_json::Value = serde_json::from_str(&body).unwrap_or_default();
    let msg = err
        .get("error_description")
        .and_then(|m| m.as_str())
        .map(str::to_string)
        .unwrap_or_else(|| format!("resolve-invitee: HTTP {status}"));
    Err(match status {
        401 => Status::unauthenticated(msg),
        403 => Status::permission_denied(msg),
        404 => Status::not_found(msg),
        429 => Status::resource_exhausted(msg),
        _ => Status::unavailable(msg),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Spawn a one-shot HTTP mock that captures the request and replies with
    /// the given status/body, mirroring the raw-TCP-listener pattern
    /// `grpc.rs`'s `set_tenant_role_forwards_person_and_role` test uses (no
    /// HTTP-mocking crate is a dependency here).
    async fn mock_once(
        status_line: &'static str,
        body: &'static str,
    ) -> (String, tokio::sync::oneshot::Receiver<String>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (req_tx, req_rx) = tokio::sync::oneshot::channel::<String>();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let resp = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = req_tx.send(String::from_utf8_lossy(&buf[..n]).into_owned());
            }
        });
        (format!("http://{addr}"), req_rx)
    }

    #[tokio::test]
    async fn success_extracts_the_uid_and_forwards_schema_email_and_jwt() {
        let (base, req_rx) = mock_once(
            "200 OK",
            r#"{"uid":"11111111-2222-3333-4444-555555555555"}"#,
        )
        .await;
        let http = reqwest::Client::new();

        let uid = resolve_invitee_uid(&http, &base, "jwt-abc", "tenant_demo", "new@example.com")
            .await
            .expect("resolves");
        assert_eq!(uid, "11111111-2222-3333-4444-555555555555");

        let req = tokio::time::timeout(std::time::Duration::from_secs(5), req_rx)
            .await
            .unwrap()
            .unwrap();
        assert!(req.starts_with("POST /admission/resolve-invitee"), "{req}");
        assert!(
            req.to_ascii_lowercase()
                .contains("authorization: bearer jwt-abc"),
            "forwards the caller JWT; got:\n{req}"
        );
        assert!(req.contains("\"schema\":\"tenant_demo\""), "{req}");
        assert!(req.contains("\"email\":\"new@example.com\""), "{req}");
    }

    #[tokio::test]
    async fn not_found_maps_to_grpc_not_found() {
        let (base, _rx) = mock_once(
            "404 Not Found",
            r#"{"error":"not_found","error_description":"no account with that email"}"#,
        )
        .await;
        let http = reqwest::Client::new();
        let err = resolve_invitee_uid(&http, &base, "jwt", "tenant_demo", "ghost@example.com")
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound);
    }

    #[tokio::test]
    async fn forbidden_maps_to_grpc_permission_denied() {
        let (base, _rx) = mock_once(
            "403 Forbidden",
            r#"{"error":"forbidden","error_description":"caller is not an active member of this tenant"}"#,
        )
        .await;
        let http = reqwest::Client::new();
        let err = resolve_invitee_uid(&http, &base, "jwt", "tenant_demo", "x@example.com")
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
    }

    #[tokio::test]
    async fn unauthenticated_maps_to_grpc_unauthenticated() {
        let (base, _rx) = mock_once(
            "401 Unauthorized",
            r#"{"error":"unauthorized","error_description":"missing bearer session token"}"#,
        )
        .await;
        let http = reqwest::Client::new();
        let err = resolve_invitee_uid(&http, &base, "jwt", "tenant_demo", "x@example.com")
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
    }

    #[tokio::test]
    async fn rate_limited_maps_to_grpc_resource_exhausted() {
        let (base, _rx) = mock_once("429 Too Many Requests", r#"{"error":"rate_limited"}"#).await;
        let http = reqwest::Client::new();
        let err = resolve_invitee_uid(&http, &base, "jwt", "tenant_demo", "x@example.com")
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    }

    #[tokio::test]
    async fn malformed_200_body_is_an_internal_error_not_a_panic() {
        let (base, _rx) = mock_once("200 OK", "not json").await;
        let http = reqwest::Client::new();
        let err = resolve_invitee_uid(&http, &base, "jwt", "tenant_demo", "x@example.com")
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Internal);
    }
}

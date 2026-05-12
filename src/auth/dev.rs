//! Dev-only direct SurrealDB signup/signin helper (Path A).
//!
//! Calls `db.signup(Record { … })` / `db.signin(Record { … })` against the
//! `user_access` record access defined in `assets/cloud-schema.surql`,
//! using a caller-supplied email/password/held_tags triple. Same auth
//! flow as production — only the brokering (`nodespace-cloud` Worker) is
//! bypassed.
//!
//! Compiled in only when the `dev-auth` feature is enabled, so a
//! release Pro binary cannot ship it by accident.
//!
//! ## Why this exists
//!
//! `#19` validation established that the only signin form SurrealDB
//! Cloud v3 accepts is `TYPE RECORD … SIGNIN { … }`. Pre-minted JWTs
//! (the original "dev-auth" idea) are silently rejected. The local
//! two-client demo (#29) therefore exercises the same SDK path as
//! the production Worker-brokered flow, just without the round-trip
//! through the Worker.
//!
//! ## Idempotency
//!
//! `signup_or_signin` tries `signup` first (which CREATEs the `person`
//! row with the supplied `held_tags`). If the row already exists
//! (unique-email index trip), it falls through to `signin` with the
//! supplied password. Either way the `Surreal<Any>` connection is
//! authenticated in-place and the returned `Token` is the session
//! token.
//!
//! Note: a re-run with different `held_tags` for an existing email
//! does **not** update the row's `held_tags` — `SIGNUP` is a CREATE,
//! not an UPSERT. If the demo needs to change a user's tags, delete
//! the `person` row as root first.

use std::fmt;

use anyhow::{anyhow, Context, Result};
use serde::Serialize;
use surrealdb::engine::any::Any;
use surrealdb::opt::auth::{Record, Token};
use surrealdb::types::SurrealValue;
use surrealdb::Surreal;
use tracing::{debug, info};

/// Parameters for a dev-mode direct signup/signin against `user_access`.
///
/// `held_tags` is applied only on first signup; subsequent re-runs that
/// fall through to signin ignore this field.
///
/// `Debug` is implemented manually to redact the password — accidental
/// `tracing::debug!(?config, …)` calls (or `format!("{config:?}")`) will
/// not leak the cleartext credential.
#[derive(Clone)]
pub struct DevAuthConfig {
    /// The `email` field stored on the `person` row.
    pub email: String,
    /// Cleartext password — `crypto::argon2::generate` runs server-side.
    pub password: String,
    /// Capability tags written into the `person` row. Each tag is
    /// suffix-qualified at access time: e.g. `col:demo:owner`,
    /// `col:demo:read`, `user:alice`.
    pub held_tags: Vec<String>,
    /// SurrealDB access definition name. Matches the
    /// `DEFINE ACCESS … TYPE RECORD` declared in `cloud-schema.surql`.
    /// Almost always `"user_access"`.
    pub access: String,
    /// Target namespace. Must already exist (created by `sync-bootstrap`).
    pub namespace: String,
    /// Target database. Must already exist (created by `sync-bootstrap`).
    pub database: String,
}

impl fmt::Debug for DevAuthConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DevAuthConfig")
            .field("email", &self.email)
            .field("password", &"[REDACTED]")
            .field("held_tags", &self.held_tags)
            .field("access", &self.access)
            .field("namespace", &self.namespace)
            .field("database", &self.database)
            .finish()
    }
}

#[derive(Serialize, SurrealValue)]
struct SignupParams {
    email: String,
    pass: String,
    held_tags: Vec<String>,
}

#[derive(Serialize, SurrealValue)]
struct SigninParams {
    email: String,
    pass: String,
}

/// Idempotently sign up or sign in `config`'s user against `user_access`,
/// authenticating `db` in-place. Returns the SurrealDB-minted session token.
pub async fn signup_or_signin(db: &Surreal<Any>, config: &DevAuthConfig) -> Result<Token> {
    info!(
        email = %config.email,
        access = %config.access,
        namespace = %config.namespace,
        database = %config.database,
        held_tag_count = config.held_tags.len(),
        "dev-auth: signup_or_signin"
    );

    let signup_params = SignupParams {
        email: config.email.clone(),
        pass: config.password.clone(),
        held_tags: config.held_tags.clone(),
    };

    let signup_err = match db
        .signup(Record {
            namespace: config.namespace.clone(),
            database: config.database.clone(),
            access: config.access.clone(),
            params: signup_params,
        })
        .await
    {
        Ok(jwt) => {
            info!(email = %config.email, "dev-auth: new person created");
            return Ok(jwt);
        }
        Err(e) => {
            // Most common case: unique-email index conflict — the
            // person row already exists from a previous run, so
            // signin will succeed. But signup can fail for orthogonal
            // reasons too (namespace not bootstrapped, access mis-named,
            // network blip) — preserve the original error so the
            // signin-fallback diagnostic can surface it if signin
            // also fails.
            debug!(error = %e, "dev-auth: signup failed, attempting signin");
            e
        }
    };

    let signin_params = SigninParams {
        email: config.email.clone(),
        pass: config.password.clone(),
    };

    let jwt = db
        .signin(Record {
            namespace: config.namespace.clone(),
            database: config.database.clone(),
            access: config.access.clone(),
            params: signin_params,
        })
        .await
        .map_err(|signin_err| {
            anyhow!(
                "dev-auth signin fallback for {email} against access={access} \
                 also failed; signup error was: {signup_err}; signin error: {signin_err}",
                email = config.email,
                access = config.access,
            )
        })
        .with_context(|| {
            format!(
                "dev-auth signin fallback for {} against access={}",
                config.email, config.access
            )
        })?;

    info!(email = %config.email, "dev-auth: signed in to existing person");
    Ok(jwt)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The manual `Debug` impl must redact the password so a future
    /// `tracing::debug!(?config, …)` doesn't leak it.
    #[test]
    fn debug_redacts_password() {
        let c = DevAuthConfig {
            email: "alice@demo.local".into(),
            password: "super-secret-pass".into(),
            held_tags: vec!["col:demo:owner".into()],
            access: "user_access".into(),
            namespace: "nodespace_demo".into(),
            database: "main".into(),
        };
        let rendered = format!("{c:?}");
        assert!(
            !rendered.contains("super-secret-pass"),
            "password leaked into Debug output: {rendered}"
        );
        assert!(rendered.contains("[REDACTED]"));
        assert!(rendered.contains("alice@demo.local"));
    }
}

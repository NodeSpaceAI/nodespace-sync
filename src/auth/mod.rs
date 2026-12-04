//! Auth integration for the sync service (Supabase Auth / GoTrue, ADR-036).
//!
//! The user JWT that drives Postgres RLS is obtained either via the production
//! Worker-brokered OAuth PKCE flow (handled daemon-side) or the password grant
//! ([`supabase::sign_in_password`]); the refresh loop ([`refresh`]) keeps it
//! fresh. (The old SurrealDB `db.signin` dev path was removed with the SurrealDB
//! surface in T19.)

/// Supabase Auth (GoTrue) sign-in for the ADR-036 migration: the password grant
/// the slice and the orchestrator authenticate through.
pub mod supabase;

/// JWT-refresh loop (T9): keeps the shared access-token bus fresh past the
/// ~60-minute access-token lifetime so the pull/push identity never expires.
pub mod refresh;

/// Does this failure text say the cloud refused the request because the access token
/// expired (HTTP 401 with PostgREST's `PGRST303` or its "JWT expired" message; `PGRST301`
/// is a token that is invalid for another reason and does not count)? Matched on the rendered error chain: the request layers carry the status
/// and body in their messages, not in a typed error.
pub fn says_jwt_expired(text: &str) -> bool {
    text.contains("HTTP 401") && (text.contains("JWT expired") || text.contains("PGRST303"))
}

/// How often a sign-in that stays expired is summarised in the log instead of repeating
/// the refusal on every cycle.
pub const REFUSAL_SUMMARY_EVERY: std::time::Duration = std::time::Duration::from_secs(300);

/// Counts the refusals that repeat while a sign-in expiry is open, so the log carries one
/// summary per [`REFUSAL_SUMMARY_EVERY`] rather than one line per refusal.
#[derive(Debug)]
pub struct RefusalSummary {
    open: bool,
    count: u64,
    window_start: Option<std::time::Instant>,
}

/// One summary: how many refusals arrived in the window that just ended.
#[derive(Debug, PartialEq, Eq)]
pub struct RefusalSummaryLine {
    pub count: u64,
    pub window: std::time::Duration,
}

impl RefusalSummary {
    pub const fn new() -> Self {
        Self {
            open: false,
            count: 0,
            window_start: None,
        }
    }

    /// An expiry started: repeats are counted from now.
    pub fn begin(&mut self) {
        *self = Self::new();
        self.open = true;
    }

    /// The expiry ended: nothing is counted or hidden until the next one.
    pub fn end(&mut self) {
        *self = Self::new();
    }

    /// Whether a refusal at `now` is a repeat inside an open expiry (the caller then
    /// skips its own warning), and the summary line due, if any.
    pub fn record(&mut self, now: std::time::Instant) -> (bool, Option<RefusalSummaryLine>) {
        if !self.open {
            return (false, None);
        }
        self.count += 1;
        let start = *self.window_start.get_or_insert(now);
        let window = now.saturating_duration_since(start);
        if window < REFUSAL_SUMMARY_EVERY {
            return (true, None);
        }
        let line = RefusalSummaryLine {
            count: self.count,
            window,
        };
        self.count = 0;
        self.window_start = Some(now);
        (true, Some(line))
    }
}

impl Default for RefusalSummary {
    fn default() -> Self {
        Self::new()
    }
}

static SIGNED_OUT_REFUSALS: std::sync::Mutex<RefusalSummary> =
    std::sync::Mutex::new(RefusalSummary::new());

fn signed_out_refusals() -> std::sync::MutexGuard<'static, RefusalSummary> {
    SIGNED_OUT_REFUSALS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// A sign-in expiry started (the one start line is logged by the caller).
pub fn begin_signed_out_refusals() {
    signed_out_refusals().begin();
}

/// The sign-in expiry ended.
pub fn end_signed_out_refusals() {
    signed_out_refusals().end();
}

/// Whether `failure` is a repeat of the refusal an open sign-in expiry already logged. When
/// it is, the caller must not log it at warn or error; this logs a counted summary at
/// most once per [`REFUSAL_SUMMARY_EVERY`]. Any other failure, and any refusal while no
/// expiry is open, returns `false` and the caller logs as it did before.
pub fn is_repeat_of_open_expiry(failure: &str) -> bool {
    let (repeat, summary) = repeat_in(
        &mut signed_out_refusals(),
        failure,
        std::time::Instant::now(),
    );
    if let Some(line) = summary {
        tracing::info!(
            refusals = line.count,
            window_secs = line.window.as_secs(),
            "sign-in still expired: {} refusals in the last {} s",
            line.count,
            line.window.as_secs()
        );
    }
    repeat
}

/// The decision of [`is_repeat_of_open_expiry`] on a given state: only a failure that says
/// the token expired can be a repeat, and only while `summary` has an expiry open.
fn repeat_in(
    summary: &mut RefusalSummary,
    failure: &str,
    now: std::time::Instant,
) -> (bool, Option<RefusalSummaryLine>) {
    if !says_jwt_expired(failure) {
        return (false, None);
    }
    summary.record(now)
}

#[cfg(test)]
mod expired_tests {
    use super::says_jwt_expired;

    #[test]
    fn only_a_401_that_names_an_expired_token_counts() {
        let expired = r#"HTTP 401: {"code":"PGRST303","message":"JWT expired"}"#;
        assert!(says_jwt_expired(expired));
        assert!(says_jwt_expired(&format!(
            "the cloud refused (HTTP 401): {expired}"
        )));
        assert!(!says_jwt_expired(r#"HTTP 403: {"code":"42501"}"#));
        assert!(!says_jwt_expired("HTTP 401: invalid API key"));
        assert!(!says_jwt_expired(r#"HTTP 503: {"message":"JWT expired"}"#));
        // A token that is invalid for another reason, and a 401 that is not about a token.
        assert!(!says_jwt_expired(
            r#"HTTP 401: {"code":"PGRST301","message":"JWSError"}"#
        ));
        assert!(!says_jwt_expired("request 4010 failed: HTTP 503"));
    }
}

#[cfg(test)]
mod refusal_summary_tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn nothing_is_hidden_while_no_expiry_is_open() {
        let mut s = RefusalSummary::new();
        assert_eq!(s.record(Instant::now()), (false, None));
    }

    #[test]
    fn a_repeat_inside_an_open_expiry_is_hidden_and_summarised_once_per_window() {
        let t0 = Instant::now();
        let mut s = RefusalSummary::new();
        s.begin();
        assert_eq!(s.record(t0), (true, None));
        assert_eq!(s.record(t0 + Duration::from_secs(60)), (true, None));
        assert_eq!(s.record(t0 + Duration::from_secs(299)), (true, None));
        let (hidden, line) = s.record(t0 + Duration::from_secs(300));
        assert!(hidden);
        assert_eq!(
            line,
            Some(RefusalSummaryLine {
                count: 4,
                window: Duration::from_secs(300)
            })
        );
        // The next window starts over.
        assert_eq!(s.record(t0 + Duration::from_secs(301)), (true, None));
    }

    #[test]
    fn ending_the_expiry_shows_the_next_refusal_again() {
        let mut s = RefusalSummary::new();
        s.begin();
        assert!(s.record(Instant::now()).0);
        s.end();
        assert_eq!(s.record(Instant::now()), (false, None));
    }

    #[test]
    fn only_an_expiry_refusal_can_be_a_repeat() {
        let mut open = RefusalSummary::new();
        open.begin();
        let now = Instant::now();
        for repeat in [
            r#"HTTP 401: {"code":"PGRST303","message":"JWT expired"}"#,
            "the cloud refused (HTTP 401): JWT expired",
            r#"{"code":"PGRST303"} HTTP 401"#,
        ] {
            assert!(repeat_in(&mut open, repeat, now).0, "{repeat}");
        }
        for other in [
            "HTTP 500: internal error",
            "HTTP 401: invalid API key",
            r#"HTTP 401: {"code":"PGRST301","message":"JWSError"}"#,
            r#"HTTP 500: {"code":"55P03","message":"canceling statement due to lock timeout"}"#,
            r#"HTTP 403: {"code":"42501"}"#,
            r#"HTTP 503: {"message":"JWT expired"}"#,
        ] {
            assert!(
                !repeat_in(&mut open, other, now).0,
                "an open expiry must not hide: {other}"
            );
        }
        // Hidden ones are not counted either: only the three repeats were.
        let (_, line) = repeat_in(
            &mut open,
            "HTTP 401 JWT expired",
            now + REFUSAL_SUMMARY_EVERY,
        );
        assert_eq!(line.map(|l| l.count), Some(4));
    }
}

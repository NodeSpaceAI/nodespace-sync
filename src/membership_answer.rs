//! Classify the answer to a membership RPC (`/rest/v1/rpc/<function>`).
//!
//! The gRPC mapping in the daemon folds every answer it does not name into `INTERNAL`,
//! so a 429, a 5xx, an expired token and a real fault are indistinguishable there. A
//! caller that must decide whether to retry, wait, or record a refusal needs the
//! difference, so this module reads the HTTP status first and only then the PostgREST
//! error body (`code`, `hint`).
//!
//! The function is pure: it takes the status, the body and the raw `Retry-After` header
//! value, and returns a [`MembershipAnswer`]. It does no I/O and has no side effects.
//!
//! Order of decision:
//! 1. 2xx is [`AnswerClass::Applied`].
//! 2. 408, 429 and 5xx are [`AnswerClass::Transient`] (a refusal never rides on these).
//! 3. A refusal hint that marks the caller's standing
//!    ([`crate::push::postgrest::is_standing_refusal_hint`]) is a standing refusal,
//!    whatever the SQLSTATE or the remaining HTTP status, because the function itself
//!    raised it.
//! 4. 401 is [`AnswerClass::AuthExpired`]: the token, not the request, was refused.
//! 5. The SQLSTATE: `42501` rule, `23514` precondition, `22023` invalid, `23505` already
//!    exists, `P0002` not found.
//! 6. Anything else is [`AnswerClass::Unclassified`].

use std::time::Duration;

use serde_json::Value;

use crate::push::postgrest::is_standing_refusal_hint;

/// The shortest wait a `Retry-After` is honoured at.
pub const RETRY_AFTER_MIN: Duration = Duration::from_secs(1);
/// The longest wait a `Retry-After` is honoured at (the clamp the token refresh and the
/// catch-up already use).
pub const RETRY_AFTER_MAX: Duration = Duration::from_secs(300);

/// The longest hint carried (matches the daemon's gRPC hint cap).
const HINT_MAX_LEN: usize = 64;

/// Why the cloud refused. A refusal is final for the request that drew it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// The caller's standing: not (or no longer) allowed to do this (`access_refused`
    /// and the other standing hints, whatever the SQLSTATE).
    Standing,
    /// A rule about the target or the request (`42501` without a standing hint, such as
    /// "the owner cannot be removed").
    Rule,
    /// A precondition failed (`23514`, such as the last-admin protection).
    Precondition,
    /// An invalid argument (`22023`).
    Invalid,
    /// The thing already exists (`23505`).
    AlreadyExists,
    /// No such row (`P0002`).
    NotFound,
}

/// What the answer means for the caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnswerClass {
    /// The cloud accepted the call.
    Applied,
    /// The cloud refused; the request must not be retried as it stands.
    Refused(Refusal),
    /// A transport failure, 408, 429 or 5xx: retry later, record no refusal.
    /// `retry_after` is the server's `Retry-After`, clamped, when it sent a usable one.
    Transient { retry_after: Option<Duration> },
    /// 401: the token expired or was rejected. Refresh and retry; not a refusal.
    AuthExpired,
    /// An answer this classifier does not recognise.
    Unclassified,
}

/// A classified answer with the parts a caller records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MembershipAnswer {
    pub class: AnswerClass,
    /// `None` for a transport failure (no response arrived).
    pub http_status: Option<u16>,
    /// The PostgREST error's SQLSTATE or PGRST code, when the body carried one.
    pub code: Option<String>,
    /// The error's hint when it is a stable token (lowercase ASCII, digits, underscore).
    pub hint: Option<String>,
    /// The error's message text.
    pub message: Option<String>,
}

/// Classify a transport failure (no HTTP response: offline, DNS, timeout, reset).
pub fn classify_transport_failure() -> MembershipAnswer {
    MembershipAnswer {
        class: AnswerClass::Transient { retry_after: None },
        http_status: None,
        code: None,
        hint: None,
        message: None,
    }
}

/// Classify an HTTP answer. `retry_after` is the raw `Retry-After` header value, if any.
pub fn classify_membership_answer(
    http_status: u16,
    body: &str,
    retry_after: Option<&str>,
) -> MembershipAnswer {
    let err: Value = serde_json::from_str(body).unwrap_or_default();
    let code = err
        .get("code")
        .and_then(Value::as_str)
        .filter(|c| !c.is_empty())
        .map(str::to_string);
    let hint = stable_hint(&err).map(str::to_string);
    let message = err
        .get("message")
        .and_then(Value::as_str)
        .map(str::to_string);

    let class = if (200..300).contains(&http_status) {
        AnswerClass::Applied
    } else if http_status == 408 || http_status == 429 || (500..600).contains(&http_status) {
        AnswerClass::Transient {
            retry_after: retry_after.and_then(parse_retry_after),
        }
    } else if hint.as_deref().is_some_and(is_standing_refusal_hint) {
        AnswerClass::Refused(Refusal::Standing)
    } else if http_status == 401 {
        AnswerClass::AuthExpired
    } else {
        match code.as_deref() {
            Some("42501") => AnswerClass::Refused(Refusal::Rule),
            Some("23514") => AnswerClass::Refused(Refusal::Precondition),
            Some("22023") => AnswerClass::Refused(Refusal::Invalid),
            Some("23505") => AnswerClass::Refused(Refusal::AlreadyExists),
            Some("P0002") => AnswerClass::Refused(Refusal::NotFound),
            _ => AnswerClass::Unclassified,
        }
    };

    MembershipAnswer {
        class,
        http_status: Some(http_status),
        code,
        hint,
        message,
    }
}

/// A `Retry-After` in delta-seconds, clamped to [`RETRY_AFTER_MIN`]..=[`RETRY_AFTER_MAX`].
/// The HTTP-date form is not honoured (returns `None`, so the caller's own backoff applies).
fn parse_retry_after(value: &str) -> Option<Duration> {
    let secs: u64 = value.trim().parse().ok()?;
    Some(Duration::from_secs(secs).clamp(RETRY_AFTER_MIN, RETRY_AFTER_MAX))
}

fn stable_hint(err: &Value) -> Option<&str> {
    let hint = err.get("hint")?.as_str()?;
    let token = !hint.is_empty()
        && hint.len() <= HINT_MAX_LEN
        && hint
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    token.then_some(hint)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(code: &str, hint: Option<&str>) -> String {
        let mut v = serde_json::json!({"code": code, "message": "text"});
        if let Some(h) = hint {
            v["hint"] = h.into();
        }
        v.to_string()
    }

    fn class(status: u16, body: &str) -> AnswerClass {
        classify_membership_answer(status, body, None).class
    }

    #[test]
    fn a_2xx_is_applied_whatever_the_body() {
        for status in [200, 201, 204] {
            assert_eq!(class(status, ""), AnswerClass::Applied);
            assert_eq!(class(status, "null"), AnswerClass::Applied);
        }
        // A 2xx with an error-shaped body is still applied: the status decides first.
        assert_eq!(class(200, &body("42501", None)), AnswerClass::Applied);
    }

    #[test]
    fn each_sqlstate_maps_to_its_refusal() {
        for (code, want) in [
            ("42501", Refusal::Rule),
            ("23514", Refusal::Precondition),
            ("22023", Refusal::Invalid),
            ("23505", Refusal::AlreadyExists),
            ("P0002", Refusal::NotFound),
        ] {
            assert_eq!(
                class(400, &body(code, None)),
                AnswerClass::Refused(want),
                "{code}"
            );
        }
    }

    #[test]
    fn a_standing_hint_is_a_standing_refusal_whatever_the_sqlstate_or_4xx_status() {
        for (status, code) in [(403, "42501"), (400, "P0001"), (400, "23514"), (409, "")] {
            for hint in ["access_refused", "private_collection_owner"] {
                assert_eq!(
                    class(status, &body(code, Some(hint))),
                    AnswerClass::Refused(Refusal::Standing),
                    "{status} {code} {hint}"
                );
            }
        }
    }

    #[test]
    fn a_42501_with_a_non_standing_hint_is_a_rule_not_a_standing_refusal() {
        assert_eq!(
            class(403, &body("42501", Some("owner_rule"))),
            AnswerClass::Refused(Refusal::Rule)
        );
    }

    #[test]
    fn a_429_is_transient_and_carries_the_clamped_retry_after() {
        let ans = |h: Option<&str>| classify_membership_answer(429, "", h).class;
        assert_eq!(ans(None), AnswerClass::Transient { retry_after: None });
        assert_eq!(
            ans(Some("30")),
            AnswerClass::Transient {
                retry_after: Some(Duration::from_secs(30))
            }
        );
        assert_eq!(
            ans(Some(" 7 ")),
            AnswerClass::Transient {
                retry_after: Some(Duration::from_secs(7))
            }
        );
        // Clamped to 1 second .. 5 minutes.
        assert_eq!(
            ans(Some("0")),
            AnswerClass::Transient {
                retry_after: Some(RETRY_AFTER_MIN)
            }
        );
        assert_eq!(
            ans(Some("99999")),
            AnswerClass::Transient {
                retry_after: Some(RETRY_AFTER_MAX)
            }
        );
        // The HTTP-date form and junk are not honoured.
        for junk in ["Wed, 21 Oct 2026 07:28:00 GMT", "soon", "-5", ""] {
            assert_eq!(
                ans(Some(junk)),
                AnswerClass::Transient { retry_after: None },
                "{junk:?}"
            );
        }
    }

    #[test]
    fn a_5xx_and_a_408_are_transient_even_with_a_refusal_shaped_body() {
        for status in [408, 500, 502, 503, 504, 599] {
            assert_eq!(
                class(status, &body("42501", Some("access_refused"))),
                AnswerClass::Transient { retry_after: None },
                "{status}"
            );
        }
        // Retry-After on a 503 is honoured too.
        assert_eq!(
            classify_membership_answer(503, "", Some("12")).class,
            AnswerClass::Transient {
                retry_after: Some(Duration::from_secs(12))
            }
        );
    }

    #[test]
    fn a_401_is_an_expired_token_not_a_refusal() {
        let jwt = r#"{"code":"PGRST301","message":"JWT expired"}"#;
        assert_eq!(class(401, jwt), AnswerClass::AuthExpired);
        assert_eq!(class(401, ""), AnswerClass::AuthExpired);
        // Even when the body carries a refusal SQLSTATE (anon role), the token is the fault.
        assert_eq!(class(401, &body("42501", None)), AnswerClass::AuthExpired);
    }

    #[test]
    fn a_transport_failure_is_transient_with_no_status() {
        let ans = classify_transport_failure();
        assert_eq!(ans.class, AnswerClass::Transient { retry_after: None });
        assert_eq!(ans.http_status, None);
    }

    #[test]
    fn an_unknown_answer_is_unclassified() {
        assert_eq!(class(400, &body("XX000", None)), AnswerClass::Unclassified);
        assert_eq!(class(404, "not json"), AnswerClass::Unclassified);
        assert_eq!(
            class(400, &body("PGRST202", None)),
            AnswerClass::Unclassified
        );
        assert_eq!(class(302, ""), AnswerClass::Unclassified);
    }

    #[test]
    fn the_record_carries_status_code_hint_and_message() {
        let ans = classify_membership_answer(
            400,
            r#"{"code":"23514","message":"last admin","hint":"last_admin"}"#,
            None,
        );
        assert_eq!(ans.http_status, Some(400));
        assert_eq!(ans.code.as_deref(), Some("23514"));
        assert_eq!(ans.hint.as_deref(), Some("last_admin"));
        assert_eq!(ans.message.as_deref(), Some("last admin"));
    }

    #[test]
    fn only_a_stable_hint_token_is_kept() {
        let long = "a".repeat(65);
        let at_cap = "a".repeat(64);
        for (hint, kept) in [
            ("Free text sentence.", false),
            ("UPPER", false),
            ("", false),
            (long.as_str(), false),
            (at_cap.as_str(), true),
            ("ok_token_1", true),
        ] {
            let ans = classify_membership_answer(400, &body("22023", Some(hint)), None);
            assert_eq!(ans.hint.is_some(), kept, "{hint:?}");
        }
        // A hint that is not a string is not carried.
        let ans = classify_membership_answer(400, r#"{"code":"22023","hint":5}"#, None);
        assert_eq!(ans.hint, None);
    }
}

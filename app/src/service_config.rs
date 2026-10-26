//! The deployment configuration the daemon reads from its service environment, and its rules.
//!
//! The release daemon reads exactly `NODESPACED_SYNC_SUPABASE_URL`, `NODESPACED_SYNC_ANON_KEY`
//! and `NODESPACED_SYNC_HOST` from the environment its service manager gives it, and starts with
//! sync unavailable when one is missing. The installer package's launchd plist carries all three
//! (scripts/build-sync-pkg.sh, rules in scripts/pkg-lib.sh `ns_resolve_release_config`); the app
//! registers the same daemon on first launch, so it bakes the same three values at compile time
//! under the same rules. This file is shared with build.rs (`#[path]`), which fails a release
//! build on a bad value; `main.rs` builds the profile from the values build.rs validated.

/// The Worker host when none is configured: the same default as the installer's script.
pub const DEFAULT_SYNC_HOST: &str = "sync.nodespace.ai";

/// The three variables of the daemon's service environment, in the order the plist lists them.
pub const SUPABASE_URL_VAR: &str = "NODESPACED_SYNC_SUPABASE_URL";
pub const ANON_KEY_VAR: &str = "NODESPACED_SYNC_ANON_KEY";
pub const HOST_VAR: &str = "NODESPACED_SYNC_HOST";

/// The validated values. In a debug build the Supabase URL and key may be empty (a local build
/// with no deployment; the daemon then starts with sync unavailable).
#[derive(Debug, PartialEq, Eq)]
pub struct ServiceConfig {
    pub supabase_url: String,
    pub anon_key: String,
    pub host: String,
}

impl ServiceConfig {
    /// The service environment for `DaemonProfile::service_env`.
    pub fn into_env(self) -> Vec<(String, String)> {
        vec![
            (SUPABASE_URL_VAR.to_string(), self.supabase_url),
            (ANON_KEY_VAR.to_string(), self.anon_key),
            (HOST_VAR.to_string(), self.host),
        ]
    }
}

/// A bare host or host:port: no scheme, path, credentials or whitespace.
fn is_bare_host(host: &str) -> bool {
    let (name, port) = match host.split_once(':') {
        Some((n, p)) => (n, Some(p)),
        None => (host, None),
    };
    if let Some(p) = port {
        if p.is_empty()
            || !p.bytes().all(|b| b.is_ascii_digit())
            || p.parse::<u32>().map_or(true, |n| n > 65535)
        {
            return false;
        }
    }
    let ok_char = |b: u8| b.is_ascii_alphanumeric() || b == b'.' || b == b'-';
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.iter().all(|&b| ok_char(b))
        && bytes[0].is_ascii_alphanumeric()
        && bytes[bytes.len() - 1].is_ascii_alphanumeric()
}

/// Whether `host` starts with `scheme` (e.g. `"http://"`), without regard to case. The one
/// scheme test shared by `resolve` and `update_feed::origin_for_host` so the two cannot drift.
pub(crate) fn has_scheme(host: &str, scheme: &str) -> bool {
    host.get(..scheme.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(scheme))
}

/// `http://127.0.0.1[:port]` or `http://localhost[:port]`, the one http form a debug build
/// accepts (the daemon's rule, `worker_url_from_host` in nodespaced-sync).
fn is_loopback_http(host: &str) -> bool {
    let Some(rest) = host.strip_prefix("http://") else {
        return false;
    };
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    ["127.0.0.1", "localhost"]
        .iter()
        .any(|name| match rest.strip_prefix(name) {
            Some("") => true,
            Some(tail) => tail.starts_with(':') && is_bare_host(&format!("x{tail}")),
            None => false,
        })
}

fn nonempty(v: Option<&str>) -> Option<&str> {
    v.filter(|s| !s.is_empty())
}

/// Resolves and validates the three values. `release` is a release-profile build: the Supabase
/// URL and key are then required, and the host may not be http. A set-but-empty value counts as
/// unset (the installer's `${VAR:-default}`). Names every problem, not only the first.
pub fn resolve(
    supabase_url: Option<&str>,
    anon_key: Option<&str>,
    host: Option<&str>,
    release: bool,
) -> Result<ServiceConfig, Vec<String>> {
    let mut problems = Vec::new();

    let url = match nonempty(supabase_url) {
        None if release => {
            problems.push(format!("{SUPABASE_URL_VAR} is not set (the Supabase project URL, https://<ref>.supabase.co)"));
            ""
        }
        None => "",
        Some(u) => {
            if u.starts_with("http://") {
                problems.push(format!(
                    "{SUPABASE_URL_VAR} must use https:// (got an http:// URL)"
                ));
            } else if !u.strip_prefix("https://").is_some_and(is_bare_host) {
                problems.push(format!(
                    "{SUPABASE_URL_VAR} must be https://<host> with no path, query or credentials"
                ));
            }
            u
        }
    };

    let key = match nonempty(anon_key) {
        None if release => {
            problems.push(format!(
                "{ANON_KEY_VAR} is not set (the project's publishable anon key)"
            ));
            ""
        }
        None => "",
        Some(k) => {
            let ok = k
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
            if !ok {
                problems.push(format!(
                    "{ANON_KEY_VAR} has characters a publishable key never contains"
                ));
            }
            k
        }
    };

    let host = nonempty(host).unwrap_or(DEFAULT_SYNC_HOST);
    if has_scheme(host, "http://") {
        if release {
            problems.push(format!(
                "{HOST_VAR} must not be an http host (the Worker is https only)"
            ));
        } else if !is_loopback_http(host) {
            problems.push(format!(
                "{HOST_VAR}: http is allowed only for a loopback host"
            ));
        }
    } else if !is_bare_host(host) {
        problems.push(format!("{HOST_VAR} must be a bare host or host:port, not a URL (no scheme, path or credentials)"));
    }

    if problems.is_empty() {
        Ok(ServiceConfig {
            supabase_url: url.to_string(),
            anon_key: key.to_string(),
            host: host.to_string(),
        })
    } else {
        Err(problems)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const URL: &str = "https://abcd.supabase.co";
    const KEY: &str = "sb_publishable_AbC-1.2_3";

    fn release(
        url: Option<&str>,
        key: Option<&str>,
        host: Option<&str>,
    ) -> Result<ServiceConfig, Vec<String>> {
        resolve(url, key, host, true)
    }

    #[test]
    fn an_uppercase_http_scheme_is_treated_as_http_not_as_a_bare_host() {
        let err = release(Some(URL), Some(KEY), Some("HTTP://sync.example.org")).unwrap_err();
        assert!(
            err.iter().any(|p| p.contains("must not be an http host")),
            "{err:?}"
        );
        let err = resolve(Some(URL), Some(KEY), Some("Http://example.com"), false).unwrap_err();
        assert!(err.iter().any(|p| p.contains("loopback")), "{err:?}");
    }

    #[test]
    fn a_release_config_carries_all_three_variables_with_the_default_host() {
        let c = release(Some(URL), Some(KEY), None).unwrap();
        assert_eq!(
            c.into_env(),
            vec![
                ("NODESPACED_SYNC_SUPABASE_URL".to_string(), URL.to_string()),
                ("NODESPACED_SYNC_ANON_KEY".to_string(), KEY.to_string()),
                (
                    "NODESPACED_SYNC_HOST".to_string(),
                    "sync.nodespace.ai".to_string()
                ),
            ]
        );
    }

    #[test]
    fn an_explicit_host_and_an_empty_host_follow_the_installer() {
        assert_eq!(
            release(Some(URL), Some(KEY), Some("sync.example.org:8443"))
                .unwrap()
                .host,
            "sync.example.org:8443"
        );
        assert_eq!(
            release(Some(URL), Some(KEY), Some("")).unwrap().host,
            DEFAULT_SYNC_HOST
        );
    }

    #[test]
    fn a_release_build_requires_the_url_and_the_key() {
        assert_eq!(release(None, Some(KEY), None).unwrap_err().len(), 1);
        assert_eq!(release(Some(""), Some(KEY), None).unwrap_err().len(), 1);
        assert_eq!(release(Some(URL), None, None).unwrap_err().len(), 1);
        assert_eq!(release(None, None, None).unwrap_err().len(), 2);
    }

    #[test]
    fn a_debug_build_may_leave_the_url_and_key_empty_but_still_carries_the_host() {
        let c = resolve(None, None, None, false).unwrap();
        assert_eq!(
            (
                c.supabase_url.as_str(),
                c.anon_key.as_str(),
                c.host.as_str()
            ),
            ("", "", DEFAULT_SYNC_HOST)
        );
    }

    #[test]
    fn the_supabase_url_is_https_and_bare() {
        for bad in [
            "http://abcd.supabase.co",
            "abcd.supabase.co",
            "https://abcd.supabase.co/rest",
            "https://u@abcd.supabase.co",
            "https://abcd.supabase.co?x=1",
            "ftp://abcd",
        ] {
            assert!(release(Some(bad), Some(KEY), None).is_err(), "{bad}");
            assert!(
                resolve(Some(bad), Some(KEY), None, false).is_err(),
                "debug {bad}"
            );
        }
        assert!(release(Some("https://abcd.supabase.co:8443"), Some(KEY), None).is_ok());
    }

    #[test]
    fn the_key_has_only_publishable_key_characters() {
        for bad in ["a b", "a\"b", "a<b>", "a/b", "a=b"] {
            assert!(release(Some(URL), Some(bad), None).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_host_is_a_bare_host_never_a_url() {
        assert!(release(Some(URL), Some(KEY), Some("sync.nodespace.ai:65535")).is_ok());
        for bad in [
            "https://sync.nodespace.ai",
            "sync.nodespace.ai/x",
            "user@sync.nodespace.ai",
            "sync.nodespace.ai:",
            "sync nodespace.ai",
            "-bad.example",
            "sync.nodespace.ai:123456",
            "sync.nodespace.ai:65536",
            "host:port",
        ] {
            assert!(release(Some(URL), Some(KEY), Some(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_release_build_refuses_any_http_host_a_debug_build_only_loopback() {
        for h in [
            "http://sync.nodespace.ai",
            "http://127.0.0.1:8787",
            "http://localhost",
        ] {
            assert!(
                release(Some(URL), Some(KEY), Some(h)).is_err(),
                "release {h}"
            );
        }
        for h in [
            "http://127.0.0.1:8787",
            "http://localhost",
            "http://localhost:3000/",
        ] {
            assert!(resolve(None, None, Some(h), false).is_ok(), "debug {h}");
        }
        for h in [
            "http://sync.nodespace.ai",
            "http://127.0.0.1.evil.com",
            "http://localhostx",
            "http://127.0.0.1:",
            "http://127.0.0.1/x",
            "http://u@127.0.0.1",
        ] {
            assert!(resolve(None, None, Some(h), false).is_err(), "debug {h}");
        }
    }

    #[test]
    fn every_problem_is_named() {
        assert_eq!(
            release(Some("http://x"), Some("a b"), Some("https://h"))
                .unwrap_err()
                .len(),
            3
        );
    }
}

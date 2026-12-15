//! The Worker's answer: which version is current and, when the release carries them, where its
//! package is and what its SHA-256 is.
//!
//! `{ "version": "0.1.21", "url": "https://.../v0.1.21/NodeSpace-Sync.pkg", "sha256": "<64 hex>" }`.
//! `url` and `sha256` are optional: a Worker that has no checksum for the release answers the
//! version only, and the app then shows the banner with a download link instead of installing.
//! `full_installer: true` marks a release that must go through the installer (it changes files
//! outside the app bundle); the package's own contents are checked for that too
//! ([`crate::verify::outside_bundle_matches`]).

use serde::Deserialize;

use crate::version::Version;

#[derive(Debug, Deserialize)]
struct Answer {
    version: String,
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    sha256: Option<String>,
    #[serde(default)]
    full_installer: bool,
}

/// A release the app may download and install itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Offer {
    pub version: Version,
    pub url: String,
    /// Lower-case hex.
    pub sha256: String,
    pub full_installer: bool,
}

/// Why an answer offers nothing to install.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum NoOffer {
    #[error("the answer is not the Worker's JSON")]
    Malformed,
    #[error("the answered version is not a release version")]
    BadVersion,
    #[error("the answer names no download and checksum")]
    NoDownload,
    #[error("the download URL is not https")]
    NotHttps,
    #[error("the checksum is not a SHA-256")]
    BadChecksum,
}

/// Reads the Worker's answer. `allow_loopback_http` admits an `http://127.0.0.1` URL, which only
/// a test or a debug build against a local Worker serves.
pub fn parse(body: &[u8], allow_loopback_http: bool) -> Result<Offer, NoOffer> {
    let answer: Answer = serde_json::from_slice(body).map_err(|_| NoOffer::Malformed)?;
    let version = Version::parse(&answer.version).ok_or(NoOffer::BadVersion)?;
    let (Some(url), Some(sha256)) = (answer.url, answer.sha256) else {
        return Err(NoOffer::NoDownload);
    };
    let url = url.trim().to_string();
    if !url_allowed(&url, allow_loopback_http) {
        return Err(NoOffer::NotHttps);
    }
    let sha256 = sha256.trim().to_ascii_lowercase();
    if sha256.len() != 64 || !sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(NoOffer::BadChecksum);
    }
    Ok(Offer {
        version,
        url,
        sha256,
        full_installer: answer.full_installer,
    })
}

/// An https URL, or `http://127.0.0.1` when allowed.
pub fn url_allowed(url: &str, allow_loopback_http: bool) -> bool {
    let lower = url.to_ascii_lowercase();
    (lower.starts_with("https://") && lower.len() > "https://".len())
        || (allow_loopback_http && lower.starts_with("http://127.0.0.1:"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHA: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    fn body(v: serde_json::Value) -> Vec<u8> {
        serde_json::to_vec(&v).unwrap()
    }

    #[test]
    fn a_full_answer_is_an_offer() {
        let offer = parse(
            &body(serde_json::json!({"version": "v0.1.21", "url": "https://example.com/v0.1.21/NodeSpace-Sync.pkg", "sha256": SHA.to_uppercase()})),
            false,
        )
        .unwrap();
        assert_eq!(offer.version.to_string(), "0.1.21");
        assert_eq!(offer.sha256, SHA);
        assert!(!offer.full_installer);
    }

    #[test]
    fn a_version_only_answer_offers_no_install() {
        assert_eq!(
            parse(&body(serde_json::json!({"version": "0.1.21"})), false),
            Err(NoOffer::NoDownload)
        );
        assert_eq!(
            parse(
                &body(serde_json::json!({"version": "0.1.21", "url": "https://x/y"})),
                false
            ),
            Err(NoOffer::NoDownload)
        );
    }

    #[test]
    fn the_full_installer_flag_is_read() {
        let offer = parse(
            &body(serde_json::json!({"version": "0.1.21", "url": "https://x/y", "sha256": SHA, "full_installer": true})),
            false,
        )
        .unwrap();
        assert!(offer.full_installer);
    }

    #[test]
    fn refuses_what_it_cannot_trust() {
        let with = |url: &str, sha: &str| {
            parse(
                &body(serde_json::json!({"version": "0.1.21", "url": url, "sha256": sha})),
                false,
            )
        };
        assert_eq!(with("http://example.com/x", SHA), Err(NoOffer::NotHttps));
        assert_eq!(with("file:///tmp/x", SHA), Err(NoOffer::NotHttps));
        assert_eq!(with("https://", SHA), Err(NoOffer::NotHttps));
        assert_eq!(with("http://127.0.0.1:8787/x", SHA), Err(NoOffer::NotHttps));
        assert_eq!(with("https://x/y", "abc"), Err(NoOffer::BadChecksum));
        assert_eq!(
            with("https://x/y", &"g".repeat(64)),
            Err(NoOffer::BadChecksum)
        );
        assert_eq!(parse(b"not json", false), Err(NoOffer::Malformed));
        assert_eq!(
            parse(&body(serde_json::json!({"version": "latest"})), false),
            Err(NoOffer::BadVersion)
        );
    }

    #[test]
    fn loopback_http_only_when_allowed() {
        let b = body(
            serde_json::json!({"version": "0.1.21", "url": "http://127.0.0.1:8787/x", "sha256": SHA}),
        );
        assert!(parse(&b, true).is_ok());
        assert!(!url_allowed("http://127.0.0.1.evil.com/x", true));
    }
}

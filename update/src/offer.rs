//! The release to install, as core's update check hands it over: the version, the package's
//! download URL (pinned to the release tag) and its SHA-256, all from the Worker's answer.
//! Nothing else about it is trusted: the package itself decides whether it can be swapped in
//! or needs the installer ([`crate::verify`]).

use crate::version::Version;

/// A release the app may download and install itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Offer {
    pub version: Version,
    pub url: String,
    /// Lower-case hex.
    pub sha256: String,
}

/// Why an offer cannot be used.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum NoOffer {
    #[error("the offered version is not a release version")]
    BadVersion,
    #[error("the download URL is not https")]
    NotHttps,
    #[error("the checksum is not a SHA-256")]
    BadChecksum,
}

impl Offer {
    /// Check what core hands over. `allow_loopback_http` admits an `http://127.0.0.1` URL,
    /// which only a test or a debug build against a local Worker serves.
    pub fn new(
        version: &str,
        url: &str,
        sha256: &str,
        allow_loopback_http: bool,
    ) -> Result<Self, NoOffer> {
        let version = Version::parse(version).ok_or(NoOffer::BadVersion)?;
        let url = url.trim().to_string();
        if !url_allowed(&url, allow_loopback_http) {
            return Err(NoOffer::NotHttps);
        }
        let sha256 = sha256.trim().to_ascii_lowercase();
        if sha256.len() != 64 || !sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(NoOffer::BadChecksum);
        }
        Ok(Self {
            version,
            url,
            sha256,
        })
    }
}

/// An https URL, or `http://127.0.0.1` when allowed (a redirect is held to the same rule).
pub fn url_allowed(url: &str, allow_loopback_http: bool) -> bool {
    let lower = url.to_ascii_lowercase();
    (lower.starts_with("https://") && lower.len() > "https://".len())
        || (allow_loopback_http && lower.starts_with("http://127.0.0.1:"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHA: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    #[test]
    fn an_offer_from_core_is_checked_and_normalised() {
        let offer = Offer::new(
            "v0.1.21",
            " https://example.com/v0.1.21/NodeSpace-Sync.pkg ",
            &SHA.to_uppercase(),
            false,
        )
        .unwrap();
        assert_eq!(offer.version.to_string(), "0.1.21");
        assert_eq!(offer.url, "https://example.com/v0.1.21/NodeSpace-Sync.pkg");
        assert_eq!(offer.sha256, SHA);
    }

    #[test]
    fn refuses_what_it_cannot_trust() {
        let with = |url: &str, sha: &str| Offer::new("0.1.21", url, sha, false);
        assert_eq!(with("http://example.com/x", SHA), Err(NoOffer::NotHttps));
        assert_eq!(with("file:///tmp/x", SHA), Err(NoOffer::NotHttps));
        assert_eq!(with("https://", SHA), Err(NoOffer::NotHttps));
        assert_eq!(with("http://127.0.0.1:8787/x", SHA), Err(NoOffer::NotHttps));
        assert_eq!(with("https://x/y", "abc"), Err(NoOffer::BadChecksum));
        assert_eq!(
            with("https://x/y", &"g".repeat(64)),
            Err(NoOffer::BadChecksum)
        );
        assert_eq!(
            Offer::new("latest", "https://x/y", SHA, false),
            Err(NoOffer::BadVersion)
        );
    }

    #[test]
    fn loopback_http_only_when_allowed() {
        assert!(Offer::new("0.1.21", "http://127.0.0.1:8787/x", SHA, true).is_ok());
        assert!(!url_allowed("http://127.0.0.1.evil.com/x", true));
    }
}

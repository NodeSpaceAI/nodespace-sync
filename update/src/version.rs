//! Release versions: dotted numbers, with or without a leading `v`.

use std::cmp::Ordering;

/// A release version such as `0.1.20`: one to four dotted numbers. A pre-release or build
/// suffix is not a release and is refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version(Vec<u64>);

impl Version {
    pub fn parse(text: &str) -> Option<Self> {
        let text = text.trim();
        let text = text.strip_prefix('v').unwrap_or(text);
        let parts: Option<Vec<u64>> = text
            .split('.')
            .map(|p| {
                (!p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
                    .then(|| p.parse().ok())
                    .flatten()
            })
            .collect();
        let parts = parts?;
        (1..=4).contains(&parts.len()).then_some(Self(parts))
    }
}

impl std::fmt::Display for Version {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let parts: Vec<String> = self.0.iter().map(u64::to_string).collect();
        f.write_str(&parts.join("."))
    }
}

impl Ord for Version {
    /// Missing parts count as zero: `0.1` equals `0.1.0`.
    fn cmp(&self, other: &Self) -> Ordering {
        let n = self.0.len().max(other.0.len());
        for i in 0..n {
            let (a, b) = (
                self.0.get(i).copied().unwrap_or(0),
                other.0.get(i).copied().unwrap_or(0),
            );
            match a.cmp(&b) {
                Ordering::Equal => {}
                unequal => return unequal,
            }
        }
        Ordering::Equal
    }
}

impl PartialOrd for Version {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(s: &str) -> Version {
        Version::parse(s).unwrap()
    }

    #[test]
    fn parses_releases_with_or_without_a_v() {
        assert_eq!(v("0.1.20"), v("v0.1.20"));
        assert_eq!(v(" 0.1.20\n").to_string(), "0.1.20");
    }

    #[test]
    fn refuses_what_is_not_a_release() {
        for bad in [
            "",
            "v",
            "0.1.x",
            "0.1.20-rc1",
            "1..2",
            "0.1.2.3.4",
            "-1.0",
            "+1",
        ] {
            assert_eq!(Version::parse(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn compares_numerically() {
        assert!(v("0.1.20") > v("0.1.9"));
        assert!(v("0.2") > v("0.1.99"));
        assert_eq!(v("0.1").cmp(&v("0.1.0")), Ordering::Equal);
        assert!(v("1.0.0") > v("0.99.99"));
    }
}

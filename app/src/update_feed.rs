//! Where the update check looks, derived from the host the build signs in against, and how often
//! it asks again.
//!
//! The check and the banner are core's (`nodespace_app_lib::update_check`); this module supplies
//! the two Sync-specific parts: the [`UpdateSource`] (the Sync host's `GET /sync/latest-version`
//! and its download page) and a slow re-check loop, because core's check runs once at startup and
//! a Sync app is left running for days.
//!
//! The host is the build's `NODESPACED_SYNC_HOST` (exported from `SYNC_HOST`), the same value the
//! daemon is registered with, so a dev-host installer asks the dev Worker and a release installer
//! asks `sync.nodespace.ai`. There is no separate setting.

use std::future::Future;
use std::time::Duration;

use nodespace_app_lib::update_check::UpdateStatus;
use nodespace_app_lib::{LatestVersionSource, UpdateSource};

use crate::service_config::DEFAULT_SYNC_HOST;

/// The path of the Worker's latest-version endpoint.
const LATEST_VERSION_PATH: &str = "/sync/latest-version";

/// The time between checks before jitter. Hours: the answer changes only on a release.
pub const BASE_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);

/// The share of [`BASE_INTERVAL`] the wait may differ by, either way (0.2 is plus or minus 20%).
const JITTER: f64 = 0.2;

/// The origin (`scheme://host[:port]`, no trailing slash) the build's host names. An empty or
/// unset host is the production host. A bare host is https; the `http://127.0.0.1` form a debug
/// build accepts for the daemon keeps its scheme (matched without regard to case).
///
/// Any `http://` host is kept as given here: this function does not decide whether plain http
/// is allowed. That is decided where the host enters the build (`build.rs` and
/// `service_config::resolve` reject non-loopback http in a release build), so the two must
/// change together.
pub fn origin_for_host(host: Option<&str>) -> String {
    let host = host.map(str::trim).filter(|h| !h.is_empty());
    let host = host.unwrap_or(DEFAULT_SYNC_HOST);
    let host = host.trim_end_matches('/');
    let has_scheme = |scheme: &str| {
        host.get(..scheme.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(scheme))
    };
    if has_scheme("http://") || has_scheme("https://") {
        host.to_string()
    } else {
        format!("https://{host}")
    }
}

/// The latest-version URL and the download page URL for `host`.
pub fn urls_for_host(host: Option<&str>) -> (String, String) {
    let origin = origin_for_host(host);
    (
        format!("{origin}{LATEST_VERSION_PATH}"),
        format!("{origin}/"),
    )
}

/// The source for `host`. `UpdateSource` holds `&'static str`s, so the two strings are leaked;
/// the app builds its source once per process.
pub fn source_for_host(host: Option<&str>) -> UpdateSource {
    let (latest, download) = urls_for_host(host);
    UpdateSource {
        latest: LatestVersionSource::VersionEndpoint {
            url: Box::leak(latest.into_boxed_str()),
        },
        download_url: Some(Box::leak(download.into_boxed_str())),
    }
}

/// The wait before the next check: [`BASE_INTERVAL`] spread by `unit`, a value in `[0, 1]`
/// (anything else is clamped), over plus or minus [`JITTER`].
pub fn next_delay(unit: f64) -> Duration {
    let unit = if unit.is_finite() {
        unit.clamp(0.0, 1.0)
    } else {
        0.5
    };
    BASE_INTERVAL.mul_f64(1.0 - JITTER + 2.0 * JITTER * unit)
}

/// A jitter value in `[0, 1)` from the clock's sub-second part: no personal data, no dependency.
pub fn clock_jitter() -> f64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos());
    f64::from(nanos % 1_000_000) / 1_000_000.0
}

/// Checks again and again: waits (`wait` returns `false` to stop the loop), runs `check`, and
/// hands the status to `emit` when it reports an update. A check that finds nothing, or fails
/// (core's check turns every failure into "no update"), emits nothing and the loop waits for the
/// next round. The first check is core's startup one, so the loop waits first.
///
/// The banner, not this loop, remembers a dismissal: it hides a dismissed version and shows a
/// newer one, so `emit` is called on every round that finds an update.
pub async fn poll<C, CF, E, W, WF, J>(mut check: C, mut emit: E, mut wait: W, mut jitter: J)
where
    C: FnMut() -> CF,
    CF: Future<Output = UpdateStatus>,
    E: FnMut(&UpdateStatus),
    W: FnMut(Duration) -> WF,
    WF: Future<Output = bool>,
    J: FnMut() -> f64,
{
    while wait(next_delay(jitter())).await {
        let status = check().await;
        if status.update_available {
            emit(&status);
        }
    }
}

/// The plugin that runs [`poll`] against the app's own update source: after each wait it runs
/// core's check and broadcasts core's `update://available` event, which core's update store
/// already listens for. It never blocks setup and stops with the app.
pub fn poller_plugin<R: tauri::Runtime>() -> tauri::plugin::TauriPlugin<R> {
    tauri::plugin::Builder::new("sync-update-poll")
        .setup(|app, _api| {
            let app = app.clone();
            tauri::async_runtime::spawn(async move {
                poll(
                    || nodespace_app_lib::update_check::check_for_update_for_app(&app),
                    |status| {
                        nodespace_app_lib::window_routing::emit_routed(
                            &app,
                            nodespace_app_lib::update_check::UPDATE_AVAILABLE_EVENT,
                            status,
                            None,
                        );
                    },
                    // `tokio::time::sleep` runs on a monotonic clock that does not advance
                    // while the Mac sleeps, so a laptop closed overnight checks later than
                    // six hours of wall time. Harmless for an update check.
                    |delay| async move {
                        tokio::time::sleep(delay).await;
                        true
                    },
                    clock_jitter,
                )
                .await;
            });
            Ok(())
        })
        .build()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unset_or_blank_host_is_the_production_host() {
        for host in [None, Some(""), Some("   ")] {
            assert_eq!(
                urls_for_host(host),
                (
                    "https://sync.nodespace.ai/sync/latest-version".to_string(),
                    "https://sync.nodespace.ai/".to_string()
                )
            );
        }
    }

    #[test]
    fn a_set_host_is_the_host_the_check_asks() {
        assert_eq!(
            urls_for_host(Some("cloud-worker-dev.mayank-tomar.workers.dev")),
            (
                "https://cloud-worker-dev.mayank-tomar.workers.dev/sync/latest-version".to_string(),
                "https://cloud-worker-dev.mayank-tomar.workers.dev/".to_string()
            )
        );
        assert_eq!(
            origin_for_host(Some("sync.example.com:8443")),
            "https://sync.example.com:8443"
        );
    }

    #[test]
    fn trailing_slashes_and_whitespace_are_dropped() {
        assert_eq!(
            origin_for_host(Some("sync.example.com/")),
            "https://sync.example.com"
        );
        assert_eq!(
            origin_for_host(Some(" sync.example.com// ")),
            "https://sync.example.com"
        );
        assert_eq!(
            urls_for_host(Some("https://sync.example.com/")).0,
            "https://sync.example.com/sync/latest-version"
        );
    }

    #[test]
    fn a_loopback_http_host_keeps_its_scheme() {
        assert_eq!(
            urls_for_host(Some("http://127.0.0.1:8787")).0,
            "http://127.0.0.1:8787/sync/latest-version"
        );
    }

    #[test]
    fn a_scheme_is_recognised_in_any_case() {
        assert_eq!(
            origin_for_host(Some("HTTP://127.0.0.1:8787/")),
            "HTTP://127.0.0.1:8787"
        );
        assert_eq!(
            origin_for_host(Some("Https://sync.example.com")),
            "Https://sync.example.com"
        );
        // A host that merely starts like a scheme is a host.
        assert_eq!(
            origin_for_host(Some("httpx.example.com")),
            "https://httpx.example.com"
        );
    }

    #[test]
    fn the_delay_is_hours_and_jittered_within_bounds() {
        let low = next_delay(0.0);
        let mid = next_delay(0.5);
        let high = next_delay(1.0);
        assert_eq!(mid, BASE_INTERVAL);
        assert_eq!(low, BASE_INTERVAL.mul_f64(0.8));
        assert_eq!(high, BASE_INTERVAL.mul_f64(1.2));
        assert!(
            low >= Duration::from_secs(3600),
            "never more often than hourly"
        );
        // Out-of-range and non-finite input cannot shorten the wait below the floor.
        assert_eq!(next_delay(-5.0), low);
        assert_eq!(next_delay(9.0), high);
        assert_eq!(next_delay(f64::NAN), mid);
        assert!(clock_jitter() >= 0.0 && clock_jitter() < 1.0);
    }
}

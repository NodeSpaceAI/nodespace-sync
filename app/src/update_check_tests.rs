//! The Sync app's update check (ADR-084 section 7, ADR-096 section 6), tested against core's
//! check at the pinned revision.
//!
//! The check and the banner are core's: `nodespace_app_lib::update_check` asks the app's
//! `UpdateSource` for the latest version, compares it by semver with the running version (the
//! `version` in this crate's `tauri.conf.json`, which `scripts/gen-sync-tauri-conf.ts` takes from
//! `Cargo.toml`), and the banner's Download button opens the source's `download_url`. Sync
//! supplies only the source (`update_source` in `main.rs`). These tests hold what Sync relies on:
//! the comparison, how each kind of answer from `GET /sync/latest-version` is read (the Worker's
//! 503 `sync_version_unconfigured` included), that every failure is "no update known", that no
//! request is made except the one check, and that the only thing in the bundle that installs an
//! update is Sync's own updater (`update/`, the `nodespace-sync-update` crate), which checks the
//! package's checksum, Developer ID team, notarization and version before it installs anything.
//!
//! The endpoint is a local socket the tests own; nothing leaves the machine. If an answer never
//! arrives, check that `HTTP_PROXY`/`ALL_PROXY` is not set without `NO_PROXY` covering 127.0.0.1.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nodespace_app_lib::update_check::{check_for_update_for_app, update_available, UpdateStatus};
use nodespace_app_lib::{assemble, AppExtensions, LatestVersionSource, UpdateSource};
use tauri::test::{mock_builder, MockRuntime};
use tauri::App;

use crate::update_source;

/// The Sync release version, set in one place (`Cargo.toml`) and stamped into `tauri.conf.json`.
const SYNC_VERSION: &str = env!("CARGO_PKG_VERSION");
const PLIST: &str = include_str!("../Info.sync.plist");
const TAURI_CONF: &str = include_str!("../tauri.conf.json");

/// A local endpoint answering every request with one fixed status and body, counting requests.
struct Endpoint {
    url: &'static str,
    requests: Arc<AtomicUsize>,
}

fn serve(status: &'static str, body: &'static str) -> Endpoint {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a local port is free");
    let url = format!(
        "http://{}/sync/latest-version",
        listener.local_addr().unwrap()
    );
    let requests = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&requests);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            // Read the whole request head first: closing with unread bytes would reset the
            // connection before the client reads the answer.
            let mut head = Vec::new();
            let mut chunk = [0u8; 1024];
            while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                match stream.read(&mut chunk) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => head.extend_from_slice(&chunk[..n]),
                }
            }
            counted.fetch_add(1, Ordering::SeqCst);
            let answer = format!(
                "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\
                 connection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(answer.as_bytes());
        }
    });
    Endpoint {
        url: Box::leak(url.into_boxed_str()),
        requests,
    }
}

/// The Sync app's real update source with the endpoint swapped for `url`: the download target
/// is the shipped one.
fn source_at(url: &'static str) -> UpdateSource {
    UpdateSource {
        latest: LatestVersionSource::VersionEndpoint { url },
        download_url: update_source().download_url,
    }
}

/// This crate's real context (its `tauri.conf.json`) on the mock runtime, built through core's
/// `assemble` with `source`. Building must make no request.
fn app_with(source: UpdateSource) -> App<MockRuntime> {
    assemble(mock_builder(), AppExtensions::none().update_source(source))
        .build(crate::context())
        .expect("the app builds from this crate's context")
}

async fn check(endpoint: &Endpoint) -> UpdateStatus {
    let status = check_unchecked(endpoint).await;
    // Every failure is swallowed to "no update", so a "no update" outcome proves nothing unless
    // the request reached the endpoint (a proxy in the environment would hide it).
    assert!(
        endpoint.requests.load(Ordering::SeqCst) >= 1,
        "the check never reached the local endpoint (is HTTP_PROXY or ALL_PROXY set without NO_PROXY covering 127.0.0.1?)"
    );
    status
}

async fn check_unchecked(endpoint: &Endpoint) -> UpdateStatus {
    let app = app_with(source_at(endpoint.url));
    tokio::time::timeout(
        Duration::from_secs(15),
        check_for_update_for_app(app.handle()),
    )
    .await
    .expect("the check finishes")
}

/// The check found nothing: the current version only, no download link.
fn assert_no_update(status: &UpdateStatus, what: &str) {
    assert!(!status.update_available, "{what}: no update");
    assert_eq!(status.latest, None, "{what}: no latest version");
    assert_eq!(status.download_url, None, "{what}: no download link");
}

// ---- the comparison -------------------------------------------------------------------------

#[test]
fn newer_equal_and_older_versions_compare_by_semver() {
    assert!(update_available("0.1.0", "0.1.1"), "a newer patch");
    assert!(update_available("0.1.0", "0.2.0"), "a newer minor");
    assert!(
        update_available("0.9.0", "0.10.0"),
        "0.10.0 is newer than 0.9.0, not older"
    );
    assert!(update_available("0.9.9", "1.0.0"), "a newer major");
    assert!(
        !update_available("0.1.0", "0.1.0"),
        "equal is not an update"
    );
    assert!(
        !update_available("0.2.0", "0.1.9"),
        "older is not an update"
    );
    assert!(
        !update_available("0.10.0", "0.9.0"),
        "older is not an update"
    );
}

#[test]
fn a_leading_v_and_whitespace_do_not_change_the_comparison() {
    assert!(update_available("0.1.0", "v0.2.0"));
    assert!(update_available("0.1.0", " 0.2.0\n"));
    assert!(!update_available("0.2.0", "v0.2.0"));
}

#[test]
fn a_prerelease_is_older_than_its_release_and_garbage_is_never_an_update() {
    assert!(update_available("0.2.0-rc.1", "0.2.0"));
    assert!(!update_available("0.2.0", "0.2.0-rc.1"));
    for garbage in ["", "   ", "latest", "1", "1.2", "not a version", "null"] {
        assert!(
            !update_available("0.1.0", garbage),
            "{garbage:?} is no update"
        );
    }
}

// ---- which version is compared --------------------------------------------------------------

/// ADR-084 section 7: the version compared is the Sync release version, not core's. The plist's
/// `NodeSpaceCoreVersion` is core's version at the pin (an install guard reads it); comparing
/// with it would hide every Sync release numbered below core's.
#[tokio::test]
async fn the_running_version_is_the_sync_release_version_not_the_core_version() {
    let core_version = PLIST
        .split("<key>NodeSpaceCoreVersion</key>")
        .nth(1)
        .and_then(|rest| rest.split("<string>").nth(1))
        .and_then(|rest| rest.split("</string>").next())
        .expect("the plist names NodeSpaceCoreVersion");
    // Bound by the Sync version only; the two versions are independent numbers.
    let endpoint = serve("200 OK", r#"{"version":"0.0.1"}"#);
    let status = check(&endpoint).await;
    assert_eq!(
        status.current, SYNC_VERSION,
        "compared with the Sync release version"
    );
    assert_ne!(status.current, core_version);

    let conf: serde_json::Value =
        serde_json::from_str(TAURI_CONF).expect("tauri.conf.json is JSON");
    assert_eq!(
        conf["version"], SYNC_VERSION,
        "tauri.conf.json carries the Cargo.toml version"
    );
}

// ---- how each answer is read ----------------------------------------------------------------

#[tokio::test]
async fn a_newer_version_is_an_update_that_links_to_the_download_page() {
    let endpoint = serve("200 OK", r#"{"version":"99.0.0"}"#);
    let status = check(&endpoint).await;
    assert!(status.update_available);
    assert_eq!(status.latest.as_deref(), Some("99.0.0"));
    assert_eq!(status.download_url.as_deref(), update_source().download_url);
    assert!(status.download_url.as_deref().unwrap().starts_with("http"));
}

#[tokio::test]
async fn a_leading_v_in_the_answer_is_read() {
    let endpoint = serve("200 OK", r#"{"version":"v99.0.0"}"#);
    let status = check(&endpoint).await;
    assert!(status.update_available);
    assert_eq!(status.latest.as_deref(), Some("v99.0.0"));
}

#[tokio::test]
async fn the_running_version_is_not_an_update() {
    let body: &'static str =
        Box::leak(format!(r#"{{"version":"{SYNC_VERSION}"}}"#).into_boxed_str());
    assert_no_update(&check(&serve("200 OK", body)).await, "equal");
}

#[tokio::test]
async fn an_older_version_is_not_an_update() {
    assert_no_update(
        &check(&serve("200 OK", r#"{"version":"0.0.1"}"#)).await,
        "older",
    );
}

#[tokio::test]
async fn the_workers_503_for_an_unset_version_means_no_update() {
    let endpoint = serve(
        "503 Service Unavailable",
        r#"{"error":"sync_version_unconfigured"}"#,
    );
    assert_no_update(&check(&endpoint).await, "503 sync_version_unconfigured");
    assert_eq!(
        endpoint.requests.load(Ordering::SeqCst),
        1,
        "one attempt, no retry"
    );
}

#[tokio::test]
async fn a_failing_status_is_ignored_even_when_its_body_names_a_newer_version() {
    for status in [
        "500 Internal Server Error",
        "404 Not Found",
        "429 Too Many Requests",
    ] {
        assert_no_update(
            &check(&serve(status, r#"{"version":"99.0.0"}"#)).await,
            status,
        );
    }
}

#[tokio::test]
async fn a_blank_version_means_no_update() {
    // An empty version is read as no answer at all.
    assert_no_update(
        &check(&serve("200 OK", r#"{"version":""}"#)).await,
        "empty version",
    );
    // A whitespace-only version is a string but not a version: never an update, no link.
    assert_no_update(
        &check(&serve("200 OK", r#"{"version":"   "}"#)).await,
        "whitespace version",
    );
}

#[tokio::test]
async fn a_malformed_answer_means_no_update() {
    let bodies = [
        "",
        "not json",
        "<html>502 Bad Gateway</html>",
        "{",
        "[]",
        "null",
        r#"{}"#,
        r#"{"version":null}"#,
        r#"{"version":99}"#,
        r#"{"version":["99.0.0"]}"#,
        r#"{"latest":"99.0.0"}"#,
        r#"{"version":"not a version"}"#,
        r#"{"version":"99"}"#,
    ];
    for body in bodies {
        let status = check(&serve("200 OK", body)).await;
        assert!(!status.update_available, "{body:?}");
        assert_eq!(status.download_url, None, "{body:?}");
    }
}

#[tokio::test]
async fn an_unreachable_endpoint_means_no_update_and_no_error() {
    // A port that was free a moment ago and has no listener now: the connection is refused.
    let url = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        format!(
            "http://{}/sync/latest-version",
            listener.local_addr().unwrap()
        )
    };
    let endpoint = Endpoint {
        url: Box::leak(url.into_boxed_str()),
        requests: Arc::new(AtomicUsize::new(0)),
    };
    assert_no_update(&check_unchecked(&endpoint).await, "connection refused");
}

// ---- when requests are made -----------------------------------------------------------------

#[tokio::test]
async fn building_the_app_makes_no_request_and_one_check_makes_exactly_one() {
    let endpoint = serve("200 OK", r#"{"version":"99.0.0"}"#);
    let app = app_with(source_at(endpoint.url));
    // The server counts after it has read a request, so give a stray startup request time.
    // A negative observation: it shows no request came during assembly and build, not that
    // none ever will.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        endpoint.requests.load(Ordering::SeqCst),
        0,
        "assembling and building the app must not touch the network"
    );

    let status = check_for_update_for_app(app.handle()).await;
    assert!(status.update_available, "the endpoint answered");
    assert_eq!(
        endpoint.requests.load(Ordering::SeqCst),
        1,
        "one check, one request"
    );
}

// ---- the re-check loop ----------------------------------------------------------------------

use crate::update_feed::{poll, BASE_INTERVAL};
use std::sync::Mutex;

/// Runs the loop for `rounds` rounds against `endpoint` with no real waiting, returning what it
/// emitted and the waits it asked for.
async fn poll_rounds(endpoint: &Endpoint, rounds: usize) -> (Vec<UpdateStatus>, Vec<Duration>) {
    poll_rounds_with(endpoint, rounds, || 0.5).await
}

/// [`poll_rounds`] with the jitter source under the test's control.
async fn poll_rounds_with(
    endpoint: &Endpoint,
    rounds: usize,
    jitter: impl FnMut() -> f64,
) -> (Vec<UpdateStatus>, Vec<Duration>) {
    let app = app_with(source_at(endpoint.url));
    let handle = app.handle().clone();
    let emitted = Mutex::new(Vec::new());
    let waits = Mutex::new(Vec::new());
    poll(
        || check_for_update_for_app(&handle),
        |status| emitted.lock().unwrap().push(status.clone()),
        |delay| {
            let mut waits = waits.lock().unwrap();
            waits.push(delay);
            let go = waits.len() <= rounds;
            async move { go }
        },
        jitter,
    )
    .await;
    (emitted.into_inner().unwrap(), waits.into_inner().unwrap())
}

#[tokio::test]
async fn the_loop_emits_each_round_that_finds_a_newer_version() {
    let endpoint = serve("200 OK", r#"{"version":"99.0.0"}"#);
    let (emitted, waits) = poll_rounds(&endpoint, 2).await;
    assert_eq!(emitted.len(), 2);
    assert!(emitted
        .iter()
        .all(|s| s.latest.as_deref() == Some("99.0.0")));
    assert_eq!(
        endpoint.requests.load(Ordering::SeqCst),
        2,
        "one request per round"
    );
    // It waits before the first check (core's startup check is the first), and for hours.
    assert_eq!(waits, vec![BASE_INTERVAL; 3]);
}

#[tokio::test]
async fn each_wait_draws_a_fresh_jitter() {
    let endpoint = serve("200 OK", r#"{"version":"0.0.1"}"#);
    let mut draws = [0.0, 1.0, 0.5].into_iter();
    let (_, waits) = poll_rounds_with(&endpoint, 2, move || draws.next().unwrap_or(0.5)).await;
    assert_eq!(
        waits,
        vec![
            BASE_INTERVAL.mul_f64(0.8),
            BASE_INTERVAL.mul_f64(1.2),
            BASE_INTERVAL
        ]
    );
}

#[tokio::test]
async fn the_loop_emits_nothing_for_a_failure_an_equal_or_an_older_version() {
    for (status, body) in [
        ("500 Internal Server Error", r#"{"version":"99.0.0"}"#),
        (
            "503 Service Unavailable",
            r#"{"error":"sync_version_unconfigured"}"#,
        ),
        ("200 OK", "not json"),
        ("200 OK", r#"{"version":"latest"}"#),
        ("200 OK", r#"{"version":"0.0.1"}"#),
    ] {
        let endpoint = serve(status, body);
        let (emitted, _) = poll_rounds(&endpoint, 2).await;
        assert!(emitted.is_empty(), "{status} {body} emitted");
        assert_eq!(
            endpoint.requests.load(Ordering::SeqCst),
            2,
            "it retries after {status}"
        );
    }
    let same: &'static str =
        Box::leak(format!(r#"{{"version":"{SYNC_VERSION}"}}"#).into_boxed_str());
    let (emitted, _) = poll_rounds(&serve("200 OK", same), 1).await;
    assert!(emitted.is_empty(), "the running version is not an update");
}

#[tokio::test]
async fn the_loop_makes_no_request_when_told_to_stop_at_once() {
    let endpoint = serve("200 OK", r#"{"version":"99.0.0"}"#);
    let (emitted, waits) = poll_rounds(&endpoint, 0).await;
    assert!(emitted.is_empty());
    assert_eq!(waits.len(), 1);
    assert_eq!(endpoint.requests.load(Ordering::SeqCst), 0);
}

// ---- the source Sync ships ------------------------------------------------------------------

#[test]
fn the_shipped_source_is_the_build_host_endpoint_and_the_download_page_with_no_other() {
    let source = update_source();
    let LatestVersionSource::VersionEndpoint { url } = source.latest else {
        panic!("the Sync source is a version endpoint");
    };
    let origin = url
        .strip_suffix("/sync/latest-version")
        .expect("the endpoint is the Worker's /sync/latest-version");
    // The banner's Download link is the download page; the package itself is named by the
    // endpoint's answer and fetched by Sync's own updater.
    assert_eq!(source.download_url, Some(format!("{origin}/").as_str()));
    assert_ne!(
        source,
        UpdateSource::community(),
        "core's GitHub source is not Sync's"
    );
}

#[test]
fn the_only_updater_is_syncs_own() {
    // A third-party updater would install a bundle Sync's checks never saw (and replaces only the
    // app, not the daemon inside it the LaunchAgent runs).
    let manifests = [
        ("app/Cargo.toml", include_str!("../Cargo.toml")),
        (
            "app/plugin/Cargo.toml",
            include_str!("../plugin/Cargo.toml"),
        ),
        ("update/Cargo.toml", include_str!("../../update/Cargo.toml")),
    ];
    for (name, text) in manifests {
        for crate_name in [
            "tauri-plugin-updater",
            "self_update",
            "self-update",
            "sparkle",
        ] {
            assert!(
                !text.contains(crate_name),
                "{name} must not depend on {crate_name}"
            );
        }
    }
    let lock = include_str!("../../Cargo.lock");
    for package in ["tauri-plugin-updater", "self_update", "self-update"] {
        assert!(
            !lock.contains(&format!("name = \"{package}\"")),
            "Cargo.lock resolves {package}, an updater besides Sync's own"
        );
    }
    assert!(
        lock.contains("name = \"nodespace-sync-update\""),
        "Sync's own updater is in the workspace"
    );
    assert!(
        !include_str!("../capabilities/sync-window.json").contains("updater"),
        "the capability file grants a third-party updater permission"
    );
    let conf: serde_json::Value =
        serde_json::from_str(TAURI_CONF).expect("tauri.conf.json is JSON");
    assert!(
        conf["plugins"].get("updater").is_none(),
        "no updater plugin configuration"
    );
    assert!(
        conf["bundle"].get("createUpdaterArtifacts").is_none(),
        "no updater artifacts"
    );
    for (name, text) in [
        ("main.rs", include_str!("main.rs")),
        ("tauri.conf.json", TAURI_CONF),
    ] {
        assert!(
            !text.contains("api.github.com") && !text.contains("releases/latest"),
            "{name} names a GitHub release source"
        );
    }
}

//! Sync's update installer as core drives it: the quit reasons, the helper's command line,
//! discard, and the messages core shows. The staged update is written by hand and the outside
//! programs are fakes, so nothing is downloaded, installed or run but a script that records its
//! arguments.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use super::*;
use nodespace_sync_update::prepare::Record;
use nodespace_sync_update::verify::Route;

const TEAM: &str = "ABCDE12345";

fn script(dir: &Path, name: &str, body: &str) -> PathBuf {
    let p = dir.join(name);
    std::fs::write(&p, format!("#!/bin/bash\n{body}\n")).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    p
}

fn info_plist(app: &Path, version: &str) {
    std::fs::create_dir_all(app.join("Contents/MacOS")).unwrap();
    std::fs::write(app.join("Contents/MacOS/nodespaced"), "daemon").unwrap();
    std::fs::write(
        app.join("Contents/Info.plist"),
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict><key>CFBundleIdentifier</key><string>com.nodespace.desktop</string><key>CFBundleShortVersionString</key><string>{version}</string><key>NodeSpaceProduct</key><string>sync</string><key>NodeSpaceCoreVersion</key><string>0.3.19</string></dict></plist>"#
        ),
    )
    .unwrap();
}

struct World {
    dir: tempfile::TempDir,
    installer: SyncUpdateInstaller,
    staged: StagedUpdate,
    /// Where the fake helper writes its arguments, one per line.
    ran: PathBuf,
}

/// A staged 0.1.21 as `stage` would leave it, a fake helper, and codesign that accepts it.
fn world() -> World {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let updates = d.join("updates");
    let stage = updates.join("0.1.21");
    let new_app = stage.join("expanded/c.pkg/Payload/Applications/NodeSpace.app");
    info_plist(&new_app, "0.1.21");
    let pkg = stage.join("NodeSpace-Sync.pkg");
    std::fs::write(&pkg, b"package").unwrap();
    let record = Record {
        version: "0.1.21".into(),
        sha256: nodespace_sync_update::download::sha256_of(&pkg).unwrap(),
        pkg,
        new_app,
        route: Route::Swap,
        outside: vec![],
    };
    std::fs::write(
        stage.join("staged.json"),
        serde_json::to_vec(&record).unwrap(),
    )
    .unwrap();
    let app = d.join("Applications/NodeSpace.app");
    info_plist(&app, "0.1.20");
    let ran = d.join("helper.ran");
    let helper = script(
        d,
        "helper",
        &format!(
            "printf '%s\\n' \"$@\" > '{}.tmp' && mv '{0}.tmp' '{0}'",
            ran.display()
        ),
    );
    let tools = Tools {
        codesign: script(d, "codesign", "exit 0"),
        ..Tools::system()
    };
    let ctx = Context {
        tools,
        policy: Policy {
            team_id: TEAM.into(),
            running_version: Version::parse("0.1.20").unwrap(),
            running_core: Version::parse("0.3.19").unwrap(),
        },
        updates_dir: updates,
        app,
        system_root: d.to_path_buf(),
        allow_loopback_http: true,
        install_step: d.join("no-step/install-update.sh"),
        trusted_uid: 0,
    };
    let installer = SyncUpdateInstaller::new(
        ctx,
        helper,
        d.join("daemon.sock"),
        PathBuf::from(LAUNCHD_PLIST),
    );
    World {
        staged: StagedUpdate {
            version: "0.1.21".into(),
            path: stage,
        },
        installer,
        ran,
        dir,
    }
}

/// The helper's arguments, once it has run.
fn helper_args(w: &World) -> Vec<String> {
    let start = Instant::now();
    while !w.ran.exists() {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "the helper never ran"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    std::fs::read_to_string(&w.ran)
        .unwrap()
        .lines()
        .map(str::to_string)
        .collect()
}

fn value_of(args: &[String], flag: &str) -> Option<String> {
    args.iter()
        .position(|a| a == flag)
        .and_then(|i| args.get(i + 1).cloned())
}

#[tokio::test]
async fn restart_to_update_starts_the_helper_with_relaunch_from_a_copy_in_the_update_folder() {
    let w = world();
    w.installer
        .apply_and_restart(w.staged.clone())
        .await
        .unwrap();
    let args = helper_args(&w);
    assert!(args.contains(&"--relaunch".to_string()));
    assert!(!args.contains(&"--leave-daemon-stopped".to_string()));
    assert_eq!(value_of(&args, "--version").as_deref(), Some("0.1.21"));
    assert_eq!(value_of(&args, "--team").as_deref(), Some(TEAM));
    assert_eq!(
        value_of(&args, "--app-pid"),
        Some(std::process::id().to_string())
    );
    assert_eq!(value_of(&args, "--label").as_deref(), Some(LAUNCHD_LABEL));
    // The helper ran from its copy, never from the bundle the swap replaces.
    assert!(w.staged.path.join(HELPER_NAME).exists());
    // What the helper receives parses as its own command line.
    let parsed = nodespace_sync_update::helper_args::HelperArgs::parse(
        args.iter().map(std::ffi::OsString::from),
    )
    .unwrap();
    assert_eq!(parsed.after, After::Restart);
}

#[test]
fn a_quit_applies_without_a_relaunch_and_a_tray_quit_leaves_the_daemon_stopped() {
    let w = world();
    w.installer
        .apply_on_quit(w.staged.clone(), QuitReason::Person)
        .unwrap();
    let args = helper_args(&w);
    assert!(!args.contains(&"--relaunch".to_string()));
    assert!(!args.contains(&"--leave-daemon-stopped".to_string()));

    let w = world();
    w.installer
        .apply_on_quit(w.staged.clone(), QuitReason::Signal)
        .unwrap();
    let args = helper_args(&w);
    assert!(!args.contains(&"--relaunch".to_string()));
    assert!(args.contains(&"--leave-daemon-stopped".to_string()));
}

#[test]
fn a_quit_macos_asked_for_installs_nothing_and_keeps_the_staged_update() {
    let w = world();
    w.installer
        .apply_on_quit(w.staged.clone(), QuitReason::System)
        .unwrap();
    std::thread::sleep(Duration::from_millis(300));
    assert!(!w.ran.exists(), "no helper was started");
    assert!(!w.staged.path.join(HELPER_NAME).exists());
    assert!(w.staged.path.join("staged.json").exists());
    assert_eq!(after_quit(QuitReason::Person), Some(After::Quit));
    assert_eq!(after_quit(QuitReason::Signal), Some(After::DaemonStopped));
    assert_eq!(after_quit(QuitReason::System), None);
}

#[tokio::test]
async fn a_staged_package_that_changed_is_not_applied_and_the_message_is_one_short_line() {
    let w = world();
    std::fs::write(w.staged.path.join("NodeSpace-Sync.pkg"), b"another package").unwrap();
    let err = w
        .installer
        .apply_and_restart(w.staged.clone())
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("changed after it was checked"), "{err}");
    assert!(!err.contains('\n') && err.chars().count() <= 160, "{err}");
    assert!(!w.ran.exists());
}

#[tokio::test]
async fn an_update_that_needs_the_installer_on_a_mac_without_its_step_is_refused_before_quitting() {
    let w = world();
    // The installed app is root's (the layout before the installer handed it over).
    let mut installer = w.installer.clone();
    installer.set_app_for_tests(PathBuf::from("/System/Applications/Calculator.app"));
    let err = installer
        .apply_and_restart(w.staged.clone())
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("download page"), "{err}");
    assert!(!err.contains('\n') && err.chars().count() <= 160, "{err}");
    assert!(!w.ran.exists());
    // A Mac whose installed app can be swapped takes the swap, no step needed.
    w.installer
        .apply_and_restart(w.staged.clone())
        .await
        .unwrap();
    assert!(helper_args(&w).contains(&"swap".to_string()));
}

#[test]
fn discard_removes_the_staged_folder() {
    let w = world();
    w.installer.discard(w.staged.clone());
    assert!(!w.staged.path.exists());
    // Something that is not one of this app's staged updates is left alone.
    let outside = w.dir.path().join("Applications");
    w.installer.discard(StagedUpdate {
        version: "0.1.21".into(),
        path: outside.clone(),
    });
    assert!(outside.exists());
}

#[tokio::test]
async fn an_offer_that_is_not_https_is_refused_before_anything_is_downloaded() {
    let w = world();
    let err = w
        .installer
        .stage(
            UpdateOffer {
                version: "0.1.22".into(),
                url: "http://example.com/NodeSpace-Sync.pkg".into(),
                sha256: "ab".repeat(32),
            },
            ProgressSink::new(|_, _| {}),
            CancellationToken::new(),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("https"), "{err}");
    assert!(!w.dir.path().join("updates/0.1.22").exists());
}

#[test]
fn long_messages_are_cut_to_one_line_for_the_banner() {
    assert_eq!(short_text("first\nsecond"), "first");
    let long = "x".repeat(400);
    let cut = short_text(&long);
    assert_eq!(cut.chars().count(), 160);
    assert!(cut.ends_with('…'));
}

#[test]
fn only_a_build_with_a_valid_team_installs_updates() {
    assert_eq!(release_team(Some(TEAM)), Some(TEAM));
    for bad in [
        None,
        Some(""),
        Some("not-a-team"),
        Some("abcde12345"),
        Some("ABCDE1234"),
    ] {
        assert_eq!(release_team(bad), None, "{bad:?}");
    }
    assert!(SyncUpdateInstaller::for_this_app(None).is_none());
    assert!(SyncUpdateInstaller::for_this_app(Some("not-a-team")).is_none());
    // The test binary is not in an app bundle either.
    assert!(SyncUpdateInstaller::for_this_app(Some(TEAM)).is_none());
}

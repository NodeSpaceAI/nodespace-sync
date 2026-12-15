//! The uninstall flow, driven with a recording runner: no test runs the real script, asks for a
//! password or starts `osascript`.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::uninstall::{
    check_trusted, classify_failure, osascript_args, perform, script_status_of, AdminRunner,
    RunResult, UninstallReport, NOTHING_TO_REMOVE_STATUS, NOTHING_TO_REMOVE_TEXT, SCRIPT_PATH,
};

/// Records every script it is asked to run (and what happened before it) and answers `result`.
struct Recording {
    calls: Mutex<Vec<PathBuf>>,
    order: Arc<Mutex<Vec<&'static str>>>,
    result: RunResult,
}

impl Recording {
    fn new(result: RunResult) -> (Self, Arc<Mutex<Vec<&'static str>>>) {
        let order = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                calls: Mutex::new(Vec::new()),
                order: order.clone(),
                result,
            },
            order,
        )
    }
}

impl AdminRunner for Recording {
    fn run_as_admin(&self, script: &Path) -> RunResult {
        self.order.lock().unwrap().push("script");
        self.calls.lock().unwrap().push(script.to_path_buf());
        self.result.clone()
    }
}

/// A script file that exists, in a scratch directory.
fn script_file() -> (tempdir::Dir, PathBuf) {
    let dir = tempdir::Dir::new();
    let path = dir.path.join("uninstall-sync.sh");
    std::fs::write(&path, "#!/bin/bash\n").unwrap();
    (dir, path)
}

/// A tiny scratch directory (std only, removed on drop).
mod tempdir {
    use std::path::PathBuf;
    pub struct Dir {
        pub path: PathBuf,
    }
    impl Dir {
        pub fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "nodespace-sync-uninstall-test-{}-{:?}",
                std::process::id(),
                std::thread::current().id()
            ));
            std::fs::create_dir_all(&path).unwrap();
            Self { path }
        }
    }
    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

// ─── the exact command line ──────────────────────────────────────────────────────────────

#[test]
fn the_command_line_runs_the_script_as_administrator_through_osascript() {
    let args = osascript_args(Path::new(
        "/Applications/NodeSpace.app/Contents/Resources/uninstall-sync.sh",
    ));
    assert_eq!(
        args,
        vec![
            "-e".to_string(),
            "do shell script \"'/Applications/NodeSpace.app/Contents/Resources/uninstall-sync.sh'\" with administrator privileges".to_string(),
        ]
    );
}

#[test]
fn a_path_with_quotes_and_spaces_cannot_break_out_of_the_command() {
    // Single quote: closed, escaped and reopened for the shell. Double quote and backslash:
    // escaped for the AppleScript string.
    let args = osascript_args(Path::new("/Users/o'neil/My \"App\"/uninstall-sync.sh"));
    assert_eq!(
        args[1],
        "do shell script \"'/Users/o'\\\\''neil/My \\\"App\\\"/uninstall-sync.sh'\" with administrator privileges"
    );
}

// ─── the flow ────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn it_signs_out_first_then_runs_the_script_once_with_its_path() {
    let (_dir, script) = script_file();
    let (runner, order) = Recording::new(RunResult::Completed);
    let order_for_sign_out = order.clone();
    let report = perform(
        async move {
            order_for_sign_out.lock().unwrap().push("sign_out");
            Ok(())
        },
        &script,
        &runner,
    )
    .await;

    assert_eq!(*order.lock().unwrap(), vec!["sign_out", "script"]);
    assert_eq!(*runner.calls.lock().unwrap(), vec![script]);
    assert_eq!(report.outcome, "removed");
    assert!(report.signed_out);
    assert!(report.sign_out_error.is_none());
    assert!(report.should_quit());
}

#[tokio::test]
async fn a_failed_sign_out_is_reported_and_does_not_stop_the_uninstall() {
    let (_dir, script) = script_file();
    let (runner, _) = Recording::new(RunResult::Completed);
    let report = perform(
        async { Err("daemon not connected".to_string()) },
        &script,
        &runner,
    )
    .await;

    assert_eq!(runner.calls.lock().unwrap().len(), 1);
    assert_eq!(report.outcome, "removed");
    assert!(!report.signed_out);
    assert_eq!(
        report.sign_out_error.as_deref(),
        Some("daemon not connected")
    );
}

#[tokio::test]
async fn declining_the_password_prompt_removes_nothing_and_keeps_the_app_open() {
    let (_dir, script) = script_file();
    let (runner, _) = Recording::new(RunResult::Cancelled);
    let report = perform(async { Ok(()) }, &script, &runner).await;

    assert_eq!(report.outcome, "cancelled");
    assert!(!report.should_quit());
}

#[tokio::test]
async fn a_script_that_fails_reports_what_it_said_and_keeps_the_app_open() {
    let (_dir, script) = script_file();
    let (runner, _) = Recording::new(RunResult::Failed(
        "Warning: not removed without administrator rights: the app".to_string(),
    ));
    let report = perform(async { Ok(()) }, &script, &runner).await;

    assert_eq!(report.outcome, "failed");
    assert_eq!(
        report.detail,
        "Warning: not removed without administrator rights: the app"
    );
    assert!(!report.should_quit());
}

#[tokio::test]
async fn a_script_that_found_nothing_to_remove_says_so_and_is_not_reported_as_removed() {
    let (_dir, script) = script_file();
    let (runner, _) = Recording::new(RunResult::NothingToRemove);
    let report = perform(async { Ok(()) }, &script, &runner).await;

    assert_eq!(report.outcome, "nothing_to_remove");
    assert_eq!(report.detail, NOTHING_TO_REMOVE_TEXT);
    assert!(
        !report.should_quit(),
        "nothing was removed: the app stays open"
    );
}

#[test]
fn osascripts_error_text_ends_with_the_scripts_exit_status() {
    assert_eq!(
        script_status_of("0:80: execution error: nothing here (3)"),
        Some(3)
    );
    assert_eq!(
        script_status_of("a\nexecution error: left items (1)\n"),
        Some(1)
    );
    assert_eq!(script_status_of("User canceled. (-128)"), Some(-128));
    assert_eq!(
        script_status_of("script (a) said this (3)"),
        Some(3),
        "the LAST parentheses"
    );
    assert_eq!(script_status_of("no number at the end"), None);
    assert_eq!(script_status_of("a (not a number)"), None);
    assert_eq!(script_status_of(""), None);
}

#[test]
fn a_failed_run_is_told_apart_by_the_scripts_status() {
    let nothing = format!("execution error: x ({NOTHING_TO_REMOVE_STATUS})");
    assert_eq!(
        classify_failure(&nothing, Some(1)),
        RunResult::NothingToRemove
    );
    assert_eq!(
        classify_failure("User canceled. (-128)", Some(1)),
        RunResult::Cancelled
    );
    // Cancel is recognised by its number alone as well as by its words.
    assert_eq!(
        classify_failure("execution error: (-128)", Some(1)),
        RunResult::Cancelled
    );
    // Status 1 ("found, but some of it was left") is a failure with the script's own text.
    match classify_failure(
        "Warning: not removed without administrator rights (1)",
        Some(1),
    ) {
        RunResult::Failed(text) => {
            assert!(text.contains("not removed without administrator rights"))
        }
        other => panic!("expected Failed, got {other:?}"),
    }
    // Text that only mentions the number is not the status.
    assert!(matches!(
        classify_failure("exit 3 happened (1)", Some(1)),
        RunResult::Failed(_)
    ));
}

#[test]
fn a_script_that_left_something_is_a_failure_carrying_the_named_step_never_a_removal() {
    let text = "execution error: could not remove /Applications/NodeSpace.app\n\
                NodeSpace Sync was NOT completely removed. (1)";
    match classify_failure(text, Some(1)) {
        RunResult::Failed(detail) => {
            assert!(detail.contains("could not remove /Applications/NodeSpace.app"));
            assert!(detail.contains("NOT completely removed"));
        }
        other => panic!("exit 1 must be a failure, got {other:?}"),
    }
    let report = UninstallReport {
        outcome: "failed",
        signed_out: true,
        sign_out_error: None,
        detail: String::new(),
    };
    assert!(
        !report.should_quit(),
        "a failed uninstall keeps the app open"
    );
}

#[test]
fn the_status_the_plugin_reads_is_the_one_the_script_exits_with() {
    let script = include_str!("../../../scripts/uninstall-sync.sh");
    assert!(script.contains(&format!(
        "NOTHING_TO_REMOVE_EXIT={NOTHING_TO_REMOVE_STATUS}\n"
    )));
}

#[tokio::test]
async fn a_missing_script_fails_before_anything_is_run() {
    let (runner, _) = Recording::new(RunResult::Completed);
    let missing = Path::new("/nonexistent/Contents/Resources/uninstall-sync.sh");
    let report = perform(async { Ok(()) }, missing, &runner).await;

    assert!(runner.calls.lock().unwrap().is_empty());
    assert!(!report.signed_out, "a missing script signs nobody out");
    assert_eq!(report.outcome, "failed");
    assert!(report.detail.contains("uninstall-sync.sh"));
    assert!(!report.should_quit());
}

#[test]
fn the_script_path_is_where_the_installer_puts_it_outside_the_bundle() {
    // The installer gives /Applications/NodeSpace.app to the person who installed it, so a script
    // in the bundle could never pass `check_trusted`: the app runs the root-owned copy outside it.
    let build_script = include_str!("../../../scripts/build-sync-pkg.sh");
    let (dir, name) = SCRIPT_PATH.rsplit_once('/').unwrap();
    assert!(build_script.contains(&format!("UNINSTALLER_DIR=\"$PAYLOAD_ROOT{dir}\"")));
    assert!(build_script.contains(&format!("\"$UNINSTALLER_DIR/{name}\"")));
    assert!(!SCRIPT_PATH.contains(".app/"));
    assert!(!build_script.contains(&format!("Contents/Resources/{name}")));
    // The postinstall hands over only the bundle.
    let postinstall = include_str!("../../../scripts/pkg-resources/postinstall");
    assert!(postinstall.contains("APP=\"${VOL}/Applications/NodeSpace.app\""));
}

#[test]
fn a_root_owned_script_in_root_owned_directories_may_run() {
    // /bin/sh, /bin and / are root's and 755.
    assert_eq!(check_trusted(Path::new("/bin/sh")), Ok(()));
}

#[test]
fn a_script_in_a_bundle_the_person_owns_is_refused() {
    // The layout the installer leaves: the bundle and everything in it belong to the person.
    let dir = tempdir::Dir::new();
    // The real path (the temporary directory is under /var, a link to /private/var), so only the
    // owner refuses it.
    let script = std::fs::canonicalize(&dir.path)
        .unwrap()
        .join("NodeSpace.app/Contents/Resources/uninstall-sync.sh");
    std::fs::create_dir_all(script.parent().unwrap()).unwrap();
    std::fs::write(&script, "#!/bin/bash\n").unwrap();
    assert!(check_trusted(&script)
        .unwrap_err()
        .contains("not owned by root"));
}

#[test]
fn a_directory_others_can_change_or_a_link_on_the_way_is_refused() {
    // /Applications is root's but group-writable (admin); /tmp is a link to /private/tmp.
    assert!(check_trusted(Path::new("/Applications")).is_err());
    assert!(check_trusted(Path::new("/tmp")).is_err());
    assert!(check_trusted(Path::new("bin/sh")).is_err());
}

// ─── the script must not be swappable ────────────────────────────────────────────────────

#[test]
fn a_script_the_current_user_owns_is_not_run_as_administrator() {
    // Not root-owned (unless the suite runs as root, which it never does).
    let (_dir, script) = script_file();
    assert!(check_trusted(&script)
        .unwrap_err()
        .contains("not owned by root"));
}

#[test]
fn a_missing_script_cannot_be_inspected() {
    assert!(check_trusted(Path::new("/nonexistent/x.app/s.sh")).is_err());
}

//! "Uninstall NodeSpace Sync..." (ADR-084 section 6.1): signs out through the daemon, then runs
//! the uninstall script bundled in `Contents/Resources` with administrator rights (the system
//! password prompt), and reports how it ended.
//!
//! The destructive part is behind [`AdminRunner`], so the tests drive the whole flow with a
//! runner that records its call and never executes the script. [`OsascriptRunner`] is the one
//! real implementation; [`osascript_args`] builds its exact command line.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::Serialize;
use tauri::{AppHandle, Manager, Runtime};

use crate::commands;

/// The script's file name inside the bundle's `Contents/Resources` (copied there by
/// `scripts/build-sync-pkg.sh`).
pub const SCRIPT_NAME: &str = "uninstall-sync.sh";

/// The script's exit status for "there was nothing of Sync to remove" (`NOTHING_TO_REMOVE_EXIT`
/// in `scripts/uninstall-sync.sh`; a test pins the two together). `0` is a completed removal and
/// `1` is "found, but some of it was left".
pub const NOTHING_TO_REMOVE_STATUS: i32 = 3;

/// What the person is told when the script found nothing to remove.
pub const NOTHING_TO_REMOVE_TEXT: &str =
    "There is no NodeSpace Sync on this Mac, so nothing was removed.";

/// The program that shows the system password prompt and runs the script as administrator.
const OSASCRIPT: &str = "/usr/bin/osascript";

/// What running the script with administrator rights came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunResult {
    /// The script ran and exited 0.
    Completed,
    /// The person declined the password prompt; the script did not run.
    Cancelled,
    /// The script ran and found no Sync app and no package receipt: nothing was removed.
    NothingToRemove,
    /// The script did not run or exited non-zero; the text is what it (or the system) said.
    Failed(String),
}

/// Runs the uninstall script with administrator rights. The seam of this module: tests give a
/// runner that records the script path it is handed and runs nothing.
pub trait AdminRunner: Send + Sync {
    fn run_as_admin(&self, script: &Path) -> RunResult;
}

/// How the uninstall ended, as the frontend receives it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UninstallReport {
    /// `removed`, `cancelled`, `nothing_to_remove` or `failed`.
    pub outcome: &'static str,
    /// Whether the daemon's sign-out succeeded before the script ran.
    pub signed_out: bool,
    /// Why the sign-out failed, when it did. The script still clears the saved sign-ins.
    pub sign_out_error: Option<String>,
    /// For `failed`: what the script left or why it did not run.
    pub detail: String,
}

impl UninstallReport {
    /// The app quits only after a completed uninstall: it has just been removed.
    pub fn should_quit(&self) -> bool {
        self.outcome == "removed"
    }
}

/// The exact `osascript` arguments that run `script` with administrator rights. The path is
/// shell-quoted (single quotes) and then escaped for the AppleScript string it sits in.
pub fn osascript_args(script: &Path) -> Vec<String> {
    let shell_quoted = format!("'{}'", script.to_string_lossy().replace('\'', r"'\''"));
    let applescript_escaped = shell_quoted.replace('\\', "\\\\").replace('"', "\\\"");
    vec![
        "-e".to_string(),
        format!("do shell script \"{applescript_escaped}\" with administrator privileges"),
    ]
}

/// Whether `script` may be run as root: it and every directory up to and including its `.app`
/// bundle must be owned by root and writable by neither group nor others, so nobody else can
/// swap it between the password prompt and the run. A script outside an `.app` is refused.
pub fn check_trusted(script: &Path) -> Result<(), String> {
    use std::os::unix::fs::MetadataExt;
    let mut current = Some(script);
    let mut found_bundle = false;
    while let Some(path) = current {
        let meta = std::fs::metadata(path)
            .map_err(|e| format!("could not inspect {}: {e}", path.display()))?;
        if meta.uid() != 0 || meta.mode() & 0o022 != 0 {
            return Err(format!(
                "{} is not owned by root or can be changed by others, so it was not run as administrator.",
                path.display()
            ));
        }
        if path.extension().is_some_and(|e| e == "app") {
            found_bundle = true;
            break;
        }
        current = path.parent();
    }
    if found_bundle {
        Ok(())
    } else {
        Err(format!(
            "{} is not inside an installed NodeSpace app, so it was not run as administrator.",
            script.display()
        ))
    }
}

/// The exit status `osascript` reports for a failed `do shell script`: the number in
/// parentheses that ends the error text, e.g. `... execution error: ... (3)`. `None` when the
/// text does not end that way.
pub fn script_status_of(stderr: &str) -> Option<i32> {
    let last = stderr.trim().lines().last()?.trim();
    let inner = last.strip_suffix(')')?;
    inner.rsplit_once('(')?.1.trim().parse().ok()
}

/// How a failed `osascript` run reads, from its error text and its own exit status.
pub fn classify_failure(stderr: &str, osascript_exit: Option<i32>) -> RunResult {
    // AppleScript error -128: the person pressed Cancel in the password prompt.
    if stderr.contains("(-128)") || stderr.contains("User canceled") {
        RunResult::Cancelled
    } else if script_status_of(stderr) == Some(NOTHING_TO_REMOVE_STATUS) {
        RunResult::NothingToRemove
    } else {
        RunResult::Failed(format!(
            "{} (exit status {}). The uninstall may be partly done; run it again or see the Sync help.",
            if stderr.is_empty() { "The uninstaller did not finish" } else { stderr },
            osascript_exit.map_or("unknown".to_string(), |c| c.to_string())
        ))
    }
}

/// The real runner: `/usr/bin/osascript -e 'do shell script ... with administrator privileges'`.
pub struct OsascriptRunner;

impl AdminRunner for OsascriptRunner {
    fn run_as_admin(&self, script: &Path) -> RunResult {
        if let Err(reason) = check_trusted(script) {
            return RunResult::Failed(reason);
        }
        match Command::new(OSASCRIPT)
            .args(osascript_args(script))
            .output()
        {
            Ok(out) if out.status.success() => RunResult::Completed,
            Ok(out) => classify_failure(
                String::from_utf8_lossy(&out.stderr).trim(),
                out.status.code(),
            ),
            Err(error) => RunResult::Failed(format!("could not start {OSASCRIPT}: {error}")),
        }
    }
}

/// The whole flow, with its two effects injected: `sign_out` is the daemon's sign-out and
/// `runner` runs the script. The sign-out is best effort (the script clears every workspace's
/// saved sign-in itself, even offline), so its failure is reported but never stops the uninstall.
/// A script that is not there is a failure before anything, the sign-out included, is done.
pub async fn perform(
    sign_out: impl Future<Output = Result<(), String>>,
    script: &Path,
    runner: &dyn AdminRunner,
) -> UninstallReport {
    if !script.is_file() {
        return UninstallReport {
            outcome: "failed",
            signed_out: false,
            sign_out_error: None,
            detail: format!("The uninstaller was not found at {}.", script.display()),
        };
    }
    let (signed_out, sign_out_error) = match sign_out.await {
        Ok(()) => (true, None),
        Err(error) => (false, Some(error)),
    };
    let (outcome, detail) = match runner.run_as_admin(script) {
        RunResult::Completed => ("removed", String::new()),
        RunResult::Cancelled => ("cancelled", String::new()),
        RunResult::NothingToRemove => ("nothing_to_remove", NOTHING_TO_REMOVE_TEXT.to_string()),
        RunResult::Failed(text) => ("failed", text),
    };
    UninstallReport {
        outcome,
        signed_out,
        sign_out_error,
        detail,
    }
}

/// [`OsascriptRunner`] on a blocking thread (the prompt can stay open for minutes).
struct BlockingRunner;

impl AdminRunner for BlockingRunner {
    fn run_as_admin(&self, script: &Path) -> RunResult {
        // `perform` is async and this is called inside it, so hand the wait to tokio's
        // blocking-aware section instead of stalling the worker.
        tokio::task::block_in_place(|| OsascriptRunner.run_as_admin(script))
    }
}

/// Where the bundled script is: next to the app's other resources.
fn script_path<R: Runtime>(app: &AppHandle<R>) -> Result<PathBuf, String> {
    app.path()
        .resource_dir()
        .map(|dir| dir.join(SCRIPT_NAME))
        .map_err(|e| format!("could not locate the app's resources: {e}"))
}

/// How long the frontend has to show the result before the app quits.
const QUIT_DELAY: std::time::Duration = std::time::Duration::from_secs(4);

/// Uninstalls NodeSpace Sync: signs out, runs the bundled script as administrator (the system
/// password prompt) and, once it completed, quits the app a moment later. Always resolves with
/// a report; the frontend asks for confirmation before calling it.
#[tauri::command]
pub async fn uninstall_sync<R: Runtime>(app: AppHandle<R>) -> Result<UninstallReport, String> {
    let script = script_path(&app)?;
    let sign_out_app = app.clone();
    // The runner blocks while the password prompt is open: keep it off the async workers.
    let report = perform(
        async move { commands::sign_out(sign_out_app).await },
        &script,
        &BlockingRunner,
    )
    .await;
    if report.should_quit() {
        tauri::async_runtime::spawn(async move {
            tokio::time::sleep(QUIT_DELAY).await;
            app.exit(0);
        });
    }
    Ok(report)
}

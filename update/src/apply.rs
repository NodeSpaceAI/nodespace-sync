//! Installing a checked update, from a process that outlives the app (`nodespace-update-helper`).
//!
//! The app hands over and quits; the helper waits for it to exit and only then touches the
//! daemon. How it ends depends on why the app quit ([`After`]): after "restart" it relaunches
//! the app; after a plain quit it starts the daemon again and opens nothing; after a quit that
//! also stopped the daemon (the tray's Quit) it installs and leaves the daemon stopped. A quit
//! because the Mac logs out or shuts down installs nothing: the app keeps the staged update and
//! installs it later.
//!
//! **Swap** (no administrator password): the installed app belongs to the person (the installer
//! gives it to whoever installed it). The helper records the swap in `journal.json` in the
//! update's directory, stops the daemon (`launchctl bootout`), exchanges the installed `Contents` with
//! the checked one in a single `renamex_np(RENAME_SWAP)` (the bundle is one whole version or the
//! other at every instant, and the old `Contents` ends up where the new one was, kept), starts
//! the daemon, and checks that the process answering is the new bundle's daemon. If that fails it
//! exchanges them back and starts the old daemon. A helper that dies in the middle leaves the
//! journal; [`recover`] (run at the app's next start) finishes the swap or undoes it. The helper
//! holds the directory's [`InstallLock`] throughout, and recovery skips a directory whose lock a
//! live helper holds.
//!
//! **Installer** (the fallback): when the swap is not allowed here or the release changes
//! something the swap cannot (outside the bundle, or the install scripts), the helper runs
//! `installer` behind the macOS administrator prompt ([`System::run_installer`]: a root-owned
//! copy of the package, checked again as root, is what gets installed), then checks that the
//! installed app is the new version, signed by the team.
//!
//! A path that installs nothing restarts the daemon (`launchctl kickstart -k`), which also ends
//! any pause the app had asked for, unless the daemon was meant to stay stopped.

use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::verify::{check_newer_than_installed, check_staged_paths, Route};
use crate::version::Version;

/// What the helper reports, written to the result file the app reads at its next start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Outcome {
    /// The new version is installed (and running, unless the daemon was meant to stay stopped).
    Installed { version: String, route: Route },
    /// Nothing was changed (the app did not exit, the installer prompt was declined or failed).
    NotInstalled { reason: String },
    /// The new version failed and the previous one was put back and started.
    RolledBack { reason: String },
    /// The new version failed and the previous one could not be put back whole.
    RollbackFailed { reason: String },
}

/// Why the app quit, which decides how the helper ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum After {
    /// The person chose "restart to update": start the daemon, relaunch the app.
    Restart,
    /// The app quit; the daemon was running: start it again, open nothing.
    Quit,
    /// The app quit and stopped the daemon (the tray's Quit): leave it stopped.
    DaemonStopped,
}

/// The steps that act on the system, so a test can play them.
pub trait System {
    /// Wait until process `pid` has exited; false when it is still running after `limit`.
    fn wait_for_exit(&self, pid: u32, limit: Duration) -> bool;
    /// Stop the daemon's launchd job and wait for its process to exit.
    fn stop_daemon(&self) -> Result<(), String>;
    /// Register and start the daemon's launchd job.
    fn start_daemon(&self) -> Result<(), String>;
    /// Restart the daemon (`kickstart -k`), registering it first when it is not loaded.
    fn restart_daemon(&self) -> Result<(), String>;
    /// Whether the daemon runs from `exe`, answers, and keeps the same process, within `limit`.
    fn daemon_healthy(&self, exe: &Path, limit: Duration) -> bool;
    /// Open the app.
    fn launch_app(&self, app: &Path) -> Result<(), String>;
    /// Install `pkg` (whose SHA-256 is `sha256`) with `installer` behind the administrator prompt.
    fn run_installer(&self, pkg: &Path, sha256: &str, version: &str) -> Result<(), String>;
    /// Whether `app` is the release `version`, signed by the team.
    fn check_bundle(&self, app: &Path, version: &str) -> Result<(), String>;
    /// The version `app`'s Info.plist declares.
    fn bundle_version(&self, app: &Path) -> Option<String>;
}

/// One install.
#[derive(Debug, Clone)]
pub struct Plan {
    /// The installed app, `/Applications/NodeSpace.app`.
    pub app: PathBuf,
    /// The checked, unpacked app of the new version.
    pub new_app: PathBuf,
    /// The checked package (for the installer route).
    pub pkg: PathBuf,
    /// Its SHA-256, checked again by the installer route as root.
    pub sha256: String,
    /// The update's directory (the journal lives here).
    pub stage: PathBuf,
    pub version: String,
    pub route: Route,
    /// The app process to wait for.
    pub app_pid: Option<u32>,
    pub after: After,
    /// How long to wait for the app to exit.
    pub exit_limit: Duration,
    /// How long the daemon has to come up healthy.
    pub health_limit: Duration,
}

/// The daemon inside a bundle, the program the launcher runs.
pub fn daemon_in(app: &Path) -> PathBuf {
    app.join("Contents/MacOS/nodespaced")
}

/// The rule the daemon's launcher applies, for one path: not a link, a directory (or a file),
/// owned by this user (or by root, where `root_ok`), and not writable by group or others.
fn launcher_ok(path: &Path, dir: bool, root_ok: bool) -> bool {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return false;
    };
    // SAFETY: geteuid has no preconditions.
    let me = unsafe { libc::geteuid() };
    let kind = if dir { meta.is_dir() } else { meta.is_file() };
    kind && (meta.uid() == me || (root_ok && meta.uid() == 0))
        && meta.permissions().mode() & 0o022 == 0
}

/// Whether this process may swap the installed `app` for `new_app`: both bundles and their
/// `Contents` are this user's own real directories that nobody else may change (the bundle
/// directory writable by this user, so its `Contents` can be exchanged), the new bundle's
/// `MacOS` and daemon pass the daemon launcher's rule (so the launcher will run the new daemon),
/// and the installed app is on the same volume as the update's directory.
pub fn swap_allowed(app: &Path, new_app: &Path, stage: &Path) -> bool {
    let same_volume = match (std::fs::symlink_metadata(app), std::fs::metadata(stage)) {
        (Ok(a), Ok(s)) => a.dev() == s.dev(),
        _ => false,
    };
    same_volume
        && launcher_ok(app, true, false)
        && writable(app)
        && launcher_ok(&app.join("Contents"), true, false)
        && launcher_ok(new_app, true, false)
        && writable(new_app)
        && launcher_ok(&new_app.join("Contents"), true, false)
        && launcher_ok(&new_app.join("Contents/MacOS"), true, true)
        && launcher_ok(&daemon_in(new_app), false, true)
}

/// Whether this process may create and remove entries in `dir`.
fn writable(dir: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let Ok(path) = std::ffi::CString::new(dir.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: a valid NUL-terminated path.
    unsafe { libc::access(path.as_ptr(), libc::W_OK | libc::X_OK) == 0 }
}

/// The route the install takes: the checked route, or the installer when the swap is not
/// allowed here.
pub fn route_for(checked: Route, app: &Path, new_app: &Path, stage: &Path) -> Route {
    match checked {
        Route::Swap if swap_allowed(app, new_app, stage) => Route::Swap,
        _ => Route::Installer,
    }
}

/// The lock a helper holds on an update's directory for as long as it installs from it
/// (`install.lock`, an `flock`). [`recover`] takes it first, so it never acts on a swap a live
/// helper is still doing; the kernel drops it when the helper exits, however it exits.
pub struct InstallLock {
    _file: std::fs::File,
}

impl InstallLock {
    /// The lock on `stage`, or None while another process holds it.
    pub fn try_take(stage: &Path) -> std::io::Result<Option<Self>> {
        use std::os::fd::AsRawFd;
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(stage.join("install.lock"))?;
        // SAFETY: a valid open descriptor.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc == 0 {
            return Ok(Some(Self { _file: file }));
        }
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EWOULDBLOCK) {
            Ok(None)
        } else {
            Err(err)
        }
    }
}

/// Run `plan` on `sys`, holding the update directory's [`InstallLock`] throughout.
pub fn apply(plan: &Plan, sys: &dyn System) -> Outcome {
    let _lock = match InstallLock::try_take(&plan.stage) {
        Ok(Some(lock)) => lock,
        // Another helper is installing this update: leave everything to it.
        Ok(None) => {
            return Outcome::NotInstalled {
                reason: "another install of this update is running".into(),
            }
        }
        Err(e) => {
            return nothing_installed(plan, sys, format!("could not lock the update: {e}"));
        }
    };
    if let Some(pid) = plan.app_pid {
        if !sys.wait_for_exit(pid, plan.exit_limit) {
            return Outcome::NotInstalled {
                reason: "the app did not quit".into(),
            };
        }
    }
    if let Err(why) = check_plan(plan, sys) {
        return nothing_installed(plan, sys, why);
    }
    let route = route_for(plan.route, &plan.app, &plan.new_app, &plan.stage);
    match route {
        Route::Installer => install_with_installer(plan, sys),
        Route::Swap => swap(plan, sys),
    }
}

/// What the helper checks for itself once the app has quit, whatever the app checked when it
/// staged the update (the installed app may have changed since, and the helper's command line is
/// only as good as the process that wrote it): the release is newer than the app installed on
/// disk, and the package and the unpacked app are the person's own, inside the update's folder.
fn check_plan(plan: &Plan, sys: &dyn System) -> Result<(), String> {
    let offered = Version::parse(&plan.version)
        .ok_or_else(|| format!("'{}' is not a release version", plan.version))?;
    check_newer_than_installed(&offered, sys.bundle_version(&plan.app).as_deref())
        .map_err(|e| e.to_string())?;
    check_staged_paths(&plan.stage, &plan.pkg, &plan.new_app).map_err(|e| e.to_string())
}

/// Nothing was installed: bring back what ran (unless the daemon is meant to stay stopped).
fn nothing_installed(plan: &Plan, sys: &dyn System, reason: String) -> Outcome {
    if plan.after != After::DaemonStopped {
        if let Err(e) = sys.restart_daemon() {
            tracing::warn!(error = %e, "the daemon could not be restarted");
        }
    }
    relaunch(plan, sys);
    Outcome::NotInstalled { reason }
}

fn relaunch(plan: &Plan, sys: &dyn System) {
    if plan.after == After::Restart {
        if let Err(e) = sys.launch_app(&plan.app) {
            tracing::warn!(error = %e, "the app could not be opened");
        }
    }
}

fn install_with_installer(plan: &Plan, sys: &dyn System) -> Outcome {
    if let Err(e) = sys.run_installer(&plan.pkg, &plan.sha256, &plan.version) {
        return nothing_installed(plan, sys, format!("the installer did not install it: {e}"));
    }
    if let Err(e) = sys.check_bundle(&plan.app, &plan.version) {
        // The installer said it finished, but the app is not the release: say so, and bring
        // back a running daemon.
        return nothing_installed(
            plan,
            sys,
            format!("the installer finished but the app is not the new version: {e}"),
        );
    }
    // The package's own scripts started the daemon.
    if plan.after == After::DaemonStopped {
        let _ = sys.stop_daemon();
    } else if !sys.daemon_healthy(&daemon_in(&plan.app), plan.health_limit) {
        let _ = sys.restart_daemon();
    }
    relaunch(plan, sys);
    Outcome::Installed {
        version: plan.version.clone(),
        route: Route::Installer,
    }
}

/// The record of a swap in progress, in the update's directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Journal {
    pub app: PathBuf,
    pub new_app: PathBuf,
    pub version: String,
    /// Whether the daemon was meant to stay stopped.
    pub daemon_stopped: bool,
}

/// The journal's file in `stage`.
pub fn journal_path(stage: &Path) -> PathBuf {
    stage.join("journal.json")
}

fn write_journal(stage: &Path, journal: &Journal) -> std::io::Result<()> {
    use std::io::Write;
    let tmp = stage.join("journal.json.tmp");
    let mut file = std::fs::File::create(&tmp)?;
    file.write_all(&serde_json::to_vec(journal)?)?;
    file.sync_all()?;
    std::fs::rename(&tmp, journal_path(stage))?;
    sync_dir(stage);
    Ok(())
}

fn sync_dir(dir: &Path) {
    if let Ok(d) = std::fs::File::open(dir) {
        let _ = d.sync_all();
    }
}

/// Exchange two directories in one step (`renamex_np` with `RENAME_SWAP`).
pub fn exchange(a: &Path, b: &Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let ca = std::ffi::CString::new(a.as_os_str().as_bytes())?;
    let cb = std::ffi::CString::new(b.as_os_str().as_bytes())?;
    // SAFETY: valid NUL-terminated paths.
    let rc = unsafe { libc::renamex_np(ca.as_ptr(), cb.as_ptr(), libc::RENAME_SWAP) };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

fn swap(plan: &Plan, sys: &dyn System) -> Outcome {
    let contents = plan.app.join("Contents");
    let new_contents = plan.new_app.join("Contents");
    if !new_contents.is_dir() {
        return nothing_installed(plan, sys, "the checked app is not there".into());
    }
    if let Err(e) = sys.check_bundle(&plan.new_app, &plan.version) {
        return nothing_installed(plan, sys, format!("the checked app changed: {e}"));
    }
    // The journal goes first: a helper that dies after stopping the daemon leaves it, and the
    // recovery starts the daemon again.
    let journal = Journal {
        app: plan.app.clone(),
        new_app: plan.new_app.clone(),
        version: plan.version.clone(),
        daemon_stopped: plan.after == After::DaemonStopped,
    };
    if let Err(e) = write_journal(&plan.stage, &journal) {
        return nothing_installed(plan, sys, format!("could not record the swap: {e}"));
    }
    if let Err(e) = sys.stop_daemon() {
        let _ = std::fs::remove_file(journal_path(&plan.stage));
        return nothing_installed(plan, sys, format!("the daemon did not stop: {e}"));
    }
    if let Err(e) = exchange(&contents, &new_contents) {
        let _ = std::fs::remove_file(journal_path(&plan.stage));
        return nothing_installed(plan, sys, format!("could not swap the app: {e}"));
    }
    sync_dir(&plan.app);
    touch(&plan.app);
    let outcome = finish_swap(&journal, &plan.stage, plan.health_limit, sys);
    if matches!(
        outcome,
        Outcome::Installed { .. } | Outcome::RolledBack { .. }
    ) {
        relaunch(plan, sys);
    }
    outcome
}

/// The new `Contents` is in place: start the daemon and check it, or exchange back. Removes the
/// journal once the bundle is whole again.
fn finish_swap(
    journal: &Journal,
    stage: &Path,
    health_limit: Duration,
    sys: &dyn System,
) -> Outcome {
    let installed = Outcome::Installed {
        version: journal.version.clone(),
        route: Route::Swap,
    };
    if journal.daemon_stopped {
        let _ = std::fs::remove_file(journal_path(stage));
        return installed;
    }
    let failure = match sys.start_daemon() {
        Err(e) => Some(format!("the new daemon did not start: {e}")),
        Ok(()) if !sys.daemon_healthy(&daemon_in(&journal.app), health_limit) => {
            Some("the new daemon did not answer".into())
        }
        Ok(()) => None,
    };
    let outcome = match failure {
        None => installed,
        Some(reason) => put_back(journal, health_limit, sys, reason),
    };
    let _ = std::fs::remove_file(journal_path(stage));
    outcome
}

/// Exchange the `Contents` back (the failed new one returns to where it was unpacked), start the
/// daemon and check it.
fn put_back(
    journal: &Journal,
    health_limit: Duration,
    sys: &dyn System,
    reason: String,
) -> Outcome {
    let _ = sys.stop_daemon();
    let restored = exchange(
        &journal.app.join("Contents"),
        &journal.new_app.join("Contents"),
    );
    sync_dir(&journal.app);
    touch(&journal.app);
    if let Err(e) = restored {
        let _ = sys.restart_daemon();
        return Outcome::RollbackFailed {
            reason: format!("{reason}; the previous version could not be put back: {e}"),
        };
    }
    let started =
        sys.start_daemon().is_ok() && sys.daemon_healthy(&daemon_in(&journal.app), health_limit);
    if started {
        Outcome::RolledBack { reason }
    } else {
        Outcome::RollbackFailed {
            reason: format!("{reason}; the previous version is back but its daemon did not answer"),
        }
    }
}

/// At the app's start: finish or undo a swap a helper left half done (its journal is still in an
/// update's directory under `updates_dir`). When the installed app is the journal's version the
/// swap happened: the daemon is started and checked, and exchanged back if it does not answer.
/// Otherwise nothing was swapped: the daemon is started. Returns what each recovery ended in.
pub fn recover(updates_dir: &Path, health_limit: Duration, sys: &dyn System) -> Vec<Outcome> {
    let Ok(entries) = std::fs::read_dir(updates_dir) else {
        return Vec::new();
    };
    let mut outcomes = Vec::new();
    for stage in entries.filter_map(Result::ok).map(|e| e.path()) {
        let path = journal_path(&stage);
        if !path.exists() {
            continue;
        }
        // A live helper holds the lock: the swap is its to finish.
        let _lock = match InstallLock::try_take(&stage) {
            Ok(Some(lock)) => lock,
            Ok(None) => continue,
            Err(e) => {
                tracing::warn!(stage = %stage.display(), error = %e, "an interrupted update could not be locked");
                continue;
            }
        };
        let Ok(bytes) = std::fs::read(&path) else {
            continue;
        };
        let Ok(journal) = serde_json::from_slice::<Journal>(&bytes) else {
            let _ = std::fs::remove_file(&path);
            continue;
        };
        let swapped = sys.bundle_version(&journal.app).as_deref() == Some(journal.version.as_str());
        let outcome = if swapped {
            finish_swap(&journal, &stage, health_limit, sys)
        } else {
            let _ = std::fs::remove_file(&path);
            // The helper may have died before or after it stopped the daemon: restart it either
            // way (registering it when it is not loaded).
            if !journal.daemon_stopped {
                let _ = sys.restart_daemon();
            }
            Outcome::NotInstalled {
                reason: "the install was interrupted before the app was swapped".into(),
            }
        };
        outcomes.push(outcome);
    }
    outcomes
}

/// At the daemon's start: drop each swap journal whose swap did not happen, when no live helper
/// holds it. The installed bundle is then still the previous version, which is the daemon that is
/// starting, so there is nothing to finish or undo. A journal whose swap happened (the installed
/// bundle is the journal's version), one that cannot be read, and one whose installed version
/// cannot be read are left to the app's next start: [`recover`] checks the new daemon's health
/// and puts the previous version back when it does not answer, which this daemon, having only
/// reached its start, cannot vouch for. `bundle_version` reads an installed bundle's version.
/// Returns the versions dropped.
pub fn settle_at_daemon_start(
    updates_dir: &Path,
    bundle_version: &dyn Fn(&Path) -> Option<String>,
) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(updates_dir) else {
        return Vec::new();
    };
    let mut settled = Vec::new();
    for stage in entries.filter_map(Result::ok).map(|e| e.path()) {
        let path = journal_path(&stage);
        if !path.exists() {
            continue;
        }
        // A live helper is still swapping (and started this daemon to check it).
        let Ok(Some(_lock)) = InstallLock::try_take(&stage) else {
            continue;
        };
        let Some(journal) = std::fs::read(&path)
            .ok()
            .and_then(|b| serde_json::from_slice::<Journal>(&b).ok())
        else {
            continue;
        };
        match bundle_version(&journal.app) {
            Some(installed) if installed != journal.version => {}
            _ => continue,
        }
        if std::fs::remove_file(&path).is_ok() {
            settled.push(journal.version);
        }
    }
    settled
}

/// Update the bundle directory's times, so Launch Services reads the new Info.plist.
fn touch(app: &Path) {
    use std::os::unix::ffi::OsStrExt;
    if let Ok(path) = std::ffi::CString::new(app.as_os_str().as_bytes()) {
        // SAFETY: a valid NUL-terminated path; a null times pointer means "now".
        unsafe {
            libc::utimes(path.as_ptr(), std::ptr::null());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    /// A system that records each step and fails the ones a test names.
    #[derive(Default)]
    struct Fake {
        calls: RefCell<Vec<String>>,
        app_stays: bool,
        stop_fails: bool,
        /// Start attempts that fail, from the first.
        start_fails: RefCell<u32>,
        /// Health checks that fail, from the first.
        unhealthy: RefCell<u32>,
        installer_fails: bool,
        /// A successful installer leaves the app at the version it was given.
        installer_installs: bool,
        /// The bundle check fails for every app.
        bundle_bad: bool,
        /// The daemon file in the bundle at each start (what launchd would run).
        started_with: RefCell<Vec<String>>,
        app: PathBuf,
    }

    impl System for Fake {
        fn wait_for_exit(&self, pid: u32, _: Duration) -> bool {
            self.calls.borrow_mut().push(format!("wait {pid}"));
            !self.app_stays
        }
        fn stop_daemon(&self) -> Result<(), String> {
            self.calls.borrow_mut().push("stop".into());
            if self.stop_fails {
                Err("bootout failed".into())
            } else {
                Ok(())
            }
        }
        fn start_daemon(&self) -> Result<(), String> {
            self.calls.borrow_mut().push("start".into());
            self.started_with
                .borrow_mut()
                .push(std::fs::read_to_string(daemon_in(&self.app)).unwrap_or_default());
            let mut n = self.start_fails.borrow_mut();
            if *n > 0 {
                *n -= 1;
                Err("bootstrap failed".into())
            } else {
                Ok(())
            }
        }
        fn restart_daemon(&self) -> Result<(), String> {
            self.calls.borrow_mut().push("kickstart".into());
            Ok(())
        }
        fn daemon_healthy(&self, exe: &Path, _: Duration) -> bool {
            assert_eq!(
                exe,
                daemon_in(&self.app),
                "health asks for the bundle's daemon"
            );
            self.calls.borrow_mut().push("health".into());
            let mut n = self.unhealthy.borrow_mut();
            if *n > 0 {
                *n -= 1;
                false
            } else {
                true
            }
        }
        fn launch_app(&self, app: &Path) -> Result<(), String> {
            self.calls.borrow_mut().push(format!(
                "launch {}",
                app.file_name().unwrap().to_string_lossy()
            ));
            Ok(())
        }
        fn run_installer(&self, pkg: &Path, sha256: &str, version: &str) -> Result<(), String> {
            self.calls.borrow_mut().push(format!(
                "installer {} {sha256} {version}",
                pkg.file_name().unwrap().to_string_lossy()
            ));
            if self.installer_fails {
                Err("declined".into())
            } else {
                if self.installer_installs {
                    std::fs::write(self.app.join("Contents/version"), version).unwrap();
                }
                Ok(())
            }
        }
        fn check_bundle(&self, app: &Path, version: &str) -> Result<(), String> {
            self.calls.borrow_mut().push(format!(
                "check {}",
                app.parent().unwrap().file_name().unwrap().to_string_lossy()
            ));
            if self.bundle_bad || self.bundle_version(app).as_deref() != Some(version) {
                Err("not the release".into())
            } else {
                Ok(())
            }
        }
        fn bundle_version(&self, app: &Path) -> Option<String> {
            std::fs::read_to_string(app.join("Contents/version")).ok()
        }
    }

    struct Setup {
        _dir: tempfile::TempDir,
        plan: Plan,
    }

    fn bundle(app: &Path, daemon: &str, version: &str) {
        std::fs::create_dir_all(app.join("Contents/MacOS")).unwrap();
        std::fs::write(daemon_in(app), daemon).unwrap();
        std::fs::write(app.join("Contents/version"), version).unwrap();
    }

    fn setup(route: Route, after: After) -> Setup {
        let dir = tempfile::tempdir().unwrap();
        let app = dir.path().join("Applications/NodeSpace.app");
        bundle(&app, "old daemon", "0.1.20");
        let stage = dir.path().join("updates/0.1.21");
        let new_app = stage.join("expanded/c.pkg/Payload/Applications/NodeSpace.app");
        bundle(&new_app, "new daemon", "0.1.21");
        let pkg = stage.join("NodeSpace-Sync.pkg");
        std::fs::write(&pkg, "pkg").unwrap();
        Setup {
            plan: Plan {
                app,
                new_app,
                pkg,
                sha256: "ab".repeat(32),
                stage,
                version: "0.1.21".into(),
                route,
                app_pid: Some(4242),
                after,
                exit_limit: Duration::from_secs(1),
                health_limit: Duration::from_secs(1),
            },
            _dir: dir,
        }
    }

    fn fake(s: &Setup) -> Fake {
        Fake {
            app: s.plan.app.clone(),
            ..Default::default()
        }
    }

    fn daemon_of(app: &Path) -> String {
        std::fs::read_to_string(daemon_in(app)).unwrap()
    }

    fn installed(route: Route) -> Outcome {
        Outcome::Installed {
            version: "0.1.21".into(),
            route,
        }
    }

    #[test]
    fn a_restart_swaps_starts_the_new_daemon_checks_it_and_relaunches() {
        let s = setup(Route::Swap, After::Restart);
        let sys = fake(&s);
        assert_eq!(apply(&s.plan, &sys), installed(Route::Swap));
        assert_eq!(
            *sys.calls.borrow(),
            vec![
                "wait 4242",
                "check Applications",
                "stop",
                "start",
                "health",
                "launch NodeSpace.app"
            ]
        );
        assert_eq!(daemon_of(&s.plan.app), "new daemon");
        assert_eq!(*sys.started_with.borrow(), vec!["new daemon"]);
        // The old version is kept where the new one was unpacked; no journal is left.
        assert_eq!(daemon_of(&s.plan.new_app), "old daemon");
        assert!(!journal_path(&s.plan.stage).exists());
    }

    #[test]
    fn a_plain_quit_installs_and_starts_the_daemon_but_opens_nothing() {
        let s = setup(Route::Swap, After::Quit);
        let sys = fake(&s);
        assert_eq!(apply(&s.plan, &sys), installed(Route::Swap));
        assert_eq!(
            *sys.calls.borrow(),
            vec!["wait 4242", "check Applications", "stop", "start", "health"]
        );
    }

    #[test]
    fn a_quit_that_stopped_the_daemon_installs_and_leaves_it_stopped() {
        let s = setup(Route::Swap, After::DaemonStopped);
        let sys = fake(&s);
        assert_eq!(apply(&s.plan, &sys), installed(Route::Swap));
        assert_eq!(
            *sys.calls.borrow(),
            vec!["wait 4242", "check Applications", "stop"]
        );
        assert_eq!(daemon_of(&s.plan.app), "new daemon");
        assert!(!journal_path(&s.plan.stage).exists());
    }

    #[test]
    fn an_unhealthy_new_daemon_puts_the_old_version_back_and_running() {
        let s = setup(Route::Swap, After::Restart);
        let sys = fake(&s);
        *sys.unhealthy.borrow_mut() = 1;
        let outcome = apply(&s.plan, &sys);
        assert!(matches!(outcome, Outcome::RolledBack { .. }), "{outcome:?}");
        assert_eq!(daemon_of(&s.plan.app), "old daemon");
        assert_eq!(daemon_of(&s.plan.new_app), "new daemon");
        assert_eq!(*sys.started_with.borrow(), vec!["new daemon", "old daemon"]);
        assert_eq!(
            *sys.calls.borrow(),
            vec![
                "wait 4242",
                "check Applications",
                "stop",
                "start",
                "health",
                "stop",
                "start",
                "health",
                "launch NodeSpace.app"
            ]
        );
        assert!(!journal_path(&s.plan.stage).exists());
    }

    #[test]
    fn a_new_daemon_that_does_not_start_is_rolled_back() {
        let s = setup(Route::Swap, After::Quit);
        let sys = fake(&s);
        *sys.start_fails.borrow_mut() = 1;
        assert!(matches!(apply(&s.plan, &sys), Outcome::RolledBack { .. }));
        assert_eq!(daemon_of(&s.plan.app), "old daemon");
    }

    #[test]
    fn a_rollback_whose_daemon_does_not_answer_says_so() {
        let s = setup(Route::Swap, After::Quit);
        let sys = fake(&s);
        *sys.unhealthy.borrow_mut() = 2;
        assert!(matches!(
            apply(&s.plan, &sys),
            Outcome::RollbackFailed { .. }
        ));
        assert_eq!(
            daemon_of(&s.plan.app),
            "old daemon",
            "the files are back either way"
        );
    }

    #[test]
    fn a_checked_app_that_changed_since_is_not_installed_and_the_daemon_restarts() {
        let s = setup(Route::Swap, After::Restart);
        let sys = Fake {
            bundle_bad: true,
            ..fake(&s)
        };
        assert!(matches!(apply(&s.plan, &sys), Outcome::NotInstalled { .. }));
        assert_eq!(
            *sys.calls.borrow(),
            vec![
                "wait 4242",
                "check Applications",
                "kickstart",
                "launch NodeSpace.app"
            ]
        );
        assert_eq!(daemon_of(&s.plan.app), "old daemon");
    }

    #[test]
    fn an_app_that_does_not_quit_changes_nothing() {
        let s = setup(Route::Swap, After::Restart);
        let sys = Fake {
            app_stays: true,
            ..fake(&s)
        };
        assert!(matches!(apply(&s.plan, &sys), Outcome::NotInstalled { .. }));
        assert_eq!(*sys.calls.borrow(), vec!["wait 4242"]);
        assert_eq!(daemon_of(&s.plan.app), "old daemon");
    }

    #[test]
    fn a_daemon_that_does_not_stop_changes_nothing_and_is_restarted_unless_meant_to_stay_stopped() {
        let s = setup(Route::Swap, After::Quit);
        let sys = Fake {
            stop_fails: true,
            ..fake(&s)
        };
        assert!(matches!(apply(&s.plan, &sys), Outcome::NotInstalled { .. }));
        assert_eq!(daemon_of(&s.plan.app), "old daemon");
        assert_eq!(
            *sys.calls.borrow(),
            vec!["wait 4242", "check Applications", "stop", "kickstart"]
        );
        let s = setup(Route::Swap, After::DaemonStopped);
        let sys = Fake {
            stop_fails: true,
            ..fake(&s)
        };
        assert!(matches!(apply(&s.plan, &sys), Outcome::NotInstalled { .. }));
        assert_eq!(
            *sys.calls.borrow(),
            vec!["wait 4242", "check Applications", "stop"]
        );
    }

    #[test]
    fn the_installer_route_installs_the_checked_package_then_checks_the_result() {
        let s = setup(Route::Installer, After::Restart);
        let sys = Fake {
            installer_installs: true,
            ..fake(&s)
        };
        assert_eq!(apply(&s.plan, &sys), installed(Route::Installer));
        assert_eq!(
            *sys.calls.borrow(),
            vec![
                "wait 4242",
                format!("installer NodeSpace-Sync.pkg {} 0.1.21", "ab".repeat(32)).as_str(),
                "check Applications",
                "health",
                "launch NodeSpace.app"
            ]
        );
    }

    #[test]
    fn an_installer_that_leaves_another_version_is_not_reported_installed() {
        let s = setup(Route::Installer, After::Quit);
        let sys = fake(&s);
        let outcome = apply(&s.plan, &sys);
        assert!(
            matches!(outcome, Outcome::NotInstalled { .. }),
            "{outcome:?}"
        );
        assert!(sys.calls.borrow().contains(&"kickstart".to_string()));
    }

    #[test]
    fn the_installer_route_leaves_a_stopped_daemon_stopped() {
        let s = setup(Route::Installer, After::DaemonStopped);
        let sys = Fake {
            installer_installs: true,
            ..fake(&s)
        };
        assert_eq!(apply(&s.plan, &sys), installed(Route::Installer));
        let calls = sys.calls.borrow();
        assert_eq!(calls.last().map(String::as_str), Some("stop"));
        assert!(!calls
            .iter()
            .any(|c| c == "health" || c == "kickstart" || c.starts_with("launch")));
    }

    #[test]
    fn a_declined_password_prompt_installs_nothing_and_restarts_what_ran() {
        let s = setup(Route::Installer, After::Restart);
        let sys = Fake {
            installer_fails: true,
            ..fake(&s)
        };
        assert!(matches!(apply(&s.plan, &sys), Outcome::NotInstalled { .. }));
        let calls = sys.calls.borrow();
        assert_eq!(
            calls[calls.len() - 2..],
            ["kickstart", "launch NodeSpace.app"]
        );
    }

    #[test]
    fn a_swap_that_is_not_allowed_here_takes_the_installer() {
        let s = setup(Route::Swap, After::Quit);
        // The installed app is a symlink to a bundle elsewhere.
        let real = s.plan.app.with_file_name("Real.app");
        std::fs::rename(&s.plan.app, &real).unwrap();
        std::os::unix::fs::symlink(&real, &s.plan.app).unwrap();
        assert!(!swap_allowed(&s.plan.app, &s.plan.new_app, &s.plan.stage));
        let sys = fake(&s);
        apply(&s.plan, &sys);
        assert!(sys
            .calls
            .borrow()
            .iter()
            .any(|c| c.starts_with("installer")));
    }

    fn chmod(p: &Path, mode: u32) {
        std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    #[test]
    fn the_swap_follows_the_launchers_rule() {
        let s = setup(Route::Swap, After::Quit);
        let (app, new_app, stage) = (&s.plan.app, &s.plan.new_app, &s.plan.stage);
        assert!(swap_allowed(app, new_app, stage));
        assert!(!swap_allowed(
            &app.with_file_name("Missing.app"),
            new_app,
            stage
        ));
        // A bundle this user may not write.
        chmod(app, 0o555);
        let allowed = swap_allowed(app, new_app, stage);
        chmod(app, 0o755);
        assert!(!allowed);
        // Anything the launcher would refuse: writable by others, anywhere on the way.
        for p in [
            app.clone(),
            app.join("Contents"),
            new_app.clone(),
            new_app.join("Contents"),
            new_app.join("Contents/MacOS"),
        ] {
            chmod(&p, 0o775);
            let allowed = swap_allowed(app, new_app, stage);
            chmod(&p, 0o755);
            assert!(!allowed, "{} writable by the group", p.display());
        }
        chmod(&daemon_in(new_app), 0o757);
        let allowed = swap_allowed(app, new_app, stage);
        chmod(&daemon_in(new_app), 0o755);
        assert!(!allowed, "a daemon others can change");
        // A daemon that is a link.
        let daemon = daemon_in(new_app);
        std::fs::rename(&daemon, daemon.with_file_name("real")).unwrap();
        std::os::unix::fs::symlink("real", &daemon).unwrap();
        assert!(!swap_allowed(app, new_app, stage));
        // A bundle owned by root (the layout before the installer gave the app to the person).
        assert!(!swap_allowed(
            Path::new("/System/Applications/Calculator.app"),
            new_app,
            stage
        ));
    }

    #[test]
    fn exchange_swaps_two_directories_in_one_step() {
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = (dir.path().join("a"), dir.path().join("b"));
        std::fs::create_dir_all(&a).unwrap();
        std::fs::create_dir_all(&b).unwrap();
        std::fs::write(a.join("f"), "A").unwrap();
        std::fs::write(b.join("f"), "B").unwrap();
        exchange(&a, &b).unwrap();
        assert_eq!(std::fs::read_to_string(a.join("f")).unwrap(), "B");
        assert_eq!(std::fs::read_to_string(b.join("f")).unwrap(), "A");
        assert!(exchange(&a, &dir.path().join("missing")).is_err());
    }

    fn journal_of(s: &Setup, daemon_stopped: bool) -> Journal {
        Journal {
            app: s.plan.app.clone(),
            new_app: s.plan.new_app.clone(),
            version: "0.1.21".into(),
            daemon_stopped,
        }
    }

    #[test]
    fn a_swap_interrupted_after_the_exchange_is_finished_at_the_next_start() {
        let s = setup(Route::Swap, After::Quit);
        write_journal(&s.plan.stage, &journal_of(&s, false)).unwrap();
        exchange(
            &s.plan.app.join("Contents"),
            &s.plan.new_app.join("Contents"),
        )
        .unwrap();
        let sys = fake(&s);
        let updates = s.plan.stage.parent().unwrap();
        assert_eq!(
            recover(updates, Duration::from_secs(1), &sys),
            vec![installed(Route::Swap)]
        );
        assert_eq!(*sys.calls.borrow(), vec!["start", "health"]);
        assert!(!journal_path(&s.plan.stage).exists());
        assert!(
            recover(updates, Duration::from_secs(1), &sys).is_empty(),
            "once"
        );
    }

    #[test]
    fn an_interrupted_swap_whose_daemon_does_not_answer_is_undone() {
        let s = setup(Route::Swap, After::Quit);
        write_journal(&s.plan.stage, &journal_of(&s, false)).unwrap();
        exchange(
            &s.plan.app.join("Contents"),
            &s.plan.new_app.join("Contents"),
        )
        .unwrap();
        let sys = fake(&s);
        *sys.unhealthy.borrow_mut() = 1;
        let out = recover(s.plan.stage.parent().unwrap(), Duration::from_secs(1), &sys);
        assert!(
            matches!(out.as_slice(), [Outcome::RolledBack { .. }]),
            "{out:?}"
        );
        assert_eq!(daemon_of(&s.plan.app), "old daemon");
    }

    #[test]
    fn a_swap_interrupted_before_the_exchange_only_starts_the_daemon() {
        let s = setup(Route::Swap, After::Quit);
        write_journal(&s.plan.stage, &journal_of(&s, false)).unwrap();
        let sys = fake(&s);
        let out = recover(s.plan.stage.parent().unwrap(), Duration::from_secs(1), &sys);
        assert!(
            matches!(out.as_slice(), [Outcome::NotInstalled { .. }]),
            "{out:?}"
        );
        assert_eq!(*sys.calls.borrow(), vec!["kickstart"]);
        assert_eq!(daemon_of(&s.plan.app), "old daemon");
        assert!(!journal_path(&s.plan.stage).exists());
        // Meant to stay stopped: nothing is started.
        write_journal(&s.plan.stage, &journal_of(&s, true)).unwrap();
        let sys = fake(&s);
        recover(s.plan.stage.parent().unwrap(), Duration::from_secs(1), &sys);
        assert!(sys.calls.borrow().is_empty());
    }

    #[test]
    fn recovery_leaves_alone_a_swap_a_live_helper_is_doing() {
        let s = setup(Route::Swap, After::Quit);
        write_journal(&s.plan.stage, &journal_of(&s, false)).unwrap();
        exchange(
            &s.plan.app.join("Contents"),
            &s.plan.new_app.join("Contents"),
        )
        .unwrap();
        let updates = s.plan.stage.parent().unwrap();
        // The helper (here: this test) holds the lock.
        let held = InstallLock::try_take(&s.plan.stage).unwrap().unwrap();
        let sys = fake(&s);
        *sys.unhealthy.borrow_mut() = 1;
        assert!(recover(updates, Duration::from_secs(1), &sys).is_empty());
        assert!(sys.calls.borrow().is_empty());
        assert_eq!(daemon_of(&s.plan.app), "new daemon");
        assert!(journal_path(&s.plan.stage).exists());
        // A second helper for the same update leaves it to the first, touching nothing.
        let sys = fake(&s);
        assert_eq!(
            apply(&s.plan, &sys),
            Outcome::NotInstalled {
                reason: "another install of this update is running".into()
            }
        );
        assert!(sys.calls.borrow().is_empty());
        // Another update's interrupted swap, beside the locked one, is still recovered.
        let other = updates.join("0.1.19");
        std::fs::create_dir_all(&other).unwrap();
        let mut stale = journal_of(&s, false);
        stale.version = "0.1.19".into();
        write_journal(&other, &stale).unwrap();
        let sys = fake(&s);
        let out = recover(updates, Duration::from_secs(1), &sys);
        assert!(
            matches!(out.as_slice(), [Outcome::NotInstalled { .. }]),
            "{out:?}"
        );
        assert!(!journal_path(&other).exists());
        assert!(journal_path(&s.plan.stage).exists());
        // Once the helper is gone, recovery acts.
        drop(held);
        let sys = fake(&s);
        assert_eq!(
            recover(updates, Duration::from_secs(1), &sys),
            vec![installed(Route::Swap)]
        );
    }

    #[test]
    fn the_swap_is_recorded_before_the_daemon_is_stopped() {
        let s = setup(Route::Swap, After::Quit);
        let journal = journal_path(&s.plan.stage);
        let seen = RefCell::new(None);
        struct Watch<'a> {
            inner: Fake,
            journal: &'a Path,
            seen: &'a RefCell<Option<bool>>,
        }
        impl System for Watch<'_> {
            fn wait_for_exit(&self, pid: u32, l: Duration) -> bool {
                self.inner.wait_for_exit(pid, l)
            }
            fn stop_daemon(&self) -> Result<(), String> {
                self.seen.borrow_mut().get_or_insert(self.journal.exists());
                self.inner.stop_daemon()
            }
            fn start_daemon(&self) -> Result<(), String> {
                self.inner.start_daemon()
            }
            fn restart_daemon(&self) -> Result<(), String> {
                self.inner.restart_daemon()
            }
            fn daemon_healthy(&self, exe: &Path, l: Duration) -> bool {
                self.inner.daemon_healthy(exe, l)
            }
            fn launch_app(&self, app: &Path) -> Result<(), String> {
                self.inner.launch_app(app)
            }
            fn run_installer(&self, p: &Path, h: &str, v: &str) -> Result<(), String> {
                self.inner.run_installer(p, h, v)
            }
            fn check_bundle(&self, app: &Path, v: &str) -> Result<(), String> {
                self.inner.check_bundle(app, v)
            }
            fn bundle_version(&self, app: &Path) -> Option<String> {
                self.inner.bundle_version(app)
            }
        }
        let sys = Watch {
            inner: fake(&s),
            journal: &journal,
            seen: &seen,
        };
        assert_eq!(apply(&s.plan, &sys), installed(Route::Swap));
        assert_eq!(*seen.borrow(), Some(true));
        assert!(!journal.exists());
        // A daemon that does not stop: the journal is removed again.
        let s = setup(Route::Swap, After::Quit);
        let sys = Fake {
            stop_fails: true,
            ..fake(&s)
        };
        apply(&s.plan, &sys);
        assert!(!journal_path(&s.plan.stage).exists());
    }

    #[test]
    fn the_daemons_start_drops_a_journal_whose_swap_did_not_happen_and_no_helper_holds() {
        let s = setup(Route::Swap, After::Quit);
        let updates = s.plan.stage.parent().unwrap();
        let sys = fake(&s);
        let version = |app: &Path| sys.bundle_version(app);
        write_journal(&s.plan.stage, &journal_of(&s, false)).unwrap();
        let held = InstallLock::try_take(&s.plan.stage).unwrap().unwrap();
        assert!(settle_at_daemon_start(updates, &version).is_empty());
        assert!(journal_path(&s.plan.stage).exists());
        drop(held);
        assert_eq!(
            settle_at_daemon_start(updates, &version),
            vec!["0.1.21".to_string()]
        );
        assert!(!journal_path(&s.plan.stage).exists());
        assert!(settle_at_daemon_start(updates, &version).is_empty());
        assert!(settle_at_daemon_start(&updates.join("missing"), &version).is_empty());
        // An installed version it cannot read, or a journal it cannot read: left to the app.
        write_journal(&s.plan.stage, &journal_of(&s, false)).unwrap();
        assert!(settle_at_daemon_start(updates, &|_: &Path| None).is_empty());
        assert!(journal_path(&s.plan.stage).exists());
        std::fs::write(journal_path(&s.plan.stage), "not json").unwrap();
        assert!(settle_at_daemon_start(updates, &version).is_empty());
        assert!(journal_path(&s.plan.stage).exists());
    }

    /// A helper killed right after the exchange: the new daemon's start leaves the journal, and
    /// the app's next start checks the new daemon and keeps it or puts the previous version back.
    #[test]
    fn a_swap_that_happened_is_left_by_the_daemon_for_the_apps_health_checked_recovery() {
        for healthy in [true, false] {
            let s = setup(Route::Swap, After::Quit);
            let updates = s.plan.stage.parent().unwrap();
            write_journal(&s.plan.stage, &journal_of(&s, false)).unwrap();
            exchange(
                &s.plan.app.join("Contents"),
                &s.plan.new_app.join("Contents"),
            )
            .unwrap();
            let sys = fake(&s);
            assert!(
                settle_at_daemon_start(updates, &|app: &Path| sys.bundle_version(app)).is_empty()
            );
            assert!(journal_path(&s.plan.stage).exists(), "left for the app");
            assert!(sys.calls.borrow().is_empty());
            if !healthy {
                *sys.unhealthy.borrow_mut() = 1;
            }
            let out = recover(updates, Duration::from_secs(1), &sys);
            if healthy {
                assert_eq!(out, vec![installed(Route::Swap)]);
                assert_eq!(daemon_of(&s.plan.app), "new daemon");
            } else {
                assert!(
                    matches!(out.as_slice(), [Outcome::RolledBack { .. }]),
                    "{out:?}"
                );
                assert_eq!(daemon_of(&s.plan.app), "old daemon");
            }
            assert!(!journal_path(&s.plan.stage).exists());
        }
    }

    #[test]
    fn the_outcome_is_written_for_the_app_to_read() {
        let o = installed(Route::Swap);
        let text = serde_json::to_string(&o).unwrap();
        assert_eq!(
            text,
            r#"{"outcome":"installed","version":"0.1.21","route":"swap"}"#
        );
        assert_eq!(serde_json::from_str::<Outcome>(&text).unwrap(), o);
    }

    #[test]
    fn an_update_that_is_not_newer_than_the_installed_bundle_installs_nothing() {
        for (installed_now, route) in [
            ("0.1.21", Route::Swap),
            ("0.1.22", Route::Swap),
            ("0.1.21", Route::Installer),
        ] {
            let s = setup(route, After::Restart);
            std::fs::write(s.plan.app.join("Contents/version"), installed_now).unwrap();
            let sys = fake(&s);
            let outcome = apply(&s.plan, &sys);
            assert!(
                matches!(&outcome, Outcome::NotInstalled { reason } if reason.contains("not newer")),
                "{outcome:?}"
            );
            // Nothing was stopped or swapped; what ran is brought back.
            assert_eq!(
                *sys.calls.borrow(),
                vec!["wait 4242", "kickstart", "launch NodeSpace.app"]
            );
            assert_eq!(daemon_of(&s.plan.app), "old daemon");
            assert_eq!(daemon_of(&s.plan.new_app), "new daemon");
        }
    }

    #[test]
    fn a_package_or_app_that_is_a_link_is_not_installed() {
        for which in ["pkg", "new_app"] {
            let mut s = setup(Route::Installer, After::Quit);
            let elsewhere = s._dir.path().join("elsewhere");
            if which == "pkg" {
                std::fs::write(&elsewhere, "pkg").unwrap();
                std::fs::remove_file(&s.plan.pkg).unwrap();
                std::os::unix::fs::symlink(&elsewhere, &s.plan.pkg).unwrap();
            } else {
                bundle(&elsewhere, "new daemon", "0.1.21");
                let moved = s.plan.new_app.clone();
                std::fs::remove_dir_all(&moved).unwrap();
                std::os::unix::fs::symlink(&elsewhere, &moved).unwrap();
                s.plan.new_app = moved;
            }
            let sys = Fake {
                installer_installs: true,
                ..fake(&s)
            };
            let outcome = apply(&s.plan, &sys);
            assert!(
                matches!(&outcome, Outcome::NotInstalled { reason } if reason.contains("updates folder")),
                "{which}: {outcome:?}"
            );
            assert!(
                !sys.calls
                    .borrow()
                    .iter()
                    .any(|c| c.starts_with("installer")),
                "{which}: the installer ran"
            );
            assert_eq!(daemon_of(&s.plan.app), "old daemon");
        }
    }
}

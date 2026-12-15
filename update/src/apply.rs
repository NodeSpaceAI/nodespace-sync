//! Installing a checked update, from a process that outlives the app (`nodespace-update-helper`).
//!
//! **Swap** (no administrator password): the installed app belongs to the person (the
//! installer gives it to whoever installed it), so its `Contents` can be renamed. The helper
//! waits for the app to exit, stops the daemon (`launchctl bootout`), moves the installed
//! `Contents` aside into the update's directory (kept, not deleted), moves the checked bundle's
//! `Contents` in, starts the daemon (`launchctl bootstrap` of the registration in effect), checks
//! that it runs and answers on its socket, and relaunches the app. If any step after the daemon
//! stopped fails, it puts the old `Contents` back, starts the daemon and relaunches the old app.
//! Renaming within one volume is atomic, so the bundle is always one whole version or the other.
//! The daemon runs from inside the bundle (`/usr/local/bin/nodespaced` is a root-owned launcher
//! that starts the bundle's daemon for the bundle's owner), so the swap replaces it too.
//!
//! **Installer** (the fallback): when the swap is not allowed (the app is not the person's, or
//! is a symlink, or is on another volume than the update's directory) or the release changes
//! something outside the bundle, the helper runs `installer` behind the macOS administrator
//! prompt, then relaunches the app. The package's own scripts stop and start the daemon.
//!
//! Before either, the app has asked the daemon to finish the push in progress and stop syncing
//! (`PrepareForUpdate`).

use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::verify::Route;

/// What the helper reports, written to the result file the app reads at its next start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Outcome {
    /// The new version is installed and running.
    Installed { version: String, route: Route },
    /// Nothing was changed (the app did not exit, the installer prompt was declined or failed).
    NotInstalled { reason: String },
    /// The new version failed and the previous one was put back and started.
    RolledBack { reason: String },
    /// The new version failed and the previous one could not be put back whole.
    RollbackFailed { reason: String },
}

/// The steps that act on the system, so a test can play them.
pub trait System {
    /// Wait until process `pid` has exited; false when it is still running after `limit`.
    fn wait_for_exit(&self, pid: u32, limit: Duration) -> bool;
    /// Stop the daemon's launchd job and wait for its process to exit.
    fn stop_daemon(&self) -> Result<(), String>;
    /// Register and start the daemon's launchd job.
    fn start_daemon(&self) -> Result<(), String>;
    /// Whether the daemon runs and answers within `limit`.
    fn daemon_healthy(&self, limit: Duration) -> bool;
    /// Open the app.
    fn launch_app(&self, app: &Path) -> Result<(), String>;
    /// Run `installer -pkg <pkg> -target /` behind the administrator prompt.
    fn run_installer(&self, pkg: &Path) -> Result<(), String>;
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
    /// The update's directory, where the old `Contents` is kept.
    pub stage: PathBuf,
    pub version: String,
    pub route: Route,
    /// The app process to wait for.
    pub app_pid: Option<u32>,
    /// How long to wait for the app to exit.
    pub exit_limit: Duration,
    /// How long the daemon has to come up healthy.
    pub health_limit: Duration,
}

/// Whether the app bundle can be swapped by this process: a real directory (not a symlink; the
/// metadata is the link's own, so a link is not a directory) that this user may write, with a
/// `Contents` directory this user owns, on the same volume as `stage`. Only the bundle's own
/// directory is written, never its parent.
pub fn swap_allowed(app: &Path, stage: &Path) -> bool {
    let Ok(meta) = std::fs::symlink_metadata(app) else {
        return false;
    };
    let contents = std::fs::symlink_metadata(app.join("Contents"));
    let Ok(stage_meta) = std::fs::metadata(stage) else {
        return false;
    };
    // SAFETY: geteuid has no preconditions.
    let me = unsafe { libc::geteuid() };
    meta.is_dir()
        && writable(app)
        && contents.is_ok_and(|c| c.is_dir() && c.uid() == me)
        && meta.dev() == stage_meta.dev()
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
pub fn route_for(checked: Route, app: &Path, stage: &Path) -> Route {
    match checked {
        Route::Swap if swap_allowed(app, stage) => Route::Swap,
        _ => Route::Installer,
    }
}

/// Run `plan` on `sys`.
pub fn apply(plan: &Plan, sys: &dyn System) -> Outcome {
    if let Some(pid) = plan.app_pid {
        if !sys.wait_for_exit(pid, plan.exit_limit) {
            return Outcome::NotInstalled {
                reason: "the app did not quit".into(),
            };
        }
    }
    let route = route_for(plan.route, &plan.app, &plan.stage);
    match route {
        Route::Installer => install_with_installer(plan, sys),
        Route::Swap => swap(plan, sys),
    }
}

fn install_with_installer(plan: &Plan, sys: &dyn System) -> Outcome {
    if let Err(e) = sys.run_installer(&plan.pkg) {
        // The installer changes nothing it did not finish; the daemon was not stopped by it,
        // or its own scripts started it again. Bring back what may be stopped.
        let _ = sys.start_daemon();
        let _ = sys.launch_app(&plan.app);
        return Outcome::NotInstalled {
            reason: format!("the installer did not install it: {e}"),
        };
    }
    let _ = sys.launch_app(&plan.app);
    Outcome::Installed {
        version: plan.version.clone(),
        route: Route::Installer,
    }
}

fn swap(plan: &Plan, sys: &dyn System) -> Outcome {
    let contents = plan.app.join("Contents");
    let kept = plan.stage.join("previous");
    let kept_contents = kept.join("Contents");
    let new_contents = plan.new_app.join("Contents");

    if !new_contents.is_dir() {
        return Outcome::NotInstalled {
            reason: "the checked app is not there".into(),
        };
    }
    if let Err(e) = prepare_dir(&kept) {
        return Outcome::NotInstalled {
            reason: format!("could not make room for the old version: {e}"),
        };
    }
    if let Err(e) = sys.stop_daemon() {
        let _ = sys.start_daemon();
        let _ = sys.launch_app(&plan.app);
        return Outcome::NotInstalled {
            reason: format!("the daemon did not stop: {e}"),
        };
    }
    if let Err(e) = std::fs::rename(&contents, &kept_contents) {
        return restart_old(
            plan,
            sys,
            format!("could not move the old version aside: {e}"),
        );
    }
    if let Err(e) = std::fs::rename(&new_contents, &contents) {
        return put_back(plan, sys, format!("could not move the new version in: {e}"));
    }
    touch(&plan.app);
    if let Err(e) = sys.start_daemon() {
        return put_back(plan, sys, format!("the new daemon did not start: {e}"));
    }
    if !sys.daemon_healthy(plan.health_limit) {
        return put_back(plan, sys, "the new daemon did not answer".into());
    }
    if let Err(e) = sys.launch_app(&plan.app) {
        // The new version runs; only the relaunch failed. The person opens it themselves.
        tracing::warn!(error = %e, "the updated app could not be opened");
    }
    Outcome::Installed {
        version: plan.version.clone(),
        route: Route::Swap,
    }
}

/// Nothing was swapped yet: start the old daemon and app again.
fn restart_old(plan: &Plan, sys: &dyn System, reason: String) -> Outcome {
    let _ = sys.start_daemon();
    let _ = sys.launch_app(&plan.app);
    Outcome::NotInstalled { reason }
}

/// Put the old `Contents` back (the failed new one goes to `stage/failed`), start the daemon and
/// relaunch the old app.
fn put_back(plan: &Plan, sys: &dyn System, reason: String) -> Outcome {
    let _ = sys.stop_daemon();
    let contents = plan.app.join("Contents");
    let kept_contents = plan.stage.join("previous/Contents");
    let failed = plan.stage.join("failed");
    let restored = (|| -> std::io::Result<()> {
        if std::fs::symlink_metadata(&contents).is_ok() {
            prepare_dir(&failed)?;
            std::fs::rename(&contents, failed.join("Contents"))?;
        }
        std::fs::rename(&kept_contents, &contents)
    })();
    touch(&plan.app);
    if let Err(e) = restored {
        return Outcome::RollbackFailed {
            reason: format!("{reason}; the previous version could not be put back: {e}"),
        };
    }
    let started = sys.start_daemon().is_ok() && sys.daemon_healthy(plan.health_limit);
    let _ = sys.launch_app(&plan.app);
    if started {
        Outcome::RolledBack { reason }
    } else {
        Outcome::RollbackFailed {
            reason: format!("{reason}; the previous version is back but its daemon did not answer"),
        }
    }
}

/// An empty directory at `dir` (what an earlier update left there is removed).
fn prepare_dir(dir: &Path) -> std::io::Result<()> {
    if std::fs::symlink_metadata(dir).is_ok() {
        std::fs::remove_dir_all(dir)?;
    }
    std::fs::create_dir_all(dir)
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
            self.started_with.borrow_mut().push(
                std::fs::read_to_string(self.app.join("Contents/MacOS/nodespaced"))
                    .unwrap_or_default(),
            );
            let mut n = self.start_fails.borrow_mut();
            if *n > 0 {
                *n -= 1;
                Err("bootstrap failed".into())
            } else {
                Ok(())
            }
        }
        fn daemon_healthy(&self, _: Duration) -> bool {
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
        fn run_installer(&self, pkg: &Path) -> Result<(), String> {
            self.calls.borrow_mut().push(format!(
                "installer {}",
                pkg.file_name().unwrap().to_string_lossy()
            ));
            if self.installer_fails {
                Err("declined".into())
            } else {
                Ok(())
            }
        }
    }

    struct Setup {
        _dir: tempfile::TempDir,
        plan: Plan,
    }

    fn bundle(app: &Path, daemon: &str) {
        std::fs::create_dir_all(app.join("Contents/MacOS")).unwrap();
        std::fs::write(app.join("Contents/MacOS/nodespaced"), daemon).unwrap();
    }

    fn setup(route: Route) -> Setup {
        let dir = tempfile::tempdir().unwrap();
        let app = dir.path().join("Applications/NodeSpace.app");
        bundle(&app, "old daemon");
        let stage = dir.path().join("updates/0.1.21");
        let new_app = stage.join("expanded/c.pkg/Payload/Applications/NodeSpace.app");
        bundle(&new_app, "new daemon");
        let pkg = stage.join("NodeSpace-Sync.pkg");
        std::fs::write(&pkg, "pkg").unwrap();
        Setup {
            plan: Plan {
                app,
                new_app,
                pkg,
                stage,
                version: "0.1.21".into(),
                route,
                app_pid: Some(4242),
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

    fn daemon_in(app: &Path) -> String {
        std::fs::read_to_string(app.join("Contents/MacOS/nodespaced")).unwrap()
    }

    #[test]
    fn a_swap_stops_the_daemon_swaps_starts_checks_and_relaunches() {
        let s = setup(Route::Swap);
        let sys = fake(&s);
        assert_eq!(
            apply(&s.plan, &sys),
            Outcome::Installed {
                version: "0.1.21".into(),
                route: Route::Swap
            }
        );
        assert_eq!(
            *sys.calls.borrow(),
            vec![
                "wait 4242",
                "stop",
                "start",
                "health",
                "launch NodeSpace.app"
            ]
        );
        assert_eq!(daemon_in(&s.plan.app), "new daemon");
        assert_eq!(
            *sys.started_with.borrow(),
            vec!["new daemon"],
            "launchd started the new daemon"
        );
        // The old version is kept.
        assert_eq!(daemon_in(&s.plan.stage.join("previous")), "old daemon");
    }

    #[test]
    fn an_unhealthy_new_daemon_puts_the_old_version_back_and_running() {
        let s = setup(Route::Swap);
        let sys = fake(&s);
        *sys.unhealthy.borrow_mut() = 1;
        let outcome = apply(&s.plan, &sys);
        assert!(matches!(outcome, Outcome::RolledBack { .. }), "{outcome:?}");
        assert_eq!(daemon_in(&s.plan.app), "old daemon");
        assert_eq!(daemon_in(&s.plan.stage.join("failed")), "new daemon");
        assert_eq!(*sys.started_with.borrow(), vec!["new daemon", "old daemon"]);
        assert_eq!(
            *sys.calls.borrow(),
            vec![
                "wait 4242",
                "stop",
                "start",
                "health",
                "stop",
                "start",
                "health",
                "launch NodeSpace.app"
            ]
        );
    }

    #[test]
    fn a_new_daemon_that_does_not_start_is_rolled_back() {
        let s = setup(Route::Swap);
        let sys = fake(&s);
        *sys.start_fails.borrow_mut() = 1;
        assert!(matches!(apply(&s.plan, &sys), Outcome::RolledBack { .. }));
        assert_eq!(daemon_in(&s.plan.app), "old daemon");
    }

    #[test]
    fn a_rollback_whose_daemon_does_not_answer_says_so() {
        let s = setup(Route::Swap);
        let sys = fake(&s);
        *sys.unhealthy.borrow_mut() = 2;
        assert!(matches!(
            apply(&s.plan, &sys),
            Outcome::RollbackFailed { .. }
        ));
        assert_eq!(
            daemon_in(&s.plan.app),
            "old daemon",
            "the files are back either way"
        );
    }

    #[test]
    fn a_new_version_that_cannot_be_moved_in_puts_the_old_one_back() {
        let s = setup(Route::Swap);
        let sys = fake(&s);
        // The checked app goes away after the check (the rename of its Contents fails).
        let moved = s.plan.stage.join("elsewhere");
        std::fs::create_dir_all(&moved).unwrap();
        let plan = Plan {
            new_app: moved.join("NodeSpace.app"),
            ..s.plan.clone()
        };
        bundle(&plan.new_app, "new daemon");
        std::fs::set_permissions(
            &plan.new_app,
            std::os::unix::fs::PermissionsExt::from_mode(0o500),
        )
        .unwrap();
        let outcome = apply(&plan, &sys);
        std::fs::set_permissions(
            &plan.new_app,
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .unwrap();
        assert!(matches!(outcome, Outcome::RolledBack { .. }), "{outcome:?}");
        assert_eq!(daemon_in(&s.plan.app), "old daemon");
        assert_eq!(*sys.started_with.borrow(), vec!["old daemon"]);
    }

    #[test]
    fn an_app_that_does_not_quit_changes_nothing() {
        let s = setup(Route::Swap);
        let sys = Fake {
            app_stays: true,
            ..fake(&s)
        };
        assert!(matches!(apply(&s.plan, &sys), Outcome::NotInstalled { .. }));
        assert_eq!(*sys.calls.borrow(), vec!["wait 4242"]);
        assert_eq!(daemon_in(&s.plan.app), "old daemon");
    }

    #[test]
    fn a_daemon_that_does_not_stop_changes_nothing_and_is_started_again() {
        let s = setup(Route::Swap);
        let sys = Fake {
            stop_fails: true,
            ..fake(&s)
        };
        assert!(matches!(apply(&s.plan, &sys), Outcome::NotInstalled { .. }));
        assert_eq!(daemon_in(&s.plan.app), "old daemon");
        assert_eq!(
            *sys.calls.borrow(),
            vec!["wait 4242", "stop", "start", "launch NodeSpace.app"]
        );
    }

    #[test]
    fn the_installer_route_runs_the_installer_and_never_swaps() {
        let s = setup(Route::Installer);
        let sys = fake(&s);
        assert_eq!(
            apply(&s.plan, &sys),
            Outcome::Installed {
                version: "0.1.21".into(),
                route: Route::Installer
            }
        );
        assert_eq!(
            *sys.calls.borrow(),
            vec![
                "wait 4242",
                "installer NodeSpace-Sync.pkg",
                "launch NodeSpace.app"
            ]
        );
        assert_eq!(
            daemon_in(&s.plan.app),
            "old daemon",
            "the fake installer installs nothing"
        );
    }

    #[test]
    fn a_declined_password_prompt_installs_nothing_and_restarts_what_ran() {
        let s = setup(Route::Installer);
        let sys = Fake {
            installer_fails: true,
            ..fake(&s)
        };
        assert!(matches!(apply(&s.plan, &sys), Outcome::NotInstalled { .. }));
        assert!(sys
            .calls
            .borrow()
            .contains(&"launch NodeSpace.app".to_string()));
    }

    #[test]
    fn a_swap_that_is_not_allowed_here_takes_the_installer() {
        let s = setup(Route::Swap);
        // The installed app is a symlink to a bundle elsewhere.
        let real = s.plan.app.with_file_name("Real.app");
        std::fs::rename(&s.plan.app, &real).unwrap();
        std::os::unix::fs::symlink(&real, &s.plan.app).unwrap();
        assert!(!swap_allowed(&s.plan.app, &s.plan.stage));
        let sys = fake(&s);
        assert!(matches!(
            apply(&s.plan, &sys),
            Outcome::Installed {
                route: Route::Installer,
                ..
            }
        ));
        assert!(sys
            .calls
            .borrow()
            .iter()
            .any(|c| c.starts_with("installer")));
    }

    #[test]
    fn the_swap_is_allowed_for_the_owners_own_bundle_on_the_same_volume() {
        let s = setup(Route::Swap);
        assert!(swap_allowed(&s.plan.app, &s.plan.stage));
        assert!(!swap_allowed(
            &s.plan.app.with_file_name("Missing.app"),
            &s.plan.stage
        ));
        // A bundle this user may not write.
        std::fs::set_permissions(
            &s.plan.app,
            std::os::unix::fs::PermissionsExt::from_mode(0o555),
        )
        .unwrap();
        let allowed = swap_allowed(&s.plan.app, &s.plan.stage);
        std::fs::set_permissions(
            &s.plan.app,
            std::os::unix::fs::PermissionsExt::from_mode(0o755),
        )
        .unwrap();
        assert!(!allowed);
        // A bundle owned by root (the layout before the installer gave the app to the person).
        assert!(!swap_allowed(
            Path::new("/System/Applications/Calculator.app"),
            &s.plan.stage
        ));
    }

    #[test]
    fn the_outcome_is_written_for_the_app_to_read() {
        let o = Outcome::Installed {
            version: "0.1.21".into(),
            route: Route::Swap,
        };
        let text = serde_json::to_string(&o).unwrap();
        assert_eq!(
            text,
            r#"{"outcome":"installed","version":"0.1.21","route":"swap"}"#
        );
        assert_eq!(serde_json::from_str::<Outcome>(&text).unwrap(), o);
    }
}

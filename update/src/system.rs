//! The real [`System`](crate::apply::System): launchctl for the daemon, `open` for the app, and
//! `osascript` for the administrator prompt in front of `installer`.

use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use crate::apply::System;
use crate::tools::{run, Tools};
use crate::verify::{bundle_facts, recheck_app};
use crate::version::Version;

/// How often a wait looks again.
const POLL: Duration = Duration::from_millis(200);

/// How long a daemon must keep the same process, running and answering, to count as healthy (a
/// daemon that crashes at start is restarted by launchd under a new pid).
const STEADY: Duration = Duration::from_secs(3);

/// How long a stopped daemon's job has to leave launchd.
const STOP_LIMIT: Duration = Duration::from_secs(30);

pub struct MacSystem {
    pub tools: Tools,
    /// The launchd domain, `gui/<uid>`.
    pub domain: String,
    /// The daemon's launchd label.
    pub label: String,
    /// The registration to bootstrap (the machine-wide one the installer writes, or the person's
    /// own when there is none).
    pub plist: PathBuf,
    /// The daemon's socket.
    pub socket: PathBuf,
    /// The Apple Developer team that signs releases.
    pub team: String,
    /// The root step of the installer route the package installed,
    /// `/Library/Application Support/NodeSpace/install-update.sh` ([`INSTALL_STEP`]).
    pub install_step: PathBuf,
    /// Besides root, the owner the trust check accepts (root's own uid, 0, in the helper; a
    /// test's own uid in tests).
    pub trusted_uid: u32,
}

/// Where the package installs the root step of the installer route, relative to `/`.
pub const INSTALL_STEP: &str = "Library/Application Support/NodeSpace/install-update.sh";

/// Whether `path` may be run as root: it and every directory above it up to `/` are owned by root
/// (or `trusted_uid`), writable by neither group nor others, and not symbolic links, so nobody but
/// root can change it between the check and the run. The uninstaller's rule.
pub fn check_trusted(path: &Path, trusted_uid: u32) -> Result<(), String> {
    use std::os::unix::fs::MetadataExt;
    if !path.is_absolute() {
        return Err(format!("{} is not an absolute path", path.display()));
    }
    let mut current = Some(path);
    while let Some(p) = current {
        let meta = std::fs::symlink_metadata(p)
            .map_err(|e| format!("{} could not be inspected: {e}", p.display()))?;
        if meta.file_type().is_symlink()
            || (meta.uid() != 0 && meta.uid() != trusted_uid)
            || meta.mode() & 0o022 != 0
        {
            return Err(format!(
                "{} is not root's alone, so it is not run as administrator",
                p.display()
            ));
        }
        current = p.parent();
    }
    Ok(())
}

impl MacSystem {
    fn target(&self) -> String {
        format!("{}/{}", self.domain, self.label)
    }

    /// `launchctl print` of the job: None when it is not loaded.
    fn print(&self) -> Option<String> {
        let ran = run(&self.tools.launchctl, ["print", &self.target()]);
        ran.ok.then_some(ran.stdout)
    }

    /// The pid of the job when it runs from `exe` and its socket accepts a connection.
    fn answering_pid(&self, exe: &Path) -> Option<u32> {
        let (running, pid) = parse_print(&self.print()?);
        let pid = pid?;
        (running && runs_from(pid, exe) && UnixStream::connect(&self.socket).is_ok()).then_some(pid)
    }
}

/// Whether process `pid` runs the program at `exe` (`proc_pidpath`, both paths resolved).
pub fn runs_from(pid: u32, exe: &Path) -> bool {
    let Ok(pid) = libc::c_int::try_from(pid) else {
        return false;
    };
    let mut buf = vec![0u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
    // SAFETY: the buffer is as large as the size passed.
    let n = unsafe { libc::proc_pidpath(pid, buf.as_mut_ptr().cast(), buf.len() as u32) };
    let Ok(n) = usize::try_from(n) else {
        return false;
    };
    if n == 0 {
        return false;
    }
    use std::os::unix::ffi::OsStrExt;
    let running = Path::new(std::ffi::OsStr::from_bytes(&buf[..n]));
    match (running.canonicalize(), exe.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

/// Whether `launchctl print` output says the job runs, and its pid.
pub fn parse_print(text: &str) -> (bool, Option<u32>) {
    let mut running = false;
    let mut pid = None;
    for line in text.lines() {
        let line = line.trim();
        if line == "state = running" {
            running = true;
        } else if let Some(p) = line.strip_prefix("pid = ") {
            pid = p.trim().parse().ok();
        }
    }
    (running, pid)
}

impl System for MacSystem {
    fn wait_for_exit(&self, pid: u32, limit: Duration) -> bool {
        let Ok(pid) = libc::pid_t::try_from(pid) else {
            return true;
        };
        let start = Instant::now();
        loop {
            // SAFETY: signal 0 only checks that the process exists.
            let alive = unsafe { libc::kill(pid, 0) } == 0
                || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM);
            if !alive {
                return true;
            }
            if start.elapsed() >= limit {
                return false;
            }
            std::thread::sleep(POLL);
        }
    }

    fn stop_daemon(&self) -> Result<(), String> {
        // A job that is not loaded is already stopped.
        let _ = run(&self.tools.launchctl, ["bootout", &self.target()]);
        let start = Instant::now();
        while self.print().is_some() {
            if start.elapsed() >= STOP_LIMIT {
                return Err(format!("{} is still loaded", self.target()));
            }
            std::thread::sleep(POLL);
        }
        Ok(())
    }

    fn start_daemon(&self) -> Result<(), String> {
        let ran = run(
            &self.tools.launchctl,
            [
                std::ffi::OsStr::new("bootstrap"),
                std::ffi::OsStr::new(&self.domain),
                self.plist.as_os_str(),
            ],
        );
        // An error that leaves the job loaded (it already was) is not a failure.
        if ran.ok || self.print().is_some() {
            Ok(())
        } else {
            Err(ran.stderr.trim().to_string())
        }
    }

    fn restart_daemon(&self) -> Result<(), String> {
        if self.print().is_none() {
            return self.start_daemon();
        }
        let ran = run(&self.tools.launchctl, ["kickstart", "-k", &self.target()]);
        if ran.ok {
            Ok(())
        } else {
            Err(ran.stderr.trim().to_string())
        }
    }

    fn daemon_healthy(&self, exe: &Path, limit: Duration) -> bool {
        let start = Instant::now();
        while start.elapsed() < limit {
            if let Some(pid) = self.answering_pid(exe) {
                std::thread::sleep(STEADY);
                if self.answering_pid(exe) == Some(pid) {
                    return true;
                }
            }
            std::thread::sleep(POLL);
        }
        false
    }

    fn launch_app(&self, app: &Path) -> Result<(), String> {
        let ran = run(&self.tools.open, [app.as_os_str()]);
        if ran.ok {
            Ok(())
        } else {
            Err(ran.stderr.trim().to_string())
        }
    }

    fn run_installer(&self, pkg: &Path, sha256: &str, version: &str) -> Result<(), String> {
        check_trusted(&self.install_step, self.trusted_uid).map_err(|e| {
            format!("this Mac has no trusted installer step for updates ({e}); install the update from the download page")
        })?;
        // Every value is an argument, quoted by AppleScript and checked again by the step;
        // nothing is spliced into the script text. Nothing of this process's environment reaches
        // osascript ([`run`] clears it), and the root shell starts the step under `env -i`.
        let prompt = format!("NodeSpace Sync wants to install version {version}.");
        let ran = run(
            &self.tools.osascript,
            [
                std::ffi::OsString::from("-e"),
                "on run argv".into(),
                "-e".into(),
                INSTALLER_APPLESCRIPT.into(),
                "-e".into(),
                "end run".into(),
                self.install_step.as_os_str().to_owned(),
                pkg.as_os_str().to_owned(),
                sha256.into(),
                self.team.clone().into(),
                prompt.into(),
            ],
        );
        if ran.ok {
            Ok(())
        } else {
            Err(ran.stderr.trim().lines().last().unwrap_or("").to_string())
        }
    }

    fn check_bundle(&self, app: &Path, version: &str) -> Result<(), String> {
        let version =
            Version::parse(version).ok_or_else(|| format!("'{version}' is not a version"))?;
        recheck_app(&self.tools, app, &self.team, &version).map_err(|e| e.to_string())
    }

    fn bundle_version(&self, app: &Path) -> Option<String> {
        bundle_facts(&self.tools, app).ok().map(|f| f.version)
    }
}

/// The AppleScript line that runs the installed step as root behind the administrator prompt,
/// which names NodeSpace Sync, with an empty environment but a fixed PATH and the C locale. Its
/// arguments: the step, the package, its SHA-256, the team, the prompt. The step takes who asked
/// from the package file's owner.
pub const INSTALLER_APPLESCRIPT: &str = "do shell script \"/usr/bin/env -i PATH=/usr/bin:/bin:/usr/sbin:/sbin LC_ALL=C /bin/bash \" & quoted form of (item 1 of argv) & \" \" & quoted form of (item 2 of argv) & \" \" & quoted form of (item 3 of argv) & \" \" & quoted form of (item 4 of argv) with prompt (item 5 of argv) with administrator privileges";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::verify::tests::script;

    const PRINT: &str = "gui/501/app.nodespace.daemon = {\n\tactive count = 1\n\tpath = /Library/LaunchAgents/app.nodespace.daemon.plist\n\tstate = running\n\tprogram = /usr/local/bin/nodespaced\n\tpid = 4321\n}";

    #[test]
    fn reads_whether_the_job_runs_and_its_pid() {
        assert_eq!(parse_print(PRINT), (true, Some(4321)));
        assert_eq!(parse_print("state = not running\n"), (false, None));
    }

    fn system(dir: &Path, launchctl: &str) -> MacSystem {
        MacSystem {
            tools: Tools {
                launchctl: script(dir, "launchctl", launchctl),
                open: script(
                    dir,
                    "open",
                    &format!("echo \"$@\" > \"{}/opened\"", dir.display()),
                ),
                osascript: script(
                    dir,
                    "osascript",
                    &format!(
                        "printf '%s\\n' \"$@\" > \"{}/osascript.args\"",
                        dir.display()
                    ),
                ),
                ..Tools::system()
            },
            domain: "gui/501".into(),
            label: "app.nodespace.daemon".into(),
            plist: "/Library/LaunchAgents/app.nodespace.daemon.plist".into(),
            socket: dir.join("daemon.sock"),
            team: "ABCDE12345".into(),
            install_step: trusted_step(dir),
            // SAFETY: getuid has no preconditions.
            trusted_uid: unsafe { libc::getuid() },
        }
    }

    fn print_with_pid(pid: u32) -> String {
        format!("cat <<'EOF'\nstate = running\npid = {pid}\nEOF")
    }

    #[test]
    fn healthy_only_when_running_from_the_bundle_answering_and_steady() {
        let dir = tempfile::tempdir().unwrap();
        // The "daemon" is this test process; its program is this test binary.
        let me = std::env::current_exe().unwrap();
        let sys = system(dir.path(), &print_with_pid(std::process::id()));
        // Running, but nothing listens on the socket.
        assert!(!sys.daemon_healthy(&me, Duration::from_millis(500)));
        let _listener = std::os::unix::net::UnixListener::bind(&sys.socket).unwrap();
        assert!(sys.daemon_healthy(&me, Duration::from_secs(10)));
        // The process answering is not the daemon of the bundle asked about (the old one, say).
        assert!(!sys.daemon_healthy(Path::new("/usr/bin/true"), Duration::from_millis(500)));
    }

    #[test]
    fn a_process_runs_from_its_own_program_only() {
        let me = std::env::current_exe().unwrap();
        assert!(runs_from(std::process::id(), &me));
        assert!(!runs_from(std::process::id(), Path::new("/usr/bin/true")));
        assert!(!runs_from(u32::MAX, &me));
    }

    #[test]
    fn a_daemon_that_restarts_under_a_new_pid_is_not_healthy() {
        let dir = tempfile::tempdir().unwrap();
        let counter = dir.path().join("n");
        let sys = system(
            dir.path(),
            &format!("n=$(cat \"{c}\" 2>/dev/null || echo 0); echo $((n+1)) > \"{c}\"; printf 'state = running\\npid = %s\\n' $((1000+n))", c = counter.display()),
        );
        let _listener = std::os::unix::net::UnixListener::bind(&sys.socket).unwrap();
        assert!(!sys.daemon_healthy(Path::new("/x"), Duration::from_secs(4)));
    }

    #[test]
    fn a_restart_kicks_a_loaded_job_and_registers_one_that_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log");
        let sys = system(
            dir.path(),
            &format!("echo \"$@\" >> \"{}\"; exit 0", log.display()),
        );
        sys.restart_daemon().unwrap();
        assert_eq!(
            std::fs::read_to_string(&log).unwrap(),
            "print gui/501/app.nodespace.daemon\nkickstart -k gui/501/app.nodespace.daemon\n"
        );
        std::fs::remove_file(&log).unwrap();
        let sys = system(
            dir.path(),
            &format!(
                "echo \"$@\" >> \"{}\"; [ \"$1\" = print ] && exit 113; exit 0",
                log.display()
            ),
        );
        sys.restart_daemon().unwrap();
        assert_eq!(
            std::fs::read_to_string(&log).unwrap(),
            "print gui/501/app.nodespace.daemon\nbootstrap gui/501 /Library/LaunchAgents/app.nodespace.daemon.plist\n"
        );
    }

    #[test]
    fn a_bootstrap_error_with_the_job_loaded_is_a_start() {
        let dir = tempfile::tempdir().unwrap();
        let sys = system(dir.path(), "case \"$1\" in bootstrap) echo 'Bootstrap failed: 5' >&2; exit 5;; print) echo 'state = running';; esac");
        assert!(sys.start_daemon().is_ok());
        let sys = system(dir.path(), "case \"$1\" in bootstrap) echo 'Bootstrap failed: 5' >&2; exit 5;; print) exit 113;; esac");
        assert_eq!(sys.start_daemon(), Err("Bootstrap failed: 5".to_string()));
    }

    #[test]
    fn stopping_waits_for_the_job_to_leave() {
        let dir = tempfile::tempdir().unwrap();
        let gone = dir.path().join("gone");
        let sys = system(
            dir.path(),
            &format!("case \"$1\" in bootout) (sleep 0.5; touch \"{g}\") & ;; print) [ -f \"{g}\" ] && exit 113; exit 0;; esac", g = gone.display()),
        );
        let start = Instant::now();
        assert!(sys.stop_daemon().is_ok());
        assert!(start.elapsed() >= Duration::from_millis(400));
    }

    /// A stand-in for the installed root step, under a directory chain this test owns (resolved,
    /// so no symlink such as /var is in it); it writes its arguments and its environment.
    fn trusted_step(dir: &Path) -> PathBuf {
        let dir = dir.canonicalize().unwrap();
        let step = dir.join("step/install-update.sh");
        std::fs::create_dir_all(step.parent().unwrap()).unwrap();
        std::fs::write(
            &step,
            format!(
                "printf '%s\\n' \"$@\" > '{d}/step.args'; /usr/bin/env > '{d}/step.env'\n",
                d = dir.display()
            ),
        )
        .unwrap();
        step
    }

    #[test]
    fn the_installer_is_asked_for_with_every_value_as_an_argument() {
        let dir = tempfile::tempdir().unwrap();
        let sys = system(dir.path(), "exit 0");
        let pkg = Path::new("/Users/me/.nodespace/updates/0.1.21/it's \"quoted\".pkg");
        sys.run_installer(pkg, &"ab".repeat(32), "0.1.21").unwrap();
        let args = std::fs::read_to_string(dir.path().join("osascript.args")).unwrap();
        let expected = [
            "-e",
            "on run argv",
            "-e",
            INSTALLER_APPLESCRIPT,
            "-e",
            "end run",
            sys.install_step.to_str().unwrap(),
            pkg.to_str().unwrap(),
            &"ab".repeat(32),
            "ABCDE12345",
            "NodeSpace Sync wants to install version 0.1.21.",
        ]
        .join("\n")
            + "\n";
        assert_eq!(args, expected);
        assert!(INSTALLER_APPLESCRIPT.contains("with administrator privileges"));
        assert!(INSTALLER_APPLESCRIPT.contains("with prompt (item 5 of argv)"));
        assert!(INSTALLER_APPLESCRIPT.starts_with("do shell script \"/usr/bin/env -i PATH=/usr/bin:/bin:/usr/sbin:/sbin LC_ALL=C /bin/bash \""));
        for i in 1..=4 {
            assert!(INSTALLER_APPLESCRIPT.contains(&format!("quoted form of (item {i} of argv)")));
        }
    }

    #[test]
    fn an_installer_step_that_is_not_roots_alone_is_never_run() {
        let dir = tempfile::tempdir().unwrap();
        let mut sys = system(dir.path(), "exit 0");
        let pkg = Path::new("/x.pkg");
        // Writable by others.
        std::fs::set_permissions(
            &sys.install_step,
            std::os::unix::fs::PermissionsExt::from_mode(0o666),
        )
        .unwrap();
        let err = sys
            .run_installer(pkg, &"ab".repeat(32), "0.1.21")
            .unwrap_err();
        assert!(err.contains("download page"), "{err}");
        assert!(!dir.path().join("osascript.args").exists());
        std::fs::set_permissions(
            &sys.install_step,
            std::os::unix::fs::PermissionsExt::from_mode(0o755),
        )
        .unwrap();
        // Owned by someone else (here: anyone but root and this test's user).
        sys.trusted_uid = 4_000_000;
        assert!(sys.run_installer(pkg, &"ab".repeat(32), "0.1.21").is_err());
        sys.trusted_uid = unsafe { libc::getuid() };
        // Missing (a Mac installed before the step shipped), or reached through a link.
        let real = sys.install_step.clone();
        sys.install_step = real.with_file_name("missing.sh");
        assert!(sys.run_installer(pkg, &"ab".repeat(32), "0.1.21").is_err());
        let link = real.with_file_name("link.sh");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        sys.install_step = link;
        assert!(sys.run_installer(pkg, &"ab".repeat(32), "0.1.21").is_err());
        sys.install_step = PathBuf::from("relative/install-update.sh");
        assert!(sys.run_installer(pkg, &"ab".repeat(32), "0.1.21").is_err());
        assert!(!dir.path().join("osascript.args").exists());
        // A directory above it others may change.
        sys.install_step = real.clone();
        std::fs::set_permissions(
            real.parent().unwrap(),
            std::os::unix::fs::PermissionsExt::from_mode(0o777),
        )
        .unwrap();
        assert!(sys.run_installer(pkg, &"ab".repeat(32), "0.1.21").is_err());
        assert!(!dir.path().join("osascript.args").exists());
    }

    /// The AppleScript, really run by osascript (without the administrator clause, which needs
    /// the prompt), under a hostile environment: the step sees only the fixed one.
    #[test]
    fn nothing_of_the_callers_environment_reaches_the_installer_step() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path().canonicalize().unwrap();
        let step = trusted_step(&d);
        let unprivileged = INSTALLER_APPLESCRIPT.replace(
            " with prompt (item 5 of argv) with administrator privileges",
            "",
        );
        assert_ne!(unprivileged, INSTALLER_APPLESCRIPT);
        // What `run` passes osascript (a cleared environment) is what the step sees, even though
        // this process's own environment is hostile: run osascript through a shell that sets it.
        let osascript = script(
            &d,
            "osascript-hostile",
            "export PERL5OPT=-MNOPE PERL5LIB=/x DYLD_INSERT_LIBRARIES=/x.dylib BASH_ENV=/x/env.sh HOME=/x NS_EVIL=1\nexec /usr/bin/osascript \"$@\"",
        );
        let ran = run(
            &osascript,
            [
                "-e",
                "on run argv",
                "-e",
                &unprivileged,
                "-e",
                "end run",
                step.to_str().unwrap(),
                "/x.pkg",
                &"ab".repeat(32),
                "ABCDE12345",
                "prompt",
            ],
        );
        assert!(ran.ok, "{}", ran.stderr);
        let env = std::fs::read_to_string(d.join("step.env")).unwrap();
        let names: Vec<&str> = env.lines().filter_map(|l| l.split('=').next()).collect();
        for name in &names {
            assert!(
                ["PATH", "LC_ALL", "PWD", "SHLVL", "_", "OLDPWD"].contains(name),
                "{name} reached the step:\n{env}"
            );
        }
        assert!(env.contains("PATH=/usr/bin:/bin:/usr/sbin:/sbin\n"));
        assert_eq!(
            std::fs::read_to_string(d.join("step.args")).unwrap(),
            format!("/x.pkg\n{}\nABCDE12345\n", "ab".repeat(32))
        );
    }

    #[test]
    fn the_programs_it_runs_get_no_environment_of_this_process() {
        let dir = tempfile::tempdir().unwrap();
        let env_dump = script(dir.path(), "dump", "/usr/bin/env");
        std::env::set_var("NS_UPDATE_TEST_LEAK", "1");
        let ran = run(&env_dump, std::iter::empty::<&str>());
        std::env::remove_var("NS_UPDATE_TEST_LEAK");
        assert!(
            !ran.stdout.contains("NS_UPDATE_TEST_LEAK"),
            "{}",
            ran.stdout
        );
        assert!(ran.stdout.contains("LC_ALL=C"));
    }

    #[test]
    fn waiting_for_a_process_that_has_exited_returns_at_once() {
        let mut child = std::process::Command::new("/usr/bin/true").spawn().unwrap();
        let pid = child.id();
        child.wait().unwrap();
        let dir = tempfile::tempdir().unwrap();
        assert!(system(dir.path(), "exit 0").wait_for_exit(pid, Duration::from_secs(1)));
        // This test process is alive.
        assert!(!system(dir.path(), "exit 0")
            .wait_for_exit(std::process::id(), Duration::from_millis(300)));
    }
}

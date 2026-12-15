//! The real [`System`](crate::apply::System): launchctl for the daemon, `open` for the app, and
//! `osascript` for the administrator prompt in front of `installer`.

use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use crate::apply::System;
use crate::tools::{run, Tools};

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

    /// The pid of the job when it runs and its socket accepts a connection.
    fn answering_pid(&self) -> Option<u32> {
        let (running, pid) = parse_print(&self.print()?);
        (running && UnixStream::connect(&self.socket).is_ok())
            .then_some(pid)
            .flatten()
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

    fn daemon_healthy(&self, limit: Duration) -> bool {
        let start = Instant::now();
        while start.elapsed() < limit {
            if let Some(pid) = self.answering_pid() {
                std::thread::sleep(STEADY);
                if self.answering_pid() == Some(pid) {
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

    fn run_installer(&self, pkg: &Path) -> Result<(), String> {
        // The path is passed as an argument and quoted by AppleScript, never spliced into the
        // script text.
        let ran = run(
            &self.tools.osascript,
            [
                std::ffi::OsStr::new("-e"),
                std::ffi::OsStr::new("on run argv"),
                std::ffi::OsStr::new("-e"),
                std::ffi::OsStr::new(INSTALLER_SCRIPT),
                std::ffi::OsStr::new("-e"),
                std::ffi::OsStr::new("end run"),
                pkg.as_os_str(),
            ],
        );
        if ran.ok {
            Ok(())
        } else {
            Err(ran.stderr.trim().to_string())
        }
    }
}

/// The AppleScript line that runs the installer behind the administrator prompt.
pub const INSTALLER_SCRIPT: &str = "do shell script \"/usr/sbin/installer -pkg \" & quoted form of (item 1 of argv) & \" -target /\" with administrator privileges";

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
        }
    }

    #[test]
    fn healthy_only_when_running_answering_and_steady() {
        let dir = tempfile::tempdir().unwrap();
        let sys = system(dir.path(), &format!("cat <<'EOF'\n{PRINT}\nEOF"));
        // Running, but nothing listens on the socket.
        assert!(!sys.daemon_healthy(Duration::from_millis(500)));
        let _listener = std::os::unix::net::UnixListener::bind(&sys.socket).unwrap();
        assert!(sys.daemon_healthy(Duration::from_secs(10)));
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
        assert!(!sys.daemon_healthy(Duration::from_secs(4)));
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

    #[test]
    fn the_installer_is_asked_for_with_the_path_as_an_argument() {
        let dir = tempfile::tempdir().unwrap();
        let sys = system(dir.path(), "exit 0");
        let pkg = Path::new("/Users/me/.nodespace/updates/0.1.21/it's \"quoted\".pkg");
        sys.run_installer(pkg).unwrap();
        let args = std::fs::read_to_string(dir.path().join("osascript.args")).unwrap();
        let lines: Vec<&str> = args.lines().collect();
        assert_eq!(
            lines,
            vec![
                "-e",
                "on run argv",
                "-e",
                INSTALLER_SCRIPT,
                "-e",
                "end run",
                pkg.to_str().unwrap()
            ]
        );
        assert!(INSTALLER_SCRIPT.contains("with administrator privileges"));
        // The path reaches the shell only through AppleScript's quoting.
        assert!(INSTALLER_SCRIPT.contains("quoted form of (item 1 of argv)"));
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

//! The registration contract of ADR-084 section 4.2, against real `nodespaced`
//! processes: the shared socket and lock names, the socket override, the
//! single-instance lock, the exit statuses, and (macOS) the log file the daemon
//! opens itself when the service manager leaves its stdio on `/dev/null`.
//!
//! Every test starts the daemon on a throwaway `NODESPACE_HOME` with a model path
//! that does not exist, so nothing loads a model, touches the user's home, or
//! reaches a network. No test passes `--tray`: the tray needs a display and
//! belongs to the person's session, so its argument handling is covered by unit
//! tests on the parser instead.

#![cfg(unix)]

use std::fs::File;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use nodespace_daemon::single_instance::{acquire_waiting, Acquire, InstanceLock};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
const EXIT_TIMEOUT: Duration = Duration::from_secs(20);

/// The socket and lock names of the flavour this test binary was built as; a
/// debug build is the dev flavour (ADR-084 section 4).
const SOCKET_NAME: &str = if cfg!(debug_assertions) {
    "daemon-dev.sock"
} else {
    "daemon.sock"
};
const LOCK_NAME: &str = if cfg!(debug_assertions) {
    "daemon-dev.lock"
} else {
    "daemon.lock"
};

/// The line the daemon logs right after it binds its socket and before it serves it. A daemon
/// has installed its signal handlers well before this line, so once it is in the log a stop is
/// a deliberate stop; a successful connect alone proves nothing (see [`SPAWN_AND_BIND`]).
const SERVING_LINE: &str = "CloudSyncService on UDS";

/// Held while a test creates a socket of its own, and while any test spawns a daemon. On macOS
/// a socket is made and then marked close-on-exec in two steps, so a daemon forked by another
/// test thread in between inherits the listening socket and keeps it open after the test drops
/// it: the stale socket then still accepts connections, a connect to it succeeds before the
/// daemon under test has logged anything, and the stop signal that follows kills a daemon that
/// has not installed its handlers yet (exit by SIGTERM, empty log).
static SPAWN_AND_BIND: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct Home {
    dir: tempfile::TempDir,
}

impl Home {
    fn new() -> Self {
        // A short prefix: a Unix socket path is limited to about 104 bytes.
        let dir = tempfile::Builder::new()
            .prefix("nsreg")
            .tempdir()
            .expect("create daemon home");
        Self { dir }
    }

    /// The state directory the daemon resolves under `NODESPACE_HOME`.
    fn state(&self) -> PathBuf {
        self.dir.path().join(".nodespace")
    }

    fn log(&self, name: &str) -> PathBuf {
        self.dir.path().join(format!("{name}.log"))
    }

    fn command(&self, name: &str) -> Command {
        let log = File::create(self.log(name)).expect("create daemon log");
        let mut command = Command::new(env!("CARGO_BIN_EXE_nodespaced"));
        command
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", self.dir.path())
            .env("NODESPACE_HOME", self.dir.path())
            .env(
                "NODESPACED_MODEL_PATH",
                self.dir.path().join("no-model.gguf"),
            )
            .env("NODESPACED_LOCK_WAIT_MS", "400")
            .env("RUST_LOG", "info")
            .stdin(Stdio::null())
            .stdout(log.try_clone().expect("clone log handle"))
            .stderr(log);
        command
    }

    fn spawn(&self, name: &str) -> Daemon {
        self.spawn_with(name, |c| c)
    }

    fn spawn_with(
        &self,
        name: &str,
        configure: impl FnOnce(&mut Command) -> &mut Command,
    ) -> Daemon {
        let mut command = self.command(name);
        configure(&mut command);
        let _spawning = SPAWN_AND_BIND.lock().unwrap_or_else(|p| p.into_inner());
        Daemon {
            child: command.spawn().expect("spawn nodespaced"),
            log: self.log(name),
        }
    }
}

/// A daemon this test started; killed on drop so a failing assertion never leaves
/// one running.
struct Daemon {
    child: Child,
    log: PathBuf,
}

impl Daemon {
    fn is_running(&mut self) -> bool {
        self.child.try_wait().expect("poll daemon").is_none()
    }

    fn log_text(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Waits until `socket` accepts a connection. Fails if the daemon exits first.
    fn wait_serving(&mut self, socket: &Path) {
        self.wait_until_serving(socket, false);
    }

    /// [`Self::wait_serving`] for a daemon whose output is this test's log file: also waits for
    /// the daemon to log that it serves the socket, so a connection that something else accepts
    /// (a socket another process still holds open) is not taken for the daemon.
    fn wait_serving_logged(&mut self, socket: &Path) {
        self.wait_until_serving(socket, true);
    }

    fn wait_until_serving(&mut self, socket: &Path, logged: bool) {
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        loop {
            if (!logged || self.log_text().contains(SERVING_LINE))
                && UnixStream::connect(socket).is_ok()
            {
                return;
            }
            if let Some(status) = self.child.try_wait().expect("poll daemon") {
                panic!(
                    "daemon exited ({status}) before serving {}; log: {}",
                    socket.display(),
                    self.log_text()
                );
            }
            assert!(
                Instant::now() < deadline,
                "daemon never served {}; log: {}",
                socket.display(),
                self.log_text()
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn wait_exit(&mut self) -> ExitStatus {
        let deadline = Instant::now() + EXIT_TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait().expect("poll daemon") {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "daemon did not exit; log: {}",
                self.log_text()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// A deliberate stop that must end the daemon cleanly: asserts the exit status and, when it
    /// is not a success, says how the daemon ended and what it logged.
    fn terminate_cleanly(&mut self) {
        let status = self.terminate();
        assert!(
            status.success(),
            "the daemon did not stop cleanly: {status}; log: {}",
            self.log_text()
        );
    }

    /// A deliberate stop, as launchd or the installer does it.
    fn terminate(&mut self) -> ExitStatus {
        let status = Command::new("/bin/kill")
            .arg("-TERM")
            .arg(self.child.id().to_string())
            .status()
            .expect("run kill");
        assert!(status.success());
        self.wait_exit()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn hold_lock(socket: &Path) -> InstanceLock {
    match acquire_waiting(socket, Duration::ZERO).expect("take the lock") {
        Acquire::Held(lock) => lock,
        other => panic!("expected the lock to be free, got {other:?}"),
    }
}

/// With no override, the daemon serves the shared name in the state directory,
/// takes the shared lock beside it, records its pid there, and a signal stops it
/// with status 0.
#[test]
fn the_default_socket_and_lock_use_the_shared_names() {
    let home = Home::new();
    let mut daemon = home.spawn("a");
    let socket = home.state().join(SOCKET_NAME);
    daemon.wait_serving(&socket);

    let lock = home.state().join(LOCK_NAME);
    let pid = std::fs::read_to_string(&lock).expect("lock file beside the socket");
    assert_eq!(pid.trim(), daemon.child.id().to_string());
    assert!(
        !home.state().join("daemon-default.sock").exists(),
        "the retired per-user default name must not appear"
    );

    assert!(
        daemon.terminate().success(),
        "a signal is a deliberate stop"
    );
}

/// `NODESPACED_SOCKET` moves the socket and, with it, the lock.
#[test]
fn the_socket_override_is_honoured_and_the_lock_follows_it() {
    let home = Home::new();
    let socket = home.dir.path().join("o.sock");
    let mut daemon = home.spawn_with("o", |c| c.env("NODESPACED_SOCKET", &socket));
    daemon.wait_serving(&socket);

    assert!(home.dir.path().join("o.lock").exists());
    assert!(!home.state().join(SOCKET_NAME).exists());
    daemon.terminate_cleanly();
}

/// A second daemon on a socket a peer serves leaves it alone and exits 0.
#[test]
fn a_second_daemon_exits_zero_and_leaves_the_first_serving() {
    let home = Home::new();
    let mut first = home.spawn("first");
    let socket = home.state().join(SOCKET_NAME);
    first.wait_serving(&socket);

    let mut second = home.spawn("second");
    let status = second.wait_exit();

    assert!(
        status.success(),
        "second daemon: {status}; log: {}",
        second.log_text()
    );
    assert!(first.is_running(), "the first daemon must keep running");
    assert!(
        UnixStream::connect(&socket).is_ok(),
        "the first daemon must still own the socket"
    );
    assert!(
        !second.log_text().contains("starting"),
        "the second daemon must not get as far as starting: {}",
        second.log_text()
    );
}

/// A lock held by something that serves nothing is not a healthy peer: the
/// daemon exits non-zero so the service manager retries.
#[test]
fn a_held_lock_with_nothing_serving_is_a_failure_not_a_deliberate_stop() {
    let home = Home::new();
    std::fs::create_dir_all(home.state()).unwrap();
    let _held = hold_lock(&home.state().join(SOCKET_NAME));

    let mut daemon = home.spawn("loser");
    let status = daemon.wait_exit();

    assert!(
        !status.success(),
        "must exit non-zero, log: {}",
        daemon.log_text()
    );
    assert!(!home.state().join(SOCKET_NAME).exists());
}

/// The same lock with a live peer behind it exits 0 (the peer is the test).
#[test]
fn a_held_lock_with_a_peer_serving_exits_zero_without_touching_the_socket() {
    let home = Home::new();
    std::fs::create_dir_all(home.state()).unwrap();
    let socket = home.state().join(SOCKET_NAME);
    let _held = hold_lock(&socket);
    let _peer = UnixListener::bind(&socket).unwrap();

    let mut daemon = home.spawn("loser");
    let status = daemon.wait_exit();

    assert!(status.success(), "log: {}", daemon.log_text());
    assert!(
        UnixStream::connect(&socket).is_ok(),
        "the peer's socket must not have been removed"
    );
}

/// A startup failure is a crash: non-zero, so a `KeepAlive { SuccessfulExit =
/// false }` registration restarts it.
#[test]
fn a_startup_failure_exits_non_zero() {
    let home = Home::new();
    // The state directory's parent is a regular file, so nothing can be created.
    let blocker = home.dir.path().join("blocker");
    std::fs::write(&blocker, b"x").unwrap();
    let mut daemon = home.spawn_with("crash", |c| c.env("NODESPACE_HOME", &blocker));

    let status = daemon.wait_exit();

    assert!(!status.success(), "log: {}", daemon.log_text());
}

/// A stop signal during startup, before the server serves, is still a deliberate
/// stop (status 0), not a death by signal that launchd would restart.
#[test]
fn a_signal_during_startup_is_a_clean_stop() {
    let home = Home::new();
    let mut daemon = home.spawn("early");
    let deadline = Instant::now() + STARTUP_TIMEOUT;
    while !daemon.log_text().contains("starting") {
        assert!(Instant::now() < deadline, "log: {}", daemon.log_text());
        assert!(daemon.is_running(), "log: {}", daemon.log_text());
        std::thread::sleep(Duration::from_millis(10));
    }
    let status = daemon.terminate();
    assert_eq!(status.code(), Some(0), "died by signal? {status}");
}

/// A failure after the lock (the socket path holds a regular file) is a crash: the
/// daemon names the reason and exits non-zero, and never deletes the file.
#[test]
fn a_failure_after_the_lock_exits_non_zero_and_keeps_the_foreign_file() {
    let home = Home::new();
    let file = home.dir.path().join("not-a-socket.sock");
    std::fs::write(&file, b"precious").unwrap();
    let mut daemon = home.spawn_with("late", |c| c.env("NODESPACED_SOCKET", &file));

    let status = daemon.wait_exit();

    assert!(!status.success());
    assert!(
        daemon.log_text().contains("is not a Unix socket"),
        "log: {}",
        daemon.log_text()
    );
    assert_eq!(std::fs::read(&file).unwrap(), b"precious");
}

/// An argument the daemon does not know stops it before it starts anything.
#[test]
fn an_unknown_argument_is_refused_before_anything_starts() {
    let home = Home::new();
    let mut daemon = home.spawn_with("bad", |c| c.arg("--definitely-not-a-flag"));

    let status = daemon.wait_exit();

    assert_eq!(status.code(), Some(2));
    assert!(!home.state().exists(), "nothing may be created");
}

/// `--help` and `-h` print the usage and exit 0 without starting anything, in
/// every build flavour (a release daemon accepts no other flag).
#[test]
fn help_prints_the_usage_and_starts_nothing() {
    for flag in ["--help", "-h"] {
        let home = Home::new();
        let status = home.command("help").arg(flag).status().unwrap();
        assert!(status.success(), "{flag}: {status}");
        let out = std::fs::read_to_string(home.log("help")).unwrap();
        assert!(
            out.contains("Usage: nodespaced [--tray]"),
            "{flag} must print the daemon usage, got: {out}"
        );
        assert!(out.contains("--version"), "usage lists --version: {out}");
        assert!(!home.state().exists(), "nothing may be created");
    }
}

/// A stop signal removes the socket file the daemon bound, and a daemon started
/// afterwards serves again.
#[test]
fn a_stop_signal_removes_the_socket() {
    let home = Home::new();
    let socket = home.state().join(SOCKET_NAME);
    let mut daemon = home.spawn("stop");
    daemon.wait_serving_logged(&socket);

    daemon.terminate_cleanly();

    assert!(
        !socket.exists(),
        "the socket file must be gone after a stop; log: {}",
        daemon.log_text()
    );
}

/// A start over a socket file an earlier run left behind (a crash or a kill)
/// removes it and serves.
#[test]
fn a_start_over_a_stale_socket_serves() {
    let home = Home::new();
    std::fs::create_dir_all(home.state()).unwrap();
    let socket = home.state().join(SOCKET_NAME);
    {
        let _binding = SPAWN_AND_BIND.lock().unwrap_or_else(|p| p.into_inner());
        drop(UnixListener::bind(&socket).unwrap());
    }
    assert!(socket.exists(), "a dropped listener leaves its file behind");

    let mut daemon = home.spawn("stale");
    daemon.wait_serving_logged(&socket);

    daemon.terminate_cleanly();
}

/// The log the daemon opens itself under the installer's LaunchAgent, which names
/// no log file (macOS).
#[cfg(target_os = "macos")]
fn own_log(home: &Home) -> PathBuf {
    home.state().join("logs").join("nodespaced.log")
}

/// A run whose output goes elsewhere leaves the daemon's own log with one line saying so (so
/// `nodespace logs` never falls back to another install's log) and none of the run's output.
#[cfg(target_os = "macos")]
fn assert_own_log_is_only_the_note(home: &Home, why: &str) {
    let text = std::fs::read_to_string(own_log(home)).unwrap_or_default();
    assert_eq!(text.lines().count(), 1, "{why}: {text:?}");
    assert!(
        text.contains("this run does not write to this file"),
        "{why}: {text:?}"
    );
    assert!(!text.contains("nodespaced: starting"), "{why}: {text:?}");
}

/// Under the installer's LaunchAgent launchd leaves stdout and stderr on
/// `/dev/null`: the daemon writes its log to `<state>/logs/nodespaced.log`, in an
/// owner-only directory and file.
#[cfg(target_os = "macos")]
#[test]
fn with_null_stdio_the_daemon_writes_its_own_log() {
    use std::os::unix::fs::PermissionsExt;

    let home = Home::new();
    let mut command = home.command("unused");
    command.stdout(Stdio::null()).stderr(Stdio::null());
    let mut daemon = Daemon {
        child: command.spawn().expect("spawn nodespaced"),
        log: own_log(&home),
    };
    daemon.wait_serving(&home.state().join(SOCKET_NAME));

    assert!(
        daemon.log_text().contains("nodespaced: starting"),
        "log: {}",
        daemon.log_text()
    );
    let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&home.state().join("logs")), 0o700);
    assert_eq!(mode(&daemon.log), 0o600);

    daemon.terminate_cleanly();
}

/// Stdio that is a file (as a service manager with a log path gives it) or a pipe
/// is whoever started the daemon's choice: the daemon logs there and writes nothing of
/// its own to its log file except the one line saying so.
#[cfg(target_os = "macos")]
#[test]
fn stdio_on_a_file_or_a_pipe_is_left_alone() {
    use std::io::Read;

    let home = Home::new();
    let mut on_file = home.spawn("file");
    on_file.wait_serving(&home.state().join(SOCKET_NAME));
    assert!(on_file.log_text().contains("nodespaced: starting"));
    on_file.terminate_cleanly();
    assert_own_log_is_only_the_note(&home, "a daemon logging to a file does not write its own");

    let home = Home::new();
    let mut command = home.command("unused");
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn().expect("spawn nodespaced");
    let drain = |mut stream: Box<dyn Read + Send>| {
        std::thread::spawn(move || {
            let mut text = String::new();
            let _ = stream.read_to_string(&mut text);
            text
        })
    };
    let stdout = drain(Box::new(child.stdout.take().unwrap()));
    let stderr = drain(Box::new(child.stderr.take().unwrap()));
    let mut on_pipe = Daemon {
        child,
        log: own_log(&home),
    };
    on_pipe.wait_serving(&home.state().join(SOCKET_NAME));
    on_pipe.terminate_cleanly();
    let piped = stdout.join().unwrap() + &stderr.join().unwrap();

    assert!(piped.contains("nodespaced: starting"), "piped: {piped}");
    assert_own_log_is_only_the_note(&home, "a daemon logging to a pipe does not write its own");
}

/// Stderr is redirected too, not only stdout: a failed `main`'s `Error:` line,
/// which Rust prints to stderr, lands in the daemon's own log.
#[cfg(target_os = "macos")]
#[test]
fn with_null_stdio_a_startup_failure_reaches_the_log() {
    let home = Home::new();
    let file = home.dir.path().join("not-a-socket.sock");
    std::fs::write(&file, b"precious").unwrap();
    let mut command = home.command("unused");
    command
        .env("NODESPACED_SOCKET", &file)
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut daemon = Daemon {
        child: command.spawn().expect("spawn nodespaced"),
        log: own_log(&home),
    };

    assert!(!daemon.wait_exit().success());
    assert!(
        daemon.log_text().contains("Error: refusing to bind"),
        "log: {}",
        daemon.log_text()
    );
}

/// Only both stdout and stderr on `/dev/null` is a start with no log path: with
/// either one on a file the daemon writes no log of its own, only the note.
#[cfg(target_os = "macos")]
#[test]
fn one_null_stdio_fd_is_not_enough() {
    for null_fd in ["stdout", "stderr"] {
        let home = Home::new();
        let mut command = home.command("half");
        if null_fd == "stdout" {
            command.stdout(Stdio::null());
        } else {
            command.stderr(Stdio::null());
        }
        let mut daemon = Daemon {
            child: command.spawn().expect("spawn nodespaced"),
            log: home.log("half"),
        };
        daemon.wait_serving(&home.state().join(SOCKET_NAME));
        daemon.terminate_cleanly();

        assert_own_log_is_only_the_note(&home, &format!("{null_fd} alone on /dev/null"));
    }
}

/// The installer's probes answer without starting a daemon.
#[test]
fn the_installer_probes_answer_without_starting_anything() {
    let home = Home::new();
    // `command` sends the output to the daemon's log file.
    let status = home.command("probe").arg("--edition").status().unwrap();
    assert!(status.success());
    assert_eq!(
        std::fs::read_to_string(home.log("probe")).unwrap().trim(),
        "sync"
    );
    assert!(!home.state().exists());
}

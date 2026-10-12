//! The daemon's own log file when launchd gives it none (macOS).
//!
//! The installer registers the daemon through one machine-wide LaunchAgent in
//! `/Library/LaunchAgents`, shared by every user who logs in, so the plist cannot
//! name a per-user log path; and launchd takes `StandardOutPath` and
//! `StandardErrorPath` literally (no `~`, no variables): a path it cannot open
//! fails every spawn with `EX_CONFIG`. The plist therefore has no log path,
//! launchd leaves stdout and stderr on `/dev/null`, and the daemon points both at
//! `<state dir>/logs/nodespaced.log` itself, before anything is logged. That is the
//! file core's app registration names and `nodespace logs` reads, and core's
//! stdio rotation (`nodespace_daemon::stdio_log_rotation`) keeps it bounded.
//!
//! Only `/dev/null` on both stdout and stderr is replaced. A file, a pipe or a
//! terminal is what whoever started the daemon chose, and is left alone; the log
//! file is still created, with one line saying this run writes elsewhere, so that
//! `nodespace logs` (which prefers this file) never shows another install's log as
//! this daemon's.
//!
//! The file is opened so that nothing else can choose where the log goes: the
//! `logs` directory must be a real directory (not a symlink) owned by this user,
//! and is narrowed to owner-only; the file is opened relative to that directory
//! with no symlink followed, never truncated, and must be a regular file of this
//! user's with one link, narrowed to owner-only. A failure leaves stdio on
//! `/dev/null`, says why in the system log, and the daemon starts as before.

use std::ffi::CString;
use std::fs::{File, OpenOptions};
use std::io;
use std::mem::ManuallyDrop;
use std::os::fd::{AsRawFd, FromRawFd, RawFd};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

/// The log's file name in the `logs` directory, as core's app registration
/// names it.
const LOG_FILE_NAME: &str = "nodespaced.log";

/// The directory the log lives in, under the daemon's state directory.
fn log_dir(state_dir: &Path) -> PathBuf {
    state_dir.join("logs")
}

/// Points stdout and stderr at the daemon's log file when both are `/dev/null`.
/// Call once, before logging is set up and before any other thread starts.
pub(crate) fn redirect_null_stdio_to_log() {
    if !(is_null_device(libc::STDOUT_FILENO) && is_null_device(libc::STDERR_FILENO)) {
        note_output_elsewhere();
        return;
    }
    let dir = match nodespace_daemon::nodespace_dir() {
        Ok(state_dir) => log_dir(&state_dir),
        Err(e) => return report_no_log(&format!("{e:#}")),
    };
    // SAFETY: `geteuid` has no preconditions and cannot fail.
    let owner = unsafe { libc::geteuid() };
    if let Err(e) = open_log(&dir, owner).and_then(|log| point_stdio_at(&log)) {
        report_no_log(&format!("{}: {e}", dir.join(LOG_FILE_NAME).display()));
    }
}

/// Makes sure the log file exists when this run's output goes somewhere else (a terminal, a
/// pipe or a file the starter chose), with one line saying so. `nodespace logs` reads
/// `<state dir>/logs/nodespaced.log` first and otherwise falls back to another install's log
/// (Homebrew's, for one), so a hand-started daemon would show that stale file as its own. A
/// failure is ignored: the daemon's output is unaffected and there is nothing to add to it.
fn note_output_elsewhere() {
    let Ok(state_dir) = nodespace_daemon::nodespace_dir() else {
        return;
    };
    // SAFETY: `geteuid` has no preconditions and cannot fail.
    let owner = unsafe { libc::geteuid() };
    let _ = note_output_elsewhere_in(
        &log_dir(&state_dir),
        owner,
        &[libc::STDOUT_FILENO, libc::STDERR_FILENO],
    );
}

/// The line [`note_output_elsewhere`] appends to the log.
fn output_elsewhere_line() -> String {
    format!(
        "{} nodespaced {}: started with its output on a terminal or a redirect; this run does not write to this file\n",
        chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        env!("CARGO_PKG_VERSION")
    )
}

/// Appends the line to the log in `dir` unless one of `outputs` (stdout and stderr) already is
/// that very file (a service manager that names it, or a redirect to it): then the run's own
/// output is in it.
fn note_output_elsewhere_in(dir: &Path, owner: libc::uid_t, outputs: &[RawFd]) -> io::Result<()> {
    use std::io::Write;
    let mut log = open_log(dir, owner)?;
    let meta = log.metadata()?;
    let is_log = |fd: RawFd| {
        // SAFETY: the fd is borrowed for one `fstat` and never closed (`ManuallyDrop`);
        // an invalid fd only makes `metadata` fail.
        let borrowed = ManuallyDrop::new(unsafe { File::from_raw_fd(fd) });
        borrowed
            .metadata()
            .is_ok_and(|m| m.dev() == meta.dev() && m.ino() == meta.ino())
    };
    if outputs.iter().any(|&fd| is_log(fd)) {
        return Ok(());
    }
    log.write_all(output_elsewhere_line().as_bytes())
}

/// Says why there is no log file. Stderr is `/dev/null` on this path, so the
/// reason goes to the system log, where
/// `log show --predicate 'process == "nodespaced"'` finds it.
fn report_no_log(reason: &str) {
    let Ok(message) = CString::new(format!(
        "nodespaced: no log file, stdout and stderr stay on /dev/null: {reason}"
    )) else {
        return;
    };
    // SAFETY: a constant `%s` format with one NUL-terminated string argument that
    // outlives the call.
    unsafe { libc::syslog(libc::LOG_WARNING, c"%s".as_ptr(), message.as_ptr()) };
}

/// Whether `fd` is open on `/dev/null` (the same character device, not merely
/// some character device: a terminal is one too).
fn is_null_device(fd: RawFd) -> bool {
    let Ok(null) = std::fs::metadata("/dev/null") else {
        return false;
    };
    // SAFETY: the fd is borrowed for one `fstat` and never closed (`ManuallyDrop`);
    // an invalid fd only makes `metadata` fail.
    let borrowed = ManuallyDrop::new(unsafe { File::from_raw_fd(fd) });
    let Ok(meta) = borrowed.metadata() else {
        return false;
    };
    meta.file_type().is_char_device() && meta.rdev() == null.rdev()
}

/// Opens (creating it if needed) the log file in `dir` for appending, refusing
/// anything `owner` does not control. See the module documentation.
fn open_log(dir: &Path, owner: libc::uid_t) -> io::Result<File> {
    let dir = open_log_dir(dir, owner)?;
    open_log_file(&dir, owner)
}

/// Creates `dir` (and missing parents) owner-only, then opens it without
/// following a symlink and checks it belongs to `owner`, narrowing it to
/// owner-only. The returned handle is what the file is opened against, so the
/// directory cannot be swapped between the check and the open.
fn open_log_dir(dir: &Path, owner: libc::uid_t) -> io::Result<File> {
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    let handle = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(dir)
        .map_err(|e| refused(format!("{} is not a plain directory ({e})", dir.display())))?;
    let meta = handle.metadata()?;
    if meta.uid() != owner {
        return Err(refused(format!(
            "{} belongs to uid {}, not {owner}",
            dir.display(),
            meta.uid()
        )));
    }
    if meta.mode() & 0o077 != 0 {
        handle.set_permissions(std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(handle)
}

/// Opens the log file in `dir` for appending: created 0600 when missing, never
/// truncated, never through a symlink, and never a FIFO or device (the open does
/// not block, and anything but a regular file is refused). An existing file must
/// belong to `owner` and have one link, and is narrowed to owner-only.
fn open_log_file(dir: &File, owner: libc::uid_t) -> io::Result<File> {
    let name = CString::new(LOG_FILE_NAME)?;
    let flags = libc::O_WRONLY
        | libc::O_APPEND
        | libc::O_CREAT
        | libc::O_NOFOLLOW
        | libc::O_NONBLOCK
        | libc::O_CLOEXEC;
    let mode: libc::c_uint = 0o600;
    // SAFETY: `dir` is an open directory and `name` a NUL-terminated string that
    // outlives the call; the mode argument is read because `O_CREAT` is set.
    let fd = unsafe { libc::openat(dir.as_raw_fd(), name.as_ptr(), flags, mode) };
    if fd == -1 {
        let e = io::Error::last_os_error();
        return Err(refused(format!("cannot open {LOG_FILE_NAME} ({e})")));
    }
    // SAFETY: `fd` was just opened and nothing else owns it.
    let file = unsafe { File::from_raw_fd(fd) };
    let meta = file.metadata()?;
    if !meta.file_type().is_file() {
        return Err(refused(format!("{LOG_FILE_NAME} is not a regular file")));
    }
    if meta.uid() != owner {
        return Err(refused(format!(
            "{LOG_FILE_NAME} belongs to uid {}, not {owner}",
            meta.uid()
        )));
    }
    if meta.nlink() != 1 {
        return Err(refused(format!(
            "{LOG_FILE_NAME} has {} links",
            meta.nlink()
        )));
    }
    if meta.mode() & 0o077 != 0 {
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    // The non-blocking open only guarded against a FIFO; writes to the log block
    // as stdio normally does.
    // SAFETY: plain `fcntl` flag calls on an fd this function owns.
    let cleared = unsafe {
        let status = libc::fcntl(fd, libc::F_GETFL);
        status != -1 && libc::fcntl(fd, libc::F_SETFL, status & !libc::O_NONBLOCK) != -1
    };
    if !cleared {
        return Err(io::Error::last_os_error());
    }
    Ok(file)
}

/// Points stdout and stderr at `log`. `dup2` clears close-on-exec on the new
/// descriptors, as for any inherited stdio.
fn point_stdio_at(log: &File) -> io::Result<()> {
    for fd in [libc::STDOUT_FILENO, libc::STDERR_FILENO] {
        // SAFETY: both descriptors are open; `fd` stays owned by the process's stdio.
        if unsafe { libc::dup2(log.as_raw_fd(), fd) } == -1 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

fn refused(reason: String) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, reason)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::os::unix::fs::symlink;
    use std::time::Duration;

    fn euid() -> libc::uid_t {
        // SAFETY: `geteuid` has no preconditions and cannot fail.
        unsafe { libc::geteuid() }
    }

    fn mode(path: &Path) -> u32 {
        std::fs::symlink_metadata(path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777
    }

    fn set_mode(path: &Path, mode: u32) {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    #[test]
    fn the_log_is_the_file_core_and_its_cli_name() {
        assert_eq!(
            log_dir(Path::new("/h/.nodespace")).join(LOG_FILE_NAME),
            Path::new("/h/.nodespace/logs/nodespaced.log")
        );
    }

    #[test]
    fn a_missing_directory_and_file_are_created_owner_only() {
        let home = tempfile::tempdir().unwrap();
        let state = home.path().join(".nodespace");
        let dir = log_dir(&state);

        let mut log = open_log(&dir, euid()).unwrap();
        log.write_all(b"first line\n").unwrap();

        assert_eq!(
            mode(&state),
            0o700,
            "a missing parent is created owner-only too"
        );
        assert_eq!(mode(&dir), 0o700);
        assert_eq!(mode(&dir.join(LOG_FILE_NAME)), 0o600);
        assert_eq!(
            std::fs::read_to_string(dir.join(LOG_FILE_NAME)).unwrap(),
            "first line\n"
        );
    }

    #[test]
    fn an_existing_log_is_appended_to_never_truncated() {
        let home = tempfile::tempdir().unwrap();
        let dir = log_dir(home.path());
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(LOG_FILE_NAME), "earlier run\n").unwrap();

        let mut log = open_log(&dir, euid()).unwrap();
        log.write_all(b"this run\n").unwrap();

        assert_eq!(
            std::fs::read_to_string(dir.join(LOG_FILE_NAME)).unwrap(),
            "earlier run\nthis run\n"
        );
    }

    #[test]
    fn a_wider_directory_and_file_are_narrowed_to_owner_only() {
        let home = tempfile::tempdir().unwrap();
        let dir = log_dir(home.path());
        std::fs::create_dir_all(&dir).unwrap();
        set_mode(&dir, 0o755);
        std::fs::write(dir.join(LOG_FILE_NAME), "").unwrap();
        set_mode(&dir.join(LOG_FILE_NAME), 0o644);

        open_log(&dir, euid()).unwrap();

        assert_eq!(mode(&dir), 0o700);
        assert_eq!(mode(&dir.join(LOG_FILE_NAME)), 0o600);
    }

    #[test]
    fn a_directory_that_is_a_symlink_is_refused() {
        let home = tempfile::tempdir().unwrap();
        let elsewhere = home.path().join("elsewhere");
        std::fs::create_dir(&elsewhere).unwrap();
        set_mode(&elsewhere, 0o700);
        let dir = log_dir(home.path());
        symlink(&elsewhere, &dir).unwrap();

        let err = open_log(&dir, euid()).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied, "{err}");
        assert!(!elsewhere.join(LOG_FILE_NAME).exists());
    }

    #[test]
    fn a_log_file_that_is_a_symlink_is_refused_and_its_target_untouched() {
        let home = tempfile::tempdir().unwrap();
        let victim = home.path().join("victim");
        std::fs::write(&victim, "precious\n").unwrap();
        let dir = log_dir(home.path());
        std::fs::create_dir(&dir).unwrap();
        symlink(&victim, dir.join(LOG_FILE_NAME)).unwrap();

        let err = open_log(&dir, euid()).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied, "{err}");
        assert_eq!(std::fs::read_to_string(&victim).unwrap(), "precious\n");
    }

    #[test]
    fn a_directory_owned_by_someone_else_is_refused_and_nothing_is_created() {
        let home = tempfile::tempdir().unwrap();
        let dir = log_dir(home.path());
        std::fs::create_dir(&dir).unwrap();
        set_mode(&dir, 0o755);

        let err = open_log(&dir, euid() + 1).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied, "{err}");
        assert!(!dir.join(LOG_FILE_NAME).exists());
        assert_eq!(
            mode(&dir),
            0o755,
            "someone else's directory is not re-moded"
        );
    }

    #[test]
    fn a_log_file_owned_by_someone_else_is_refused() {
        let home = tempfile::tempdir().unwrap();
        let dir = log_dir(home.path());
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join(LOG_FILE_NAME), "").unwrap();
        set_mode(&dir.join(LOG_FILE_NAME), 0o644);
        let handle = open_log_dir(&dir, euid()).unwrap();

        let err = open_log_file(&handle, euid() + 1).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied, "{err}");
        assert_eq!(
            mode(&dir.join(LOG_FILE_NAME)),
            0o644,
            "someone else's file is not re-moded"
        );
    }

    #[test]
    fn a_hard_linked_log_file_is_refused() {
        let home = tempfile::tempdir().unwrap();
        let other = home.path().join("other");
        std::fs::write(&other, "other file\n").unwrap();
        let dir = log_dir(home.path());
        std::fs::create_dir(&dir).unwrap();
        std::fs::hard_link(&other, dir.join(LOG_FILE_NAME)).unwrap();

        let err = open_log(&dir, euid()).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied, "{err}");
        assert_eq!(std::fs::read_to_string(&other).unwrap(), "other file\n");
    }

    /// A FIFO at the log path must not hang startup: the open does not block and
    /// a non-regular file is refused.
    #[test]
    fn a_fifo_at_the_log_path_is_refused_without_blocking() {
        let home = tempfile::tempdir().unwrap();
        let dir = log_dir(home.path());
        std::fs::create_dir(&dir).unwrap();
        let fifo = CString::new(dir.join(LOG_FILE_NAME).as_os_str().as_encoded_bytes()).unwrap();
        // SAFETY: a NUL-terminated path that outlives the call.
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);

        let (tx, rx) = std::sync::mpsc::channel();
        let owner = euid();
        std::thread::spawn(move || {
            let _ = tx.send(open_log(&dir, owner).map(|_| ()));
        });
        let outcome = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("opening the log blocked on a FIFO");

        assert!(outcome.is_err(), "a FIFO must not become the log");
    }

    /// With a reader on the FIFO the open succeeds, and the file type check is
    /// what refuses it.
    #[test]
    fn a_fifo_with_a_reader_is_refused_as_not_a_regular_file() {
        let home = tempfile::tempdir().unwrap();
        let dir = log_dir(home.path());
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join(LOG_FILE_NAME);
        let fifo = CString::new(path.as_os_str().as_encoded_bytes()).unwrap();
        // SAFETY: a NUL-terminated path that outlives the call.
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
        let _reader = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&path)
            .unwrap();

        let err = open_log(&dir, euid()).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied, "{err}");
        assert!(err.to_string().contains("not a regular file"), "{err}");
    }

    #[test]
    fn output_elsewhere_creates_the_log_owner_only_with_one_line_saying_so() {
        let home = tempfile::tempdir().unwrap();
        let dir = log_dir(&home.path().join(".nodespace"));

        note_output_elsewhere_in(&dir, euid(), &[]).unwrap();

        let path = dir.join(LOG_FILE_NAME);
        assert_eq!(mode(&path), 0o600);
        assert_eq!(mode(&dir), 0o700);
        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(text.lines().count(), 1, "{text}");
        assert!(
            text.contains("this run does not write to this file"),
            "{text}"
        );
        assert!(text.contains(env!("CARGO_PKG_VERSION")), "{text}");
    }

    #[test]
    fn output_elsewhere_appends_after_earlier_runs_and_never_truncates() {
        let home = tempfile::tempdir().unwrap();
        let dir = log_dir(home.path());
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(LOG_FILE_NAME), "earlier run\n").unwrap();

        note_output_elsewhere_in(&dir, euid(), &[]).unwrap();

        let text = std::fs::read_to_string(dir.join(LOG_FILE_NAME)).unwrap();
        assert!(text.starts_with("earlier run\n"), "{text}");
        assert_eq!(text.lines().count(), 2, "{text}");
    }

    #[test]
    fn output_elsewhere_refuses_what_the_log_open_refuses() {
        let home = tempfile::tempdir().unwrap();
        let victim = home.path().join("victim");
        std::fs::write(&victim, "precious\n").unwrap();
        let dir = log_dir(home.path());
        std::fs::create_dir(&dir).unwrap();
        symlink(&victim, dir.join(LOG_FILE_NAME)).unwrap();

        assert!(note_output_elsewhere_in(&dir, euid(), &[]).is_err());
        assert_eq!(std::fs::read_to_string(&victim).unwrap(), "precious\n");
    }

    /// When an output of this process is the log file, the run's output is in it: no line.
    #[test]
    fn output_elsewhere_adds_nothing_when_an_output_already_is_the_log() {
        let home = tempfile::tempdir().unwrap();
        let dir = log_dir(home.path());
        let as_stdout = open_log(&dir, euid()).unwrap();

        note_output_elsewhere_in(&dir, euid(), &[as_stdout.as_raw_fd()]).unwrap();

        assert_eq!(
            std::fs::read_to_string(dir.join(LOG_FILE_NAME)).unwrap(),
            ""
        );
        // Another file as the output is somewhere else: the line is written.
        let other = tempfile::tempfile().unwrap();
        note_output_elsewhere_in(&dir, euid(), &[other.as_raw_fd()]).unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.join(LOG_FILE_NAME))
                .unwrap()
                .lines()
                .count(),
            1
        );
    }

    #[test]
    fn only_dev_null_counts_as_null() {
        let null = File::open("/dev/null").unwrap();
        assert!(is_null_device(null.as_raw_fd()));

        let zero = File::open("/dev/zero").unwrap();
        assert!(
            !is_null_device(zero.as_raw_fd()),
            "another character device (a terminal is one) is not /dev/null"
        );

        let file = tempfile::tempfile().unwrap();
        assert!(!is_null_device(file.as_raw_fd()));

        let mut fds = [0 as RawFd; 2];
        // SAFETY: `fds` has room for the two descriptors `pipe` writes.
        assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
        // SAFETY: both descriptors were just created and are owned here.
        let (read, write) = unsafe { (File::from_raw_fd(fds[0]), File::from_raw_fd(fds[1])) };
        assert!(!is_null_device(write.as_raw_fd()));
        drop((read, write));
    }
}

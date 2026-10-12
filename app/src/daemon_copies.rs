//! Plain copies of the bundled daemon and CLI in `~/.nodespace/bin`, made before core's launcher
//! looks at them (macOS).
//!
//! Core's launcher (the daemon setup in `nodespace_app_lib`) installs each bundled sidecar
//! (`Contents/MacOS/nodespaced` and `Contents/MacOS/nodespace`) into `~/.nodespace/bin` and signs
//! its copy ad hoc. On every launch it treats an installed copy as up to date only when the copy
//! has the bundled file's size and its signature verifies. A signed release bundle carries a
//! Developer ID signature, which is larger than the ad-hoc one, so for a release that check never
//! passed: every launch copied the daemon again, stopped the running daemon, and registered a
//! per-user LaunchAgent under the shared label next to the installer's machine-wide one. The
//! daemon that then ran was the ad-hoc copy, whose code identity is not the notarized binary's
//! (keychain items are bound to the identity that wrote them).
//!
//! A plain copy keeps the bundled signature: it has the bundled size, it verifies, and its code
//! identity is the one the installer's `/usr/local/bin/nodespaced` has. `main` makes these copies
//! before it hands over to core, so core finds them up to date and, when this product's daemon
//! already answers, uses the running daemon (ADR-084 section 4.3, "Match"). An installed copy
//! that a running process was started from is not replaced here: core's launcher sees the size
//! difference and stops and restarts that daemon itself (a differing copy of the same size is
//! not noticed by core either way, as before), and a copy replaced under a running daemon here
//! would hide that update from it.

use std::fs;
use std::io::{self, Read};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

/// The sidecars core's launcher installs into `~/.nodespace/bin`: the daemon and the CLI. They
/// sit beside the app's executable in the bundle (Tauri's `externalBin`).
const SIDECARS: [&str; 2] = ["nodespaced", "nodespace"];

/// Where core's launcher installs them, relative to the home directory.
const INSTALL_DIR: &str = ".nodespace/bin";

/// How much of each file is compared at a time.
const CHUNK: usize = 1 << 20;

/// What [`refresh`] did with one installed copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// The installed copy already has the bundled file's bytes.
    Current,
    /// A plain copy of the bundled file was put in place.
    Copied,
    /// The installed copy differs, but a running process was started from it: left as it is.
    InUse,
    /// There is no bundled file at that path, so there is nothing to copy.
    NoBundledFile,
}

// RELIES ON core's up-to-date checks in packages/desktop-app/app-lib/src/daemon_setup.rs
// (`extract_sidecar_if_changed`: same size and a verifying signature; `kill_stale_daemon_sync`:
// same size), registered in canary/mirrors.json. If core changes what it compares, check that a
// plain copy still passes, or drop this module once core compares something re-signing keeps.
/// Brings the installed copies in `~/.nodespace/bin` in line with the bundled sidecars beside
/// this executable. Called by `main` before core's launcher runs. A failure is reported on
/// stderr and leaves that copy to core's launcher, as before.
pub(crate) fn refresh_installed_sidecars() {
    let Some(home) = std::env::var_os("HOME").map(PathBuf::from) else {
        return;
    };
    let Some(bundle_dir) = std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(Path::to_path_buf))
    else {
        return;
    };
    let install_dir = home.join(INSTALL_DIR);
    for name in SIDECARS {
        let bundled = bundle_dir.join(name);
        let installed = install_dir.join(name);
        match refresh(&bundled, &installed, started_from) {
            Ok(Outcome::Current | Outcome::Copied | Outcome::NoBundledFile) => {}
            Ok(Outcome::InUse) => eprintln!(
                "nodespace-sync-app: {} differs from {} but is running; core's launcher replaces it",
                installed.display(),
                bundled.display()
            ),
            Err(error) => eprintln!(
                "nodespace-sync-app: could not copy {} to {}: {error}; core's launcher installs its \
                 own copy",
                bundled.display(),
                installed.display()
            ),
        }
    }
}

/// Makes `installed` a plain copy of `bundled`, unless it already has the same bytes or
/// `in_use(installed)` says a running process was started from it. `in_use` is a parameter so a
/// test can stand in for the process table.
pub(crate) fn refresh(
    bundled: &Path,
    installed: &Path,
    in_use: impl Fn(&Path) -> bool,
) -> io::Result<Outcome> {
    if !bundled.is_file() {
        return Ok(Outcome::NoBundledFile);
    }
    if same_bytes(bundled, installed)? {
        return Ok(Outcome::Current);
    }
    if installed.exists() && in_use(installed) {
        return Ok(Outcome::InUse);
    }
    copy_into_place(bundled, installed)?;
    Ok(Outcome::Copied)
}

/// Whether the file at `installed` exists and has exactly the bytes of `bundled`.
fn same_bytes(bundled: &Path, installed: &Path) -> io::Result<bool> {
    let installed_len = match fs::metadata(installed) {
        Ok(meta) => meta.len(),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    if fs::metadata(bundled)?.len() != installed_len {
        return Ok(false);
    }
    let mut left = fs::File::open(bundled)?;
    let mut right = fs::File::open(installed)?;
    let mut left_buf = vec![0u8; CHUNK];
    let mut right_buf = vec![0u8; CHUNK];
    loop {
        let read = fill(&mut left, &mut left_buf)?;
        if fill(&mut right, &mut right_buf)? != read || left_buf[..read] != right_buf[..read] {
            return Ok(false);
        }
        if read == 0 {
            return Ok(true);
        }
    }
}

/// Reads into `buf` until it is full or the file ends, and returns how much was read.
fn fill(file: &mut fs::File, buf: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match file.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(read) => filled += read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(filled)
}

/// Copies `bundled` to a staging file beside `installed` and renames it into place, so a daemon
/// that launchd starts meanwhile never maps a partly written file. The copy is a plain one
/// (`std::fs::copy` clones the file on APFS), so the code signature stays as it is.
fn copy_into_place(bundled: &Path, installed: &Path) -> io::Result<()> {
    let (Some(dir), Some(name)) = (installed.parent(), installed.file_name()) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} has no parent directory", installed.display()),
        ));
    };
    fs::create_dir_all(dir)?;
    let staging = dir.join(format!(
        ".{}.sync-copy-{}",
        name.to_string_lossy(),
        std::process::id()
    ));
    let placed = fs::copy(bundled, &staging)
        .and_then(|_| fs::set_permissions(&staging, fs::Permissions::from_mode(0o755)))
        .and_then(|()| fs::rename(&staging, installed));
    if placed.is_err() {
        let _ = fs::remove_file(&staging);
    }
    placed
}

/// Whether a process of this user was started from `path`: one whose command line, as `ps`
/// reports it, begins with exactly that path. When the process table cannot be read the answer
/// is yes, which leaves the copy to core's launcher.
fn started_from(path: &Path) -> bool {
    let Ok(output) = Command::new("/bin/ps")
        .args(["-x", "-ww", "-o", "args="])
        .output()
    else {
        return true;
    };
    if !output.status.success() {
        return true;
    }
    let path = path.to_string_lossy();
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .any(|line| starts_with_program(line.trim_start(), &path))
}

/// Whether `command_line` runs the program at `path`: it is `path`, or `path` followed by its
/// arguments.
fn starts_with_program(command_line: &str, path: &str) -> bool {
    command_line
        .strip_prefix(path)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with(' '))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::MetadataExt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A scratch directory, removed when the test ends.
    struct Scratch(PathBuf);

    impl std::ops::Deref for Scratch {
        type Target = Path;
        fn deref(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn scratch(tag: &str) -> Scratch {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "ns-daemon-copies-{tag}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("scratch dir");
        Scratch(dir)
    }

    fn never_in_use(_: &Path) -> bool {
        false
    }

    fn mode(path: &Path) -> u32 {
        fs::metadata(path).expect("metadata").permissions().mode() & 0o777
    }

    #[test]
    fn a_missing_copy_is_made_from_the_bundled_bytes() {
        let dir = scratch("missing");
        let bundled = dir.join("bundle/nodespaced");
        fs::create_dir_all(bundled.parent().unwrap()).unwrap();
        fs::write(&bundled, b"developer id signed daemon").unwrap();
        let installed = dir.join("home/.nodespace/bin/nodespaced");

        let outcome = refresh(&bundled, &installed, never_in_use).expect("refresh");

        assert_eq!(outcome, Outcome::Copied);
        assert_eq!(fs::read(&installed).unwrap(), b"developer id signed daemon");
        assert_eq!(mode(&installed), 0o755);
        let leftovers: Vec<_> = fs::read_dir(installed.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(leftovers, ["nodespaced"], "no staging file is left behind");
    }

    #[test]
    fn an_identical_copy_is_left_as_it_is() {
        let dir = scratch("identical");
        let bundled = dir.join("nodespaced.bundled");
        let installed = dir.join("nodespaced");
        fs::write(&bundled, b"same bytes").unwrap();
        fs::write(&installed, b"same bytes").unwrap();
        let inode = fs::metadata(&installed).unwrap().ino();

        let outcome = refresh(&bundled, &installed, |_| {
            panic!("the process table is not consulted for a copy that is current")
        })
        .expect("refresh");

        assert_eq!(outcome, Outcome::Current);
        assert_eq!(
            fs::metadata(&installed).unwrap().ino(),
            inode,
            "not rewritten"
        );
    }

    #[test]
    fn a_copy_of_the_same_size_with_other_bytes_is_replaced() {
        let dir = scratch("same-size");
        let bundled = dir.join("nodespaced.bundled");
        let installed = dir.join("nodespaced");
        fs::write(&bundled, b"new build!").unwrap();
        fs::write(&installed, b"old build!").unwrap();

        let outcome = refresh(&bundled, &installed, never_in_use).expect("refresh");

        assert_eq!(outcome, Outcome::Copied);
        assert_eq!(fs::read(&installed).unwrap(), b"new build!");
    }

    #[test]
    fn a_copy_of_another_size_is_replaced() {
        let dir = scratch("other-size");
        let bundled = dir.join("nodespaced.bundled");
        let installed = dir.join("nodespaced");
        fs::write(&bundled, b"developer id signed: the larger signature").unwrap();
        fs::write(&installed, b"ad hoc").unwrap();

        let outcome = refresh(&bundled, &installed, never_in_use).expect("refresh");

        assert_eq!(outcome, Outcome::Copied);
        assert_eq!(
            fs::read(&installed).unwrap(),
            b"developer id signed: the larger signature"
        );
    }

    #[test]
    fn files_longer_than_one_chunk_are_compared_to_the_end() {
        let dir = scratch("chunks");
        let bundled = dir.join("nodespaced.bundled");
        let installed = dir.join("nodespaced");
        let mut bytes = vec![7u8; CHUNK * 2 + 3];
        fs::write(&bundled, &bytes).unwrap();
        *bytes.last_mut().unwrap() = 8;
        fs::write(&installed, &bytes).unwrap();

        assert!(!same_bytes(&bundled, &installed).unwrap());
        fs::copy(&bundled, &installed).unwrap();
        assert!(same_bytes(&bundled, &installed).unwrap());
    }

    #[test]
    fn a_differing_copy_a_process_runs_from_is_left_to_core() {
        let dir = scratch("in-use");
        let bundled = dir.join("nodespaced.bundled");
        let installed = dir.join("nodespaced");
        fs::write(&bundled, b"new build").unwrap();
        fs::write(&installed, b"old build that is running").unwrap();

        let outcome = refresh(&bundled, &installed, |path| path == installed).expect("refresh");

        assert_eq!(outcome, Outcome::InUse);
        assert_eq!(fs::read(&installed).unwrap(), b"old build that is running");
    }

    #[test]
    fn nothing_is_written_without_a_bundled_file() {
        let dir = scratch("no-bundle");
        let installed = dir.join("bin/nodespaced");

        let outcome = refresh(&dir.join("absent"), &installed, never_in_use).expect("refresh");

        assert_eq!(outcome, Outcome::NoBundledFile);
        assert!(!installed.exists());
        assert!(!dir.join("bin").exists());
    }

    #[test]
    fn a_command_line_runs_the_program_only_at_a_word_boundary() {
        let path = "/Users/a/.nodespace/bin/nodespaced";
        assert!(starts_with_program(path, path));
        assert!(starts_with_program(&format!("{path} --tray"), path));
        assert!(!starts_with_program(&format!("{path}-old --tray"), path));
        assert!(!starts_with_program(
            "/usr/local/bin/nodespaced --tray",
            path
        ));
        assert!(!starts_with_program(&format!("/bin/sh {path}"), path));
    }

    /// The process table check against a real process: a copy of `sleep` started from a scratch
    /// path is found while it runs and not after it exits. (The copy is re-signed ad hoc: macOS
    /// kills a copy of a platform binary that runs from outside the system volume.)
    #[test]
    fn a_running_process_is_found_by_the_path_it_was_started_from() {
        let dir = scratch("ps");
        let program = dir.join("nodespaced");
        fs::copy("/bin/sleep", &program).unwrap();
        assert!(codesign(&["--force", "--sign", "-"], &program));
        let mut child = Command::new(&program).arg("30").spawn().expect("spawn");

        let found = started_from(&program);
        let other = started_from(&dir.join("nodespace"));
        child.kill().expect("kill");
        child.wait().expect("wait");

        assert!(found, "the running copy is found");
        assert!(!other, "a path nothing runs from is not");
        assert!(!started_from(&program), "an exited process is not");
    }

    fn len(path: &Path) -> u64 {
        fs::metadata(path).expect("metadata").len()
    }

    fn codesign(args: &[&str], path: &Path) -> bool {
        Command::new("codesign")
            .args(args)
            .arg(path)
            .status()
            .expect("codesign runs")
            .success()
    }

    /// What core's launcher requires of an installed copy before it leaves the running daemon
    /// alone: the bundled file's size and a signature `codesign --verify --strict` accepts.
    /// `/bin/sleep`, signed by Apple, stands in for the Developer ID signed daemon: re-signed ad
    /// hoc, as core's launcher does with its own copy, it changes size; copied plainly, it keeps
    /// both its size and its signature.
    #[test]
    fn a_plain_copy_keeps_the_size_and_the_signature_core_checks() {
        let dir = scratch("signed");
        let bundled = dir.join("bundle/nodespaced");
        fs::create_dir_all(bundled.parent().unwrap()).unwrap();
        fs::copy("/bin/sleep", &bundled).unwrap();
        let resigned = dir.join("resigned");
        fs::copy(&bundled, &resigned).unwrap();
        assert!(codesign(&["--force", "--sign", "-"], &resigned));
        assert_ne!(
            len(&resigned),
            len(&bundled),
            "an ad-hoc signature changes the size, so core's copy never matches the bundle"
        );
        let installed = dir.join("home/.nodespace/bin/nodespaced");

        refresh(&bundled, &installed, never_in_use).expect("refresh");

        assert_eq!(len(&installed), len(&bundled));
        assert!(
            codesign(&["--verify", "--strict"], &installed),
            "the copy's signature verifies"
        );
    }
}

//! The macOS programs the update runs, by absolute path, so a test can name fakes and nothing
//! is found through `PATH`.

use std::path::{Path, PathBuf};
use std::process::Command;

#[derive(Debug, Clone)]
pub struct Tools {
    pub pkgutil: PathBuf,
    pub spctl: PathBuf,
    pub codesign: PathBuf,
    pub plutil: PathBuf,
    pub launchctl: PathBuf,
    pub open: PathBuf,
    pub osascript: PathBuf,
}

impl Tools {
    /// The system's own programs.
    pub fn system() -> Self {
        Self {
            pkgutil: "/usr/sbin/pkgutil".into(),
            spctl: "/usr/sbin/spctl".into(),
            codesign: "/usr/bin/codesign".into(),
            plutil: "/usr/bin/plutil".into(),
            launchctl: "/bin/launchctl".into(),
            open: "/usr/bin/open".into(),
            osascript: "/usr/bin/osascript".into(),
        }
    }
}

/// What a program printed and whether it succeeded.
#[derive(Debug, Clone)]
pub struct Ran {
    pub ok: bool,
    pub stdout: String,
    pub stderr: String,
}

impl Ran {
    /// stdout and stderr together (codesign and spctl report on stderr).
    pub fn text(&self) -> String {
        format!("{}\n{}", self.stdout, self.stderr)
    }
}

/// Run `program` with `args`, wait for it, and capture its output. It gets no environment of
/// this process: only a fixed PATH and the C locale (the parsers read English). A program that
/// cannot be started is a failed run.
pub fn run<I, S>(program: &Path, args: I) -> Ran
where
    I: IntoIterator<Item = S>,
    S: AsRef<std::ffi::OsStr>,
{
    match Command::new(program)
        .args(args)
        .env_clear()
        .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
        .env("LC_ALL", "C")
        .output()
    {
        Ok(out) => Ran {
            ok: out.status.success(),
            stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        },
        Err(e) => Ran {
            ok: false,
            stdout: String::new(),
            stderr: format!("could not run {}: {e}", program.display()),
        },
    }
}

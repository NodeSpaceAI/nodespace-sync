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
    /// The person who asked for the update (their uid): the installer gives the app to them.
    pub requester_uid: u32,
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
        // Every value is an argument, quoted by AppleScript and checked again by the script;
        // nothing is spliced into the script text.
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
                PRIVILEGED_SCRIPT.into(),
                pkg.as_os_str().to_owned(),
                sha256.into(),
                self.team.clone().into(),
                self.requester_uid.to_string().into(),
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

/// The AppleScript line that runs [`PRIVILEGED_SCRIPT`] as root behind the administrator
/// prompt, which names NodeSpace Sync. Its arguments: the script, the package, its SHA-256, the
/// team, the requester's uid, the prompt.
pub const INSTALLER_APPLESCRIPT: &str = "do shell script \"/bin/sh -c \" & quoted form of (item 1 of argv) & \" nodespace-update \" & quoted form of (item 2 of argv) & \" \" & quoted form of (item 3 of argv) & \" \" & quoted form of (item 4 of argv) & \" \" & quoted form of (item 5 of argv) with prompt (item 6 of argv) with administrator privileges";

/// What runs as root: copy the package into a new root-only directory, check the copy again (its
/// SHA-256, signed for distribution, notarized, the team's Developer ID Installer certificate),
/// record who asked for the update in a root-owned file for the package's postinstall (it gives
/// the app to that person), install the copy, and remove both. Nothing the person's account can
/// change is installed: the package they own is only read once, by the copy.
pub const PRIVILEGED_SCRIPT: &str = r#"set -u
PATH=/usr/bin:/bin:/usr/sbin:/sbin
export LC_ALL=C
PKGUTIL=/usr/sbin/pkgutil
INSTALLER=/usr/sbin/installer
SHARED_DIR="/Library/Application Support/NodeSpace"
TMP_BASE=/private/var/tmp
src=$1 sha=$2 team=$3 requester=$4
fail() { echo "NodeSpace Sync update: $1" >&2; exit "$2"; }
case "$sha" in *[!0-9a-f]*|'') fail "the checksum is not a SHA-256" 64;; esac
[ "${#sha}" -eq 64 ] || fail "the checksum is not a SHA-256" 64
case "$team" in *[!A-Z0-9]*|'') fail "the team is not a team identifier" 64;; esac
[ "${#team}" -eq 10 ] || fail "the team is not a team identifier" 64
case "$requester" in *[!0-9]*|''|0) fail "the requester is not a person's uid" 64;; esac
umask 077
work=$(/usr/bin/mktemp -d "$TMP_BASE/nodespace-update.XXXXXXXX") || fail "no private directory" 65
req="$SHARED_DIR/update-requester"
trap '/bin/rm -rf "$work"; /bin/rm -f "$req"' EXIT
pkg="$work/NodeSpace-Sync.pkg"
/bin/cp "$src" "$pkg" || fail "the package could not be copied" 65
got=$(/usr/bin/shasum -a 256 "$pkg" | /usr/bin/awk '{print $1}')
[ "$got" = "$sha" ] || fail "the package changed after it was checked" 66
sig=$("$PKGUTIL" --check-signature "$pkg") || fail "the package is not signed" 67
printf '%s\n' "$sig" | /usr/bin/grep -q '^ *Status: signed by a developer certificate issued by Apple for distribution$' || fail "the package is not signed for distribution" 67
printf '%s\n' "$sig" | /usr/bin/grep -q '^ *Notarization: trusted by the Apple notary service$' || fail "the package is not notarized" 67
printf '%s\n' "$sig" | /usr/bin/grep -Eq "^ *1\. Developer ID Installer: .* \($team\)$" || fail "the package is not signed by the team" 67
/bin/mkdir -p "$SHARED_DIR" || fail "no shared directory" 65
/bin/rm -f "$req"
(umask 022; printf '%s\n' "$requester" > "$req") || fail "could not record who asked" 65
"$INSTALLER" -pkg "$pkg" -target / || fail "the installer failed" 70
"#;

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
            requester_uid: 501,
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
        ]
        .join("\n")
            + "\n"
            + PRIVILEGED_SCRIPT
            + "\n"
            + pkg.to_str().unwrap()
            + "\n"
            + &"ab".repeat(32)
            + "\nABCDE12345\n501\nNodeSpace Sync wants to install version 0.1.21.\n";
        assert_eq!(args, expected);
        assert!(INSTALLER_APPLESCRIPT.contains("with administrator privileges"));
        assert!(INSTALLER_APPLESCRIPT.contains("with prompt (item 6 of argv)"));
        for i in 1..=5 {
            assert!(INSTALLER_APPLESCRIPT.contains(&format!("quoted form of (item {i} of argv)")));
        }
    }

    /// The privileged script with its tools and directories pointed into `dir`, run unprivileged.
    struct Privileged {
        dir: tempfile::TempDir,
    }

    impl Privileged {
        fn new(pkgutil_output: &str) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let d = dir.path();
            std::fs::create_dir_all(d.join("tmp")).unwrap();
            std::fs::create_dir_all(d.join("shared")).unwrap();
            std::fs::write(d.join("pkgutil.out"), pkgutil_output).unwrap();
            script(
                d,
                "pkgutil",
                &format!("cat '{}'", d.join("pkgutil.out").display()),
            );
            // The fake installer records the package it was given, its bytes, and the requester
            // file as it is during the install.
            script(
                d,
                "installer",
                &format!(
                    "echo \"$2\" > '{o}/installed.path'; cat \"$2\" > '{o}/installed.bytes'; cat '{o}/shared/update-requester' > '{o}/requester.seen'; [ -e '{o}/installer.fails' ] && exit 1; exit 0",
                    o = d.display()
                ),
            );
            Self { dir }
        }

        fn script_text(&self) -> String {
            let d = self.dir.path();
            PRIVILEGED_SCRIPT
                .replace(
                    "PKGUTIL=/usr/sbin/pkgutil",
                    &format!("PKGUTIL='{}'", d.join("pkgutil").display()),
                )
                .replace(
                    "INSTALLER=/usr/sbin/installer",
                    &format!("INSTALLER='{}'", d.join("installer").display()),
                )
                .replace(
                    "SHARED_DIR=\"/Library/Application Support/NodeSpace\"",
                    &format!("SHARED_DIR='{}'", d.join("shared").display()),
                )
                .replace(
                    "TMP_BASE=/private/var/tmp",
                    &format!("TMP_BASE='{}'", d.join("tmp").display()),
                )
        }

        fn run(&self, pkg: &Path, sha: &str, team: &str, requester: &str) -> std::process::Output {
            let text = self.script_text();
            assert_ne!(text, PRIVILEGED_SCRIPT);
            std::process::Command::new("/bin/sh")
                .arg("-c")
                .arg(text)
                .arg("nodespace-update")
                .args([
                    pkg.as_os_str(),
                    sha.as_ref(),
                    team.as_ref(),
                    requester.as_ref(),
                ])
                .output()
                .unwrap()
        }

        fn path(&self, name: &str) -> PathBuf {
            self.dir.path().join(name)
        }
    }

    const SIGNED: &str = "Package \"NodeSpace-Sync.pkg\":\n   Status: signed by a developer certificate issued by Apple for distribution\n   Notarization: trusted by the Apple notary service\n   Certificate Chain:\n    1. Developer ID Installer: NodeSpace (ABCDE12345)\n    2. Developer ID Certification Authority\n";

    fn sha_of(bytes: &[u8]) -> String {
        use sha2::Digest;
        sha2::Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }

    #[test]
    fn the_privileged_script_installs_a_checked_private_copy_and_records_the_requester() {
        let p = Privileged::new(SIGNED);
        let pkg = p.path("NodeSpace-Sync.pkg");
        std::fs::write(&pkg, b"the package").unwrap();
        let out = p.run(&pkg, &sha_of(b"the package"), "ABCDE12345", "501");
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let installed = std::fs::read_to_string(p.path("installed.path")).unwrap();
        assert!(
            installed.starts_with(p.path("tmp/nodespace-update.").to_str().unwrap()),
            "{installed}"
        );
        assert_eq!(
            std::fs::read(p.path("installed.bytes")).unwrap(),
            b"the package"
        );
        assert_eq!(
            std::fs::read_to_string(p.path("requester.seen")).unwrap(),
            "501\n"
        );
        // Both are gone afterwards.
        assert!(!p.path("shared/update-requester").exists());
        assert_eq!(std::fs::read_dir(p.path("tmp")).unwrap().count(), 0);
    }

    #[test]
    fn the_privileged_script_refuses_a_package_that_changed_or_is_not_the_teams() {
        // The package was replaced after the app checked it.
        let p = Privileged::new(SIGNED);
        let pkg = p.path("NodeSpace-Sync.pkg");
        std::fs::write(&pkg, b"another package").unwrap();
        let out = p.run(&pkg, &sha_of(b"the package"), "ABCDE12345", "501");
        assert_eq!(out.status.code(), Some(66));
        assert!(!p.path("installed.path").exists());
        assert_eq!(std::fs::read_dir(p.path("tmp")).unwrap().count(), 0);
        let sha = sha_of(b"another package");
        for (output, team) in [
            (SIGNED.replace("ABCDE12345", "ZZZZZ99999"), "ABCDE12345"),
            (
                SIGNED.replace("   Notarization: trusted by the Apple notary service\n", ""),
                "ABCDE12345",
            ),
            (
                SIGNED.replace("for distribution", "for development"),
                "ABCDE12345",
            ),
            (
                SIGNED.replace("Developer ID Installer", "Developer ID Application"),
                "ABCDE12345",
            ),
        ] {
            let p = Privileged::new(&output);
            let pkg = p.path("NodeSpace-Sync.pkg");
            std::fs::write(&pkg, b"another package").unwrap();
            let out = p.run(&pkg, &sha, team, "501");
            assert_eq!(out.status.code(), Some(67), "{output}");
            assert!(!p.path("installed.path").exists());
        }
        // Arguments that are not what the app passes.
        let p = Privileged::new(SIGNED);
        std::fs::write(&pkg, b"x").unwrap();
        for (sha, team, req) in [
            ("ab", "ABCDE12345", "501"),
            (&"AB".repeat(32)[..], "ABCDE12345", "501"),
            (&sha_of(b"x")[..], "ABC.*", "501"),
            (&sha_of(b"x")[..], "ABCDE12345", "0"),
            (&sha_of(b"x")[..], "ABCDE12345", "me"),
        ] {
            assert_eq!(
                p.run(&pkg, sha, team, req).status.code(),
                Some(64),
                "{sha} {team} {req}"
            );
        }
    }

    #[test]
    fn a_failed_install_reports_and_still_cleans_up() {
        let p = Privileged::new(SIGNED);
        std::fs::write(p.path("installer.fails"), "").unwrap();
        let pkg = p.path("NodeSpace-Sync.pkg");
        std::fs::write(&pkg, b"pkg").unwrap();
        let out = p.run(&pkg, &sha_of(b"pkg"), "ABCDE12345", "501");
        assert_eq!(out.status.code(), Some(70));
        assert!(!p.path("shared/update-requester").exists());
        assert_eq!(std::fs::read_dir(p.path("tmp")).unwrap().count(), 0);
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

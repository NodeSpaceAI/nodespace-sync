//! How the Sync daemon is launched and where it serves: the registration contract
//! of ADR-084 section 4.2, in pure functions that can be tested without a process.
//!
//! The Sync daemon is registered under the one shared service identity (label
//! `app.nodespace.daemon`), so it must be reachable where core's app and CLI look
//! for the daemon. The names come from `nodespace_proto::socket`, the same module
//! the app dials from, never from a copy.
//!
//! ## Arguments
//!
//! A release daemon accepts exactly the arguments core's launchers pass
//! (`nodespace_daemon::LAUNCHER_ARGS`, today `--tray`) and nothing else: an
//! unknown argument exits with status 2 before anything starts. It takes no
//! sign-in, email, password or configuration flag (ADR-096); configuration is the
//! plist environment alone.
//!
//! ## The socket override in release builds
//!
//! ADR-084 section 4.2 item 2 requires a release daemon to honour
//! `NODESPACED_SOCKET`, so it does, and core's app, CLI and daemon honour it the
//! same way. The variable can only come from the daemon's own environment (the
//! root-owned LaunchAgent plist, or the user's own shell); a release build has no
//! flag for it. The release daemon still narrows what the value may be: it must
//! be a non-empty absolute path with no NUL, a relative path is refused rather
//! than resolved against an unpredictable working directory, and the bind
//! afterwards fails closed unless the socket's directory is owner-only
//! (`bind_uds_owner_only`). Whoever can set the daemon's environment can already
//! run code as the user, so the override widens nothing; the checks stop a typo or
//! a stale value from binding somewhere surprising.

use std::path::{Path, PathBuf};

use anyhow::{bail, Result};

pub use nodespace_proto::socket::TRAY_FLAG;

/// The environment variable that overrides the socket, on every side.
#[cfg(any(test, not(debug_assertions)))]
pub const SOCKET_ENV_VAR: &str = nodespace_proto::socket::SOCKET_ENV_VAR;

/// Exit status for an argument the daemon does not recognise (the usage-error
/// status, the same one core's daemon uses).
#[cfg(not(debug_assertions))]
pub const USAGE_EXIT_CODE: i32 = 2;

/// The first argument after argv[0] that a release daemon does not accept.
/// Everything in core's `LAUNCHER_ARGS` is accepted; `--edition` and `--version`
/// are answered before this runs.
#[cfg(any(test, not(debug_assertions)))] // debug builds let clap parse the flags
pub fn first_unrecognized_arg(args: &[String]) -> Option<&str> {
    args.iter()
        .skip(1)
        .map(String::as_str)
        .find(|a| !nodespace_daemon::LAUNCHER_ARGS.contains(a))
}

/// Flags that print [`usage`] and exit. Answered before the arguments are parsed, so
/// they work in every build flavour (a release daemon accepts no other flag).
pub const HELP_FLAGS: &[&str] = &["--help", "-h"];

/// Whether the launch asked for the usage text.
pub fn help_requested(args: &[String]) -> bool {
    args.iter()
        .skip(1)
        .any(|a| HELP_FLAGS.contains(&a.as_str()))
}

/// What a launch may pass, printed for a help flag.
pub fn usage() -> String {
    format!(
        "Usage: nodespaced [{TRAY_FLAG}]\n\
         \n\
         The NodeSpace Sync daemon. Runs headless until it is stopped by a signal.\n\
         \n\
         Options:\n\
         \x20 {TRAY_FLAG:<13}Show the tray icon and run its event loop on the main thread\n\
         \x20 {:<13}Print the edition and exit\n\
         \x20 {:<13}Print the version and exit\n\
         \x20 {:<13}Print this help and exit\n",
        "--edition",
        "--version",
        HELP_FLAGS.join(", ")
    )
}

/// Whether the launch asked for the tray.
#[cfg(any(test, not(debug_assertions)))]
pub fn tray_requested(args: &[String]) -> bool {
    args.iter().skip(1).any(|a| a == TRAY_FLAG)
}

/// The socket override taken from the environment, validated.
///
/// `None` when the variable is unset or empty. An error for a value that is not an
/// absolute path, so the daemon fails to start with a clear message rather than
/// binding relative to wherever it happens to run.
#[cfg(any(test, not(debug_assertions)))]
pub fn socket_override_from_env(raw: Option<String>) -> Result<Option<PathBuf>> {
    let Some(raw) = raw.filter(|v| !v.is_empty()) else {
        return Ok(None);
    };
    if raw.contains('\0') || raw.contains('\u{FFFD}') {
        bail!("{SOCKET_ENV_VAR} is not a valid UTF-8 path without NUL bytes");
    }
    let path = PathBuf::from(&raw);
    if !path.is_absolute() {
        bail!("{SOCKET_ENV_VAR} must be an absolute path, got {raw:?}");
    }
    if path.file_name().is_none() {
        bail!("{SOCKET_ENV_VAR} must name a socket file, got {raw:?}");
    }
    Ok(Some(path))
}

/// The socket the daemon serves when nothing overrides it, for one build flavour,
/// in the state directory `state_dir`.
///
/// `user_id` is the dev harness's per-user identity. The default user (and every
/// release build) takes the shared name from `nodespace_proto::socket`, which is
/// what the app and the CLI dial; any other user id keeps its own
/// `daemon-<id>.sock` so two harness daemons on one machine never collide
/// (ADR-084 section 4). A user id is reachable only in debug builds.
pub fn default_socket_path_for(is_debug: bool, user_id: &str, state_dir: &Path) -> Result<PathBuf> {
    if user_id == "default" {
        return Ok(state_dir.join(nodespace_proto::socket::daemon_socket_name(is_debug)));
    }
    if user_id.is_empty() || user_id.contains('/') || user_id.contains("..") {
        bail!("invalid --user-id {user_id:?}: must not contain '/', '..', or be empty");
    }
    Ok(state_dir.join(format!("daemon-{user_id}.sock")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn argv(a: &[&str]) -> Vec<String> {
        std::iter::once("nodespaced")
            .chain(a.iter().copied())
            .map(String::from)
            .collect()
    }

    /// Every argument core's launchers pass is accepted, and puts the daemon in
    /// tray mode. Parses core's exported list, not a copy of it.
    #[test]
    fn every_launcher_argument_core_exports_is_accepted() {
        let launcher: Vec<&str> = nodespace_daemon::LAUNCHER_ARGS.to_vec();
        assert!(!launcher.is_empty());
        let args = argv(&launcher);
        assert_eq!(first_unrecognized_arg(&args), None);
        assert!(tray_requested(&args));
        assert_eq!(launcher, [TRAY_FLAG]);
    }

    #[test]
    fn a_help_flag_asks_for_the_usage_and_names_every_accepted_flag() {
        for flag in HELP_FLAGS {
            assert!(help_requested(&argv(&[flag])), "{flag}");
            assert!(help_requested(&argv(&[TRAY_FLAG, flag])), "{flag}");
        }
        assert!(!help_requested(&argv(&[])));
        assert!(!help_requested(&argv(&[TRAY_FLAG])));
        // argv[0] is the program, never a flag.
        assert!(!help_requested(&["--help".to_string()]));
        let usage = usage();
        for flag in nodespace_daemon::LAUNCHER_ARGS.iter().chain(&[
            "--edition",
            "--version",
            "--help",
            "-h",
        ]) {
            assert!(usage.contains(flag), "usage must list {flag}: {usage}");
        }
    }

    #[test]
    fn a_bare_launch_is_headless_and_has_nothing_unrecognized() {
        assert_eq!(first_unrecognized_arg(&argv(&[])), None);
        assert!(!tray_requested(&argv(&[])));
    }

    #[test]
    fn any_other_argument_is_refused() {
        for flag in [
            "--email",
            "--password",
            "--socket",
            "--user-id",
            "--auto-signin",
            "--grpc-addr",
            "--db-path",
            "-x",
            "bogus",
        ] {
            assert_eq!(
                first_unrecognized_arg(&argv(&[TRAY_FLAG, flag])),
                Some(flag),
                "{flag} must not be accepted by a release daemon"
            );
        }
    }

    #[test]
    fn the_socket_override_must_be_a_usable_absolute_path() {
        assert_eq!(socket_override_from_env(None).unwrap(), None);
        assert_eq!(socket_override_from_env(Some(String::new())).unwrap(), None);
        assert_eq!(
            socket_override_from_env(Some("/tmp/ns/a.sock".into())).unwrap(),
            Some(PathBuf::from("/tmp/ns/a.sock"))
        );
        for bad in [
            "a.sock",
            "./a.sock",
            "../a.sock",
            "~/a.sock",
            "/",
            "/a\0b",
            "/a\u{FFFD}.sock",
        ] {
            assert!(
                socket_override_from_env(Some(bad.into())).is_err(),
                "{bad:?} must be refused"
            );
        }
    }

    #[test]
    fn the_default_socket_is_core_s_shared_name_for_the_default_user() {
        let dir = Path::new("/h/.nodespace");
        assert_eq!(
            default_socket_path_for(false, "default", dir).unwrap(),
            dir.join("daemon.sock")
        );
        assert_eq!(
            default_socket_path_for(true, "default", dir).unwrap(),
            dir.join("daemon-dev.sock")
        );
    }

    #[test]
    fn harness_users_keep_their_own_sockets_and_cannot_escape_the_directory() {
        let dir = Path::new("/h/.nodespace");
        assert_eq!(
            default_socket_path_for(true, "co-a", dir).unwrap(),
            dir.join("daemon-co-a.sock")
        );
        for bad in ["", "../x", "a/b"] {
            assert!(default_socket_path_for(true, bad, dir).is_err());
        }
    }

    /// Drift guard: the socket, lock, pid and marker names the Sync daemon uses are
    /// the ones the app and the CLI use, because all of them come from
    /// `nodespace_proto::socket`. This pins the literal contract (ADR-084 section
    /// 4) AND checks that the daemon's default path equals the path the app builds
    /// (`<home>/` + `daemon_socket_relative`), for both flavours. If core renames a
    /// file, or this daemon stops using the shared function, this fails.
    #[test]
    fn the_daemon_and_the_app_agree_on_the_socket_and_its_companions() {
        use nodespace_proto::socket as shared;
        // The literal contract of ADR-084 section 4.
        assert_eq!(shared::daemon_socket_name(false), "daemon.sock");
        assert_eq!(shared::daemon_socket_name(true), "daemon-dev.sock");
        assert_eq!(shared::ui_pid_name(false), "ui.pid");
        assert_eq!(
            shared::incompatible_database_name(false),
            "incompatible-database.json"
        );
        let home = Path::new("/home/someone");
        for is_debug in [false, true] {
            // The app dials `home.join(daemon_socket_relative(is_debug))`; the
            // daemon, in the state directory under the same home.
            let app = home.join(shared::daemon_socket_relative(is_debug));
            let daemon =
                default_socket_path_for(is_debug, "default", &home.join(shared::STATE_DIR))
                    .unwrap();
            assert_eq!(daemon, app, "flavour debug={is_debug}");
            // The lock sits beside the socket under the shared name.
            let lock = nodespace_daemon::single_instance::lock_path_for(&daemon);
            assert_eq!(
                lock.file_name().unwrap().to_str().unwrap(),
                if is_debug {
                    "daemon-dev.lock"
                } else {
                    "daemon.lock"
                }
            );
        }
        // The release flavour is the one a shipped install uses.
        assert_eq!(
            shared::DAEMON_SOCKET_NAMES[0],
            shared::daemon_socket_name(false)
        );
    }

    /// The release socket this binary will actually use (`cfg!(debug_assertions)`
    /// selects the flavour) is never the retired per-user name.
    #[test]
    fn the_retired_default_user_socket_name_is_gone() {
        let p =
            default_socket_path_for(cfg!(debug_assertions), "default", Path::new("/s")).unwrap();
        assert!(!p.to_string_lossy().contains("daemon-default"));
    }
}

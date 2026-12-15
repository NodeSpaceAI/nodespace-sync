//! The helper's command line, which the app writes and the helper reads.

use std::path::PathBuf;
use std::time::Duration;

use crate::apply::{After, Plan};
use crate::verify::Route;

/// Everything the helper needs, named on its command line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HelperArgs {
    pub app: PathBuf,
    pub new_app: PathBuf,
    pub pkg: PathBuf,
    pub sha256: String,
    pub stage: PathBuf,
    pub version: String,
    pub route: Route,
    pub app_pid: Option<u32>,
    /// `--relaunch` (only "restart to update" sets it) or `--leave-daemon-stopped`; neither is a
    /// plain quit.
    pub after: After,
    pub team: String,
    pub label: String,
    pub plist: PathBuf,
    pub socket: PathBuf,
    /// Where the outcome is written, as JSON.
    pub result: PathBuf,
}

/// How long the helper waits for the app to quit.
pub const EXIT_LIMIT: Duration = Duration::from_secs(60);

/// How long the new daemon has to answer.
pub const HEALTH_LIMIT: Duration = Duration::from_secs(60);

impl HelperArgs {
    /// The arguments, in the order [`HelperArgs::parse`] reads them.
    pub fn to_args(&self) -> Vec<std::ffi::OsString> {
        let mut out: Vec<std::ffi::OsString> = Vec::new();
        let mut put = |k: &str, v: std::ffi::OsString| {
            out.push(k.into());
            out.push(v);
        };
        put("--app", self.app.clone().into());
        put("--new-app", self.new_app.clone().into());
        put("--pkg", self.pkg.clone().into());
        put("--sha256", self.sha256.clone().into());
        put("--stage", self.stage.clone().into());
        put("--version", self.version.clone().into());
        put(
            "--route",
            match self.route {
                Route::Swap => "swap",
                Route::Installer => "installer",
            }
            .into(),
        );
        if let Some(pid) = self.app_pid {
            put("--app-pid", pid.to_string().into());
        }
        put("--team", self.team.clone().into());
        put("--label", self.label.clone().into());
        put("--plist", self.plist.clone().into());
        put("--socket", self.socket.clone().into());
        put("--result", self.result.clone().into());
        match self.after {
            After::Restart => out.push("--relaunch".into()),
            After::DaemonStopped => out.push("--leave-daemon-stopped".into()),
            After::Quit => {}
        }
        out
    }

    /// Read the arguments (without the program name). Every flag with a value but `--app-pid` is
    /// required, each path must be absolute, and nothing unknown is accepted.
    pub fn parse<I: IntoIterator<Item = std::ffi::OsString>>(args: I) -> Result<Self, String> {
        let mut map = std::collections::HashMap::new();
        let (mut relaunch, mut leave_stopped) = (false, false);
        let mut it = args.into_iter();
        while let Some(key) = it.next() {
            let key = key
                .into_string()
                .map_err(|_| "a flag is not text".to_string())?;
            let switch = match key.as_str() {
                "--relaunch" => Some(&mut relaunch),
                "--leave-daemon-stopped" => Some(&mut leave_stopped),
                _ => None,
            };
            if let Some(switch) = switch {
                if std::mem::replace(switch, true) {
                    return Err(format!("{key} is given twice"));
                }
                continue;
            }
            let value = it.next().ok_or_else(|| format!("{key} has no value"))?;
            if map.insert(key.clone(), value).is_some() {
                return Err(format!("{key} is given twice"));
            }
        }
        let app_pid = map.remove("--app-pid");
        let mut take = |k: &str| map.remove(k).ok_or_else(|| format!("{k} is missing"));
        let path = |v: std::ffi::OsString, k: &str| {
            let p = PathBuf::from(v);
            if p.is_absolute() {
                Ok(p)
            } else {
                Err(format!("{k} must be an absolute path"))
            }
        };
        let text = |v: std::ffi::OsString, k: &str| {
            v.into_string().map_err(|_| format!("{k} is not text"))
        };
        let parsed = Self {
            app: path(take("--app")?, "--app")?,
            new_app: path(take("--new-app")?, "--new-app")?,
            pkg: path(take("--pkg")?, "--pkg")?,
            sha256: {
                let v = text(take("--sha256")?, "--sha256")?;
                if v.len() != 64
                    || !v
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                {
                    return Err("--sha256 is not a SHA-256".into());
                }
                v
            },
            stage: path(take("--stage")?, "--stage")?,
            version: text(take("--version")?, "--version")?,
            route: match text(take("--route")?, "--route")?.as_str() {
                "swap" => Route::Swap,
                "installer" => Route::Installer,
                other => return Err(format!("unknown route '{other}'")),
            },
            app_pid: match app_pid {
                Some(v) => Some(
                    text(v, "--app-pid")?
                        .parse()
                        .map_err(|_| "--app-pid is not a pid".to_string())?,
                ),
                None => None,
            },
            after: match (relaunch, leave_stopped) {
                (true, true) => {
                    return Err("--relaunch and --leave-daemon-stopped exclude each other".into())
                }
                (true, false) => After::Restart,
                (false, true) => After::DaemonStopped,
                (false, false) => After::Quit,
            },
            team: {
                let v = text(take("--team")?, "--team")?;
                if !crate::verify::team_id_valid(&v) {
                    return Err("--team is not a team identifier".into());
                }
                v
            },
            label: text(take("--label")?, "--label")?,
            plist: path(take("--plist")?, "--plist")?,
            socket: path(take("--socket")?, "--socket")?,
            result: path(take("--result")?, "--result")?,
        };
        if let Some(unknown) = map.keys().next() {
            return Err(format!("unknown flag {unknown}"));
        }
        Ok(parsed)
    }

    /// The install these arguments describe.
    pub fn plan(&self) -> Plan {
        Plan {
            app: self.app.clone(),
            new_app: self.new_app.clone(),
            pkg: self.pkg.clone(),
            sha256: self.sha256.clone(),
            stage: self.stage.clone(),
            version: self.version.clone(),
            route: self.route,
            app_pid: self.app_pid,
            after: self.after,
            exit_limit: EXIT_LIMIT,
            health_limit: HEALTH_LIMIT,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> HelperArgs {
        HelperArgs {
            app: "/Applications/NodeSpace.app".into(),
            new_app: "/Users/me/.nodespace/updates/0.1.21/expanded/c.pkg/Payload/Applications/NodeSpace.app".into(),
            pkg: "/Users/me/.nodespace/updates/0.1.21/NodeSpace-Sync.pkg".into(),
            sha256: "ab".repeat(32),
            stage: "/Users/me/.nodespace/updates/0.1.21".into(),
            version: "0.1.21".into(),
            route: Route::Swap,
            app_pid: Some(77),
            after: After::Restart,
            team: "ABCDE12345".into(),
            label: "app.nodespace.daemon".into(),
            plist: "/Library/LaunchAgents/app.nodespace.daemon.plist".into(),
            socket: "/Users/me/.nodespace/daemon.sock".into(),
            result: "/Users/me/.nodespace/updates/0.1.21/result.json".into(),
        }
    }

    #[test]
    fn the_arguments_read_back_as_written() {
        let a = sample();
        assert_eq!(HelperArgs::parse(a.to_args()).unwrap(), a);
        for after in [After::Quit, After::DaemonStopped] {
            let b = HelperArgs {
                app_pid: None,
                route: Route::Installer,
                after,
                ..sample()
            };
            assert_eq!(HelperArgs::parse(b.to_args()).unwrap(), b);
        }
    }

    #[test]
    fn only_a_restart_relaunches() {
        let quit = HelperArgs {
            after: After::Quit,
            ..sample()
        };
        assert!(!quit.to_args().iter().any(|a| a == "--relaunch"));
        assert!(sample().to_args().iter().any(|a| a == "--relaunch"));
        let mut args = sample().to_args();
        args.push("--leave-daemon-stopped".into());
        assert!(HelperArgs::parse(args)
            .unwrap_err()
            .contains("exclude each other"));
        let mut args = sample().to_args();
        args.push("--relaunch".into());
        assert_eq!(
            HelperArgs::parse(args).unwrap_err(),
            "--relaunch is given twice"
        );
    }

    #[test]
    fn refuses_a_missing_unknown_repeated_or_relative_argument() {
        let mut args = HelperArgs {
            after: After::Quit,
            ..sample()
        }
        .to_args();
        args.truncate(args.len() - 2);
        assert_eq!(HelperArgs::parse(args).unwrap_err(), "--result is missing");
        let args = HelperArgs {
            sha256: "AB".repeat(32),
            ..sample()
        }
        .to_args();
        assert_eq!(
            HelperArgs::parse(args).unwrap_err(),
            "--sha256 is not a SHA-256"
        );
        let args = HelperArgs {
            team: "x".into(),
            ..sample()
        }
        .to_args();
        assert_eq!(
            HelperArgs::parse(args).unwrap_err(),
            "--team is not a team identifier"
        );
        let mut args = sample().to_args();
        args.extend(["--extra".into(), "x".into()]);
        assert_eq!(HelperArgs::parse(args).unwrap_err(), "unknown flag --extra");
        let mut args = sample().to_args();
        args.extend(["--app".into(), "/x".into()]);
        assert_eq!(HelperArgs::parse(args).unwrap_err(), "--app is given twice");
        let args = HelperArgs {
            pkg: "rel.pkg".into(),
            ..sample()
        }
        .to_args();
        assert_eq!(
            HelperArgs::parse(args).unwrap_err(),
            "--pkg must be an absolute path"
        );
        let mut args = sample().to_args();
        let i = args.iter().position(|a| a == "swap").unwrap();
        args[i] = "rm".into();
        assert_eq!(HelperArgs::parse(args).unwrap_err(), "unknown route 'rm'");
    }
}

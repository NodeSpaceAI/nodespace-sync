//! Sync's [`UpdateInstaller`]: core finds an update and hands it here; `nodespace-sync-update`
//! stages it, and its helper installs it after the app has exited.
//!
//! - `stage` downloads and checks the package into `~/.nodespace/updates/<version>/` and records
//!   it. A cancel stops the download at the next chunk; the partial file stays for the next stage.
//! - `apply_and_restart` (the person clicked "Restart to update") checks the staged update again
//!   and starts the helper with `--relaunch`. Core then quits the app.
//! - `apply_on_quit` does the same with no relaunch. After a quit that stopped the daemon (the
//!   tray's Quit, [`QuitReason::Signal`]) the helper leaves the daemon stopped. A quit because
//!   macOS asked ([`QuitReason::System`]: logout, restart, shutdown, the Dock's Quit) installs
//!   nothing: the staged update stays, and the next run stages it again (from what is already
//!   downloaded) and offers it.
//! - `discard` removes the staged update's folder.
//!
//! Nothing here stops or restarts the daemon: the helper does, once the app has exited.
//!
//! The installer is supplied only to a release build that knows its Developer ID team (the
//! release build passes it in `NODESPACE_RELEASE_TEAM_ID`); any other build keeps core's
//! download link.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use nodespace_app_lib::update_install::{
    ProgressSink, QuitReason, StagedUpdate, UpdateInstaller, UpdateOffer,
};
use nodespace_sync_update::apply::After;
use nodespace_sync_update::offer::Offer;
use nodespace_sync_update::prepare::{self, Context};
use nodespace_sync_update::system::INSTALL_STEP;
use nodespace_sync_update::tools::Tools;
use nodespace_sync_update::verify::{team_id_valid, Policy};
use nodespace_sync_update::version::Version;
use tokio_util::sync::CancellationToken;

/// The daemon's launchd label and its machine-wide registration, as the installer writes them
/// (`scripts/pkg-resources/app.nodespace.daemon.plist`).
pub const LAUNCHD_LABEL: &str = "app.nodespace.daemon";
pub const LAUNCHD_PLIST: &str = "/Library/LaunchAgents/app.nodespace.daemon.plist";

/// The helper's file name, next to the app's executable in `Contents/MacOS`.
pub const HELPER_NAME: &str = "nodespace-update-helper";

/// The longest error message core shows in the banner.
const MESSAGE_LIMIT: usize = 160;

/// Installs Sync's own updates.
#[derive(Clone)]
pub struct SyncUpdateInstaller {
    ctx: Context,
    /// The helper in the installed bundle; it is copied into the update's folder and run from
    /// there, so the swap never replaces the program that is doing it.
    helper: PathBuf,
    socket: PathBuf,
    plist: PathBuf,
}

impl SyncUpdateInstaller {
    /// The installer for this app, or None when it cannot install updates: no valid team, no
    /// home directory, or not running from an app bundle.
    pub fn for_this_app(team: Option<&str>) -> Option<Self> {
        let team = release_team(team)?;
        let home = PathBuf::from(std::env::var_os("HOME")?);
        let exe = std::env::current_exe().ok()?;
        let macos = exe.parent()?;
        let app = macos.parent()?.parent()?;
        if app.extension().and_then(|e| e.to_str()) != Some("app") {
            return None;
        }
        let running_version = Version::parse(env!("CARGO_PKG_VERSION"))?;
        let running_core = Version::parse(&core_version()?)?;
        Some(Self::new(
            Context {
                tools: Tools::system(),
                policy: Policy {
                    team_id: team.to_string(),
                    running_version,
                    running_core,
                },
                updates_dir: home.join(".nodespace/updates"),
                app: app.to_path_buf(),
                system_root: PathBuf::from("/"),
                allow_loopback_http: cfg!(debug_assertions),
                install_step: Path::new("/").join(INSTALL_STEP),
                trusted_uid: 0,
            },
            macos.join(HELPER_NAME),
            socket_path(&home),
            PathBuf::from(LAUNCHD_PLIST),
        ))
    }

    #[cfg(test)]
    pub fn set_app_for_tests(&mut self, app: PathBuf) {
        self.ctx.app = app;
    }

    pub fn new(ctx: Context, helper: PathBuf, socket: PathBuf, plist: PathBuf) -> Self {
        Self {
            ctx,
            helper,
            socket,
            plist,
        }
    }

    /// Check `staged` again and start the helper, which outlives this process. Returns once it
    /// has started; it waits for this process to exit before it changes anything.
    fn start_helper(&self, staged: &StagedUpdate, after: After) -> anyhow::Result<()> {
        let prepared = prepare::load(&self.ctx, &ours(staged)).map_err(short)?;
        let args = prepared.helper_args(
            Some(std::process::id()),
            after,
            &self.ctx.policy.team_id,
            LAUNCHD_LABEL,
            &self.plist,
            &self.socket,
        );
        let helper = copy_helper(&self.helper, &prepared.stage).map_err(|e| {
            anyhow::anyhow!(short_text(&format!(
                "The update helper could not be prepared: {e}"
            )))
        })?;
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(prepared.stage.join("update.log"))?;
        let mut command = Command::new(&helper);
        command
            .args(args.to_args())
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log);
        detach(&mut command);
        command.spawn().map_err(|e| {
            anyhow::anyhow!(short_text(&format!(
                "The update helper could not be started: {e}"
            )))
        })?;
        Ok(())
    }
}

/// The compiled-in team when it is a valid Developer ID team identifier.
pub fn release_team(team: Option<&str>) -> Option<&str> {
    team.filter(|t| team_id_valid(t))
}

/// What to do after a quit for `reason`: None installs nothing now.
pub fn after_quit(reason: QuitReason) -> Option<After> {
    match reason {
        QuitReason::Person => Some(After::Quit),
        QuitReason::Signal => Some(After::DaemonStopped),
        // macOS asked the app to quit (logout, restart, shutdown): the daemon may be stopping
        // too, and a password prompt or a swap now would race the session's end.
        QuitReason::System => None,
        // A reason this build does not know: install nothing rather than guess.
        _ => None,
    }
}

#[async_trait::async_trait]
impl UpdateInstaller for SyncUpdateInstaller {
    async fn stage(
        &self,
        offer: UpdateOffer,
        progress: ProgressSink,
        cancel: CancellationToken,
    ) -> anyhow::Result<StagedUpdate> {
        let offer = Offer::new(
            &offer.version,
            &offer.url,
            &offer.sha256,
            self.ctx.allow_loopback_http,
        )
        .map_err(short)?;
        let report = move |done: u64, total: Option<u64>| progress.report(done, total);
        let staged = prepare::stage(&offer, &self.ctx, &report, &cancel)
            .await
            .map_err(short)?;
        Ok(StagedUpdate {
            version: staged.version,
            path: staged.path,
        })
    }

    async fn apply_and_restart(&self, staged: StagedUpdate) -> anyhow::Result<()> {
        let this = self.clone();
        tokio::task::spawn_blocking(move || this.start_helper(&staged, After::Restart))
            .await
            .map_err(|e| anyhow::anyhow!(short_text(&e.to_string())))?
    }

    fn apply_on_quit(&self, staged: StagedUpdate, reason: QuitReason) -> anyhow::Result<()> {
        match after_quit(reason) {
            Some(after) => self.start_helper(&staged, after),
            None => Ok(()),
        }
    }

    fn discard(&self, staged: StagedUpdate) {
        if let Err(e) = prepare::discard(&self.ctx, &ours(&staged)) {
            tracing::warn!(error = %e, version = %staged.version, "a discarded update could not be removed");
        }
    }
}

fn ours(staged: &StagedUpdate) -> prepare::StagedUpdate {
    prepare::StagedUpdate {
        version: staged.version.clone(),
        path: staged.path.clone(),
    }
}

/// The helper copied into the update's folder, executable.
fn copy_helper(helper: &Path, stage: &Path) -> std::io::Result<PathBuf> {
    use std::os::unix::fs::PermissionsExt;
    let copy = stage.join(HELPER_NAME);
    let tmp = stage.join(format!("{HELPER_NAME}.tmp"));
    std::fs::copy(helper, &tmp)?;
    std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o700))?;
    std::fs::rename(&tmp, &copy)?;
    Ok(copy)
}

/// Run the helper in its own session, so the app's exit (and its process group's) does not end it.
fn detach(command: &mut Command) {
    use std::os::unix::process::CommandExt;
    // SAFETY: setsid is async-signal-safe and touches nothing of the parent.
    unsafe {
        command.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
}

/// One line of at most [`MESSAGE_LIMIT`] characters, for the banner.
fn short<E: std::fmt::Display>(e: E) -> anyhow::Error {
    anyhow::anyhow!(short_text(&format!(
        "The update could not be installed: {e}"
    )))
}

fn short_text(text: &str) -> String {
    let line = text.lines().next().unwrap_or("").trim();
    if line.chars().count() <= MESSAGE_LIMIT {
        line.to_string()
    } else {
        let cut: String = line.chars().take(MESSAGE_LIMIT - 1).collect();
        format!("{cut}…")
    }
}

/// The socket core's app dials: `NODESPACED_SOCKET`, else the build flavour's default under home.
fn socket_path(home: &Path) -> PathBuf {
    match std::env::var_os(nodespace_proto::socket::SOCKET_ENV_VAR) {
        Some(p) => PathBuf::from(p),
        None => home.join(nodespace_proto::socket::daemon_socket_relative(cfg!(
            debug_assertions
        ))),
    }
}

/// The core version this app was built on, from its Info.plist (`NodeSpaceCoreVersion`).
fn core_version() -> Option<String> {
    let exe = std::env::current_exe().ok()?;
    let plist = exe.parent()?.parent()?.join("Info.plist");
    let ran = nodespace_sync_update::tools::run(
        Path::new("/usr/bin/plutil"),
        [
            std::ffi::OsStr::new("-extract"),
            std::ffi::OsStr::new("NodeSpaceCoreVersion"),
            std::ffi::OsStr::new("raw"),
            std::ffi::OsStr::new("-o"),
            std::ffi::OsStr::new("-"),
            plist.as_os_str(),
        ],
    );
    ran.ok.then(|| ran.stdout.trim().to_string())
}

/// At the app's start, before core starts the daemon: finish or undo a swap whose helper died
/// (one a live helper holds is left to it). Returns true when the recovery changed the
/// installed bundle under this process (it put the previous version back), which must then
/// open the app again and exit.
pub fn recover_interrupted_update(team: &str) -> bool {
    let Some(home) = std::env::var_os("HOME").map(PathBuf::from) else {
        return false;
    };
    let updates = home.join(".nodespace/updates");
    if !updates.is_dir() {
        return false;
    }
    // SAFETY: getuid has no preconditions.
    let uid = unsafe { libc::getuid() };
    let system = nodespace_sync_update::system::MacSystem {
        tools: Tools::system(),
        domain: format!("gui/{uid}"),
        label: LAUNCHD_LABEL.to_string(),
        plist: PathBuf::from(LAUNCHD_PLIST),
        socket: socket_path(&home),
        team: team.to_string(),
        install_step: Path::new("/").join(INSTALL_STEP),
        trusted_uid: 0,
    };
    let Some(app) = running_app() else {
        return false;
    };
    recover_and_check(&updates, &system, &app, env!("CARGO_PKG_VERSION"))
}

/// Recover every swap under `updates` that no live helper holds, then tell whether `app`, the
/// bundle this process runs from as `running`, is no longer that version: the recovery put the
/// previous version back under it. A recovery that finished the swap to `running`, or one that
/// only dropped a swap that never happened, leaves it as it is.
fn recover_and_check(
    updates: &Path,
    system: &dyn nodespace_sync_update::apply::System,
    app: &Path,
    running: &str,
) -> bool {
    let outcomes = nodespace_sync_update::apply::recover(
        updates,
        nodespace_sync_update::helper_args::HEALTH_LIMIT,
        system,
    );
    for outcome in &outcomes {
        tracing::warn!(?outcome, "finished an update a helper had left half done");
    }
    !outcomes.is_empty() && system.bundle_version(app).as_deref() != Some(running)
}

/// The bundle this process runs from (`<app>/Contents/MacOS/<exe>`).
fn running_app() -> Option<PathBuf> {
    let exe = std::env::current_exe().ok()?;
    Some(exe.parent()?.parent()?.parent()?.to_path_buf())
}

/// Open the installed app again (after the recovery replaced it under this process).
pub fn reopen_app() {
    let Some(app) = running_app() else {
        return;
    };
    let _ = Command::new("/usr/bin/open")
        .arg("-n")
        .arg(&app)
        .env_clear()
        .status();
}

#[cfg(test)]
#[path = "update_installer_tests.rs"]
mod tests;

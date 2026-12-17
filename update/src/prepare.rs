//! Staging an update: from core's offer to a downloaded, checked package, recorded in the
//! update's directory so it can be installed later, by this process or the next one. Nothing on
//! the system changes here; only the updates directory is written.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::apply::{route_for, After};
use crate::download::{download, sha256_of, DownloadError, Progress};
use crate::helper_args::HelperArgs;
use crate::offer::Offer;
use crate::tools::Tools;
use crate::verify::{
    check_newer_than_installed, check_staged_paths, check_update, installed_version, recheck_app,
    Policy, Refused, Route,
};
use crate::version::Version;

/// What the running app knows about where it is and what it trusts.
#[derive(Debug, Clone)]
pub struct Context {
    pub tools: Tools,
    pub policy: Policy,
    /// `~/.nodespace/updates`; each version gets its own directory in it.
    pub updates_dir: PathBuf,
    /// The installed app, `/Applications/NodeSpace.app`.
    pub app: PathBuf,
    /// `/` (a test passes a fake root).
    pub system_root: PathBuf,
    /// Admit an `http://127.0.0.1` download (tests and debug builds against a local Worker).
    pub allow_loopback_http: bool,
    /// The root step of the installer route the package installed
    /// (`/` + [`INSTALL_STEP`](crate::system::INSTALL_STEP)).
    pub install_step: PathBuf,
    /// Besides root, the owner the step's trust check accepts (0 in the app; tests' own uid).
    pub trusted_uid: u32,
}

/// What an update that needs the installer says when this Mac cannot run it: a release from
/// before the root step shipped, or a step that is not root's alone.
pub const NO_INSTALL_STEP: &str =
    "install it from the download page: it needs an administrator step this Mac does not have";

fn installer_usable(ctx: &Context) -> Result<(), PrepareError> {
    crate::system::check_trusted(&ctx.install_step, ctx.trusted_uid).map_err(|e| {
        tracing::warn!(error = %e, "the installer route's root step is not usable");
        PrepareError::NeedsDownload(NO_INSTALL_STEP.into())
    })
}

#[derive(Debug, thiserror::Error)]
pub enum PrepareError {
    #[error("the download failed: {0}")]
    Download(#[from] DownloadError),
    #[error("the package was refused: {0}")]
    Refused(#[from] Refused),
    #[error("the staged update is not usable: {0}")]
    Staged(String),
    #[error("stopped; it resumes next time")]
    Cancelled,
    #[error("the check did not finish: {0}")]
    Interrupted(String),
    /// Only the download page can install it here (the message says so).
    #[error("{0}")]
    NeedsDownload(String),
}

/// A staged update, as core holds it: the version and the update's directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedUpdate {
    pub version: String,
    pub path: PathBuf,
}

/// What staging recorded, in `<stage>/staged.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub version: String,
    pub pkg: PathBuf,
    pub sha256: String,
    /// The unpacked, checked app.
    pub new_app: PathBuf,
    /// The route the package allows (the swap, or the installer).
    pub route: Route,
    pub outside: Vec<String>,
}

const RECORD: &str = "staged.json";

/// A staged update checked again and ready for the helper.
#[derive(Debug, Clone)]
pub struct Prepared {
    pub record: Record,
    pub stage: PathBuf,
    /// How it will be installed on this Mac: the recorded route, or the installer when the
    /// installed app cannot be swapped by this user.
    pub route: Route,
    pub app: PathBuf,
}

impl Prepared {
    /// The helper's arguments for this update. The outcome goes to `stage/result.json`.
    pub fn helper_args(
        &self,
        app_pid: Option<u32>,
        after: After,
        team: &str,
        label: &str,
        plist: &Path,
        socket: &Path,
    ) -> HelperArgs {
        HelperArgs {
            app: self.app.clone(),
            new_app: self.record.new_app.clone(),
            pkg: self.record.pkg.clone(),
            sha256: self.record.sha256.clone(),
            stage: self.stage.clone(),
            version: self.record.version.clone(),
            route: self.route,
            app_pid,
            after,
            team: team.to_string(),
            label: label.to_string(),
            plist: plist.to_path_buf(),
            socket: socket.to_path_buf(),
            result: self.stage.join("result.json"),
        }
    }
}

/// Download `offer`'s package, check it, and record it. A cancel (or an exit) leaves the partial
/// download for the next call to resume. Older update directories are removed first, all but the
/// newest one (which holds the version the last swap replaced).
pub async fn stage(
    offer: &Offer,
    ctx: &Context,
    progress: Progress<'_>,
    cancel: &CancellationToken,
) -> Result<StagedUpdate, PrepareError> {
    let version = offer.version.to_string();
    let stage = ctx.updates_dir.join(&version);
    clean_old(&ctx.updates_dir, &offer.version);
    // The release must be newer than the app on disk, not only than the running process.
    check_newer_than_installed(
        &offer.version,
        installed_version(&ctx.tools, &ctx.app).as_deref(),
    )?;
    let pkg = download(offer, &stage, ctx.allow_loopback_http, progress, cancel).await?;
    if cancel.is_cancelled() {
        return Err(PrepareError::Cancelled);
    }
    let _ = std::fs::remove_file(stage.join(RECORD));
    let (tools, policy, root, work, offer_c) = (
        ctx.tools.clone(),
        ctx.policy.clone(),
        ctx.system_root.clone(),
        stage.clone(),
        offer.clone(),
    );
    // The checks run outside programs and wait for them.
    let checked = tokio::task::spawn_blocking(move || {
        check_update(&tools, &pkg, &offer_c, &policy, &work, &root)
    })
    .await
    .map_err(|e| PrepareError::Interrupted(e.to_string()))??;
    if checked.route == Route::Installer {
        installer_usable(ctx)?;
    }
    let record = Record {
        version: version.clone(),
        pkg: checked.pkg,
        sha256: offer.sha256.clone(),
        new_app: checked.app,
        route: checked.route,
        outside: checked.outside,
    };
    let bytes = serde_json::to_vec(&record).map_err(|e| PrepareError::Staged(e.to_string()))?;
    std::fs::write(stage.join(RECORD), bytes).map_err(|e| PrepareError::Staged(e.to_string()))?;
    Ok(StagedUpdate {
        version,
        path: stage,
    })
}

/// Read a staged update back and check it again, just before it is installed: the record is for
/// this version and this updates directory, the package still has its checksum, and the unpacked
/// app is still the version, signed by the team. Blocking (it runs outside programs).
pub fn load(ctx: &Context, staged: &StagedUpdate) -> Result<Prepared, PrepareError> {
    let bad = |why: &str| PrepareError::Staged(why.to_string());
    let version = Version::parse(&staged.version).ok_or_else(|| bad("not a version"))?;
    if staged.path != ctx.updates_dir.join(version.to_string()) {
        return Err(bad("not in the updates directory"));
    }
    let bytes = std::fs::read(staged.path.join(RECORD)).map_err(|_| bad("nothing was staged"))?;
    let record: Record =
        serde_json::from_slice(&bytes).map_err(|_| bad("the record is damaged"))?;
    if record.version != version.to_string()
        || !record.pkg.starts_with(&staged.path)
        || !record.new_app.starts_with(&staged.path)
    {
        return Err(bad("the record is not this update's"));
    }
    match sha256_of(&record.pkg) {
        Ok(sha) if sha == record.sha256 => {}
        _ => return Err(bad("the package changed after it was checked")),
    }
    check_staged_paths(&staged.path, &record.pkg, &record.new_app)?;
    check_newer_than_installed(&version, installed_version(&ctx.tools, &ctx.app).as_deref())?;
    recheck_app(&ctx.tools, &record.new_app, &ctx.policy.team_id, &version)?;
    let route = route_for(record.route, &ctx.app, &record.new_app, &staged.path);
    if route == Route::Installer {
        installer_usable(ctx)?;
    }
    Ok(Prepared {
        stage: staged.path.clone(),
        route,
        app: ctx.app.clone(),
        record,
    })
}

/// Remove a staged update's directory (only one inside the updates directory).
pub fn discard(ctx: &Context, staged: &StagedUpdate) -> std::io::Result<()> {
    match Version::parse(&staged.version) {
        Some(v) if staged.path == ctx.updates_dir.join(v.to_string()) => {
            if crate::apply::journal_path(&staged.path).exists() {
                return Err(std::io::Error::other(
                    "a swap of this update is in progress or must be recovered",
                ));
            }
            match std::fs::remove_dir_all(&staged.path) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
                _ => Ok(()),
            }
        }
        _ => Err(std::io::Error::other("not a staged update of this app")),
    }
}

/// Remove every update directory but `current`'s and the newest other one.
pub fn clean_old(updates_dir: &Path, current: &Version) {
    let Ok(entries) = std::fs::read_dir(updates_dir) else {
        return;
    };
    let mut others: Vec<(Version, PathBuf)> = entries
        .filter_map(Result::ok)
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            let v = Version::parse(&name)?;
            (v.to_string() == name && &v != current).then(|| (v, e.path()))
        })
        // A folder with a journal holds a swap in progress or one to recover: never removed.
        .filter(|(_, path)| !crate::apply::journal_path(path).exists())
        .collect();
    others.sort_by(|a, b| a.0.cmp(&b.0));
    others.pop();
    for (_, path) in others {
        if let Err(e) = std::fs::remove_dir_all(&path) {
            tracing::warn!(path = %path.display(), error = %e, "an old update could not be removed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::download::tests::{server, Serve};
    use crate::verify::tests::{policy, World, TEAM};

    fn context(w: &World, app: PathBuf) -> Context {
        Context {
            tools: w.tools(),
            policy: policy(),
            updates_dir: w.dir.path().join("updates"),
            app,
            system_root: w.root(),
            allow_loopback_http: true,
            install_step: trusted_step(w),
            // SAFETY: getuid has no preconditions.
            trusted_uid: unsafe { libc::getuid() },
        }
    }

    /// A stand-in for the installed root step, under a resolved directory chain this test owns.
    fn trusted_step(w: &World) -> PathBuf {
        let dir = w.dir.path().canonicalize().unwrap().join("step");
        std::fs::create_dir_all(&dir).unwrap();
        let step = dir.join("install-update.sh");
        std::fs::write(&step, "exit 0\n").unwrap();
        step
    }

    fn offer(url: &str, bytes: &[u8]) -> Offer {
        use sha2::Digest;
        let sha: String = sha2::Sha256::digest(bytes)
            .iter()
            .map(|x| format!("{x:02x}"))
            .collect();
        Offer::new("0.1.21", url, &sha, true).unwrap()
    }

    fn installed_app(w: &World) -> PathBuf {
        let app = w.dir.path().join("Applications/NodeSpace.app");
        std::fs::create_dir_all(app.join("Contents/MacOS")).unwrap();
        app
    }

    async fn stage_it(o: &Offer, ctx: &Context) -> Result<StagedUpdate, PrepareError> {
        stage(o, ctx, &|_, _| {}, &CancellationToken::new()).await
    }

    #[tokio::test]
    async fn an_offer_is_staged_and_loaded_again_for_a_swap() {
        let w = World::new();
        let bytes = b"the signed package".to_vec();
        let (url, _) = server(bytes.clone(), vec![Serve::Ranges]).await;
        let ctx = context(&w, installed_app(&w));
        let staged = stage_it(&offer(&url, &bytes), &ctx).await.unwrap();
        assert_eq!(staged.version, "0.1.21");
        assert_eq!(staged.path, w.dir.path().join("updates/0.1.21"));
        // A later process rebuilds it from the version and the path alone.
        let prepared = load(&ctx, &staged).unwrap();
        assert_eq!(prepared.route, Route::Swap);
        assert_eq!(std::fs::read(&prepared.record.pkg).unwrap(), bytes);
        let args = prepared.helper_args(
            Some(9),
            After::Restart,
            TEAM,
            "app.nodespace.daemon",
            Path::new("/Library/LaunchAgents/app.nodespace.daemon.plist"),
            Path::new("/s.sock"),
        );
        assert_eq!(args.new_app, prepared.record.new_app);
        assert_eq!(args.sha256, prepared.record.sha256);
        assert_eq!(args.result, w.dir.path().join("updates/0.1.21/result.json"));
        assert_eq!(HelperArgs::parse(args.to_args()).unwrap(), args);
    }

    #[tokio::test]
    async fn a_staged_package_or_app_that_changed_is_not_loaded() {
        let w = World::new();
        let bytes = b"pkg".to_vec();
        let (url, _) = server(bytes.clone(), vec![Serve::Ranges]).await;
        let ctx = context(&w, installed_app(&w));
        let staged = stage_it(&offer(&url, &bytes), &ctx).await.unwrap();
        let record = load(&ctx, &staged).unwrap().record;
        std::fs::write(&record.pkg, b"other").unwrap();
        assert!(matches!(load(&ctx, &staged), Err(PrepareError::Staged(_))));
        std::fs::write(&record.pkg, &bytes).unwrap();
        load(&ctx, &staged).unwrap();
        // The unpacked app now says another version.
        crate::verify::tests::info_plist(
            &record.new_app,
            "0.1.22",
            "0.3.20",
            "sync",
            crate::BUNDLE_ID,
        );
        assert!(matches!(load(&ctx, &staged), Err(PrepareError::Refused(_))));
        // A staged update that is not where this app keeps them.
        let elsewhere = StagedUpdate {
            version: "0.1.21".into(),
            path: w.dir.path().join("elsewhere/0.1.21"),
        };
        assert!(matches!(
            load(&ctx, &elsewhere),
            Err(PrepareError::Staged(_))
        ));
    }

    #[tokio::test]
    async fn a_bundle_this_user_cannot_swap_goes_to_the_installer() {
        let w = World::new();
        let bytes = b"pkg".to_vec();
        let (url, _) = server(bytes.clone(), vec![Serve::Ranges]).await;
        // A root-owned bundle (the layout before the installer handed the app over).
        let mut ctx = context(&w, PathBuf::from("/System/Applications/Calculator.app"));
        // The system's own plist says a macOS version; this app is "the previous release".
        let bin = w.dir.path().join("bin");
        ctx.tools.plutil = crate::verify::tests::script(
            &bin,
            "plutil-installed",
            "case \"$5\" in /System/*) echo '{\"CFBundleShortVersionString\":\"0.1.20\"}';; *) exec /usr/bin/plutil \"$@\";; esac",
        );
        let staged = stage_it(&offer(&url, &bytes), &ctx).await.unwrap();
        let prepared = load(&ctx, &staged).unwrap();
        assert_eq!(prepared.record.route, Route::Swap);
        assert_eq!(prepared.route, Route::Installer);
        // A Mac without a trusted root step (one installed before it shipped) cannot take it:
        // the update is refused before the app quits, so the download link is offered.
        let mut no_step = ctx.clone();
        no_step.install_step = w.dir.path().join("missing/install-update.sh");
        let err = load(&no_step, &staged).unwrap_err().to_string();
        assert!(err.contains("download page"), "{err}");
    }

    #[tokio::test]
    async fn a_release_that_needs_the_installer_on_a_mac_without_its_step_is_refused_when_staged() {
        let mut w = World::new();
        w.scripts_changed = true;
        let bytes = b"pkg".to_vec();
        let (url, _) = server(bytes.clone(), vec![Serve::Ranges]).await;
        let mut ctx = context(&w, installed_app(&w));
        ctx.install_step = w.dir.path().join("missing/install-update.sh");
        let err = stage_it(&offer(&url, &bytes), &ctx)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("download page"), "{err}");
        assert!(!w.dir.path().join("updates/0.1.21/staged.json").exists());
        // With the step in place it stages, for the installer.
        let ctx = context(&w, installed_app(&w));
        let staged = stage_it(&offer(&url, &bytes), &ctx).await.unwrap();
        assert_eq!(load(&ctx, &staged).unwrap().route, Route::Installer);
    }

    #[tokio::test]
    async fn a_package_with_another_checksum_is_never_unpacked() {
        let w = World::new();
        let (url, _) = server(b"tampered".to_vec(), vec![Serve::Ranges]).await;
        let ctx = context(&w, installed_app(&w));
        let err = stage_it(&offer(&url, b"the signed package"), &ctx)
            .await
            .unwrap_err();
        assert!(
            matches!(err, PrepareError::Download(DownloadError::ChecksumMismatch)),
            "{err}"
        );
        assert!(!w.dir.path().join("updates/0.1.21/expanded").exists());
    }

    #[tokio::test]
    async fn a_cancelled_stage_keeps_the_partial_download_and_records_nothing() {
        let w = World::new();
        let (url, seen) = server(b"pkg".to_vec(), vec![Serve::Ranges]).await;
        let ctx = context(&w, installed_app(&w));
        let cancel = CancellationToken::new();
        cancel.cancel();
        let err = stage(&offer(&url, b"pkg"), &ctx, &|_, _| {}, &cancel)
            .await
            .unwrap_err();
        assert!(
            matches!(err, PrepareError::Download(DownloadError::Cancelled)),
            "{err}"
        );
        assert!(seen.lock().unwrap().is_empty());
        assert!(!w.dir.path().join("updates/0.1.21/staged.json").exists());
    }

    #[tokio::test]
    async fn a_refused_package_is_reported_and_not_staged() {
        let mut w = World::new();
        w.codesign_team = "ZZZZZ99999".into();
        let bytes = b"pkg".to_vec();
        let (url, _) = server(bytes.clone(), vec![Serve::Ranges]).await;
        let ctx = context(&w, installed_app(&w));
        let err = stage_it(&offer(&url, &bytes), &ctx).await.unwrap_err();
        assert!(
            matches!(err, PrepareError::Refused(Refused::AppSignature(_))),
            "{err}"
        );
        assert!(!w.dir.path().join("updates/0.1.21/staged.json").exists());
    }

    #[test]
    fn old_updates_are_removed_but_the_current_and_the_newest_other_one() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["0.1.18", "0.1.19", "0.1.20", "0.1.21", "notes"] {
            std::fs::create_dir_all(dir.path().join(name)).unwrap();
        }
        clean_old(dir.path(), &Version::parse("0.1.21").unwrap());
        let mut left: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        left.sort();
        assert_eq!(left, vec!["0.1.20", "0.1.21", "notes"]);
        // A folder with a journal (a swap in progress or to recover) is never removed.
        for name in ["0.1.17", "0.1.18"] {
            std::fs::create_dir_all(dir.path().join(name)).unwrap();
        }
        std::fs::write(dir.path().join("0.1.17/journal.json"), "{}").unwrap();
        clean_old(dir.path(), &Version::parse("0.1.21").unwrap());
        assert!(dir.path().join("0.1.17").exists());
        assert!(!dir.path().join("0.1.18").exists());
        assert!(dir.path().join("0.1.20").exists());
    }

    #[test]
    fn discard_removes_only_a_staged_update_of_this_app() {
        let w = World::new();
        let ctx = context(&w, installed_app(&w));
        let path = ctx.updates_dir.join("0.1.21");
        std::fs::create_dir_all(&path).unwrap();
        let staged = StagedUpdate {
            version: "0.1.21".into(),
            path: path.clone(),
        };
        discard(&ctx, &staged).unwrap();
        assert!(!path.exists());
        discard(&ctx, &staged).unwrap();
        let outside = StagedUpdate {
            version: "0.1.21".into(),
            path: w.dir.path().to_path_buf(),
        };
        assert!(discard(&ctx, &outside).is_err());
        assert!(w.dir.path().exists());
        // Not while a swap of it is in progress or to be recovered.
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(crate::apply::journal_path(&path), "{}").unwrap();
        assert!(discard(&ctx, &staged).is_err());
        assert!(path.exists());
    }

    #[tokio::test]
    async fn an_installed_bundle_that_is_already_the_offered_release_is_not_installed_again() {
        // The app on disk is 0.1.21 but the process still running reports 0.1.20 (policy): a
        // check against the running version alone would stage and swap the same release again.
        let w = World::new();
        let bytes = b"pkg".to_vec();
        let (url, _) = server(bytes.clone(), vec![Serve::Ranges]).await;
        let app = installed_app(&w);
        crate::verify::tests::info_plist(&app, "0.1.21", "0.3.20", "sync", crate::BUNDLE_ID);
        let ctx = context(&w, app.clone());
        let err = stage_it(&offer(&url, &bytes), &ctx).await.unwrap_err();
        assert!(
            matches!(
                err,
                PrepareError::Refused(Refused::NotNewerThanInstalled { .. })
            ),
            "{err}"
        );
        // Nothing was downloaded for it.
        assert!(!w
            .dir
            .path()
            .join("updates/0.1.21/NodeSpace-Sync.pkg")
            .exists());
        // Staged while the bundle was older, then the bundle became that release (a swap by
        // another helper): loading it for the helper refuses it, and so does a newer bundle.
        crate::verify::tests::info_plist(&app, "0.1.20", "0.3.20", "sync", crate::BUNDLE_ID);
        let staged = stage_it(&offer(&url, &bytes), &ctx).await.unwrap();
        assert!(load(&ctx, &staged).is_ok());
        for now in ["0.1.21", "0.1.22"] {
            crate::verify::tests::info_plist(&app, now, "0.3.20", "sync", crate::BUNDLE_ID);
            let err = load(&ctx, &staged).unwrap_err();
            assert!(
                matches!(
                    err,
                    PrepareError::Refused(Refused::NotNewerThanInstalled { .. })
                ),
                "{now}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn a_staged_package_replaced_by_a_link_is_not_loaded() {
        let w = World::new();
        let bytes = b"the signed package".to_vec();
        let (url, _) = server(bytes.clone(), vec![Serve::Ranges]).await;
        let ctx = context(&w, installed_app(&w));
        let staged = stage_it(&offer(&url, &bytes), &ctx).await.unwrap();
        // Same bytes, so the checksum still matches; only the link gives it away.
        let elsewhere = w.dir.path().join("elsewhere.pkg");
        std::fs::write(&elsewhere, &bytes).unwrap();
        let pkg = staged.path.join(crate::PACKAGE_FILE);
        std::fs::remove_file(&pkg).unwrap();
        std::os::unix::fs::symlink(&elsewhere, &pkg).unwrap();
        let err = load(&ctx, &staged).unwrap_err();
        assert!(
            matches!(err, PrepareError::Refused(Refused::StagedPath(_))),
            "{err}"
        );
    }
}

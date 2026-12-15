//! Steps 1 to 4 in one call: from the Worker's answer to a checked package and the helper's
//! arguments. Nothing on the system changes here; only the update's own directory is written.

use std::path::{Path, PathBuf};

use crate::apply::route_for;
use crate::download::{download, DownloadError};
use crate::helper_args::HelperArgs;
use crate::offer::{parse, NoOffer};
use crate::tools::Tools;
use crate::verify::{check_update, Checked, Policy, Refused, Route};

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
}

#[derive(Debug, thiserror::Error)]
pub enum PrepareError {
    #[error("nothing to install: {0}")]
    NoOffer(#[from] NoOffer),
    #[error("the download failed: {0}")]
    Download(#[from] DownloadError),
    #[error("the package was refused: {0}")]
    Refused(#[from] Refused),
    #[error("the check did not finish: {0}")]
    Interrupted(String),
}

/// A downloaded, checked update, ready for the helper.
#[derive(Debug, Clone)]
pub struct Prepared {
    pub checked: Checked,
    /// The update's directory (`updates_dir/<version>`).
    pub stage: PathBuf,
    /// How it will be installed on this Mac: the checked route, or the installer when the
    /// installed app cannot be swapped by this user.
    pub route: Route,
    pub app: PathBuf,
}

impl Prepared {
    /// The helper's arguments for this update. The outcome goes to `stage/result.json`.
    pub fn helper_args(
        &self,
        app_pid: Option<u32>,
        label: &str,
        plist: &Path,
        socket: &Path,
    ) -> HelperArgs {
        HelperArgs {
            app: self.app.clone(),
            new_app: self.checked.app.clone(),
            pkg: self.checked.pkg.clone(),
            stage: self.stage.clone(),
            version: self.checked.version.to_string(),
            route: self.route,
            app_pid,
            label: label.to_string(),
            plist: plist.to_path_buf(),
            socket: socket.to_path_buf(),
            result: self.stage.join("result.json"),
        }
    }
}

/// Read the Worker's answer `body`, download the package it names, and check it.
pub async fn prepare(
    client: &reqwest::Client,
    body: &[u8],
    ctx: &Context,
) -> Result<Prepared, PrepareError> {
    let offer = parse(body, ctx.allow_loopback_http)?;
    let stage = ctx.updates_dir.join(offer.version.to_string());
    let pkg = download(client, &offer, &stage, ctx.allow_loopback_http).await?;
    let (tools, policy, root, work) = (
        ctx.tools.clone(),
        ctx.policy.clone(),
        ctx.system_root.clone(),
        stage.clone(),
    );
    // The checks run outside programs and wait for them.
    let checked = tokio::task::spawn_blocking(move || {
        check_update(&tools, &pkg, &offer, &policy, &work, &root)
    })
    .await
    .map_err(|e| PrepareError::Interrupted(e.to_string()))??;
    let route = route_for(checked.route, &ctx.app, &stage);
    Ok(Prepared {
        checked,
        stage,
        route,
        app: ctx.app.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::download::tests::{server, Serve};
    use crate::verify::tests::{policy, World};

    fn context(w: &World, app: PathBuf) -> Context {
        Context {
            tools: w.tools(),
            policy: policy(),
            updates_dir: w.dir.path().join("updates"),
            app,
            system_root: w.root(),
            allow_loopback_http: true,
        }
    }

    fn answer(url: &str, bytes: &[u8]) -> Vec<u8> {
        use sha2::Digest;
        let sha = hex(&sha2::Sha256::digest(bytes));
        format!(r#"{{"version":"0.1.21","url":"{url}","sha256":"{sha}"}}"#).into_bytes()
    }

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }

    fn installed_app(w: &World) -> PathBuf {
        let app = w.dir.path().join("Applications/NodeSpace.app");
        std::fs::create_dir_all(app.join("Contents/MacOS")).unwrap();
        app
    }

    #[tokio::test]
    async fn an_offer_is_downloaded_checked_and_ready_for_a_swap() {
        let w = World::new();
        let bytes = b"the signed package".to_vec();
        let (url, _) = server(bytes.clone(), vec![Serve::Ranges]).await;
        let ctx = context(&w, installed_app(&w));
        let prepared = prepare(&reqwest::Client::new(), &answer(&url, &bytes), &ctx)
            .await
            .unwrap();
        assert_eq!(prepared.route, Route::Swap);
        assert_eq!(prepared.stage, w.dir.path().join("updates/0.1.21"));
        assert_eq!(std::fs::read(&prepared.checked.pkg).unwrap(), bytes);
        let args = prepared.helper_args(
            Some(9),
            "app.nodespace.daemon",
            Path::new("/Library/LaunchAgents/app.nodespace.daemon.plist"),
            Path::new("/s.sock"),
        );
        assert_eq!(args.new_app, prepared.checked.app);
        assert_eq!(args.result, w.dir.path().join("updates/0.1.21/result.json"));
        assert_eq!(HelperArgs::parse(args.to_args()).unwrap(), args);
    }

    #[tokio::test]
    async fn a_bundle_this_user_cannot_swap_goes_to_the_installer() {
        let w = World::new();
        let bytes = b"pkg".to_vec();
        let (url, _) = server(bytes.clone(), vec![Serve::Ranges]).await;
        // A root-owned bundle (the layout before the installer handed the app over).
        let ctx = context(&w, PathBuf::from("/System/Applications/Calculator.app"));
        let prepared = prepare(&reqwest::Client::new(), &answer(&url, &bytes), &ctx)
            .await
            .unwrap();
        assert_eq!(prepared.checked.route, Route::Swap);
        assert_eq!(prepared.route, Route::Installer);
    }

    #[tokio::test]
    async fn a_package_with_another_checksum_is_never_unpacked() {
        let w = World::new();
        let (url, _) = server(b"tampered".to_vec(), vec![Serve::Ranges]).await;
        let ctx = context(&w, installed_app(&w));
        let err = prepare(
            &reqwest::Client::new(),
            &answer(&url, b"the signed package"),
            &ctx,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, PrepareError::Download(DownloadError::ChecksumMismatch)),
            "{err}"
        );
        assert!(!w.dir.path().join("updates/0.1.21/expanded").exists());
    }

    #[tokio::test]
    async fn a_version_only_answer_downloads_nothing() {
        let w = World::new();
        let (_url, seen) = server(Vec::new(), vec![Serve::Ranges]).await;
        let ctx = context(&w, installed_app(&w));
        let err = prepare(&reqwest::Client::new(), br#"{"version":"0.1.21"}"#, &ctx)
            .await
            .unwrap_err();
        assert!(
            matches!(err, PrepareError::NoOffer(NoOffer::NoDownload)),
            "{err}"
        );
        assert!(seen.lock().unwrap().is_empty());
        assert!(!w.dir.path().join("updates").exists());
    }

    #[tokio::test]
    async fn a_refused_package_is_reported_and_not_offered_for_install() {
        let mut w = World::new();
        w.codesign_team = "ZZZZZ99999".into();
        let bytes = b"pkg".to_vec();
        let (url, _) = server(bytes.clone(), vec![Serve::Ranges]).await;
        let ctx = context(&w, installed_app(&w));
        let err = prepare(&reqwest::Client::new(), &answer(&url, &bytes), &ctx)
            .await
            .unwrap_err();
        assert!(
            matches!(err, PrepareError::Refused(Refused::AppSignature(_))),
            "{err}"
        );
    }
}

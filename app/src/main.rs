// Prevents an additional console window on Windows in release.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod service_config;
mod update_feed;
mod update_installer;

#[cfg(test)]
use nodespace_app_lib::LatestVersionSource;
use nodespace_app_lib::{AppExtensions, DaemonProfile, UpdateSource};

/// The Sync daemon's binary name: the ONE daemon name, the same as core's, so the Sync daemon
/// is installed over core's in place (ADR-084 section 4). It must equal the `[[bin]]` name of
/// `nodespaced-sync/Cargo.toml`; scripts/names-agree.test.ts holds that.
const DAEMON_BINARY_NAME: &str = "nodespaced";

/// The extension id the Sync daemon reports as supported. The startup product check compares
/// the set the running daemon reports with this one and boots out a daemon that differs
/// (ADR-084 section 4.3). It must equal `SYNC_EXTENSION_ID` in the daemon
/// (`nodespaced-sync/src/sync_settings.rs`); scripts/names-agree.test.ts holds that.
const SYNC_EXTENSION_ID: &str = "sync";

/// The daemon this app installs, registers and starts (ADR-082 section 4.5).
fn daemon_profile() -> DaemonProfile {
    DaemonProfile {
        binary_name: DAEMON_BINARY_NAME,
        extensions: vec![SYNC_EXTENSION_ID.to_string()],
        // The deployment configuration the installer's launchd plist also carries
        // (scripts/build-sync-pkg.sh): all three variables the release daemon needs to sign in,
        // baked at compile time because the app registers the daemon itself on first launch.
        // build.rs validated them (and failed a release build that lacks the Supabase values).
        service_env: service_config::resolve(
            option_env!("NODESPACED_SYNC_SUPABASE_URL"),
            option_env!("NODESPACED_SYNC_ANON_KEY"),
            option_env!("NODESPACED_SYNC_HOST"),
            !cfg!(debug_assertions),
        )
        .unwrap_or_else(|problems| panic!("invalid Sync service configuration: {problems:?}"))
        .into_env(),
    }
}

/// Where the update check looks and what the banner's Download button opens: the Sync host this
/// build signs in against (ADR-096), so a dev-host build asks the dev Worker. A release build
/// installs the update itself (`update_installer`); the download link stays for when it cannot.
fn update_source() -> UpdateSource {
    update_feed::source_for_host(option_env!("NODESPACED_SYNC_HOST"))
}

/// The Developer ID team a release is signed by, set by the release build
/// (scripts/build-sync-app.sh). A build without it installs no update itself.
const RELEASE_TEAM_ID: Option<&str> = option_env!("NODESPACE_RELEASE_TEAM_ID");

/// What the Sync app adds to core's app (ADR-082 section 4.2).
fn extensions() -> AppExtensions {
    let extensions = with_sync(AppExtensions::none());
    match update_installer::SyncUpdateInstaller::for_this_app(RELEASE_TEAM_ID) {
        Some(installer) => extensions.update_installer(installer),
        None => extensions,
    }
}

fn with_sync(extensions: AppExtensions) -> AppExtensions {
    extensions
        .daemon_profile(daemon_profile())
        .update_source(update_source())
        .plugin(update_feed::poller_plugin())
        .plugin(tauri_plugin_nodespace_sync::init())
        // The plugin's commands talk to the daemon on core's shared channel, which only
        // exists once core has tried to start the daemon, and must follow a channel rebuild.
        .on_daemon_ready(|ready| async move {
            let grpc = ready.grpc;
            // A fresh channel on every call, so a rebuilt channel is picked up without a cache.
            tauri_plugin_nodespace_sync::connect(&ready.app, move || {
                let grpc = grpc.clone();
                Box::pin(async move { grpc.channel().await })
            });
        })
        .on_channel_rebuilt(|app, _channel| async move {
            tauri_plugin_nodespace_sync::channel_rebuilt(&app);
        })
}

fn main() {
    // Before core starts the daemon: a swap an update helper left half done is finished or undone.
    if let Some(team) = RELEASE_TEAM_ID {
        if update_installer::SyncUpdateInstaller::for_this_app(Some(team)).is_some()
            && update_installer::recover_interrupted_update(team)
        {
            // The previous version was put back under this process: run that one instead.
            update_installer::reopen_app();
            return;
        }
    }
    nodespace_app_lib::run(extensions(), context())
}

/// This crate's Tauri context: its tauri.conf.json, ACL and assets. Generic over the runtime
/// so the tests build the same context on `MockRuntime`.
fn context<R: tauri::Runtime>() -> tauri::Context<R> {
    tauri::generate_context!()
}

#[cfg(test)]
mod sync_plugin_tests;
#[cfg(test)]
mod update_check_tests;
#[cfg(test)]
mod window_capability_tests;

#[cfg(test)]
mod profile_tests {
    use super::*;

    #[test]
    fn the_profile_names_the_one_daemon_and_the_sync_extension() {
        let profile = daemon_profile();
        assert_eq!(profile.binary_name, "nodespaced");
        assert_eq!(profile.extensions, vec!["sync".to_string()]);
    }

    #[test]
    fn the_profile_carries_the_three_variables_the_daemon_reads() {
        let keys: Vec<String> = daemon_profile()
            .service_env
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(
            keys,
            [
                "NODESPACED_SYNC_SUPABASE_URL",
                "NODESPACED_SYNC_ANON_KEY",
                "NODESPACED_SYNC_HOST"
            ]
        );
    }

    #[test]
    fn the_profile_adds_no_variable_core_sets_itself() {
        // `AppExtensions::daemon_profile` panics on a reserved key; building them is the check.
        let _ = extensions();
        for (key, _) in daemon_profile().service_env {
            assert!(
                key != "NODESPACED_SOCKET" && key != "NODESPACE_UI_BINARY",
                "{key} is set by core's launcher"
            );
        }
    }

    #[test]
    fn the_update_source_is_the_host_the_build_signs_in_against() {
        let (latest, download) = update_feed::urls_for_host(option_env!("NODESPACED_SYNC_HOST"));
        let source = update_source();
        match source.latest {
            LatestVersionSource::VersionEndpoint { url } => assert_eq!(url, latest),
            _ => panic!("the Sync app reads its latest version from the Sync host"),
        }
        assert_eq!(source.download_url, Some(download.as_str()));
    }
}

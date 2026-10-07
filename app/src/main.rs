// Prevents an additional console window on Windows in release.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use nodespace_app_lib::{AppExtensions, DaemonProfile, LatestVersionSource, UpdateSource};

/// What the Sync app adds to core's app (ADR-082 section 4.2).
pub fn extensions() -> AppExtensions {
    AppExtensions::none()
        .daemon_profile(DaemonProfile {
            binary_name: "nodespaced-sync",
            // The deployment-wide endpoint the old installer baked into its plist
            // (build-sync-pkg.sh). Baked at compile time here; empty when unset.
            service_env: vec![
                (
                    "NODESPACED_SYNC_SUPABASE_URL".to_string(),
                    option_env!("NODESPACED_SYNC_SUPABASE_URL").unwrap_or("").to_string(),
                ),
                (
                    "NODESPACED_SYNC_ANON_KEY".to_string(),
                    option_env!("NODESPACED_SYNC_ANON_KEY").unwrap_or("").to_string(),
                ),
            ],
        })
        .update_source(UpdateSource {
            latest: LatestVersionSource::VersionEndpoint {
                url: "https://pro.nodespace.ai/pro/latest-version",
            },
            download_url: Some("https://pro.nodespace.ai/"),
        })
        .plugin(tauri_plugin_nodespace_sync::init())
}

fn main() {
    nodespace_app_lib::run(extensions(), context())
}

/// This crate's Tauri context: its tauri.conf.json, ACL and assets. Generic over
/// the runtime so the tests build the same context on `MockRuntime`.
fn context<R: tauri::Runtime>() -> tauri::Context<R> {
    tauri::generate_context!()
}

#[cfg(test)]
mod window_capability_tests;

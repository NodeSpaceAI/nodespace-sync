//! The Sync plugin against this app crate's own capability (`capabilities/sync-window.json`).
//! Core's window capability is tested by the mirrored `window_capability_tests.rs`; this crate
//! adds one capability of its own, and these tests hold it to the same rules.

use std::fs;
use std::path::Path;

use tauri::test::{get_ipc_response, mock_builder, MockRuntime, INVOKE_KEY};
use tauri::webview::InvokeRequest;
use tauri::{App, WebviewWindow, WebviewWindowBuilder};

/// Tauri's own plugin permissions (`core:default`, `core:window:...`) need no crate dependency.
const BUILT_IN_PREFIX: &str = "core";

fn capability_files() -> Vec<(String, serde_json::Value)> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("capabilities");
    let mut files: Vec<_> = fs::read_dir(&dir)
        .expect("the capabilities directory exists")
        .map(|entry| entry.expect("a readable entry").path())
        .filter(|path| path.extension().is_some_and(|e| e == "json"))
        .map(|path| {
            let text = fs::read_to_string(&path).expect("a readable capability file");
            let json = serde_json::from_str(&text).expect("a capability file is JSON");
            (
                path.file_name().unwrap().to_string_lossy().into_owned(),
                json,
            )
        })
        .collect();
    files.sort_by(|a, b| a.0.cmp(&b.0));
    files
}

/// The plugin crate a permission identifier such as `nodespace-sync:default` needs as a direct
/// dependency, or `None` for Tauri's own permissions.
fn crate_for_permission(permission: &str) -> Option<String> {
    let (plugin, _) = permission.split_once(':').unwrap_or((permission, ""));
    (plugin != BUILT_IN_PREFIX).then(|| format!("tauri-plugin-{plugin}"))
}

fn dependencies() -> toml::Table {
    let manifest: toml::Table = include_str!("../Cargo.toml")
        .parse()
        .expect("Cargo.toml is TOML");
    manifest["dependencies"]
        .as_table()
        .expect("a [dependencies] table")
        .clone()
}

/// A capability file in `capabilities/` that names a plugin this crate does not depend on
/// builds cleanly (the permission is resolved against the dependencies' permission files) and
/// the app panics only when it starts. The same rule as core's, applied to this crate's own
/// capability files.
#[test]
fn every_plugin_a_capability_file_of_this_crate_names_is_a_direct_dependency() {
    let dependencies = dependencies();
    let files = capability_files();
    assert!(
        !files.is_empty(),
        "this crate has at least the Sync capability"
    );

    let mut missing = Vec::new();
    let mut checked = 0;
    for (file, json) in &files {
        for permission in json["permissions"].as_array().expect("a permissions array") {
            let permission = permission.as_str().expect("a permission is a string");
            if let Some(krate) = crate_for_permission(permission) {
                checked += 1;
                if !dependencies.contains_key(&krate) {
                    missing.push(format!("{file}: {permission} needs {krate}"));
                }
            }
        }
    }
    assert!(
        checked > 0,
        "the Sync capability grants the Sync plugin's permissions"
    );
    assert!(
        missing.is_empty(),
        "capability files name plugins this crate's [dependencies] do not: {missing:?}"
    );
}

#[test]
fn the_permission_to_crate_rule_maps_the_names_in_use() {
    assert_eq!(
        crate_for_permission("nodespace-sync:default").as_deref(),
        Some("tauri-plugin-nodespace-sync")
    );
    assert_eq!(
        crate_for_permission("opener:default").as_deref(),
        Some("tauri-plugin-opener")
    );
    assert_eq!(crate_for_permission("core:window:allow-close"), None);
}

fn app_with_the_sync_plugin() -> App<MockRuntime> {
    mock_builder()
        .plugin(tauri_plugin_nodespace_sync::init())
        .build(crate::context())
        .expect("the app builds from this crate's context with the Sync plugin")
}

fn window(app: &App<MockRuntime>, label: &str) -> WebviewWindow<MockRuntime> {
    WebviewWindowBuilder::new(app, label, Default::default())
        .build()
        .expect("the window builds")
}

/// Invokes `command` from `window` the way the frontend would; the reply is the raw JSON, or
/// the refusal's text.
fn invoke(window: &WebviewWindow<MockRuntime>, command: &str) -> Result<serde_json::Value, String> {
    let url = if cfg!(windows) {
        "http://tauri.localhost"
    } else {
        "tauri://localhost"
    };
    let request = InvokeRequest {
        cmd: command.into(),
        callback: tauri::ipc::CallbackFn(0),
        error: tauri::ipc::CallbackFn(1),
        url: url.parse().expect("a valid URL"),
        // One body for every command: each reads the arguments it names and ignores the rest.
        body: tauri::ipc::InvokeBody::Json(serde_json::json!({
            "email": "a@example.com",
            "role": "member",
            "personId": "p-1"
        })),
        headers: Default::default(),
        invoke_key: INVOKE_KEY.to_string(),
    };
    get_ipc_response(window, request)
        .map(|body| body.deserialize().expect("a JSON reply"))
        .map_err(|refusal| refusal.to_string())
}

/// Whether a reply is the capability ACL's refusal ("... not allowed ...") rather than a
/// command's own result or error.
fn is_acl_refusal(reply: &Result<serde_json::Value, String>) -> bool {
    matches!(reply, Err(text) if text.contains("not allowed"))
}

#[test]
fn only_the_acl_refusal_wording_counts_as_a_refusal() {
    let err = |t: &str| Err::<serde_json::Value, String>(t.to_string());
    assert!(is_acl_refusal(&err(
        "plugin:x|y not allowed on window \"other\""
    )));
    assert!(!is_acl_refusal(&err("not connected")));
    assert!(!is_acl_refusal(&err(
        "could not locate the app's resources: no such file"
    )));
    assert!(!is_acl_refusal(&Ok(serde_json::json!(null))));
}

/// Each Sync command reaches the plugin from the `main` window, and from no other window. With
/// no daemon link the command answers with its own "not connected" error, which tells an
/// allowed call (the command ran, whatever it answered) from a refused one (the ACL said
/// "not allowed").
#[test]
fn the_sync_commands_are_granted_to_the_main_window_only() {
    let app = app_with_the_sync_plugin();
    let main = window(&app, "main");
    let other = window(&app, "other");

    // Every command the plugin lists, not a copy of the list that could fall behind it.
    let commands = include_str!("../plugin/build.rs")
        .split("const COMMANDS: &[&str] = &[")
        .nth(1)
        .and_then(|rest| rest.split("];").next())
        .expect("the plugin's build.rs has a COMMANDS list")
        .split(',')
        .map(|c| c.trim().trim_matches('"'))
        .filter(|c| !c.is_empty())
        .collect::<Vec<_>>();
    assert!(commands.contains(&"list_workspaces"), "{commands:?}");
    for command in commands {
        let name = format!("plugin:nodespace-sync|{command}");
        // Allowed means "the ACL did not refuse it": the command ran and failed (or succeeded)
        // in its own way. What that way is depends on the platform (uninstall_sync needs a
        // resource directory a test app lacks, and each OS words that error differently), so
        // only the ACL's refusal wording is pinned, and only here, never the command's error.
        let reached = invoke(&main, &name);
        assert!(
            !is_acl_refusal(&reached),
            "{name} from main must not be refused by the ACL, got: {reached:?}"
        );
        let refused = invoke(&other, &name);
        assert!(
            is_acl_refusal(&refused),
            "{name} from another window is refused by the ACL, got: {refused:?}"
        );
    }
}

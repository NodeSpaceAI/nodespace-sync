//! Source-level guard for the declared level: every request to the workspace carries it
//! because every client that talks to the workspace is built from
//! `device_registry::workspace_client_builder`. A client built straight from
//! `reqwest::Client::builder()` or `reqwest::Client::new()` in production code is a
//! request without the header, so each such place must be listed here as one that does
//! not talk to the workspace.

use std::fs;
use std::path::{Path, PathBuf};

/// Files whose own clients talk to the sign-in endpoints, the update feed or the Worker,
/// not to the workspace.
const NOT_THE_WORKSPACE: &[&str] = &[
    "src/auth/supabase.rs",
    "src/auth/refresh.rs",
    "src/device_registry.rs",
    "nodespaced-sync/src/auth/pkce.rs",
    "nodespaced-sync/src/auth/refresh.rs",
];

/// The sign-out calls of the daemon's service file go to the sign-in endpoint.
const GRPC_SIGN_OUT_CLIENTS: usize = 2;

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn no_client_for_the_workspace_is_built_without_the_declared_level() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    rust_files(&root.join("src"), &mut files);
    rust_files(&root.join("nodespaced-sync/src"), &mut files);
    let mut offenders = Vec::new();
    let mut grpc_direct = 0;
    for path in files {
        let rel = path
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        if NOT_THE_WORKSPACE.contains(&rel.as_str()) {
            continue;
        }
        let text = fs::read_to_string(&path).unwrap_or_default();
        let production = match text.find("\n#[cfg(test)]\nmod ") {
            Some(i) => &text[..i],
            None => &text,
        };
        let hits = production.matches("reqwest::Client::builder()").count()
            + production.matches("reqwest::Client::new()").count();
        if rel == "nodespaced-sync/src/cloud_sync/grpc.rs" {
            grpc_direct = hits;
        } else if hits > 0 {
            offenders.push(format!("{rel}: {hits}"));
        }
    }
    assert!(
        offenders.is_empty(),
        "build the client from device_registry::workspace_client_builder: {offenders:?}"
    );
    assert_eq!(
        grpc_direct, GRPC_SIGN_OUT_CLIENTS,
        "a new client in the daemon service file: build it from the workspace builder, or it is a sign-in call"
    );
}

//! Source-level guard for the Sync client id.
//!
//! The Sync service writes through one `NodeService` handle built in one place,
//! `nodespace_sync::echo::replicated_apply_service`, which sets the client id AND
//! the replicated-apply write context. A call site that tagged a service with the
//! client id by hand would label its writes as Sync's (so the push side skips them)
//! without the context (so core would run the local rules on them), and the
//! omission would be silent. This test fails when any source outside `src/echo.rs`
//! hands the Sync client id, as a literal or through the constant, to `with_client`.

use std::fs;
use std::path::{Path, PathBuf};

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if name != "target" && name != "node_modules" && name != ".core" {
                rust_files(&path, out);
            }
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

/// Every Rust source of the workspace (library, daemon, app, plugin, examples,
/// tests) with its repository-relative path.
fn all_sources() -> Vec<(String, String)> {
    let mut files = Vec::new();
    for dir in [
        "src",
        "nodespaced-sync",
        "app/src",
        "app/plugin/src",
        "examples",
        "tests",
    ] {
        rust_files(&root().join(dir), &mut files);
    }
    files
        .into_iter()
        .map(|p| {
            let rel = p
                .strip_prefix(root())
                .unwrap_or(&p)
                .to_string_lossy()
                .replace('\\', "/");
            (rel, fs::read_to_string(&p).unwrap_or_default())
        })
        .collect()
}

/// The text with every whitespace character removed, so a call split over lines
/// or spaced oddly still matches.
fn squeezed(text: &str) -> String {
    text.chars().filter(|c| !c.is_whitespace()).collect()
}

/// Every way a source can hand the Sync client id to `with_client`.
fn tags_with_the_sync_client_id(text: &str) -> bool {
    let s = squeezed(text);
    s.contains("with_client(\"sync-service\")")
        || s.contains("with_client(SYNC_SERVICE_CLIENT_ID)")
        || s.contains("with_client(nodespace_sync::echo::SYNC_SERVICE_CLIENT_ID)")
        || s.contains("with_client(echo::SYNC_SERVICE_CLIENT_ID)")
        || s.contains("with_client(crate::echo::SYNC_SERVICE_CLIENT_ID)")
}

#[test]
fn only_the_echo_module_tags_a_service_with_the_sync_client_id() {
    let offenders: Vec<String> = all_sources()
        .into_iter()
        .filter(|(rel, _)| rel != "src/echo.rs" && rel != "tests/sync_client_id_source_guard.rs")
        .filter(|(_, text)| tags_with_the_sync_client_id(text))
        .map(|(rel, _)| rel)
        .collect();
    assert!(
        offenders.is_empty(),
        "build the Sync handle with nodespace_sync::echo::replicated_apply_service, never \
         with_client(<the Sync client id>); found in: {offenders:?}"
    );
}

/// The guard must see what it claims to: the one place that does the tagging.
#[test]
fn the_guard_recognises_the_constructor_itself() {
    let echo = fs::read_to_string(root().join("src/echo.rs")).unwrap();
    assert!(tags_with_the_sync_client_id(&echo));
    assert!(tags_with_the_sync_client_id(
        "ns\n    .with_client( \"sync-service\" )"
    ));
    assert!(!tags_with_the_sync_client_id("ns.with_client(\"user\")"));
}

/// The constructor sets the typed context next to the label.
#[test]
fn the_constructor_sets_the_write_context() {
    let echo = squeezed(&fs::read_to_string(root().join("src/echo.rs")).unwrap());
    assert!(echo.contains(
        ".with_client(SYNC_SERVICE_CLIENT_ID).with_write_context(REPLICATED_APPLY_WRITE_CONTEXT)"
    ));
}

/// The two production paths that write on behalf of the cloud take the handle
/// from the one constructor: the orchestrator's apply service (every pull, live
/// apply, reconnect replay and conflict resolution takes it) and the removal wipe.
#[test]
fn the_apply_paths_use_the_constructor() {
    for rel in [
        "nodespaced-sync/src/cloud_sync/orchestrator.rs",
        "nodespaced-sync/src/cloud_sync/status.rs",
    ] {
        let text = fs::read_to_string(root().join(rel)).unwrap();
        let production = match text.find("\n#[cfg(test)]\nmod ") {
            Some(i) => &text[..i],
            None => &text,
        };
        assert!(
            squeezed(production).contains("replicated_apply_service("),
            "{rel} must build the Sync handle with replicated_apply_service"
        );
    }
}

/// The typed write context is how a handle gets to skip the local rules. Only the
/// constructor may grant it in production code, so a handle for ordinary local
/// work can never be given skip-all by mistake, and a handle that applies cloud
/// data can never be built around the constructor.
#[test]
fn only_the_echo_module_grants_a_write_context_in_production_code() {
    let offenders: Vec<String> = all_sources()
        .into_iter()
        .filter(|(rel, _)| {
            rel.starts_with("src/") && rel != "src/echo.rs"
                || rel.starts_with("nodespaced-sync/src/")
                || rel.starts_with("app/")
        })
        .filter(|(_, text)| {
            // Test modules at the end of a file may build their own contexts.
            let production = match text.find("\n#[cfg(test)]\nmod ") {
                Some(i) => &text[..i],
                None => text.as_str(),
            };
            squeezed(production).contains(".with_write_context(")
        })
        .map(|(rel, _)| rel)
        .collect();
    assert!(
        offenders.is_empty(),
        "only src/echo.rs may call with_write_context in production code; found in: {offenders:?}"
    );
}

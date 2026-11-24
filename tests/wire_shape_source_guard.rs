//! Source-level guard for the one wire shape (ADR-105).
//!
//! The workspace's subtypes `sync-person` / `sync-collection` and the `plugin:`-prefixed
//! state keys are gone from the wire: a person is `person`, a collection is `collection`,
//! Sync's state is a bare declared field. No source may spell the retired names except
//! where it has to:
//!
//! - the constants that hold them (`src/node_kinds.rs`) and the code that moves a local
//!   database an older build wrote to the declared fields (`nodespaced-sync/src/sync_types.rs`,
//!   `src/device_local.rs` for the old schema ids);
//! - the digest of a node, which stays the same as the one earlier builds recorded
//!   (`src/merge.rs`, its test);
//! - the row builder's test that a stale prefixed key is dropped (`src/migration/push.rs`);
//! - tests of the refusal itself: a row in a retired shape is refused by the writer
//!   (`src/push/postgrest.rs`) and set aside by the pull (`nodespaced-sync/src/cloud_sync/apply.rs`).
//!
//! A line that is a comment is always allowed. A new source that needs the names fails here
//! until it is listed with a reason, and an entry that no longer needs them fails too, so the
//! list only shrinks.

use std::fs;
use std::path::{Path, PathBuf};

/// The retired spellings.
const RETIRED: [&str; 4] = [
    "sync-person",
    "sync-collection",
    "plugin:owner_person_id",
    "plugin:auth_status",
];

/// Files that may spell a retired name outside a comment, and why.
const ALLOWED: [(&str, &str); 7] = [
    (
        "src/migration/push.rs",
        "the row builder test: a stale prefixed key is never sent",
    ),
    (
        "src/node_kinds.rs",
        "the constants and the local-database conversion",
    ),
    (
        "src/device_local.rs",
        "the old schema ids an old local database holds",
    ),
    (
        "nodespaced-sync/src/sync_types.rs",
        "the move of an old local database",
    ),
    (
        "src/merge.rs",
        "the digest test: a recorded digest still matches",
    ),
    (
        "src/push/postgrest.rs",
        "the writer's refusal of a retired row, tested",
    ),
    (
        "nodespaced-sync/src/cloud_sync/apply.rs",
        "the pull's refusal of a retired row, tested",
    ),
];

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

/// Every Rust source under `src` of the workspace, with its repository-relative path.
fn sources() -> Vec<(String, String)> {
    let mut files = Vec::new();
    for dir in ["src", "nodespaced-sync/src", "app/src", "app/plugin/src"] {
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
            let text = fs::read_to_string(&p)
                .unwrap_or_else(|e| panic!("the guard cannot read {rel}: {e}"));
            (rel, text)
        })
        .collect()
}

/// The identifiers that hold the retired names: production code outside the allow-list may
/// not use them either (tests, below the file's `mod tests`, may, to build a refused row).
const RETIRED_IDENTS: [&str; 2] = ["LEGACY_SYNC_", "LEGACY_EXTENSION_"];

/// The non-comment lines of `text` above its test module that use a retired identifier.
fn offending_idents(text: &str) -> Vec<(usize, String)> {
    let lines: Vec<&str> = text.lines().collect();
    let test_start = lines
        .windows(2)
        .position(|w| w[0].trim() == "#[cfg(test)]" && w[1].trim_start().starts_with("mod tests"))
        .unwrap_or(lines.len());
    lines
        .iter()
        .enumerate()
        .take(test_start)
        .filter(|(_, line)| !line.trim_start().starts_with("//"))
        .filter(|(_, line)| RETIRED_IDENTS.iter().any(|id| line.contains(id)))
        .map(|(i, line)| (i + 1, line.trim().to_string()))
        .collect()
}

/// The lines of `text` that spell a retired name outside a comment: `(line number, line)`.
fn offending_lines(text: &str) -> Vec<(usize, String)> {
    text.lines()
        .enumerate()
        .filter(|(_, line)| !line.trim_start().starts_with("//"))
        .filter(|(_, line)| RETIRED.iter().any(|name| line.contains(name)))
        .map(|(i, line)| (i + 1, line.trim().to_string()))
        .collect()
}

#[test]
fn no_source_spells_a_retired_name_outside_the_allow_list() {
    let sources = sources();
    assert!(
        sources.len() > 50,
        "the guard saw {} sources; the walk is off",
        sources.len()
    );
    let mut violations = Vec::new();
    for (rel, text) in &sources {
        if ALLOWED.iter().any(|(path, _)| path == rel) {
            continue;
        }
        for (n, line) in offending_lines(text)
            .into_iter()
            .chain(offending_idents(text))
        {
            violations.push(format!("{rel}:{n}: {line}"));
        }
    }
    assert!(
        violations.is_empty(),
        "a retired wire name appears outside the allow-list (use \
         `node_kinds::LEGACY_SYNC_*` in a test of the refusal, or drop it):\n{}",
        violations.join("\n")
    );
}

#[test]
fn every_allow_list_entry_still_needs_its_place() {
    let sources = sources();
    for (path, why) in ALLOWED {
        let (_, text) = sources
            .iter()
            .find(|(rel, _)| rel == path)
            .unwrap_or_else(|| panic!("{path} ({why}) is on the allow-list but does not exist"));
        assert!(
            !offending_lines(text).is_empty(),
            "{path} ({why}) no longer spells a retired name: remove it from the allow-list"
        );
    }
}

#[test]
fn the_scan_finds_a_retired_name_and_skips_a_comment() {
    assert_eq!(offending_lines("let a = 1;\n").len(), 0);
    assert_eq!(
        offending_lines("    // the old sync-collection bucket\n").len(),
        0
    );
    assert_eq!(
        offending_lines("let t = \"sync-collection\";\n"),
        vec![(1, "let t = \"sync-collection\";".to_string())]
    );
    for name in RETIRED {
        assert_eq!(
            offending_lines(&format!("x(\"{name}\")")).len(),
            1,
            "{name}"
        );
    }
}

#[test]
fn the_identifier_scan_skips_the_test_module_and_comments() {
    let src = "// LEGACY_SYNC_X\nlet a = LEGACY_SYNC_COLLECTION;\n#[cfg(test)]\nmod tests {\n    let b = LEGACY_SYNC_PERSON;\n}\n";
    assert_eq!(
        offending_idents(src),
        vec![(2, "let a = LEGACY_SYNC_COLLECTION;".to_string())]
    );
    assert_eq!(
        offending_idents("use x::LEGACY_EXTENSION_SCHEMA_IDS;\n").len(),
        1
    );
}

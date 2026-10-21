//! Source-level guards for the AI-chat policy (ADR-085 §3).
//!
//! The policy's real enforcement is behavioural (the writer refuses a chat, the
//! candidate filters drop it, the pull apply settles it), and each of those has its own
//! tests. These tests pin the *shape* that makes the claim "every push and pull path
//! passes the one predicate" true, so a path added later fails loudly instead of
//! quietly skipping it.

use std::fs;
use std::path::{Path, PathBuf};

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// Every `.rs` file under `dir`, recursively.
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

/// Production Rust sources of the library and the daemon.
fn production_sources() -> Vec<(String, String)> {
    let mut files = Vec::new();
    rust_files(&root().join("src"), &mut files);
    rust_files(&root().join("nodespaced-sync/src"), &mut files);
    files
        .into_iter()
        .map(|p| {
            let rel = p
                .strip_prefix(root())
                .unwrap_or(&p)
                .to_string_lossy()
                .replace('\\', "/");
            let text = fs::read_to_string(&p).unwrap_or_default();
            // Only the code above the file's test module counts as production.
            let production = match text.find("\n#[cfg(test)]\nmod ") {
                Some(i) => text[..i].to_string(),
                None => text,
            };
            (rel, production)
        })
        .collect()
}

/// The body of the first function called `name`, up to the next function declared at
/// the same or a lesser indent. Good enough to ask "does this function mention X".
fn fn_body<'a>(src: &'a str, name: &str) -> &'a str {
    let needle = format!("fn {name}(");
    let start = src
        .find(&needle)
        .unwrap_or_else(|| panic!("fn {name} not found"));
    let rest = &src[start + needle.len()..];
    let end = [
        "\npub async fn ",
        "\nasync fn ",
        "\npub fn ",
        "\nfn ",
        "\n    pub async fn ",
        "\n    async fn ",
    ]
    .iter()
    .filter_map(|m| rest.find(m))
    .min()
    .unwrap_or(rest.len());
    &rest[..end]
}

/// A writer built in production code always gets the database's chat gate. The default
/// gate of `PostgrestWriter::new` judges by node type alone and cannot see ancestry.
#[test]
fn every_production_writer_is_built_with_the_chat_gate() {
    let mut seen = 0;
    for (file, src) in production_sources() {
        if file == "src/push/postgrest.rs" {
            continue; // the definition itself
        }
        let mut from = 0;
        while let Some(i) = src[from..].find("PostgrestWriter::new(") {
            let at = from + i;
            seen += 1;
            let window = &src[at..(at + 700).min(src.len())];
            assert!(
                window.contains(".with_chat_gate("),
                "{file}: a PostgrestWriter is built without `.with_chat_gate(..)`"
            );
            assert!(
                window.contains(".with_built_in_gate("),
                "{file}: a PostgrestWriter is built without `.with_built_in_gate(..)`"
            );
            from = at + 1;
        }
    }
    assert!(
        seen >= 3,
        "expected the live, sweep and migration writers; saw {seen}"
    );
}

/// Only these production files talk to the cloud through the writer. A file added to
/// the list is a deliberate act: its author has checked that the path filters chats
/// (the writer refuses them regardless) and has a test for it.
const WRITER_CALLERS: &[&str] = &[
    "src/push/postgrest.rs",
    "src/push/supabase.rs",
    "src/migration/push.rs",
    "src/migration/plan.rs",
    // Creates and finds the member's private collection (a collection node, never a chat);
    // the chat writer calls stay in the files above.
    "src/chat_sync.rs",
    "nodespaced-sync/src/cloud_sync/orchestrator.rs",
];

const WRITER_CALLS: &[&str] = &[
    ".insert_node_with_member_of(",
    ".ensure_member_of(",
    ".insert_relationship(",
    "writer.delete_relationship(",
    ".delete_relationship(&self.token()",
    ".delete_relationship(jwt",
    ".delete_relationship_if_sync_seq(",
    ".probe_node(",
    ".parent_edges(",
    ".count_present(",
    "writer.insert_node(",
    "writer.update_node(",
    "writer.delete_node(",
];

#[test]
fn no_new_file_talks_to_the_cloud_without_review() {
    for (file, src) in production_sources() {
        if WRITER_CALLERS.contains(&file.as_str()) {
            continue;
        }
        for call in WRITER_CALLS {
            assert!(
                !src.contains(call),
                "{file} calls the cloud writer ({call}). Route the new path through the chat \
                 policy (ChatGate::permits) with a test that a chat never reaches the cloud \
                 through it, then add the file to WRITER_CALLERS."
            );
        }
    }
}

/// The push entry points name the gate: the live consumer's event handler, the sweep's
/// candidate selection, the membership sweep and the first-sync count.
#[test]
fn the_push_entry_points_consult_the_chat_gate() {
    let supabase = fs::read_to_string(root().join("src/push/supabase.rs")).unwrap();
    assert!(
        fn_body(&supabase, "handle_event").contains("withheld_by_chat_policy"),
        "the live push event handler must apply the chat policy first"
    );
    let orchestrator =
        fs::read_to_string(root().join("nodespaced-sync/src/cloud_sync/orchestrator.rs")).unwrap();
    for f in ["push_unsynced_once", "push_unsynced_memberships_once"] {
        assert!(
            fn_body(&orchestrator, f).contains("chat_gate"),
            "{f} must apply the chat policy to its candidates"
        );
    }
    let bind = fs::read_to_string(root().join("nodespaced-sync/src/cloud_sync/bind.rs")).unwrap();
    assert!(
        fn_body(&bind, "count_nodes_to_share").contains("permits_node"),
        "the first-sync count must exclude what the sweep would not send"
    );
    let plan = fs::read_to_string(root().join("src/migration/plan.rs")).unwrap();
    assert!(
        fn_body(&plan, "run").contains("chat_gate()"),
        "the migration scan must apply the chat policy"
    );
    let push = fs::read_to_string(root().join("src/migration/push.rs")).unwrap();
    assert!(
        fn_body(&push, "push_children_edges_skipping").contains("chat_gate()"),
        "the has_child edge pass must apply the chat policy"
    );
}

/// The pull entry points name the gate: every way a cloud change is applied locally.
#[test]
fn the_pull_entry_points_consult_the_chat_gate() {
    let apply = fs::read_to_string(root().join("nodespaced-sync/src/cloud_sync/apply.rs")).unwrap();
    for f in [
        "apply_change",
        "apply_node_upserts_batched",
        "apply_cold_rel_sweep_batched",
    ] {
        let body = fn_body(&apply, f);
        assert!(
            body.contains("withheld_from_pull") || body.contains("chat_gate"),
            "{f} must apply the chat policy to the cloud changes it applies"
        );
    }
}

/// The public methods of `PostgrestWriter`, read from its source, so a method added later
/// is covered without anyone extending a list.
fn writer_method_names() -> Vec<String> {
    let src = fs::read_to_string(root().join("src/push/postgrest.rs")).unwrap();
    let start = src
        .find("impl PostgrestWriter {")
        .expect("the writer impl block");
    let impl_src = &src[start..];
    let end = impl_src.find("\n}\n").expect("end of the impl block");
    impl_src[..end]
        .split("\n    pub async fn ")
        .skip(1)
        .map(|chunk| {
            chunk
                .split(['(', '<'])
                .next()
                .unwrap_or_default()
                .to_string()
        })
        .collect()
}

/// No file outside the reviewed callers names ANY public writer method as a call, whatever
/// the variable holding the writer is called. (`WRITER_CALLS` only knows the spellings
/// somebody thought of.) A method name shared with a type of the local store is excluded
/// by requiring the call to follow a writer-like receiver word.
#[test]
fn no_unreviewed_file_calls_any_writer_method() {
    let names = writer_method_names();
    assert!(
        names.len() >= 15,
        "the guard read {} writer methods; the parse is off",
        names.len()
    );
    for (file, src) in production_sources() {
        if WRITER_CALLERS.contains(&file.as_str()) {
            continue;
        }
        for name in &names {
            for receiver in ["writer", "pw", "w", "poster", "cloud", "postgrest"] {
                let call = format!("{receiver}.{name}(");
                assert!(
                    !src.contains(&call),
                    "{file} calls the cloud writer ({call}). Route the new path through the chat \
                     policy with a test that a chat never reaches the cloud through it, then add \
                     the file to WRITER_CALLERS."
                );
            }
        }
    }
}

/// The one place the writer judges a subject also holds an admitted chat back while the
/// workspace has not reported the type family: the private collection id outlives the
/// session, the probe starts again at level 0.
#[test]
fn the_writer_gate_holds_an_admitted_chat_below_the_typed_level() {
    let src = fs::read_to_string(root().join("src/push/postgrest.rs")).unwrap();
    assert!(
        fn_body(&src, "permit").contains("is_typed()"),
        "PostgrestWriter::permit must hold an admitted chat back until the workspace is typed"
    );
}

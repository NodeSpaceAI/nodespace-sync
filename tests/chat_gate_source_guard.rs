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
        "\n    pub(crate) async fn ",
        "\n    pub(crate) fn ",
        "\n    async fn ",
        "\n    fn ",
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

/// The public methods of `PostgrestWriter` (`pub` and `pub(crate)`, async or not), read from
/// its source, so a method added later is covered without anyone extending a list.
fn writer_method_names() -> Vec<String> {
    let src = fs::read_to_string(root().join("src/push/postgrest.rs")).unwrap();
    let start = src
        .find("impl PostgrestWriter {")
        .expect("the writer impl block");
    let impl_src = &src[start..];
    let end = impl_src.find("\n}\n").expect("end of the impl block");
    let mut names = Vec::new();
    for line in impl_src[..end].lines() {
        // A method of the impl block: four spaces of indent, then the declaration.
        let Some(decl) = line.strip_prefix("    ") else {
            continue;
        };
        let decl = decl
            .strip_prefix("pub(crate) ")
            .or_else(|| decl.strip_prefix("pub "));
        let Some(decl) = decl else { continue };
        let decl = decl.strip_prefix("async ").unwrap_or(decl);
        if let Some(rest) = decl.strip_prefix("fn ") {
            let name: String = rest
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_')
                .collect();
            names.push(name);
        }
    }
    names
}

/// Builders and accessors of the writer: they send nothing.
const WRITER_NON_REQUEST_METHODS: &[&str] = &[
    "new",
    "with_chat_gate",
    "with_known_edges",
    "known_edges",
    "with_built_in_gate",
    "with_typed_wire",
    "chat_gate",
    "built_in_gate",
    "typed_wire",
    "exists_locally",
];

/// Names a type of the local store shares with the writer (`NodeService::delete_node`...).
/// A call to one of these through any receiver counts as a writer call unless the
/// receiver is one of the known local-store names below (an allow-list: a writer held in
/// a variable of a new name is caught, a new store variable must be added here on purpose).
const AMBIGUOUS_NAMES: &[&str] = &[
    "delete_node",
    "insert_node",
    "update_node",
    "delete_relationship",
];

/// Identifiers that hold the local `NodeService` (or a type of this crate with its own
/// method of the same name) where an ambiguous name is called.
const LOCAL_STORE_RECEIVERS: &[&str] = &["ns", "ns2", "node_service", "local", "store", "self"];

/// The identifier right before the `.` at `dot` in `text`.
fn receiver_before(text: &str, dot: usize) -> &str {
    let head = &text[..dot];
    let start = head
        .rfind(|c: char| !(c.is_alphanumeric() || c == '_'))
        .map_or(0, |i| i + 1);
    &head[start..]
}

/// The source with whitespace removed around `.`, `::` and `(`, and runs of it elsewhere
/// collapsed to one space, so a call wrapped over several lines reads as one token run
/// while `match ns` stays two words.
fn squeezed(src: &str) -> String {
    let chars: Vec<char> = src.chars().collect();
    let mut out = String::with_capacity(src.len());
    let mut i = 0;
    while i < chars.len() {
        if chars[i].is_whitespace() {
            let mut j = i;
            while j < chars.len() && chars[j].is_whitespace() {
                j += 1;
            }
            let prev = out.chars().last();
            let next = chars.get(j).copied();
            let glue = |c: Option<char>| matches!(c, Some('.' | ':' | '(' | ')' | ',' | '{' | '}'));
            if !(glue(prev) || glue(next) || prev.is_none()) {
                out.push(' ');
            }
            i = j;
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    out
}

/// Limits of this guard: it reads source text, so it does not see a call built by a macro
/// or reached through a trait object, and it only covers the writer. Raw HTTP made outside
/// the writer (the preference client in `src/chat_sync.rs`, the membership reads in
/// `src/pull/membership.rs`, the typed-wire probe) is reviewed by hand: none of it
/// carries a node or an edge.
///
/// No file outside the reviewed callers names ANY writer method as a call, whatever the
/// variable holding the writer is called, however the call is wrapped over lines, and
/// whether it is a method call (`.name(`) or a path call (`PostgrestWriter::name(`).
/// (`WRITER_CALLS` only knows the spellings somebody thought of.)
#[test]
fn no_unreviewed_file_calls_any_writer_method() {
    let names: Vec<String> = writer_method_names()
        .into_iter()
        .filter(|n| !WRITER_NON_REQUEST_METHODS.contains(&n.as_str()))
        .collect();
    assert!(
        names.len() >= 15,
        "the guard read {} writer methods; the parse is off",
        names.len()
    );
    assert!(
        names.iter().any(|n| n == "child_edge_orders"),
        "the parse must see the pub(crate) and plain methods alike"
    );
    for (file, src) in production_sources() {
        if WRITER_CALLERS.contains(&file.as_str()) {
            continue;
        }
        let flat = squeezed(&src);
        for name in &names {
            let mut calls = vec![format!("::{name}(")];
            let method = format!(".{name}(");
            if AMBIGUOUS_NAMES.contains(&name.as_str()) {
                // Any receiver but a known local store counts.
                for (at, _) in flat.match_indices(&method) {
                    let receiver = receiver_before(&flat, at);
                    assert!(
                        LOCAL_STORE_RECEIVERS.contains(&receiver),
                        "{file} calls `{receiver}{method}`: is `{receiver}` the cloud writer? Route \
                         the path through the chat policy and add the file to WRITER_CALLERS, or \
                         add the receiver to LOCAL_STORE_RECEIVERS if it is the local store."
                    );
                }
            } else {
                calls.push(method);
            }
            for call in calls {
                assert!(
                    !flat.contains(&call),
                    "{file} calls the cloud writer ({call}). Route the new path through the chat \
                     policy with a test that a chat never reaches the cloud through it, then add \
                     the file to WRITER_CALLERS."
                );
            }
        }
    }
}

/// Every public method of the writer that is not a builder names its subject to the chat
/// gate (`self.permit...`), `pub(crate)` ones included. (The typed-level hold that sits in
/// `permit` is pinned by a behavioural test in the writer's own tests.)
#[test]
fn every_public_writer_method_consults_the_chat_gate_including_pub_crate() {
    let src = fs::read_to_string(root().join("src/push/postgrest.rs")).unwrap();
    let start = src
        .find("impl PostgrestWriter {")
        .expect("the writer impl block");
    let impl_src = &src[start..];
    let impl_src = &impl_src[..impl_src.find("\n}\n").expect("end of the impl block")];
    let mut checked = 0;
    for name in writer_method_names() {
        if WRITER_NON_REQUEST_METHODS.contains(&name.as_str()) {
            continue;
        }
        let body = fn_body(impl_src, &name);
        assert!(
            body.contains("self.permit"),
            "PostgrestWriter::{name} sends a request without consulting the chat gate"
        );
        checked += 1;
    }
    assert!(checked >= 15, "the guard checked {checked} methods");
}

/// A production writer's config always carries the session's typed-wire handle (or one the
/// caller probed): left at the default it reads level 0 for the whole run and the writer
/// holds every admitted chat back, so a path built without it quietly never sends one.
#[test]
fn every_production_writer_config_is_given_a_typed_wire() {
    let mut seen = 0;
    for (file, src) in production_sources() {
        if file == "src/push/postgrest.rs" {
            continue; // the definition itself
        }
        let flat = squeezed(&src);
        let mut from = 0;
        while let Some(i) = flat[from..].find("PostgrestConfig::new(") {
            let at = from + i;
            seen += 1;
            let window = &flat[at..(at + 400).min(flat.len())];
            assert!(
                window.contains(".with_typed_wire("),
                "{file}: a PostgrestConfig is built without `.with_typed_wire(..)`"
            );
            // A handle made on the spot (default, or a constant level) is not the
            // session's: it never learns what the workspace reported.
            let arg = window.split(".with_typed_wire(").nth(1).unwrap_or_default();
            let arg = arg.split(')').next().unwrap_or_default();
            assert!(
                !arg.contains("default") && !arg.contains("with_level") && !arg.contains("REQUIRED_LEVEL"),
                "{file}: the typed-wire handle of a production writer config must be the session's \
                 (or a probed one), not a constant"
            );
            from = at + 1;
        }
    }
    assert!(
        seen >= 2,
        "expected the session and migration configs; saw {seen}"
    );
}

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
//!
//! Test code is every `#[cfg(test)]` module of a file, whatever it is named, wherever it sits
//! (a file may hold production code after one). An entry marked [`Scope::TestOnly`] may spell
//! the names inside those modules only; its production code may not. A glob import of
//! `node_kinds` fails everywhere: a glob would let a retired constant in without naming it.

use std::fs;
use std::path::{Path, PathBuf};

/// The retired spellings.
const RETIRED: [&str; 4] = [
    "sync-person",
    "sync-collection",
    "plugin:owner_person_id",
    "plugin:auth_status",
];

/// Where a file may spell a retired name.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Scope {
    /// Anywhere in the file: it holds the names (constants, conversions of an old database).
    Whole,
    /// Inside its `#[cfg(test)]` modules only.
    TestOnly,
}

/// Files that may spell a retired name outside a comment, and why.
const ALLOWED: [(&str, Scope, &str); 7] = [
    (
        "src/migration/push.rs",
        Scope::TestOnly,
        "the row builder test: a stale prefixed key is never sent",
    ),
    (
        "src/node_kinds.rs",
        Scope::Whole,
        "the constants and the local-database conversion",
    ),
    (
        "src/device_local.rs",
        Scope::Whole,
        "the old schema ids an old local database holds",
    ),
    (
        "nodespaced-sync/src/sync_types.rs",
        Scope::Whole,
        "the move of an old local database",
    ),
    (
        "src/merge.rs",
        Scope::Whole,
        "the digest test: a recorded digest still matches",
    ),
    (
        "src/push/postgrest.rs",
        Scope::Whole,
        "the writer's refusal of a retired row, tested",
    ),
    (
        "nodespaced-sync/src/cloud_sync/apply.rs",
        Scope::Whole,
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
/// not use them either (tests, inside a `#[cfg(test)]` module, may, to build a refused row).
const RETIRED_IDENTS: [&str; 2] = ["LEGACY_SYNC_", "LEGACY_EXTENSION_"];

/// If a raw string literal (`r"…"`, `r#"…"#`, `br"…"`) starts at `i`: its number of `#` and the
/// index of its opening quote.
fn raw_string_start(chars: &[char], i: usize) -> Option<(usize, usize)> {
    if i > 0 && (chars[i - 1].is_alphanumeric() || chars[i - 1] == '_') {
        return None;
    }
    let mut j = i;
    if chars.get(j) == Some(&'b') {
        j += 1;
    }
    if chars.get(j) != Some(&'r') {
        return None;
    }
    j += 1;
    let mut hashes = 0;
    while chars.get(j) == Some(&'#') {
        hashes += 1;
        j += 1;
    }
    (chars.get(j) == Some(&'"')).then_some((hashes, j))
}

/// The state of the lexer between two characters of a source file.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Lex {
    Code,
    LineComment,
    BlockComment(usize),
    Str,
    /// A raw string closed by `"` and this many `#`.
    RawStr(usize),
}

/// For each line of `text` (index 0 = line 1): is it inside a `#[cfg(test)]` module? A module
/// starts at an attribute line `#[cfg(test)]` followed by `mod NAME {` (any name) and ends at
/// its matching brace. Braces inside strings, raw strings, char literals and comments do not
/// count. Code after a test module is production code again.
fn test_module_lines(text: &str) -> Vec<bool> {
    let chars: Vec<char> = text.chars().collect();
    let line_count = text.lines().count().max(1);
    let mut in_test = vec![false; line_count + 1];
    let mut lex = Lex::Code;
    let mut line = 0usize;
    // Depth of braces in code, and the depth a test module closes at.
    let mut depth = 0usize;
    let mut test_close: Option<usize> = None;
    // An attribute `#[cfg(test)]` was seen and the next item may be the module.
    let mut armed = false;
    let mut item = String::new();
    let mut i = 0usize;
    while i < chars.len() {
        let c = chars[i];
        if test_close.is_some() && line < in_test.len() {
            in_test[line] = true;
        }
        if c == '\n' {
            if lex == Lex::LineComment {
                lex = Lex::Code;
            }
            line += 1;
            if test_close.is_some() && line < in_test.len() {
                in_test[line] = true;
            }
            i += 1;
            continue;
        }
        match lex {
            Lex::LineComment => {}
            Lex::BlockComment(n) => {
                if c == '/' && chars.get(i + 1) == Some(&'*') {
                    lex = Lex::BlockComment(n + 1);
                    i += 1;
                } else if c == '*' && chars.get(i + 1) == Some(&'/') {
                    lex = if n == 1 {
                        Lex::Code
                    } else {
                        Lex::BlockComment(n - 1)
                    };
                    i += 1;
                }
            }
            Lex::Str => {
                if c == '\\' {
                    if chars.get(i + 1) == Some(&'\n') {
                        // A line continuation still ends the physical line.
                    } else {
                        i += 1;
                    }
                } else if c == '"' {
                    lex = Lex::Code;
                }
            }
            Lex::RawStr(hashes) => {
                if c == '"' && (1..=hashes).all(|k| chars.get(i + k) == Some(&'#')) {
                    lex = Lex::Code;
                    i += hashes;
                }
            }
            Lex::Code if raw_string_start(&chars, i).is_some() => {
                let (hashes, quote) = raw_string_start(&chars, i).unwrap_or((0, i));
                lex = Lex::RawStr(hashes);
                i = quote;
            }
            Lex::Code => match c {
                '/' if chars.get(i + 1) == Some(&'/') => {
                    lex = Lex::LineComment;
                    i += 1;
                }
                '/' if chars.get(i + 1) == Some(&'*') => {
                    lex = Lex::BlockComment(1);
                    i += 1;
                }
                '"' => lex = Lex::Str,
                '\'' => {
                    // A char literal (`'{'`, `'\n'`) or a lifetime (`'a`): skip a literal.
                    if chars.get(i + 1) == Some(&'\\') {
                        if let Some(end) =
                            (i + 2..chars.len().min(i + 12)).find(|&k| chars[k] == '\'')
                        {
                            i = end;
                        }
                    } else if chars.get(i + 2) == Some(&'\'') {
                        i += 2;
                    }
                }
                '{' => {
                    if armed && item.trim_start().starts_with("mod ") && test_close.is_none() {
                        test_close = Some(depth);
                        if line < in_test.len() {
                            in_test[line] = true;
                        }
                    }
                    armed = false;
                    item.clear();
                    depth += 1;
                }
                '}' => {
                    depth = depth.saturating_sub(1);
                    if test_close == Some(depth) {
                        test_close = None;
                    }
                    armed = false;
                    item.clear();
                }
                ';' => {
                    armed = false;
                    item.clear();
                }
                _ => {
                    // Track the text between a `#[cfg(test)]` attribute and the next brace.
                    if c == '#' && chars[i..].iter().take(12).collect::<String>() == "#[cfg(test)]"
                    {
                        armed = true;
                        item.clear();
                        i += "#[cfg(test)]".len() - 1;
                    } else if armed {
                        item.push(c);
                    }
                }
            },
        }
        i += 1;
    }
    in_test.truncate(line_count);
    in_test
}

/// The non-comment lines of `text` that use a retired identifier, with whether the line is
/// inside a test module: `(line number, line, in test)`.
fn ident_lines(text: &str) -> Vec<(usize, String, bool)> {
    let in_test = test_module_lines(text);
    text.lines()
        .enumerate()
        .filter(|(_, line)| !line.trim_start().starts_with("//"))
        .filter(|(_, line)| RETIRED_IDENTS.iter().any(|id| line.contains(id)))
        .map(|(i, line)| (i + 1, line.trim().to_string(), in_test[i]))
        .collect()
}

/// The non-comment lines of `text` that spell a retired name: `(line number, line, in test)`.
fn name_lines(text: &str) -> Vec<(usize, String, bool)> {
    let in_test = test_module_lines(text);
    text.lines()
        .enumerate()
        .filter(|(_, line)| !line.trim_start().starts_with("//"))
        .filter(|(_, line)| RETIRED.iter().any(|name| line.contains(name)))
        .map(|(i, line)| (i + 1, line.trim().to_string(), in_test[i]))
        .collect()
}

/// May a file with this allow-list `scope` spell a retired name, on a line that is (or is not)
/// in one of its test modules?
fn name_allowed(scope: Option<Scope>, in_test: bool) -> bool {
    match scope {
        Some(Scope::Whole) => true,
        Some(Scope::TestOnly) => in_test,
        None => false,
    }
}

/// May a file use a retired constant on such a line? Any file may in a test module, to build a
/// row that must be refused; outside one only a file that holds the names.
fn ident_allowed(scope: Option<Scope>, in_test: bool) -> bool {
    in_test || scope == Some(Scope::Whole)
}

/// The `use` items of `text` that import `node_kinds` with a glob: `use x::node_kinds::*;`,
/// `use x::node_kinds::{self, *};`, however the item is wrapped over lines. `(line, item)`.
fn glob_imports_of_node_kinds(text: &str) -> Vec<(usize, String)> {
    let mut found = Vec::new();
    let lines: Vec<&str> = text.lines().collect();
    let mut i = 0;
    while i < lines.len() {
        let t = lines[i].trim_start();
        let starts_use =
            t.starts_with("use ") || t.starts_with("pub use ") || t.starts_with("pub(crate) use ");
        if starts_use && !t.starts_with("//") {
            let mut item = String::new();
            let first = i;
            while i < lines.len() {
                item.push_str(lines[i].trim());
                item.push(' ');
                if lines[i].contains(';') {
                    break;
                }
                i += 1;
            }
            if let Some(after) = item.split("node_kinds").nth(1) {
                let tail = after.trim_start_matches("::").trim_start();
                let glob = tail.starts_with('*') || (tail.starts_with('{') && tail.contains('*'));
                // `use crate::node_kinds as nk;`-style renames and plain paths are fine.
                if glob {
                    found.push((first + 1, item.trim().to_string()));
                }
            }
        }
        i += 1;
    }
    found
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
        let scope = ALLOWED
            .iter()
            .find(|(path, _, _)| path == rel)
            .map(|(_, scope, _)| *scope);
        // A retired name spelled out is allowed where the entry says. A retired constant is
        // also allowed in any file's test modules, to build a row that must be refused.
        for (n, line, in_test) in name_lines(text) {
            if !name_allowed(scope, in_test) {
                violations.push(format!("{rel}:{n}: {line}"));
            }
        }
        for (n, line, in_test) in ident_lines(text) {
            if !ident_allowed(scope, in_test) {
                violations.push(format!("{rel}:{n}: {line}"));
            }
        }
    }
    assert!(
        violations.is_empty(),
        "a retired wire name appears outside the allow-list (use \
         `node_kinds::LEGACY_SYNC_*` in a test of the refusal, or drop it; an entry marked \
         test-only may spell it inside `#[cfg(test)]` modules only):\n{}",
        violations.join("\n")
    );
}

#[test]
fn no_source_imports_node_kinds_with_a_glob() {
    let mut violations = Vec::new();
    for (rel, text) in sources() {
        for (n, item) in glob_imports_of_node_kinds(&text) {
            violations.push(format!("{rel}:{n}: {item}"));
        }
    }
    assert!(
        violations.is_empty(),
        "a glob import of `node_kinds` hides which retired constant a file uses; name what is \
         imported:\n{}",
        violations.join("\n")
    );
}

#[test]
fn every_allow_list_entry_still_needs_its_place() {
    let sources = sources();
    for (path, scope, why) in ALLOWED {
        let (_, text) = sources
            .iter()
            .find(|(rel, _)| rel == path)
            .unwrap_or_else(|| panic!("{path} ({why}) is on the allow-list but does not exist"));
        let uses = name_lines(text);
        assert!(
            uses.iter().any(|(_, _, in_test)| match scope {
                Scope::Whole => true,
                Scope::TestOnly => *in_test,
            }),
            "{path} ({why}) no longer spells a retired name{}: remove it from the allow-list",
            if scope == Scope::TestOnly {
                " in a test module"
            } else {
                ""
            }
        );
    }
}

#[test]
fn the_scan_finds_a_retired_name_and_skips_a_comment() {
    assert_eq!(name_lines("let a = 1;\n").len(), 0);
    assert_eq!(
        name_lines("    // the old sync-collection bucket\n").len(),
        0
    );
    assert_eq!(
        name_lines("let t = \"sync-collection\";\n"),
        vec![(1, "let t = \"sync-collection\";".to_string(), false)]
    );
    for name in RETIRED {
        assert_eq!(name_lines(&format!("x(\"{name}\")")).len(), 1, "{name}");
    }
}

#[test]
fn the_identifier_scan_skips_test_modules_and_comments() {
    let src = "// LEGACY_SYNC_X\nlet a = LEGACY_SYNC_COLLECTION;\n#[cfg(test)]\nmod tests {\n    let b = LEGACY_SYNC_PERSON;\n}\n";
    let uses = ident_lines(src);
    assert_eq!(
        uses,
        vec![
            (2, "let a = LEGACY_SYNC_COLLECTION;".to_string(), false),
            (5, "let b = LEGACY_SYNC_PERSON;".to_string(), true),
        ]
    );
    assert_eq!(
        ident_lines("use x::LEGACY_EXTENSION_SCHEMA_IDS;\n").len(),
        1
    );
}

/// Production code that follows the first test module, and code in a test module with any
/// other name, is scanned as what it is.
#[test]
fn the_scan_goes_past_the_first_test_module_and_knows_every_test_module() {
    let after = "fn a() {}\n#[cfg(test)]\nmod tests {\n    fn t() { let _ = LEGACY_SYNC_PERSON; }\n}\nfn prod() { let _ = LEGACY_SYNC_COLLECTION; }\n";
    assert_eq!(
        ident_lines(after)
            .into_iter()
            .map(|(n, _, t)| (n, t))
            .collect::<Vec<_>>(),
        vec![(4, true), (6, false)]
    );
    let renamed = "#[cfg(test)]\nmod guard_tests {\n    const X: &str = \"sync-person\";\n}\n";
    assert_eq!(
        name_lines(renamed)
            .into_iter()
            .map(|(n, _, t)| (n, t))
            .collect::<Vec<_>>(),
        vec![(3, true)]
    );
    // A second test module is test code too, and the code between the two is not.
    let two = "#[cfg(test)]\nmod one {\n    const A: &str = \"sync-person\";\n}\nconst B: &str = \"sync-person\";\n#[cfg(test)]\nmod two {\n    const C: &str = \"sync-person\";\n}\n";
    assert_eq!(
        name_lines(two)
            .into_iter()
            .map(|(n, _, t)| (n, t))
            .collect::<Vec<_>>(),
        vec![(3, true), (5, false), (8, true)]
    );
    // An attribute on something that is not a module opens no test region.
    let not_a_mod = "#[cfg(test)]\nfn helper() {\n    let _ = \"sync-person\";\n}\n";
    assert_eq!(
        name_lines(not_a_mod)
            .into_iter()
            .map(|(n, _, t)| (n, t))
            .collect::<Vec<_>>(),
        vec![(3, false)]
    );
}

/// Braces inside strings, raw strings, char literals and comments do not end or extend a
/// test module.
#[test]
fn braces_in_strings_and_comments_do_not_move_the_test_module_boundary() {
    let src = [
        "#[cfg(test)]\n",
        "mod tests {\n",
        "    const A: &str = \"}\";\n",
        "    const B: &str = r#\"x\"} y\"#;\n",
        "    const C: char = '}';\n",
        "    // }\n",
        "    /* } */\n",
        "    const D: &str = \"sync-person\";\n",
        "}\n",
        "const E: &str = \"sync-person\";\n",
    ]
    .concat();
    assert_eq!(
        name_lines(&src)
            .into_iter()
            .map(|(n, _, t)| (n, t))
            .collect::<Vec<_>>(),
        vec![(8, true), (10, false)]
    );
}

#[test]
fn a_glob_import_of_node_kinds_is_found_however_it_is_written() {
    for src in [
        "use nodespace_sync::node_kinds::*;\n",
        "use crate::node_kinds::*;\n",
        "pub use crate::node_kinds::*;\n",
        "use nodespace_sync::node_kinds::{self, *};\n",
        "use nodespace_sync::node_kinds::{\n    PERSON,\n    *,\n};\n",
    ] {
        assert_eq!(glob_imports_of_node_kinds(src).len(), 1, "{src}");
    }
    for src in [
        "use nodespace_sync::node_kinds::{COLLECTION, PERSON};\n",
        "use nodespace_sync::node_kinds;\n",
        "use nodespace_sync::other::*;\n",
        "// use nodespace_sync::node_kinds::*;\n",
    ] {
        assert!(glob_imports_of_node_kinds(src).is_empty(), "{src}");
    }
}

#[test]
fn a_test_only_entry_may_spell_a_name_in_its_tests_and_nowhere_else() {
    assert!(name_allowed(Some(Scope::TestOnly), true));
    assert!(!name_allowed(Some(Scope::TestOnly), false));
    assert!(name_allowed(Some(Scope::Whole), false));
    assert!(!name_allowed(None, true));
    assert!(!name_allowed(None, false));
    assert!(ident_allowed(None, true));
    assert!(!ident_allowed(None, false));
    assert!(!ident_allowed(Some(Scope::TestOnly), false));
    assert!(ident_allowed(Some(Scope::Whole), false));
}

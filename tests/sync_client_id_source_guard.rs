//! Source-level guard for the Sync client id.
//!
//! The Sync service writes through one `NodeService` handle built in one place,
//! `nodespace_sync::echo::replicated_apply_service`, which sets the client id AND
//! the replicated-apply write context. A call site that tagged a service with the
//! client id by hand would label its writes as Sync's (so the push side skips them)
//! without the context (so core would run the local rules on them), and the
//! omission would be silent.
//!
//! Core's events carry the client id but not the write context, so the rule cannot be
//! checked at runtime and is checked on the source. The check is a small Rust lexer
//! (comments dropped, strings and raw strings kept whole, `#[cfg(test)]` items found by
//! brace matching) over every source, fail-closed:
//!
//! - the Sync id (the constant under any path, or a string literal equal to it) may
//!   appear outside `src/echo.rs` only where it is READ: compared with `==`/`!=`, imported
//!   by a plain `use`, or handed to `is_own_event`, `set_excluded_event_origin` or
//!   `reserved_client_id`. Any other spelling (an alias, a variable, `.to_string()`, a
//!   store-level `source` argument) is a violation; a few test-only spellings are listed
//!   by name in `TEST_SPELLINGS`;
//! - the argument of `with_client` must be a string literal, so no variable can carry the id;
//! - the store-level writers that take a `source` directly are never called;
//! - `with_write_context` is not called in production code, wherever the file's inline
//!   test module sits.
//!
//! Limits: a client id that reaches a write from outside the source (an event's own
//! source forwarded, an environment variable) is not seen here.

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
    for dir in ["src", "nodespaced-sync", "app", "examples", "tests"] {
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

/// The text with every whitespace character removed, so a call split over lines
/// or spaced oddly still matches.
fn squeezed(text: &str) -> String {
    text.chars().filter(|c| !c.is_whitespace()).collect()
}

// ─── A small Rust lexer ──────────────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Ident,
    Str,
    Punct,
}

#[derive(Clone, Debug)]
struct Tok {
    kind: Kind,
    /// An identifier or punctuation character as written; a string's content, unescaped.
    text: String,
    start: usize,
    end: usize,
    line: usize,
}

impl Tok {
    fn is(&self, kind: Kind, text: &str) -> bool {
        self.kind == kind && self.text == text
    }
    fn punct(&self, c: char) -> bool {
        self.kind == Kind::Punct && self.text.len() == 1 && self.text.starts_with(c)
    }
    fn ident(&self, name: &str) -> bool {
        self.is(Kind::Ident, name)
    }
    fn written(&self) -> String {
        if self.kind == Kind::Str {
            format!("\"{}\"", self.text)
        } else {
            self.text.clone()
        }
    }
}

/// The value of a string literal's body: `\x2d`, `\u{2d}`, `\n`, `\\` and a backslash-newline
/// continuation (which also drops the next line's leading whitespace) are resolved, so an
/// escaped spelling of the Sync id reads as the id.
fn unescape(raw: &str) -> String {
    let c: Vec<char> = raw.chars().collect();
    let mut out = String::new();
    let mut i = 0;
    while i < c.len() {
        if c[i] != '\\' || i + 1 >= c.len() {
            out.push(c[i]);
            i += 1;
            continue;
        }
        i += 1;
        match c[i] {
            'n' => out.push('\n'),
            't' => out.push('\t'),
            'r' => out.push('\r'),
            '0' => out.push('\0'),
            'x' => {
                let hex: String = c[i + 1..].iter().take(2).collect();
                if let Some(ch) = u32::from_str_radix(&hex, 16).ok().and_then(char::from_u32) {
                    out.push(ch);
                }
                i += hex.chars().count();
            }
            'u' if c.get(i + 1) == Some(&'{') => {
                let close = c[i..]
                    .iter()
                    .position(|&x| x == '}')
                    .map_or(c.len(), |p| i + p);
                let hex: String = c[i + 2..close.min(c.len())]
                    .iter()
                    .filter(|x| **x != '_')
                    .collect();
                if let Some(ch) = u32::from_str_radix(&hex, 16).ok().and_then(char::from_u32) {
                    out.push(ch);
                }
                i = close;
            }
            '\n' | '\r' => {
                while i + 1 < c.len() && c[i + 1].is_whitespace() {
                    i += 1;
                }
            }
            other => out.push(other),
        }
        i += 1;
    }
    out
}

fn lex(src: &str) -> Vec<Tok> {
    let b: Vec<char> = src.chars().collect();
    let at = |i: usize| b.get(i).copied().unwrap_or('\0');
    let (mut i, mut line) = (0usize, 1usize);
    let mut out = Vec::new();
    let is_id = |c: char| c.is_alphanumeric() || c == '_';
    while i < b.len() {
        let c = b[i];
        if c == '\n' {
            line += 1;
            i += 1;
        } else if c.is_whitespace() {
            i += 1;
        } else if c == '/' && at(i + 1) == '/' {
            while i < b.len() && b[i] != '\n' {
                i += 1;
            }
        } else if c == '/' && at(i + 1) == '*' {
            let mut depth = 0;
            while i < b.len() {
                if b[i] == '/' && at(i + 1) == '*' {
                    depth += 1;
                    i += 2;
                } else if b[i] == '*' && at(i + 1) == '/' {
                    depth -= 1;
                    i += 2;
                    if depth == 0 {
                        break;
                    }
                } else {
                    if b[i] == '\n' {
                        line += 1;
                    }
                    i += 1;
                }
            }
        } else if c == '"' || (c == 'b' && at(i + 1) == '"') {
            let start = i;
            let first_line = line;
            i += if c == 'b' { 2 } else { 1 };
            let mut raw = String::new();
            while i < b.len() && b[i] != '"' {
                if b[i] == '\\' {
                    raw.push(b[i]);
                    i += 1;
                }
                if i < b.len() {
                    if b[i] == '\n' {
                        line += 1;
                    }
                    raw.push(b[i]);
                    i += 1;
                }
            }
            i += 1;
            let text = unescape(&raw);
            out.push(Tok {
                kind: Kind::Str,
                text,
                start,
                end: i,
                line: first_line,
            });
        } else if (c == 'r' || (c == 'b' && at(i + 1) == 'r')) && (i == 0 || !is_id(b[i - 1])) && {
            let mut j = i + if c == 'b' { 2 } else { 1 };
            while at(j) == '#' {
                j += 1;
            }
            at(j) == '"'
        } {
            let start = i;
            let first_line = line;
            i += if c == 'b' { 2 } else { 1 };
            let mut hashes = 0;
            while b[i] == '#' {
                hashes += 1;
                i += 1;
            }
            i += 1; // opening quote
            let mut text = String::new();
            while i < b.len() {
                if b[i] == '"' && (0..hashes).all(|k| at(i + 1 + k) == '#') {
                    i += 1 + hashes;
                    break;
                }
                if b[i] == '\n' {
                    line += 1;
                }
                text.push(b[i]);
                i += 1;
            }
            out.push(Tok {
                kind: Kind::Str,
                text,
                start,
                end: i,
                line: first_line,
            });
        } else if c == '\'' {
            // A char literal, or a lifetime (whose name then lexes as an identifier).
            if at(i + 1) == '\\' {
                i += 3;
                while i < b.len() && b[i] != '\'' {
                    i += 1;
                }
                i += 1;
            } else if at(i + 2) == '\'' {
                i += 3;
            } else {
                i += 1;
            }
        } else if is_id(c) {
            let start = i;
            while i < b.len() && is_id(b[i]) {
                i += 1;
            }
            out.push(Tok {
                kind: Kind::Ident,
                text: b[start..i].iter().collect(),
                start,
                end: i,
                line,
            });
        } else {
            out.push(Tok {
                kind: Kind::Punct,
                text: c.to_string(),
                start: i,
                end: i + 1,
                line,
            });
            i += 1;
        }
    }
    out
}

/// The index just past the `]` closing the attribute whose `#` is at `i`, if there is one.
fn attribute_end(t: &[Tok], i: usize) -> Option<usize> {
    if !t.get(i)?.punct('#') {
        return None;
    }
    let mut j = i + 1;
    if t.get(j)?.punct('!') {
        j += 1;
    }
    if !t.get(j)?.punct('[') {
        return None;
    }
    let mut depth = 0;
    while j < t.len() {
        if t[j].punct('[') {
            depth += 1;
        } else if t[j].punct(']') {
            depth -= 1;
            if depth == 0 {
                return Some(j + 1);
            }
        }
        j += 1;
    }
    None
}

/// Does the attribute in `t[from..to]` gate its item to tests: `#[test]`, or a `cfg`
/// naming `test` with neither `not` nor `any` (an `any(test, feature = ..)` item is
/// compiled into other builds)?
fn is_test_attribute(t: &[Tok], from: usize, to: usize) -> bool {
    let body = &t[from..to];
    let names = |n: &str| body.iter().any(|x| x.ident(n));
    let bare_test = body.len() == 4 && body[2].ident("test"); // # [ test ]
    bare_test || (names("cfg") && names("test") && !names("not") && !names("any"))
}

/// What may follow the attributes of an item we can cut by brace matching. Anything else
/// (a struct field, an enum variant, a statement, a match arm) is left as production,
/// which can only make the guard stricter.
const ITEM_KEYWORDS: &[&str] = &[
    "mod",
    "fn",
    "impl",
    "use",
    "const",
    "static",
    "struct",
    "enum",
    "trait",
    "type",
    "async",
    "unsafe",
    "pub",
    "extern",
    "macro_rules",
];

/// For every token: is it inside an item gated to tests? Items are cut by brace matching,
/// so production code that follows an inline test module is still production, and a test
/// item in the middle of a file is found wherever it sits.
fn test_flags(t: &[Tok]) -> Vec<bool> {
    let mut flags = vec![false; t.len()];
    let mut i = 0;
    // Inner attributes count only in the file's leading run of attributes.
    let mut leading = true;
    while i < t.len() {
        let Some(mut end) = attribute_end(t, i) else {
            leading = false;
            i += 1;
            continue;
        };
        if t[i + 1].punct('!') {
            if leading && is_test_attribute(t, i, end) {
                return vec![true; t.len()];
            }
            i = end;
            continue;
        }
        leading = false;
        let mut gated = is_test_attribute(t, i, end);
        while let Some(next) = attribute_end(t, end) {
            gated |= is_test_attribute(t, end, next);
            end = next;
        }
        let is_item = t
            .get(end)
            .is_some_and(|x| x.kind == Kind::Ident && ITEM_KEYWORDS.contains(&x.text.as_str()));
        if !gated || !is_item {
            i = end;
            continue;
        }
        // Skip the item: to a `;` outside brackets, or past its braced body.
        let mut j = end;
        let mut nest = 0i32;
        while j < t.len() {
            if t[j].punct('(') || t[j].punct('[') {
                nest += 1;
            } else if t[j].punct(')') || t[j].punct(']') {
                nest -= 1;
            } else if nest == 0 && t[j].punct(';') {
                j += 1;
                break;
            } else if nest == 0 && t[j].punct('{') {
                let mut depth = 0;
                while j < t.len() {
                    if t[j].punct('{') {
                        depth += 1;
                    } else if t[j].punct('}') {
                        depth -= 1;
                        if depth == 0 {
                            break;
                        }
                    }
                    j += 1;
                }
                j += 1;
                break;
            }
            j += 1;
        }
        let stop = j.min(t.len());
        for f in &mut flags[i..stop] {
            *f = true;
        }
        i = stop;
    }
    flags
}

// ─── The rules ───────────────────────────────────────────────────────────────────────

const SYNC_ID_CONST: &str = "SYNC_SERVICE_CLIENT_ID";
const SYNC_ID_LITERAL: &str = "sync-service";

/// Where the Sync id may be spelled outside `src/echo.rs` in TEST code only: each entry
/// is a file and the exact tokens that precede the spelling. Production code has no
/// such list.
const TEST_SPELLINGS: &[(&str, &str)] = &[
    // Events built by hand to feed the push path's own-event gate.
    (
        "src/push/supabase.rs",
        "source_client_id:Some(crate::echo::",
    ),
    (
        "src/push/supabase.rs",
        "source_client_id=Some(crate::echo::",
    ),
    // The writer's events carry the label.
    ("tests/replicated_apply_rules.rs", ".as_deref(),Some("),
    // A pulled create is told from a local one by its origin.
    (
        "nodespaced-sync/src/cloud_sync/orchestrator.rs",
        "created(),Some(nodespace_sync::echo::",
    ),
    // A pulled delete is told from a local one by its origin.
    (
        "nodespaced-sync/src/cloud_sync/orchestrator.rs",
        "deleted(),Some(nodespace_sync::echo::",
    ),
    // The reserved id is refused when a gRPC client presents it.
    (
        "nodespaced-sync/src/sync_settings.rs",
        "create_as(nodespace_sync::echo::",
    ),
    (
        "nodespaced-sync/src/sync_settings.rs",
        "reserved_client_ids(),[nodespace_sync::echo::",
    ),
];

/// The store-level writers that take a `source` argument and notify with the default
/// write context. Sync never calls them.
const STORE_LEVEL_WRITERS: &[&str] = &[
    "create_child_node_atomic",
    "switch_node_type_atomic",
    "update_node_with_version_check",
    "delete_subtree_atomic",
    "bulk_delete",
];

/// Macros that build a string from pieces, which would let the id be assembled without
/// spelling it. Nothing in the workspace needs them.
const STRING_BUILDING_MACROS: &[&str] = &["concat", "stringify"];

/// The directories whose sources run in production (the rest are tests and examples).
fn is_production_path(rel: &str) -> bool {
    rel.starts_with("src/") || rel.starts_with("nodespaced-sync/src/") || rel.starts_with("app/")
}

fn is_exempt(rel: &str) -> bool {
    rel == "src/echo.rs" || rel == "tests/sync_client_id_source_guard.rs"
}

/// `==` or `!=` made of the two tokens at `a`, `b`, written together.
fn is_equality(t: &[Tok], a: usize, b: usize) -> bool {
    match (t.get(a), t.get(b)) {
        (Some(x), Some(y)) => (x.punct('=') || x.punct('!')) && y.punct('=') && x.end == y.start,
        _ => false,
    }
}

/// The index of the first token of the path (`a::b::C`) that ends at `i`.
fn path_start(t: &[Tok], mut i: usize) -> usize {
    while i >= 3 && t[i - 1].punct(':') && t[i - 2].punct(':') && t[i - 3].kind == Kind::Ident {
        i -= 3;
    }
    i
}

/// Is the spelling at `i` a plain READ of the id: compared, imported, or handed to a
/// function that only recognises it?
fn is_read_of_the_id(t: &[Tok], i: usize, uses: &[(usize, usize)]) -> bool {
    let ps = path_start(t, i);
    let before = |k: usize| ps.checked_sub(k).and_then(|x| t.get(x));
    let call_arg = before(1).is_some_and(|x| x.punct('('))
        && before(2).is_some_and(|f| {
            f.ident("set_excluded_event_origin")
                || f.ident("reserved_client_id")
                || f.ident("is_own_event")
        });
    let is_own_event_some = before(1).is_some_and(|x| x.punct('('))
        && before(2).is_some_and(|x| x.ident("Some"))
        && before(3).is_some_and(|x| x.punct('('))
        && before(4).is_some_and(|x| x.ident("is_own_event"));
    let compared = (ps >= 2 && is_equality(t, ps - 2, ps - 1)) || is_equality(t, i + 1, i + 2);
    let imported = t[i].kind == Kind::Ident
        && uses.iter().any(|&(a, b)| a <= i && i < b)
        && !t.get(i + 1).is_some_and(|x| x.ident("as"));
    call_arg || is_own_event_some || compared || imported
}

/// The token ranges of `use` statements.
fn use_statements(t: &[Tok]) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    for (i, x) in t.iter().enumerate() {
        let starts_item = i == 0
            || t[i - 1].punct(';')
            || t[i - 1].punct('}')
            || t[i - 1].punct('{')
            || t[i - 1].punct(']')
            || t[i - 1].ident("pub")
            || t[i - 1].punct(')');
        if x.ident("use") && starts_item {
            let end = (i..t.len()).find(|&k| t[k].punct(';')).unwrap_or(t.len());
            out.push((i, end));
        }
    }
    out
}

fn preceding(t: &[Tok], i: usize, n: usize) -> String {
    t[i.saturating_sub(n)..i].iter().map(Tok::written).collect()
}

/// Every violation of the guard in one source file, as `path:line: what`.
fn check_file(rel: &str, text: &str) -> Vec<String> {
    if is_exempt(rel) {
        return Vec::new();
    }
    let t = lex(text);
    let in_test = test_flags(&t);
    let test_file = rel.starts_with("tests/");
    let uses = use_statements(&t);
    let mut found = Vec::new();
    let mut flag = |i: usize, what: &str| found.push(format!("{rel}:{}: {what}", t[i].line));
    for (i, x) in t.iter().enumerate() {
        let spells_id =
            x.ident(SYNC_ID_CONST) || (x.kind == Kind::Str && x.text == SYNC_ID_LITERAL);
        if spells_id && !is_read_of_the_id(&t, i, &uses) {
            let listed = (in_test[i] || test_file)
                && TEST_SPELLINGS
                    .iter()
                    .any(|(f, prefix)| *f == rel && preceding(&t, i, 12).ends_with(prefix));
            if !listed {
                flag(
                    i,
                    "the Sync client id is spelled where it could label a write (an alias, a \
                     variable, .to_string(), a store-level source); build the handle with \
                     echo::replicated_apply_service",
                );
            }
        }
        if x.ident("with_client")
            && !(t.get(i + 1).is_some_and(|y| y.punct('('))
                && t.get(i + 2).is_some_and(|y| y.kind == Kind::Str)
                && t.get(i + 3).is_some_and(|y| y.punct(')')))
        {
            flag(
                i,
                "with_client takes a string literal only, so no variable can carry the Sync id",
            );
        }
        if x.kind == Kind::Ident && STORE_LEVEL_WRITERS.contains(&x.text.as_str()) {
            flag(
                i,
                "store-level writers take a source directly and are never called from Sync",
            );
        }
        if x.kind == Kind::Ident
            && STRING_BUILDING_MACROS.contains(&x.text.as_str())
            && t.get(i + 1).is_some_and(|y| y.punct('!'))
        {
            flag(
                i,
                "concat!/stringify! could assemble the Sync id without spelling it",
            );
        }
        if x.ident("with_write_context") && is_production_path(rel) && !in_test[i] {
            flag(
                i,
                "only src/echo.rs may grant a write context in production code",
            );
        }
    }
    found
}

fn check_all(sources: &[(String, String)]) -> Vec<String> {
    sources
        .iter()
        .flat_map(|(rel, text)| check_file(rel, text))
        .collect()
}

/// The production tokens of a source, for the checks that look for something that must be there.
fn production_squeezed(text: &str) -> String {
    let t = lex(text);
    let flags = test_flags(&t);
    t.iter()
        .zip(flags)
        .filter(|(_, in_test)| !in_test)
        .map(|(x, _)| x.written())
        .collect()
}

// ─── Tests ───────────────────────────────────────────────────────────────────────────

#[test]
fn no_source_spells_the_sync_client_id_where_it_could_label_a_write() {
    let offenders = check_all(&all_sources());
    assert!(offenders.is_empty(), "{}", offenders.join("\n"));
}

/// The guard must see what it claims to: the one place that does the tagging.
#[test]
fn the_guard_recognises_the_constructor_itself() {
    let echo = fs::read_to_string(root().join("src/echo.rs")).unwrap();
    // Not exempt, the constructor's own spelling is a violation.
    assert!(!check_file("src/elsewhere.rs", &echo).is_empty());
    assert!(check_file("src/echo.rs", &echo).is_empty());
}

/// Each way of spelling the id into a write is found; the reads are not.
#[test]
fn every_bypass_is_caught_and_the_reads_are_not() {
    let bad = |src: &str| assert!(!check_file("src/x.rs", src).is_empty(), "not caught: {src}");
    let ok = |src: &str| {
        let found = check_file("src/x.rs", src);
        assert!(found.is_empty(), "wrongly caught: {src}: {found:?}");
    };
    // The five spellings the old guard knew, and the ones it missed.
    bad(r#"fn f(ns: &N) { ns.with_client("sync-service"); }"#);
    bad("fn f(ns: &N) { ns.with_client(SYNC_SERVICE_CLIENT_ID); }");
    bad("fn f(ns: &N) { ns.with_client(crate::echo::SYNC_SERVICE_CLIENT_ID); }");
    bad("fn f(ns: &N) { ns.with_client(SYNC_SERVICE_CLIENT_ID.to_string()); }");
    bad("fn f(ns: &N) { ns.with_client(&SYNC_SERVICE_CLIENT_ID.to_owned()); }");
    bad("use nodespace_sync::echo::SYNC_SERVICE_CLIENT_ID as ID;\nfn f(ns: &N) { ns.with_client(ID); }");
    bad("fn f(ns: &N) { let id = SYNC_SERVICE_CLIENT_ID; ns.with_client(id); }");
    bad("const MINE: &str = echo::SYNC_SERVICE_CLIENT_ID;");
    bad(r##"const MINE: &str = r#"sync-service"#;"##);
    bad(r#"fn f(s: &S) { s.create_node(n, Some(SYNC_SERVICE_CLIENT_ID), c); }"#);
    bad(r#"fn f(s: &S) { s.create_node(n, Some("sync-service"), c); }"#);
    bad("fn f(s: &S, id: &str) { s.create_child_node_atomic(a, b, id); }");
    bad("fn f(s: &S, id: &str) { s.switch_node_type_atomic(a, b, Some(id)); }");
    bad("fn f(ns: &N, id: &str) { ns.with_client(id); }");
    // A grant of a write context after an inline test module is still production.
    bad("#[cfg(test)]\nmod tests { fn t() {} }\nfn f(ns: &N) { ns.with_write_context(C); }");
    bad("#[cfg(test)]\nmod a { fn t() { let _ = \"}\"; } }\nfn f(ns: &N) { ns.with_write_context(C); }");
    // A test module does not hide a spelling either.
    bad("#[cfg(test)]\nmod tests { fn t(ns: &N) { ns.with_client(SYNC_SERVICE_CLIENT_ID); } }");

    // Reads: comparison, import, the recognisers, comments, other client ids.
    ok("use nodespace_sync::echo::SYNC_SERVICE_CLIENT_ID;\nfn f(s: &str) -> bool { s == SYNC_SERVICE_CLIENT_ID }");
    ok("use crate::echo::{EchoGuard, SYNC_SERVICE_CLIENT_ID};");
    ok("fn f(s: Option<&str>) -> bool { s != echo::SYNC_SERVICE_CLIENT_ID }");
    ok("fn f(o: &mut O) { o.set_excluded_event_origin(nodespace_sync::echo::SYNC_SERVICE_CLIENT_ID); }");
    ok("fn f() { x.reserved_client_id(nodespace_sync::echo::SYNC_SERVICE_CLIENT_ID); }");
    ok("fn f() -> bool { EchoGuard::is_own_event(Some(crate::echo::SYNC_SERVICE_CLIENT_ID)) }");
    ok("// ns.with_client(SYNC_SERVICE_CLIENT_ID) and \"sync-service\" in a comment\n/* /* nested */ \"sync-service\" */\nfn f() {}");
    ok(r#"fn f(ns: &N) { ns.with_client("user"); ns.with_client("typed-context-only"); }"#);
    // A grant inside a test module, and braces in strings, raw strings and chars, are lexed correctly.
    ok("#[cfg(test)]\nmod tests { fn t(ns: &N) { let _ = \"}{\"; let _ = r#\"}\"#; let _ = '}'; ns.with_write_context(C); } }\nfn f<'a>(x: &'a str) -> &'a str { x }");
    ok("#[cfg(test)]\nuse crate::x;\n#[cfg(test)]\nfn t(a: [u8; 3]) { ns.with_write_context(C); }\nfn p() {}");
    // Escaped spellings of the id read as the id.
    bad(r#"fn f(ns: &N) { ns.with_client("sync\x2dservice"); }"#);
    bad(r#"fn f(ns: &N) { ns.with_client("sync\u{2d}service"); }"#);
    bad("fn f(ns: &N) { let s = \"sync-\\\n        service\"; }");
    bad(r#"fn f(s: &S) { s.delete_node(id, Some("sync\x2dservice".into())); }"#);
    // A string built from pieces, or a store writer under another name.
    bad(r#"fn f(s: &S) { s.create_node(n, Some(concat!("sync-", "service")), c); }"#);
    bad(r#"fn f(s: &S) { let _ = stringify!(x); }"#);
    bad("fn f(s: &S) { s.bulk_delete(ids, src); }");
    bad("fn f(s: &S) { s.update_node_with_version_check(a, b, src); }");
    // A cfg(test) field is not an item: the closing brace of the struct is not swallowed.
    bad("struct S { #[cfg(test)] a: u8 }\nfn f(ns: &N) { ns.with_write_context(C); }");
    // An inner cfg(test) attribute inside a module does not turn the file into test code,
    // and a cfg(any(test, ..)) item is compiled into other builds.
    bad("mod m { #![cfg(test)] }\nfn f(ns: &N) { ns.with_write_context(C); }");
    bad("#[cfg(any(test, feature = \"x\"))]\nfn f(ns: &N) { ns.with_write_context(C); }");
    // The file's own leading inner attribute still gates the whole file.
    ok("#![cfg(test)]\nfn f(ns: &N) { ns.with_write_context(C); }");
    // A `cfg(not(test))` item is production.
    bad("#[cfg(not(test))]\nfn f(ns: &N) { ns.with_write_context(C); }");
}

/// Test code may spell the id only where `TEST_SPELLINGS` names it, never in production.
#[test]
fn test_only_spellings_are_listed_by_file_and_never_allowed_in_production() {
    let listed = "#[cfg(test)]\nmod t { fn f() { let e = Ev { source_client_id: Some(crate::echo::SYNC_SERVICE_CLIENT_ID.to_string()) }; } }";
    assert!(check_file("src/push/supabase.rs", listed).is_empty());
    // The same text in another file, or outside a test item, is a violation.
    assert!(!check_file("src/other.rs", listed).is_empty());
    let production = "fn f() { let e = Ev { source_client_id: Some(crate::echo::SYNC_SERVICE_CLIENT_ID.to_string()) }; }";
    assert!(!check_file("src/push/supabase.rs", production).is_empty());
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
/// A mention in a test module does not count.
#[test]
fn the_apply_paths_use_the_constructor() {
    for rel in [
        "nodespaced-sync/src/cloud_sync/orchestrator.rs",
        "nodespaced-sync/src/cloud_sync/status.rs",
    ] {
        let text = fs::read_to_string(root().join(rel)).unwrap();
        assert!(
            production_squeezed(&text).contains("replicated_apply_service("),
            "{rel} must build the Sync handle with replicated_apply_service in production code"
        );
    }
    let only_in_a_test =
        "fn f() {}\n#[cfg(test)]\nmod tests { fn t() { replicated_apply_service(ns); } }";
    assert!(!production_squeezed(only_in_a_test).contains("replicated_apply_service("));
}

/// The doc comment in `src/echo.rs` names the test that really enforces the rule.
#[test]
fn the_echo_doc_names_a_test_that_exists() {
    let echo = fs::read_to_string(root().join("src/echo.rs")).unwrap();
    let me = fs::read_to_string(root().join("tests/sync_client_id_source_guard.rs")).unwrap();
    let named = "no_source_spells_the_sync_client_id_where_it_could_label_a_write";
    assert!(echo.contains(named), "src/echo.rs must name {named}");
    assert!(me.contains(&format!("fn {named}()")));
    assert!(!echo.contains("only_this_module_builds_the_sync_service_handle"));
}

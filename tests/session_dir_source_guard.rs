//! Source-level guard: release builds never read `NODESPACED_SYNC_SESSION_DIR`.
//!
//! The variable switches a daemon from the OS keychain to plaintext `0600` session
//! files. That is a dev convenience only, so it must be compiled out of release
//! builds. A test cannot observe a release binary's environment reads, so the rule
//! is checked on the source: every code occurrence of the variable's name (comments
//! dropped, string literals kept whole) must sit inside an item, or a statement,
//! under `#[cfg(debug_assertions)]` (or inside `#[cfg(test)]` code). The file store
//! types themselves must carry the same cfg.
//!
//! Limits: a name assembled at run time (`concat!`, a format string) is not seen
//! here; the variable is spelled once, as a literal, in `cloud_sync/mod.rs`.

use std::fs;
use std::path::{Path, PathBuf};

const VAR: &str = "NODESPACED_SYNC_SESSION_DIR";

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

/// Drop comments; keep string, raw string and char literals whole.
fn strip_comments(src: &str) -> String {
    let c: Vec<char> = src.chars().collect();
    let mut out = String::with_capacity(src.len());
    let mut i = 0;
    while i < c.len() {
        match c[i] {
            '/' if c.get(i + 1) == Some(&'/') => {
                while i < c.len() && c[i] != '\n' {
                    i += 1;
                }
            }
            '/' if c.get(i + 1) == Some(&'*') => {
                let mut depth = 1;
                i += 2;
                while i < c.len() && depth > 0 {
                    if c[i] == '/' && c.get(i + 1) == Some(&'*') {
                        depth += 1;
                        i += 2;
                    } else if c[i] == '*' && c.get(i + 1) == Some(&'/') {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                out.push(' ');
            }
            'r' if matches!(c.get(i + 1), Some('"') | Some('#'))
                && raw_string_end(&c, i).is_some() =>
            {
                let end = raw_string_end(&c, i).unwrap_or(i + 1);
                out.extend(&c[i..end]);
                i = end;
            }
            '"' => {
                out.push('"');
                i += 1;
                while i < c.len() {
                    out.push(c[i]);
                    if c[i] == '\\' && i + 1 < c.len() {
                        out.push(c[i + 1]);
                        i += 2;
                        continue;
                    }
                    i += 1;
                    if c[i - 1] == '"' {
                        break;
                    }
                }
            }
            '\'' => {
                // A char literal ('x', '\n', '"') or a lifetime ('a).
                let end = if c.get(i + 1) == Some(&'\\') {
                    c[i + 2..]
                        .iter()
                        .position(|&x| x == '\'')
                        .map(|p| i + 3 + p)
                } else if c.get(i + 2) == Some(&'\'') {
                    Some(i + 3)
                } else {
                    None
                };
                match end {
                    Some(e) => {
                        out.extend(&c[i..e]);
                        i = e;
                    }
                    None => {
                        out.push('\'');
                        i += 1;
                    }
                }
            }
            ch => {
                out.push(ch);
                i += 1;
            }
        }
    }
    out
}

/// End (exclusive) of a raw string starting at `i` (`r"…"`, `r#"…"#`), if one starts there.
fn raw_string_end(c: &[char], i: usize) -> Option<usize> {
    let mut j = i + 1;
    let mut hashes = 0;
    while c.get(j) == Some(&'#') {
        hashes += 1;
        j += 1;
    }
    if c.get(j) != Some(&'"') {
        return None;
    }
    j += 1;
    while j < c.len() {
        if c[j] == '"' && (0..hashes).all(|k| c.get(j + 1 + k) == Some(&'#')) {
            return Some(j + 1 + hashes);
        }
        j += 1;
    }
    None
}

/// Is a header (attributes + item/statement head) gated to debug builds or tests?
fn gated(header: &str) -> bool {
    let h: String = header.chars().filter(|c| !c.is_whitespace()).collect();
    (h.contains("cfg(debug_assertions)") || h.contains("cfg(test)"))
        && !h.contains("not(debug_assertions)")
}

/// Headers that enclose byte offset `at`: the statement it sits in, and the head
/// (text since the previous `;`, `{` or `}`) of every block that contains it.
fn enclosing_headers(code: &str, at: usize) -> Vec<String> {
    let b = code.as_bytes();
    let boundary = |from: usize| -> usize {
        // Start of the header that ends at `from`.
        let mut k = from;
        while k > 0 && !matches!(b[k - 1], b';' | b'{' | b'}') {
            k -= 1;
        }
        k
    };
    let mut out = vec![code[boundary(at)..at].to_string()];
    let mut depth = 0usize;
    let mut k = at;
    while k > 0 {
        k -= 1;
        match b[k] {
            b'}' => depth += 1,
            b'{' if depth > 0 => depth -= 1,
            b'{' => {
                let start = boundary(k);
                out.push(code[start..k].to_string());
            }
            _ => {}
        }
    }
    out
}

/// Byte offsets of every code occurrence of the variable that is not debug-gated.
fn ungated_reads(src: &str) -> Vec<usize> {
    let code = strip_comments(src);
    code.match_indices(VAR)
        .map(|(at, _)| at)
        .filter(|&at| !enclosing_headers(&code, at).iter().any(|h| gated(h)))
        .collect()
}

#[test]
fn the_session_dir_variable_is_read_only_under_cfg_debug_assertions() {
    let mut files = Vec::new();
    for dir in ["src", "nodespaced-sync", "app"] {
        rust_files(&root().join(dir), &mut files);
    }
    let mut seen = 0;
    let mut violations = Vec::new();
    for path in files {
        let rel = path
            .strip_prefix(root())
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");
        let text = fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("the guard cannot read {rel}: {e}"));
        seen += strip_comments(&text).matches(VAR).count();
        for at in ungated_reads(&text) {
            let line = strip_comments(&text)[..at].matches('\n').count() + 1;
            violations.push(format!("{rel}: line {line} (comment-stripped)"));
        }
    }
    assert!(
        seen > 0,
        "the guard found no occurrence of {VAR} at all, so it is checking nothing"
    );
    assert!(
        violations.is_empty(),
        "{VAR} must only be read in items under #[cfg(debug_assertions)] \
         (release builds keep the keychain and never read it): {violations:?}"
    );
}

#[test]
fn the_file_store_types_are_compiled_out_of_release_builds() {
    let text = fs::read_to_string(root().join("nodespaced-sync/src/auth/keychain.rs"))
        .expect("keychain.rs is readable");
    let code = strip_comments(&text);
    for item in [
        "pub struct FileStoreFactory",
        "pub struct RefusedFileStoreFactory",
    ] {
        let at = code
            .find(item)
            .unwrap_or_else(|| panic!("{item} is missing; update this guard with the rename"));
        assert!(
            gated(
                &code[..at]
                    .rsplit(['}', ';'])
                    .next()
                    .unwrap_or("")
                    .to_string()
            ),
            "{item} must carry #[cfg(debug_assertions)]"
        );
    }
}

// The scanner is itself checked against small sources, so a guard that has gone
// blind (matches nothing, or accepts everything) is caught.
#[test]
fn scanner_flags_ungated_reads_and_accepts_gated_ones() {
    let name = VAR;
    let bad_fn = format!("fn f() {{ let _ = std::env::var_os(\"{name}\"); }}");
    assert_eq!(ungated_reads(&bad_fn).len(), 1, "plain fn");
    let bad_const = format!("const V: &str = \"{name}\";");
    assert_eq!(ungated_reads(&bad_const).len(), 1, "plain const");
    let bad_not = format!("#[cfg(not(debug_assertions))]\nfn f() {{ var(\"{name}\"); }}");
    assert_eq!(ungated_reads(&bad_not).len(), 1, "not(debug_assertions)");
    let bad_neighbour =
        format!("#[cfg(debug_assertions)]\nfn a() {{}}\nfn b() {{ var(\"{name}\"); }}");
    assert_eq!(
        ungated_reads(&bad_neighbour).len(),
        1,
        "gate on another item"
    );
    let bad_after_str = format!("fn f() {{ let u = \"http://x\"; var(\"{name}\"); }}");
    assert_eq!(ungated_reads(&bad_after_str).len(), 1, "// inside a string");

    let ok_fn = format!("#[cfg(debug_assertions)]\nfn f() {{ var(\"{name}\"); }}");
    assert!(ungated_reads(&ok_fn).is_empty(), "gated fn");
    let ok_block = format!("fn f() {{\n#[cfg(debug_assertions)]\n{{ var(\"{name}\"); }}\n}}");
    assert!(ungated_reads(&ok_block).is_empty(), "gated block");
    let ok_comment = format!("// {name}\n/// {name}\nfn f() {{}} /* {name} */");
    assert!(
        ungated_reads(&ok_comment).is_empty(),
        "comments are ignored"
    );
}

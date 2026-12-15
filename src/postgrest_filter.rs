//! Shared PostgREST filter-value helpers (used by push and pull).

/// The fewest rows the workspace's PostgREST answers one request with (its `max-rows`). Sync
/// assumes `max-rows` is at least this: a read asks for at most this many rows per page and
/// takes a page with fewer as the end of the answer. Hosted Supabase answers up to 1000 and
/// this is never lowered; lowering it below this floor would make the presence reads take a
/// clamped page as complete.
pub const MAX_ROWS_FLOOR: usize = 500;

/// Build a PostgREST `in.(...)` filter value from raw ids.
///
/// Per PostgREST's list rules, each value is double-quoted with `"` and `\`
/// backslash-escaped, so an id containing `,`, `(`, `)`, `"` or `\` stays one
/// list element instead of splitting into phantom elements.
pub(crate) fn in_filter(ids: &[String]) -> String {
    let quoted: Vec<String> = ids.iter().map(|id| quoted(id)).collect();
    format!("in.({})", quoted.join(","))
}

/// One value double-quoted for a PostgREST list or logic tree, with `\` and `"`
/// backslash-escaped, so `,`, `.`, `:` and parentheses inside it stay part of the value.
fn quoted(value: &str) -> String {
    format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
}

/// One relationship asked for by its two ends, as a term of a PostgREST logic tree:
/// `and(in_node.eq."A",out_node.eq."B")` (the kind is filtered once for the whole read).
pub(crate) fn edge_term(in_node: &str, out_node: &str) -> String {
    format!(
        "and(in_node.eq.{},out_node.eq.{})",
        quoted(in_node),
        quoted(out_node)
    )
}

/// The value of an `or` parameter that matches exactly the given terms (built with
/// [`edge_term`]): `(term,term,...)`.
pub(crate) fn or_filter(terms: &[String]) -> String {
    format!("({})", terms.join(","))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn in_filter_quotes_plain_ids() {
        assert_eq!(
            in_filter(&ids(&["abc", "2026-06-08"])),
            r#"in.("abc","2026-06-08")"#
        );
    }

    #[test]
    fn in_filter_keeps_comma_id_as_one_element() {
        assert_eq!(in_filter(&ids(&["a,b", "c"])), r#"in.("a,b","c")"#);
    }

    #[test]
    fn in_filter_escapes_double_quotes() {
        assert_eq!(in_filter(&ids(&[r#"a"b"#])), r#"in.("a\"b")"#);
    }

    #[test]
    fn in_filter_keeps_parentheses_inside_quotes() {
        assert_eq!(in_filter(&ids(&["a(b)c"])), r#"in.("a(b)c")"#);
    }

    #[test]
    fn edge_term_names_both_ends_quoted() {
        assert_eq!(
            edge_term("a", "b"),
            r#"and(in_node.eq."a",out_node.eq."b")"#
        );
    }

    #[test]
    fn edge_term_keeps_reserved_characters_inside_one_value() {
        assert_eq!(
            edge_term("a,b.c:d", r#"e)f"g\"#),
            r#"and(in_node.eq."a,b.c:d",out_node.eq."e)f\"g\\")"#
        );
    }

    #[test]
    fn or_filter_wraps_the_terms_in_one_list() {
        let terms = vec![edge_term("a", "b"), edge_term("c", "d")];
        assert_eq!(
            or_filter(&terms),
            r#"(and(in_node.eq."a",out_node.eq."b"),and(in_node.eq."c",out_node.eq."d"))"#
        );
    }

    #[test]
    fn in_filter_escapes_backslashes() {
        assert_eq!(in_filter(&ids(&[r"a\b"])), r#"in.("a\\b")"#);
        // Backslash before a quote: both escaped, in order.
        assert_eq!(in_filter(&ids(&[r#"a\"b"#])), r#"in.("a\\\"b")"#);
    }
}

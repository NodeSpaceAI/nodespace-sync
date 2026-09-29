//! Shared PostgREST filter-value helpers (used by push and pull).

/// Build a PostgREST `in.(...)` filter value from raw ids.
///
/// Per PostgREST's list rules, each value is double-quoted with `"` and `\`
/// backslash-escaped, so an id containing `,`, `(`, `)`, `"` or `\` stays one
/// list element instead of splitting into phantom elements.
pub(crate) fn in_filter(ids: &[String]) -> String {
    let quoted: Vec<String> = ids
        .iter()
        .map(|id| format!("\"{}\"", id.replace('\\', "\\\\").replace('"', "\\\"")))
        .collect();
    format!("in.({})", quoted.join(","))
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
    fn in_filter_escapes_backslashes() {
        assert_eq!(in_filter(&ids(&[r"a\b"])), r#"in.("a\\b")"#);
        // Backslash before a quote: both escaped, in order.
        assert_eq!(in_filter(&ids(&[r#"a\"b"#])), r#"in.("a\\\"b")"#);
    }
}

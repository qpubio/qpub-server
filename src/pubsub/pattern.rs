//! Wildcard matching (`*`, `>`) between subscription pattern and publish channel.

fn split(name: &str) -> Vec<&str> {
    name.split('.').collect()
}

/// True when `subject` (publish channel) is matched by `pattern` (subscription).
pub fn pattern_matches_subject(pattern: &str, subject: &str) -> bool {
    match_tokens(&split(pattern), &split(subject))
}

fn match_tokens(pat: &[&str], sub: &[&str]) -> bool {
    if pat.is_empty() {
        return sub.is_empty();
    }
    if pat[0] == ">" {
        return !sub.is_empty();
    }
    if pat[0] == "*" {
        if sub.is_empty() {
            return false;
        }
        return match_tokens(&pat[1..], &sub[1..]);
    }
    if sub.is_empty() {
        return false;
    }
    if pat[0] != sub[0] {
        return false;
    }
    match_tokens(&pat[1..], &sub[1..])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcards() {
        assert!(pattern_matches_subject("foo.bar", "foo.bar"));
        assert!(pattern_matches_subject("foo.*", "foo.bar"));
        assert!(!pattern_matches_subject("foo.*", "foo.bar.baz"));
        assert!(pattern_matches_subject("foo.>", "foo.bar.baz"));
        assert!(!pattern_matches_subject("foo.bar", "foo.bar.baz"));
    }
}

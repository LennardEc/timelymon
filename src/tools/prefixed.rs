//! The `<due>\t` prefix of the artifact's `.prefixed` streams (for example the
//! Nokia excerpt's `stream.prefixed`): every line is `<due>\t<line>`, where
//! `<due>` is the line's replay time. The rule is the OnlineExperimentDriver's
//! (`src/timestamp_extraction/extract_timestamp_prefixed.rs`): the prefix is
//! the head before the first tab when that head is non-empty ASCII digits; any
//! other line has no prefix and passes unchanged. The monitor is always given
//! the line without its prefix, byte for byte what the artifact gives it.

/// `(due, rest)` when the line carries a due prefix.
fn split_due(line: &str) -> Option<(&str, &str)> {
    match line.split_once('\t') {
        Some((head, rest)) if !head.is_empty() && head.bytes().all(|b| b.is_ascii_digit()) => {
            Some((head, rest))
        }
        _ => None,
    }
}

/// The driver's rule (extract_timestamp_prefixed.rs): drop `<digits>\t` when the
/// head before the first tab is non-empty ASCII digits; any other line is unchanged.
pub fn strip_due_prefix(line: &str) -> &str {
    split_due(line).map_or(line, |(_, rest)| rest)
}

/// The due time of a prefixed line; `None` without a prefix (or when the digits
/// do not fit a `u64`).
pub fn due_of(line: &str) -> Option<u64> {
    split_due(line).and_then(|(head, _)| head.parse().ok())
}

#[cfg(test)]
mod tests {
    use super::{due_of, strip_due_prefix};

    /// The driver's `prefix_is_parsed_and_stripped` table.
    #[test]
    fn prefix_is_parsed_and_stripped() {
        let line = "1789247517830\tedit, tp=0, ts=1789247517, user=\"a\"";
        assert_eq!(due_of(line), Some(1789247517830));
        assert_eq!(strip_due_prefix(line), "edit, tp=0, ts=1789247517, user=\"a\"");
        assert_eq!(strip_due_prefix("1500\t>ELAPSED 3 @ 3<"), ">ELAPSED 3 @ 3<");
    }

    /// The driver's `unprefixed_lines_pass_through` table.
    #[test]
    fn unprefixed_lines_pass_through() {
        for line in ["edit, tp=0, ts=5", "@5 p(1)", "12'edit, tp=0, ts=5", "x1\tnot a due", "\tempty head"] {
            assert_eq!(due_of(line), None, "{line}");
            assert_eq!(strip_due_prefix(line), line, "{line}");
        }
    }
}

//! The rule every provider's `References` writer applies to the entries of
//! `SendRequest::references` and `DraftPatch::references`.
//!
//! Each entry is one whole message id, optionally in angle brackets. Every
//! writer ends up with one whitespace-separated header value (the MIME
//! renderer and Graph join the entries with a space; a JMAP server renders
//! its `references` array the same way), and every reader splits that value
//! on whitespace. An entry holding whitespace would therefore come back as
//! two ids, and `["a b"]` would be indistinguishable from `["a", "b"]`: the
//! thread the user replied into silently changes. Such an entry is refused
//! before any write, as is an entry with no id in it at all (blank, or only
//! its brackets), which a writer would otherwise drop and so turn a
//! non-empty References edit into a clear. Outer whitespace is refused too
//! rather than trimmed: the entry is the id itself, and a caller holding raw
//! header text splits it into entries first.
//!
//! This is not a message-id grammar check: a bare id, or one with UTF-8
//! (RFC 6532), passes. In-Reply-To is not governed here; it is one string
//! that may legitimately hold several ids.

use crate::{AccountError, AccountOperation, Protocol};

/// Why `entry` cannot be written as one References entry, or `None` when it
/// can.
#[must_use]
pub fn reference_entry_fault(entry: &str) -> Option<&'static str> {
    if entry.chars().any(char::is_whitespace) {
        Some("a References entry contains whitespace")
    } else if entry.chars().any(char::is_control) {
        Some("a References entry contains a control character")
    } else if reference_id(entry).is_empty() {
        Some("a References entry holds no message id")
    } else if reference_id(entry)
        .chars()
        .any(|c| matches!(c, '<' | '>' | '(' | ')' | '"' | '\\'))
    {
        // An angle bracket, comment or quote inside the id would let a reader
        // split one entry into two ids, or hide its closing bracket, once the
        // writer wraps it in `<...>`. This is a round-trippable subset, not
        // RFC 5322 msg-id validation: a lone bracket on one side is refused
        // here too, since it is not one complete bracketed id.
        Some("a References entry is not one message id")
    } else {
        None
    }
}

/// The id inside an entry: one matched `<...>` pair removed, nothing else;
/// an entry without both brackets is returned as is. Writers that carry bare
/// ids (JMAP's `references` property) use this, and header writers wrap the
/// result in exactly one pair, so every writer emits what
/// [`reference_entry_fault`] judged.
#[must_use]
pub fn reference_id(entry: &str) -> &str {
    entry
        .strip_prefix('<')
        .and_then(|inner| inner.strip_suffix('>'))
        .unwrap_or(entry)
}

/// Refuse a References list holding an entry [`reference_entry_fault`]
/// rejects, before any provider I/O. An empty list passes: it is the clear.
///
/// # Errors
///
/// `Request(InvalidArgument)` with field `references`, stamped with the
/// calling protocol and operation.
pub fn validate_references(
    entries: &[String],
    protocol: Protocol,
    operation: AccountOperation,
) -> Result<(), AccountError> {
    let reject = |fault: &'static str| {
        crate::AccountErrorBuilder::new(crate::PrimaryCause::Request(
            crate::RequestCause::InvalidArgument {
                field: Some("references"),
                message: Some(crate::DiagnosticText::user_safe(fault)),
            },
        ))
        .operation(operation)
        .protocol(protocol)
        .try_build()
        .expect("valid References rejection")
    };
    entries
        .iter()
        .find_map(|entry| reference_entry_fault(entry))
        .map_or(Ok(()), |fault| Err(reject(fault)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_entry_is_one_whole_message_id() {
        for ok in ["<a@b>", "a@b", "<\u{e9}@b>", "<a@[1.2.3.4]>"] {
            assert_eq!(reference_entry_fault(ok), None, "{ok:?}");
        }
        for bad in [
            "<a b@c>",
            "<a@b> ",
            " <a@b>",
            "<a@b>\r\n<c@d>",
            "a\u{a0}b",
            "",
            "<>",
            "<a\u{1}@b>",
            "<a@b",
            "a@b>",
            "<<a@b>>",
            "a@b><c@d",
            "<a(x)@b>",
            "<\"a\"@b>",
        ] {
            assert!(reference_entry_fault(bad).is_some(), "{bad:?}");
        }
    }

    #[test]
    fn reference_id_strips_one_bracket_pair_only() {
        assert_eq!(reference_id("<a@b>"), "a@b");
        assert_eq!(reference_id("<<a@b>>"), "<a@b>");
        assert_eq!(reference_id("a@b"), "a@b");
        assert_eq!(reference_id("<a@b"), "<a@b");
    }

    #[test]
    fn validation_names_the_field_and_passes_the_clear() {
        assert!(validate_references(&[], Protocol::Graph, AccountOperation::DraftUpdate).is_ok());
        let err = validate_references(
            &["<a@b>".into(), "<c d@e>".into()],
            Protocol::Graph,
            AccountOperation::DraftUpdate,
        )
        .unwrap_err();
        assert_eq!(err.operation(), Some(AccountOperation::DraftUpdate));
    }
}

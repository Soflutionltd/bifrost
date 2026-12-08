//! Byte-preserving submission-envelope parsing and draft header finalization.

use crate::account::error::{pim_malformed, stamp_imap_protocol};
use bifrost_types::{AccountError, AccountOperation};

#[derive(Debug)]
pub(super) struct ParsedDraft {
    pub(super) envelope: bifrost_mime::SubmissionEnvelope,
    pub(super) body: Vec<u8>,
    /// The unambiguous `Message-ID` the submitted bytes carry, if any. Never
    /// minted here: an id the bytes do not carry correlates with nothing.
    pub(super) message_id: Option<String>,
}

/// Parse a saved draft's RFC 5322 headers into a submission envelope and
/// strip the `Bcc:` header from the transmitted body. To/Cc/Bcc become
/// the recipient set; shared header resolution chooses the reverse path. The
/// message's own unambiguous `Message-ID` is reported for correlation.
pub(super) fn parse_draft_for_submission(
    raw: &[u8],
    default_from: &bifrost_types::Address,
    op: AccountOperation,
) -> Result<ParsedDraft, AccountError> {
    // Copy the retained headers and body as bytes so SMTP and Sent keep
    // the same payload. The sender needs a receipt that can be correlated
    // with that message, so refuse an ID that needs display decoding.
    let split = bifrost_mime::split_header_block(raw);
    let header_block = split.header;

    let headers = bifrost_mime::HeaderMap::parse(header_block);
    // A reader may already use a lone bare ID for threading. Correlate to
    // that identity while preserving the original spelling in raw bytes.
    let message_id = headers
        .submission_message_id()
        .map_err(|detail| pim_malformed(op, detail))?
        .or_else(|| headers.bare_message_id());

    // Raw send is resend-aware: recognized `Resent-*` fields in caller-
    // prepared bytes are a request to submit a resend, routed from the
    // newest resent set alone, so it reaches the people it is resent to and
    // never the original recipients again. Draft send stays an original
    // submission: a stored draft's resent fields cannot be told from history
    // carried over by an edit-as-new, and the user pressing Send expects the
    // To/Cc/Bcc they edited, not an earlier resend's recipients. Both strip
    // `Resent-Bcc` from the wire copy.
    if op == AccountOperation::Send {
        let resend = headers
            .resent_submission_envelope()
            .map_err(|detail| pim_malformed(op, detail))?;
        if let Some((from, recipients)) = resend {
            // A read receipt goes to whoever asked for it with the null
            // reverse path (RFC 8098); a resend routes elsewhere from a
            // real author. Neither can be silently dropped for the other.
            if headers
                .read_receipt_recipients()
                .map_err(|detail| pim_malformed(op, detail))?
                .is_some()
            {
                return Err(pim_malformed(op, "a read receipt carries resent fields"));
            }
            return Ok(finish(
                message_id,
                header_block,
                split.body,
                Some(from),
                recipients,
            ));
        }
    }

    // A read receipt goes out with the null reverse path RFC 8098 asks for,
    // so it never bounces to someone who did not ask for mail, and RCPT TO
    // from its own recipient fields. This holds for a receipt saved as a
    // draft as much as for raw bytes. A relay that refuses `MAIL FROM:<>`
    // fails the send; it is never retried with the account's address.
    let (from, recipients) = match headers
        .read_receipt_recipients()
        .map_err(|detail| pim_malformed(op, detail))?
    {
        Some(recipients) => (None, recipients),
        None => {
            let (from, recipients) = headers
                .submission_envelope()
                .map_err(|detail| pim_malformed(op, detail))?;
            (
                Some(from.unwrap_or_else(|| default_from.clone())),
                recipients,
            )
        }
    };

    Ok(finish(
        message_id,
        header_block,
        split.body,
        from,
        recipients,
    ))
}

fn finish(
    message_id: Option<&str>,
    header_block: &[u8],
    body: &[u8],
    from: Option<bifrost_types::Address>,
    recipients: Vec<bifrost_types::Address>,
) -> ParsedDraft {
    ParsedDraft {
        envelope: bifrost_mime::SubmissionEnvelope { from, recipients },
        body: strip_bcc_header(header_block, body),
        message_id: message_id.map(str::to_owned),
    }
}

/// Reassemble the message bytes with every field that names a blind
/// recipient removed, so blind recipients are not disclosed in the
/// transmitted message: every `Bcc` and `Resent-Bcc` field (RFC 5322
/// sections 3.6.3 and 3.6.6), and every `DKIM-Signature` whose `z=` tag
/// (RFC 6376 section 3.5) copies a `Bcc` or `Resent-Bcc` field, or copies a
/// `DKIM-Signature` or `ARC-Message-Signature` (a copied signature can carry
/// its own `z=` copy of the blind addresses). Dropping a signature costs
/// only its verification.
///
/// Bcc is stripped even from a DKIM-signed message whose signature covers
/// it (`h=` lists `bcc`), which invalidates that signature. An enterprise
/// Outlook user expects blind recipients to stay blind, always; a failing
/// signature is evaluated as no signature (RFC 6376 section 6.1), and the
/// submission relay usually signs for the domain anyway. Every alternative
/// either discloses blind recipients (sending the field intact, or giving
/// the blind recipients an intact copy that names each other) or refuses
/// to send a message the user wrote over a signer defect they cannot see.
/// A signature that lists `bcc` in `h=` over a message that had no `Bcc`
/// when signed is restored, not broken, by the strip. Signatures are
/// otherwise kept byte for byte; one that covers a removed `DKIM-Signature`
/// field stops verifying, a cost accepted for the same reason.
///
/// An ARC set is different: a chain with a broken `ARC-Message-Signature`
/// evaluates as `cv=fail` (RFC 8617 section 5.2), worse than no chain, and
/// removing one set breaks every later seal. So the whole chain (every
/// `ARC-Seal`, `ARC-Message-Signature` and `ARC-Authentication-Results`) is
/// dropped when any `ARC-Message-Signature` copies one of the names above
/// in `z=`, or lists in `h=` a field name this strip removed an instance
/// of. Every decision is taken over the whole header block before the
/// single rewrite, so field order cannot change the result.
///
/// Byte-exact: header and body octets are copied verbatim (no UTF-8
/// round-trip), so an 8-bit / binary body survives unchanged. Only the
/// dropped fields and the synthesized header/body separator touch
/// line endings; the separator matches the header block's own ending
/// (CRLF unless the draft is bare-LF) so a uniform-LF draft is not
/// emitted with a mixed CRLF separator.
fn strip_bcc_header(header_block: &[u8], body: &[u8]) -> Vec<u8> {
    const ARC: [&[u8]; 3] = [
        b"arc-seal",
        b"arc-message-signature",
        b"arc-authentication-results",
    ];
    let dropped_field = |line: &[u8]| {
        header_name_is(line, b"bcc")
            || header_name_is(line, b"resent-bcc")
            || (header_name_is(line, b"dkim-signature") && signature_copies_blind(line))
    };
    let fields = header_fields(header_block);
    let mut removed: Vec<&[u8]> = Vec::new();
    for field in fields.iter().filter(|field| dropped_field(field)) {
        for name in [&b"bcc"[..], b"resent-bcc", b"dkim-signature"] {
            if header_name_is(field, name) && !removed.contains(&name) {
                removed.push(name);
            }
        }
    }
    let drop_arc = fields.iter().any(|field| {
        header_name_is(field, b"arc-message-signature")
            && (signature_copies_blind(field)
                || tag_values(field, b"h").iter().any(|signed| {
                    signed
                        .split(|&b| b == b':')
                        .any(|name| removed.iter().any(|gone| name.eq_ignore_ascii_case(gone)))
                }))
    });
    rewrite_fields(header_block, body, &[], |field| {
        let line = trim_leading_crlf(field);
        dropped_field(line) || (drop_arc && ARC.iter().any(|name| header_name_is(line, name)))
    })
}

/// The complete fields of a header block (first line plus continuation
/// lines, leading line breaks trimmed), grouped as [`rewrite_fields`]
/// groups them. Continuation lines opening the block belong to no field.
fn header_fields(header_block: &[u8]) -> Vec<&[u8]> {
    let mut fields = Vec::new();
    let mut start = 0;
    let mut offset = 0;
    for line in split_inclusive_lf(header_block) {
        if !matches!(line.first(), Some(b' ' | b'\t')) {
            fields.push(&header_block[start..offset]);
            start = offset;
        }
        offset += line.len();
    }
    fields.push(&header_block[start..offset]);
    fields
        .into_iter()
        .map(trim_leading_crlf)
        .filter(|field| !field.is_empty() && !matches!(field.first(), Some(b' ' | b'\t')))
        .collect()
}

/// Every value of `tag` in a complete (possibly folded) signature field,
/// folding whitespace removed. Every occurrence is returned, since a
/// duplicate tag still says what it says.
fn tag_values(field: &[u8], tag: &[u8]) -> Vec<Vec<u8>> {
    let Some(colon) = field.iter().position(|&b| b == b':') else {
        return Vec::new();
    };
    let value: Vec<u8> = field[colon + 1..]
        .iter()
        .copied()
        .filter(|b| !matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
        .collect();
    value
        .split(|&b| b == b';')
        .filter_map(|entry| {
            let eq = entry.iter().position(|&b| b == b'=')?;
            (entry[..eq] == *tag).then(|| entry[eq + 1..].to_vec())
        })
        .collect()
}

/// True when a `DKIM-Signature` or `ARC-Message-Signature` field carries a
/// `z=` copy of a header that names blind recipients (`Bcc`, `Resent-Bcc`),
/// or of a signature field that may itself hold such a copy. The value is
/// dkim-quoted-printable only after the copied name's colon, so the name is
/// compared literally once folding whitespace is removed.
fn signature_copies_blind(field: &[u8]) -> bool {
    const BLIND: [&[u8]; 4] = [
        b"bcc",
        b"resent-bcc",
        b"dkim-signature",
        b"arc-message-signature",
    ];
    tag_values(field, b"z").iter().any(|copies| {
        copies.split(|&b| b == b'|').any(|copied| {
            copied.iter().position(|&b| b == b':').is_some_and(|c| {
                BLIND
                    .iter()
                    .any(|name| copied[..c].eq_ignore_ascii_case(name))
            })
        })
    })
}

/// Reassemble a message with every field named in `drop` (case-insensitive,
/// continuation lines included) removed from the header block and the
/// complete field lines in `prepend` inserted, in order, as the first
/// headers. Same byte-exact and separator policy as [`strip_bcc_header`].
fn rewrite_header_block(
    header_block: &[u8],
    body: &[u8],
    drop: &[&[u8]],
    prepend: &[String],
) -> Vec<u8> {
    rewrite_fields(header_block, body, prepend, |field| {
        let line = trim_leading_crlf(field);
        drop.iter().any(|name| header_name_is(line, name))
    })
}

/// Reassemble a message, removing every complete field (its first line and
/// continuation lines, passed to `drop` as one slice) that `drop` selects,
/// with the lines in `prepend` inserted first.
fn rewrite_fields(
    header_block: &[u8],
    body: &[u8],
    prepend: &[String],
    drop: impl Fn(&[u8]) -> bool,
) -> Vec<u8> {
    let uses_crlf = header_block.windows(2).any(|w| w == b"\r\n") || !header_block.contains(&b'\n');
    let sep: &[u8] = if uses_crlf { b"\r\n" } else { b"\n" };

    let mut kept = Vec::with_capacity(header_block.len() + body.len() + 4);
    for field in prepend {
        kept.extend_from_slice(field.as_bytes());
        kept.extend_from_slice(sep);
    }
    // Group lines into fields: a field starts at a non-continuation line
    // and runs up to the next one. Continuation lines opening the block
    // belong to no field and are kept.
    let mut start = 0;
    let flush = |field: &[u8], kept: &mut Vec<u8>| {
        let orphan = matches!(field.first(), Some(b' ' | b'\t'));
        if orphan || !drop(field) {
            kept.extend_from_slice(field);
        }
    };
    let mut offset = 0;
    for line in split_inclusive_lf(header_block) {
        let is_continuation = line.first() == Some(&b' ') || line.first() == Some(&b'\t');
        if !is_continuation {
            flush(&header_block[start..offset], &mut kept);
            start = offset;
        }
        offset += line.len();
    }
    flush(&header_block[start..offset], &mut kept);
    // Ensure the header block ends with a line terminator, then add the
    // blank-line separator, then the verbatim body.
    if !kept.ends_with(b"\n") {
        kept.extend_from_slice(sep);
    }
    kept.extend_from_slice(sep);
    kept.extend_from_slice(body);
    kept
}

/// Split on `\n`, keeping the terminator on each line (the byte analogue
/// of `str::split_inclusive('\n')`), and skipping a trailing empty slice.
fn split_inclusive_lf(bytes: &[u8]) -> impl Iterator<Item = &[u8]> {
    let mut start = 0;
    std::iter::from_fn(move || {
        if start >= bytes.len() {
            return None;
        }
        let rest = &bytes[start..];
        match rest.iter().position(|&b| b == b'\n') {
            Some(idx) => {
                let line = &rest[..=idx];
                start += idx + 1;
                Some(line)
            }
            None => {
                let line = rest;
                start = bytes.len();
                Some(line)
            }
        }
    })
}

fn trim_leading_crlf(line: &[u8]) -> &[u8] {
    let mut s = line;
    while let [first, rest @ ..] = s
        && (*first == b'\r' || *first == b'\n')
    {
        s = rest;
    }
    s
}

/// True when a header line's field name (before the first `:`) is `name`,
/// case-insensitive, ignoring surrounding whitespace.
fn header_name_is(line: &[u8], name: &[u8]) -> bool {
    match line.iter().position(|&b| b == b':') {
        Some(idx) => line[..idx].trim_ascii().eq_ignore_ascii_case(name),
        None => false,
    }
}

/// Finalize a saved draft for sending: replace its `Date:` with the send
/// time and make sure it carries a `Message-ID`.
///
/// A draft's `Date` is its save time (or absent, for a draft another
/// client wrote); RFC 5322 section 3.6.1 makes `Date` the moment the
/// message is ready for delivery, which is now. Every `Date` field is
/// dropped and one fresh field is inserted first, so the transmitted body
/// and the Sent copy built from the result agree.
///
/// A draft another client wrote may carry no usable `Message-ID`. An
/// Outlook user expects the message they sent to have one identity, shared
/// by the recipients' copies, the Sent copy and the receipt, so replies
/// thread to it; left to the relay, any id it adds is one this account
/// never learns. So finalization writes the id into the bytes both copies
/// are built from: a structural id is kept as written, a lone bare id is
/// wrapped in angle brackets and kept (a reader may already have recorded
/// it), and otherwise every `Message-ID` field is replaced by one `mint`
/// generates under the domain of the draft's single From mailbox, else
/// (no single From, or a domain unusable as written) `default_from`'s.
/// The id goes second, after `Date`.
///
/// Returns the draft unchanged when it carries a `DKIM-Signature`: the
/// signer committed to those header bytes, and replacing or inserting a
/// `Date` or `Message-ID` would invalidate the signature (a signature can
/// cover a field's absence), so a signed draft keeps its own `Date` and
/// `Message-ID`, stale or missing. Raw sends never come through here.
///
/// # Errors
///
/// `Request(Malformed)` when the header block opens with a continuation
/// line (inserting a field in front would absorb it into the new `Date`),
/// a malformed header line, competing IDs, or invalid UTF-8 in a `Message-ID` field.
pub(super) fn finalize_draft(
    raw: &[u8],
    now: jiff::Timestamp,
    default_from: &bifrost_types::Address,
    mint: fn(&[&bifrost_types::Address]) -> String,
    op: AccountOperation,
) -> Result<Vec<u8>, AccountError> {
    let split = bifrost_mime::split_header_block(raw);
    let header_block = split.header;
    if split_inclusive_lf(header_block).any(|line| {
        !matches!(line.first(), Some(b' ' | b'\t'))
            && header_name_is(trim_leading_crlf(line), b"dkim-signature")
    }) {
        return Ok(raw.to_vec());
    }
    if matches!(header_block.first(), Some(b' ' | b'\t')) {
        return Err(pim_malformed(
            op,
            "draft header block opens with a continuation line",
        ));
    }
    let date = bifrost_mime::format_rfc5322_date(now).map_err(stamp_imap_protocol)?;
    let mut drop: Vec<&[u8]> = vec![b"date"];
    let mut prepend = vec![format!("Date: {date}")];
    let headers = bifrost_mime::HeaderMap::parse(header_block);
    // Submission refuses a malformed line, and the rewrite below could drop
    // one it reads as a `Date` or `Message-ID` field (`Date\x0c: ...`), so a
    // draft submission would refuse is refused before the rewrite hides it.
    if headers.has_malformed_lines() {
        return Err(pim_malformed(op, "draft has a malformed header line"));
    }
    let carried = headers
        .submission_message_id()
        .map_err(|detail| pim_malformed(op, detail))?;
    if carried.is_none() {
        let id = match headers.bare_message_id() {
            Some(bare) => bare.to_owned(),
            None => {
                let author = headers
                    .addresses_checked("from")
                    .ok()
                    .filter(|from| from.len() == 1)
                    .and_then(|mut from| from.pop())
                    .filter(|from| bifrost_mime::parse_addr_spec(&from.address).is_some());
                // The author's domain unless it is not usable as written
                // (an address literal), then the account default's.
                match author.as_ref() {
                    Some(author) => mint(&[author, default_from]),
                    None => mint(&[default_from]),
                }
            }
        };
        drop.push(b"message-id");
        prepend.push(format!("Message-ID: <{id}>"));
    }
    Ok(rewrite_header_block(
        header_block,
        split.body,
        &drop,
        &prepend,
    ))
}

#[cfg(test)]
mod tests;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use jiff::civil;
use jiff::tz::Offset;

use bifrost_types::compose::Address;

use super::address::{parse_address_list, parse_addresses};
use super::limits::{Defect, MimeLimits};
use super::words::decode_encoded_words;

#[derive(Debug, Clone, Default)]
pub struct HeaderMap {
    entries: Vec<HeaderEntry>,
    malformed_lines: bool,
}

#[derive(Debug, Clone)]
struct HeaderEntry {
    name: String,
    lower: String,
    value: String,
    non_utf8: bool,
}

impl HeaderMap {
    /// Parse a header block without the separating blank line or message body.
    ///
    /// Repeated fields retain wire order and continuation lines are unfolded.
    /// The caller bounds the block size; this does not apply MIME limits.
    pub fn parse(raw: &[u8]) -> Self {
        parse_header_block(raw)
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.entries
            .iter()
            .find(|entry| entry.lower.eq_ignore_ascii_case(name))
            .map(|entry| entry.value.as_str())
    }
    pub fn get_all(&self, name: &str) -> impl Iterator<Item = &str> {
        self.entries
            .iter()
            .filter(move |entry| entry.lower.eq_ignore_ascii_case(name))
            .map(|entry| entry.value.as_str())
    }
    pub fn get_decoded(&self, name: &str) -> Option<String> {
        self.get(name)
            .map(|value| decode_encoded_words(value.as_bytes()))
    }
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.entries
            .iter()
            .map(|entry| (entry.name.as_str(), entry.value.as_str()))
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Whether the block held a line that is neither a field nor a
    /// continuation. Such a line was dropped, so a field it carried (a
    /// recipient list, say) is missing from this map.
    #[must_use]
    pub fn has_malformed_lines(&self) -> bool {
        self.malformed_lines
    }

    pub fn addresses(&self, name: &str) -> Vec<Address> {
        self.get_all(name).flat_map(parse_address_list).collect()
    }

    /// Parse every occurrence of a field without silently losing recipients.
    pub fn addresses_checked(&self, name: &str) -> Result<Vec<Address>, Vec<String>> {
        let mut addresses = Vec::new();
        let mut rejected = Vec::new();
        for entry in self
            .entries
            .iter()
            .filter(|entry| entry.lower.eq_ignore_ascii_case(name))
        {
            if entry.non_utf8 {
                rejected.push(entry.value.clone());
                continue;
            }
            let (accepted, failures) = parse_addresses(&entry.value);
            addresses.extend(accepted);
            rejected.extend(failures);
        }
        if rejected.is_empty() {
            Ok(addresses)
        } else {
            Err(rejected)
        }
    }

    /// Resolve submission addresses without dropping unsupported mailboxes.
    ///
    /// From wins over Sender: an enterprise user sending on behalf of a
    /// shared mailbox expects bounces at that mailbox, not the delegate.
    /// Multiple authors use their single Sender. Without From, Sender is the
    /// fallback; the caller supplies any final default.
    /// A missing reverse path remains available for SMTP's null reverse path.
    pub fn submission_envelope(&self) -> Result<(Option<Address>, Vec<Address>), &'static str> {
        if self.malformed_lines {
            return Err("malformed header block");
        }
        let from = self
            .addresses_checked("from")
            .map_err(|_| "unsupported From address")?;
        let sender = self
            .addresses_checked("sender")
            .map_err(|_| "unsupported Sender address")?;
        if sender.len() > 1 || (from.len() > 1 && sender.is_empty()) {
            return Err("multiple authors require a single Sender address");
        }
        let to = self
            .addresses_checked("to")
            .map_err(|_| "unsupported To address")?;
        let cc = self
            .addresses_checked("cc")
            .map_err(|_| "unsupported Cc address")?;
        let bcc = self
            .addresses_checked("bcc")
            .map_err(|_| "unsupported Bcc address")?;
        bifrost_types::compose::validate_send_recipients(
            &to,
            &cc,
            &bcc,
            bifrost_types::Protocol::Unknown,
        )
        .map_err(|_| "send requires at least one recipient")?;
        // Multiple authors have no single author mailbox; retain the explicit
        // transmitting agent as the only unambiguous reverse path in that case.
        let reverse_path = if from.len() > 1 {
            sender.into_iter().next()
        } else {
            from.into_iter()
                .next()
                .or_else(|| sender.into_iter().next())
        };
        Ok((reverse_path, to.into_iter().chain(cc).chain(bcc).collect()))
    }

    /// The submission envelope of a prepared resend, or `None` when the block
    /// carries none of the seven resent fields RFC 5322 section 3.6.6 defines
    /// (`Resent-Date`, `-From`, `-Sender`, `-To`, `-Cc`, `-Bcc`,
    /// `-Message-ID`, matched without case; any other `Resent-` name has no
    /// routing effect). When it returns `Some`, the newest resent set alone
    /// routes the message: the original From/Sender/To/Cc/Bcc are history
    /// and are neither routed nor validated.
    ///
    /// Sets are prepended, so the newest is the first in wire order, and RFC
    /// 5322 places trace fields (`Received`, `Return-Path`) ahead of each
    /// set. Field order inside a set is not fixed, so the newest set is every
    /// recognized field from the first one up to the next trace field; other
    /// fields inside it are skipped. A set that repeats a name holds two sets
    /// with no trace field between them, and is refused rather than split,
    /// even where the required fields would admit only one split: an
    /// optional `Resent-Cc` may belong to either, and an enterprise user can correct a
    /// routing error, but cannot recall a message delivered to an earlier
    /// resend's recipient they never chose. An older trace-separated set
    /// lacking its own `Resent-Date` or `Resent-From` means a trace field
    /// fell inside the newest set, and is refused too. The boundary is settled before
    /// any address is read, so no address value can move it.
    ///
    /// The reverse path follows the original rule: `Resent-From` wins over
    /// `Resent-Sender`, and several `Resent-From` authors need exactly one
    /// `Resent-Sender`. There is no default author for a resend.
    ///
    /// # Errors
    ///
    /// A malformed header line, an ambiguous set, a missing `Resent-Date`, no `Resent-From`, any routed resent address that does not
    /// parse completely, an author rule violation, and a set naming no
    /// recipient. A partial set never falls back to the original recipients.
    pub fn resent_submission_envelope(
        &self,
    ) -> Result<Option<(Address, Vec<Address>)>, &'static str> {
        const RESENT: [&str; 7] = [
            "resent-date",
            "resent-from",
            "resent-sender",
            "resent-to",
            "resent-cc",
            "resent-bcc",
            "resent-message-id",
        ];
        let recognized = |entry: &&HeaderEntry| RESENT.contains(&entry.lower.as_str());
        let Some(start) = self.entries.iter().position(|entry| recognized(&entry)) else {
            return Ok(None);
        };
        if self.malformed_lines {
            return Err("malformed header block");
        }
        // Trace fields split the block into segments, and a segment's
        // recognized fields are one set. Only a trace field ends a set: any
        // other field (an `X-` field or an unknown `Resent-` name) may sit
        // inside it, and ending there would drop the set's later recipients.
        // Every older segment must hold a set of its own (a `Resent-Date` and
        // a `Resent-From`); otherwise a trace field fell inside the newest
        // set, and its fields beyond it would be silently lost.
        let trace =
            |entry: &&HeaderEntry| matches!(entry.lower.as_str(), "received" | "return-path");
        let mut sets: Vec<Vec<&HeaderEntry>> = vec![Vec::new()];
        for entry in &self.entries[start..] {
            if trace(&entry) {
                if sets.last().is_some_and(|set| !set.is_empty()) {
                    sets.push(Vec::new());
                }
            } else if recognized(&entry) {
                sets.last_mut().expect("never empty").push(entry);
            }
        }
        for set in &sets {
            for (index, entry) in set.iter().enumerate() {
                if set[..index].iter().any(|seen| seen.lower == entry.lower) {
                    return Err(
                        "resent sets without a trace field between them cannot be told apart",
                    );
                }
            }
        }
        // A blank placeholder does not make a set: it would pass a split
        // recipient list off as history.
        let has = |set: &[&HeaderEntry], name: &str| {
            set.iter()
                .any(|entry| entry.lower == name && !entry.value.trim().is_empty())
        };
        if sets[1..]
            .iter()
            .filter(|set| !set.is_empty())
            .any(|set| !has(set, "resent-date") || !has(set, "resent-from"))
        {
            return Err("a trace field splits the newest resent set");
        }
        let block = &sets[0];
        let field = |name: &str| block.iter().find(|entry| entry.lower == name);
        let addresses = |name: &str| -> Result<Vec<Address>, ()> {
            match field(name) {
                None => Ok(Vec::new()),
                Some(entry) if entry.non_utf8 => Err(()),
                Some(entry) => {
                    let (accepted, rejected) = parse_addresses(&entry.value);
                    if rejected.is_empty() {
                        Ok(accepted)
                    } else {
                        Err(())
                    }
                }
            }
        };
        // Presence only: the date routes nothing, and the tolerant display
        // parser would misjudge legal forms (a comment holding a comma).
        if !field("resent-date").is_some_and(|entry| !entry.value.trim().is_empty()) {
            return Err("a resend needs a Resent-Date");
        }
        let from = addresses("resent-from").map_err(|()| "unsupported Resent-From address")?;
        let sender =
            addresses("resent-sender").map_err(|()| "unsupported Resent-Sender address")?;
        if from.is_empty() {
            return Err("a resend needs a Resent-From address");
        }
        if sender.len() > 1 || (from.len() > 1 && sender.is_empty()) {
            return Err("multiple resend authors require a single Resent-Sender address");
        }
        let to = addresses("resent-to").map_err(|()| "unsupported Resent-To address")?;
        let cc = addresses("resent-cc").map_err(|()| "unsupported Resent-Cc address")?;
        let bcc = addresses("resent-bcc").map_err(|()| "unsupported Resent-Bcc address")?;
        bifrost_types::compose::validate_send_recipients(
            &to,
            &cc,
            &bcc,
            bifrost_types::Protocol::Unknown,
        )
        .map_err(|_| "a resend requires at least one Resent recipient")?;
        let reverse_path = if from.len() > 1 {
            sender.into_iter().next()
        } else {
            from.into_iter().next()
        }
        .ok_or("a resend needs a Resent-From address")?;
        Ok(Some((
            reverse_path,
            to.into_iter().chain(cc).chain(bcc).collect(),
        )))
    }

    /// The recipients of a read receipt, or `None` when the message is not
    /// one. A receipt is declared by a top-level `multipart/report` whose
    /// `report-type` is `disposition-notification` (RFC 8098) or
    /// `global-disposition-notification` (RFC 6533); it is submitted with
    /// the null reverse path RFC 8098 section 3 asks for, so a receipt never
    /// bounces to someone who did not ask for mail, and RCPT TO from its own
    /// To/Cc/Bcc. Recipients are deduplicated by mailbox, keeping the first
    /// address as written.
    ///
    /// # Errors
    ///
    /// A `multipart/report` giving more than one `report-type` (parameter
    /// order would decide whether the path is null), a receipt beside a
    /// second Content-Type field (which field a reader takes would decide
    /// it), a receipt holding a malformed header line (a recipient field it
    /// carried was dropped), and a receipt whose To/Cc/Bcc does not parse
    /// completely, holds a non-mailbox address, or names nobody.
    pub fn read_receipt_recipients(&self) -> Result<Option<Vec<Address>>, &'static str> {
        let receipt = |kind: &str| {
            kind.eq_ignore_ascii_case("disposition-notification")
                || kind.eq_ignore_ascii_case("global-disposition-notification")
        };
        // The report type is the tolerant reader's, which resolves RFC 2231
        // continuations and quoted-pairs the way a recipient's MIME reader
        // will, and keeps one value of a repeated parameter: hence the
        // repetition refusal.
        let mut declarations = 0usize;
        let mut declares_receipt = false;
        for value in self.get_all("content-type") {
            declarations += 1;
            let content_type = super::params::parse_content_type(value);
            if content_type.essence() != "multipart/report" {
                continue;
            }
            if super::params::parameter_is_repeated(value, "report-type") {
                return Err("a multipart/report gives more than one report-type");
            }
            // The tolerant reader decodes RFC 2047 words in a parameter, which
            // RFC 2047 section 5 forbids there, so a conforming reader sees a
            // different report type in the bytes sent. That disagreement
            // must not decide whether the reverse path is null. Judged on the
            // resolved value, so neither a quoted-pair nor RFC 2231 sections
            // nor an extended value can hide the word.
            if super::params::parameter_has_encoded_word(value, "report-type") {
                return Err("a multipart/report report-type is in encoded-word form");
            }
            declares_receipt |= content_type.param("report-type").is_some_and(receipt);
        }
        if !declares_receipt {
            return Ok(None);
        }
        if declarations > 1 {
            return Err("a read receipt carries more than one Content-Type field");
        }
        if self.malformed_lines {
            return Err("a read receipt has a malformed header line");
        }
        // A mailbox is its local part as written and its domain without case,
        // the identity `AddrSpec::same_mailbox` compares.
        let mut seen = std::collections::HashSet::new();
        let mut recipients: Vec<Address> = Vec::new();
        for field in ["to", "cc", "bcc"] {
            let addresses = self
                .addresses_checked(field)
                .map_err(|_| "a read receipt recipient does not parse")?;
            for address in addresses {
                let spec = super::address::parse_addr_spec(&address.address)
                    .ok_or("a read receipt recipient is not a mailbox address")?;
                let mailbox = (spec.local.into_owned(), spec.domain.to_ascii_lowercase());
                if seen.insert(mailbox) {
                    recipients.push(address);
                }
            }
        }
        if recipients.is_empty() {
            return Err("a read receipt names no recipient");
        }
        Ok(Some(recipients))
    }

    pub fn date(&self, name: &str) -> Option<SystemTime> {
        self.get(name).and_then(parse_date)
    }
    /// First structural Message-ID; see the free function [`first_message_id`].
    pub fn first_message_id(raw: &str) -> Option<&str> {
        first_message_id(raw)
    }

    /// The unambiguous structural Message-ID for a submission receipt.
    ///
    /// # Errors
    ///
    /// Any Message-ID field with invalid UTF-8 is refused because display
    /// decoding can produce an identifier absent from the submitted bytes.
    /// Distinct structural IDs or bare dot-atom IDs compete, even within a
    /// single field that carries multiple structural IDs.
    pub fn submission_message_id(&self) -> Result<Option<&str>, &'static str> {
        let mut structural = None;
        let mut candidate = None;
        for entry in self
            .entries
            .iter()
            .filter(|entry| entry.lower == "message-id")
        {
            if entry.non_utf8 {
                return Err("invalid UTF-8 in Message-ID");
            }
            let mut ids = structural_angle_tokens(&entry.value).peekable();
            structural = structural.or_else(|| ids.peek().copied());
            let bare = bare_dot_atom_message_id(&entry.value);
            for id in ids.chain(bare) {
                // Senders expect the receipt, Sent copy and replies to share
                // one identity. Choosing by field order can split the thread.
                if *candidate.get_or_insert(id) != id {
                    return Err("competing Message-ID values");
                }
            }
        }
        Ok(structural)
    }

    /// The identifier of a lone Message-ID field written without its angle
    /// brackets, when that is the only Message-ID the block carries and it is
    /// a plain `dot-atom-text "@" dot-atom-text` (RFC 5322 section 3.6.4
    /// inside the brackets). A sender finalizing a draft wraps it rather than
    /// minting a new id, since a reader that took the bare spelling may
    /// already have recorded it. Anything else, including two fields or an
    /// obsolete or literal form, is `None`: a repair must not pick a winner.
    #[must_use]
    pub fn bare_message_id(&self) -> Option<&str> {
        let mut fields = self
            .entries
            .iter()
            .filter(|entry| entry.lower == "message-id");
        let field = fields.next()?;
        if fields.next().is_some() || field.non_utf8 {
            return None;
        }
        bare_dot_atom_message_id(&field.value)
    }

    /// Extract structural angle-delimited IDs from every occurrence of a field.
    /// Unlike the single-ID convenience parser, lists require angle delimiters.
    pub fn message_ids(&self, name: &str) -> Vec<String> {
        self.get_all(name)
            .flat_map(structural_angle_tokens)
            .map(str::to_owned)
            .collect()
    }
}

fn bare_dot_atom_message_id(value: &str) -> Option<&str> {
    let id = value.trim();
    let (local, domain) = id.split_once('@')?;
    let dot_atom = |text: &str| {
        !text.is_empty()
            && text
                .split('.')
                .all(|label| !label.is_empty() && label.bytes().all(super::writer::is_atext))
    };
    (dot_atom(local) && dot_atom(domain)).then_some(id)
}

/// First structural Message-ID, with a trimmed bare-value fallback for
/// legacy senders. Quoted strings and comments do not delimit IDs.
pub fn first_message_id(raw: &str) -> Option<&str> {
    structural_angle_tokens(raw).next().or_else(|| {
        if find_structural_angle(raw, 0, b'<').is_some() {
            return None;
        }
        let trimmed = raw.trim();
        (!trimmed.is_empty()).then_some(trimmed)
    })
}

/// Finds non-empty `<...>` tokens outside quoted strings and comments.
///
/// RFC 5322 Section 3.6.4 uses angle brackets as the structural `msg-id`
/// delimiters. Quoted strings and comments may contain literal brackets.
fn structural_angle_tokens(raw: &str) -> impl Iterator<Item = &str> {
    let mut offset = 0;
    std::iter::from_fn(move || {
        let start = find_structural_angle(raw, offset, b'<')?;
        let end = find_structural_angle(raw, start + 1, b'>')?;
        offset = end + 1;
        Some(raw[start + 1..end].trim())
    })
    .filter(|id| !id.is_empty())
}

/// Finds the next angle bracket outside quoted strings and comments.
///
/// # References
/// - RFC 5322 Section 3.2.2
/// - RFC 5322 Section 3.2.4
fn find_structural_angle(raw: &str, start: usize, target: u8) -> Option<usize> {
    let bytes = raw.as_bytes();
    let mut idx = start;
    let mut comment_depth = 0u32;
    let mut in_quotes = false;
    let mut escaped = false;

    while idx < bytes.len() {
        let byte = bytes[idx];
        if escaped {
            escaped = false;
            idx += 1;
            continue;
        }

        if in_quotes {
            match byte {
                b'\\' => escaped = true,
                b'"' => in_quotes = false,
                _ => {}
            }
            idx += 1;
            continue;
        }

        if comment_depth > 0 {
            match byte {
                b'\\' => escaped = true,
                b'(' => comment_depth = comment_depth.saturating_add(1),
                b')' => comment_depth = comment_depth.saturating_sub(1),
                _ => {}
            }
            idx += 1;
            continue;
        }

        match byte {
            b'"' => in_quotes = true,
            b'(' => comment_depth = 1,
            _ if byte == target => return Some(idx),
            _ => {}
        }
        idx += 1;
    }

    None
}

pub(super) fn split_headers(
    raw: &[u8],
    limits: &MimeLimits,
    defects: &mut Vec<Defect>,
) -> (HeaderMap, Vec<u8>) {
    // The separator is looked for across the WHOLE input, not just the first
    // `max_header_bytes`: an oversized header block caps what is PARSED, and
    // must not also throw away the body sitting behind it.
    let (header_bytes, body) = if let Some((header_end, body_start)) = find_separator(raw) {
        (&raw[..header_end], raw[body_start..].to_vec())
    } else {
        defects.push(Defect::MissingHeaderSeparator);
        if looks_like_header(raw) {
            (raw, Vec::new())
        } else {
            (&[][..], raw.to_vec())
        }
    };
    let header_bytes = if header_bytes.len() > limits.max_header_bytes {
        defects.push(Defect::HeaderBlockTooLarge);
        &header_bytes[..limits.max_header_bytes]
    } else {
        header_bytes
    };
    let headers = parse_header_block(header_bytes);
    if headers.malformed_lines {
        defects.push(Defect::MalformedHeaderLine);
    }
    (headers, body)
}

fn find_separator(raw: &[u8]) -> Option<(usize, usize)> {
    // The tolerant parser also takes a final unterminated lone CR as the
    // blank line; submission does not (see `split_header_block`).
    scan_separator(raw, true)
}

/// The first empty line of `raw` as `(start, end)` offsets, its terminator
/// included. A line is empty when it holds nothing but its LF or CRLF; with
/// `tolerate_terminal_cr`, an unterminated lone CR ending the input counts
/// too. One scan for both the parser and [`split_header_block`], so the two
/// differ only in that named tolerance.
fn scan_separator(raw: &[u8], tolerate_terminal_cr: bool) -> Option<(usize, usize)> {
    let mut index = 0;
    while index < raw.len() {
        let (end, terminated) = match raw[index..].iter().position(|byte| *byte == b'\n') {
            Some(offset) => (index.saturating_add(offset), true),
            None => (raw.len(), false),
        };
        let line = raw[index..end]
            .strip_suffix(b"\r")
            .unwrap_or(&raw[index..end]);
        let next = if terminated { end + 1 } else { end };
        if line.is_empty() && (terminated || tolerate_terminal_cr) {
            return Some((index, next));
        }
        index = next;
    }
    None
}

/// A raw message split at the blank line that ends its top-level header
/// block. All three are borrowed from the input and concatenate back to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeaderSplit<'a> {
    /// The header block, its last line's terminator included.
    pub header: &'a [u8],
    /// The empty separator line with its LF or CRLF, or empty when the
    /// message has no separator.
    pub separator: &'a [u8],
    /// Everything after the separator; empty when there is none.
    pub body: &'a [u8],
}

/// Split a raw message at the first empty line terminated by LF or CRLF,
/// tolerating mixed line endings. A message with no such line is all header
/// block (a header-only draft). A message opening with an empty line has an
/// empty header block. A lone CR ending the input is not a separator.
///
/// Every submission path that reads a raw message's headers (the shared
/// read-receipt rule, the envelope, the stored `Message-ID`) splits through
/// this, so two providers cannot judge different header blocks of the same
/// bytes.
#[must_use]
pub fn split_header_block(raw: &[u8]) -> HeaderSplit<'_> {
    match scan_separator(raw, false) {
        Some((start, end)) => HeaderSplit {
            header: &raw[..start],
            separator: &raw[start..end],
            body: &raw[end..],
        },
        None => HeaderSplit {
            header: raw,
            separator: &[],
            body: &[],
        },
    }
}

fn looks_like_header(raw: &[u8]) -> bool {
    let line = raw.split(|byte| *byte == b'\n').next().unwrap_or_default();
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    line.iter()
        .position(|byte| *byte == b':')
        .is_some_and(|colon| !line[..colon].iter().any(u8::is_ascii_whitespace))
}

fn parse_header_block(raw: &[u8]) -> HeaderMap {
    let mut map = HeaderMap::default();
    let mut can_continue = false;
    for line in raw.split(|byte| *byte == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line.is_empty() {
            break;
        }
        if line
            .first()
            .is_some_and(|byte| matches!(*byte, b' ' | b'\t'))
        {
            // Unfold only CRLF. Whitespace inside a folded quoted value is
            // part of the value, and a skipped line breaks the association.
            if let Some(previous) = map.entries.last_mut().filter(|_| can_continue) {
                append_header_text(previous, line);
            } else {
                map.malformed_lines = true;
            }
            continue;
        }
        can_continue = false;
        let Some(colon) = line.iter().position(|byte| *byte == b':') else {
            map.malformed_lines = true;
            continue;
        };
        let name = std::str::from_utf8(&line[..colon])
            .ok()
            .map(|name| name.trim_end_matches([' ', '\t']))
            .filter(|name| {
                !name.is_empty() && name.bytes().all(|byte| matches!(byte, 33..=57 | 59..=126))
            });
        let Some(name) = name else {
            map.malformed_lines = true;
            continue;
        };
        let mut entry = HeaderEntry {
            lower: name.to_ascii_lowercase(),
            name: name.to_owned(),
            value: String::new(),
            non_utf8: false,
        };
        let value = &line[colon + 1..];
        let leading = value
            .iter()
            .take_while(|&&byte| matches!(byte, b' ' | b'\t'))
            .count();
        append_header_text(&mut entry, &value[leading..]);
        map.entries.push(entry);
        can_continue = true;
    }
    map
}

fn append_header_text(entry: &mut HeaderEntry, bytes: &[u8]) {
    for chunk in bytes.utf8_chunks() {
        entry.value.push_str(chunk.valid());
        let invalid = chunk.invalid();
        if !invalid.is_empty() {
            // Keep a display character for each legacy byte. An enterprise
            // sender needs a local error if routing would depend on guessing
            // how an address field's octets should be decoded.
            entry.non_utf8 = true;
            entry.value.extend(invalid.iter().copied().map(char::from));
        }
    }
}

fn parse_date(value: &str) -> Option<SystemTime> {
    let value = value.split_once(',').map_or(value, |(_, rest)| rest).trim();
    let mut words = value.split_whitespace().peekable();
    // The obsolete `day-of-week` is optional AND sometimes arrives without the
    // comma this function split on, so a leading non-numeric word is dropped.
    if words
        .peek()
        .is_some_and(|word| word.parse::<u32>().is_err())
    {
        words.next();
    }
    let day: i8 = words.next()?.parse().ok()?;
    let month: i8 = match words.next()?.to_ascii_lowercase().as_str() {
        "jan" => 1,
        "feb" => 2,
        "mar" => 3,
        "apr" => 4,
        "may" => 5,
        "jun" => 6,
        "jul" => 7,
        "aug" => 8,
        "sep" => 9,
        "oct" => 10,
        "nov" => 11,
        "dec" => 12,
        _ => return None,
    };
    let raw_year: i16 = words.next()?.parse().ok()?;
    let year = if raw_year < 50 {
        raw_year + 2000
    } else if raw_year < 100 {
        raw_year + 1900
    } else {
        raw_year
    };
    let time = words.next()?;
    let zone = words.next().unwrap_or("-0000");
    let time = civil::Time::strptime("%H:%M:%S", time)
        .or_else(|_| civil::Time::strptime("%H:%M", time))
        .ok()?;
    let offset = parse_zone(zone)?;
    let local = civil::Date::new(year, month, day).ok()?.to_datetime(time);
    // RFC 5322 zones are fixed offsets, so the local time is unambiguous:
    // there is no DST gap or fold to disambiguate.
    let timestamp = Offset::from_seconds(offset)
        .ok()?
        .to_timestamp(local)
        .ok()?
        .as_second();
    if timestamp >= 0 {
        UNIX_EPOCH.checked_add(Duration::from_secs(timestamp.unsigned_abs()))
    } else {
        UNIX_EPOCH.checked_sub(Duration::from_secs(timestamp.unsigned_abs()))
    }
}

fn parse_zone(zone: &str) -> Option<i32> {
    let named = match zone.to_ascii_uppercase().as_str() {
        "UT" | "GMT" => Some(0),
        "EST" => Some(-5 * 3600),
        "EDT" => Some(-4 * 3600),
        "CST" => Some(-6 * 3600),
        "CDT" => Some(-5 * 3600),
        "MST" => Some(-7 * 3600),
        "MDT" => Some(-6 * 3600),
        "PST" => Some(-8 * 3600),
        "PDT" => Some(-7 * 3600),
        value if value.len() == 1 && value.as_bytes()[0].is_ascii_alphabetic() => Some(0),
        _ => None,
    };
    if let Some(offset) = named {
        return Some(offset);
    }
    let bytes = zone.as_bytes();
    if bytes.len() != 5 || !matches!(bytes[0], b'+' | b'-') {
        return None;
    }
    let hours: i32 = zone[1..3].parse().ok()?;
    let minutes: i32 = zone[3..5].parse().ok()?;
    (hours <= 23 && minutes <= 59)
        .then_some((hours * 3600 + minutes * 60) * if bytes[0] == b'+' { 1 } else { -1 })
}

#[cfg(test)]
#[path = "header_tests.rs"]
mod tests;

#[cfg(test)]
mod submission_tests {
    use super::HeaderMap;

    #[test]
    fn skipped_line_breaks_header_continuation() {
        let headers = HeaderMap::parse(b"To: alice@example.org\r\nbroken\r\n , bob@example.org");
        assert_eq!(headers.get("To"), Some("alice@example.org"));
        assert!(headers.submission_envelope().is_err());

        let mut defects = Vec::new();
        let (headers, _) = super::split_headers(
            b" orphan\r\nTo: alice@example.org\r\n\r\n",
            &super::MimeLimits::default(),
            &mut defects,
        );
        assert_eq!(headers.get("To"), Some("alice@example.org"));
        assert_eq!(defects, [super::Defect::MalformedHeaderLine]);
    }

    #[test]
    fn invalid_utf8_header_octets_are_never_used_for_submission() {
        let headers = HeaderMap::parse(b"To: al\xffce@example.org\r\nSubject: caf\xe9");
        assert!(headers.submission_envelope().is_err());
        assert_eq!(headers.get("Subject"), Some("caf\u{e9}"));
    }

    #[test]
    fn shared_mailbox_is_reverse_path_and_bcc_is_a_recipient() {
        let headers = HeaderMap::parse(b"From: shared@example.test\r\nSender: delegate@example.test\r\nBcc: blind@example.test\r\n");
        let (from, recipients) = headers.submission_envelope().expect("envelope");
        assert_eq!(from.expect("reverse path").address, "shared@example.test");
        assert_eq!(recipients.len(), 1);
        assert_eq!(recipients[0].address, "blind@example.test");
    }

    #[test]
    fn sender_fallback_and_multiple_authors_remain_supported() {
        for authors in ["", "From: a@example.test, b@example.test\r\n"] {
            let raw = format!("{authors}Sender: agent@example.test\r\nTo: target@example.test\r\n");
            let (from, _) = HeaderMap::parse(raw.as_bytes())
                .submission_envelope()
                .expect("envelope");
            assert_eq!(from.expect("reverse path").address, "agent@example.test");
        }
    }

    const RESENT_DATE: &str = "Resent-Date: Mon, 7 Dec 2026 10:00:00 +0000\r\n";

    #[test]
    fn newest_resent_set_alone_routes_a_resend() {
        let raw = format!(
            "Received: from relay\r\nResent-To: new@example.test\r\nX-Mailer: m\r\nResent-Foo: x\r\n\
             Resent-Date: 7 Dec 2026 10:00:00 +0000 (Oslo, Norway)\r\n\
             Resent-Bcc: blind@example.test\r\nResent-Sender: agent@example.test\r\n\
             Resent-From: shared@example.test\r\nReceived: from older\r\n{RESENT_DATE}\
             Resent-From: old-sender@example.test\r\nResent-Cc: old-cc@example.test\r\n\
             From: author@example.test\r\nTo: original@example.test, unparsable-item\r\n"
        );
        let (from, recipients) = HeaderMap::parse(raw.as_bytes())
            .resent_submission_envelope()
            .expect("valid resend")
            .expect("resend");
        assert_eq!(from.address, "shared@example.test");
        let recipients: Vec<_> = recipients.iter().map(|a| a.address.as_str()).collect();
        assert_eq!(recipients, ["new@example.test", "blind@example.test"]);
    }

    #[test]
    fn a_message_without_recognized_resent_fields_is_no_resend() {
        let headers =
            HeaderMap::parse(b"Resent-Foo: x\r\nFrom: a@example.test\r\nTo: b@example.test\r\n");
        assert!(
            headers
                .resent_submission_envelope()
                .expect("no resend")
                .is_none()
        );
    }

    #[test]
    fn an_ambiguous_or_incomplete_resent_set_is_refused() {
        let ambiguous = format!(
            "{RESENT_DATE}Resent-From: new@example.test\r\nResent-To: to@example.test\r\n\
             Resent-Cc: either@example.test\r\n{RESENT_DATE}Resent-From: old@example.test\r\n"
        );
        let incomplete = [
            ambiguous.as_str(),
            "Resent-Message-ID: <a@example.test>\r\nTo: original@example.test\r\n",
            &format!(
                "{RESENT_DATE}Resent-From: a@example.test\r\nResent-To: b@example.test\r\n\
                 Received: from relay\r\nResent-Bcc: blind@example.test\r\n"
            ),
            &format!(
                "{RESENT_DATE}Resent-From: a@example.test\r\nResent-To: b@example.test\r\n\
                 Received: from relay\r\nResent-Date: \r\nResent-From:\r\n\
                 Resent-Bcc: blind@example.test\r\n"
            ),
            "Resent-From: a@example.test\r\nResent-To: b@example.test\r\n",
            &format!("{RESENT_DATE}Resent-To: b@example.test\r\nFrom: a@example.test\r\n"),
            &format!("{RESENT_DATE}Resent-From: a@example.test\r\nTo: original@example.test\r\n"),
            &format!(
                "{RESENT_DATE}Resent-From: a@example.test, b@example.test\r\nResent-To: c@example.test\r\n"
            ),
            &format!(
                "{RESENT_DATE}Resent-From: a@example.test\r\nResent-To: c@example.test, bad-item\r\n"
            ),
        ];
        for raw in incomplete {
            assert!(
                HeaderMap::parse(raw.as_bytes())
                    .resent_submission_envelope()
                    .is_err(),
                "{raw}"
            );
        }
    }

    #[test]
    fn missing_or_partially_rejected_recipients_are_refused() {
        for raw in [
            "From: a@example.test\r\n",
            "To: accepted@example.test, rejected-item\r\n",
        ] {
            assert!(
                HeaderMap::parse(raw.as_bytes())
                    .submission_envelope()
                    .is_err()
            );
        }
    }
}

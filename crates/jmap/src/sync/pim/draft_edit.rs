//! The pure edits a JMAP draft replacement applies to the stored draft.
//!
//! RFC 8621 section 4.6 lets a client change only `keywords` and
//! `mailboxIds` on a stored Email, so `draft_update` writes the edited draft
//! as a new Email. Two edits produce it, chosen by what the patch touches:
//!
//! - A header-only edit splices the stored message's top-level header block
//!   and keeps every body octet, so any MIME structure survives unchanged.
//! - A body or attachment edit rebuilds the body tree through `Email/set`.
//!   Only a stored body whose structure has one reading is edited: a plain
//!   leaf, an HTML leaf or a two-branch `multipart/alternative`, optionally
//!   the first child of a `multipart/mixed` whose other children are
//!   attachments. A stored attachment or named inline resource the caller
//!   names by reference is dropped. Anything else is refused before any
//!   write, because an
//!   enterprise user who changed one part of a draft expects the rest of it
//!   to be exactly as they left it, never silently rearranged.

use crate::email::{EmailBodyPart, EmailBodyValue, EmailHeader, Header, HeaderValue};
use bifrost_types::{AccountError, DraftPatch};
use std::collections::HashMap;

/// Whether the patch leaves the body and attachments alone.
pub(super) fn is_header_only(patch: &DraftPatch) -> bool {
    patch.body_text.is_none()
        && patch.body_html.is_none()
        && patch.attachments_inline.is_none()
        && patch.attachments_uploaded.is_none()
}

/// The top-level header fields the patch rewrites, by the caller's intent:
/// a clear names its field too, so the stored value cannot survive it.
pub(super) fn patched_header_names(patch: &DraftPatch) -> Vec<&'static str> {
    let mut names = Vec::new();
    let mut touch = |set: bool, name: &'static str| {
        if set {
            names.push(name);
        }
    };
    touch(patch.from.is_some(), "From");
    touch(patch.reply_to.is_some(), "Reply-To");
    touch(patch.to.is_some(), "To");
    touch(patch.cc.is_some(), "Cc");
    touch(patch.bcc.is_some(), "Bcc");
    touch(patch.subject.is_some(), "Subject");
    touch(patch.in_reply_to.is_some(), "In-Reply-To");
    touch(patch.references.is_some(), "References");
    names
}

/// A message id in angle brackets, or `None` when nothing remains of it.
pub(super) fn bracketed(id: &str) -> Option<String> {
    let bare = id
        .trim()
        .trim_start_matches('<')
        .trim_end_matches('>')
        .trim();
    (!bare.is_empty()).then(|| format!("<{bare}>"))
}

/// The bare form JMAP's message-id properties carry.
pub(super) fn bare_message_id(id: &str) -> Option<String> {
    bracketed(id).map(|id| id[1..id.len() - 1].to_string())
}

/// The new header fields a header-only edit writes, each without its CRLF:
/// a fresh Date and Message-ID, and every field the patch sets. A cleared or
/// emptied field writes nothing.
pub(super) fn written_header_fields(
    patch: &DraftPatch,
    message_id: &str,
    date: &str,
) -> Result<Vec<String>, AccountError> {
    use bifrost_mime::{HeaderValue as Value, write_header};
    let mut fields = vec![
        write_header("Date", Value::Structured(date))?,
        write_header("Message-ID", Value::MessageIds(&format!("<{message_id}>")))?,
    ];
    if let Some(Some(from)) = &patch.from {
        fields.push(write_header(
            "From",
            Value::Addresses(std::slice::from_ref(from)),
        )?);
    }
    for (name, list) in [
        ("Reply-To", &patch.reply_to),
        ("To", &patch.to),
        ("Cc", &patch.cc),
        ("Bcc", &patch.bcc),
    ] {
        if let Some(list) = list
            && !list.is_empty()
        {
            fields.push(write_header(name, Value::Addresses(list))?);
        }
    }
    if let Some(Some(subject)) = &patch.subject {
        fields.push(write_header("Subject", Value::Unstructured(subject))?);
    }
    if let Some(Some(id)) = &patch.in_reply_to
        && let Some(id) = bracketed(id)
    {
        fields.push(write_header("In-Reply-To", Value::MessageIds(&id))?);
    }
    if let Some(references) = &patch.references {
        // Entries were checked by `draft_update` before any read, so each is
        // one id with no whitespace; none reduces to nothing.
        let ids = references
            .iter()
            .map(|entry| format!("<{}>", bifrost_types::message_id::reference_id(entry)))
            .collect::<Vec<_>>()
            .join(" ");
        if !ids.is_empty() {
            fields.push(write_header("References", Value::MessageIds(&ids))?);
        }
    }
    Ok(fields)
}

/// Rebuild a stored message's top-level header block: every field named in
/// `drop` (case-insensitively, with all its continuation lines) is removed,
/// every other field is kept byte-for-byte in order, `add` is appended, and
/// the body after the first empty line is kept octet-for-octet. Header line
/// endings are written as CRLF; the body is not touched.
///
/// A block that cannot be read unambiguously is refused rather than guessed
/// at: a continuation line before any field, a line that is neither a field
/// nor a continuation, or no header field at all.
pub(super) fn splice_headers(
    raw: &[u8],
    drop: &[&str],
    add: &[String],
) -> Result<Vec<u8>, &'static str> {
    // The spliced bytes are written back as a new Email, so the boundary is
    // the submission split: no separator means a header-only draft, and a
    // lone CR ending the input is not a separator (it is refused below as a
    // line that is not a field, rather than guessed at).
    let split = bifrost_mime::split_header_block(raw);
    let header = split.header;
    let body = split.body;
    let mut fields: Vec<Vec<&[u8]>> = Vec::new();
    let mut pos = 0;
    while pos < header.len() {
        let (end, next) = match header[pos..].iter().position(|&b| b == b'\n') {
            Some(offset) => (pos + offset, pos + offset + 1),
            None => (header.len(), header.len()),
        };
        let line = header[pos..end]
            .strip_suffix(b"\r")
            .unwrap_or(&header[pos..end]);
        if line.is_empty() {
            return Err("the stored draft's header block holds a line that is not a header field");
        }
        if matches!(line[0], b' ' | b'\t') {
            fields
                .last_mut()
                .ok_or("the stored draft's header block starts with a continuation line")?
                .push(line);
        } else if field_name(line).is_some() {
            fields.push(vec![line]);
        } else {
            return Err("the stored draft's header block holds a line that is not a header field");
        }
        pos = next;
    }
    if fields.is_empty() {
        return Err("the stored draft has no header fields");
    }
    let mut out = Vec::with_capacity(raw.len() + add.iter().map(String::len).sum::<usize>());
    for field in &fields {
        let name = field_name(field[0]).expect("every kept line starts a field");
        if drop
            .iter()
            .any(|dropped| dropped.eq_ignore_ascii_case(name))
        {
            continue;
        }
        for (index, line) in field.iter().enumerate() {
            if index > 0 {
                out.extend_from_slice(b"\r\n");
            }
            out.extend_from_slice(line);
        }
        out.extend_from_slice(b"\r\n");
    }
    for field in add {
        out.extend_from_slice(field.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(body);
    Ok(out)
}

/// The field name of a header line: printable ASCII other than `:` before
/// the colon, allowing the obsolete whitespace before it.
fn field_name(line: &[u8]) -> Option<&str> {
    let colon = line.iter().position(|&b| b == b':')?;
    let name = line[..colon].trim_ascii_end();
    if name.is_empty() || !name.iter().all(|b| (33..=126).contains(b)) {
        return None;
    }
    std::str::from_utf8(name).ok()
}

/// Top-level fields a structured replacement never copies from the stored
/// draft: MIME framing belongs to the body parts (RFC 8621 section 4.6),
/// and the Date and Message-ID are written fresh.
fn regenerated(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.starts_with("content-")
        || matches!(lower.as_str(), "mime-version" | "date" | "message-id")
}

/// The stored top-level fields a structured replacement copies raw, grouped
/// by name in first-seen order with each group's values in message order:
/// everything except the regenerated fields and those the patch rewrites.
pub(super) fn carried_top_level_headers(
    stored: &[EmailHeader],
    patched: &[&str],
) -> Vec<(Header, HeaderValue)> {
    raw_header_groups(stored.iter().filter(|header| {
        !regenerated(header.name())
            && !patched
                .iter()
                .any(|name| name.eq_ignore_ascii_case(header.name()))
    }))
}

fn raw_header_groups<'a>(
    headers: impl Iterator<Item = &'a EmailHeader>,
) -> Vec<(Header, HeaderValue)> {
    let mut groups: Vec<(String, Vec<String>)> = Vec::new();
    for header in headers {
        match groups
            .iter_mut()
            .find(|(name, _)| name.eq_ignore_ascii_case(header.name()))
        {
            Some((_, values)) => values.push(header.value().to_string()),
            None => groups.push((header.name().to_string(), vec![header.value().to_string()])),
        }
    }
    groups
        .into_iter()
        .map(|(name, mut values)| {
            if values.len() == 1 {
                (
                    Header::as_raw(name, false),
                    HeaderValue::AsText(values.remove(0)),
                )
            } else {
                (Header::as_raw(name, true), HeaderValue::AsTextAll(values))
            }
        })
        .collect()
}

/// A rebuilt body: the `bodyStructure` to create and the `bodyValues` its
/// new text leaves reference.
#[derive(Debug)]
pub(super) struct BodyEdit {
    pub(super) structure: EmailBodyPart,
    pub(super) values: HashMap<String, EmailBodyValue>,
}

/// The roles a stored body's parts play, when its structure has only one
/// reading.
struct Stored<'a> {
    plain: Option<&'a EmailBodyPart>,
    html: Option<&'a EmailBodyPart>,
    attachments: Vec<&'a EmailBodyPart>,
}

fn media_type(part: &EmailBodyPart) -> String {
    part.content_type()
        .unwrap_or("text/plain")
        .to_ascii_lowercase()
}

fn is_attachment_disposition(part: &EmailBodyPart) -> bool {
    part.content_disposition()
        .is_some_and(|disposition| disposition.eq_ignore_ascii_case("attachment"))
}

fn is_leaf(part: &EmailBodyPart) -> bool {
    part.sub_parts().is_none_or(<[EmailBodyPart]>::is_empty) && part.blob_id().is_some()
}

fn is_body_leaf(part: &EmailBodyPart, media: &str) -> bool {
    is_leaf(part) && media_type(part) == media && !is_attachment_disposition(part)
}

/// A multipart node can be rebuilt by type alone only when it carries no
/// metadata of its own: no Content-ID, disposition, description, location
/// or language, and no Content-Type parameter but the boundary. A nested
/// node may carry nothing else at all, since any other field would be lost
/// in the rebuild. The root's other fields are the message header fields,
/// which the replacement carries separately. The preamble and epilogue of a
/// rebuilt multipart are not kept: JMAP does not expose them, and a client
/// writes only boilerplate there that no reader shows.
fn is_plain_multipart(part: &EmailBodyPart, media: &str, root: bool) -> bool {
    if media_type(part) != media || part.blob_id().is_some() {
        return false;
    }
    let Some(headers) = part.headers() else {
        return false;
    };
    headers.iter().all(|header| {
        let name = header.name().to_ascii_lowercase();
        if name == "content-type" {
            bifrost_mime::parse_content_type(header.value())
                .params
                .iter()
                .all(|(key, _)| key.eq_ignore_ascii_case("boundary"))
        } else if name == "content-transfer-encoding" {
            true
        } else {
            root && !name.starts_with("content-")
        }
    })
}

/// A stored attachment: an explicit attachment, a leaf other than a plain or
/// HTML body that a Content-ID or Content-Location names (an inline image, a
/// stylesheet), or a non-text leaf with a filename. A non-text leaf with
/// none of these is an inline photo some clients show as body content, and a
/// plain or HTML leaf without an attachment disposition may be a second
/// body: both have two readings.
fn is_attachment(part: &EmailBodyPart) -> bool {
    let media = media_type(part);
    let resource = part.content_id().is_some() || has_location(part);
    is_leaf(part)
        && (is_attachment_disposition(part)
            || (resource && media != "text/plain" && media != "text/html")
            || (!media.starts_with("text/") && part.name().is_some()))
}

fn has_location(part: &EmailBodyPart) -> bool {
    part.headers().unwrap_or_default().iter().any(|header| {
        header.name().eq_ignore_ascii_case("content-location") && !header.value().trim().is_empty()
    })
}

fn classify_core(
    part: &EmailBodyPart,
    root: bool,
) -> Option<(Option<&EmailBodyPart>, Option<&EmailBodyPart>)> {
    if is_body_leaf(part, "text/plain") {
        return Some((Some(part), None));
    }
    if is_body_leaf(part, "text/html") {
        return Some((None, Some(part)));
    }
    if is_plain_multipart(part, "multipart/alternative", root)
        && let [plain, html] = part.sub_parts().unwrap_or_default()
        && is_body_leaf(plain, "text/plain")
        && is_body_leaf(html, "text/html")
    {
        return Some((Some(plain), Some(html)));
    }
    None
}

fn classify(root: &EmailBodyPart) -> Result<Stored<'_>, &'static str> {
    if let Some((plain, html)) = classify_core(root, true) {
        return Ok(Stored {
            plain,
            html,
            attachments: Vec::new(),
        });
    }
    if is_plain_multipart(root, "multipart/mixed", true)
        && let [core, rest @ ..] = root.sub_parts().unwrap_or_default()
        && let Some((plain, html)) = classify_core(core, false)
        && rest.iter().all(is_attachment)
    {
        return Ok(Stored {
            plain,
            html,
            attachments: rest.iter().collect(),
        });
    }
    Err("the stored draft's body structure is not one this edit can change without rearranging it")
}

const KNOWN_TRANSFER_ENCODINGS: [&str; 5] =
    ["7bit", "8bit", "binary", "base64", "quoted-printable"];

/// A stored leaf carried into the replacement by its blob, with every one of
/// its own header fields copied raw so nothing about it changes. The
/// transfer encoding is the one field left out: the blob holds the decoded
/// octets and RFC 8621 section 4.6 forbids giving it on create. An encoding
/// the server may not have decoded is refused.
///
/// A single-part draft's leaf is the message root, whose header fields are
/// the message's own: only its `Content-*` fields belong to the part, and
/// copying the rest would state From, Subject and the like twice (RFC 8621
/// section 4.6 forbids that) beside the Email-level properties.
///
/// `superseded_cid` leaves out the Content-ID, for a part kept only for its
/// Content-Location after an added part took over its Content-ID: two parts
/// answering one `cid:` reference would let the old bytes win.
fn carry(
    part: &EmailBodyPart,
    is_root: bool,
    superseded_cid: bool,
) -> Result<EmailBodyPart, &'static str> {
    let blob = part.blob_id().ok_or("a stored body part has no blob")?;
    let headers = part
        .headers()
        .ok_or("the server did not return a stored body part's header fields")?;
    for header in headers {
        if header
            .name()
            .eq_ignore_ascii_case("content-transfer-encoding")
            && !KNOWN_TRANSFER_ENCODINGS
                .iter()
                .any(|known| known.eq_ignore_ascii_case(header.value().trim()))
        {
            return Err(
                "a stored body part has a transfer encoding the server may not have decoded",
            );
        }
    }
    let carried = raw_header_groups(headers.iter().filter(|header| {
        let name = header.name().to_ascii_lowercase();
        name != "content-transfer-encoding"
            && (!is_root || name.starts_with("content-"))
            && !(superseded_cid && name == "content-id")
    }));
    Ok(carried.into_iter().fold(
        EmailBodyPart::new().with_blob_id(blob.clone()),
        |part, (header, value)| part.with_header(header, value),
    ))
}

/// The normalized form of a Content-ID: no surrounding whitespace or angle
/// brackets. The one normalizer shared by the plan (duplicate and takeover
/// checks) and the uploader (the outgoing part), so the two cannot disagree
/// about which stored part a new one supersedes.
pub(super) fn bare_cid(cid: &str) -> String {
    cid.trim()
        .trim_matches(|c| c == '<' || c == '>')
        .to_string()
}

/// The Content-IDs the caller's inline attachments will carry, normalized,
/// known before any upload.
pub(super) fn inline_content_ids(inline: &[bifrost_types::AttachmentInline]) -> Vec<String> {
    inline
        .iter()
        .filter_map(|attachment| attachment.content_id.as_deref())
        .map(bare_cid)
        .filter(|cid| !cid.is_empty())
        .collect()
}

/// The stored parts of a draft its editor can remove by reference: the
/// classifier's attachments, provided every part in the whole tree has a
/// part id where a leaf needs one and no id occurs twice (a multipart node
/// carrying an id counts, so a malformed container cannot shadow an
/// attachment). Shared by hydration, which issues references only for these
/// parts, and by the edit, which resolves references against them, so a
/// reference exists exactly where the writer accepts it at that read.
pub(super) fn editable_occurrences(
    root: &EmailBodyPart,
) -> Result<Vec<&EmailBodyPart>, &'static str> {
    let stored = classify(root)?;
    let mut ids = Vec::new();
    let mut stack = vec![root];
    while let Some(part) = stack.pop() {
        match part.part_id() {
            Some(id) => {
                if ids.contains(&id) {
                    return Err("the stored draft names two of its parts with one part id");
                }
                ids.push(id);
            }
            None if is_leaf(part) => {
                return Err("the server did not identify every part of the stored draft");
            }
            None => {}
        }
        stack.extend(part.sub_parts().unwrap_or_default());
    }
    Ok(stored.attachments)
}

/// What a reference witnesses about the part it names: its blob id and its
/// header fields, in order, exactly as the server reported them. Two
/// identical images under different Content-Locations share a blob but not
/// headers, so a renumbered tree cannot pass one off as the other.
pub(super) fn witness(part: &EmailBodyPart) -> Option<(String, Vec<(String, String)>)> {
    let blob = part.blob_id()?.to_string();
    let headers = part
        .headers()?
        .iter()
        .map(|header| (header.name().to_string(), header.value().to_string()))
        .collect();
    Some((blob, headers))
}

/// A removal the caller asked for, as the edit sees it: the part id and the
/// witness the reference carried.
pub(super) struct Removal<'a> {
    pub(super) part: &'a str,
    pub(super) blob: &'a str,
    pub(super) headers: &'a [(String, String)],
}

/// Resolve every removal against the stored tree, or refuse the whole edit:
/// a part id given twice, naming no part, naming a part that is not a
/// removable attachment (a body leaf, a container), or naming a part whose
/// blob or headers differ from what the reference witnessed. Never a
/// fallback search for another occurrence.
pub(super) fn resolve_removals(
    root: &EmailBodyPart,
    removals: &[Removal<'_>],
) -> Result<Vec<String>, &'static str> {
    if removals.is_empty() {
        return Ok(Vec::new());
    }
    let editable = editable_occurrences(root)?;
    let mut resolved: Vec<String> = Vec::new();
    for removal in removals {
        if resolved.iter().any(|id| id == removal.part) {
            return Err("the edit names one stored part twice");
        }
        let Some(part) = find_part(root, removal.part) else {
            return Err("a removed part is no longer in the stored draft");
        };
        if !editable
            .iter()
            .any(|candidate| std::ptr::eq(*candidate, part))
        {
            return Err("a removed part is part of the draft's body, not an attachment");
        }
        match witness(part) {
            Some((blob, headers)) if blob == removal.blob && headers == removal.headers => {}
            _ => return Err("a removed part no longer matches the stored draft"),
        }
        resolved.push(removal.part.to_string());
    }
    Ok(resolved)
}

fn find_part<'a>(root: &'a EmailBodyPart, id: &str) -> Option<&'a EmailBodyPart> {
    let mut stack = vec![root];
    while let Some(part) = stack.pop() {
        if part.part_id() == Some(id) {
            return Some(part);
        }
        stack.extend(part.sub_parts().unwrap_or_default());
    }
    None
}

/// What a body edit asks for, everything known before any upload. `text`
/// and `html` follow `DraftPatch`: `None` keeps the stored representation,
/// `Some(None)` removes it.
pub(super) struct BodyPlanRequest {
    pub(super) text: Option<Option<String>>,
    pub(super) html: Option<Option<String>>,
    /// `attachments_inline` was given: it is the full attachment list, so
    /// the stored attachments are replaced rather than kept.
    pub(super) replace_attachments: bool,
    /// The normalized Content-IDs of the caller's new inline attachments
    /// ([`inline_content_ids`]).
    pub(super) added_cids: Vec<String>,
    /// Part ids of stored parts to drop, from [`resolve_removals`].
    pub(super) removed: Vec<String>,
}

/// A rebuilt body whose stored side is settled and checked: only the
/// caller's uploaded parts are still to come. Built before any write, so
/// every refusal the stored draft can cause precedes the staging cleanup
/// and the uploads; [`BodyPlan::finish`] cannot fail.
#[derive(Debug)]
pub(super) struct BodyPlan {
    core: EmailBodyPart,
    values: HashMap<String, EmailBodyValue>,
    carried: Vec<EmailBodyPart>,
    /// The kept body is one leaf whose own non-Content fields would be lost
    /// at the root, so it needs a wrapper if nothing ends up beside it.
    wrap_when_alone: bool,
}

impl BodyPlan {
    /// The final body: the carried stored attachments, then `added`.
    pub(super) fn finish(self, added: Vec<EmailBodyPart>) -> BodyEdit {
        let mut attachments = self.carried;
        attachments.extend(added);
        let structure = if attachments.is_empty() {
            if self.wrap_when_alone {
                EmailBodyPart::new()
                    .with_content_type("multipart/mixed")
                    .with_sub_part(self.core)
            } else {
                self.core
            }
        } else {
            attachments.into_iter().fold(
                EmailBodyPart::new()
                    .with_content_type("multipart/mixed")
                    .with_sub_part(self.core),
                EmailBodyPart::with_sub_part,
            )
        };
        BodyEdit {
            structure,
            values: self.values,
        }
    }
}

/// Plan the rebuilt body with the requested edits, or refuse.
pub(super) fn plan_body(
    root: &EmailBodyPart,
    request: BodyPlanRequest,
) -> Result<BodyPlan, &'static str> {
    let stored = classify(root)?;
    let mut values = HashMap::new();

    let mut added_cids: Vec<&String> = Vec::new();
    for cid in &request.added_cids {
        if added_cids.contains(&cid) {
            return Err("two new attachments claim the same Content-ID");
        }
        added_cids.push(cid);
    }

    // Explicit removals go first: a stored part the caller named by
    // reference is dropped, and the rules below apply to what remains.
    //
    // A full attachment list (`replace_attachments`) decides the visible
    // attachments: a stored part with an attachment disposition, or with no
    // name a body could use, follows it and is dropped. A named inline
    // resource (a Content-ID or Content-Location, no attachment disposition)
    // is kept whatever the list says: no reading of the HTML, or of the
    // stylesheets it loads, can prove it unused, and an enterprise user who
    // edited the attachments expects the body they did not touch to keep its
    // images. An Outlook user who deleted an image from the body expects it
    // not sent, so the caller removes one by naming the stored occurrence
    // (`DraftEdit::remove_parts`, the `partId` bound to this Email and
    // witnessed by its blob and headers). A content key (blob id plus
    // Content-ID) would not do: identical bytes share a blob id on
    // content-addressed servers, and location-only copies have no Content-ID
    // at all, so it would refuse or remove the wrong copy. The other
    // exception is a new part with the same Content-ID, which takes over
    // that name. The stored part then goes, or stays under its
    // Content-Location alone when it has one, so exactly one part answers
    // each `cid:` reference.
    let mut attachments = Vec::new();
    for part in &stored.attachments {
        if part
            .part_id()
            .is_some_and(|id| request.removed.iter().any(|removed| removed == id))
        {
            continue;
        }
        // Only a full list supersedes: an additive edit carries uploaded
        // handles, which never name a Content-ID.
        let superseded = request.replace_attachments
            && part
                .content_id()
                .is_some_and(|cid| added_cids.contains(&&bare_cid(cid)));
        let keep = if superseded {
            has_location(part)
        } else if request.replace_attachments {
            !is_attachment_disposition(part) && (part.content_id().is_some() || has_location(part))
        } else {
            true
        };
        if keep {
            attachments.push(carry(part, false, superseded)?);
        }
    }

    // A lone leaf with nothing beside it becomes the new message root. The
    // stored root leaf's non-Content fields are the message's and are left
    // out of the part. A nested leaf's own non-Content fields would restate
    // or contradict the message's at the root, and dropping them loses them,
    // so such a leaf keeps a one-child `multipart/mixed` around it instead.
    let keeps_plain = match &request.text {
        None => stored.plain.is_some(),
        Some(text) => text.is_some(),
    };
    let keeps_html = match &request.html {
        None => stored.html.is_some(),
        Some(html) => html.is_some(),
    };
    let as_root = |part: &EmailBodyPart| std::ptr::eq(part, root);
    let has_own_fields = |part: &EmailBodyPart| {
        !as_root(part)
            && part
                .headers()
                .unwrap_or_default()
                .iter()
                .any(|header| !header.name().to_ascii_lowercase().starts_with("content-"))
    };
    // Whether nothing ends up beside the body is known only once the
    // caller's uploads are in: `finish` decides.
    let wrap_when_alone = keeps_plain != keeps_html
        && [
            (request.text.is_none(), stored.plain),
            (request.html.is_none(), stored.html),
        ]
        .into_iter()
        .any(|(carried, part)| carried && part.is_some_and(has_own_fields));

    let plain = match request.text {
        None => stored
            .plain
            .map(|part| carry(part, as_root(part), false))
            .transpose()?,
        Some(None) => None,
        Some(Some(text)) => Some(super::body::text_leaf(
            "text",
            "text/plain",
            text,
            &mut values,
        )),
    };
    let html = match request.html {
        None => stored
            .html
            .map(|part| carry(part, as_root(part), false))
            .transpose()?,
        Some(None) => None,
        Some(Some(html)) => Some(super::body::text_leaf(
            "html",
            "text/html",
            html,
            &mut values,
        )),
    };

    let core = match (plain, html) {
        (Some(plain), Some(html)) => EmailBodyPart::new()
            .with_content_type("multipart/alternative")
            .with_sub_part(plain)
            .with_sub_part(html),
        (Some(only), None) | (None, Some(only)) => only,
        (None, None) => super::body::text_leaf("text", "text/plain", String::new(), &mut values),
    };
    Ok(BodyPlan {
        core,
        values,
        carried: attachments,
        wrap_when_alone,
    })
}

/// The whole-part shape the pure tests drive: the added parts given whole.
#[cfg(test)]
pub(super) struct BodyRequest {
    pub(super) text: Option<Option<String>>,
    pub(super) html: Option<Option<String>>,
    pub(super) replace_attachments: bool,
    pub(super) added: Vec<EmailBodyPart>,
}

/// Plan and finish in one step, deriving the added Content-IDs from the
/// added parts the way the writer derives them from the inline list.
#[cfg(test)]
pub(super) fn edit_body(
    root: &EmailBodyPart,
    request: BodyRequest,
) -> Result<BodyEdit, &'static str> {
    edit_body_removing(root, request, Vec::new())
}

#[cfg(test)]
pub(super) fn edit_body_removing(
    root: &EmailBodyPart,
    request: BodyRequest,
    removed: Vec<String>,
) -> Result<BodyEdit, &'static str> {
    let added_cids = request
        .added
        .iter()
        .filter_map(EmailBodyPart::content_id)
        .map(bare_cid)
        .filter(|cid| !cid.is_empty())
        .collect();
    let plan = plan_body(
        root,
        BodyPlanRequest {
            text: request.text,
            html: request.html,
            replace_attachments: request.replace_attachments,
            added_cids,
            removed,
        },
    )?;
    Ok(plan.finish(request.added))
}

#[cfg(test)]
#[path = "draft_edit_tests.rs"]
mod tests;

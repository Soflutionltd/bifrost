//! Shared RFC 5322 / MIME assembler for the send and draft paths.
//!
//! This is the single message serializer the protocol crates compose
//! through. It operates entirely in [`Address`](bifrost_types::compose::Address)
//! space - no protocol-specific mailbox type is constructed here - so
//! every account crate (Google, IMAP, and any future SMTP-backed
//! provider) shares one body-building path instead of maintaining a
//! divergent hand-rolled serializer each.
//!
//! It emits:
//! - a `Date` header in UTC (always on the send path),
//! - text-only, html-only, or `multipart/alternative` body entities,
//! - a `multipart/mixed` wrapper when inline attachments are present,
//! - `Content-Disposition: inline` / `attachment` per
//!   [`AttachmentInline::inline`],
//! - RFC 2047 encoded-word display names and subjects,
//! - a deterministic, controlled-domain `Message-ID` (the sender's
//!   domain, never a leaked machine hostname).
//!
//! The result is the raw RFC 5322 octets plus a [`SubmissionEnvelope`]
//! (reverse path + recipient set, still in `Address` space). The narrow
//! `Address -> protocol envelope` conversion is the consuming crate's
//! responsibility at its own transport boundary.

#[cfg(test)]
use base64::Engine;
#[cfg(test)]
use base64::engine::general_purpose::STANDARD;

use crate::entity::{
    EncodingInput, EntityBody, MediaTypeEncodings, MimeEntity, OutboundEncoding,
    canonicalize_text_crlf, choose_encoding, contains_delimiter, encode_payload, encoding_fits,
    mint_boundary, terminate_root, write_entity,
};
use crate::media_type::MediaType;
#[cfg(test)]
use crate::writer::{ENCODED_WORD_MAX, encode_header_value, encode_phrase};
use crate::writer::{HeaderValue, is_atext, write_header};

use bifrost_types::compose::{Address, AttachmentInline, SendRequest};
use bifrost_types::error::{
    AccountError, AccountErrorBuilder, AccountOperation, DiagnosticText, PrimaryCause, RequestCause,
};

use std::borrow::Cow;

/// Bifrost's own reverse-path / recipient pair, in `Address` space.
///
/// Distinct from any protocol `Envelope`: the consuming crate converts
/// the bare addr-specs here into its transport's envelope at the send
/// boundary. The `from` reverse path is the resolved sender, or `None` for
/// the null reverse path (`MAIL FROM:<>`) a read receipt is sent with; the
/// `recipients` set is `to` union `cc` union `bcc`.
#[derive(Debug, Clone)]
pub struct SubmissionEnvelope {
    /// MAIL FROM reverse path; `None` is the null reverse path.
    pub from: Option<Address>,
    /// RCPT TO recipient set (`to` + `cc` + `bcc`, in that order).
    pub recipients: Vec<Address>,
}

/// Outcome of serializing a [`SendRequest`].
#[derive(Debug, Clone)]
pub struct RenderedMessage {
    /// Reverse path + recipient set for the transport envelope.
    pub envelope: SubmissionEnvelope,
    /// The serialized RFC 5322 octets for transmission. The `Bcc:` header
    /// is omitted so blind recipients are never disclosed on the wire.
    pub raw: Vec<u8>,
    /// The serialized RFC 5322 octets for the sender's own Sent-folder
    /// copy. Identical to [`raw`](Self::raw) except it retains the `Bcc:`
    /// header: the sender's Sent copy is their record of who was blind
    /// copied, so it keeps the blind-recipient list that the transmitted
    /// body drops. `None` when the request carries no Bcc recipients (then
    /// the two bodies would be identical and the caller reuses `raw`).
    pub sent_copy: Option<Vec<u8>>,
    /// The `Message-ID` value (without angle brackets) emitted in the
    /// message headers. Callers use this as a stable fallback id when no
    /// server-side id is available.
    pub message_id: String,
}

/// Serialize a [`SendRequest`] into RFC 5322 octets plus the submission
/// envelope.
///
/// Resolves `from` from `request.from` or `default_from`, validates that
/// at least one recipient is present, rejects uploaded-attachment handles
/// (those belong to the cloud-attachment lane), and emits a
/// controlled-domain `Message-ID`.
///
/// `request.scheduled` and `request.send_as` are **not** consumed here:
/// they are routing/timing dimensions (the API path and the delivery
/// time), not body content. Each consumer validates and applies them
/// against its own transport before calling this assembler - by the time
/// a `SendRequest` reaches here those fields have already been honored or
/// rejected (`validate_scheduled`, the `send_as` capability gate). This
/// serializer deliberately ignores them rather than silently dropping a
/// schedule/send-as the caller forgot to act on.
///
/// # Errors
///
/// - `Unsupported(AttachmentUpload)` when `attachments_uploaded` is
///   non-empty.
/// - `Request(Malformed)` when `to`, `cc`, and `bcc` are all empty.
/// - `Request(InvalidArgument)` naming `origination_date` when the
///   requested `Date` instant is out of range (see
///   [`SendRequest::resolve_origination_date`]).
/// - `Request(InvalidArgument)` naming `message_id` when
///   `request.message_id` is not one `left@right` id (see
///   [`bifrost_types::message_id::validate_message_id`]). A valid one is
///   emitted verbatim in place of a minted id.
pub fn send_request_to_rfc5322(
    request: &SendRequest,
    default_from: &Address,
) -> Result<RenderedMessage, AccountError> {
    if !request.attachments_uploaded.is_empty() {
        return Err(unsupported(AccountOperation::AttachmentUpload));
    }
    request.validate_recipients(bifrost_types::Protocol::Unknown)?;
    // The caller's origination date (when the user pressed Send) or now.
    // One instant for both bodies, so the transmitted message and the Sent
    // copy carry the identical `Date:`.
    let date = request.resolve_origination_date(bifrost_types::Protocol::Unknown)?;

    let from = request.from.clone().unwrap_or_else(|| default_from.clone());
    // A caller-chosen id is written verbatim (one bracket pair), so a
    // journaling sender can later find exactly this message; otherwise mint.
    let message_id = bifrost_types::message_id::validate_message_id(
        request.message_id.as_deref(),
        bifrost_types::Protocol::Unknown,
        AccountOperation::Send,
    )?
    .map_or_else(
        || generate_message_id(&[&from, default_from]),
        str::to_owned,
    );

    let mut composed = ComposedMessage {
        date: Some(date),
        from: Some(&from),
        to: &request.to,
        cc: &request.cc,
        bcc: &request.bcc,
        reply_to: &request.reply_to,
        subject: request.subject.as_deref(),
        body_text: request.body_text.as_deref(),
        body_html: request.body_html.as_deref(),
        attachments_inline: &request.attachments_inline,
        in_reply_to: request.in_reply_to.as_deref(),
        references: &request.references,
        message_id: Some(&message_id),
        include_bcc_header: false,
        // Read-receipt request targets the resolved sender (the party who
        // wants the disposition notification). `None` when unset so the
        // header is absent by default.
        disposition_notification_to: request.request_read_receipt.then_some(&from),
    };

    // The transmitted body drops `Bcc:` so blind recipients are never
    // disclosed on the wire. The sender's own Sent copy retains it: it is
    // the sender's record of who was blind copied. Only render the second
    // variant when there is actually a Bcc to preserve.
    // One prepared entity serves both bodies, so they share boundaries and
    // encodings and differ only in their header block.
    let entity = build_entity(&composed)?;
    let raw = serialize(&render_headers(&composed)?, &entity);
    let sent_copy = if request.bcc.is_empty() {
        None
    } else {
        composed.include_bcc_header = true;
        Some(serialize(&render_headers(&composed)?, &entity))
    };

    let mut recipients =
        Vec::with_capacity(request.to.len() + request.cc.len() + request.bcc.len());
    recipients.extend(request.to.iter().cloned());
    recipients.extend(request.cc.iter().cloned());
    recipients.extend(request.bcc.iter().cloned());

    Ok(RenderedMessage {
        envelope: SubmissionEnvelope {
            from: Some(from),
            recipients,
        },
        raw,
        sent_copy,
        message_id,
    })
}

/// Borrowed field set the renderer consumes. Protocol crates that hold
/// their own composition struct (e.g. Google's `MailDocument`) build one
/// of these to share the body-building path.
pub struct ComposedMessage<'a> {
    /// `Date` header (RFC 5322 section 3.6.1), emitted first and rendered
    /// in UTC to whole seconds. Every message this renderer serializes for
    /// transmission carries one: the send path always sets it, to
    /// `SendRequest::origination_date` when given. JMAP and Graph do not
    /// render through here; their servers write the header. `None` is for provider-managed
    /// draft serialization only (the Google draft path), which preserves
    /// what that provider received before this field existed.
    pub date: Option<jiff::Timestamp>,
    /// `From` header. `None` omits the header (a draft without a resolved
    /// sender); the send path always supplies one.
    pub from: Option<&'a Address>,
    pub to: &'a [Address],
    pub cc: &'a [Address],
    pub bcc: &'a [Address],
    pub reply_to: &'a [Address],
    pub subject: Option<&'a str>,
    pub body_text: Option<&'a str>,
    pub body_html: Option<&'a str>,
    pub attachments_inline: &'a [AttachmentInline],
    pub in_reply_to: Option<&'a str>,
    pub references: &'a [String],
    /// `Message-ID` to emit, without angle brackets. `None` omits the
    /// header (e.g. a draft serializer that does not mint one).
    pub message_id: Option<&'a str>,
    /// Emit a `Bcc:` header in the body. Submission strips Bcc, so the
    /// send path leaves this `false`; the draft path sets it `true` so a
    /// saved draft preserves the blind-recipient list.
    pub include_bcc_header: bool,
    /// `Disposition-Notification-To` target (RFC 8098). `Some(addr)`
    /// emits the header so the recipient's MUA is asked to confirm
    /// display; the send path sets this to the resolved `from` address
    /// when `SendRequest::request_read_receipt` is set. `None` omits the
    /// header (the default, and the draft path which carries no
    /// read-receipt request).
    pub disposition_notification_to: Option<&'a Address>,
}

/// Render the message headers and MIME body into raw RFC 5322 octets.
///
/// This performs no recipient validation: it serializes whatever fields
/// it is given. Callers that need the "at least one recipient" guard
/// (the send path) check before calling.
///
/// # Errors
///
/// `Request(Malformed)` when [`ComposedMessage::date`] lies outside the
/// years RFC 5322 can express (see [`format_rfc5322_date`]), or an
/// indivisible structured header token cannot fit the 998-octet line limit.
pub fn render_rfc5322(msg: &ComposedMessage<'_>) -> Result<Vec<u8>, AccountError> {
    let headers = render_headers(msg)?;
    Ok(serialize(&headers, &build_entity(msg)?))
}

/// Message header block followed by the shared entity serializer and the
/// shared line-oriented root termination. A final CRLF is added only after
/// a multipart close delimiter or a base64 payload, where it is wire framing
/// and never decoded content (text payloads already end in CRLF, see
/// `text_entity`). This renderer never emits a `binary` root.
fn serialize(headers: &[String], entity: &RenderEntity) -> Vec<u8> {
    let mut out = Vec::new();
    for header in headers {
        out.extend_from_slice(header.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    write_entity(entity, &mut out);
    terminate_root(&mut out);
    out
}

fn render_headers(msg: &ComposedMessage<'_>) -> Result<Vec<String>, AccountError> {
    let mut headers = Vec::new();
    if let Some(date) = msg.date {
        headers.push(format!("Date: {}", format_rfc5322_date(date)?));
    }
    if let Some(from) = msg.from {
        push_address_header(&mut headers, "From", std::slice::from_ref(from))?;
    }
    push_address_header(&mut headers, "To", msg.to)?;
    push_address_header(&mut headers, "Cc", msg.cc)?;
    if msg.include_bcc_header {
        push_address_header(&mut headers, "Bcc", msg.bcc)?;
    } else if msg.to.is_empty() && msg.cc.is_empty() {
        // Bcc-only transmitted copy: the wire body drops `Bcc:`, leaving
        // no destination header at all. RFC 5322 §3.6.3 permits a group
        // with an empty member list as the address-header placeholder;
        // emitting `To: undisclosed-recipients:;` keeps strict MTAs that
        // reject a header-less destination from balking, without
        // disclosing the blind recipients.
        headers.push("To: undisclosed-recipients:;".to_string());
    }
    push_address_header(&mut headers, "Reply-To", msg.reply_to)?;
    if let Some(notify) = msg.disposition_notification_to {
        push_address_header(
            &mut headers,
            "Disposition-Notification-To",
            std::slice::from_ref(notify),
        )?;
    }
    if let Some(subject) = msg.subject {
        headers.push(write_header("Subject", HeaderValue::Unstructured(subject))?);
    }
    if let Some(in_reply_to) = msg.in_reply_to {
        headers.push(write_header(
            "In-Reply-To",
            HeaderValue::MessageIds(in_reply_to),
        )?);
    }
    if !msg.references.is_empty() {
        // The join erases entry boundaries, so an entry holding whitespace
        // (CR and LF included, which the writer would turn into spaces) would
        // read back as several ids. Provider boundaries refuse it first with
        // their operation; this is the backstop for direct renderer callers.
        if let Some(fault) = msg
            .references
            .iter()
            .find_map(|entry| bifrost_types::message_id::reference_entry_fault(entry))
        {
            return Err(malformed(fault));
        }
        // Every entry goes out as exactly one `<id>`: the reader extracts only
        // bracketed ids (`HeaderMap::message_ids`), so an entry given bare
        // (`a@b`, which the shared rule accepts) would vanish on read-back.
        let references = msg
            .references
            .iter()
            .map(|entry| format!("<{}>", bifrost_types::message_id::reference_id(entry)))
            .collect::<Vec<_>>()
            .join(" ");
        headers.push(write_header(
            "References",
            HeaderValue::MessageIds(&references),
        )?);
    }
    if let Some(message_id) = msg.message_id {
        headers.push(write_header(
            "Message-ID",
            HeaderValue::MessageIds(&format!("<{message_id}>")),
        )?);
    }
    headers.push("MIME-Version: 1.0".to_string());
    Ok(headers)
}

/// Format an instant as an RFC 5322 `date-time` in UTC, whole seconds:
/// `Tue, 15 Nov 1994 08:12:31 +0000`.
///
/// UTC rather than the host's local offset: the machine's zone need not be
/// the author's, and a local offset discloses it. The offset is printed as
/// `+0000` (UTC known) rather than the `-0000` RFC 5322 section 3.3
/// reserves for "local zone unknown".
///
/// # Errors
///
/// `Request(Malformed)` when the year falls outside `1900..=9999`: RFC 5322
/// requires a year of at least 1900 and four digits.
pub fn format_rfc5322_date(date: jiff::Timestamp) -> Result<String, AccountError> {
    let zoned = date.to_zoned_datetime(jiff::tz::TimeZone::UTC);
    if !(1900..=9999).contains(&zoned.year()) {
        return Err(malformed(
            "Date year outside the RFC 5322 range 1900..=9999",
        ));
    }
    jiff::fmt::rfc2822::DateTimePrinter::new()
        .zoned_datetime_to_string(&zoned)
        .map_err(|_| malformed("Date not representable as RFC 5322 date-time"))
}

/// A prepared entity for the shared serializer: header fields (each ending
/// in CRLF) and an encoded payload or a multipart whose boundary has already
/// been cleared against its children.
struct RenderEntity {
    header_fields: String,
    body: RenderBody,
    /// A multipart declared `8bit` because a descendant's header section is
    /// not ASCII. Leaf payloads are never 8bit here.
    widened: bool,
}

impl RenderEntity {
    /// Whether this entity's serialized octets, header section included,
    /// hold anything outside 7bit, so its parent's body is 8bit.
    fn is_8bit(&self) -> bool {
        self.widened || !self.header_fields.is_ascii()
    }
}

enum RenderBody {
    Leaf(Vec<u8>),
    Multipart {
        boundary: String,
        children: Vec<RenderEntity>,
    },
}

impl MimeEntity for RenderEntity {
    fn write_header_fields(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self.header_fields.as_bytes());
    }

    fn body(&self) -> EntityBody<'_, Self> {
        match &self.body {
            RenderBody::Leaf(payload) => EntityBody::Encoded(payload),
            RenderBody::Multipart { boundary, children } => EntityBody::Multipart {
                boundary: boundary.into(),
                children,
            },
        }
    }
}

fn build_entity(msg: &ComposedMessage<'_>) -> Result<RenderEntity, AccountError> {
    if msg.attachments_inline.is_empty() {
        return Ok(body_entity(msg));
    }
    let mut children = vec![body_entity(msg)];
    for attachment in msg.attachments_inline {
        children.push(attachment_entity(attachment)?);
    }
    Ok(multipart_entity("mixed", children))
}

fn body_entity(msg: &ComposedMessage<'_>) -> RenderEntity {
    match (msg.body_text, msg.body_html) {
        (Some(text), Some(html)) => multipart_entity(
            "alternative",
            vec![
                text_entity("text/plain", text),
                text_entity("text/html", html),
            ],
        ),
        (Some(text), None) => text_entity("text/plain", text),
        (None, Some(html)) => text_entity("text/html", html),
        (None, None) => text_entity("text/plain", ""),
    }
}

/// Mint the boundary after the children are prepared, re-rolling until no
/// child's serialized bytes hold a delimiter line for it. Text parts may be
/// 7bit or quoted-printable, so a collision is possible and is checked
/// rather than argued away.
fn multipart_entity(subtype: &str, children: Vec<RenderEntity>) -> RenderEntity {
    let mut boundary = mint_boundary();
    while children
        .iter()
        .any(|child| contains_delimiter(child, &boundary))
    {
        boundary = mint_boundary();
    }
    // A child's header section is octets of this body. The header writer
    // keeps an internationalized identifier (a UTF-8 Content-ID, RFC 6532)
    // raw, so such a child makes this body 8bit, and it is labeled so rather
    // than left implicitly 7bit (RFC 2045 section 6.4). The child's own
    // Content-Transfer-Encoding is unchanged: it describes its payload. The
    // alternative, refusing the identifier, would fail a forward of an
    // inline image whose sender gave it an internationalized cid, which a
    // user expects to go through; the raw header already makes the send
    // need SMTPUTF8, and RFC 6531 requires 8BITMIME of any server that
    // offers it, so the label costs the transport nothing more.
    let widened = children.iter().any(RenderEntity::is_8bit);
    let encoding = if widened {
        "Content-Transfer-Encoding: 8bit\r\n"
    } else {
        ""
    };
    RenderEntity {
        header_fields: format!(
            "Content-Type: multipart/{subtype}; boundary=\"{boundary}\"\r\n{encoding}"
        ),
        body: RenderBody::Multipart { boundary, children },
        widened,
    }
}

/// A text body is composed text, so its line endings are canonicalized to
/// CRLF (RFC 2045 section 6.8 canonical form) and a nonempty body ends in
/// CRLF, the way a composed message's last line does. Both happen BEFORE
/// encoding, so the decoded text is the same whichever encoding the shared
/// chooser picks (7bit, quoted-printable or base64; never 8bit, since these
/// composition paths have no negotiated 8BITMIME).
fn text_entity(mime: &str, body: &str) -> RenderEntity {
    let mut text = body.as_bytes().to_vec();
    canonicalize_text_crlf(&mut text);
    if !text.is_empty() && !text.ends_with(b"\r\n") {
        text.extend_from_slice(b"\r\n");
    }
    // Canonicalization only inserts ASCII CR, so the bytes stay UTF-8.
    let canonical = String::from_utf8(text).expect("CR insertion keeps UTF-8 valid");
    let encoding = choose_encoding(EncodingInput::Text(&canonical), false);
    RenderEntity {
        header_fields: format!(
            "Content-Type: {mime}; charset=UTF-8\r\nContent-Transfer-Encoding: {}\r\n",
            encoding.as_str()
        ),
        body: RenderBody::Leaf(encode_payload(canonical.as_bytes(), encoding)),
        widened: false,
    }
}

/// Attachments are opaque payload, never canonicalized, and encoded as
/// their media type permits (RFC 2045 section 6.4, RFC 2046 sections 5.1
/// and 5.2):
///
/// - A type that permits base64 (everything but the composite and 7bit-only
///   types below) is base64, as it always was.
/// - `multipart/*` and ordinary `message/*` (a forwarded `.eml` is
///   `message/rfc822`) permit only identity encodings; a 7bit-only type such
///   as `message/delivery-status` permits only 7bit. Their original bytes
///   are emitted as 7bit when they are already legal 7bit on the wire and
///   their MIME structure survives intact (see [`native_entity_sendable`]).
///   8bit is never chosen: a draft rendered here may later be submitted
///   through a relay without 8BITMIME, so payloads stay 7bit-clean (a raw
///   UTF-8 Content-ID widens the wrapper instead; see `multipart_entity`).
/// - Otherwise, and whenever the declared media type is refused by the
///   outbound grammar, lacks multipart framing metadata, or cannot be
///   written beside its `name`, the part is sent as
///   `application/octet-stream`, base64, filename kept. A user forwarding a
///   saved message expects the recipient to get the same file; refusing
///   the send, or labeling bytes as an encoding they are not, would not
///   deliver it.
fn attachment_entity(attachment: &AttachmentInline) -> Result<RenderEntity, AccountError> {
    let disposition = if attachment.inline {
        "inline"
    } else {
        "attachment"
    };
    let (declared, mut encoding) = attachment_encoding(&attachment.mime, &attachment.data);
    let content_type = |media_type: &str, declares_name: bool| {
        let name = [("name", attachment.filename.as_str())];
        write_header(
            "Content-Type",
            HeaderValue::Parameterized {
                value: media_type,
                parameters: if declares_name { &[] } else { &name },
            },
        )
    };
    // A declared parameter long enough that the added `name` pushes the
    // line past 998 octets is a type this renderer cannot emit: the file
    // still goes, as octet-stream, like any other unsendable type.
    let content_type = match content_type(&declared.spelled, declared.declares_name) {
        Ok(field) => field,
        Err(_) => {
            encoding = OutboundEncoding::Base64;
            content_type(OCTET_STREAM, false)?
        }
    };
    let disposition = write_header(
        "Content-Disposition",
        HeaderValue::Parameterized {
            value: disposition,
            parameters: &[("filename", &attachment.filename)],
        },
    )?;
    let content_id = match attachment.content_id.as_deref() {
        Some(id) if valid_content_id(id) => format!(
            "{}\r\n",
            write_header("Content-ID", HeaderValue::MessageIds(&format!("<{id}>")))?
        ),
        Some(_) => return Err(malformed("Invalid attachment Content-ID")),
        None => String::new(),
    };
    Ok(RenderEntity {
        header_fields: format!(
            "{content_type}\r\n{disposition}\r\n{content_id}Content-Transfer-Encoding: {}\r\n",
            encoding.as_str()
        ),
        body: RenderBody::Leaf(encode_payload(&attachment.data, encoding)),
        widened: false,
    })
}

const OCTET_STREAM: &str = "application/octet-stream";

/// The Content-Type an attachment goes out under.
struct DeclaredType {
    /// Canonical spelling, every declared parameter kept.
    spelled: String,
    /// Whether the declaration already carries a `name` family. That one is
    /// kept rather than replaced by the file name: in
    /// `message/external-body` it names the file to retrieve.
    declares_name: bool,
}

/// The media type to declare for an attachment, in canonical spelling, and
/// the encoding of its bytes (see [`attachment_entity`]). The declared type
/// goes through the shared outbound grammar, so a comment, a quoted
/// parameter or folding white space classifies by the essence a recipient
/// reads; a value that grammar refuses is not trusted to classify. A
/// `multipart/*` attachment must carry framing a reader can use (one plain
/// legal boundary that its bytes actually use), since the renderer cannot
/// frame opaque bytes itself.
fn attachment_encoding(declared: &str, data: &[u8]) -> (DeclaredType, OutboundEncoding) {
    let fallback = || {
        (
            DeclaredType {
                spelled: OCTET_STREAM.to_owned(),
                declares_name: false,
            },
            OutboundEncoding::Base64,
        )
    };
    let Ok(media_type) = MediaType::parse(declared) else {
        return fallback();
    };
    if media_type.type_() == "multipart" && media_type.multipart_boundary().is_err() {
        return fallback();
    }
    let spelled = DeclaredType {
        spelled: media_type.to_string(),
        declares_name: media_type.without_family("name") != media_type,
    };
    let encodings = MediaTypeEncodings::for_media_type(media_type.type_(), media_type.subtype());
    if encodings.allows(OutboundEncoding::Base64) {
        (spelled, OutboundEncoding::Base64)
    } else if encodings.allows(OutboundEncoding::SevenBit)
        && encoding_fits(EncodingInput::Bytes(data), OutboundEncoding::SevenBit)
        && native_entity_sendable(&spelled.spelled, data)
    {
        (spelled, OutboundEncoding::SevenBit)
    } else {
        fallback()
    }
}

/// Depth an attachment is checked at. Attachments sit one level down, under
/// the `multipart/mixed` root; the reserve keeps a future wrapper (related,
/// alternative) from pushing an attachment that cleared here past the DATA
/// gate's depth bound.
const ATTACHMENT_DEPTH: usize = 3;

/// Whether a composite attachment's own bytes, under its declared type and
/// 7bit, form an entity whose MIME structure survives intact. The renderer
/// sends such bytes natively so the recipient can still open a forwarded
/// message inline or verify an attached `multipart/signed`; bytes whose
/// structure a conforming receiver would read as empty, split differently,
/// or that the DATA gate would refuse (a nested `binary` declaration) go as
/// an `application/octet-stream` file instead, so the user's file still
/// arrives. The walk is the shared one in `wire`, beside the DATA gate's own
/// scan, so the renderer promises nothing that gate does not hold.
fn native_entity_sendable(declared: &str, data: &[u8]) -> bool {
    let mut entity =
        format!("Content-Type: {declared}\r\nContent-Transfer-Encoding: 7bit\r\n\r\n").into_bytes();
    entity.extend_from_slice(data);
    crate::wire::opaque_entity_sendable(&entity, ATTACHMENT_DEPTH)
}

fn push_address_header(
    headers: &mut Vec<String>,
    name: &str,
    addresses: &[Address],
) -> Result<(), AccountError> {
    if !addresses.is_empty() {
        headers.push(write_header(name, HeaderValue::Addresses(addresses))?);
    }
    Ok(())
}

/// Mint a fresh `Message-ID` value (without angle brackets) for composed
/// or raw submissions. Never derives from a machine hostname, so the value
/// can safely surface to the consumer as a stable id.
///
/// The right-hand side is the domain of the first of `candidates` (in
/// preference order: the author, then the account default) that parses as
/// one addr-spec with a usable [`message_id_domain`]; with none,
/// `localhost`. The left-hand side is 128 bits from the operating
/// system's random source, so two clients minting under one shared-mailbox
/// domain, or under `localhost`, do not collide.
pub fn generate_message_id(candidates: &[&Address]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let domain = candidates
        .iter()
        .find_map(|candidate| {
            crate::parse_addr_spec(&candidate.address)
                .and_then(|spec| message_id_domain(spec.domain))
        })
        .unwrap_or(Cow::Borrowed("localhost"));
    let mut random = [0_u8; 16];
    getrandom::fill(&mut random).expect("operating system random source is unavailable");
    let mut id = String::with_capacity(8 + random.len() * 2 + 1 + domain.len());
    id.push_str("bifrost.");
    for byte in random {
        id.push(char::from(HEX[usize::from(byte >> 4)]));
        id.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    id.push('@');
    id.push_str(&domain);
    id
}

/// Return the ASCII dot-atom spelling of a domain for a minted `Message-ID`.
/// ASCII dot-atoms are borrowed unchanged. An internationalized domain
/// uses its IDNA A-label spelling if decoding it reproduces the input exactly.
/// This preserves the selected mailbox's identity in a relay-safe identifier.
/// [`generate_message_id`] walks its candidates to `localhost`. The SMTP
/// builder falls back to `localhost` for an unusable author domain and
/// refuses an unusable explicit override.
#[must_use]
pub fn message_id_domain(domain: &str) -> Option<Cow<'_, str>> {
    if domain.is_ascii() {
        return is_dot_atom_text(domain).then_some(Cow::Borrowed(domain));
    }

    let ascii = idna::domain_to_ascii(domain).ok()?;
    if !is_dot_atom_text(&ascii) {
        return None;
    }
    // IDNA also maps case, separators and ignored characters. A user who
    // selected this author expects its own domain in the correlation header.
    let (decoded, status) = idna::domain_to_unicode(&ascii);
    status.ok()?;
    (decoded == domain).then_some(Cow::Owned(ascii))
}

/// RFC 5322 `dot-atom-text`: non-empty `atext` runs joined by single dots.
fn is_dot_atom_text(value: &str) -> bool {
    dot_atom_text_matches(value, is_atext)
}

fn dot_atom_text_matches(value: &str, is_atom_byte: impl Fn(u8) -> bool) -> bool {
    !value.is_empty()
        && value
            .split('.')
            .all(|label| !label.is_empty() && label.bytes().all(&is_atom_byte))
}

fn valid_content_id(id: &str) -> bool {
    // RFC 5322 msg-id with RFC 6532 UTF-8 extensions. Keep a single legacy
    // dot-atom as written so forwarded inline images retain their cid: links.
    let dot_atom = |value| dot_atom_text_matches(value, |byte| !byte.is_ascii() || is_atext(byte));
    let Some((left, right)) = id.split_once('@') else {
        return dot_atom(id);
    };
    dot_atom(left)
        && (dot_atom(right)
            || right
                .strip_prefix('[')
                .and_then(|literal| literal.strip_suffix(']'))
                .is_some_and(|literal| {
                    literal
                        .bytes()
                        .all(|byte| !byte.is_ascii() || matches!(byte, 33..=90 | 94..=126))
                }))
}

fn unsupported(operation: AccountOperation) -> AccountError {
    // Rendering has no account identity. The consuming account stamps its
    // protocol at the boundary, just as it does for malformed render inputs.
    AccountError::unsupported(operation, bifrost_types::Protocol::Unknown)
}

// Provider-neutral: this assembler is shared (IMAP today, any future
// SMTP-backed provider tomorrow), so it must not assert a protocol. The
// operation is `Send` because `send_request_to_rfc5322` is the send path;
// the consuming crate stamps its protocol via the account-boundary
// context as the error propagates.
pub(crate) fn malformed(detail: &str) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
        detail: DiagnosticText::support_only(detail),
    }))
    .operation(AccountOperation::Send)
    .try_build()
    .expect("valid account error classification")
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    /// `SendRequest` is `#[non_exhaustive]`, so tests outside bifrost-types
    /// build it by mutating a default.
    fn send_request(fill: impl FnOnce(&mut SendRequest)) -> SendRequest {
        let mut request = SendRequest::default();
        fill(&mut request);
        request
    }

    fn addr(name: Option<&str>, address: &str) -> Address {
        Address {
            name: name.map(ToOwned::to_owned),
            address: address.to_owned(),
        }
    }

    #[test]
    fn send_request_builds_multipart_mixed_with_alternative() {
        let request = send_request(|r| {
            r.to = vec![addr(Some("Hei There"), "hei@example.com")];
            r.subject = Some("Happy new year".to_owned());
            r.body_text = Some("plain body".to_owned());
            r.body_html = Some("<p>html body</p>".to_owned());
            r.attachments_inline = vec![AttachmentInline {
                filename: "a.txt".to_owned(),
                mime: "text/plain".to_owned(),
                data: Bytes::from_static(b"hello"),
                inline: false,
                content_id: None,
            }];
        });
        let default_from = addr(None, "me@sender.test");
        let rendered = send_request_to_rfc5322(&request, &default_from).expect("renders");
        let raw = String::from_utf8(rendered.raw).expect("utf8");

        assert!(raw.contains("Content-Type: multipart/mixed;"));
        assert!(raw.contains("Content-Type: multipart/alternative;"));
        assert!(raw.contains("Content-Disposition: attachment; filename=\"a.txt\""));
        // From defaults to default_from when request.from is None.
        assert!(raw.contains("From: me@sender.test"));
        // Atom-shaped ASCII display name is emitted bare (no quoting), to
        // match the bifrost-smtp builder and avoid DKIM-breaking relay
        // rewrites of a quoted-string phrase.
        assert!(raw.contains("To: Hei There <hei@example.com>"));
        // Message-ID domain is the sender's domain, never a hostname.
        assert!(rendered.message_id.ends_with("@sender.test"));
        assert!(raw.contains(&format!("Message-ID: <{}>", rendered.message_id)));
        // No Bcc header on the send path.
        assert!(!raw.contains("Bcc:"));
    }

    #[test]
    fn a_caller_message_id_is_written_verbatim_into_both_bodies() {
        let default_from = addr(None, "me@sender.test");
        for given in ["journal.42@client.test", "<journal.42@client.test>"] {
            let request = send_request(|r| {
                r.to = vec![addr(None, "a@example.com")];
                r.bcc = vec![addr(None, "b@example.com")];
                r.message_id = Some(given.to_owned());
            });
            let rendered = send_request_to_rfc5322(&request, &default_from).expect("renders");
            assert_eq!(rendered.message_id, "journal.42@client.test");
            for body in [&rendered.raw, rendered.sent_copy.as_ref().unwrap()] {
                let headers = crate::split_header_block(body).header;
                assert_eq!(
                    crate::HeaderMap::parse(headers).message_ids("message-id"),
                    ["journal.42@client.test"]
                );
            }
        }
        let request = send_request(|r| {
            r.to = vec![addr(None, "a@example.com")];
            r.message_id = Some("no-at-sign".to_owned());
        });
        let err = send_request_to_rfc5322(&request, &default_from).unwrap_err();
        assert_eq!(
            err.kind(),
            &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );
    }

    #[test]
    fn send_request_envelope_unions_recipients() {
        let request = send_request(|r| {
            r.to = vec![addr(None, "a@example.com")];
            r.cc = vec![addr(None, "b@example.com")];
            r.bcc = vec![addr(None, "c@example.com")];
            r.body_text = Some("hi".to_owned());
        });
        let rendered =
            send_request_to_rfc5322(&request, &addr(None, "me@sender.test")).expect("renders");
        let recipients: Vec<&str> = rendered
            .envelope
            .recipients
            .iter()
            .map(|a| a.address.as_str())
            .collect();
        assert_eq!(
            recipients,
            ["a@example.com", "b@example.com", "c@example.com"]
        );
        assert_eq!(
            rendered
                .envelope
                .from
                .as_ref()
                .map(|from| from.address.as_str()),
            Some("me@sender.test")
        );

        // The transmitted body strips Bcc; the sender's Sent copy retains
        // it as their record of who was blind copied.
        let wire = String::from_utf8(rendered.raw).expect("utf8");
        assert!(!wire.to_ascii_lowercase().contains("bcc:"));
        let sent =
            String::from_utf8(rendered.sent_copy.expect("bcc present -> sent copy")).expect("utf8");
        assert!(sent.contains("Bcc: c@example.com"));
    }

    #[test]
    fn send_request_without_bcc_has_no_separate_sent_copy() {
        let request = send_request(|r| {
            r.to = vec![addr(None, "a@example.com")];
            r.body_text = Some("hi".to_owned());
        });
        let rendered =
            send_request_to_rfc5322(&request, &addr(None, "me@sender.test")).expect("renders");
        // No Bcc -> the two bodies would be identical, so no separate copy.
        assert!(rendered.sent_copy.is_none());
    }

    #[test]
    fn send_request_rejects_uploaded_attachments() {
        let request = send_request(|r| {
            r.to = vec![addr(None, "a@example.com")];
            r.attachments_uploaded = vec![bifrost_types::compose::AttachmentHandle("h".to_owned())];
        });
        let err = send_request_to_rfc5322(&request, &addr(None, "me@sender.test"))
            .expect_err("uploaded handles rejected");
        assert_eq!(
            *err.kind(),
            bifrost_types::error::AccountErrorKind::Unsupported(AccountOperation::AttachmentUpload)
        );
    }

    #[test]
    fn send_request_requires_recipient() {
        let request = send_request(|r| {
            r.body_text = Some("hi".to_owned());
        });
        let err = send_request_to_rfc5322(&request, &addr(None, "me@sender.test"))
            .expect_err("no recipient");
        assert_eq!(
            *err.kind(),
            bifrost_types::error::AccountErrorKind::Request(
                bifrost_types::error::RequestErrorKind::Malformed
            )
        );
    }

    #[test]
    fn encode_phrase_atom_shaped_is_bare() {
        assert_eq!(encode_phrase("Jane Doe"), "Jane Doe");
        // atext specials are allowed bare; whitespace between atoms too.
        assert_eq!(encode_phrase("a-b_c'd"), "a-b_c'd");
    }

    #[test]
    fn encode_phrase_quotes_ascii_with_specials() {
        // '.' '(' ')' ',' ':' are not atext, so the phrase is quoted.
        assert_eq!(encode_phrase("Doe, Jane"), "\"Doe, Jane\"");
        assert_eq!(encode_phrase("a (b)"), "\"a (b)\"");
        // Embedded quotes and backslashes are escaped, never left to break
        // out of the quoted string.
        assert_eq!(encode_phrase("a\"b"), "\"a\\\"b\"");
        assert_eq!(encode_phrase("a\\b"), "\"a\\\\b\"");
    }

    #[test]
    fn encode_phrase_non_ascii_uses_encoded_words() {
        let encoded = encode_phrase("Café");
        assert!(encoded.starts_with("=?UTF-8?B?"));
        assert!(encoded.ends_with("?="));
    }

    #[test]
    fn encoded_word_respects_75_octet_cap() {
        // A long non-ASCII subject must split into multiple encoded-words,
        // each <= 75 octets, never one unbounded blob.
        let subject = "é".repeat(200);
        let encoded = encode_header_value(&subject);
        let words: Vec<&str> = encoded.split("\r\n ").collect();
        assert!(words.len() > 1, "long value must split into multiple words");
        for word in &words {
            assert!(
                word.len() <= ENCODED_WORD_MAX,
                "word {word:?} is {} octets, over the 75 cap",
                word.len()
            );
            assert!(word.starts_with("=?UTF-8?B?") && word.ends_with("?="));
            // Each word's payload must base64-decode to valid UTF-8: a
            // multibyte scalar was never split across a word boundary.
            let payload = &word["=?UTF-8?B?".len()..word.len() - "?=".len()];
            let bytes = STANDARD.decode(payload).expect("valid base64");
            std::str::from_utf8(&bytes).expect("word is a whole-scalar boundary");
        }
    }

    #[test]
    fn encoded_words_round_trip_to_original() {
        let subject = "Møte på fjellet \u{2603} über alles é".repeat(5);
        let encoded = encode_header_value(&subject);
        let reassembled: String = encoded
            .split("\r\n ")
            .map(|word| {
                let payload = &word["=?UTF-8?B?".len()..word.len() - "?=".len()];
                String::from_utf8(STANDARD.decode(payload).expect("base64")).expect("utf8")
            })
            .collect();
        assert_eq!(reassembled, subject);
    }

    #[test]
    fn folded_subject_obeys_998_octet_line_limit() {
        let request = send_request(|r| {
            r.to = vec![addr(None, "a@example.com")];
            r.subject = Some("é".repeat(500));
            r.body_text = Some("hi".to_owned());
        });
        let rendered =
            send_request_to_rfc5322(&request, &addr(None, "me@sender.test")).expect("renders");
        let raw = String::from_utf8(rendered.raw).expect("utf8");
        for line in raw.split("\r\n") {
            assert!(
                line.len() <= 998,
                "line over 998 octets: {} bytes",
                line.len()
            );
        }
    }

    #[test]
    fn attachment_filename_quotes_are_escaped() {
        let request = send_request(|r| {
            r.to = vec![addr(None, "a@example.com")];
            r.body_text = Some("hi".to_owned());
            r.attachments_inline = vec![AttachmentInline {
                filename: "evil\"; x=\"y.txt".to_owned(),
                mime: "text/plain".to_owned(),
                data: Bytes::from_static(b"x"),
                inline: false,
                content_id: None,
            }];
        });
        let rendered =
            send_request_to_rfc5322(&request, &addr(None, "me@sender.test")).expect("renders");
        let raw = String::from_utf8(rendered.raw).expect("utf8");
        // The embedded quote is escaped, so the injected `x="y` param
        // cannot break out of the filename value.
        assert!(raw.contains("filename=\"evil\\\"; x=\\\"y.txt\""));
    }

    /// A declared `name` is the caller's and is kept, never replaced or
    /// doubled: in `message/external-body` it names the file to retrieve.
    #[test]
    fn a_declared_name_parameter_is_kept() {
        let request = send_request(|r| {
            r.to = vec![addr(None, "a@example.com")];
            r.body_text = Some("hi".to_owned());
            r.attachments_inline = vec![AttachmentInline {
                filename: "forwarded.eml".to_owned(),
                mime: "message/external-body; access-type=anon-ftp; site=files.example.com; name=report.csv".to_owned(),
                data: Bytes::from_static(b"Content-Type: text/csv\r\n\r\n"),
                inline: false,
                content_id: None,
            }];
        });
        let rendered =
            send_request_to_rfc5322(&request, &addr(None, "me@sender.test")).expect("renders");
        let raw = String::from_utf8(rendered.raw).expect("utf8");
        assert!(raw.contains("name=report.csv"), "{raw}");
        assert_eq!(raw.matches("name=").count(), 2, "name and filename: {raw}");
        assert!(raw.contains("filename=\"forwarded.eml\""));
    }

    #[test]
    fn message_id_never_invents_a_domain() {
        // An author whose domain is not dot-atom-text as written yields to
        // the account default rather than to its filtered characters.
        for author in ["user@[IPv6:2001:db8::1]", "user@[192.0.2.1]"] {
            let rendered = send_request_to_rfc5322(
                &send_request(|r| {
                    r.to = vec![addr(None, "a@example.com")];
                    r.body_text = Some("hi".to_owned());
                    r.from = Some(addr(None, author));
                }),
                &addr(None, "me@sender.test"),
            )
            .expect("renders");
            assert!(
                rendered.message_id.ends_with("@sender.test"),
                "{author}: {}",
                rendered.message_id
            );
            let raw = String::from_utf8(rendered.raw).expect("utf8");
            assert!(raw.contains(&format!("Message-ID: <{}>", rendered.message_id)));
        }
    }

    #[test]
    fn message_id_candidate_order_and_fallback() {
        let author = addr(None, "a@author.test");
        let literal = addr(None, "a@[192.0.2.1]");
        let spaced = addr(None, "a@ex ample.com");
        let doubled = addr(None, "broken@@example.com");
        let default = addr(None, "me@default.test");
        assert!(generate_message_id(&[&author, &default]).ends_with("@author.test"));
        assert!(generate_message_id(&[&literal, &default]).ends_with("@default.test"));
        assert!(generate_message_id(&[&spaced, &default]).ends_with("@default.test"));
        assert!(generate_message_id(&[&doubled, &default]).ends_with("@default.test"));
        assert!(generate_message_id(&[&literal]).ends_with("@localhost"));
        assert!(generate_message_id(&[]).ends_with("@localhost"));
        assert_ne!(
            generate_message_id(&[&author]),
            generate_message_id(&[&author])
        );
    }

    #[test]
    fn message_id_internationalized_author_requires_an_exact_round_trip() {
        let default = addr(None, "me@default.test");
        for (author, expected) in [
            ("a@b\u{fc}cher.test", "@xn--bcher-kva.test"),
            ("a@B\u{fc}cher.test", "@default.test"),
            ("a@b\u{fc}\u{ad}cher.test", "@default.test"),
            ("a@b\u{fc}cher\u{3002}test", "@default.test"),
        ] {
            let id = generate_message_id(&[&addr(None, author), &default]);
            assert!(id.ends_with(expected), "{author}: {id}");
        }
    }

    #[test]
    fn inline_attachment_content_id_emits_header() {
        let request = send_request(|r| {
            r.to = vec![addr(None, "a@example.com")];
            r.body_html = Some("<img src=\"cid:logo@x\">".to_owned());
            r.attachments_inline = vec![AttachmentInline {
                filename: "logo.png".to_owned(),
                mime: "image/png".to_owned(),
                data: Bytes::from_static(b"img"),
                inline: true,
                content_id: Some("logo@x".to_owned()),
            }];
        });
        let rendered =
            send_request_to_rfc5322(&request, &addr(None, "me@sender.test")).expect("renders");
        let raw = String::from_utf8(rendered.raw).expect("utf8");
        // The Content-ID is wrapped in angle brackets so the cid: URI in
        // the HTML body resolves to this part.
        assert!(raw.contains("Content-ID: <logo@x>"));
        // An ASCII part section leaves the wrapper implicitly 7bit.
        assert!(!raw.contains("Content-Transfer-Encoding: 8bit"));
    }

    #[test]
    fn attachment_content_id_checks_syntax_before_writing() {
        let mut request = send_request(|r| {
            r.to = vec![addr(None, "a@example.com")];
            r.attachments_inline = vec![AttachmentInline {
                filename: "logo.png".to_owned(),
                mime: "image/png".to_owned(),
                data: Bytes::from_static(b"img"),
                inline: true,
                content_id: None,
            }];
        });
        let sender = addr(None, "me@sender.test");
        for valid in ["logo", "Logo.1@Example", "logo@[IPv6:::1]", "logo@[x@y]"] {
            request.attachments_inline[0].content_id = Some(valid.to_owned());
            let rendered = send_request_to_rfc5322(&request, &sender).expect("renders");
            let raw = String::from_utf8(rendered.raw).expect("utf8");
            assert!(raw.contains(&format!("Content-ID: <{valid}>\r\n")));
        }
        for invalid in [
            "",
            "<logo@x>",
            "logo@x> <other@x",
            "logo..part@x",
            "logo@x.",
            "@x",
            "logo@",
            "logo@x@y",
            "logo@[broken",
            "logo@[a b]",
            "logo@x\r\n",
            "lo\tgo",
            "logo\0",
            " logo",
        ] {
            request.attachments_inline[0].content_id = Some(invalid.to_owned());
            let err = send_request_to_rfc5322(&request, &sender)
                .expect_err("malformed Content-ID rejected");
            assert_eq!(
                *err.kind(),
                bifrost_types::error::AccountErrorKind::Request(
                    bifrost_types::error::RequestErrorKind::Malformed
                ),
                "{invalid:?}"
            );
        }
    }

    #[test]
    fn utf8_content_id_widens_the_wrapper_not_the_part() {
        let request = send_request(|r| {
            r.to = vec![addr(None, "a@example.com")];
            r.body_text = Some("see".to_owned());
            r.body_html = Some("<img src=\"cid:caf\u{e9}@x\">".to_owned());
            r.attachments_inline = vec![AttachmentInline {
                filename: "logo.png".to_owned(),
                mime: "image/png".to_owned(),
                data: Bytes::from_static(b"img"),
                inline: true,
                content_id: Some("caf\u{e9}@x".to_owned()),
            }];
        });
        let rendered =
            send_request_to_rfc5322(&request, &addr(None, "me@sender.test")).expect("renders");
        let raw = String::from_utf8(rendered.raw).expect("utf8");
        assert!(raw.contains("Content-ID: <caf\u{e9}@x>"));
        // The mixed wrapper is labeled 8bit; the alternative sibling and the
        // image keep their own labels.
        assert_eq!(raw.matches("Content-Transfer-Encoding: 8bit").count(), 1);
        let mixed = raw.find("Content-Type: multipart/mixed").expect("mixed");
        let alternative = raw
            .find("Content-Type: multipart/alternative")
            .expect("alt");
        let eight = raw.find("Content-Transfer-Encoding: 8bit").expect("8bit");
        assert!(mixed < eight && eight < alternative);
        assert!(raw.contains("Content-ID: <caf\u{e9}@x>\r\nContent-Transfer-Encoding: base64"));
    }

    /// Each attachment is encoded as its media type permits. A forwarded
    /// message that is legal 7bit keeps `message/rfc822` and its exact
    /// bytes; one that is not (non-ASCII, a bare LF, a NUL), or a type that
    /// cannot be classified, travels as `application/octet-stream` base64
    /// with its filename, never as base64 `message/rfc822`.
    #[test]
    fn attachments_are_encoded_as_their_media_type_permits() {
        let eml = b"Subject: hi\r\n\r\nbody\r\n";
        for (mime, data, expected_type, expected_cte) in [
            ("image/png", &b"\x89PNG"[..], "image/png", "base64"),
            ("message/rfc822", &eml[..], "message/rfc822", "7bit"),
            ("Message/RFC822", &eml[..], "message/rfc822", "7bit"),
            (
                "Text/Plain; Charset=\"US-ASCII\" (comment)",
                &b"hi"[..],
                "text/plain; charset=us-ascii",
                "base64",
            ),
            (
                "text/plain; name=a; name*=x''y",
                &b"hi"[..],
                "application/octet-stream",
                "base64",
            ),
            (
                "multipart/mixed",
                &eml[..],
                "application/octet-stream",
                "base64",
            ),
            (
                "multipart/mixed; boundary=\"\"",
                &eml[..],
                "application/octet-stream",
                "base64",
            ),
            (
                "multipart/mixed; boundary=b; boundary*=utf-8''c",
                &eml[..],
                "application/octet-stream",
                "base64",
            ),
            (
                "multipart/mixed (forwarded); boundary=\"b\"",
                &b"--b\r\n\r\nx\r\n--b--\r\n"[..],
                "multipart/mixed; boundary=b",
                "7bit",
            ),
            // The body never uses its boundary, or closes before opening.
            (
                "multipart/mixed; boundary=b",
                &b"just text\r\n"[..],
                "application/octet-stream",
                "base64",
            ),
            (
                "multipart/mixed; boundary=b",
                &b"--b--\r\n--b\r\n\r\nx\r\n"[..],
                "application/octet-stream",
                "base64",
            ),
            // Never closed.
            (
                "multipart/mixed; boundary=b",
                &b"--b\r\n\r\nx\r\n"[..],
                "application/octet-stream",
                "base64",
            ),
            // An ASCII child declaring binary or 8bit inside 7bit.
            (
                "multipart/mixed; boundary=b",
                &b"--b\r\nContent-Transfer-Encoding: binary\r\n\r\nx\r\n--b--\r\n"[..],
                "application/octet-stream",
                "base64",
            ),
            (
                "message/rfc822",
                &b"Content-Transfer-Encoding: 8bit\r\n\r\nx\r\n"[..],
                "application/octet-stream",
                "base64",
            ),
            // A nested boundary the outer delimiter prefixes.
            (
                "multipart/mixed; boundary=b",
                &b"--b\r\nContent-Type: multipart/mixed; boundary=b-in\r\n\r\n--b-in\r\n\r\nx\r\n--b-in--\r\n--b--\r\n"[..],
                "application/octet-stream",
                "base64",
            ),
            // A base64 multipart child.
            (
                "multipart/mixed; boundary=b",
                &b"--b\r\nContent-Type: multipart/mixed; boundary=c\r\nContent-Transfer-Encoding: base64\r\n\r\neA==\r\n--b--\r\n"[..],
                "application/octet-stream",
                "base64",
            ),
            (
                "application/",
                &b"x"[..],
                "application/octet-stream",
                "base64",
            ),
            (
                "text/plain;",
                &b"x"[..],
                "application/octet-stream",
                "base64",
            ),
            (
                "message/rfc822",
                &b"Subject: h\xc3\xa9\r\n\r\nx\r\n"[..],
                "application/octet-stream",
                "base64",
            ),
            (
                "message/rfc822",
                &b"Subject: hi\n\nbody\n"[..],
                "application/octet-stream",
                "base64",
            ),
            (
                "message/delivery-status",
                &b"a\0b\r\n"[..],
                "application/octet-stream",
                "base64",
            ),
            (
                "message/rfc822 (forwarded)",
                &eml[..],
                "message/rfc822",
                "7bit",
            ),
            ("message/global", &eml[..], "message/global", "base64"),
        ] {
            let request = send_request(|r| {
                r.to = vec![addr(None, "a@example.com")];
                r.body_text = Some("hi".to_owned());
                r.attachments_inline = vec![AttachmentInline {
                    filename: "fwd.eml".to_owned(),
                    mime: mime.to_owned(),
                    data: Bytes::copy_from_slice(data),
                    inline: false,
                    content_id: None,
                }];
            });
            let rendered =
                send_request_to_rfc5322(&request, &addr(None, "me@sender.test")).expect("renders");
            let raw = String::from_utf8_lossy(&rendered.raw).into_owned();
            let part = format!(
                "Content-Type: {expected_type}; name=\"fwd.eml\"\r\nContent-Disposition: attachment; filename=\"fwd.eml\"\r\nContent-Transfer-Encoding: {expected_cte}\r\n\r\n"
            );
            let start = raw
                .find(&part)
                .unwrap_or_else(|| panic!("{mime}: no part {part:?} in {raw}"));
            let payload = &rendered.raw[start + part.len()..];
            let decoded = if expected_cte == "7bit" {
                payload[..data.len()].to_vec()
            } else {
                let end = raw[start + part.len()..].find("\r\n--").expect("delimiter");
                let text: String = raw[start + part.len()..start + part.len() + end]
                    .split("\r\n")
                    .collect();
                STANDARD.decode(text).expect("base64")
            };
            assert_eq!(decoded, data, "{mime}: bytes survive");
        }
    }

    /// An attached `multipart/signed` travels natively, so the recipient can
    /// verify it, only with the RFC 1847 shape a verifier needs: two parts,
    /// a `micalg`, and a second part typed as the `protocol`.
    #[test]
    fn an_attached_signed_entity_keeps_its_form_only_with_a_verifiable_shape() {
        let signed = "--b\r\n\r\nx\r\n--b\r\nContent-Type: application/pgp-signature\r\n\r\nsig\r\n--b--\r\n";
        for (mime, data, native) in [
            (
                "multipart/signed; boundary=b; micalg=pgp-sha256; protocol=\"application/pgp-signature\"",
                signed,
                true,
            ),
            (
                "multipart/signed; boundary=b; protocol=\"application/pgp-signature\"",
                signed,
                false,
            ),
            (
                "multipart/signed; boundary=b; micalg=pgp-sha256; protocol=\"application/pkcs7-signature\"",
                signed,
                false,
            ),
            (
                "multipart/signed; boundary=b; micalg=pgp-sha256; protocol=\"application/pgp-signature\"",
                "--b\r\n\r\nx\r\n--b--\r\n",
                false,
            ),
        ] {
            let request = send_request(|r| {
                r.to = vec![addr(None, "a@example.com")];
                r.body_text = Some("hi".to_owned());
                r.attachments_inline = vec![AttachmentInline {
                    filename: "signed.eml".to_owned(),
                    mime: mime.to_owned(),
                    data: Bytes::copy_from_slice(data.as_bytes()),
                    inline: false,
                    content_id: None,
                }];
            });
            let rendered =
                send_request_to_rfc5322(&request, &addr(None, "me@sender.test")).expect("renders");
            let raw = String::from_utf8_lossy(&rendered.raw).into_owned();
            assert_eq!(raw.contains(data), native, "{mime}: {raw}");
            assert_eq!(
                raw.contains("Content-Type: application/octet-stream"),
                !native,
                "{mime}: {raw}"
            );
        }
    }

    #[test]
    fn no_content_id_emits_no_header() {
        let request = send_request(|r| {
            r.to = vec![addr(None, "a@example.com")];
            r.body_text = Some("hi".to_owned());
            r.attachments_inline = vec![AttachmentInline {
                filename: "a.txt".to_owned(),
                mime: "text/plain".to_owned(),
                data: Bytes::from_static(b"x"),
                inline: false,
                content_id: None,
            }];
        });
        let rendered =
            send_request_to_rfc5322(&request, &addr(None, "me@sender.test")).expect("renders");
        let raw = String::from_utf8(rendered.raw).expect("utf8");
        assert!(!raw.contains("Content-ID:"));
    }

    #[test]
    fn read_receipt_request_emits_disposition_notification_header() {
        let request = send_request(|r| {
            r.to = vec![addr(None, "a@example.com")];
            r.from = Some(addr(Some("Me"), "me@sender.test"));
            r.body_text = Some("hi".to_owned());
            r.request_read_receipt = true;
        });
        let rendered =
            send_request_to_rfc5322(&request, &addr(None, "default@sender.test")).expect("renders");
        let raw = String::from_utf8(rendered.raw).expect("utf8");
        // The receipt target is the resolved From address.
        assert!(raw.contains("Disposition-Notification-To: Me <me@sender.test>"));
    }

    #[test]
    fn no_read_receipt_request_omits_header() {
        let request = send_request(|r| {
            r.to = vec![addr(None, "a@example.com")];
            r.body_text = Some("hi".to_owned());
        });
        let rendered =
            send_request_to_rfc5322(&request, &addr(None, "me@sender.test")).expect("renders");
        let raw = String::from_utf8(rendered.raw).expect("utf8");
        assert!(!raw.contains("Disposition-Notification-To:"));
    }

    #[test]
    fn send_request_stamps_one_date_on_wire_and_sent_copy() {
        let request = send_request(|r| {
            r.to = vec![addr(None, "a@example.com")];
            r.bcc = vec![addr(None, "c@example.com")];
            r.body_text = Some("hi".to_owned());
        });
        let rendered =
            send_request_to_rfc5322(&request, &addr(None, "me@sender.test")).expect("renders");
        let wire = String::from_utf8(rendered.raw).expect("utf8");
        let sent = String::from_utf8(rendered.sent_copy.expect("bcc -> sent copy")).expect("utf8");
        let date_line = |raw: &str| {
            raw.split("\r\n")
                .find(|line| line.starts_with("Date: "))
                .map(ToOwned::to_owned)
        };
        let wire_date = date_line(&wire).expect("wire body carries Date");
        assert!(wire.starts_with("Date: "), "Date is the first header");
        assert!(wire_date.ends_with(" +0000"), "{wire_date}");
        assert_eq!(date_line(&sent), Some(wire_date));
    }

    #[test]
    fn send_request_stamps_the_origination_date_floored_on_both_bodies() {
        // 1969-12-31T23:59:59.500Z: flooring keeps it in 1969; truncating
        // toward the epoch would print 1970.
        let request = send_request(|r| {
            r.to = vec![addr(None, "a@example.com")];
            r.bcc = vec![addr(None, "c@example.com")];
            r.origination_date =
                Some(std::time::UNIX_EPOCH - std::time::Duration::from_millis(500));
        });
        let rendered =
            send_request_to_rfc5322(&request, &addr(None, "me@sender.test")).expect("renders");
        let expected = b"Date: Wed, 31 Dec 1969 23:59:59 +0000\r\n";
        assert!(rendered.raw.starts_with(expected));
        assert!(rendered.sent_copy.expect("bcc").starts_with(expected));
    }

    #[test]
    fn send_request_refuses_an_origination_date_before_1900() {
        let request = send_request(|r| {
            r.to = vec![addr(None, "a@example.com")];
            r.origination_date =
                Some(std::time::UNIX_EPOCH - std::time::Duration::from_secs(3_000_000_000));
        });
        let err = send_request_to_rfc5322(&request, &addr(None, "me@sender.test"))
            .expect_err("1874 is outside RFC 5322");
        assert_eq!(
            err.kind(),
            &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );
    }

    #[test]
    fn rfc5322_date_is_utc_plus_zero_whole_seconds() {
        let ts: jiff::Timestamp = "1994-11-15T08:12:31.987654321Z".parse().expect("timestamp");
        assert_eq!(
            format_rfc5322_date(ts).expect("in range"),
            "Tue, 15 Nov 1994 08:12:31 +0000"
        );
    }

    #[test]
    fn rfc5322_date_rejects_years_before_1900() {
        let ts: jiff::Timestamp = "1899-12-31T23:59:59Z".parse().expect("timestamp");
        let err = format_rfc5322_date(ts).expect_err("pre-1900 rejected");
        assert_eq!(
            *err.kind(),
            bifrost_types::error::AccountErrorKind::Request(
                bifrost_types::error::RequestErrorKind::Malformed
            )
        );
    }

    fn decoded_text_parts(raw: &[u8]) -> Vec<String> {
        let parsed = crate::parse_message(raw);
        let mut out = Vec::new();
        collect_text(&parsed.root, &mut out);
        out
    }

    fn collect_text(part: &crate::MimePart, out: &mut Vec<String>) {
        match &part.body {
            crate::PartBody::Multipart(children) => {
                for child in children {
                    collect_text(child, out);
                }
            }
            crate::PartBody::Leaf(_) if part.content_type.ty == "text" => {
                out.push(part.text().expect("leaf"));
            }
            _ => {}
        }
    }

    /// Text is canonicalized and terminated before encoding, and the
    /// serializer adds no CRLF a decoder would read as content, at the root
    /// or nested, whichever encoding the chooser picked.
    #[test]
    fn text_bodies_decode_exactly_at_root_and_nested() {
        for (input, expected) in [
            ("", ""),
            ("hello", "hello\r\n"),
            ("hello\n", "hello\r\n"),
            ("a\n\n\n", "a\r\n\r\n\r\n"),
            ("caf\u{e9}\nline", "caf\u{e9}\r\nline\r\n"),
        ] {
            let root = render_rfc5322(&ComposedMessage {
                date: None,
                from: None,
                to: &[],
                cc: &[],
                bcc: &[],
                reply_to: &[],
                subject: None,
                body_text: Some(input),
                body_html: None,
                attachments_inline: &[],
                in_reply_to: None,
                references: &[],
                message_id: None,
                include_bcc_header: false,
                disposition_notification_to: None,
            })
            .expect("renders");
            assert_eq!(decoded_text_parts(&root), [expected], "root {input:?}");

            let nested = render_rfc5322(&ComposedMessage {
                date: None,
                from: None,
                to: &[],
                cc: &[],
                bcc: &[],
                reply_to: &[],
                subject: None,
                body_text: Some(input),
                body_html: Some(input),
                attachments_inline: &[],
                in_reply_to: None,
                references: &[],
                message_id: None,
                include_bcc_header: false,
                disposition_notification_to: None,
            })
            .expect("renders");
            assert_eq!(
                decoded_text_parts(&nested),
                [expected, expected],
                "nested {input:?}"
            );
        }
    }

    /// The Sent copy is the wire body plus Bcc: one prepared entity, so the
    /// boundaries and encoded parts are identical.
    #[test]
    fn sent_copy_shares_the_wire_entity() {
        let request = send_request(|r| {
            r.to = vec![addr(None, "a@example.com")];
            r.bcc = vec![addr(None, "c@example.com")];
            r.body_text = Some("plain".to_owned());
            r.body_html = Some("<p>html</p>".to_owned());
        });
        let rendered =
            send_request_to_rfc5322(&request, &addr(None, "me@sender.test")).expect("renders");
        let body = |raw: &[u8]| {
            let raw = String::from_utf8(raw.to_vec()).expect("utf8");
            let start = raw
                .find("Content-Type: multipart/alternative")
                .expect("entity");
            raw[start..].to_owned()
        };
        assert_eq!(
            body(&rendered.raw),
            body(rendered.sent_copy.as_deref().expect("bcc -> sent copy"))
        );
    }

    #[test]
    fn bcc_only_send_emits_undisclosed_recipients() {
        let request = send_request(|r| {
            r.bcc = vec![addr(None, "secret@example.com")];
            r.body_text = Some("hi".to_owned());
        });
        let rendered =
            send_request_to_rfc5322(&request, &addr(None, "me@sender.test")).expect("renders");
        let raw = String::from_utf8(rendered.raw).expect("utf8");
        assert!(raw.contains("To: undisclosed-recipients:;"));
        // The blind recipient is still not disclosed on the wire.
        assert!(!raw.to_ascii_lowercase().contains("bcc:"));
        assert!(!raw.contains("secret@example.com"));
    }
}

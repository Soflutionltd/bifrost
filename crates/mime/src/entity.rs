//! The one outbound MIME entity serializer, shared by the `SendRequest`
//! renderer and `bifrost-smtp`'s message builder.
//!
//! Three layers, each with one owner:
//!
//! - **Encoding** ([`choose_encoding`], [`encode_payload`],
//!   [`canonicalize_text_crlf`]): a composer decides, once, how a payload is
//!   transfer-encoded and stores the encoded bytes. `encode_payload` is pure:
//!   it never rewrites line endings. Text canonicalization is a separate,
//!   named step a composer applies to input it knows is text; opaque bytes
//!   are never canonicalized.
//! - **Framing** ([`write_entity`]): writes a prepared tree verbatim. It never
//!   chooses an encoding, repairs a header or touches a payload.
//! - **Boundaries** ([`mint_boundary`], [`contains_delimiter`]): a boundary is
//!   checked against the exact bytes [`write_entity`] emits for a child, so
//!   collision checking, DKIM signing and delivery read one definition of
//!   nested framing.
//!
//! Framing contract. A leaf payload is the complete, already-encoded body and
//! is written as is. A multipart writes, per child, `--boundary CRLF`, the
//! child, then CRLF; and finally `--boundary--` with NO trailing CRLF. The
//! CRLF before each delimiter therefore belongs to the parent and is never
//! merged with a CRLF the child payload already ends in (that one is
//! content). Root termination is applied after [`write_entity`], never by
//! it, because a CRLF after a 7bit or quoted-printable leaf is decoded
//! content: every composer terminates a line-oriented root through
//! [`terminate_root`], and leaves an opaque `binary` root unterminated.

use std::borrow::Cow;

use email_encoding::body::Encoding;

/// A transfer encoding a composer may emit. Distinct from the inbound
/// [`TransferEncoding`](crate::TransferEncoding), whose tolerant `Unknown`
/// is never an outbound choice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum OutboundEncoding {
    /// `7bit`: ASCII lines within 998 octets, emitted verbatim.
    SevenBit,
    /// `8bit`: lines within 998 octets, emitted verbatim; needs 8BITMIME.
    EightBit,
    /// `quoted-printable`.
    QuotedPrintable,
    /// `base64`, wrapped at 76 columns with CRLF.
    Base64,
    /// `binary`: emitted verbatim; needs BINARYMIME. Never chosen
    /// automatically.
    Binary,
}

impl OutboundEncoding {
    /// The `Content-Transfer-Encoding` token.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SevenBit => "7bit",
            Self::EightBit => "8bit",
            Self::QuotedPrintable => "quoted-printable",
            Self::Base64 => "base64",
            Self::Binary => "binary",
        }
    }
}

/// What the chooser is told about a payload. The distinction is load
/// bearing: non-ASCII `Bytes` are opaque and choose base64 even when they
/// happen to be valid UTF-8, while `Text` may choose quoted-printable or
/// 8bit. Callers must not recover it by trial UTF-8 decoding of bytes.
#[derive(Debug, Clone, Copy)]
pub enum EncodingInput<'a> {
    /// Text the caller declared as a string.
    Text(&'a str),
    /// Opaque octets.
    Bytes(&'a [u8]),
}

/// Choose the most compact valid encoding among 7bit, 8bit (only when
/// `allow_8bit`), quoted-printable and base64. Never `Binary`.
pub fn choose_encoding(input: EncodingInput<'_>, allow_8bit: bool) -> OutboundEncoding {
    let chosen = match input {
        EncodingInput::Text(text) => Encoding::choose(text, allow_8bit),
        EncodingInput::Bytes(bytes) => Encoding::choose(bytes, allow_8bit),
    };
    match chosen {
        Encoding::SevenBit => OutboundEncoding::SevenBit,
        Encoding::EightBit => OutboundEncoding::EightBit,
        Encoding::QuotedPrintable => OutboundEncoding::QuotedPrintable,
        Encoding::Base64 => OutboundEncoding::Base64,
    }
}

/// Which transfer encodings a media type permits: the one table both
/// outbound composers (`bifrost-smtp`'s builders and the shared renderer)
/// classify through, so they cannot disagree about what a recipient may be
/// asked to decode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum MediaTypeEncodings {
    /// Every encoding.
    Any,
    /// Only the identity encodings 7bit, 8bit and binary: `multipart/*`
    /// (RFC 2046 section 5.1) and ordinary `message/*` such as
    /// `message/rfc822` (section 5.2.1).
    IdentityOnly,
    /// Only 7bit.
    SevenBitOnly,
    /// 8bit, quoted-printable and base64.
    GlobalReport,
}

impl MediaTypeEncodings {
    /// Classify a media type. `ty` and `subtype` are compared ASCII
    /// case-insensitively, and `subtype` must be the full subtype, any
    /// `+suffix` included: `message/global+x` is not `message/global`.
    pub fn for_media_type(ty: &str, subtype: &str) -> Self {
        if ty.eq_ignore_ascii_case("multipart") {
            return Self::IdentityOnly;
        }
        if !ty.eq_ignore_ascii_case("message") {
            return Self::Any;
        }
        // RFC 2046 sections 5.2.2 and 5.2.3, RFC 3464 section 2 and
        // RFC 8098 section 3.1 require 7bit for these traditional types.
        // RFC 6532 section 3.7 and RFC 6533 sections 6.3 to 6.5 define
        // exceptions for the named internationalized types.
        match subtype.to_ascii_lowercase().as_str() {
            "partial" | "external-body" | "delivery-status" | "disposition-notification" => {
                Self::SevenBitOnly
            }
            "global" | "global-headers" => Self::Any,
            "global-delivery-status" | "global-disposition-notification" => Self::GlobalReport,
            _ => Self::IdentityOnly,
        }
    }

    /// Whether the media type permits `encoding`.
    pub fn allows(self, encoding: OutboundEncoding) -> bool {
        use OutboundEncoding::{Base64, Binary, EightBit, QuotedPrintable, SevenBit};

        match self {
            Self::Any => true,
            Self::IdentityOnly => matches!(encoding, SevenBit | EightBit | Binary),
            Self::SevenBitOnly => encoding == SevenBit,
            Self::GlobalReport => matches!(encoding, EightBit | QuotedPrintable | Base64),
        }
    }
}

/// The RFC 5322 / RFC 2045 line limit for 7bit and 8bit data: 998 octets,
/// not counting the CRLF that ends the line.
pub const MAX_LITERAL_LINE_OCTETS: usize = 998;

/// Whether `input` may be emitted under `encoding` without re-encoding:
/// always for the encodings that transform and for `binary`; for 7bit and
/// 8bit only when the bytes are legal on the wire as they stand (RFC 2045
/// 2.7 and 2.8): no NUL, no CR outside a CRLF, every line within
/// [`MAX_LITERAL_LINE_OCTETS`], and ASCII only for 7bit. A bare LF is a line
/// break in `Text` (the composer canonicalizes text to CRLF before emitting
/// it) and illegal in `Bytes`.
///
/// This is a legality check, deliberately not the chooser's preference: the
/// chooser re-encodes a line from 76 octets on, which is a style choice for
/// what it picks itself, not a reason to refuse a caller's literal request.
pub fn encoding_fits(input: EncodingInput<'_>, encoding: OutboundEncoding) -> bool {
    let (bytes, lf_is_line_break) = match input {
        EncodingInput::Text(text) => (text.as_bytes(), true),
        EncodingInput::Bytes(bytes) => (bytes, false),
    };
    match encoding {
        OutboundEncoding::SevenBit => {
            bytes.is_ascii() && literal_lines_fit(bytes, lf_is_line_break)
        }
        OutboundEncoding::EightBit => literal_lines_fit(bytes, lf_is_line_break),
        OutboundEncoding::QuotedPrintable | OutboundEncoding::Base64 | OutboundEncoding::Binary => {
            true
        }
    }
}

/// No NUL, no bare CR, a bare LF only where it is a line break, and every
/// line's content within [`MAX_LITERAL_LINE_OCTETS`].
fn literal_lines_fit(bytes: &[u8], lf_is_line_break: bool) -> bool {
    let mut line = 0_usize;
    for (index, byte) in bytes.iter().enumerate() {
        match byte {
            0 => return false,
            b'\r' => {
                if bytes.get(index + 1) != Some(&b'\n') {
                    return false;
                }
            }
            b'\n' => {
                let after_cr = index > 0 && bytes[index - 1] == b'\r';
                if !after_cr && !lf_is_line_break {
                    return false;
                }
                line = 0;
            }
            _ => {
                line += 1;
                if line > MAX_LITERAL_LINE_OCTETS {
                    return false;
                }
            }
        }
    }
    true
}

/// Transfer-encode `bytes`. Pure: no line ending is rewritten under any
/// encoding. Quoted-printable runs in text mode, which keeps an existing CRLF
/// as a hard line break and escapes a bare CR or LF, so the decoded octets
/// always equal the input; a composer that wants bare LF to be a line break
/// canonicalizes first.
pub fn encode_payload(bytes: &[u8], encoding: OutboundEncoding) -> Vec<u8> {
    match encoding {
        OutboundEncoding::SevenBit | OutboundEncoding::EightBit | OutboundEncoding::Binary => {
            bytes.to_vec()
        }
        OutboundEncoding::QuotedPrintable => quoted_printable::encode(bytes),
        OutboundEncoding::Base64 => {
            let mut out =
                String::with_capacity(email_encoding::body::base64::encoded_len(bytes.len()));
            email_encoding::body::base64::encode(bytes, &mut out)
                .expect("writing base64 into a String cannot fail");
            out.into_bytes()
        }
    }
}

/// Canonicalize text line endings: a CR is inserted before every bare LF.
/// A bare CR is kept. Only for input the composer knows is text; applying it
/// to opaque bytes corrupts them.
pub fn canonicalize_text_crlf(bytes: &mut Vec<u8>) {
    if !bytes
        .iter()
        .enumerate()
        .any(|(index, byte)| *byte == b'\n' && (index == 0 || bytes[index - 1] != b'\r'))
    {
        return;
    }
    let mut normalized = Vec::with_capacity(bytes.len() + bytes.len() / 16);
    let mut previous = None;
    for byte in bytes.drain(..) {
        if byte == b'\n' && previous != Some(b'\r') {
            normalized.push(b'\r');
        }
        normalized.push(byte);
        previous = Some(byte);
    }
    *bytes = normalized;
}

/// Mint a fresh RFC 2046 boundary: 40 lowercase hex characters from the
/// operating system's random source. Unpredictable, so a hostile body cannot
/// pre-forge it; [`contains_delimiter`] still checks every candidate.
pub fn mint_boundary() -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut random = [0_u8; 20];
    getrandom::fill(&mut random).expect("operating system random source is unavailable");
    let mut boundary = String::with_capacity(random.len() * 2);
    for byte in random {
        boundary.push(char::from(HEX[usize::from(byte >> 4)]));
        boundary.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    boundary
}

/// The body of a prepared entity, borrowed for serialization.
#[derive(Debug)]
pub enum EntityBody<'a, E> {
    /// The complete, already transfer-encoded payload.
    Encoded(&'a [u8]),
    /// A multipart: its boundary (already declared in its own
    /// Content-Type) and its children.
    Multipart {
        /// The boundary, without the leading `--`. Owned when the entity
        /// reads it out of a parsed header rather than storing it.
        boundary: Cow<'a, str>,
        /// The body parts, in order.
        children: &'a [E],
    },
}

/// A prepared MIME entity: validated header fields plus a body view. The
/// tree is homogeneous and statically dispatched.
pub trait MimeEntity: Sized {
    /// Write this entity's header fields, each with its terminating CRLF,
    /// and NOT the empty line that separates them from the body.
    fn write_header_fields(&self, out: &mut Vec<u8>);

    /// This entity's body.
    fn body(&self) -> EntityBody<'_, Self>;
}

/// Serialize `entity` under the framing contract in the module docs.
pub fn write_entity<E: MimeEntity>(entity: &E, out: &mut Vec<u8>) {
    entity.write_header_fields(out);
    out.extend_from_slice(b"\r\n");
    match entity.body() {
        EntityBody::Encoded(payload) => out.extend_from_slice(payload),
        EntityBody::Multipart { boundary, children } => {
            write_multipart_body(&boundary, children, out);
        }
    }
}

/// Terminate a line-oriented root entity: append one CRLF only when `out`
/// does not already end in one. The CRLF a 7bit, 8bit or quoted-printable
/// payload ends in is decoded content, so adding a second would give the
/// recipient a blank line the sender never wrote; after a multipart close
/// delimiter or a base64 payload the appended CRLF is wire framing that no
/// decoder reads. Not for an opaque `binary` root, whose bytes are delivered
/// length-delimited (BDAT) and must be left exactly as encoded: a composer
/// holding one skips termination.
pub fn terminate_root(out: &mut Vec<u8>) {
    if !out.ends_with(b"\r\n") {
        out.extend_from_slice(b"\r\n");
    }
}

/// The body of a multipart entity: every child framed by its delimiter and
/// the parent's CRLF, then the close delimiter without a trailing CRLF. For
/// a composer that holds a multipart outside its entity type (its own
/// header block written separately); [`write_entity`] uses it too.
pub fn write_multipart_body<E: MimeEntity>(boundary: &str, children: &[E], out: &mut Vec<u8>) {
    for child in children {
        out.extend_from_slice(b"--");
        out.extend_from_slice(boundary.as_bytes());
        out.extend_from_slice(b"\r\n");
        write_entity(child, out);
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(b"--");
    out.extend_from_slice(boundary.as_bytes());
    out.extend_from_slice(b"--");
}

/// Whether the serialized `entity` holds a line starting `--boundary`
/// (at its start or after a CRLF). Scans exactly what [`write_entity`]
/// emits, so nested delimiters and opaque pre-encoded payloads are covered,
/// and a nested boundary that `boundary` prefixes is caught too.
pub fn contains_delimiter<E: MimeEntity>(entity: &E, boundary: &str) -> bool {
    let mut serialized = Vec::new();
    write_entity(entity, &mut serialized);
    let opening = format!("--{boundary}");
    let marker = format!("\r\n{opening}");
    serialized.starts_with(opening.as_bytes())
        || serialized
            .windows(marker.len())
            .any(|window| window == marker.as_bytes())
}

#[cfg(test)]
#[path = "entity_tests.rs"]
mod tests;

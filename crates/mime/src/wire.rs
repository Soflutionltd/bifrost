//! What a serialized message demands of the SMTP transaction that carries it.
//!
//! Two properties of the wire bytes are MAIL FROM parameters rather than
//! content: a header section holding raw UTF-8 (RFC 6532) needs `SMTPUTF8`
//! (RFC 6531 section 3.2), and an entity declaring the `binary` transfer
//! encoding needs `BODY=BINARYMIME` over `BDAT` (RFC 3030 section 3). Both
//! are read off the bytes, so every send path - typed or raw, direct or
//! batch - classifies a message the same way, and nothing has to ride
//! alongside the bytes through a boxed transport.
//!
//! The scan follows the structure a receiver sees on the wire: the top-level
//! header section, every part of a multipart body (a `multipart/digest`
//! child without a Content-Type is `message/rfc822`), and the body of an
//! identity-encoded `message/rfc822`, `message/global` or
//! `message/global-headers` entity, whose headers are exposed as octets of
//! the enclosing body. A base64 or quoted-printable `message/*` part is
//! opaque: its decoded headers impose nothing on this hop (RFC 6532 section
//! 3.7). A multipart body with no usable boundary has no structure a
//! receiver could find, so it is opaque too.
//!
//! The scan is bounded. A message whose exposed structure exceeds the bounds
//! is reported as unclassifiable rather than given a partial answer: a part
//! the scan did not reach could hide an all-ASCII `binary` declaration, and a
//! partial answer would clear it for DATA.

use std::collections::HashSet;

use crate::entity::{MediaTypeEncodings, OutboundEncoding};
use crate::header::HeaderMap;
use crate::media_type::MediaType;
use crate::params::{boundary_spellings, decode_rfc2231_params, parse_content_type, tokenize};

/// Nesting depth past which a message is unclassifiable.
const MAX_DEPTH: usize = 64;
/// Entity count past which a message is unclassifiable.
const MAX_ENTITIES: usize = 10_000;
/// Framing readings (multipart subtype times boundary spelling) of one
/// entity past which a message is unclassifiable.
const MAX_READINGS: usize = 8;

/// The transaction requirements a serialized message carries.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WireRequirements {
    /// Some exposed header section holds a non-ASCII octet, so the
    /// transaction needs `SMTPUTF8`.
    pub utf8_headers: bool,
    /// Some exposed entity declares `Content-Transfer-Encoding: binary`, so
    /// the transaction needs `BODY=BINARYMIME`, which only `BDAT` carries.
    pub binary: bool,
}

/// The message's exposed MIME structure exceeds the scan's depth or entity
/// bound, so its requirements cannot be established.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unclassifiable;

impl std::fmt::Display for Unclassifiable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "message MIME structure is too deep, has too many parts or too many framing readings to classify",
        )
    }
}

impl std::error::Error for Unclassifiable {}

/// Classify a complete serialized message (header section, blank line, body).
///
/// # Errors
///
/// [`Unclassifiable`] when the exposed structure exceeds the scan bounds.
pub fn scan_wire_requirements(raw: &[u8]) -> Result<WireRequirements, Unclassifiable> {
    Ok(Scan::read(raw, false)?.requirements)
}

/// A serialized message that cannot be submitted as provided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum InvalidWireMessage {
    Unclassifiable,
    HeaderUtf8,
    Nul,
    LineEnding,
    LineTooLong,
}

impl std::fmt::Display for InvalidWireMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unclassifiable => Unclassifiable.fmt(f),
            Self::HeaderUtf8 => f.write_str("message contains a header section with invalid UTF-8"),
            Self::Nul => f.write_str("message contains a NUL octet in text framing"),
            Self::LineEnding => f.write_str("message contains a bare CR or LF"),
            Self::LineTooLong => f.write_str("message contains a line longer than 998 octets"),
        }
    }
}

impl std::error::Error for InvalidWireMessage {}

/// Classify a serialized message and check its physical SMTP representation.
///
/// A MIME binary declaration or explicit BINARYMIME transport permits arbitrary
/// body octets. Exposed headers still require valid UTF-8 and text framing.
/// A final unterminated line is allowed so the transport can supply its CRLF.
///
/// # Errors
///
/// Returns an error for malformed wire octets or a structure beyond the scan
/// bounds.
pub fn validate_wire_message(
    raw: &[u8],
    explicit_binary: bool,
) -> Result<WireRequirements, InvalidWireMessage> {
    let scan = Scan::read(raw, true).map_err(|_| InvalidWireMessage::Unclassifiable)?;
    if let Some(error) = scan.header_error {
        return Err(error);
    }
    if !explicit_binary && !scan.requirements.binary {
        validate_text_lines(raw)?;
    }
    Ok(scan.requirements)
}

fn validate_text_lines(raw: &[u8]) -> Result<(), InvalidWireMessage> {
    for line in raw.split_inclusive(|byte| *byte == b'\n') {
        let text = line.strip_suffix(b"\r\n").unwrap_or(line);
        if text.len() > 998 {
            return Err(InvalidWireMessage::LineTooLong);
        }
        for byte in text {
            match byte {
                0 => return Err(InvalidWireMessage::Nul),
                b'\r' | b'\n' => return Err(InvalidWireMessage::LineEnding),
                _ => {}
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Implicit {
    Text,
    Rfc822,
}

struct Scan {
    requirements: WireRequirements,
    entities: usize,
    validate_headers: bool,
    header_error: Option<InvalidWireMessage>,
}

impl Scan {
    fn read(raw: &[u8], validate_headers: bool) -> Result<Self, Unclassifiable> {
        Self::read_at(raw, validate_headers, 0)
    }

    /// Scan `raw` as an entity that sits `depth` levels down in the
    /// message, so the depth bound counts the levels above it.
    fn read_at(raw: &[u8], validate_headers: bool, depth: usize) -> Result<Self, Unclassifiable> {
        let mut scan = Self {
            requirements: WireRequirements::default(),
            entities: 0,
            validate_headers,
            header_error: None,
        };
        scan.entity(raw, Implicit::Text, depth)?;
        Ok(scan)
    }

    fn header(&mut self, raw: &[u8]) {
        self.requirements.utf8_headers |= !raw.is_ascii();
        if self.validate_headers && self.header_error.is_none() {
            self.header_error = if std::str::from_utf8(raw).is_err() {
                Some(InvalidWireMessage::HeaderUtf8)
            } else {
                validate_text_lines(raw).err()
            };
        }
    }

    fn entity(
        &mut self,
        raw: &[u8],
        default: Implicit,
        depth: usize,
    ) -> Result<(), Unclassifiable> {
        self.entities += 1;
        if depth > MAX_DEPTH || self.entities > MAX_ENTITIES {
            return Err(Unclassifiable);
        }
        let split = crate::split_header_block(raw);
        self.header(&raw[..split.header.len() + split.separator.len()]);
        let headers = HeaderMap::parse(split.header);
        let body = split.body;
        // Every Content-Transfer-Encoding field, comments read as comments.
        // A duplicate field is resolved by no rule a receiver shares, so the
        // scan honours each: any `binary` needs BINARYMIME, and any identity
        // reading exposes the body.
        let mut encodings = headers
            .get_all("content-transfer-encoding")
            .map(|value| tokenize(value).0.to_ascii_lowercase())
            .peekable();
        let mut identity = encodings.peek().is_none();
        for encoding in encodings {
            if encoding == "binary" {
                self.requirements.binary = true;
            }
            identity |= matches!(encoding.as_str(), "7bit" | "8bit" | "binary");
        }
        if !identity {
            return Ok(());
        }
        let framing = Framing::read(&headers, default);
        // Each reading rescans the body, which the entity count does not
        // see; a field with more readings than any real sender produces is
        // refused rather than let multiply the scan.
        if !framing.multipart.is_empty()
            && (framing.ambiguous
                || framing.multipart.len() * framing.boundaries.len() > MAX_READINGS)
        {
            return Err(Unclassifiable);
        }
        for subtype in &framing.multipart {
            let child_default = if subtype == "digest" {
                Implicit::Rfc822
            } else {
                Implicit::Text
            };
            for boundary in &framing.boundaries {
                for part in multipart_parts(body, boundary.as_bytes()) {
                    self.entity(part, child_default, depth + 1)?;
                }
            }
        }
        if framing.encapsulated {
            self.entity(body, Implicit::Text, depth + 1)?;
        }
        // The whole body is a header section (RFC 6533 section 4.3).
        if framing.global_headers {
            self.header(body);
        }
        Ok(())
    }
}

/// Every structure a receiver could read an entity as. The scan classifies
/// the union: a reading it skipped could hide an all-ASCII `binary`
/// declaration, and the cost of walking an extra reading is only an earlier
/// hit on the entity bound, which refuses rather than clears.
///
/// The outbound grammar ([`MediaType`]) is the conforming reading; it is
/// joined by the tolerant reader (which recovers a value the grammar refuses,
/// such as a UTF-8 comment or an ambiguous unrelated parameter), every
/// literal `boundary` parameter (a plain value beside a conflicting
/// `boundary*` family), and the RFC 2047-decoded spelling of each boundary
/// shaped like encoded words, which a non-conforming receiver may delimit
/// on. Duplicate Content-Type fields each contribute.
struct Framing {
    /// Distinct multipart subtypes.
    multipart: Vec<String>,
    /// Distinct nonempty boundary spellings.
    boundaries: Vec<String>,
    /// Read as `message/rfc822` or `message/global`.
    encapsulated: bool,
    /// Read as `message/global-headers`.
    global_headers: bool,
    /// The readings exceed the cap or a boundary family has no single
    /// reading; a multipart so declared is unclassifiable.
    ambiguous: bool,
}

impl Framing {
    fn read(headers: &HeaderMap, default: Implicit) -> Self {
        let mut framing = Self {
            multipart: Vec::new(),
            boundaries: Vec::new(),
            encapsulated: false,
            global_headers: false,
            ambiguous: false,
        };
        let mut any = false;
        for value in headers.get_all("content-type") {
            any = true;
            if let Ok(strict) = MediaType::parse(value) {
                framing.essence(strict.type_(), strict.subtype());
                if let Some(boundary) = strict.param("boundary") {
                    framing.boundary(boundary);
                }
            }
            let tolerant = parse_content_type(value);
            framing.essence(&tolerant.ty, &tolerant.subtype);
            if let Some(boundary) = tolerant.boundary() {
                framing.boundary(boundary);
            }
            // Each RFC 2231 representation read on its own, since the
            // tolerant reader keeps one where they conflict: every plain
            // `boundary`, every unsectioned `boundary*`, and the sectioned
            // family (`boundary*0=b; boundary*1=c` beside `boundary*=z`).
            // A repeated section index has no reading every receiver
            // shares (the decoder keeps the first, another reader the last),
            // so it makes the framing ambiguous rather than one guess.
            let mut sections = Vec::new();
            let mut indices = HashSet::new();
            for (name, boundary) in tokenize(value).1 {
                let lower = name.to_ascii_lowercase();
                match lower.strip_prefix("boundary") {
                    Some("") => framing.boundary(&boundary),
                    Some("*") => {
                        for (_, decoded) in decode_rfc2231_params(&[(lower, boundary)]) {
                            framing.boundary(&decoded);
                        }
                    }
                    Some(rest) if rest.starts_with('*') => {
                        let index = rest.trim_matches('*').to_owned();
                        if !indices.insert(index) {
                            framing.ambiguous = true;
                        }
                        sections.push((lower, boundary));
                    }
                    _ => {}
                }
            }
            for (_, decoded) in decode_rfc2231_params(&sections) {
                framing.boundary(&decoded);
            }
        }
        if !any && matches!(default, Implicit::Rfc822) {
            framing.encapsulated = true;
        }
        framing
    }

    fn essence(&mut self, ty: &str, subtype: &str) {
        match (ty, subtype) {
            ("multipart", subtype) => {
                if !self.multipart.iter().any(|known| known == subtype) {
                    if self.multipart.len() >= MAX_READINGS {
                        self.ambiguous = true;
                        return;
                    }
                    self.multipart.push(subtype.to_owned());
                }
            }
            ("message", "rfc822" | "global") => self.encapsulated = true,
            ("message", "global-headers") => self.global_headers = true,
            _ => {}
        }
    }

    fn boundary(&mut self, literal: &str) {
        if literal.is_empty() {
            return;
        }
        for spelling in boundary_spellings(literal) {
            if !self.boundaries.contains(&spelling) {
                // Collection stops at the cap, so a header holding thousands
                // of assignments costs no quadratic de-duplication.
                if self.boundaries.len() >= MAX_READINGS {
                    self.ambiguous = true;
                    return;
                }
                self.boundaries.push(spelling);
            }
        }
    }
}

/// Whether a caller's pre-assembled entity (header section, blank line, body)
/// can travel as its own bytes inside a 7bit container, `depth` levels down
/// in the finished message, with its MIME structure intact for a conforming
/// receiver. The renderer asks this before sending a `multipart/*` or
/// identity-only `message/*` attachment natively instead of as an
/// `application/octet-stream` file.
///
/// Two walks must both pass. The conforming walk reads each exposed entity
/// the one way RFC 2045 and 2046 allow and refuses anything else (see
/// [`conforming_entity`]). The union scan the DATA gate runs must find no
/// `binary` declaration, no raw UTF-8 header and no bound exceeded, starting
/// at the same depth, so nothing cleared here is refused at DATA for its own
/// structure. The entity bound is per attachment: several attachments that
/// each pass can together exceed the whole message's entity bound, and that
/// message is refused by the DATA gate rather than cleared.
///
/// The promise is structural only: a `multipart/signed` that passes has the
/// shape a verifier needs, not a signature anyone checked.
pub(crate) fn opaque_entity_sendable(raw: &[u8], depth: usize) -> bool {
    let mut entities = 0;
    conforming_entity(raw, Implicit::Text, depth, &mut entities)
        && Scan::read_at(raw, false, depth)
            .is_ok_and(|scan| !scan.requirements.binary && !scan.requirements.utf8_headers)
}

/// One entity under the conforming reading, inside a 7bit container:
///
/// - at most one Content-Type and one Content-Transfer-Encoding field; a
///   present Content-Type must parse under the outbound grammar, and a
///   present Content-Transfer-Encoding must be exactly one of the five RFC
///   2045 tokens, since a receiver resolves anything else its own way;
/// - the encoding must be one the media type permits (no base64 multipart)
///   and within the 7bit domain (RFC 2045 section 6.4);
/// - a quoted-printable or base64 entity is opaque and ends the walk;
/// - a multipart names one plain boundary, opens at least one part and
///   closes, and no line inside any part begins with its delimiter (RFC 2046
///   section 5.1.1: such a line splits the part for a prefix-matching
///   reader). A `multipart/signed` has exactly two parts, a `micalg`, and a
///   second part whose type is its `protocol`; a `multipart/encrypted` has
///   exactly two parts, the first typed as its `protocol` (RFC 1847
///   section 2);
/// - an identity `message/rfc822` or `message/global` is walked inside.
fn conforming_entity(raw: &[u8], default: Implicit, depth: usize, entities: &mut usize) -> bool {
    *entities += 1;
    if depth > MAX_DEPTH || *entities > MAX_ENTITIES {
        return false;
    }
    let split = crate::split_header_block(raw);
    let headers = HeaderMap::parse(split.header);
    let Some(media_type) = declared_media_type(&headers, default) else {
        return false;
    };
    let encoding = {
        let mut fields = headers.get_all("content-transfer-encoding");
        let first = fields.next();
        if fields.next().is_some() {
            return false;
        }
        match first {
            None => OutboundEncoding::SevenBit,
            Some(value) => match single_encoding_token(value) {
                Some(encoding) => encoding,
                None => return false,
            },
        }
    };
    if !MediaTypeEncodings::for_media_type(media_type.type_(), media_type.subtype())
        .allows(encoding)
    {
        return false;
    }
    match encoding {
        OutboundEncoding::Base64 | OutboundEncoding::QuotedPrintable => return true,
        OutboundEncoding::EightBit | OutboundEncoding::Binary => return false,
        _ => {}
    }
    let body = split.body;
    if media_type.type_() == "multipart" {
        let Ok(boundary) = media_type.multipart_boundary() else {
            return false;
        };
        let (parts, closed) = split_body(body, boundary.as_bytes(), Delimiters::Strict);
        if !closed || parts.is_empty() {
            return false;
        }
        let mut prefix = b"--".to_vec();
        prefix.extend_from_slice(boundary.as_bytes());
        if parts.iter().any(|part| {
            part.split(|byte| *byte == b'\n')
                .any(|line| line.starts_with(&prefix))
        }) {
            return false;
        }
        if !security_shape(&media_type, &parts) {
            return false;
        }
        // Checked before descending, so a body of many empty parts hits the
        // bound without being walked.
        if *entities + parts.len() > MAX_ENTITIES {
            return false;
        }
        let child_default = if media_type.subtype() == "digest" {
            Implicit::Rfc822
        } else {
            Implicit::Text
        };
        return parts
            .iter()
            .all(|part| conforming_entity(part, child_default, depth + 1, entities));
    }
    if media_type.is("message", "rfc822") || media_type.is("message", "global") {
        return conforming_entity(body, Implicit::Text, depth + 1, entities);
    }
    true
}

/// The entity's one declared media type under the outbound grammar, or its
/// RFC 2045 / 2046 default when it declares none.
fn declared_media_type(headers: &HeaderMap, default: Implicit) -> Option<MediaType> {
    let mut fields = headers.get_all("content-type");
    let first = fields.next();
    if fields.next().is_some() {
        return None;
    }
    match (first, default) {
        (Some(value), _) => MediaType::parse(value).ok(),
        (None, Implicit::Text) => MediaType::parse("text/plain; charset=us-ascii").ok(),
        (None, Implicit::Rfc822) => MediaType::parse("message/rfc822").ok(),
    }
}

/// A Content-Transfer-Encoding value that is exactly one RFC 2045 token,
/// comments aside.
fn single_encoding_token(value: &str) -> Option<OutboundEncoding> {
    if value.contains(';') {
        return None;
    }
    let (token, params) = tokenize(value);
    if !params.is_empty() {
        return None;
    }
    match token.to_ascii_lowercase().as_str() {
        "7bit" => Some(OutboundEncoding::SevenBit),
        "8bit" => Some(OutboundEncoding::EightBit),
        "binary" => Some(OutboundEncoding::Binary),
        "quoted-printable" => Some(OutboundEncoding::QuotedPrintable),
        "base64" => Some(OutboundEncoding::Base64),
        _ => None,
    }
}

/// RFC 1847 section 2 shape of a security multipart; any other multipart
/// passes.
fn security_shape(media_type: &MediaType, parts: &[&[u8]]) -> bool {
    let control = if media_type.is("multipart", "signed") {
        if media_type.param("micalg").is_none_or(str::is_empty) {
            return false;
        }
        1
    } else if media_type.is("multipart", "encrypted") {
        0
    } else {
        return true;
    };
    if parts.len() != 2 {
        return false;
    }
    let Some(protocol) = media_type
        .param("protocol")
        .and_then(|protocol| MediaType::parse(protocol).ok())
    else {
        return false;
    };
    let headers = HeaderMap::parse(crate::split_header_block(parts[control]).header);
    declared_media_type(&headers, Implicit::Text)
        .is_some_and(|declared| declared.essence() == protocol.essence())
}

/// The body parts of a multipart body, between its delimiter lines (RFC 2046
/// section 5.1.1). The line break before a delimiter belongs to the
/// delimiter. A missing close delimiter ends the last part at the end of the
/// body, as receivers read it.
fn multipart_parts<'a>(body: &'a [u8], boundary: &[u8]) -> Vec<&'a [u8]> {
    split_body(body, boundary, Delimiters::Strict).0
}

/// Which delimiter lines a multipart split accepts.
#[derive(Clone, Copy)]
pub(crate) enum Delimiters {
    /// RFC 2046: `--boundary`, an optional `--`, then only space or tab.
    Strict,
    /// `--boundary` followed by any run of ASCII whitespace or `-`, closing
    /// when the run starts with `--`. Recovery only: the tree parser uses it
    /// when no spelling of the boundary opens a part under `Strict`, so a
    /// malformed line never overrides conforming framing.
    Lenient,
}

/// One walk over a multipart body's lines: the body parts between delimiter
/// lines and whether a close delimiter was seen. Every opener yields a part,
/// empty included, and the walk stops at the first close, so a close before
/// any opener yields no parts. The wire scan and the inbound tree parser both
/// split here, so they read the same framing from the same bytes.
pub(crate) fn split_body<'a>(
    body: &'a [u8],
    boundary: &[u8],
    delimiters: Delimiters,
) -> (Vec<&'a [u8]>, bool) {
    let mut parts = Vec::new();
    let mut part_start: Option<usize> = None;
    let mut index = 0;
    while index < body.len() {
        let end = body[index..]
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(body.len(), |offset| index + offset);
        let line = &body[index..end];
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        let next = if end < body.len() { end + 1 } else { end };
        let found = match delimiters {
            Delimiters::Strict => delimiter(line, boundary),
            Delimiters::Lenient => lenient_delimiter(line, boundary),
        };
        if let Some(close) = found {
            if let Some(start) = part_start.take() {
                let mut stop = index;
                if stop > start && body[stop - 1] == b'\n' {
                    stop -= 1;
                    if stop > start && body[stop - 1] == b'\r' {
                        stop -= 1;
                    }
                }
                parts.push(&body[start..stop.max(start)]);
            }
            if close {
                return (parts, true);
            }
            part_start = Some(next);
        }
        index = next;
    }
    if let Some(start) = part_start {
        parts.push(&body[start..]);
    }
    (parts, false)
}

/// `Some(is_close)` when `line` is a delimiter line under [`Delimiters::Lenient`].
fn lenient_delimiter(line: &[u8], boundary: &[u8]) -> Option<bool> {
    let rest = line.strip_prefix(b"--")?.strip_prefix(boundary)?;
    rest.iter()
        .all(|byte| byte.is_ascii_whitespace() || *byte == b'-')
        .then(|| rest.starts_with(b"--"))
}

/// `Some(is_close)` when `line` is a delimiter line for `boundary`.
fn delimiter(line: &[u8], boundary: &[u8]) -> Option<bool> {
    let rest = line.strip_prefix(b"--")?.strip_prefix(boundary)?;
    let (close, rest) = match rest.strip_prefix(b"--") {
        Some(rest) => (true, rest),
        None => (false, rest),
    };
    rest.iter()
        .all(|byte| matches!(*byte, b' ' | b'\t'))
        .then_some(close)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scan(raw: &str) -> WireRequirements {
        scan_wire_requirements(raw.as_bytes()).unwrap()
    }

    #[test]
    fn plain_ascii_message_needs_nothing() {
        assert_eq!(
            scan("Subject: hi\r\n\r\nbody \u{e9}\r\n"),
            WireRequirements::default()
        );
    }

    #[test]
    fn top_level_utf8_header_needs_smtputf8() {
        let found = scan("Reply-To: jos\u{e9}@example.org\r\n\r\nbody\r\n");
        assert!(found.utf8_headers);
        assert!(!found.binary);
    }

    #[test]
    fn binary_root_needs_binarymime_even_when_ascii() {
        let found = scan("Content-Transfer-Encoding: Binary\r\n\r\na\0b");
        assert!(found.binary);
        assert!(!found.utf8_headers);
    }

    #[test]
    fn a_terminal_lone_cr_keeps_the_header_verdict() {
        // The submission split leaves a final lone CR in the header block;
        // the declaration before it is still read, at the root and nested.
        assert!(scan("Content-Transfer-Encoding: binary\r\n\r").binary);
        let nested = "Content-Type: multipart/mixed; boundary=b\r\n\r\n--b\r\n\
                      Content-Transfer-Encoding: binary\r\n\r\n--b--\r\n";
        assert!(scan(nested).binary);
    }

    #[test]
    fn nested_parts_and_encapsulated_messages_are_walked() {
        let raw = "Content-Type: multipart/mixed; boundary=\"b1\"\r\n\r\n\
                   preamble \u{e9}\r\n--b1\r\nContent-Type: text/plain\r\n\r\nhi\r\n\
                   --b1\r\nContent-Type: message/rfc822\r\nContent-Transfer-Encoding: 8bit\r\n\r\n\
                   Subject: plain\r\nContent-Type: multipart/mixed; boundary=b2\r\n\r\n\
                   --b2\r\nContent-Description: r\u{e9}sum\u{e9}\r\n\r\nx\r\n--b2--\r\n\
                   --b1--\r\nepilogue\r\n";
        assert!(scan(raw).utf8_headers);
    }

    #[test]
    fn digest_children_default_to_message_rfc822() {
        let raw = "Content-Type: multipart/digest; boundary=d\r\n\r\n\
                   --d\r\n\r\nSubject: caf\u{e9}\r\n\r\nbody\r\n--d--\r\n";
        assert!(scan(raw).utf8_headers);
        let mixed = raw.replace("digest", "mixed");
        assert!(!scan(&mixed).utf8_headers);
    }

    #[test]
    fn binary_part_is_found_below_the_root() {
        let raw = "Content-Type: multipart/mixed; boundary=b\r\n\
                   Content-Transfer-Encoding: binary\r\n\r\n--b\r\n\
                   Content-Type: application/octet-stream\r\nContent-Transfer-Encoding: binary\r\n\r\n\
                   \0\0\r\n--b--\r\n";
        assert!(scan(raw).binary);
        let raw = "Content-Type: multipart/mixed; boundary=b\r\n\r\n--b\r\n\
                   Content-Transfer-Encoding: binary\r\n\r\nx\r\n--b--\r\n";
        assert!(scan(raw).binary);
    }

    #[test]
    fn encoded_message_parts_are_opaque() {
        let raw = "Content-Type: multipart/mixed; boundary=b\r\n\r\n--b\r\n\
                   Content-Type: message/global\r\nContent-Transfer-Encoding: base64\r\n\r\n\
                   U3ViamVjdDog\r\n--b--\r\n";
        assert_eq!(scan(raw), WireRequirements::default());
        // An 8bit body of an encapsulated message is not header content.
        let raw = "Content-Type: message/rfc822\r\nContent-Transfer-Encoding: 8bit\r\n\r\n\
                   Subject: ascii\r\n\r\nbody \u{e9}\r\n";
        assert_eq!(scan(raw), WireRequirements::default());
    }

    #[test]
    fn global_headers_body_is_a_header_section() {
        let raw = "Content-Type: message/global-headers\r\nContent-Transfer-Encoding: 8bit\r\n\r\n\
                   From: jos\u{e9}@example.org\r\n";
        assert!(scan(raw).utf8_headers);
    }

    /// A `binary` child delimited by `--b`, under the given Content-Type.
    fn binary_child_under(content_type: &str) -> bool {
        let raw = format!(
            "Content-Type: {content_type}\r\n\r\n--b\r\n\
             Content-Transfer-Encoding: binary\r\n\r\nx\r\n--b--\r\n"
        );
        scan(&raw).binary
    }

    #[test]
    fn framing_is_read_the_way_a_conforming_receiver_reads_it() {
        // Encoded-word-shaped boundary: the literal is the delimiter.
        let raw = "Content-Type: multipart/mixed; boundary=\"=?UTF-8?B?Yg==?=\"\r\n\r\n\
                   --=?UTF-8?B?Yg==?=\r\nContent-Transfer-Encoding: binary\r\n\r\nx\r\n\
                   --=?UTF-8?B?Yg==?=--\r\n";
        assert!(scan(raw).binary);
        // Comments in the type and after the boundary, ASCII or not.
        assert!(binary_child_under("multipart/mixed (x); boundary=b"));
        assert!(binary_child_under(
            "multipart/mixed (caf\u{e9}); boundary=b"
        ));
        assert!(binary_child_under("multipart/mixed (a;b); boundary=b"));
        assert!(binary_child_under(
            "multipart/mixed; boundary=b (caf\u{e9})"
        ));
        // An RFC 2231 continuation the outbound grammar will not frame on.
        let raw = "Content-Type: multipart/mixed; boundary*0=b; boundary*1=c\r\n\r\n\
                   --bc\r\nContent-Transfer-Encoding: binary\r\n\r\nx\r\n--bc--\r\n";
        assert!(scan(raw).binary);
    }

    #[test]
    fn every_reading_of_ambiguous_framing_is_walked() {
        // A plain boundary beside a conflicting extended one.
        assert!(binary_child_under(
            "multipart/mixed; boundary=b; boundary*=us-ascii''z"
        ));
        assert!(binary_child_under(
            "multipart/mixed; boundary=z; boundary*=us-ascii''b"
        ));
        // A broken sender delimiting with the decoded encoded-word spelling.
        assert!(binary_child_under(
            "multipart/mixed; boundary=\"=?UTF-8?B?Yg==?=\""
        ));
        // Two resolved extended families.
        let raw = "Content-Type: multipart/mixed; boundary*=us-ascii''z; boundary*0=b; boundary*1=c\r\n\r\n\
                   --bc\r\nContent-Transfer-Encoding: binary\r\n\r\nx\r\n--bc--\r\n";
        assert!(scan(raw).binary);
        // A comment after a quoted text parameter neither swallows the
        // real boundary nor contributes a fake one.
        assert!(binary_child_under(
            "multipart/mixed; name=\"a\" (caf\u{e9}; junk=\"); boundary=b"
        ));
        let raw = "Content-Type: multipart/mixed; name=\"a\" (n; boundary=z; n); boundary=b\r\n\r\n\
                   --z\r\nContent-Transfer-Encoding: binary\r\n\r\nx\r\n--z--\r\n";
        assert!(!scan(raw).binary);
        // Same for an unquoted text parameter and a leading comment.
        let raw = "Content-Type: multipart/mixed; name=x (n; boundary=z; n); boundary=b\r\n\r\n\
                   --z\r\nContent-Transfer-Encoding: binary\r\n\r\nx\r\n--z--\r\n";
        assert!(!scan(raw).binary);
        assert!(binary_child_under(
            "multipart/mixed; name=(caf\u{e9}; junk=\") \"a\"; boundary=b"
        ));
        assert!(binary_child_under(
            "multipart/mixed; name=(caf\u{e9}) \"a; junk=\"; boundary=b"
        ));
        // A repeated section index has no one reading.
        let raw =
            "Content-Type: multipart/mixed; boundary*0=z; boundary*0=b; boundary*1=c\r\n\r\nx\r\n";
        assert_eq!(scan_wire_requirements(raw.as_bytes()), Err(Unclassifiable));
        // Duplicate Content-Type fields.
        let raw = "Content-Type: text/plain\r\nContent-Type: multipart/mixed; boundary=b\r\n\r\n\
                   --b\r\nContent-Transfer-Encoding: binary\r\n\r\nx\r\n--b--\r\n";
        assert!(scan(raw).binary);
    }

    #[test]
    fn too_many_framing_readings_are_unclassifiable() {
        let mut content_type = "multipart/mixed".to_owned();
        for index in 0..=MAX_READINGS {
            content_type.push_str(&format!("; boundary=b{index}"));
        }
        let raw = format!("Content-Type: {content_type}\r\n\r\nbody\r\n");
        assert_eq!(scan_wire_requirements(raw.as_bytes()), Err(Unclassifiable));
    }

    #[test]
    fn transfer_encoding_comments_are_comments() {
        let found = scan("Content-Transfer-Encoding: binary (raw)\r\n\r\nx");
        assert!(found.binary);
        let raw = "Content-Type: message/rfc822\r\nContent-Transfer-Encoding: 8bit (x)\r\n\r\n\
                   Subject: caf\u{e9}\r\n\r\nbody\r\n";
        assert!(scan(raw).utf8_headers);
        // A comment separates; it never joins fragments into a keyword.
        assert!(!scan("Content-Transfer-Encoding: bi(x)nary\r\n\r\nx").binary);
    }

    #[test]
    fn excessive_nesting_is_unclassifiable() {
        let mut raw = String::new();
        for _ in 0..=MAX_DEPTH + 1 {
            raw.push_str("Content-Type: message/rfc822\r\n\r\n");
        }
        raw.push_str("Subject: x\r\n\r\nbody\r\n");
        assert_eq!(scan_wire_requirements(raw.as_bytes()), Err(Unclassifiable));
    }
}

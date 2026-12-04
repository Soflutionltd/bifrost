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

use crate::header::HeaderMap;
use crate::params::parse_content_type;

/// Nesting depth past which a message is unclassifiable.
const MAX_DEPTH: usize = 64;
/// Entity count past which a message is unclassifiable.
const MAX_ENTITIES: usize = 10_000;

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
        f.write_str("message MIME structure is too deep or has too many parts to classify")
    }
}

impl std::error::Error for Unclassifiable {}

/// Classify a complete serialized message (header section, blank line, body).
///
/// # Errors
///
/// [`Unclassifiable`] when the exposed structure exceeds the scan bounds.
pub fn scan_wire_requirements(raw: &[u8]) -> Result<WireRequirements, Unclassifiable> {
    let mut scan = Scan {
        requirements: WireRequirements::default(),
        entities: 0,
    };
    scan.entity(raw, Implicit::Text, 0)?;
    Ok(scan.requirements)
}

#[derive(Clone, Copy)]
enum Implicit {
    Text,
    Rfc822,
}

struct Scan {
    requirements: WireRequirements,
    entities: usize,
}

impl Scan {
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
        let (header, body) = split_entity(raw);
        if !header.is_ascii() {
            self.requirements.utf8_headers = true;
        }
        let headers = HeaderMap::parse(header);
        let encoding = headers
            .get("content-transfer-encoding")
            .map(|value| value.trim().to_ascii_lowercase());
        if encoding.as_deref() == Some("binary") {
            self.requirements.binary = true;
        }
        let identity = matches!(encoding.as_deref(), None | Some("7bit" | "8bit" | "binary"));
        if !identity {
            return Ok(());
        }
        let (ty, subtype, boundary) = match headers.get("content-type") {
            Some(value) => {
                let parsed = parse_content_type(value);
                let boundary = parsed.boundary().map(str::to_owned);
                (parsed.ty, parsed.subtype, boundary)
            }
            None => match default {
                Implicit::Text => return Ok(()),
                Implicit::Rfc822 => ("message".to_owned(), "rfc822".to_owned(), None),
            },
        };
        match (ty.as_str(), subtype.as_str()) {
            ("multipart", subtype) => {
                let Some(boundary) = boundary.filter(|b| !b.is_empty()) else {
                    return Ok(());
                };
                let child_default = if subtype == "digest" {
                    Implicit::Rfc822
                } else {
                    Implicit::Text
                };
                for part in multipart_parts(body, boundary.as_bytes()) {
                    self.entity(part, child_default, depth + 1)?;
                }
            }
            ("message", "rfc822" | "global") => self.entity(body, Implicit::Text, depth + 1)?,
            ("message", "global-headers") => {
                // The whole body is a header section (RFC 6533 section 4.3).
                if !body.is_ascii() {
                    self.requirements.utf8_headers = true;
                }
            }
            _ => {}
        }
        Ok(())
    }
}

/// Split an entity at the first empty line. Without one, the entity is all
/// header section; an entity starting with an empty line has none.
fn split_entity(raw: &[u8]) -> (&[u8], &[u8]) {
    let mut index = 0;
    while index < raw.len() {
        let end = raw[index..]
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(raw.len(), |offset| index + offset);
        let line = &raw[index..end];
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        let next = if end < raw.len() { end + 1 } else { end };
        if line.is_empty() {
            return (&raw[..index], &raw[next..]);
        }
        index = next;
    }
    (raw, &[])
}

/// The body parts of a multipart body, between its delimiter lines (RFC 2046
/// section 5.1.1). The line break before a delimiter belongs to the
/// delimiter. A missing close delimiter ends the last part at the end of the
/// body, as receivers read it.
fn multipart_parts<'a>(body: &'a [u8], boundary: &[u8]) -> Vec<&'a [u8]> {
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
        if let Some(close) = delimiter(line, boundary) {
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
                return parts;
            }
            part_start = Some(next);
        }
        index = next;
    }
    if let Some(start) = part_start {
        parts.push(&body[start..]);
    }
    parts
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

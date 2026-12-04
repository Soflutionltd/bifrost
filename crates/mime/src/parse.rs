use bytes::Bytes;

use super::charset::decode_charset;
use super::header::{HeaderMap, split_headers};
use super::limits::{Defect, MimeLimits};
use super::params::{ContentType, parse_content_type, parse_disposition};
use super::transfer::{TransferEncoding, decode_transfer};
use super::wire::{Delimiters, split_body};

/// Transfer-decoded contents of a MIME entity.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum PartBody {
    Leaf(Vec<u8>),
    Multipart(Vec<MimePart>),
    Embedded {
        raw: Bytes,
        message: Box<ParsedMessage>,
    },
}

#[derive(Debug, Clone)]
pub struct MimePart {
    pub headers: HeaderMap,
    pub content_type: ContentType,
    pub encoding: TransferEncoding,
    pub disposition: String,
    pub filename: Option<String>,
    pub content_id: Option<String>,
    pub description: Option<String>,
    pub body: PartBody,
}

impl MimePart {
    pub fn text(&self) -> Option<String> {
        self.text_with(&MimeLimits::default(), &mut Vec::new())
    }

    pub fn text_with(&self, limits: &MimeLimits, defects: &mut Vec<Defect>) -> Option<String> {
        let PartBody::Leaf(bytes) = &self.body else {
            return None;
        };
        let text = decode_charset(
            self.content_type.charset().unwrap_or("us-ascii"),
            bytes,
            defects,
        );
        if text.len() <= limits.max_text_bytes {
            return Some(text);
        }
        defects.push(Defect::TextTruncated);
        let mut end = limits.max_text_bytes.min(text.len());
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        Some(text[..end].to_owned())
    }

    pub fn bytes(&self) -> Option<&[u8]> {
        match &self.body {
            PartBody::Leaf(bytes) => Some(bytes),
            _ => None,
        }
    }
    pub fn is_multipart(&self) -> bool {
        matches!(self.body, PartBody::Multipart(_))
    }
    pub fn is_attachment(&self) -> bool {
        self.disposition == "attachment"
            || self.filename.is_some()
            || (self.content_type.ty != "text" && self.content_type.ty != "multipart")
    }
}

#[derive(Debug, Clone)]
pub struct ParsedMessage {
    pub headers: HeaderMap,
    pub root: MimePart,
    pub defects: Vec<Defect>,
}

pub fn parse_message(raw: &[u8]) -> ParsedMessage {
    parse_message_with_limits(raw, MimeLimits::default())
}

pub fn parse_message_with_limits(raw: &[u8], limits: MimeLimits) -> ParsedMessage {
    let mut defects = Vec::new();
    let raw = if raw.len() > limits.max_input_bytes {
        defects.push(Defect::Truncated);
        &raw[..limits.max_input_bytes]
    } else {
        raw
    };
    let mut count = 0;
    let root = parse_entity(
        raw,
        ContentType::text_plain_us_ascii(),
        0,
        &mut count,
        &limits,
        &mut defects,
    );
    ParsedMessage {
        headers: root.headers.clone(),
        root,
        defects,
    }
}

fn parse_entity(
    raw: &[u8],
    default_type: ContentType,
    depth: usize,
    count: &mut usize,
    limits: &MimeLimits,
    defects: &mut Vec<Defect>,
) -> MimePart {
    *count += 1;
    let (headers, body) = split_headers(raw, limits, defects);
    let mut content_type = headers
        .get("Content-Type")
        .map(parse_content_type)
        .unwrap_or(default_type);
    let encoding = headers
        .get("Content-Transfer-Encoding")
        .map(TransferEncoding::from_token)
        .unwrap_or(TransferEncoding::SevenBit);
    let (disposition, disposition_params) = headers
        .get("Content-Disposition")
        .map(parse_disposition)
        .unwrap_or_default();
    let filename = disposition_params
        .iter()
        .find(|(key, _)| key == "filename")
        .map(|(_, value)| value.as_str())
        .or_else(|| content_type.param("name"))
        // Both parameter readers already RFC 2047-decode a plain value; a
        // second pass here would decode an RFC 2231 value whose literal text
        // merely looks like an encoded word.
        .map(sanitize_filename)
        .filter(|value| !value.is_empty());
    let content_id = headers
        .get("Content-ID")
        .map(|value| value.trim().trim_matches(['<', '>']).to_owned())
        .filter(|value| !value.is_empty());
    let description = headers.get_decoded("Content-Description");
    let decoded = decode_transfer(encoding, &body, defects);
    if matches!(encoding, TransferEncoding::Unknown) {
        content_type = ContentType {
            ty: "application".into(),
            subtype: "octet-stream".into(),
            params: Vec::new(),
        };
    }
    let is_multipart = content_type.ty == "multipart";
    let body = if is_multipart {
        let spellings = content_type.boundary_spellings();
        if !spellings.is_empty() {
            if depth >= limits.max_depth {
                defects.push(Defect::DepthExceeded);
                PartBody::Leaf(decoded)
            } else if *count >= limits.max_parts {
                defects.push(Defect::PartCountExceeded);
                PartBody::Leaf(decoded)
            } else {
                let (segments, closed) = split_multipart(&decoded, &spellings);
                if !closed {
                    defects.push(Defect::Truncated);
                }
                let child_default = if content_type.subtype == "digest" {
                    ContentType::message_rfc822()
                } else {
                    ContentType::text_plain_us_ascii()
                };
                let mut children = Vec::new();
                for segment in segments {
                    if *count >= limits.max_parts {
                        defects.push(Defect::PartCountExceeded);
                        break;
                    }
                    children.push(parse_entity(
                        &segment,
                        child_default.clone(),
                        depth + 1,
                        count,
                        limits,
                        defects,
                    ));
                }
                PartBody::Multipart(children)
            }
        } else {
            defects.push(Defect::MissingBoundary);
            PartBody::Leaf(decoded)
        }
    } else if content_type.ty == "message" && content_type.subtype == "rfc822" {
        // The embedded message shares the ENCLOSING depth and part budget. A
        // fresh budget per nesting level (which a plain `parse_message` call
        // here would give it) means a chain of `message/rfc822` wrappers
        // recurses as deep as the input is long, which is a stack overflow on
        // hostile mail rather than a bounded parse.
        if depth >= limits.max_depth {
            defects.push(Defect::DepthExceeded);
            PartBody::Leaf(decoded)
        } else if *count >= limits.max_parts {
            defects.push(Defect::PartCountExceeded);
            PartBody::Leaf(decoded)
        } else {
            let mut inner_defects = Vec::new();
            let inner = parse_entity(
                &decoded,
                ContentType::text_plain_us_ascii(),
                depth + 1,
                count,
                limits,
                &mut inner_defects,
            );
            defects.extend(inner_defects.iter().cloned());
            PartBody::Embedded {
                raw: Bytes::from(decoded),
                message: Box::new(ParsedMessage {
                    headers: inner.headers.clone(),
                    root: inner,
                    defects: inner_defects,
                }),
            }
        }
    } else {
        PartBody::Leaf(decoded)
    };
    MimePart {
        headers,
        content_type,
        encoding,
        disposition,
        filename,
        content_id,
        description,
        body,
    }
}

fn sanitize_filename(value: &str) -> String {
    value
        .chars()
        .filter(|ch| !ch.is_control() && !matches!(*ch, '/' | '\\'))
        .collect::<String>()
        .trim()
        .to_owned()
}

/// Frames a multipart body on the first reading that opens a part: the
/// literal boundary under RFC 2046 delimiters (the reading the wire scan and
/// every conforming receiver use), then the decoded encoded-word spelling
/// under RFC 2046 delimiters, then each spelling under lenient delimiters
/// (`--b-`, trailing junk whitespace). The lenient readings run only when no
/// spelling opens a part conformingly, so a malformed preamble line such as
/// `--b-` or `--b---` can never open or close the multipart ahead of real
/// framing; they exist because a mail user shown a broken sender's message
/// expects its content, not an empty body. When nothing opens a part, the
/// lenient literal reading stands, keeping its close flag (`--b--` alone is
/// an empty, closed multipart, not a truncated one).
fn split_multipart(body: &[u8], spellings: &[String]) -> (Vec<Vec<u8>>, bool) {
    let readings = [Delimiters::Strict, Delimiters::Lenient]
        .into_iter()
        .flat_map(|delimiters| spellings.iter().map(move |spelling| (spelling, delimiters)));
    let mut fallback = None;
    let mut chosen = None;
    for (spelling, delimiters) in readings {
        let split = split_body(body, spelling.as_bytes(), delimiters);
        if !split.0.is_empty() {
            chosen = Some(split);
            break;
        }
        if fallback.is_none() && matches!(delimiters, Delimiters::Lenient) {
            fallback = Some(split);
        }
    }
    let (parts, closed) = chosen.or(fallback).unwrap_or_default();
    let last = parts.len().saturating_sub(1);
    let parts = parts
        .into_iter()
        .enumerate()
        .map(|(index, part)| {
            // With no close delimiter, nothing owns the final line break, so
            // the last part drops it as a truncated part always has.
            if !closed && index == last {
                trim_final_newline(part.to_vec())
            } else {
                part.to_vec()
            }
        })
        .collect();
    (parts, closed)
}

fn trim_final_newline(mut value: Vec<u8>) -> Vec<u8> {
    if value.ends_with(b"\n") {
        value.pop();
        if value.ends_with(b"\r") {
            value.pop();
        }
    }
    value
}

#[cfg(test)]
#[path = "parse_tests.rs"]
mod tests;

//! MIME content-type and RFC 2231 parameter handling.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};

use super::charset::hex_digit;
use super::limits::MimeLimits;
use super::words::decode_encoded_words;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContentType {
    pub ty: String,
    pub subtype: String,
    pub params: Vec<(String, String)>,
}

impl ContentType {
    pub fn essence(&self) -> String {
        format!("{}/{}", self.ty, self.subtype)
    }

    pub fn param(&self, name: &str) -> Option<&str> {
        self.params
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    pub fn charset(&self) -> Option<&str> {
        self.param("charset")
    }
    /// The literal boundary, never RFC 2047-decoded.
    pub fn boundary(&self) -> Option<&str> {
        self.param("boundary")
    }

    /// The nonempty spellings a reader might frame this entity's parts on:
    /// the literal boundary first, then, when it is shaped like encoded words
    /// and decodes to something else, the decoded spelling a broken sender
    /// may have delimited with.
    pub fn boundary_spellings(&self) -> Vec<String> {
        let Some(literal) = self.boundary().filter(|value| !value.is_empty()) else {
            return Vec::new();
        };
        boundary_spellings(literal)
    }

    pub fn text_plain_us_ascii() -> Self {
        Self {
            ty: "text".into(),
            subtype: "plain".into(),
            params: vec![("charset".into(), "us-ascii".into())],
        }
    }

    pub(crate) fn message_rfc822() -> Self {
        Self {
            ty: "message".into(),
            subtype: "rfc822".into(),
            params: Vec::new(),
        }
    }
}

/// `literal`, then its RFC 2047-decoded spelling when that differs and is
/// nonempty.
pub(crate) fn boundary_spellings(literal: &str) -> Vec<String> {
    let mut spellings = vec![literal.to_owned()];
    if literal.contains("=?") && literal.contains("?=") {
        let decoded = decode_encoded_words(literal.as_bytes());
        if !decoded.is_empty() && decoded != literal {
            spellings.push(decoded);
        }
    }
    spellings
}

pub fn parse_content_type(value: &str) -> ContentType {
    let (head, params) = tokenize(value);
    let Some((ty, subtype)) = head.split_once('/') else {
        return ContentType::text_plain_us_ascii();
    };
    if !is_token(ty.trim()) || !is_token(subtype.trim()) {
        return ContentType::text_plain_us_ascii();
    }
    ContentType {
        ty: ty.trim().to_ascii_lowercase(),
        subtype: subtype.trim().to_ascii_lowercase(),
        params: decode_rfc2231_params(&params)
            .into_iter()
            .map(|(name, value)| (name.to_ascii_lowercase(), value))
            .collect(),
    }
}

pub fn parse_disposition(value: &str) -> (String, Vec<(String, String)>) {
    let (head, params) = tokenize(value);
    let disposition = if is_token(head.trim()) {
        head.trim().to_ascii_lowercase()
    } else {
        String::new()
    };
    let params = decode_rfc2231_params(&params)
        .into_iter()
        .map(|(name, value)| (name.to_ascii_lowercase(), value))
        .collect();
    (disposition, params)
}

fn is_token(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b > 32 && b < 127 && !b"()<>@,;:\\\"/[]?=".contains(&b))
}

/// Skip the RFC 822 comment opening at `bytes[i]` (nested, with
/// quoted-pairs). An unterminated comment runs to the end of the field.
fn skip_comment(bytes: &[u8], mut i: usize) -> usize {
    let mut depth = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 1,
            b'(' => depth += 1,
            b')' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return i + 1;
                }
            }
            _ => {}
        }
        i += 1;
    }
    bytes.len()
}

/// Read from `*i` to the next `;` (or `=`, when `stop_at_eq`). A
/// parenthesized run never ends the segment, so a `;` inside it starts no
/// parameter whichever way it is read. With `comments` it is an RFC 822
/// comment, a separator replaced by a space; without, it is kept verbatim.
fn read_segment(value: &str, i: &mut usize, stop_at_eq: bool, comments: bool) -> String {
    let bytes = value.as_bytes();
    let mut out = String::new();
    let mut start = *i;
    while *i < bytes.len() {
        match bytes[*i] {
            b';' => break,
            b'=' if stop_at_eq => break,
            b'(' => {
                let end = skip_comment(bytes, *i);
                if comments {
                    out.push_str(&value[start..*i]);
                    out.push(' ');
                    start = end;
                }
                *i = end;
                continue;
            }
            _ => {}
        }
        *i += 1;
    }
    out.push_str(&value[start..*i]);
    out
}

/// Whether a parameter's value is human text that broken senders leave
/// unquoted with parentheses in it (`filename=report (1).pdf`). Those
/// unquoted values keep a parenthesized run verbatim; every other value,
/// anything after a closing quote, and the
/// type, subtype and names, read a parenthesized run as the RFC 822 comment
/// it is (RFC 2045 section 5.1), so `boundary=b (note)` frames on `b`, the
/// way the outbound grammar and a conforming receiver read it.
fn is_text_param(name: &str) -> bool {
    let base = name.split('*').next().unwrap_or(name);
    base.eq_ignore_ascii_case("name") || base.eq_ignore_ascii_case("filename")
}

/// Whether the parenthesized run at `bytes[i]` is followed, past white space
/// and further runs, by a quoted string. A text parameter keeps a leading run
/// verbatim (`filename=(1).pdf`), but before a quote the run is a comment,
/// and the value must be read as the quoted string so a `;` inside it starts
/// no parameter.
/// Returns the quote's offset, so the caller advances there in one step.
fn comment_leads_a_quote(bytes: &[u8], mut i: usize) -> Option<usize> {
    while i < bytes.len() {
        match bytes[i] {
            b'(' => i = skip_comment(bytes, i),
            byte if byte.is_ascii_whitespace() => i += 1,
            b'"' => return Some(i),
            _ => return None,
        }
    }
    None
}

/// Whether a header value gives parameter `name` more than one value: a
/// repeated name, a plain or RFC 2231 extended form beside a continued one,
/// or a repeated continuation section. [`parse_content_type`] keeps one of
/// them, so a reader that must not let parameter order decide asks this
/// first. `name` compares ASCII case-insensitively.
#[must_use]
pub fn parameter_is_repeated(value: &str, name: &str) -> bool {
    let (_, params) = tokenize(value);
    let mut whole = 0usize;
    let mut sections = HashSet::new();
    for (key, _) in &params {
        let key = key.to_ascii_lowercase();
        match key.split_once('*') {
            None if key.eq_ignore_ascii_case(name) => whole += 1,
            Some((base, "")) if base.eq_ignore_ascii_case(name) => whole += 1,
            // Sections compare by the index the RFC 2231 decoder parses, so
            // `*0` and `*+0` are one section, as they are to the decoder.
            Some((base, suffix)) if base.eq_ignore_ascii_case(name) => {
                let index = suffix.strip_suffix('*').unwrap_or(suffix).parse::<u32>();
                if let Ok(index) = index
                    && !sections.insert(index)
                {
                    return true;
                }
            }
            _ => {}
        }
    }
    whole + usize::from(!sections.is_empty()) > 1
}

pub(crate) fn tokenize(value: &str) -> (String, Vec<(String, String)>) {
    let bytes = value.as_bytes();
    let mut i = 0;
    let head = read_segment(value, &mut i, false, true).trim().to_owned();
    let mut params = Vec::new();
    while i < bytes.len() {
        i += 1;
        let name = read_segment(value, &mut i, true, true);
        let name = name.trim();
        if i == bytes.len() || bytes[i] != b'=' {
            read_segment(value, &mut i, false, true);
            continue;
        }
        let comments = !is_text_param(name);
        i += 1;
        while i < bytes.len() {
            if bytes[i].is_ascii_whitespace() {
                i += 1;
            } else if bytes[i] == b'(' && comments {
                i = skip_comment(bytes, i);
            } else if bytes[i] == b'('
                && let Some(quote) = comment_leads_a_quote(bytes, i)
            {
                i = quote;
            } else {
                break;
            }
        }
        let mut decoded = String::new();
        if i < bytes.len() && bytes[i] == b'\"' {
            i += 1;
            // Accumulated as OCTETS, not `char`s: a quoted filename can carry
            // UTF-8, and casting each byte to `char` would latin1-mojibake it.
            let mut unquoted = Vec::new();
            while i < bytes.len() {
                match bytes[i] {
                    b'\"' => {
                        i += 1;
                        break;
                    }
                    b'\\' if i + 1 < bytes.len() => {
                        unquoted.push(bytes[i + 1]);
                        i += 2;
                    }
                    byte => {
                        unquoted.push(byte);
                        i += 1;
                    }
                }
            }
            decoded.push_str(&String::from_utf8_lossy(&unquoted));
            // Past the closing quote the value is over, text parameter or
            // not, so a parenthesized run is a comment: a `;` in it must not
            // start a parameter.
            read_segment(value, &mut i, false, true);
        } else {
            decoded.push_str(read_segment(value, &mut i, false, comments).trim());
        }
        if !name.is_empty() {
            params.push((name.to_owned(), decoded));
        }
    }
    (head, params)
}

enum KeyClass {
    StandaloneEncoded {
        base_name: String,
    },
    Continuation {
        base_name: String,
        index: u32,
        encoded: bool,
    },
}

fn classify_key(key: &str) -> Option<KeyClass> {
    let star = key.find('*')?;
    let base_name = key[..star].to_owned();
    let suffix = &key[star + 1..];
    if suffix.is_empty() {
        return Some(KeyClass::StandaloneEncoded { base_name });
    }
    let (digits, encoded) = suffix
        .strip_suffix('*')
        .map_or((suffix, false), |digits| (digits, true));
    if digits.len() > 1 && digits.starts_with('0') {
        return None;
    }
    Some(KeyClass::Continuation {
        base_name,
        index: digits.parse().ok()?,
        encoded,
    })
}

#[derive(Default)]
struct Group {
    original: String,
    result_index: usize,
    segments: BTreeMap<u32, (String, bool)>,
}

pub fn decode_rfc2231_params(params: &[(String, String)]) -> Vec<(String, String)> {
    decode_params(params, true)
}

/// Whether parameter `name`, once resolved the way a conforming reader
/// resolves it (quoted-pairs, RFC 2231 sections joined, an extended value
/// charset-decoded), holds an RFC 2047 word that decodes to something else.
/// RFC 2047 section 5 forbids encoded words in a parameter, so readers split
/// on such a value: a tolerant one decodes it and a conforming one does not.
/// Judged on the resolved value, so a word hidden behind a quoted-pair
/// (`"=\?..."`), split across sections or carried in an extended value is
/// caught as surely as a plain one. `name` compares ASCII case-insensitively.
pub(crate) fn parameter_has_encoded_word(value: &str, name: &str) -> bool {
    let (_, params) = tokenize(value);
    decode_params(&params, false)
        .into_iter()
        .filter(|(key, _)| key.eq_ignore_ascii_case(name))
        .any(|(_, value)| decode_encoded_words(value.as_bytes()) != value)
}

fn decode_params(params: &[(String, String)], rfc2047: bool) -> Vec<(String, String)> {
    let mut result = Vec::<Option<(String, String)>>::with_capacity(params.len());
    let mut groups = Vec::<Group>::new();
    let mut indices = HashMap::<String, usize>::new();
    let mut decoded = HashSet::<usize>::new();
    for (key, value) in params {
        match classify_key(key) {
            Some(KeyClass::StandaloneEncoded { base_name }) => {
                decoded.insert(result.len());
                result.push(Some((base_name, decode_charset_value(value))));
            }
            Some(KeyClass::Continuation {
                base_name,
                index,
                encoded: encoded_segment,
            }) => {
                let lower = base_name.to_ascii_lowercase();
                let group_index = *indices.entry(lower.clone()).or_insert_with(|| {
                    let result_index = result.len();
                    result.push(None);
                    groups.push(Group {
                        original: base_name.clone(),
                        result_index,
                        segments: BTreeMap::new(),
                    });
                    groups.len() - 1
                });
                let group = &mut groups[group_index];
                match group.segments.entry(index) {
                    Entry::Occupied(_) => {
                        tracing::warn!(
                            base_name = lower.as_str(),
                            index,
                            "duplicate RFC 2231 continuation index, keeping first value"
                        );
                    }
                    Entry::Vacant(slot) => {
                        slot.insert((value.clone(), encoded_segment));
                    }
                }
            }
            None => result.push(Some((key.clone(), value.clone()))),
        }
    }
    let cap = MimeLimits::default().max_header_bytes;
    for group in groups {
        let Some(_) = group.segments.get(&0) else {
            continue;
        };
        // Section 0 alone is the RFC 2231 initial section, the only one that
        // carries `charset'language'`; any later encoded section is
        // `extended-other-values`, percent-decoded only. Whether the result
        // counts as decoded (superseding a plain fallback, skipping RFC 2047)
        // is a separate fact from whether the charset label was empty:
        // `name*0*=''...` is decoded with no label.
        let mut charset = None;
        let mut any_encoded = false;
        let mut bytes = Vec::new();
        for (expected, (index, (value, encoded_segment))) in group.segments.into_iter().enumerate()
        {
            if usize::try_from(index).ok() != Some(expected) {
                break;
            }
            let addition = if encoded_segment && index == 0 {
                let (label, data) = split_charset_value(&value);
                charset = label;
                data
            } else if encoded_segment {
                percent_decode(&value)
            } else {
                value.into_bytes()
            };
            if bytes.len().saturating_add(addition.len()) > cap {
                tracing::warn!(
                    base_name = group.original.as_str(),
                    "RFC 2231 continuation exceeded allocation cap"
                );
                break;
            }
            any_encoded |= encoded_segment;
            bytes.extend_from_slice(&addition);
        }
        let value = charset.as_deref().map_or_else(
            || String::from_utf8_lossy(&bytes).into_owned(),
            |label| super::charset::decode_charset_lossy(label, &bytes),
        );
        if any_encoded {
            decoded.insert(group.result_index);
        }
        result[group.result_index] = Some((group.original, value));
    }
    let encoded_names: HashSet<String> = decoded
        .iter()
        .filter_map(|index| result.get(*index)?.as_ref())
        .map(|(key, _)| key.to_ascii_lowercase())
        .collect();
    let mut output = Vec::new();
    for (index, entry) in result.into_iter().enumerate() {
        let Some((key, mut value)) = entry else {
            continue;
        };
        if !decoded.contains(&index) && encoded_names.contains(&key.to_ascii_lowercase()) {
            continue;
        }
        // A boundary is framing, never text: its delimiter is the literal
        // value (RFC 2046 section 5.1.1), and RFC 2047 forbids encoded words
        // in a parameter anyway. A reader that wants the legacy decoded
        // spelling asks for it (`ContentType::boundary_spellings`).
        if rfc2047
            && !decoded.contains(&index)
            && !key.eq_ignore_ascii_case("boundary")
            && value.contains("=?")
            && value.contains("?=")
        {
            value = decode_encoded_words(value.as_bytes());
        }
        output.push((key, value));
    }
    output
}

fn decode_charset_value(value: &str) -> String {
    let (charset, bytes) = split_charset_value(value);
    charset.as_deref().map_or_else(
        || String::from_utf8_lossy(&bytes).into_owned(),
        |label| super::charset::decode_charset_lossy(label, &bytes),
    )
}

fn split_charset_value(value: &str) -> (Option<String>, Vec<u8>) {
    let Some(first) = value.find('\'') else {
        return (None, value.as_bytes().to_vec());
    };
    let Some(second_relative) = value[first + 1..].find('\'') else {
        return (None, value.as_bytes().to_vec());
    };
    let second = first + 1 + second_relative;
    let label = (!value[..first].is_empty()).then(|| value[..first].to_owned());
    (label, percent_decode(&value[second + 1..]))
}

fn percent_decode(value: &str) -> Vec<u8> {
    let bytes = value.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(high), Some(low)) = (hex_digit(bytes[i + 1]), hex_digit(bytes[i + 2]))
        {
            output.push(high << 4 | low);
            i += 3;
        } else {
            output.push(bytes[i]);
            i += 1;
        }
    }
    output
}

#[cfg(test)]
#[path = "params_tests.rs"]
mod tests;

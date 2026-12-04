//! The outbound Content-Type grammar: a strict RFC 2045 media type with a
//! canonical writer, shared by every door that composes or checks one
//! (the SMTP `ContentType` header, both multipart builder paths, the raw
//! body freeze and the renderer's attachment classification).
//!
//! The inbound reader ([`crate::parse_content_type`]) cannot serve here: it
//! recovers from malformed input and resolves RFC 2231 parameters, while an
//! outbound value must be refused when malformed and must keep its RFC 2231
//! sections literally, since they are what the recipient decodes.
//!
//! Parsing accepts everything RFC 2045 (with the RFC 5322 lexical rules it
//! inherits) and RFC 2231 allow: comments and folding white space between
//! tokens, quoted strings with quoted-pairs, empty quoted strings, and
//! extended or sectioned parameters. It refuses an empty type or subtype, a
//! trailing `;`, a parameter without `=`, non-ASCII and control octets, a
//! duplicate parameter name, and an RFC 2231 family a reader could resolve
//! two ways (a duplicate or missing section index, or an unsectioned
//! extended form next to sections). The model keeps type, full subtype
//! (any `+suffix` included) and parameter names lowercased, values exactly
//! as decoded; [`Display`](fmt::Display) writes the canonical spelling.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt;

/// RFC 2045 `tspecials`.
const TSPECIALS: &[u8] = b"()<>@,;:\\\"/[]?=";

/// An RFC 2045 token octet.
fn is_token_byte(byte: u8) -> bool {
    byte > b' ' && byte < 0x7f && !TSPECIALS.contains(&byte)
}

/// An RFC 2045 token: one or more token octets.
#[must_use]
pub fn is_token(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(is_token_byte)
}

/// An RFC 2046 boundary: 1 to 70 `bchars`, not ending in a space.
#[must_use]
pub fn is_boundary(value: &str) -> bool {
    const BCHARS_NO_SPACE: &[u8] =
        b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ'()+_,-./:=?";

    (1..=70).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte == b' ' || BCHARS_NO_SPACE.contains(&byte))
        && !value.ends_with(' ')
}

/// RFC 2231 `attribute-char`: a token octet other than `*`, `'` and `%`.
fn is_attribute_char(byte: u8) -> bool {
    is_token_byte(byte) && !matches!(byte, b'*' | b'\'' | b'%')
}

/// One `name=value` parameter, name lowercased.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parameter {
    name: Cow<'static, str>,
    value: Cow<'static, str>,
}

impl Parameter {
    /// A parameter from static text, for this module's constants, which
    /// vouch that `name` is a lowercase plain token and `value` printable
    /// ASCII. Not public: an unchecked constructor would let a caller build
    /// a media type the grammar refuses (two boundaries, say).
    const fn from_static(name: &'static str, value: &'static str) -> Self {
        Self {
            name: Cow::Borrowed(name),
            value: Cow::Borrowed(value),
        }
    }

    /// The lowercased name, RFC 2231 `*` markers and section index included.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The value: a quoted string's content with quoted-pairs decoded, or an
    /// RFC 2231 extended value exactly as written (never percent-decoded).
    #[must_use]
    pub fn value(&self) -> &str {
        &self.value
    }
}

/// The RFC 2231 reading of a parameter name.
struct NameShape<'a> {
    base: &'a str,
    section: Option<u32>,
    extended: bool,
}

fn name_shape(name: &str) -> Result<NameShape<'_>, MediaTypeError> {
    let Some((base, rest)) = name.split_once('*') else {
        // RFC 2231 narrows every attribute name to `attribute-char`.
        if !name.bytes().all(is_attribute_char) {
            return Err(MediaTypeError("malformed parameter name"));
        }
        return Ok(NameShape {
            base: name,
            section: None,
            extended: false,
        });
    };
    let bad = || MediaTypeError("malformed RFC 2231 parameter name");
    if base.is_empty() || !base.bytes().all(is_attribute_char) {
        return Err(bad());
    }
    if rest.is_empty() {
        return Ok(NameShape {
            base,
            section: None,
            extended: true,
        });
    }
    let (digits, extended) = match rest.strip_suffix('*') {
        Some(digits) => (digits, true),
        None => (rest, false),
    };
    if digits.is_empty()
        || !digits.bytes().all(|b| b.is_ascii_digit())
        || (digits.len() > 1 && digits.starts_with('0'))
    {
        return Err(bad());
    }
    let section = digits.parse().map_err(|_| bad())?;
    Ok(NameShape {
        base,
        section: Some(section),
        extended,
    })
}

/// RFC 2231 `extended-initial-value` (`initial`) or
/// `extended-other-values`: attribute-chars and `%XX` triplets, the initial
/// one led by `charset'language'`.
fn is_extended_value(value: &str, initial: bool) -> bool {
    let rest = if initial {
        let mut pieces = value.splitn(3, '\'');
        let (Some(charset), Some(language), Some(rest)) =
            (pieces.next(), pieces.next(), pieces.next())
        else {
            return false;
        };
        if !charset.bytes().all(is_attribute_char)
            // A language tag (RFC 5646): alphanumeric subtags joined by `-`.
            || !(language.is_empty()
                || language
                    .split('-')
                    .next()
                    .is_some_and(|primary| primary.bytes().all(|b| b.is_ascii_alphabetic()))
                    && language.split('-').all(|subtag| {
                        (1..=8).contains(&subtag.len())
                            && subtag.bytes().all(|b| b.is_ascii_alphanumeric())
                    }))
        {
            return false;
        }
        rest
    } else {
        value
    };
    let bytes = rest.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if !(bytes.get(index + 1).is_some_and(u8::is_ascii_hexdigit)
                && bytes.get(index + 2).is_some_and(u8::is_ascii_hexdigit))
            {
                return false;
            }
            index += 3;
        } else if is_attribute_char(bytes[index]) {
            index += 1;
        } else {
            return false;
        }
    }
    true
}

/// A refused media type, with what was wrong.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaTypeError(&'static str);

impl fmt::Display for MediaTypeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for MediaTypeError {}

/// A checked outbound media type. See the module docs for the grammar.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaType {
    ty: Cow<'static, str>,
    subtype: Cow<'static, str>,
    params: Cow<'static, [Parameter]>,
}

/// `charset=utf-8`, shared by the constants.
static CHARSET_UTF8: [Parameter; 1] = [Parameter::from_static("charset", "utf-8")];

impl MediaType {
    /// `text/plain; charset=utf-8`.
    pub const TEXT_PLAIN_UTF_8: MediaType = Self::from_static("text", "plain", &CHARSET_UTF8);

    /// `text/html; charset=utf-8`.
    pub const TEXT_HTML_UTF_8: MediaType = Self::from_static("text", "html", &CHARSET_UTF8);

    /// A media type from static parts, for this module's constants (see
    /// [`Parameter::from_static`] for why it is not public).
    const fn from_static(
        ty: &'static str,
        subtype: &'static str,
        params: &'static [Parameter],
    ) -> Self {
        Self {
            ty: Cow::Borrowed(ty),
            subtype: Cow::Borrowed(subtype),
            params: Cow::Borrowed(params),
        }
    }

    /// Parse a Content-Type field value. A folded value is accepted: a CRLF
    /// before white space is removed and the white space kept, so an HTAB
    /// inside a quoted string stays an HTAB.
    ///
    /// # Errors
    ///
    /// [`MediaTypeError`] when the value is not a legal, unambiguous media
    /// type (see the module docs).
    pub fn parse(value: &str) -> Result<Self, MediaTypeError> {
        let unfolded = unfold(value)?;
        Parser {
            bytes: unfolded.as_bytes(),
            at: 0,
        }
        .media_type()
    }

    /// The lowercased top-level type.
    #[must_use]
    pub fn type_(&self) -> &str {
        &self.ty
    }

    /// The lowercased full subtype, any `+suffix` included.
    #[must_use]
    pub fn subtype(&self) -> &str {
        &self.subtype
    }

    /// `type/subtype`, lowercased.
    #[must_use]
    pub fn essence(&self) -> String {
        format!("{}/{}", self.ty, self.subtype)
    }

    /// Whether this is exactly `ty/subtype` (ASCII case-insensitive).
    #[must_use]
    pub fn is(&self, ty: &str, subtype: &str) -> bool {
        self.ty.eq_ignore_ascii_case(ty) && self.subtype.eq_ignore_ascii_case(subtype)
    }

    /// Every parameter, in order.
    pub fn params(&self) -> impl Iterator<Item = &Parameter> {
        self.params.iter()
    }

    /// The value of the parameter spelled exactly `name` (case-insensitive).
    /// A plain name finds only the plain parameter, never its RFC 2231
    /// `name*` forms, which are looked up by their own spelling.
    #[must_use]
    pub fn param(&self, name: &str) -> Option<&str> {
        self.params
            .iter()
            .find(|param| param.name.eq_ignore_ascii_case(name))
            .map(Parameter::value)
    }

    /// This media type without any parameter of the RFC 2231 family `base`
    /// (the plain name and every `base*` form).
    #[must_use]
    pub fn without_family(&self, base: &str) -> Self {
        let params = self
            .params
            .iter()
            .filter(|param| !in_family(param.name(), base))
            .cloned()
            .collect::<Vec<_>>();
        Self {
            ty: self.ty.clone(),
            subtype: self.subtype.clone(),
            params: Cow::Owned(params),
        }
    }

    /// This media type with the whole `boundary` family replaced by one plain
    /// `boundary`, placed first so a boundary re-roll only ever replaces the
    /// same folding unit.
    ///
    /// # Errors
    ///
    /// [`MediaTypeError`] when `boundary` is not a legal RFC 2046 boundary.
    pub fn with_boundary(&self, boundary: &str) -> Result<Self, MediaTypeError> {
        if !is_boundary(boundary) {
            return Err(MediaTypeError(
                "multipart boundary must contain 1 to 70 RFC 2046 boundary characters and must not end in a space",
            ));
        }
        let mut stripped = self.without_family("boundary");
        stripped.params.to_mut().insert(
            0,
            Parameter {
                name: Cow::Borrowed("boundary"),
                value: Cow::Owned(boundary.to_owned()),
            },
        );
        Ok(stripped)
    }

    /// The framing rule every door shares for a `multipart/*` type whose body
    /// it does not frame itself: exactly one plain `boundary`, legal by
    /// RFC 2046, and no RFC 2231 `boundary*` form, which a reader would
    /// prefer to the plain one. None leaves the bytes unframed; two forms
    /// give recipients conflicting delimiters.
    ///
    /// # Errors
    ///
    /// [`MediaTypeError`] when the type is not multipart or its framing
    /// parameters break the rule.
    pub fn multipart_boundary(&self) -> Result<&str, MediaTypeError> {
        if self.ty != "multipart" {
            return Err(MediaTypeError("not a multipart media type"));
        }
        if self
            .params
            .iter()
            .any(|param| param.name.starts_with("boundary*"))
        {
            return Err(MediaTypeError(
                "a multipart Content-Type may not use an RFC 2231 boundary* parameter",
            ));
        }
        match self.param("boundary") {
            Some(boundary) if is_boundary(boundary) => Ok(boundary),
            _ => Err(MediaTypeError(
                "a multipart Content-Type needs exactly one valid RFC 2046 boundary",
            )),
        }
    }
}

fn in_family(name: &str, base: &str) -> bool {
    name.eq_ignore_ascii_case(base)
        || name
            .get(..base.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(base))
            && name.as_bytes().get(base.len()) == Some(&b'*')
}

impl fmt::Display for MediaType {
    /// The canonical spelling: `type/subtype; name=value`, a plain value as
    /// a token when it is one and a quoted string otherwise, an RFC 2231
    /// extended value as written. Each parameter is its own folding unit.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.ty, self.subtype)?;
        for param in self.params.iter() {
            write!(f, "; {}=", param.name)?;
            if param.name.ends_with('*') || is_token(&param.value) {
                f.write_str(&param.value)?;
            } else {
                f.write_str("\"")?;
                for ch in param.value.chars() {
                    if matches!(ch, '"' | '\\') {
                        f.write_str("\\")?;
                    }
                    write!(f, "{ch}")?;
                }
                f.write_str("\"")?;
            }
        }
        Ok(())
    }
}

/// RFC 5322 unfolding: CRLF before WSP is removed, the WSP kept. Any other
/// CR or LF, a control other than HTAB, or a non-ASCII octet is refused.
fn unfold(value: &str) -> Result<String, MediaTypeError> {
    let bytes = value.as_bytes();
    let mut out = String::with_capacity(value.len());
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if byte == b'\r'
            && bytes.get(index + 1) == Some(&b'\n')
            && matches!(bytes.get(index + 2), Some(b' ' | b'\t'))
        {
            index += 2;
            continue;
        }
        if !(byte == b'\t' || (b' '..0x7f).contains(&byte)) {
            return Err(MediaTypeError(
                "a Content-Type may hold only printable ASCII and folding white space",
            ));
        }
        out.push(byte as char);
        index += 1;
    }
    Ok(out)
}

struct Parser<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Parser<'_> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.at).copied()
    }

    /// Skip white space and (nested) comments.
    fn cfws(&mut self) -> Result<(), MediaTypeError> {
        loop {
            match self.peek() {
                Some(b' ' | b'\t') => self.at += 1,
                Some(b'(') => {
                    let mut depth = 0usize;
                    loop {
                        match self.peek() {
                            None => return Err(MediaTypeError("unterminated comment")),
                            Some(b'\\') => self.at += 2,
                            Some(b'(') => {
                                depth += 1;
                                self.at += 1;
                            }
                            Some(b')') => {
                                depth -= 1;
                                self.at += 1;
                                if depth == 0 {
                                    break;
                                }
                            }
                            Some(_) => self.at += 1,
                        }
                    }
                }
                _ => return Ok(()),
            }
        }
    }

    /// Zero or more token octets.
    fn token(&mut self) -> &str {
        let start = self.at;
        while self.peek().is_some_and(is_token_byte) {
            self.at += 1;
        }
        // Token octets are ASCII, so the slice is valid UTF-8.
        std::str::from_utf8(&self.bytes[start..self.at]).unwrap_or_default()
    }

    fn quoted(&mut self) -> Result<String, MediaTypeError> {
        self.at += 1;
        let mut out = String::new();
        loop {
            match self.peek() {
                None => return Err(MediaTypeError("unterminated quoted string")),
                Some(b'"') => {
                    self.at += 1;
                    return Ok(out);
                }
                Some(b'\\') => {
                    let Some(next) = self.bytes.get(self.at + 1) else {
                        return Err(MediaTypeError("unterminated quoted string"));
                    };
                    out.push(*next as char);
                    self.at += 2;
                }
                Some(byte) => {
                    out.push(byte as char);
                    self.at += 1;
                }
            }
        }
    }

    fn media_type(mut self) -> Result<MediaType, MediaTypeError> {
        self.cfws()?;
        let ty = self.token().to_ascii_lowercase();
        self.cfws()?;
        if ty.is_empty() || self.peek() != Some(b'/') {
            return Err(MediaTypeError("a media type must be type/subtype"));
        }
        self.at += 1;
        self.cfws()?;
        let subtype = self.token().to_ascii_lowercase();
        if subtype.is_empty() {
            return Err(MediaTypeError("a media type must be type/subtype"));
        }
        let mut params: Vec<Parameter> = Vec::new();
        let mut names: HashSet<String> = HashSet::new();
        loop {
            self.cfws()?;
            match self.peek() {
                None => break,
                Some(b';') => self.at += 1,
                Some(_) => return Err(MediaTypeError("unexpected text in media type")),
            }
            self.cfws()?;
            let name = self.token().to_ascii_lowercase();
            if name.is_empty() {
                return Err(MediaTypeError("a parameter must have a name"));
            }
            self.cfws()?;
            if self.peek() != Some(b'=') {
                return Err(MediaTypeError("a parameter must have a value"));
            }
            self.at += 1;
            self.cfws()?;
            let shape = name_shape(&name)?;
            let value = if self.peek() == Some(b'"') {
                if shape.extended {
                    return Err(MediaTypeError(
                        "an RFC 2231 extended value may not be quoted",
                    ));
                }
                self.quoted()?
            } else {
                let token = self.token().to_owned();
                let initial = shape.section.is_none_or(|section| section == 0);
                if shape.extended && !is_extended_value(&token, initial) {
                    return Err(MediaTypeError("malformed RFC 2231 extended value"));
                }
                // A later extended section may be empty; nothing else may.
                if token.is_empty() && !(shape.extended && !initial) {
                    return Err(MediaTypeError("a parameter must have a value"));
                }
                token
            };
            // Charset names are case-insensitive (RFC 2046 section 4.1.2),
            // so equal media types compare equal however they spelled it.
            let value = if name == "charset" {
                value.to_ascii_lowercase()
            } else {
                value
            };
            if !names.insert(name.clone()) {
                return Err(MediaTypeError("duplicate media type parameter"));
            }
            params.push(Parameter {
                name: Cow::Owned(name),
                value: Cow::Owned(value),
            });
        }
        check_families(&params)?;
        Ok(MediaType {
            ty: Cow::Owned(ty),
            subtype: Cow::Owned(subtype),
            params: Cow::Owned(params),
        })
    }
}

/// An RFC 2231 family resolves one way only: it has one representation
/// (a plain value, an unsectioned extended value, or sections numbered 0 to
/// n-1 with no index twice). RFC 2231 gives no precedence between a plain
/// value and an extended one, and readers differ (some take the first, some
/// the extended), so two representations would let the same bytes be read
/// under different values. No parameter is exempt: even `name`, customarily
/// paired as a file-name fallback, names the file to retrieve in
/// `message/external-body`.
///
/// Linear in the parameter count, since a caller's header can hold any
/// number of parameters.
fn check_families(params: &[Parameter]) -> Result<(), MediaTypeError> {
    #[derive(Default)]
    struct Family {
        plain: bool,
        unsectioned_extended: bool,
        sections: Vec<u32>,
    }
    let mut families: HashMap<&str, Family> = HashMap::new();
    for param in params {
        let shape = name_shape(&param.name)?;
        let family = families.entry(shape.base).or_default();
        match shape.section {
            None if shape.extended => family.unsectioned_extended = true,
            None => family.plain = true,
            Some(section) => family.sections.push(section),
        }
    }
    for family in families.into_values() {
        let Family {
            plain,
            unsectioned_extended,
            mut sections,
        } = family;
        let representations = usize::from(plain)
            + usize::from(unsectioned_extended)
            + usize::from(!sections.is_empty());
        if representations > 1 {
            return Err(MediaTypeError(
                "a parameter is given in more than one RFC 2231 representation",
            ));
        }
        sections.sort_unstable();
        if sections
            .iter()
            .enumerate()
            .any(|(expected, &section)| u32::try_from(expected).ok() != Some(section))
        {
            return Err(MediaTypeError(
                "RFC 2231 sections must be numbered from 0 with no gap or repeat",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "media_type_tests.rs"]
mod tests;

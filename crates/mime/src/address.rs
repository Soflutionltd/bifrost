//! The one RFC 5322 address-list grammar in the workspace.
//!
//! A tokenizer feeds a structural parser that knows phrases, quoted strings,
//! comments, angle addresses, domain literals and groups. Three entry points
//! apply three policies to that single parse:
//!
//! - tolerant ([`parse_address_list`]): accepted mailboxes only;
//! - checked ([`parse_address_list_checked`]): fails, with the original
//!   rejected items, as soon as any mailbox cannot be represented. Structural
//!   recovery from a missing comma after a closed group, a stray semicolon,
//!   or an empty element retains all mailboxes. An unclosed group is rejected.
//! - strict ([`parse_mailbox_list_strict`]): the grammar for a field this
//!   workspace constructs and then emits verbatim (bifrost-smtp's `Mailbox`
//!   and `Mailboxes`). Any recovery, group, comment, control character or
//!   whitespace inside an addr-spec is an error. The writer can carry none of
//!   those faithfully, so accepting one would let the parsed identity and the
//!   emitted field disagree.
//!
//! Display phrases are decoded with quote context: a quoted string is
//! unescaped and never RFC 2047 decoded (RFC 2047 section 5), while runs of
//! unquoted words are. The addr-spec is kept exactly as written, quotes and
//! quoted-pairs included.

use bifrost_types::compose::Address;

use super::words::decode_encoded_words;

/// Parse an unfolded address-list header value, decoding display names.
///
/// Quoted local parts retain their quotes and quoted-pairs. This tolerant
/// convenience returns accepted mailboxes only. Use
/// [`parse_address_list_checked`] before rewriting a draft or submitting
/// recipients.
pub fn parse_address_list(value: &str) -> Vec<Address> {
    parse(value, Mode::Lenient).mailboxes
}

/// Parse an address list, failing with the original rejected items if any
/// mailbox cannot be represented. Empty groups and empty lists are valid.
/// No partial recipient list is returned on failure.
pub fn parse_address_list_checked(value: &str) -> Result<Vec<Address>, Vec<String>> {
    let parsed = parse(value, Mode::Lenient);
    if parsed.rejected.is_empty() {
        Ok(parsed.mailboxes)
    } else {
        Err(parsed.rejected)
    }
}

/// Parse a mailbox list for a field that will be emitted as written.
///
/// All or nothing, and stricter than [`parse_address_list_checked`]: no
/// groups, comments, control characters, structural recovery or whitespace
/// inside an addr-spec (a quoted local part included). Display phrases may
/// hold UTF-8, obsolete dotted words (`K.`) and RFC 2047 encoded words. An
/// empty or blank value is an empty list. The error names the first problem
/// found.
pub fn parse_mailbox_list_strict(value: &str) -> Result<Vec<Address>, &'static str> {
    let parsed = parse(value, Mode::Strict);
    if let Some(reason) = parsed.strict_error {
        return Err(reason);
    }
    if !parsed.rejected.is_empty() {
        return Err("a mailbox does not parse");
    }
    Ok(parsed.mailboxes)
}

/// One bare addr-spec split for mailbox comparison.
///
/// `local` is the local part with a whole quoted-string unquoted and its
/// quoted-pairs resolved, so `"alias"@x` and `alias@x` share a key (RFC 5322
/// section 3.4.1: the quoted and unquoted spellings are the same local part).
/// Case is kept: RFC 5321 section 2.4 leaves local-part case to the receiving
/// host. `domain` is as written; compare it ASCII case-insensitively.
/// `quoted` says the local part was written as a quoted-string, which a
/// caller interpreting a bare `*` (JMAP wildcard identities) needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddrSpec<'a> {
    pub local: std::borrow::Cow<'a, str>,
    pub domain: &'a str,
    pub quoted: bool,
}

impl AddrSpec<'_> {
    /// Whether two addr-specs name the same mailbox: identical canonical
    /// local part, ASCII case-insensitive domain.
    #[must_use]
    pub fn same_mailbox(&self, other: &AddrSpec<'_>) -> bool {
        self.local == other.local && self.domain.eq_ignore_ascii_case(other.domain)
    }
}

/// Split a value that must be exactly one bare addr-spec (no display name,
/// no angle brackets, no list), or `None` when it is anything else: no `@`,
/// an empty local part or domain, a second unquoted `@`, or text the checked
/// address grammar does not accept as that single mailbox.
#[must_use]
pub fn parse_addr_spec(value: &str) -> Option<AddrSpec<'_>> {
    // No control character anywhere, escaped or not: the checked grammar
    // does not look inside a quoted-pair, and such a value cannot be sent.
    if value.chars().any(char::is_control) {
        return None;
    }
    let parsed = parse_address_list_checked(value).ok()?;
    let [mailbox] = parsed.as_slice() else {
        return None;
    };
    if mailbox.name.is_some() || mailbox.address != value {
        return None;
    }
    let (local, quoted, rest) = if let Some(inner) = value.strip_prefix('"') {
        let mut unquoted = String::new();
        let mut escaped = false;
        let mut close = None;
        for (index, ch) in inner.char_indices() {
            if escaped {
                unquoted.push(ch);
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                close = Some(index);
                break;
            } else {
                unquoted.push(ch);
            }
        }
        let close = close?;
        (std::borrow::Cow::Owned(unquoted), true, &inner[close + 1..])
    } else {
        let at = value.find('@')?;
        (
            std::borrow::Cow::Borrowed(&value[..at]),
            false,
            &value[at..],
        )
    };
    let domain = rest.strip_prefix('@')?;
    // A domain literal's dtext excludes `[`, `]` and `\` (RFC 5322 section
    // 3.4.1); the tokenizer only finds the closing bracket.
    let literal = domain.len() >= 2
        && domain.starts_with('[')
        && domain.ends_with(']')
        && !domain[1..domain.len() - 1].contains(['[', ']', '\\']);
    if domain.starts_with('[') && !literal {
        return None;
    }
    // An empty quoted local part (`""@x`) is valid RFC 5321 grammar; an
    // empty bare one is no local part at all.
    if (local.is_empty() && !quoted) || domain.is_empty() || (!literal && domain.contains('@')) {
        return None;
    }
    // A bare local part and a non-literal domain are dot-atoms: no empty
    // segment, so no leading, trailing or doubled dot (the checked list
    // grammar reads `a..b` as one atom and would let it through).
    let dot_atom = |text: &str| text.split('.').all(|segment| !segment.is_empty());
    if !quoted && (local.contains('"') || !dot_atom(&local)) {
        return None;
    }
    if !literal && !dot_atom(domain) {
        return None;
    }
    Some(AddrSpec {
        local,
        domain,
        quoted,
    })
}

/// Shared with `HeaderMap::addresses_checked`, which collects rejections
/// across repeated fields.
pub(crate) fn parse_addresses(value: &str) -> (Vec<Address>, Vec<String>) {
    let parsed = parse(value, Mode::Lenient);
    (parsed.mailboxes, parsed.rejected)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Lenient,
    Strict,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Kind {
    /// A run of characters outside the specials, whitespace and quotes. Dots
    /// stay inside, so a dot-atom, a domain and an obsolete `K.` phrase word
    /// are each one atom.
    Atom {
        control: bool,
    },
    Quoted {
        content: String,
        bad_escape: bool,
    },
    Comment,
    Literal,
    Special(char),
    /// An unterminated quoted string, comment or domain literal. It runs to
    /// the end of the value.
    Broken,
}

#[derive(Debug, Clone)]
struct Token {
    kind: Kind,
    start: usize,
    end: usize,
    /// Whitespace or a comment separates this token from the previous one.
    spaced: bool,
}

fn is_special(ch: char) -> bool {
    matches!(
        ch,
        '(' | ')' | '<' | '>' | '[' | ']' | ':' | ';' | '@' | '\\' | ',' | '"'
    )
}

/// Tokenize, reporting whether a CR, LF or other control octet appeared
/// outside an atom (atoms carry their own flag).
fn tokenize(value: &str) -> (Vec<Token>, bool) {
    let mut tokens = Vec::new();
    let mut controls = false;
    let mut spaced = false;
    let mut chars = value.char_indices().peekable();
    while let Some((start, ch)) = chars.next() {
        match ch {
            ' ' | '\t' => spaced = true,
            '\r' | '\n' => {
                controls = true;
                spaced = true;
            }
            '(' => {
                let mut depth = 1usize;
                let mut escaped = false;
                let mut end = None;
                for (index, ch) in chars.by_ref() {
                    if escaped {
                        escaped = false;
                        continue;
                    }
                    match ch {
                        '\\' => escaped = true,
                        '(' => depth += 1,
                        ')' => {
                            depth -= 1;
                            if depth == 0 {
                                end = Some(index + 1);
                                break;
                            }
                        }
                        _ => {}
                    }
                }
                let kind = if end.is_some() {
                    Kind::Comment
                } else {
                    Kind::Broken
                };
                tokens.push(Token {
                    kind,
                    start,
                    end: end.unwrap_or(value.len()),
                    spaced,
                });
                // A comment is CFWS: it separates what surrounds it.
                spaced = true;
            }
            '"' => {
                let mut content = String::new();
                let mut escaped = false;
                let mut bad_escape = false;
                let mut end = None;
                for (index, ch) in chars.by_ref() {
                    if escaped {
                        if !matches!(ch, ' '..='~' | '\t') {
                            bad_escape = true;
                        }
                        content.push(ch);
                        escaped = false;
                        continue;
                    }
                    match ch {
                        '\\' => escaped = true,
                        '"' => {
                            end = Some(index + 1);
                            break;
                        }
                        ch => {
                            if ch.is_control() && ch != '\t' {
                                controls = true;
                            }
                            content.push(ch);
                        }
                    }
                }
                let kind = match end {
                    Some(_) => Kind::Quoted {
                        content,
                        bad_escape,
                    },
                    None => Kind::Broken,
                };
                tokens.push(Token {
                    kind,
                    start,
                    end: end.unwrap_or(value.len()),
                    spaced,
                });
                spaced = false;
            }
            '[' => {
                let mut escaped = false;
                let mut end = None;
                for (index, ch) in chars.by_ref() {
                    if escaped {
                        escaped = false;
                        continue;
                    }
                    match ch {
                        '\\' => escaped = true,
                        ']' => {
                            end = Some(index + 1);
                            break;
                        }
                        ch if ch.is_whitespace() || ch.is_control() => controls = true,
                        _ => {}
                    }
                }
                let kind = if end.is_some() {
                    Kind::Literal
                } else {
                    Kind::Broken
                };
                tokens.push(Token {
                    kind,
                    start,
                    end: end.unwrap_or(value.len()),
                    spaced,
                });
                spaced = false;
            }
            ch if is_special(ch) => {
                tokens.push(Token {
                    kind: Kind::Special(ch),
                    start,
                    end: start + ch.len_utf8(),
                    spaced,
                });
                spaced = false;
            }
            ch => {
                let mut control = ch.is_control();
                let mut end = start + ch.len_utf8();
                while let Some(&(index, next)) = chars.peek() {
                    if next.is_whitespace() || is_special(next) {
                        break;
                    }
                    control |= next.is_control();
                    end = index + next.len_utf8();
                    chars.next();
                }
                tokens.push(Token {
                    kind: Kind::Atom { control },
                    start,
                    end,
                    spaced,
                });
                spaced = false;
            }
        }
    }
    (tokens, controls)
}

#[derive(Default)]
struct Parsed {
    mailboxes: Vec<Address>,
    rejected: Vec<String>,
    /// Set when the value holds something strict mode refuses even though
    /// the lenient policies recover from it.
    strict_error: Option<&'static str>,
}

impl Parsed {
    fn strict(&mut self, reason: &'static str) {
        self.strict_error.get_or_insert(reason);
    }
}

fn parse(value: &str, mode: Mode) -> Parsed {
    let (tokens, controls) = tokenize(value);
    let mut parsed = Parsed::default();
    if controls
        || tokens
            .iter()
            .any(|token| matches!(token.kind, Kind::Atom { control: true }))
    {
        parsed.strict("control characters are not allowed in an address list");
    }
    if tokens.iter().any(|token| token.kind == Kind::Comment) {
        parsed.strict("comments are not allowed in an address list");
    }

    let mut segment_start = 0usize;
    let mut angle = false;
    let mut group_start = None;
    // The segment began right after a group's `:`, so an empty one ended by
    // `;` is an empty group, not an empty list element.
    let mut after_colon = false;
    // A group was just closed: the next token should be `,` or the end.
    let mut after_group = false;
    let mut index = 0usize;
    while index < tokens.len() {
        let token = &tokens[index];
        if angle {
            if token.kind == Kind::Special('>') {
                angle = false;
            }
            index += 1;
            continue;
        }
        if after_group && token.kind != Kind::Comment {
            after_group = false;
            if token.kind == Kind::Special(',') {
                segment_start = index + 1;
                index += 1;
                continue;
            }
            // Recovery: treat the closed group as if a comma followed it.
            parsed.strict("a group must be followed by a comma");
        }
        match token.kind {
            Kind::Special('<') => angle = true,
            Kind::Special(',') => {
                finish(
                    value,
                    &tokens[segment_start..index],
                    mode,
                    false,
                    &mut parsed,
                );
                segment_start = index + 1;
                after_colon = false;
            }
            Kind::Special(';') => {
                let segment = &tokens[segment_start..index];
                if group_start.is_some() {
                    finish(value, segment, mode, after_colon, &mut parsed);
                    group_start = None;
                    after_group = true;
                } else {
                    // Recovery: a semicolon that closes no group separates.
                    parsed.strict("a semicolon must close a group");
                    finish(value, segment, mode, false, &mut parsed);
                }
                segment_start = index + 1;
                after_colon = false;
            }
            Kind::Special(':') => {
                let segment = &tokens[segment_start..index];
                let is_phrase = segment.iter().any(|token| token.kind != Kind::Comment)
                    && segment.iter().all(|token| {
                        matches!(
                            token.kind,
                            Kind::Atom { .. } | Kind::Quoted { .. } | Kind::Comment
                        )
                    });
                if is_phrase && group_start.is_none() {
                    parsed.strict("groups are not allowed here");
                    group_start = segment.first().map(|first| first.start);
                    after_colon = true;
                } else {
                    // A colon after an addr-spec, or a second group opener,
                    // cannot authorize discarding what came before it.
                    let start = segment.first().map_or(token.start, |first| first.start);
                    parsed
                        .rejected
                        .push(value[start..token.end].trim().to_owned());
                    parsed.strict("a colon must follow a group name");
                    after_colon = false;
                }
                segment_start = index + 1;
            }
            _ => {}
        }
        index += 1;
    }
    finish(
        value,
        &tokens[segment_start..],
        mode,
        after_colon,
        &mut parsed,
    );
    if let Some(start) = group_start {
        // Inbound display can still show the members. A send queue should
        // flag incomplete recipient syntax so the sender can correct it.
        parsed.rejected.push(value[start..].trim_end().to_owned());
        parsed.strict("a group must end with a semicolon");
    }
    parsed
}

/// Close one list element: a mailbox, or nothing.
fn finish(value: &str, segment: &[Token], mode: Mode, empty_group: bool, parsed: &mut Parsed) {
    let Some(first) = segment.first() else {
        if !empty_group {
            note_empty(value, parsed);
        }
        return;
    };
    let last = &segment[segment.len() - 1];
    let text = value[first.start..last.end].trim();
    let tokens: Vec<&Token> = segment
        .iter()
        .filter(|token| token.kind != Kind::Comment)
        .collect();
    if tokens.is_empty() {
        if !empty_group {
            note_empty(value, parsed);
        }
        return;
    }
    match mailbox(value, &tokens, mode) {
        Some(address) => parsed.mailboxes.push(address),
        None => parsed.rejected.push(text.to_owned()),
    }
}

/// An empty list element. A blank value is an empty list, not an element.
fn note_empty(value: &str, parsed: &mut Parsed) {
    if !value.trim().is_empty() {
        parsed.strict("an address list must not hold an empty element");
    }
}

fn mailbox(value: &str, tokens: &[&Token], mode: Mode) -> Option<Address> {
    let (phrase, spec) = match tokens
        .iter()
        .position(|token| token.kind == Kind::Special('<'))
    {
        Some(open) => {
            let close = tokens
                .iter()
                .position(|token| token.kind == Kind::Special('>'))
                .filter(|close| *close > open && *close + 1 == tokens.len())?;
            (&tokens[..open], &tokens[open + 1..close])
        }
        None => (&tokens[..0], tokens),
    };
    let address = addr_spec(value, spec, mode)?;
    let name = display_name(value, phrase, mode)?;
    Some(Address { name, address })
}

/// `local "@" domain`, as written. Whitespace between the three parts is a
/// rejection in every mode, as is anything around them.
fn addr_spec(value: &str, tokens: &[&Token], mode: Mode) -> Option<String> {
    let [local, at, domain] = tokens else {
        return None;
    };
    if at.kind != Kind::Special('@') || at.spaced || domain.spaced {
        return None;
    }
    match &local.kind {
        Kind::Atom { control: false } => {}
        Kind::Quoted {
            content,
            bad_escape: false,
        } => {
            if content.chars().any(|ch| ch.is_control() && ch != '\t') {
                return None;
            }
            if mode == Mode::Strict && content.chars().any(char::is_whitespace) {
                return None;
            }
        }
        _ => return None,
    }
    if !matches!(domain.kind, Kind::Atom { control: false } | Kind::Literal) {
        return None;
    }
    Some(value[local.start..domain.end].to_owned())
}

/// The decoded display name; `Some(None)` for an empty phrase, `None` when
/// the phrase is not acceptable in this mode.
fn display_name(value: &str, tokens: &[&Token], mode: Mode) -> Option<Option<String>> {
    let mut name = String::new();
    let mut run = String::new();
    for (index, token) in tokens.iter().enumerate() {
        let separated = index > 0 && token.spaced;
        match &token.kind {
            Kind::Quoted { content, .. } => {
                flush(&mut name, &mut run);
                if separated {
                    name.push(' ');
                }
                name.push_str(content);
            }
            Kind::Atom { .. } => {
                if separated {
                    if run.is_empty() {
                        name.push(' ');
                    } else {
                        run.push(' ');
                    }
                }
                run.push_str(&value[token.start..token.end]);
            }
            Kind::Broken => return None,
            Kind::Special(ch) if mode == Mode::Lenient && matches!(ch, '@' | '\\' | ')' | ']') => {
                if separated {
                    run.push(' ');
                }
                run.push_str(&value[token.start..token.end]);
            }
            Kind::Literal if mode == Mode::Lenient => {
                if separated {
                    run.push(' ');
                }
                run.push_str(&value[token.start..token.end]);
            }
            _ => return None,
        }
    }
    flush(&mut name, &mut run);
    let name = name.trim();
    Some((!name.is_empty()).then(|| name.to_owned()))
}

/// Decode a run of unquoted words and append it.
fn flush(name: &mut String, run: &mut String) {
    if !run.is_empty() {
        name.push_str(&decode_encoded_words(run.as_bytes()));
        run.clear();
    }
}

#[cfg(test)]
#[path = "address_tests.rs"]
mod tests;

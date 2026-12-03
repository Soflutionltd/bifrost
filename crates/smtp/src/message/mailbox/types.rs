use std::{
    fmt::{Display, Formatter, Result as FmtResult, Write},
    slice::Iter,
    str::FromStr,
};

use crate::address::{Address, AddressError};

/// Represents an email address with an optional name for the sender/recipient.
///
/// This type contains email address and the sender/recipient name (_Some Name \<user@domain.tld\>_ or _withoutname@domain.tld_).
///
/// **NOTE**: Enable feature "serde" to be able to serialize/deserialize it using [serde](https://serde.rs/).
///
/// # Examples
///
/// You can create a `Mailbox` from a string and an [`Address`]:
///
/// ```
/// # use bifrost_smtp::{Address, message::Mailbox};
/// # use std::error::Error;
/// # fn main() -> Result<(), Box<dyn Error>> {
/// let address = Address::new("example", "email.com")?;
/// let mailbox = Mailbox::new(None, address);
/// # Ok(())
/// # }
/// ```
///
/// You can also create one from a string literal:
///
/// ```
/// # use bifrost_smtp::message::Mailbox;
/// # use std::error::Error;
/// # fn main() -> Result<(), Box<dyn Error>> {
/// let mailbox: Mailbox = "John Smith <example@email.com>".parse()?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, PartialOrd, Ord, PartialEq, Eq, Hash)]
pub struct Mailbox {
    /// The name associated with the address.
    pub name: Option<String>,

    /// The email address itself.
    pub email: Address,
}

impl Mailbox {
    /// Creates a new `Mailbox` using an email address and the name of the recipient if there is one.
    ///
    /// # Examples
    ///
    /// ```
    /// use bifrost_smtp::{Address, message::Mailbox};
    ///
    /// # use std::error::Error;
    /// # fn main() -> Result<(), Box<dyn Error>> {
    /// let address = Address::new("example", "email.com")?;
    /// let mailbox = Mailbox::new(None, address);
    /// # Ok(())
    /// # }
    /// ```
    pub fn new(name: Option<String>, email: Address) -> Self {
        Mailbox { name, email }
    }
}

impl Display for Mailbox {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        if let Some(name) = &self.name {
            let name = name.trim();
            if !name.is_empty() {
                write_word(f, name)?;
                f.write_str(" <")?;
                self.email.fmt(f)?;
                return f.write_char('>');
            }
        }
        self.email.fmt(f)
    }
}

impl<S: Into<String>, T: Into<String>> TryFrom<(S, T)> for Mailbox {
    type Error = AddressError;

    fn try_from(header: (S, T)) -> Result<Self, Self::Error> {
        let (name, address) = header;
        Ok(Mailbox::new(Some(name.into()), address.into().parse()?))
    }
}

/// Exactly one mailbox, through the same strict grammar as [`Mailboxes`].
impl FromStr for Mailbox {
    type Err = AddressError;

    fn from_str(src: &str) -> Result<Mailbox, Self::Err> {
        let mut mailboxes = parse_strict(src)?.into_iter();
        match (mailboxes.next(), mailboxes.next()) {
            (Some(mailbox), None) => Ok(mailbox),
            _ => Err(AddressError::InvalidInput),
        }
    }
}

/// Parse a mailbox list through `bifrost-mime`'s address grammar, the one
/// the header-derived envelope reads, in its strict form: a raw address
/// value is emitted as written, so no group, comment, control character,
/// recovered structure or whitespace inside an addr-spec is accepted.
/// Each addr-spec is then validated as an SMTP [`Address`] (local part,
/// IDNA domain or IP literal), kept exactly as written, quotes included.
fn parse_strict(src: &str) -> Result<Vec<Mailbox>, AddressError> {
    bifrost_mime::parse_mailbox_list_strict(src)
        .map_err(|_| AddressError::InvalidInput)?
        .into_iter()
        .map(|parsed| Ok(Mailbox::new(parsed.name, parsed.address.parse()?)))
        .collect()
}

impl From<Address> for Mailbox {
    fn from(value: Address) -> Self {
        Self::new(None, value)
    }
}

/// Represents a sequence of [`Mailbox`] instances.
///
/// This type contains a sequence of mailboxes (_Some Name \<user@domain.tld\>, Another Name \<other@domain.tld\>, withoutname@domain.tld, ..._).
///
/// **NOTE**: Enable feature "serde" to be able to serialize/deserialize it using [serde](https://serde.rs/).
#[derive(Debug, Clone, PartialOrd, Ord, PartialEq, Eq, Hash)]
pub struct Mailboxes(
    Vec<Mailbox>,
    // A typed header read keeps syntax outside the flat mailbox view.
    Option<String>,
);

impl Mailboxes {
    /// Creates a new list of [`Mailbox`] instances.
    ///
    /// # Examples
    ///
    /// ```
    /// use bifrost_smtp::message::Mailboxes;
    /// let mailboxes = Mailboxes::new();
    /// ```
    pub fn new() -> Self {
        Mailboxes(Vec::new(), None)
    }

    pub(crate) fn parse_header(raw: &str) -> Result<Self, AddressError> {
        if let Ok(mailboxes) = raw.parse() {
            return Ok(mailboxes);
        }
        let mut lines = raw.split("\r\n");
        let mut unfolded = lines.next().unwrap_or_default().to_owned();
        for line in lines {
            if !line.starts_with([' ', '\t']) {
                return Err(AddressError::InvalidInput);
            }
            unfolded.push_str(line);
        }
        if unfolded.contains(['\r', '\n']) {
            return Err(AddressError::InvalidInput);
        }
        let parsed = bifrost_mime::parse_address_list_checked(&unfolded)
            .map_err(|_| AddressError::InvalidInput)?;
        let mailboxes = parsed
            .into_iter()
            .map(|address| Ok(Mailbox::new(address.name, address.address.parse()?)))
            .collect::<Result<_, AddressError>>()?;
        Ok(Self(mailboxes, Some(raw.to_owned())))
    }

    pub(crate) fn header_spelling(&self) -> Option<&str> {
        self.1.as_deref()
    }

    pub(crate) fn append_header(&mut self, mut other: Self) {
        if self.1.is_some() || other.1.is_some() {
            // Keep group and comment syntax while exposing members through
            // the existing mailbox iteration and conversion APIs.
            let left = self.1.take().unwrap_or_else(|| self.wire_spelling());
            let right = other.1.take().unwrap_or_else(|| other.wire_spelling());
            self.1 = Some(match (left.trim().is_empty(), right.trim().is_empty()) {
                (true, _) => right,
                (_, true) => left,
                _ => format!("{left}, {right}"),
            });
        }
        self.0.extend(other.0);
    }

    fn wire_spelling(&self) -> String {
        self.iter()
            .map(|mailbox| {
                bifrost_mime::format_address(&bifrost_types::compose::Address {
                    name: mailbox.name.clone(),
                    address: mailbox.email.to_string(),
                })
            })
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// Adds a new [`Mailbox`] to the list, in a builder style pattern.
    ///
    /// # Examples
    ///
    /// ```
    /// use bifrost_smtp::{
    ///     Address,
    ///     message::{Mailbox, Mailboxes},
    /// };
    ///
    /// # use std::error::Error;
    /// # fn main() -> Result<(), Box<dyn Error>> {
    /// let address = Address::new("example", "email.com")?;
    /// let mut mailboxes = Mailboxes::new().with(Mailbox::new(None, address));
    /// # Ok(())
    /// # }
    /// ```
    pub fn with(mut self, mbox: Mailbox) -> Self {
        self.push(mbox);
        self
    }

    /// Adds a new [`Mailbox`] to the list, in a `Vec::push` style pattern.
    ///
    /// # Examples
    ///
    /// ```
    /// use bifrost_smtp::{
    ///     Address,
    ///     message::{Mailbox, Mailboxes},
    /// };
    ///
    /// # use std::error::Error;
    /// # fn main() -> Result<(), Box<dyn Error>> {
    /// let address = Address::new("example", "email.com")?;
    /// let mut mailboxes = Mailboxes::new();
    /// mailboxes.push(Mailbox::new(None, address));
    /// # Ok(())
    /// # }
    /// ```
    pub fn push(&mut self, mbox: Mailbox) {
        if self.1.is_some() {
            self.append_header(Self::from(mbox));
        } else {
            self.0.push(mbox);
        }
    }

    /// Extracts the first [`Mailbox`] if it exists.
    ///
    /// # Examples
    ///
    /// ```
    /// use bifrost_smtp::{
    ///     Address,
    ///     message::{Mailbox, Mailboxes},
    /// };
    ///
    /// # use std::error::Error;
    /// # fn main() -> Result<(), Box<dyn Error>> {
    /// let empty = Mailboxes::new();
    /// assert!(empty.into_single().is_none());
    ///
    /// let mut mailboxes = Mailboxes::new();
    /// let address = Address::new("example", "email.com")?;
    ///
    /// mailboxes.push(Mailbox::new(None, address));
    /// assert!(mailboxes.into_single().is_some());
    /// # Ok(())
    /// # }
    /// ```
    pub fn into_single(self) -> Option<Mailbox> {
        self.into()
    }

    /// Creates an iterator over the [`Mailbox`] instances that are currently stored.
    ///
    /// # Examples
    ///
    /// ```
    /// use bifrost_smtp::{
    ///     Address,
    ///     message::{Mailbox, Mailboxes},
    /// };
    ///
    /// # use std::error::Error;
    /// # fn main() -> Result<(), Box<dyn Error>> {
    /// let mut mailboxes = Mailboxes::new();
    ///
    /// let address = Address::new("example", "email.com")?;
    /// mailboxes.push(Mailbox::new(None, address));
    ///
    /// let address = Address::new("example", "email.com")?;
    /// mailboxes.push(Mailbox::new(None, address));
    ///
    /// let mut iter = mailboxes.iter();
    ///
    /// assert!(iter.next().is_some());
    /// assert!(iter.next().is_some());
    ///
    /// assert!(iter.next().is_none());
    /// # Ok(())
    /// # }
    /// ```
    pub fn iter(&self) -> Iter<'_, Mailbox> {
        self.0.iter()
    }
}

impl Default for Mailboxes {
    fn default() -> Self {
        Self::new()
    }
}

impl From<Mailbox> for Mailboxes {
    fn from(mailbox: Mailbox) -> Self {
        Mailboxes(vec![mailbox], None)
    }
}

impl From<Mailboxes> for Option<Mailbox> {
    fn from(mailboxes: Mailboxes) -> Option<Mailbox> {
        mailboxes.into_iter().next()
    }
}

impl From<Vec<Mailbox>> for Mailboxes {
    fn from(vec: Vec<Mailbox>) -> Self {
        Mailboxes(vec, None)
    }
}

impl From<Mailboxes> for Vec<Mailbox> {
    fn from(mailboxes: Mailboxes) -> Vec<Mailbox> {
        mailboxes.0
    }
}

impl FromIterator<Mailbox> for Mailboxes {
    fn from_iter<T: IntoIterator<Item = Mailbox>>(iter: T) -> Self {
        Self(Vec::from_iter(iter), None)
    }
}

impl Extend<Mailbox> for Mailboxes {
    fn extend<T: IntoIterator<Item = Mailbox>>(&mut self, iter: T) {
        if self.1.is_some() {
            self.append_header(iter.into_iter().collect());
        } else {
            self.0.extend(iter);
        }
    }
}

impl IntoIterator for Mailboxes {
    type Item = Mailbox;
    type IntoIter = ::std::vec::IntoIter<Mailbox>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl Display for Mailboxes {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        let mut iter = self.iter();

        if let Some(mbox) = iter.next() {
            mbox.fmt(f)?;

            for mbox in iter {
                f.write_str(", ")?;
                mbox.fmt(f)?;
            }
        }

        Ok(())
    }
}

impl FromStr for Mailboxes {
    type Err = AddressError;

    fn from_str(src: &str) -> Result<Self, Self::Err> {
        parse_strict(src).map(Self::from)
    }
}

// https://datatracker.ietf.org/doc/html/rfc2822#section-3.2.6
// A literal name shaped like an RFC 2047 encoded word is quoted: bare, it
// would read back as the decoded text (RFC 2047 section 5 decodes it only
// outside a quoted string).
fn write_word(f: &mut Formatter<'_>, s: &str) -> FmtResult {
    if !s.contains("=?") && s.as_bytes().iter().copied().all(is_valid_atom_char) {
        f.write_str(s)
    } else {
        // Quoted string: https://datatracker.ietf.org/doc/html/rfc2822#section-3.2.5
        f.write_char('"')?;
        for c in s.chars() {
            write_quoted_string_char(f, c)?;
        }
        f.write_char('"')?;

        Ok(())
    }
}

// https://datatracker.ietf.org/doc/html/rfc2822#section-3.2.4
fn is_valid_atom_char(c: u8) -> bool {
    matches!(
        c,
        // Not really allowed but can be inserted between atoms.
        b'\t' |
		b' ' |

		// Not technically allowed but will be escaped into allowed characters.
		128..=255
    ) || is_valid_atext_char(c)
}

fn is_valid_atext_char(c: u8) -> bool {
    matches!(c,
		b'!' |
		b'#' |
		b'$' |
		b'%' |
		b'&' |
		b'\'' |
		b'*' |
		b'+' |
		b'-' |
		b'/' |
		b'0'..=b'9' |
		b'=' |
		b'?' |
		b'A'..=b'Z' |
		b'^' |
		b'_' |
		b'`' |
		b'a'..=b'z' |
		b'{' |
		b'|' |
		b'}' |
		b'~')
}

// https://datatracker.ietf.org/doc/html/rfc2822#section-3.2.5
fn write_quoted_string_char(f: &mut Formatter<'_>, c: char) -> FmtResult {
    match c {
        // Can not be encoded.
        '\n' | '\r' => Err(std::fmt::Error),

        // Note, not qcontent but can be put before or after any qcontent.
        '\t' | ' ' => f.write_char(c),

        c if match c as u32 {
            // NO-WS-CTL: https://datatracker.ietf.org/doc/html/rfc2822#section-3.2.1
            1..=8 | 11 | 12 | 14..=31 | 127 |

            // The rest of the US-ASCII except \ and "
            33 |
            35..=91 |
            93..=126 |

            // Non-ascii characters will be escaped separately later.
            128.. => true,
            _ => false,
        } =>
        {
            f.write_char(c)
        }

        _ => {
            // quoted-pair https://datatracker.ietf.org/doc/html/rfc2822#section-3.2.2
            f.write_char('\\')?;
            f.write_char(c)
        }
    }
}

#[cfg(test)]
mod test {

    use super::{Mailbox, Mailboxes};

    #[test]
    fn mailbox_format_address_only() {
        assert_eq!(
            format!(
                "{}",
                Mailbox::new(None, "kayo@example.com".parse().unwrap())
            ),
            "kayo@example.com"
        );
    }

    #[test]
    fn mailbox_format_address_with_name() {
        assert_eq!(
            format!(
                "{}",
                Mailbox::new(Some("K.".into()), "kayo@example.com".parse().unwrap())
            ),
            "\"K.\" <kayo@example.com>"
        );
    }

    #[test]
    fn mailbox_format_address_with_comma() {
        assert_eq!(
            format!(
                "{}",
                Mailbox::new(
                    Some("Last, First".into()),
                    "kayo@example.com".parse().unwrap()
                )
            ),
            r#""Last, First" <kayo@example.com>"#
        );
    }

    #[test]
    fn mailbox_format_address_with_comma_and_non_ascii() {
        assert_eq!(
            format!(
                "{}",
                Mailbox::new(
                    Some("Laşt, First".into()),
                    "kayo@example.com".parse().unwrap()
                )
            ),
            r#""Laşt, First" <kayo@example.com>"#
        );
    }

    #[test]
    fn mailbox_format_address_with_comma_and_quoted_non_ascii() {
        assert_eq!(
            format!(
                "{}",
                Mailbox::new(
                    Some(r#"Laşt, "First""#.into()),
                    "kayo@example.com".parse().unwrap()
                )
            ),
            r#""Laşt, \"First\"" <kayo@example.com>"#
        );
    }

    #[test]
    fn mailbox_format_address_with_color() {
        assert_eq!(
            format!(
                "{}",
                Mailbox::new(
                    Some("Chris's Wiki :: blog".into()),
                    "kayo@example.com".parse().unwrap()
                )
            ),
            r#""Chris's Wiki :: blog" <kayo@example.com>"#
        );
    }

    #[test]
    fn format_address_with_empty_name() {
        assert_eq!(
            format!(
                "{}",
                Mailbox::new(Some(String::new()), "kayo@example.com".parse().unwrap())
            ),
            "kayo@example.com"
        );
    }

    #[test]
    fn format_address_with_name_trim() {
        assert_eq!(
            format!(
                "{}",
                Mailbox::new(Some(" K. ".into()), "kayo@example.com".parse().unwrap())
            ),
            "\"K.\" <kayo@example.com>"
        );
    }

    #[test]
    fn parse_address_only() {
        assert_eq!(
            "kayo@example.com".parse(),
            Ok(Mailbox::new(None, "kayo@example.com".parse().unwrap()))
        );
    }

    #[test]
    fn parse_address_only_trim() {
        assert_eq!(
            " kayo@example.com ".parse(),
            Ok(Mailbox::new(None, "kayo@example.com".parse().unwrap()))
        );
    }

    #[test]
    fn parse_address_with_name() {
        assert_eq!(
            "K. <kayo@example.com>".parse(),
            Ok(Mailbox::new(
                Some("K.".into()),
                "kayo@example.com".parse().unwrap()
            ))
        );
    }

    #[test]
    fn parse_address_with_name_trim() {
        assert_eq!(
            " K. <kayo@example.com> ".parse(),
            Ok(Mailbox::new(
                Some("K.".into()),
                "kayo@example.com".parse().unwrap()
            ))
        );
    }

    #[test]
    fn parse_address_with_empty_name() {
        assert_eq!(
            "<kayo@example.com>".parse(),
            Ok(Mailbox::new(None, "kayo@example.com".parse().unwrap()))
        );
    }

    #[test]
    fn parse_address_with_empty_name_trim() {
        assert_eq!(
            " <kayo@example.com> ".parse(),
            Ok(Mailbox::new(None, "kayo@example.com".parse().unwrap()))
        );
    }

    #[test]
    fn parse_address_from_tuple() {
        assert_eq!(
            ("K.".to_owned(), "kayo@example.com".to_owned()).try_into(),
            Ok(Mailbox::new(
                Some("K.".into()),
                "kayo@example.com".parse().unwrap()
            ))
        );
    }

    #[test]
    fn parse_mailbox_list_mixes_named_and_bare_addresses() {
        let mailboxes: Mailboxes =
            "K. <kayo@example.com>, other@example.com, \"Last, First\" <last@example.com>"
                .parse()
                .unwrap();
        let parsed: Vec<Mailbox> = mailboxes.into_iter().collect();

        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[0].name.as_deref(), Some("K."));
        assert_eq!(parsed[1].name, None);
        assert_eq!(parsed[1].email.to_string(), "other@example.com");
        // The comma inside the quoted phrase must not split the list.
        assert_eq!(parsed[2].name.as_deref(), Some("Last, First"));
    }

    #[test]
    fn mailbox_list_round_trips_through_display() {
        let source = "K. <kayo@example.com>, other@example.com";
        let mailboxes: Mailboxes = source.parse().unwrap();
        let rendered = mailboxes.to_string();
        let reparsed: Mailboxes = rendered.parse().unwrap();

        assert_eq!(mailboxes, reparsed);
    }

    #[test]
    fn parse_mailbox_rejects_input_without_a_domain() {
        assert!("kayo".parse::<Mailbox>().is_err());
        assert!("kayo@".parse::<Mailbox>().is_err());
        assert!("<kayo@example.com".parse::<Mailbox>().is_err());
    }

    /// The list parser must consume its whole input: a trailing fragment that
    /// is not a mailbox is a parse failure, not a silently truncated list.
    #[test]
    fn parse_mailbox_list_rejects_trailing_garbage() {
        assert!(
            "kayo@example.com, not-an-address"
                .parse::<Mailboxes>()
                .is_err()
        );
    }

    #[test]
    fn parse_display_name_with_escaped_quote() {
        assert_eq!(
            r#""Laşt, \"First\"" <kayo@example.com>"#.parse(),
            Ok(Mailbox::new(
                Some(r#"Laşt, "First""#.into()),
                "kayo@example.com".parse().unwrap()
            ))
        );
    }

    /// `Display` then `FromStr` returns the same mailbox for names the bare
    /// form would misread: one ending in a quote, and a literal that looks
    /// like an RFC 2047 encoded word.
    #[test]
    fn display_round_trips_quote_and_encoded_word_shaped_names() {
        for name in ["Pat\"", "=?UTF-8?Q?Pat?=", "K.", "Jäne"] {
            let mailbox = Mailbox::new(Some(name.into()), "pat@example.com".parse().unwrap());
            let rendered = mailbox.to_string();
            assert_eq!(rendered.parse::<Mailbox>(), Ok(mailbox), "{rendered}");
        }
    }

    /// The grammar is the header-derived envelope's, strict: a group, a
    /// comment or a second mailbox is not one mailbox, while a quoted local
    /// part and a domain literal keep their spelling.
    #[test]
    fn mailbox_parse_uses_the_strict_shared_grammar() {
        for value in [
            "Team: a@example.com;",
            "a@example.com (note)",
            "a@example.com, b@example.com",
            "Undisclosed:;",
        ] {
            assert!(value.parse::<Mailbox>().is_err(), "{value}");
        }
        assert!("Undisclosed:;".parse::<Mailboxes>().is_err());
        for value in [r#""a.b"@example.com"#, "a@[127.0.0.1]"] {
            let mailbox: Mailbox = value.parse().unwrap();
            assert_eq!(mailbox.email.to_string(), value);
        }
        assert!(
            "".parse::<Mailboxes>()
                .unwrap()
                .into_iter()
                .next()
                .is_none()
        );
    }

    #[test]
    fn parse_quoted_display_name_preserves_spaces() {
        assert_eq!(
            "\"Last, First\" <kayo@example.com>".parse(),
            Ok(Mailbox::new(
                Some("Last, First".into()),
                "kayo@example.com".parse().unwrap()
            ))
        );
    }
}

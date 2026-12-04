use std::{
    error::Error as StdError,
    fmt::{self, Display},
    str::FromStr,
};

use bifrost_mime::media_type::{MediaType, MediaTypeError};

use super::{Header, HeaderName, HeaderValue};
use crate::BoxError;

/// `Content-Type` of the body
///
/// This struct can represent any valid [MIME type], which can be parsed via
/// [`ContentType::parse`]. Constants are provided for the most-used mime-types.
///
/// The value is held in the shared outbound grammar
/// ([`bifrost_mime::media_type`]): a malformed type is refused at parse, a
/// legal spelling (comments, folding, quoted-pairs) is accepted, and the
/// field is always written in canonical spelling, so the bytes a recipient
/// reads are the value every check here was made against.
///
/// Defined in [RFC2045](https://tools.ietf.org/html/rfc2045#section-5)
///
/// [MIME type]: https://www.iana.org/assignments/media-types/media-types.xhtml
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContentType(MediaType);

impl ContentType {
    /// A `ContentType` of type `text/plain; charset=utf-8`
    ///
    /// Indicates that the body is in utf-8 encoded plain text.
    pub const TEXT_PLAIN: ContentType = Self::from_media_type(MediaType::TEXT_PLAIN_UTF_8);

    /// A `ContentType` of type `text/html; charset=utf-8`
    ///
    /// Indicates that the body is in utf-8 encoded html.
    pub const TEXT_HTML: ContentType = Self::from_media_type(MediaType::TEXT_HTML_UTF_8);

    /// Parse `s` into `ContentType`. A folded value is accepted.
    ///
    /// # Errors
    ///
    /// [`ContentTypeErr`] when `s` is not a legal, unambiguous media type.
    pub fn parse(s: &str) -> Result<ContentType, ContentTypeErr> {
        Ok(Self(MediaType::parse(s).map_err(ContentTypeErr)?))
    }

    /// A `ContentType` of type `text/plain; charset=utf-8; format=flowed`.
    pub fn text_plain_flowed() -> ContentType {
        Self::parse("text/plain; charset=utf-8; format=flowed")
            .expect("static text/plain flowed MIME type must parse")
    }

    /// A `ContentType` of type `text/plain; charset=utf-8; format=flowed; delsp=yes`.
    pub fn text_plain_flowed_delsp() -> ContentType {
        Self::parse("text/plain; charset=utf-8; format=flowed; delsp=yes")
            .expect("static text/plain flowed MIME type must parse")
    }

    pub(crate) const fn from_media_type(media_type: MediaType) -> Self {
        Self(media_type)
    }

    /// The parsed media type.
    pub fn media_type(&self) -> &MediaType {
        &self.0
    }
}

impl Header for ContentType {
    fn name() -> HeaderName {
        HeaderName::new_from_ascii_str("Content-Type")
    }

    /// A folded raw value (`text/html;\r\n charset=utf-8`) is unfolded by
    /// the grammar itself (RFC 5322 section 2.2.3), keeping the white space
    /// after each fold, so an HTAB inside a quoted value stays an HTAB.
    fn parse(s: &str) -> Result<Self, BoxError> {
        Ok(Self(MediaType::parse(s)?))
    }

    fn display(&self) -> HeaderValue {
        // Structured, not Parameterized: the shared writer turns a long
        // ASCII parameter into RFC 2231 continuations, and a 70-octet
        // `boundary` written as `boundary*0*=` breaks many MIME parsers.
        // The canonical spelling puts every parameter in its own folding
        // unit; one assignment too long for a 998-octet line is refused
        // where the header is set.
        HeaderValue::structured(Self::name(), self.0.to_string())
    }
}

impl FromStr for ContentType {
    type Err = ContentTypeErr;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl From<MediaType> for ContentType {
    fn from(media_type: MediaType) -> Self {
        Self(media_type)
    }
}

/// An error occurred while trying to [`ContentType::parse`].
#[derive(Debug)]
pub struct ContentTypeErr(MediaTypeError);

impl StdError for ContentTypeErr {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&self.0)
    }
}

impl Display for ContentTypeErr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        Display::fmt(&self.0, f)
    }
}

// -- Serialization and Deserialization --
#[cfg(feature = "serde")]
mod serde {
    use std::fmt;

    use serde::{
        de::{self, Deserialize, Deserializer, Visitor},
        ser::{Serialize, Serializer},
    };

    use super::ContentType;

    impl Serialize for ContentType {
        fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
        where
            S: Serializer,
        {
            serializer.serialize_newtype_struct("ContentType", &format!("{}", self.0))
        }
    }

    impl<'de> Deserialize<'de> for ContentType {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: Deserializer<'de>,
        {
            struct ContentTypeVisitor;

            impl Visitor<'_> for ContentTypeVisitor {
                type Value = ContentType;

                // The error message which states what the Visitor expects to
                // receive
                fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                    formatter.write_str("a ContentType string like `text/plain`")
                }

                fn visit_str<E>(self, mime: &str) -> Result<ContentType, E>
                where
                    E: de::Error,
                {
                    match ContentType::parse(mime) {
                        Ok(content_type) => Ok(content_type),
                        Err(_) => Err(E::custom(format!(
                            "Couldn't parse the following MIME-Type: {mime}"
                        ))),
                    }
                }
            }

            deserializer.deserialize_str(ContentTypeVisitor)
        }
    }
}

#[cfg(test)]
mod test {

    use super::ContentType;
    use crate::message::header::{HeaderName, HeaderValue, Headers};

    #[test]
    fn format_content_type() {
        let mut headers = Headers::new();

        headers.set_known(ContentType::TEXT_PLAIN);

        assert_eq!(
            headers.to_string(),
            "Content-Type: text/plain; charset=utf-8\r\n"
        );

        headers.set_known(ContentType::TEXT_HTML);

        assert_eq!(
            headers.to_string(),
            "Content-Type: text/html; charset=utf-8\r\n"
        );

        headers.set_known(ContentType::text_plain_flowed());

        assert_eq!(
            headers.to_string(),
            "Content-Type: text/plain; charset=utf-8; format=flowed\r\n"
        );

        headers.set_known(ContentType::text_plain_flowed_delsp());

        assert_eq!(
            headers.to_string(),
            "Content-Type: text/plain; charset=utf-8; format=flowed; delsp=yes\r\n"
        );
    }

    #[test]
    fn parse_content_type() {
        let mut headers = Headers::new();

        headers.insert_known(HeaderValue::new(
            HeaderName::new_from_ascii_str("Content-Type"),
            "text/plain; charset=utf-8".to_owned(),
        ));

        assert_eq!(headers.get::<ContentType>(), Some(ContentType::TEXT_PLAIN));

        headers.insert_known(HeaderValue::new(
            HeaderName::new_from_ascii_str("Content-Type"),
            "text/html; charset=utf-8".to_owned(),
        ));

        assert_eq!(headers.get::<ContentType>(), Some(ContentType::TEXT_HTML));
    }

    /// Every door reads the same grammar and writes the canonical spelling:
    /// legal but unusual input is accepted, malformed input refused.
    #[test]
    fn legal_spellings_are_canonicalized_and_malformed_ones_refused() {
        let mut headers = Headers::new();
        for (input, wire) in [
            ("application/pdf (invoice)", "application/pdf"),
            (
                "Text/Plain;\tCharset=\"utf-8\"",
                "text/plain; charset=utf-8",
            ),
            ("text/plain;\r\n charset=utf-8", "text/plain; charset=utf-8"),
            ("text/plain; x=\"\"", "text/plain; x=\"\""),
        ] {
            let parsed: ContentType = input.parse().unwrap();
            headers.set_known(parsed);
            assert_eq!(headers.to_string(), format!("Content-Type: {wire}\r\n"));
        }
        assert_eq!(
            ContentType::parse("Text/Plain; Charset=\"UTF-8\"").unwrap(),
            ContentType::TEXT_PLAIN
        );
        for bad in ["application/", "text/plain;", "text/plain; a=1; A=2"] {
            assert!(ContentType::parse(bad).is_err(), "{bad:?} parsed");
        }
    }
}

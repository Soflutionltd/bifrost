use std::{
    fmt::{Display, Formatter as FmtFormatter, Result as FmtResult},
    str::FromStr,
};

use super::{Header, HeaderName, HeaderValue};
use crate::BoxError;

/// `Content-Transfer-Encoding` of the body
///
/// The `Message` builder takes care of choosing the most
/// efficient encoding based on the chosen body, so in most
/// use cases this header shouldn't be set manually.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Default)]
pub enum ContentTransferEncoding {
    /// ASCII
    SevenBit,
    /// Quoted-Printable encoding
    QuotedPrintable,
    /// base64 encoding
    #[default]
    Base64,
    /// Requires `8BITMIME`
    EightBit,
    /// Binary data
    Binary,
}

impl Header for ContentTransferEncoding {
    fn name() -> HeaderName {
        HeaderName::new_from_ascii_str("Content-Transfer-Encoding")
    }

    fn parse(s: &str) -> Result<Self, BoxError> {
        Ok(s.parse()?)
    }

    fn display(&self) -> HeaderValue {
        HeaderValue::structured(Self::name(), self.to_string())
    }
}

impl Display for ContentTransferEncoding {
    fn fmt(&self, f: &mut FmtFormatter<'_>) -> FmtResult {
        f.write_str(match *self {
            Self::SevenBit => "7bit",
            Self::QuotedPrintable => "quoted-printable",
            Self::Base64 => "base64",
            Self::EightBit => "8bit",
            Self::Binary => "binary",
        })
    }
}

impl FromStr for ContentTransferEncoding {
    type Err = String;
    /// RFC 2045 section 6.1: the mechanism is a case-insensitive token, so
    /// `BASE64` is a request for base64, not an unreadable value a builder
    /// would treat as absent and overwrite. Folding whitespace and comments
    /// around it are accepted; extension tokens (`x-uuencode`) are not.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let token = super::unfold_token(s, true).ok_or_else(|| s.to_owned())?;
        [
            Self::SevenBit,
            Self::QuotedPrintable,
            Self::Base64,
            Self::EightBit,
            Self::Binary,
        ]
        .into_iter()
        .find(|encoding| encoding.to_string().eq_ignore_ascii_case(&token))
        .ok_or_else(|| s.to_owned())
    }
}

#[cfg(test)]
mod test {

    use super::ContentTransferEncoding;
    use crate::message::header::{HeaderName, HeaderValue, Headers};

    #[test]
    fn format_content_transfer_encoding() {
        let mut headers = Headers::new();

        headers.set_known(ContentTransferEncoding::SevenBit);

        assert_eq!(headers.to_string(), "Content-Transfer-Encoding: 7bit\r\n");

        headers.set_known(ContentTransferEncoding::Base64);

        assert_eq!(headers.to_string(), "Content-Transfer-Encoding: base64\r\n");
    }

    #[test]
    fn parse_content_transfer_encoding() {
        let mut headers = Headers::new();

        headers.insert_known(HeaderValue::new(
            HeaderName::new_from_ascii_str("Content-Transfer-Encoding"),
            "7bit".to_owned(),
        ));

        assert_eq!(
            headers.get::<ContentTransferEncoding>(),
            Some(ContentTransferEncoding::SevenBit)
        );

        headers.insert_known(HeaderValue::new(
            HeaderName::new_from_ascii_str("Content-Transfer-Encoding"),
            "base64".to_owned(),
        ));

        assert_eq!(
            headers.get::<ContentTransferEncoding>(),
            Some(ContentTransferEncoding::Base64)
        );
    }

    #[test]
    fn transfer_encoding_tokens_are_case_insensitive_and_unfold() {
        for (input, expected) in [
            ("BASE64", ContentTransferEncoding::Base64),
            ("Quoted-Printable", ContentTransferEncoding::QuotedPrintable),
            ("7BIT", ContentTransferEncoding::SevenBit),
            (" 8Bit\t", ContentTransferEncoding::EightBit),
            ("\r\n BINARY", ContentTransferEncoding::Binary),
            (
                "(a (nested\\) note)) BASE64",
                ContentTransferEncoding::Base64,
            ),
            ("7bit(trailing)", ContentTransferEncoding::SevenBit),
        ] {
            assert_eq!(input.parse::<ContentTransferEncoding>(), Ok(expected));
        }
        for bad in [
            "BASE64\r\n",
            "BASE64\n ",
            "base 64",
            "x-uuencode",
            "",
            "(open base64",
            "base64)",
            "(only a comment)",
            "BA(note)SE64",
        ] {
            assert!(bad.parse::<ContentTransferEncoding>().is_err(), "{bad:?}");
        }
    }
}

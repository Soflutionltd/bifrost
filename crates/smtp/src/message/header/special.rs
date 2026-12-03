use crate::{
    BoxError,
    message::header::{Header, HeaderName, HeaderValue},
};

/// Message format version, defined in [RFC2045](https://tools.ietf.org/html/rfc2045#section-4)
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct MimeVersion {
    major: u8,
    minor: u8,
}

/// MIME version 1.0
///
/// Should be used in all MIME messages.
pub const MIME_VERSION_1_0: MimeVersion = MimeVersion::new(1, 0);

impl MimeVersion {
    /// Build a new `MimeVersion` header
    pub const fn new(major: u8, minor: u8) -> Self {
        MimeVersion { major, minor }
    }

    /// Get the `major` value of this `MimeVersion` header.
    #[inline]
    pub const fn major(self) -> u8 {
        self.major
    }

    /// Get the `minor` value of this `MimeVersion` header.
    #[inline]
    pub const fn minor(self) -> u8 {
        self.minor
    }
}

impl Header for MimeVersion {
    fn name() -> HeaderName {
        HeaderName::new_from_ascii_str("MIME-Version")
    }

    /// Exactly `DIGITS "." DIGITS` around optional folding whitespace and
    /// comments.
    /// Anything trailing (`1.0.garbage`) is refused rather than read as
    /// `1.0`, because the message builders gate on this value.
    fn parse(s: &str) -> Result<Self, BoxError> {
        let token = super::unfold_token(s, false)
            .ok_or_else(|| String::from("MIME-Version header is not a single token"))?;
        let (major, minor) = token
            .split_once('.')
            .ok_or_else(|| String::from("MIME-Version header doesn't contain '.'"))?;
        let digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
        if !digits(major) || !digits(minor) {
            return Err(format!("MIME-Version header {token:?} is not DIGITS.DIGITS").into());
        }
        Ok(MimeVersion::new(major.parse()?, minor.parse()?))
    }

    fn display(&self) -> HeaderValue {
        HeaderValue::structured(Self::name(), format!("{}.{}", self.major, self.minor))
    }
}

impl Default for MimeVersion {
    fn default() -> Self {
        MIME_VERSION_1_0
    }
}

#[cfg(test)]
mod test {

    use super::{MIME_VERSION_1_0, MimeVersion};
    use crate::message::header::{HeaderName, HeaderValue, Headers};

    #[test]
    fn format_mime_version() {
        let mut headers = Headers::new();

        headers.set_known(MIME_VERSION_1_0);

        assert_eq!(headers.to_string(), "MIME-Version: 1.0\r\n");

        headers.set_known(MimeVersion::new(0, 1));

        assert_eq!(headers.to_string(), "MIME-Version: 0.1\r\n");
    }

    #[test]
    fn parse_mime_version() {
        let mut headers = Headers::new();

        headers.insert_known(HeaderValue::new(
            HeaderName::new_from_ascii_str("MIME-Version"),
            "1.0".to_owned(),
        ));

        assert_eq!(headers.get::<MimeVersion>(), Some(MIME_VERSION_1_0));

        headers.insert_known(HeaderValue::new(
            HeaderName::new_from_ascii_str("MIME-Version"),
            "0.1".to_owned(),
        ));

        assert_eq!(headers.get::<MimeVersion>(), Some(MimeVersion::new(0, 1)));
    }

    #[test]
    fn mime_version_refuses_trailing_garbage() {
        use crate::message::header::Header;
        assert_eq!(MimeVersion::parse(" 1.0\r\n ").unwrap(), MIME_VERSION_1_0);
        assert_eq!(
            MimeVersion::parse("1.0 (generated)").unwrap(),
            MIME_VERSION_1_0
        );
        assert_eq!(
            MimeVersion::parse("1.(generated)0").unwrap(),
            MIME_VERSION_1_0
        );
        for bad in ["1.0.garbage", "1.0 x", "1.", ".0", "1.0\r\n", "+1.0"] {
            assert!(MimeVersion::parse(bad).is_err(), "{bad:?}");
        }
    }
}

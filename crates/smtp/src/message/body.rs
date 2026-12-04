use std::ops::Deref;

use bifrost_mime::entity::{
    EncodingInput, MediaTypeEncodings, OutboundEncoding, canonicalize_text_crlf, choose_encoding,
    encode_payload, encoding_fits,
};

use crate::{
    error::Error,
    message::header::{ContentTransferEncoding, ContentType, Headers},
};

/// The shared outbound encoding behind a header token.
fn outbound(encoding: ContentTransferEncoding) -> OutboundEncoding {
    match encoding {
        ContentTransferEncoding::SevenBit => OutboundEncoding::SevenBit,
        ContentTransferEncoding::EightBit => OutboundEncoding::EightBit,
        ContentTransferEncoding::QuotedPrintable => OutboundEncoding::QuotedPrintable,
        ContentTransferEncoding::Base64 => OutboundEncoding::Base64,
        ContentTransferEncoding::Binary => OutboundEncoding::Binary,
    }
}

/// A [`Message`][super::Message] or [`SinglePart`][super::SinglePart] body that has already been encoded.
#[derive(Debug, Clone)]
pub struct Body {
    buf: Vec<u8>,
    encoding: ContentTransferEncoding,
    default_content_type: Option<ContentType>,
}

/// Either a `Vec<u8>` or a `String`.
///
/// If the content is valid utf-8 a `String` should be passed, as it
/// makes for a more efficient `Content-Transfer-Encoding` to be chosen.
#[derive(Debug, Clone)]
pub enum MaybeString {
    /// Binary data
    Binary(Vec<u8>),
    /// UTF-8 string
    String(String),
}

impl Body {
    /// Encode the supplied `buf`, making it ready to be sent as a body.
    ///
    /// Takes a `Vec<u8>` or a `String`.
    ///
    /// Automatically chooses the most efficient encoding between
    /// `7bit`, `quoted-printable` and `base64`.
    ///
    /// If `String` is passed, line endings are converted to `CRLF`.
    ///
    /// If `buf` is valid utf-8 a `String` should be supplied: a `String` is
    /// text and may be encoded as `quoted-printable` when it holds non-ASCII,
    /// while a `Vec<u8>` is opaque and holding non-ASCII always gets
    /// `base64` (ASCII bytes may still be `7bit` or `quoted-printable`).
    pub fn new<B: Into<MaybeString>>(buf: B) -> Self {
        let mut buf: MaybeString = buf.into();
        let default_content_type = buf.default_content_type();

        let encoding = buf.encoding(false);
        buf.encode_crlf();
        Self::new_impl(buf.into(), encoding, default_content_type)
    }

    /// Encode the supplied `buf`, using the provided `encoding`.
    ///
    /// [`Body::new`] is generally the better option.
    ///
    /// If `String` is passed, line endings are converted to `CRLF`.
    ///
    /// Returns an [`Err`] giving back the supplied `buf`, in case the chosen
    /// encoding would have resulted into `buf` being encoded
    /// into an invalid body.
    pub fn new_with_encoding<B: Into<MaybeString>>(
        buf: B,
        encoding: ContentTransferEncoding,
    ) -> Result<Self, Vec<u8>> {
        let mut buf: MaybeString = buf.into();
        let default_content_type = buf.default_content_type();

        if !encoding_fits(buf.encoding_input(), outbound(encoding)) {
            return Err(buf.into());
        }

        buf.encode_crlf();
        Ok(Self::new_impl(buf.into(), encoding, default_content_type))
    }

    /// Builds a new `Body` using a pre-encoded buffer.
    ///
    /// **Generally not you want.**
    ///
    /// Builders check the declared encoding against the Content-Type and
    /// emit `buf` as is. Under `7bit` or `8bit` it
    /// must already be legal on the wire: CRLF line endings, no line longer
    /// than 998 octets before its CRLF, no NUL, and ASCII only for `7bit`.
    #[inline]
    pub fn dangerous_pre_encoded(buf: Vec<u8>, encoding: ContentTransferEncoding) -> Self {
        Self {
            buf,
            encoding,
            default_content_type: None,
        }
    }

    /// Encodes the supplied `buf` using the provided `encoding`, through the
    /// shared `bifrost_mime::entity` encoder. That encoder never rewrites
    /// line endings; this builder's documented policy that a bare LF is a
    /// line break under quoted-printable (byte input included) is applied
    /// here, before encoding.
    fn new_impl(
        buf: Vec<u8>,
        encoding: ContentTransferEncoding,
        default_content_type: Option<ContentType>,
    ) -> Self {
        match encoding {
            ContentTransferEncoding::SevenBit
            | ContentTransferEncoding::EightBit
            | ContentTransferEncoding::Binary => Self {
                buf,
                encoding,
                default_content_type,
            },
            ContentTransferEncoding::QuotedPrintable => {
                // The shared encoder escapes a bare LF as `=0A`, so a bare LF
                // is turned into CRLF first; that keeps it a line break, which
                // is how this builder has always emitted it.
                let mut buf = buf;
                canonicalize_text_crlf(&mut buf);
                Self {
                    buf: encode_payload(&buf, OutboundEncoding::QuotedPrintable),
                    encoding,
                    default_content_type,
                }
            }
            ContentTransferEncoding::Base64 => Self {
                buf: encode_payload(&buf, OutboundEncoding::Base64),
                encoding,
                default_content_type,
            },
        }
    }

    /// Returns the length of this `Body` in bytes.
    #[inline]
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    /// Returns `true` if this `Body` has a length of zero, `false` otherwise.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    /// Returns the `Content-Transfer-Encoding` of this `Body`.
    #[inline]
    pub fn encoding(&self) -> ContentTransferEncoding {
        self.encoding
    }

    pub(crate) fn default_content_type(&self) -> Option<ContentType> {
        self.default_content_type.clone()
    }

    /// Consumes `Body` and returns the inner `Vec<u8>`
    #[inline]
    pub fn into_vec(self) -> Vec<u8> {
        self.buf
    }
}

impl MaybeString {
    fn default_content_type(&self) -> Option<ContentType> {
        match self {
            Self::String(_) => Some(ContentType::TEXT_PLAIN),
            Self::Binary(_) => None,
        }
    }

    /// Suggests the best `Content-Transfer-Encoding` to be used for this `MaybeString`
    ///
    /// The `binary` encoding is never returned
    fn encoding(&self, supports_utf8: bool) -> ContentTransferEncoding {
        match choose_encoding(self.encoding_input(), supports_utf8) {
            OutboundEncoding::SevenBit => ContentTransferEncoding::SevenBit,
            OutboundEncoding::EightBit => ContentTransferEncoding::EightBit,
            OutboundEncoding::QuotedPrintable => ContentTransferEncoding::QuotedPrintable,
            // The chooser never picks `Binary`.
            _ => ContentTransferEncoding::Base64,
        }
    }

    /// The chooser input: a `String` is text, bytes are opaque.
    fn encoding_input(&self) -> EncodingInput<'_> {
        match self {
            Self::String(s) => EncodingInput::Text(s),
            Self::Binary(b) => EncodingInput::Bytes(b),
        }
    }

    /// Encode line endings to CRLF if the variant is `String`
    fn encode_crlf(&mut self) {
        match self {
            Self::String(string) => in_place_crlf_line_endings(string),
            Self::Binary(_) => {}
        }
    }

    /// Canonicalize line endings for a payload the caller declared
    /// line-oriented by asking for a literal `7bit` / `8bit` encoding, bytes
    /// included. Without it a bare `LF` would reach the DATA writer, which
    /// dot-stuffs it defensively, and a CRLF-strict relay delivers the extra
    /// dot as content. Bytes with no such declaration are opaque and are
    /// never rewritten here.
    fn canonicalize_lines(&mut self) {
        match self {
            Self::String(string) => in_place_crlf_line_endings(string),
            Self::Binary(bytes) => canonicalize_text_crlf(bytes),
        }
    }
}

/// Media-type restrictions a builder passes to the body converter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum LiteralFallback {
    /// Use the shared chooser automatically or when a literal request does
    /// not fit. A recipient can decode the re-encoded body intact.
    Reencode,
    /// Only 7bit, 8bit and binary are permitted. Automatic selection tries
    /// the line-oriented options, and an unrepresentable request is refused.
    Refuse,
    /// Only 7bit is permitted.
    SevenBitOnly,
    /// 8bit, quoted-printable and base64 are permitted.
    GlobalReport,
}

impl LiteralFallback {
    pub(super) fn for_content_type(content_type: Option<&ContentType>) -> Self {
        let Some(content_type) = content_type else {
            return Self::Reencode;
        };
        // The full subtype, `+suffix` included: `message/global+x` is not
        // `message/global`.
        let media_type = content_type.media_type();
        match MediaTypeEncodings::for_media_type(media_type.type_(), media_type.subtype()) {
            MediaTypeEncodings::IdentityOnly => Self::Refuse,
            MediaTypeEncodings::SevenBitOnly => Self::SevenBitOnly,
            MediaTypeEncodings::GlobalReport => Self::GlobalReport,
            _ => Self::Reencode,
        }
    }

    /// The shared media-type table's answer for this policy.
    fn encodings(self) -> MediaTypeEncodings {
        match self {
            Self::Reencode => MediaTypeEncodings::Any,
            Self::Refuse => MediaTypeEncodings::IdentityOnly,
            Self::SevenBitOnly => MediaTypeEncodings::SevenBitOnly,
            Self::GlobalReport => MediaTypeEncodings::GlobalReport,
        }
    }

    pub(super) fn allows(self, encoding: ContentTransferEncoding) -> bool {
        self.encodings().allows(outbound(encoding))
    }

    fn automatic_body(self, mut buf: MaybeString) -> Option<Body> {
        use ContentTransferEncoding::{Base64, EightBit, SevenBit};

        let encoding = match self {
            Self::Reencode => return Some(Body::new(buf)),
            Self::Refuse | Self::SevenBitOnly => {
                [SevenBit, EightBit].into_iter().find(|&encoding| {
                    self.allows(encoding) && encoding_fits(buf.encoding_input(), outbound(encoding))
                })?
            }
            Self::GlobalReport => {
                let chosen = buf.encoding(false);
                if self.allows(chosen) { chosen } else { Base64 }
            }
        };
        let default_content_type = buf.default_content_type();
        buf.encode_crlf();
        Some(Body::new_impl(buf.into(), encoding, default_content_type))
    }
}

/// Build the payload once and publish its actual encoding. An enterprise
/// send queue must report a media-type mismatch before submitting MIME a
/// recipient cannot decode. For an already encoded body, the check compares
/// metadata only, so it cannot change caller-supplied bytes.
///
/// A Content-Type or Content-Transfer-Encoding that is present but does not
/// parse is refused: treating it as absent would check the body against a
/// default the recipient never sees, or overwrite the caller's request. A
/// present Content-Type is re-set from its parsed value, so the field the
/// recipient reads is the one the policy was checked against. A
/// `multipart/*` type on a single part declares caller-framed bytes, which
/// this builder cannot frame, so it must carry the framing a reader needs:
/// one plain legal boundary (the rule every multipart door shares).
pub(super) fn build_body(headers: &mut Headers, body: impl IntoBody) -> Result<Body, Error> {
    let content_type = headers.get_present::<ContentType>()?;
    let requested = headers.get_present::<ContentTransferEncoding>()?;
    if let Some(content_type) = &content_type {
        if content_type.media_type().type_() == "multipart" {
            content_type
                .media_type()
                .multipart_boundary()
                .map_err(|error| Error::InvalidInput(error.to_string()))?;
        }
        headers.set(content_type.clone())?;
    }
    let policy = LiteralFallback::for_content_type(content_type.as_ref());
    let type_name = content_type.as_ref().map_or_else(
        || "the default media type".to_owned(),
        |ct| ct.media_type().essence(),
    );
    let body = body.into_body(requested, policy).ok_or_else(|| {
        let detail = requested.map_or_else(
            || "any permitted Content-Transfer-Encoding".to_owned(),
            |encoding| format!("the requested Content-Transfer-Encoding {encoding}"),
        );
        Error::InvalidInput(format!("the body cannot use {detail} with {type_name}"))
    })?;
    if !policy.allows(body.encoding()) {
        return Err(Error::InvalidInput(format!(
            "Content-Transfer-Encoding {} is invalid for {type_name}",
            body.encoding(),
        )));
    }
    if content_type.is_none()
        && let Some(default) = body.default_content_type()
    {
        headers.set_known(default);
    }
    headers.set_known(body.encoding());
    Ok(body)
}

/// A trait for something that takes an encoded [`Body`].
///
/// Used by [`MessageBuilder::body`][super::MessageBuilder::body] and
/// [`SinglePartBuilder::body`][super::SinglePartBuilder::body],
/// which can either take something that can be encoded into [`Body`]
/// or a pre-encoded [`Body`].
///
/// With no request, choose an encoding allowed by the media-type policy.
/// A literal `7bit` or `8bit` request declares the payload line-oriented, so
/// its line endings are canonicalized to CRLF (bytes included). The policy
/// governs whether a request that does not fit can be re-encoded.
pub trait IntoBody {
    /// Encode as a valid body, or return `None` when the policy cannot
    /// accommodate the request or payload.
    fn into_body(
        self,
        encoding: Option<ContentTransferEncoding>,
        fallback: LiteralFallback,
    ) -> Option<Body>;
}

impl<T> IntoBody for T
where
    T: Into<MaybeString>,
{
    fn into_body(
        self,
        encoding: Option<ContentTransferEncoding>,
        fallback: LiteralFallback,
    ) -> Option<Body> {
        let mut buf: MaybeString = self.into();
        match encoding {
            None => fallback.automatic_body(buf),
            Some(
                encoding @ (ContentTransferEncoding::SevenBit | ContentTransferEncoding::EightBit),
            ) => {
                buf.canonicalize_lines();
                if !fallback.allows(encoding) {
                    return None;
                }
                if encoding_fits(buf.encoding_input(), outbound(encoding)) {
                    let default_content_type = buf.default_content_type();
                    return Some(Body::new_impl(buf.into(), encoding, default_content_type));
                }
                match fallback {
                    LiteralFallback::Reencode | LiteralFallback::GlobalReport => {
                        fallback.automatic_body(buf)
                    }
                    LiteralFallback::Refuse | LiteralFallback::SevenBitOnly => None,
                }
            }
            Some(encoding) if fallback.allows(encoding) => {
                Body::new_with_encoding(buf, encoding).ok()
            }
            Some(_) => None,
        }
    }
}

impl IntoBody for Body {
    /// A pre-encoded body is never inspected or rewritten.
    fn into_body(
        self,
        encoding: Option<ContentTransferEncoding>,
        fallback: LiteralFallback,
    ) -> Option<Body> {
        let _ = (encoding, fallback);
        Some(self)
    }
}

impl AsRef<[u8]> for Body {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.buf.as_ref()
    }
}

impl From<Vec<u8>> for MaybeString {
    #[inline]
    fn from(b: Vec<u8>) -> Self {
        Self::Binary(b)
    }
}

impl From<String> for MaybeString {
    #[inline]
    fn from(s: String) -> Self {
        Self::String(s)
    }
}

impl From<MaybeString> for Vec<u8> {
    #[inline]
    fn from(s: MaybeString) -> Self {
        match s {
            MaybeString::Binary(b) => b,
            MaybeString::String(s) => s.into(),
        }
    }
}

impl Deref for MaybeString {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &Self::Target {
        match self {
            Self::Binary(b) => b.as_ref(),
            Self::String(s) => s.as_ref(),
        }
    }
}

/// In place conversion to CRLF line endings, through the shared text
/// canonicalization (a CR before every bare LF; a bare CR is kept).
fn in_place_crlf_line_endings(string: &mut String) {
    let mut bytes = std::mem::take(string).into_bytes();
    canonicalize_text_crlf(&mut bytes);
    *string = String::from_utf8(bytes).expect("CR insertion keeps UTF-8 valid");
}

#[cfg(test)]
mod test {

    use super::{
        Body, ContentTransferEncoding, IntoBody, LiteralFallback, canonicalize_text_crlf,
        in_place_crlf_line_endings,
    };

    #[test]
    fn raw_byte_message_normalization_converts_only_bare_lf() {
        let mut bytes = b"first\nsecond\r\nthird\n".to_vec();

        canonicalize_text_crlf(&mut bytes);

        assert_eq!(bytes, b"first\r\nsecond\r\nthird\r\n");
    }

    /// With no requested encoding, every input yields a body and never a
    /// literal one that is illegal on the wire. A `String` of 75 octets plus
    /// a bare LF chooses 7bit before CRLF canonicalization and used to be
    /// re-checked against the chooser's 76-octet cutoff afterwards, which
    /// panicked.
    #[test]
    fn unrequested_encoding_never_fails_or_emits_illegal_literal() {
        use bifrost_mime::entity::{EncodingInput, encoding_fits};

        let long_line = "a".repeat(1500);
        let cases: Vec<super::MaybeString> = vec![
            format!("{}\n", "a".repeat(75)).into(),
            format!("{}\nb", "a".repeat(76)).into(),
            b"bare\nlf\nlines".to_vec().into(),
            b"bare\rcr\rlines".to_vec().into(),
            b"\0nul byte\n".to_vec().into(),
            long_line.clone().into(),
            long_line.into_bytes().into(),
            "\u{e9}".repeat(700).into(),
        ];
        for case in cases {
            let body = case
                .clone()
                .into_body(None, LiteralFallback::Reencode)
                .expect("no requested encoding is never refused");
            if matches!(
                body.encoding(),
                ContentTransferEncoding::SevenBit | ContentTransferEncoding::EightBit
            ) {
                assert!(encoding_fits(
                    EncodingInput::Bytes(body.as_ref()),
                    super::outbound(body.encoding())
                ));
            }
        }
    }

    /// A literal request whose lines fit within 998 octets is honoured even
    /// past the chooser's 76-octet preference, and one past 998 octets is
    /// re-encoded rather than refused or emitted long.
    #[test]
    fn literal_request_is_honoured_to_998_octets_then_reencoded() {
        for encoding in [
            ContentTransferEncoding::SevenBit,
            ContentTransferEncoding::EightBit,
        ] {
            let fits = format!("{}\nend", "a".repeat(998));
            let body = fits
                .into_body(Some(encoding), LiteralFallback::Reencode)
                .unwrap();
            assert_eq!(body.encoding(), encoding);
            assert_eq!(
                body.as_ref(),
                format!("{}\r\nend", "a".repeat(998)).as_bytes()
            );

            let long = format!("{}\nend", "a".repeat(999));
            let body = long
                .clone()
                .into_body(Some(encoding), LiteralFallback::Reencode)
                .unwrap();
            assert_eq!(body.encoding(), ContentTransferEncoding::QuotedPrintable);
            // Only soft line breaks were added: the input needs no escapes.
            let encoded = std::str::from_utf8(body.as_ref()).unwrap();
            assert!(encoded.split("\r\n").all(|line| line.len() <= 76));
            assert_eq!(
                encoded.replace("=\r\n", ""),
                format!("{}\r\nend", "a".repeat(999))
            );

            assert!(
                long.into_body(Some(encoding), LiteralFallback::Refuse)
                    .is_none()
            );
        }
    }

    /// A literal request declares bytes line-oriented: a bare LF becomes a
    /// CRLF line break whether the body stays literal or is re-encoded.
    #[test]
    fn literal_request_canonicalizes_byte_line_endings() {
        let body = b"one\ntwo\n"
            .to_vec()
            .into_body(
                Some(ContentTransferEncoding::SevenBit),
                LiteralFallback::Reencode,
            )
            .unwrap();
        assert_eq!(body.encoding(), ContentTransferEncoding::SevenBit);
        assert_eq!(body.as_ref(), b"one\r\ntwo\r\n");

        let mut long = vec![b'a'; 999];
        long.extend_from_slice(b"\nend\xff");
        let body = long
            .into_body(
                Some(ContentTransferEncoding::EightBit),
                LiteralFallback::Reencode,
            )
            .unwrap();
        assert_eq!(body.encoding(), ContentTransferEncoding::Base64);
        let mut expected = vec![b'a'; 999];
        expected.extend_from_slice(b"\r\nend\xff");
        let text: String = std::str::from_utf8(body.as_ref())
            .unwrap()
            .split("\r\n")
            .collect();
        use base64::Engine as _;
        assert_eq!(
            base64::engine::general_purpose::STANDARD
                .decode(text)
                .unwrap(),
            expected
        );
    }

    #[test]
    fn identity_only_media_types_refuse_the_fallback() {
        use super::super::header::ContentType;
        for (content_type, expected) in [
            ("message/rfc822", LiteralFallback::Refuse),
            ("message/delivery-status", LiteralFallback::SevenBitOnly),
            ("multipart/mixed; boundary=x", LiteralFallback::Refuse),
            ("message/global", LiteralFallback::Reencode),
            ("message/global-headers", LiteralFallback::Reencode),
            // The full subtype decides: a suffix makes it another type.
            ("message/global+x", LiteralFallback::Refuse),
            ("MESSAGE/RFC822", LiteralFallback::Refuse),
            ("text/plain", LiteralFallback::Reencode),
            ("application/octet-stream", LiteralFallback::Reencode),
        ] {
            let content_type = ContentType::parse(content_type).unwrap();
            assert_eq!(
                LiteralFallback::for_content_type(Some(&content_type)),
                expected
            );
        }
        assert_eq!(
            LiteralFallback::for_content_type(None),
            LiteralFallback::Reencode
        );
    }

    #[test]
    fn seven_bit_detect() {
        let encoded = Body::new(String::from("Hello, world!"));

        assert_eq!(encoded.encoding(), ContentTransferEncoding::SevenBit);
        assert_eq!(encoded.as_ref(), b"Hello, world!");
    }

    #[test]
    fn seven_bit_encode() {
        let encoded = Body::new_with_encoding(
            String::from("Hello, world!"),
            ContentTransferEncoding::SevenBit,
        )
        .unwrap();

        assert_eq!(encoded.encoding(), ContentTransferEncoding::SevenBit);
        assert_eq!(encoded.as_ref(), b"Hello, world!");
    }

    #[test]
    fn seven_bit_too_long_detect() {
        let encoded = Body::new("Hello, world!".repeat(100));

        assert_eq!(encoded.encoding(), ContentTransferEncoding::QuotedPrintable);
        assert_eq!(
            encoded.as_ref(),
            concat!(
                "Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, wor=\r\n",
                "ld!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, =\r\n",
                "world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hell=\r\n",
                "o, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!H=\r\n",
                "ello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, worl=\r\n",
                "d!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, w=\r\n",
                "orld!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello=\r\n",
                ", world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!He=\r\n",
                "llo, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world=\r\n",
                "!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, wo=\r\n",
                "rld!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello,=\r\n",
                " world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hel=\r\n",
                "lo, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!=\r\n",
                "Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, wor=\r\n",
                "ld!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, =\r\n",
                "world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hell=\r\n",
                "o, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!H=\r\n",
                "ello, world!Hello, world!"
            )
            .as_bytes()
        );
    }

    #[test]
    fn seven_bit_too_long_fail() {
        let result = Body::new_with_encoding(
            "Hello, world!".repeat(100),
            ContentTransferEncoding::SevenBit,
        );

        assert!(result.is_err());
    }

    #[test]
    fn seven_bit_too_long_encode_quotedprintable() {
        let encoded = Body::new_with_encoding(
            "Hello, world!".repeat(100),
            ContentTransferEncoding::QuotedPrintable,
        )
        .unwrap();

        assert_eq!(encoded.encoding(), ContentTransferEncoding::QuotedPrintable);
        assert_eq!(
            encoded.as_ref(),
            concat!(
                "Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, wor=\r\n",
                "ld!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, =\r\n",
                "world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hell=\r\n",
                "o, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!H=\r\n",
                "ello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, worl=\r\n",
                "d!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, w=\r\n",
                "orld!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello=\r\n",
                ", world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!He=\r\n",
                "llo, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world=\r\n",
                "!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, wo=\r\n",
                "rld!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello,=\r\n",
                " world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hel=\r\n",
                "lo, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!=\r\n",
                "Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, wor=\r\n",
                "ld!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, =\r\n",
                "world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!Hell=\r\n",
                "o, world!Hello, world!Hello, world!Hello, world!Hello, world!Hello, world!H=\r\n",
                "ello, world!Hello, world!"
            )
            .as_bytes()
        );
    }

    #[test]
    fn seven_bit_invalid() {
        let result = Body::new_with_encoding(
            String::from("Привет, мир!"),
            ContentTransferEncoding::SevenBit,
        );

        assert!(result.is_err());
    }

    #[test]
    fn eight_bit_encode() {
        let encoded = Body::new_with_encoding(
            String::from("Привет, мир!"),
            ContentTransferEncoding::EightBit,
        )
        .unwrap();

        assert_eq!(encoded.encoding(), ContentTransferEncoding::EightBit);
        assert_eq!(encoded.as_ref(), "Привет, мир!".as_bytes());
    }

    #[test]
    fn eight_bit_too_long_fail() {
        let result = Body::new_with_encoding(
            "Привет, мир!".repeat(200),
            ContentTransferEncoding::EightBit,
        );

        assert!(result.is_err());
    }

    #[test]
    fn quoted_printable_detect() {
        let encoded = Body::new(String::from("Questo messaggio è corto"));

        assert_eq!(encoded.encoding(), ContentTransferEncoding::QuotedPrintable);
        assert_eq!(encoded.as_ref(), b"Questo messaggio =C3=A8 corto");
    }

    #[test]
    fn quoted_printable_encode_ascii() {
        let encoded = Body::new_with_encoding(
            String::from("Hello, world!"),
            ContentTransferEncoding::QuotedPrintable,
        )
        .unwrap();

        assert_eq!(encoded.encoding(), ContentTransferEncoding::QuotedPrintable);
        assert_eq!(encoded.as_ref(), b"Hello, world!");
    }

    #[test]
    fn quoted_printable_encode_utf8() {
        let encoded = Body::new_with_encoding(
            String::from("Привет, мир!"),
            ContentTransferEncoding::QuotedPrintable,
        )
        .unwrap();

        assert_eq!(encoded.encoding(), ContentTransferEncoding::QuotedPrintable);
        assert_eq!(
            encoded.as_ref(),
            b"=D0=9F=D1=80=D0=B8=D0=B2=D0=B5=D1=82, =D0=BC=D0=B8=D1=80!".as_ref()
        );
    }

    #[test]
    fn quoted_printable_encode_line_wrap() {
        let encoded = Body::new(String::from(
            "Se lo standard \u{1F4EC} fosse stato più semplice avremmo finito molto prima.",
        ));

        assert_eq!(encoded.encoding(), ContentTransferEncoding::QuotedPrintable);
        println!("{}", std::str::from_utf8(encoded.as_ref()).unwrap());
        assert_eq!(
            encoded.as_ref(),
            concat!(
                "Se lo standard =F0=9F=93=AC fosse stato pi=C3=B9 semplice avremmo finito mo=\r\n",
                "lto prima."
            )
            .as_bytes()
        );
    }

    #[test]
    fn base64_detect() {
        let input = Body::new(vec![0; 80]);
        let encoding = input.encoding();
        assert_eq!(encoding, ContentTransferEncoding::Base64);
    }

    #[test]
    fn base64_encode_bytes() {
        let encoded =
            Body::new_with_encoding(vec![0; 80], ContentTransferEncoding::Base64).unwrap();

        assert_eq!(encoded.encoding(), ContentTransferEncoding::Base64);
        assert_eq!(
            encoded.as_ref(),
            concat!(
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\r\n",
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
            )
            .as_bytes()
        );
    }

    #[test]
    fn base64_encode_bytes_wrapping() {
        let encoded = Body::new_with_encoding(
            [0, 1, 2, 3, 4, 5, 6, 7, 8, 9].repeat(20),
            ContentTransferEncoding::Base64,
        )
        .unwrap();

        assert_eq!(encoded.encoding(), ContentTransferEncoding::Base64);
        assert_eq!(
            encoded.as_ref(),
            concat!(
                "AAECAwQFBgcICQABAgMEBQYHCAkAAQIDBAUGBwgJAAECAwQFBgcICQABAgMEBQYHCAkAAQIDBAUG\r\n",
                "BwgJAAECAwQFBgcICQABAgMEBQYHCAkAAQIDBAUGBwgJAAECAwQFBgcICQABAgMEBQYHCAkAAQID\r\n",
                "BAUGBwgJAAECAwQFBgcICQABAgMEBQYHCAkAAQIDBAUGBwgJAAECAwQFBgcICQABAgMEBQYHCAkA\r\n",
                "AQIDBAUGBwgJAAECAwQFBgcICQABAgMEBQYHCAk="
            )
            .as_bytes()
        );
    }

    #[test]
    fn base64_encode_ascii() {
        let encoded = Body::new_with_encoding(
            String::from("Hello World!"),
            ContentTransferEncoding::Base64,
        )
        .unwrap();

        assert_eq!(encoded.encoding(), ContentTransferEncoding::Base64);
        assert_eq!(encoded.as_ref(), b"SGVsbG8gV29ybGQh");
    }

    #[test]
    fn base64_encode_ascii_wrapping() {
        let encoded =
            Body::new_with_encoding("Hello World!".repeat(20), ContentTransferEncoding::Base64)
                .unwrap();

        assert_eq!(encoded.encoding(), ContentTransferEncoding::Base64);
        assert_eq!(
            encoded.as_ref(),
            concat!(
                "SGVsbG8gV29ybGQhSGVsbG8gV29ybGQhSGVsbG8gV29ybGQhSGVsbG8gV29ybGQhSGVsbG8gV29y\r\n",
                "bGQhSGVsbG8gV29ybGQhSGVsbG8gV29ybGQhSGVsbG8gV29ybGQhSGVsbG8gV29ybGQhSGVsbG8g\r\n",
                "V29ybGQhSGVsbG8gV29ybGQhSGVsbG8gV29ybGQhSGVsbG8gV29ybGQhSGVsbG8gV29ybGQhSGVs\r\n",
                "bG8gV29ybGQhSGVsbG8gV29ybGQhSGVsbG8gV29ybGQhSGVsbG8gV29ybGQhSGVsbG8gV29ybGQh\r\n",
                "SGVsbG8gV29ybGQh"
            )
            .as_bytes()
        );
    }

    #[test]
    fn crlf() {
        let mut string = String::from("Send me a \u{2709}\u{FE0F}\nwith\nbifrost_smtp!\n\u{1F600}");

        in_place_crlf_line_endings(&mut string);
        assert_eq!(
            string,
            "Send me a \u{2709}\u{FE0F}\r\nwith\r\nbifrost_smtp!\r\n\u{1F600}"
        );
    }

    #[test]
    fn harsh_crlf() {
        let mut string = String::from(
            "\n\nSend me a \u{2709}\u{FE0F}\r\n\nwith\n\nbifrost_smtp!\n\r\n\u{1F600}",
        );

        in_place_crlf_line_endings(&mut string);
        assert_eq!(
            string,
            "\r\n\r\nSend me a \u{2709}\u{FE0F}\r\n\r\nwith\r\n\r\nbifrost_smtp!\r\n\r\n\u{1F600}"
        );
    }

    #[test]
    fn crlf_noop() {
        let mut string =
            String::from("\r\nSend me a \u{2709}\u{FE0F}\r\nwith\r\nbifrost_smtp!\r\n\u{1F600}");

        in_place_crlf_line_endings(&mut string);
        assert_eq!(
            string,
            "\r\nSend me a \u{2709}\u{FE0F}\r\nwith\r\nbifrost_smtp!\r\n\u{1F600}"
        );
    }
}

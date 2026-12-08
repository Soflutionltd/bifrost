//! Provides a strongly typed way to build emails
//!
//! ## Usage
//!
//! This section demonstrates how to build messages.
//!
//! <style>
//! summary, details:not([open]) { cursor: pointer; }
//! </style>
//!
//!
//! ### Plain body
//!
//! The easiest way of creating a message, which uses a plain text body.
//!
//! ```rust
//! use bifrost_smtp::message::{Message, header::ContentType};
//!
//! # use std::error::Error;
//! # fn main() -> Result<(), Box<dyn Error>> {
//! let m = Message::builder()
//!     .from("NoBody <nobody@domain.tld>".parse()?)
//!     .reply_to("Yuin <yuin@domain.tld>".parse()?)
//!     .to("Hei <hei@domain.tld>".parse()?)
//!     .subject("Happy new year")
//!     .header(ContentType::TEXT_PLAIN)
//!     .body(String::from("Be happy!"))?;
//! # Ok(())
//! # }
//! ```
//!
//! Which produces:
//! <details>
//! <summary>Click to expand</summary>
//!
//! ```sh
//! From: NoBody <nobody@domain.tld>
//! Reply-To: Yuin <yuin@domain.tld>
//! To: Hei <hei@domain.tld>
//! Subject: Happy new year
//! Date: Sat, 12 Dec 2020 16:33:19 GMT
//! Content-Type: text/plain; charset=utf-8
//! Content-Transfer-Encoding: 7bit
//!
//! Be happy!
//! ```
//! </details>
//! <br />
//!
//! The unicode header data is encoded using _UTF8-Base64_ encoding, when necessary.
//!
//! The `Content-Transfer-Encoding` is chosen based on the best encoding
//! available for the given body, between `7bit`, `quoted-printable` and `base64`.
//!
//! ### Plain and HTML body
//!
//! Uses a MIME body to include both plain text and HTML versions of the body.
//!
//! ```rust
//! # use std::error::Error;
//! use bifrost_smtp::message::{Message, MultiPart, SinglePart, header};
//!
//! # fn main() -> Result<(), Box<dyn Error>> {
//! let m = Message::builder()
//!     .from("NoBody <nobody@domain.tld>".parse()?)
//!     .reply_to("Yuin <yuin@domain.tld>".parse()?)
//!     .to("Hei <hei@domain.tld>".parse()?)
//!     .subject("Happy new year")
//!     .multipart(MultiPart::alternative_plain_html(
//!         String::from("Hello, world! :)"),
//!         String::from("<p><b>Hello</b>, <i>world</i>! <img src=\"cid:123\"></p>"),
//!     ))?;
//! # Ok(())
//! # }
//! ```
//!
//! Which produces:
//! <details>
//! <summary>Click to expand</summary>
//!
//! ```sh
//! From: NoBody <nobody@domain.tld>
//! Reply-To: Yuin <yuin@domain.tld>
//! To: Hei <hei@domain.tld>
//! Subject: Happy new year
//! MIME-Version: 1.0
//! Date: Sat, 12 Dec 2020 16:33:19 GMT
//! Content-Type: multipart/alternative;
//!  boundary=0oVZ2r6AoLAhLlb0gPNSKy6BEqdS2IfwxrcbUuo1
//!
//! --0oVZ2r6AoLAhLlb0gPNSKy6BEqdS2IfwxrcbUuo1
//! Content-Type: text/plain; charset=utf8
//! Content-Transfer-Encoding: 7bit
//!
//! Hello, world! :)
//! --0oVZ2r6AoLAhLlb0gPNSKy6BEqdS2IfwxrcbUuo1
//! Content-Type: text/html; charset=utf8
//! Content-Transfer-Encoding: 7bit
//!
//! <p><b>Hello</b>, <i>world</i>! <img src="cid:123"></p>
//! --0oVZ2r6AoLAhLlb0gPNSKy6BEqdS2IfwxrcbUuo1--
//! ```
//! </details>
//!
//! ### Complex MIME body
//!
//! This example shows how to include both plain and HTML versions of the body,
//! attachments and inlined images.
//!
//! ```rust
//! # use std::error::Error;
//! use bifrost_smtp::message::{Attachment, Body, Message, MultiPart, SinglePart, header};
//!
//! # fn main() -> Result<(), Box<dyn Error>> {
//! let image = b"\x89PNG\r\n\x1a\n".to_vec();
//! // this image_body can be cloned and reused between emails.
//! // since `Body` holds a pre-encoded body, reusing it means avoiding having
//! // to re-encode the same body for every email (this clearly only applies
//! // when sending multiple emails with the same attachment).
//! let image_body = Body::new(image);
//!
//! let m = Message::builder()
//!     .from("NoBody <nobody@domain.tld>".parse()?)
//!     .reply_to("Yuin <yuin@domain.tld>".parse()?)
//!     .to("Hei <hei@domain.tld>".parse()?)
//!     .subject("Happy new year")
//!     .multipart(
//!         MultiPart::mixed()
//!             .multipart(
//!                 MultiPart::alternative()
//!                     .singlepart(SinglePart::plain(String::from("Hello, world! :)")))
//!                     .multipart(
//!                         MultiPart::related()
//!                             .singlepart(SinglePart::html(String::from(
//!                                 "<p><b>Hello</b>, <i>world</i>! <img src=cid:123></p>",
//!                             )))
//!                             .singlepart(
//!                                 Attachment::new_inline(String::from("123"))
//!                                     .body(image_body, "image/png".parse().unwrap()),
//!                             ),
//!                     ),
//!             )
//!             .singlepart(Attachment::new(String::from("example.rs")).body(
//!                 String::from("fn main() { println!(\"Hello, World!\") }"),
//!                 "text/plain".parse().unwrap(),
//!             )),
//!     )?;
//! # Ok(())
//! # }
//! ```
//!
//! Which produces:
//! <details>
//! <summary>Click to expand</summary>
//!
//! ```sh
//! From: NoBody <nobody@domain.tld>
//! Reply-To: Yuin <yuin@domain.tld>
//! To: Hei <hei@domain.tld>
//! Subject: Happy new year
//! MIME-Version: 1.0
//! Date: Sat, 12 Dec 2020 16:30:45 GMT
//! Content-Type: multipart/mixed;
//!  boundary=0oVZ2r6AoLAhLlb0gPNSKy6BEqdS2IfwxrcbUuo1
//!
//! --0oVZ2r6AoLAhLlb0gPNSKy6BEqdS2IfwxrcbUuo1
//! Content-Type: multipart/alternative;
//!  boundary=EyXdAZIgZuyUjAounq4Aj44a6MpJfqCKhm6pE1zk
//!
//! --EyXdAZIgZuyUjAounq4Aj44a6MpJfqCKhm6pE1zk
//! Content-Type: text/plain; charset=utf8
//! Content-Transfer-Encoding: 7bit
//!
//! Hello, world! :)
//! --EyXdAZIgZuyUjAounq4Aj44a6MpJfqCKhm6pE1zk
//! Content-Type: multipart/related;
//!  boundary=eM5Z18WZVOQsqi5GQ71XGAXk6NNvHUA1Xv1FWrXr
//!
//! --eM5Z18WZVOQsqi5GQ71XGAXk6NNvHUA1Xv1FWrXr
//! Content-Type: text/html; charset=utf8
//! Content-Transfer-Encoding: 7bit
//!
//! <p><b>Hello</b>, <i>world</i>! <img src=cid:123></p>
//! --eM5Z18WZVOQsqi5GQ71XGAXk6NNvHUA1Xv1FWrXr
//! Content-Type: image/png
//! Content-Disposition: inline
//! Content-ID: <123>
//! Content-Transfer-Encoding: base64
//!
//! PHNtaWxlLXJhdy1pbWFnZS1kYXRhPg==
//! --eM5Z18WZVOQsqi5GQ71XGAXk6NNvHUA1Xv1FWrXr--
//! --EyXdAZIgZuyUjAounq4Aj44a6MpJfqCKhm6pE1zk--
//! --0oVZ2r6AoLAhLlb0gPNSKy6BEqdS2IfwxrcbUuo1
//! Content-Type: text/plain; charset=utf8
//! Content-Disposition: attachment; filename="example.rs"
//! Content-Transfer-Encoding: 7bit
//!
//! fn main() { println!("Hello, World!") }
//! --0oVZ2r6AoLAhLlb0gPNSKy6BEqdS2IfwxrcbUuo1--
//! ```
//! </details>

use std::{borrow::Cow, io::Write, iter, time::SystemTime};

// pub: users attach files and inline parts through the message builder.
pub use attachment::Attachment;
// pub: users provide raw, string, or pre-encoded message bodies.
pub use body::{Body, IntoBody, LiteralFallback, MaybeString};

#[cfg(feature = "dkim")]
// pub: users opt into DKIM signing types when the feature is enabled.
pub use dkim::*;
// pub: users construct typed mailbox headers and address lists.
pub use mailbox::*;
// pub: users construct MIME singlepart and multipart bodies.
pub use mimebody::*;

mod attachment;
mod body;
#[cfg(feature = "dkim")]
// pub: users opt into direct DKIM signing helpers with the dkim feature.
pub mod dkim;
// pub: users set typed and raw RFC 5322/MIME headers.
pub mod header;
mod mailbox;
mod mimebody;

use crate::{
    Error as EmailError,
    address::Envelope,
    message::header::{ContentTransferEncoding, Header, HeaderValue, Headers, MailboxesHeader},
};

/// Something that can be formatted as an email message
trait EmailFormat {
    // Use a writer?
    fn format(&self, out: &mut Vec<u8>);
}

const RESENT_BCC: &str = "Resent-Bcc";

/// A builder for messages
#[derive(Debug, Clone)]
// pub: users build validated messages through this builder.
pub struct MessageBuilder {
    headers: Headers,
    envelope: Option<Envelope>,
    drop_bcc: bool,
    generate_message_id: bool,
    message_id_domain: Option<String>,
    /// The first header that could not be encoded. Setters keep chaining;
    /// the build step reports it before doing anything else, and it never
    /// reaches a `Message`.
    invalid: Option<String>,
}

impl MessageBuilder {
    /// Creates a new default message builder
    pub fn new() -> Self {
        Self {
            headers: Headers::new(),
            envelope: None,
            drop_bcc: true,
            generate_message_id: false,
            message_id_domain: None,
            invalid: None,
        }
    }

    fn latch(mut self, result: Result<(), EmailError>) -> Self {
        if let Err(error) = result
            && self.invalid.is_none()
        {
            self.invalid = Some(error.to_string());
        }
        self
    }

    /// Set or add mailbox to `From` header
    ///
    /// Defined in [RFC5322](https://tools.ietf.org/html/rfc5322#section-3.6.2).
    ///
    /// Shortcut for `self.mailbox(header::From(mbox))`.
    pub fn from(self, mbox: Mailbox) -> Self {
        self.mailbox(header::From::from(Mailboxes::from(mbox)))
    }

    /// Set `Sender` header. Should be used when providing several `From` mailboxes.
    ///
    /// Defined in [RFC5322](https://tools.ietf.org/html/rfc5322#section-3.6.2).
    ///
    /// Shortcut for `self.header(header::Sender(mbox))`.
    pub fn sender(self, mbox: Mailbox) -> Self {
        self.header(header::Sender::from(mbox))
    }

    /// Add `Date` header to message
    ///
    /// Shortcut for `self.header(header::Date::new(st))`. A time outside the
    /// RFC 5322 year range is reported by the build step.
    pub fn date(self, st: SystemTime) -> Self {
        match header::Date::new(st) {
            Ok(date) => self.header(date),
            Err(error) => self.latch(Err(error)),
        }
    }

    /// Set `Date` header using current date/time
    ///
    /// Shortcut for `self.date(SystemTime::now())`, it is automatically inserted
    /// if no date has been provided.
    pub fn date_now(self) -> Self {
        self.date(crate::time::now())
    }

    /// Set or add mailbox to `ReplyTo` header
    ///
    /// Defined in [RFC5322](https://tools.ietf.org/html/rfc5322#section-3.6.2).
    ///
    /// Shortcut for `self.mailbox(header::ReplyTo(mbox))`.
    pub fn reply_to(self, mbox: Mailbox) -> Self {
        self.mailbox(header::ReplyTo(mbox.into()))
    }

    /// Set or add mailboxes to `ReplyTo` header
    ///
    /// Defined in [RFC5322](https://tools.ietf.org/html/rfc5322#section-3.6.2).
    ///
    /// Shortcut for `self.mailbox(header::ReplyTo(mailboxes))`.
    pub fn reply_to_many<M: Into<Mailboxes>>(self, mailboxes: M) -> Self {
        self.mailbox(header::ReplyTo(mailboxes.into()))
    }

    /// Set or add mailbox to `To` header
    ///
    /// Shortcut for `self.mailbox(header::To(mbox))`.
    pub fn to(self, mbox: Mailbox) -> Self {
        self.mailbox(header::To(mbox.into()))
    }

    /// Set or add mailbox to `Cc` header
    ///
    /// Shortcut for `self.mailbox(header::Cc(mbox))`.
    pub fn cc(self, mbox: Mailbox) -> Self {
        self.mailbox(header::Cc(mbox.into()))
    }

    /// Set or add mailbox to `Bcc` header
    ///
    /// Shortcut for `self.mailbox(header::Bcc(mbox))`.
    pub fn bcc(self, mbox: Mailbox) -> Self {
        self.mailbox(header::Bcc(mbox.into()))
    }

    /// Set or add message id to [`In-Reply-To`
    /// header](https://tools.ietf.org/html/rfc5322#section-3.6.4)
    pub fn in_reply_to(self, id: String) -> Self {
        self.header(header::InReplyTo::from(id))
    }

    /// Set or add message id to [`References`
    /// header](https://tools.ietf.org/html/rfc5322#section-3.6.4)
    pub fn references(self, id: String) -> Self {
        self.header(header::References::from(id))
    }

    /// Set `Subject` header to message
    ///
    /// Shortcut for `self.header(header::Subject(subject.into()))`.
    pub fn subject<S: Into<String>>(self, subject: S) -> Self {
        let s: String = subject.into();
        self.header(header::Subject::from(s))
    }

    /// Set [Message-ID
    /// header](https://tools.ietf.org/html/rfc5322#section-3.6.4)
    ///
    /// With `None`, request a fresh id at build time using the single From
    /// author's domain, or Sender's domain when there are multiple authors.
    /// An explicit envelope never chooses the author identity.
    pub fn message_id(mut self, id: Option<String>) -> Self {
        self.generate_message_id = id.is_none();
        match id {
            Some(id) => self.header(header::MessageId::from(id)),
            None => {
                self.headers.remove::<header::MessageId>();
                self
            }
        }
    }

    /// Override the domain used by a requested generated Message-ID.
    ///
    /// Call `message_id(None)` to request generation. The override must be
    /// usable under [`bifrost_mime::message_id_domain`].
    pub fn message_id_domain(mut self, domain: String) -> Self {
        self.message_id_domain = Some(domain);
        self
    }

    /// Set [User-Agent
    /// header](https://tools.ietf.org/html/draft-melnikov-email-user-agent-00)
    pub fn user_agent(self, id: String) -> Self {
        self.header(header::UserAgent::from(id))
    }

    /// Set custom header to message
    ///
    /// A header that cannot be encoded is reported by the build step.
    pub fn header<H: Header>(mut self, header: H) -> Self {
        let result = self.headers.set(header);
        self.latch(result)
    }

    /// Set raw custom header to message
    ///
    /// A header that cannot be encoded is reported by the build step.
    pub fn raw_header(mut self, raw_header: HeaderValue) -> Self {
        let result = self.headers.insert_raw(raw_header);
        self.latch(result)
    }

    /// Add mailbox to header
    ///
    /// Existing groups and comments stay in the field. An unreadable field
    /// fails the build so that adding an address cannot drop recipients.
    pub fn mailbox<H: Header + MailboxesHeader>(self, header: H) -> Self {
        match self.headers.get::<H>() {
            Some(mut header_) => {
                header_.join_mailboxes(header);
                self.header(header_)
            }
            None if self.headers.get_raw(&H::name()).is_some() => {
                let error = EmailError::InvalidInput(format!(
                    "the {} header cannot take another address: its value does not parse as a mailbox list",
                    &*H::name()
                ));
                self.latch(Err(error))
            }
            None => self.header(header),
        }
    }

    /// Force specific envelope (by default it is derived from headers)
    pub fn envelope(mut self, envelope: Envelope) -> Self {
        self.envelope = Some(envelope);
        self
    }

    /// Keep the `Bcc` header
    ///
    /// By default, the `Bcc` header is removed from the email after
    /// using it to generate the message envelope. In some cases though,
    /// like when saving the email as an `.eml`, or sending through
    /// some transports (like the Gmail API) that don't take a separate
    /// envelope value, it becomes necessary to keep the `Bcc` header.
    ///
    /// Calling this method overrides the default behavior.
    /// Resent-Bcc is always removed from built messages.
    pub fn keep_bcc(mut self) -> Self {
        self.drop_bcc = false;
        self
    }

    /// Create message from body
    fn build(mut self, mut body: MessageBody) -> Result<Message, EmailError> {
        if let Some(invalid) = self.invalid.take() {
            return Err(EmailError::InvalidInput(invalid));
        }
        check_root_entity_owner(&self.headers, &body)?;
        // A sender expects resent blind recipients to stay private too.
        // keep_bcc opts in to keeping the ordinary Bcc field only.
        self.headers.remove_raw(RESENT_BCC);
        match &mut body {
            MessageBody::Mime(part) => {
                part.root_headers_mut().remove_raw(RESENT_BCC);
                // The root part's fields share the message header block, so
                // a MIME-Version there would be a second declaration; the
                // message owns it.
                if part
                    .root_headers_mut()
                    .get_raw(&header::MimeVersion::name())
                    .is_some()
                {
                    return Err(EmailError::InvalidInput(
                        "MIME-Version belongs to the message, not its root MIME part".into(),
                    ));
                }
                self.headers.take_root_addresses(part.root_headers_mut())?;
                mimebody::validate_for_message(part)?;
                mimebody::settle_transfer_domains(part)?;
                check_mime_version(&mut self.headers, true, true)?;
            }
            MessageBody::Raw { encoding, .. } => {
                check_raw_metadata(None, &mut self.headers, *encoding, true)?;
            }
        }
        // Check for missing required headers
        // https://tools.ietf.org/html/rfc5322#section-3.6

        // Any caller-supplied Date header wins, even if this crate cannot parse
        // it. Otherwise valid non-UTC dates would be replaced with "now".
        if self.headers.get_raw(&header::Date::name()).is_none() {
            self.headers.set(header::Date::now()?)?;
        }
        let mut res = self;

        validate_originators(&res.headers)?;

        if res.generate_message_id && res.headers.get_raw(&header::MessageId::name()).is_none() {
            let from = res
                .headers
                .get::<header::From>()
                .ok_or(EmailError::MissingFrom)?;
            let authors: Vec<Mailbox> = from.0.into();
            let author = if authors.len() == 1 {
                &authors[0]
            } else {
                &Mailbox::from(
                    res.headers
                        .get::<header::Sender>()
                        .ok_or(EmailError::TooManyFrom)?,
                )
            };
            // A shared mailbox owns its identity even with a delegate Sender.
            // Multiple authors instead need Sender to select one domain. Never
            // substitute an envelope override or a machine hostname.
            // Use the same lossless A-label conversion as the MIME renderer
            // to keep that identity in an ASCII Message-ID for every relay.
            let domain = match res.message_id_domain.as_deref() {
                // An explicit override is a caller instruction: an unusable
                // one is the caller's error, not something to paper over.
                Some(domain) => bifrost_mime::message_id_domain(domain).ok_or_else(|| {
                    EmailError::InvalidInput(
                        "the Message-ID domain override is not a usable dot-atom domain".into(),
                    )
                })?,
                // An inferred author domain the id cannot carry as written
                // (an address literal) falls back to `localhost`, as the
                // shared generator does once its candidates run out: the
                // builder has no account default, and a send should not
                // fail over a correlation header.
                None => bifrost_mime::message_id_domain(author.email.domain())
                    .unwrap_or(Cow::Borrowed("localhost")),
            };
            // The shared writer refuses an id too long for one line.
            res.headers.set(header::MessageId::from(format!(
                "<{}@{domain}>",
                make_message_id()
            )))?;
        }

        let envelope_derived = res.envelope.is_none();
        let envelope = match res.envelope {
            Some(e) => e,
            None => Envelope::try_from(&res.headers)?,
        };

        if res.drop_bcc {
            // Remove `Bcc` headers now the envelope is set
            res.headers.remove::<header::Bcc>();
        }

        Ok(Message {
            headers: res.headers,
            body,
            envelope,
            envelope_derived,
            drop_bcc: res.drop_bcc,
        })
    }

    /// Create [`Message`] using a [`Vec<u8>`], [`String`], or [`Body`] body.
    ///
    /// `String` input normalizes bare LF line endings to CRLF before
    /// encoding. `Vec<u8>` input does so under a requested `7bit` / `8bit`
    /// encoding and when the chooser picks `quoted-printable`; under `base64`
    /// and `binary` its bytes are preserved. A pre-encoded [`Body`] remains
    /// unchanged.
    ///
    /// Chooses an encoding allowed by the Content-Type when none is requested.
    /// A literal request that cannot carry the body is re-encoded where the
    /// media type permits it. The body is published with a
    /// Content-Transfer-Encoding, so `MIME-Version: 1.0` is added.
    ///
    /// # Errors
    ///
    /// `InvalidInput` when the Content-Type disallows the encoding or the
    /// body cannot fit a permitted encoding, when a Content-Type or
    /// Content-Transfer-Encoding is present but does not parse, when a
    /// `multipart/*` Content-Type lacks exactly one valid boundary, or when
    /// an explicit MIME-Version other than 1.0 is set.
    pub fn body<T: IntoBody>(mut self, body: T) -> Result<Message, EmailError> {
        let body = body::build_body(&mut self.headers, body)?;
        let encoding = body.encoding();
        self.build(MessageBody::Raw {
            bytes: body.into_vec(),
            encoding,
        })
    }

    /// Create message using mime body ([`MultiPart`])
    pub fn multipart(self, part: MultiPart) -> Result<Message, EmailError> {
        self.build(MessageBody::Mime(Part::Multi(part)))
    }

    /// Create message using mime body ([`SinglePart`])
    pub fn singlepart(self, part: SinglePart) -> Result<Message, EmailError> {
        self.build(MessageBody::Mime(Part::Single(part)))
    }
}

/// Email message which can be formatted
#[derive(Clone, Debug)]
// pub: users pass built messages to transports or inspect formatted output.
pub struct Message {
    headers: Headers,
    body: MessageBody,
    envelope: Envelope,
    /// The envelope came from the headers at build time rather than from
    /// `MessageBuilder::envelope`. Recorded, not inferred: a stripped Bcc
    /// makes comparing the envelope with the headers unreliable.
    envelope_derived: bool,
    drop_bcc: bool,
}

#[derive(Clone, Debug)]
enum MessageBody {
    Mime(Part),
    /// Opaque bytes and the transfer encoding they were published under.
    /// The encoding is recorded because the bytes cannot be re-read: a
    /// header edit is checked against it, not against the headers it edits.
    Raw {
        bytes: Vec<u8>,
        encoding: ContentTransferEncoding,
    },
}

impl Message {
    /// Create a new message builder without headers
    pub fn builder() -> MessageBuilder {
        MessageBuilder::new()
    }

    /// Get the headers from the Message
    pub fn headers(&self) -> &Headers {
        &self.headers
    }

    /// Edit the headers as one transaction.
    ///
    /// `edit` runs on a copy, which replaces the headers only if it succeeds
    /// and, for a MIME body, adds no message-level Content-Type or
    /// Content-Transfer-Encoding (the body part writes those itself, so a
    /// second one would give the root entity two conflicting declarations).
    ///
    /// The originator rule the build step enforces still holds afterwards
    /// (a parseable From; a Sender, if present, is one mailbox; several From
    /// mailboxes need a Sender). The envelope is never re-derived: the Bcc
    /// header is usually gone by now, so re-deriving would silently drop
    /// blind recipients. Instead, when the envelope was derived from the
    /// headers, the address identities in From, Sender, To, Cc and Bcc are
    /// frozen per header: display names, folding and order may change, but
    /// an edit that adds, removes or moves an address is refused. A user
    /// expects mail to reach exactly the people the message shows, so a
    /// header that silently disagrees with delivery is not allowed to
    /// arise; readdressing means rebuilding. With an explicit envelope the
    /// caller has already separated routing from headers, and address edits
    /// are allowed, subject to the builder's Bcc policy. Adding a Bcc
    /// field requires opting in with [`MessageBuilder::keep_bcc`].
    /// Adding a Resent-Bcc field is always refused.
    ///
    /// The MIME metadata must keep describing the body: for a raw body the
    /// Content-Transfer-Encoding keeps meaning the encoding the bytes were
    /// published under, the Content-Type is frozen (respelling aside), and
    /// `MIME-Version: 1.0` stays wherever the message relies on MIME.
    ///
    /// # Errors
    ///
    /// The error `edit` returned, or `InvalidInput` for a refused edit; the
    /// headers are then unchanged.
    pub fn edit_headers<F>(&mut self, edit: F) -> Result<(), EmailError>
    where
        F: FnOnce(&mut Headers) -> Result<(), EmailError>,
    {
        let mut candidate = self.headers.clone();
        edit(&mut candidate)?;
        check_root_entity_owner(&candidate, &self.body)?;
        match &self.body {
            MessageBody::Mime(_) => check_mime_version(&mut candidate, true, false)?,
            MessageBody::Raw { encoding, .. } => {
                check_raw_metadata(Some(&self.headers), &mut candidate, *encoding, false)?;
            }
        }
        validate_originators(&candidate)?;
        // A sender expects blind recipients to stay private when editing
        // headers, including when routing was supplied separately.
        if candidate.get_raw(RESENT_BCC).is_some() {
            return Err(EmailError::InvalidInput(
                "adding a Resent-Bcc header after build would expose blind recipients".into(),
            ));
        }
        if self.drop_bcc && candidate.get_raw(&header::Bcc::name()).is_some() {
            return Err(EmailError::InvalidInput(
                "adding a Bcc header after build requires MessageBuilder::keep_bcc".into(),
            ));
        }
        if self.envelope_derived {
            for name in [
                header::From::name(),
                header::Sender::name(),
                header::To::name(),
                header::Cc::name(),
                header::Bcc::name(),
            ] {
                if address_identities(&self.headers, &name)?
                    != address_identities(&candidate, &name)?
                {
                    return Err(EmailError::InvalidInput(format!(
                        "the envelope was derived from the headers, so the {name} addresses cannot change after build; rebuild the message to readdress it"
                    )));
                }
            }
        }
        self.headers = candidate;
        Ok(())
    }

    /// Get `Message` envelope
    pub fn envelope(&self) -> &Envelope {
        &self.envelope
    }

    /// Get message content formatted for SMTP
    pub fn formatted(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.format(&mut out);
        out
    }

    /// Sign the message using Dkim
    ///
    /// Example:
    /// ```rust
    /// use bifrost_smtp::{
    ///     Message,
    ///     message::{
    ///         dkim::{DkimConfig, DkimSigningAlgorithm, DkimSigningKey},
    ///         header::ContentType,
    ///     },
    /// };
    ///
    /// let mut message = Message::builder()
    ///     .from("Alice <alice@example.org>".parse().unwrap())
    ///     .reply_to("Bob <bob@example.org>".parse().unwrap())
    ///     .to("Carla <carla@example.net>".parse().unwrap())
    ///     .subject("Hello")
    ///     .header(ContentType::TEXT_PLAIN)
    ///     .body("Hi there, it's a test email, with utf-8 chars ë!\n\n\n".to_owned())
    ///     .unwrap();
    /// let key = "-----BEGIN RSA PRIVATE KEY-----
    /// MIIEowIBAAKCAQEAt2gawjoybf0mAz0mSX0cq1ah5F9cPazZdCwLnFBhRufxaZB8
    /// NLTdc9xfPIOK8l/xGrN7Nd63J4cTATqZukumczkA46O8YKHwa53pNT6NYwCNtDUL
    /// eBu+7xUW18GmDzkIFkxGO2R5kkTeWPlKvKpEiicIMfl0OmyW/fI3AbtM7e/gmqQ4
    /// kEYIO0mTjPT+jTgWE4JIi5KUTHudUBtfMKcSFyM2HkUOExl1c9+A4epjRFQwEXMA
    /// hM5GrqZoOdUm4fIpvGpLIGIxFgHPpZYbyq6yJZzH3+5aKyCHrsHawPuPiCD45zsU
    /// re31zCE6b6k1sDiiBR4CaRHnbL7hxFp0aNLOVQIDAQABAoIBAGMK3gBrKxaIcUGo
    /// gQeIf7XrJ6vK72YC9L8uleqI4a9Hy++E7f4MedZ6eBeWta8jrnEL4Yp6xg+beuDc
    /// A24+Mhng+6Dyp+TLLqj+8pQlPnbrMprRVms7GIXFrrs+wO1RkBNyhy7FmH0roaMM
    /// pJZzoGW2pE9QdbqjL3rdlWTi/60xRX9eZ42nNxYnbc+RK03SBd46c3UBha6Y9iQX
    /// 562yWilDnB5WCX2tBoSN39bEhJvuZDzMwOuGw68Q96Hdz82Iz1xVBnRhH+uNStjR
    /// VnAssSHVxPSpwWrm3sHlhjBHWPnNIaOKIKl1lbL+qWfVQCj/6a5DquC+vYAeYR6L
    /// 3mA0z0ECgYEA5YkNYcILSXyE0hZ8eA/t58h8eWvYI5iqt3nT4fznCoYJJ74Vukeg
    /// 6BTlq/CsanwT1lDtvDKrOaJbA7DPTES/bqT0HoeIdOvAw9w/AZI5DAqYp61i6RMK
    /// xfAQL/Ik5MDFN8gEMLLXRVMe/aR27f6JFZpShJOK/KCzHqikKfYVJ+UCgYEAzI2F
    /// ZlTyittWSyUSl5UKyfSnFOx2+6vNy+lu5DeMJu8Wh9rqBk388Bxq98CfkCseWESN
    /// pTCGdYltz9DvVNBdBLwSMdLuYJAI6U+Zd70MWyuNdHFPyWVHUNqMUBvbUtj2w74q
    /// Hzu0GI0OrRjdX6C63S17PggmT/N2R9X7P4STxbECgYA+AZAD4I98Ao8+0aQ+Ks9x
    /// 1c8KXf+9XfiAKAD9A3zGcv72JXtpHwBwsXR5xkJNYcdaFfKi7G0k3J8JmDHnwIqW
    /// MSlhNeu+6hDg2BaNLhsLDbG/Wi9mFybJ4df9m8Qrp4efUgEPxsAwkgvFKTCXijMu
    /// CspP1iutoxvAJH50d22voQKBgDIsSFtIXNGYaTs3Va8enK3at5zXP3wNsQXiNRP/
    /// V/44yNL77EktmewfXFF2yuym1uOZtRCerWxpEClYO0wXa6l8pA3aiiPfUIBByQfo
    /// s/4s2Z6FKKfikrKPWLlRi+NvWl+65kQQ9eTLvJzSq4IIP61+uWsGvrb/pbSLFPyI
    /// fWKRAoGBALFCStBXvdMptjq4APUzAdJ0vytZzXkOZHxgmc+R0fQn22OiW0huW6iX
    /// JcaBbL6ZSBIMA3AdaIjtvNRiomueHqh0GspTgOeCE2585TSFnw6vEOJ8RlR4A0Mw
    /// I45fbR4l+3D/30WMfZlM6bzZbwPXEnr2s1mirmuQpjumY9wLhK25
    /// -----END RSA PRIVATE KEY-----";
    /// let signing_key = DkimSigningKey::new(key, DkimSigningAlgorithm::Rsa).unwrap();
    /// message
    ///     .sign(&DkimConfig::default_config(
    ///         "dkimtest".to_owned(),
    ///         "example.org".to_owned(),
    ///         signing_key,
    ///     ))
    ///     .unwrap();
    /// println!(
    ///     "message: {}",
    ///     std::str::from_utf8(&message.formatted()).unwrap()
    /// );
    /// ```
    ///
    /// # Errors
    ///
    /// `InvalidInput` for a configuration no verifier could accept (see
    /// [`dkim_sign`]); the message is left unchanged.
    #[cfg(feature = "dkim")]
    pub fn sign(&mut self, dkim_config: &DkimConfig) -> Result<(), EmailError> {
        dkim_sign(self, dkim_config)
    }
}

impl EmailFormat for Message {
    fn format(&self, out: &mut Vec<u8>) {
        write!(out, "{}", self.headers)
            .expect("A Write implementation panicked while formatting headers");

        match &self.body {
            MessageBody::Mime(p) => p.format(out),
            MessageBody::Raw { bytes: r, .. } => {
                out.extend_from_slice(b"\r\n");
                out.extend_from_slice(r);
            }
        }
    }
}

impl Default for MessageBuilder {
    fn default() -> Self {
        MessageBuilder::new()
    }
}

/// A MIME body part writes the root entity's Content-Type and
/// Content-Transfer-Encoding right after the message headers, in the same
/// header block, so the part owns them; a message-level copy would be a
/// second, conflicting declaration. A raw body has no part, so the message
/// headers own them there.
fn check_root_entity_owner(headers: &Headers, body: &MessageBody) -> Result<(), EmailError> {
    if matches!(body, MessageBody::Mime(_))
        && (headers.get_raw(&header::ContentType::name()).is_some()
            || headers
                .get_raw(&header::ContentTransferEncoding::name())
                .is_some())
    {
        return Err(EmailError::InvalidInput(
            "a MIME body declares its own Content-Type and Content-Transfer-Encoding; set them on the part, not the message"
                .into(),
        ));
    }
    Ok(())
}

/// The MIME-Version rule, shared by the build step and
/// `Message::edit_headers`. A message that relies on MIME (a MIME body, or
/// a raw body with a Content-Type or Content-Transfer-Encoding) carries
/// `MIME-Version: 1.0`: `add_missing` supplies it at build, while an edit
/// that removes it is refused. An explicit version other than 1.0 is refused
/// rather than overwritten, and a present one is re-set from its parsed
/// value so the wire carries what was checked.
fn check_mime_version(
    headers: &mut Headers,
    required: bool,
    add_missing: bool,
) -> Result<(), EmailError> {
    match headers.get_present::<header::MimeVersion>()? {
        Some(version) if version != header::MIME_VERSION_1_0 => {
            Err(EmailError::InvalidInput(format!(
                "MIME-Version {}.{} is not 1.0, the only version a recipient can read",
                version.major(),
                version.minor()
            )))
        }
        None if required && !add_missing => Err(EmailError::InvalidInput(
            "this message relies on MIME, so MIME-Version: 1.0 cannot be removed".into(),
        )),
        None if !required => Ok(()),
        _ => {
            headers.set_known(header::MIME_VERSION_1_0);
            Ok(())
        }
    }
}

/// The MIME metadata rule for a raw body, shared by the build step and
/// `Message::edit_headers`. The bytes are opaque and already encoded under
/// `encoding`, so the headers must keep describing them: the
/// Content-Transfer-Encoding must still mean `encoding` (absence means 7bit),
/// the Content-Type must parse and permit it, and a multipart Content-Type
/// needs exactly one valid boundary. On an edit (`previous` set), the
/// Content-Type is frozen whole: media type and every parameter (see
/// `parameters`), respelling aside. Every part of it says how the bytes are
/// read (framing, charset, flowed text, markup versus literal text, an
/// implicit US-ASCII charset for `text/*`), the edit cannot see the bytes,
/// and freezing parts one at a time kept leaving the next one open. A
/// sender who wants the body read differently rebuilds the message; the
/// recipient never gets bytes labeled as something they are not. Each checked field is re-set from its parsed value.
fn check_raw_metadata(
    previous: Option<&Headers>,
    headers: &mut Headers,
    encoding: ContentTransferEncoding,
    add_missing_version: bool,
) -> Result<(), EmailError> {
    let declared = headers.get_present::<ContentTransferEncoding>()?;
    if declared.unwrap_or(ContentTransferEncoding::SevenBit) != encoding {
        return Err(EmailError::InvalidInput(format!(
            "the body is encoded as {encoding}, so its Content-Transfer-Encoding cannot change; rebuild the message to re-encode it"
        )));
    }
    if declared.is_some() {
        headers.set_known(encoding);
    }

    let content_type = headers.get_present::<header::ContentType>()?;
    if let Some(content_type) = &content_type {
        headers.set(content_type.clone())?;
    }
    let type_name = content_type.as_ref().map_or_else(
        || "the default media type".to_owned(),
        |ct| ct.media_type().essence(),
    );
    if !body::LiteralFallback::for_content_type(content_type.as_ref()).allows(encoding) {
        return Err(EmailError::InvalidInput(format!(
            "Content-Transfer-Encoding {encoding} is invalid for {type_name}"
        )));
    }
    let multipart = content_type
        .as_ref()
        .is_some_and(|ct| ct.media_type().type_() == "multipart");
    if let Some(content_type) = content_type.as_ref().filter(|_| multipart) {
        content_type
            .media_type()
            .multipart_boundary()
            .map_err(|error| EmailError::InvalidInput(error.to_string()))?;
    }
    if let Some(previous) = previous {
        let before = previous.get::<header::ContentType>();
        let essence = |ct: Option<&header::ContentType>| ct.map(|ct| ct.media_type().essence());
        if essence(before.as_ref()) != essence(content_type.as_ref())
            || parameters(before.as_ref()) != parameters(content_type.as_ref())
        {
            return Err(EmailError::InvalidInput(
                "the Content-Type of a raw body describes its bytes and cannot change after build; rebuild the message".into(),
            ));
        }
    }

    // Any MIME field in the resulting headers means the message relies on
    // MIME: a reader without MIME-Version may ignore a Content-Type, and a
    // user who sent HTML expects it rendered as HTML, not shown as markup.
    // Only a type-less 7bit body whose edit removed both fields is plain
    // RFC 5322 again and may drop it.
    let relies_on_mime = encoding != ContentTransferEncoding::SevenBit
        || multipart
        || content_type.is_some()
        || declared.is_some();
    check_mime_version(headers, relies_on_mime, add_missing_version)
}

/// Every parameter of a raw body's Content-Type, in order: names
/// lowercased, values as written except `charset`, whose values are
/// case-insensitive. The grammar already refuses duplicates and ambiguous
/// RFC 2231 families, so order carries no meaning a reader decodes; a pure
/// reorder is still refused, which costs a rebuild and nothing else, and
/// keeps the comparison a plain equality. Parameters are what tell a reader how the opaque
/// bytes become content (`boundary`, `charset`, `format`/`delsp`,
/// `protocol`, and their RFC 2231 `name*` forms that override the plain
/// ones), and no single list of them is complete, so all are frozen
/// rather than chased one at a time.
fn parameters(content_type: Option<&header::ContentType>) -> Vec<(String, String)> {
    content_type
        .into_iter()
        .flat_map(|ct| ct.media_type().params())
        .map(|param| {
            // Names are already lowercased by the grammar.
            let name = param.name().to_owned();
            let value = if name == "charset" {
                param.value().to_ascii_lowercase()
            } else {
                param.value().to_owned()
            };
            (name, value)
        })
        .collect()
}

/// The RFC 5322 originator rule, shared by the build step and
/// `Message::edit_headers`: a present, parseable From with at least one
/// mailbox; a Sender, when present, parses as exactly one mailbox (an
/// unparseable one is an error, never treated as absent); several From
/// mailboxes need a Sender. Applies with an explicit envelope too: an
/// envelope override changes routing, it does not license malformed
/// originator headers. Recipient headers are not checked here, so an
/// explicit-envelope message may keep empty destination headers.
fn validate_originators(headers: &Headers) -> Result<(), EmailError> {
    let Some(from) = address_identities(headers, &header::From::name())? else {
        return Err(EmailError::MissingFrom);
    };
    if from.is_empty() {
        return Err(EmailError::MissingFrom);
    }
    let sender = address_identities(headers, &header::Sender::name())?;
    if sender.as_ref().is_some_and(|sender| sender.len() != 1) {
        return Err(EmailError::InvalidInput(
            "Sender must be exactly one mailbox".into(),
        ));
    }
    if from.len() > 1 && sender.is_none() {
        return Err(EmailError::TooManyFrom);
    }
    Ok(())
}

/// The addr-specs in one address header, sorted, with display names ignored
/// and duplicates kept (so `From: a, a` still counts two authors). Read
/// through the checked grammar used for typed address fields. Identity is
/// the addr-spec exactly as written: no
/// case folding or alias equivalence is inferred. `None` when the header is
/// absent; a header that does not parse is an error, never "absent".
fn address_identities(headers: &Headers, name: &str) -> Result<Option<Vec<String>>, EmailError> {
    let Some(raw) = headers.get_raw(name) else {
        return Ok(None);
    };
    let mailboxes = Mailboxes::parse_header(raw)
        .map_err(|_| EmailError::InvalidInput(format!("the {name} header does not parse")))?;
    let mut identities: Vec<String> = mailboxes
        .iter()
        .map(|mailbox| mailbox.email.to_string())
        .collect();
    identities.sort();
    Ok(Some(identities))
}

/// Create a random message id.
/// (Not cryptographically random)
fn make_message_id() -> String {
    iter::repeat_with(fastrand::alphanumeric).take(36).collect()
}

#[cfg(test)]
mod test {
    use std::time::{Duration, SystemTime};

    use super::{
        EmailError, Message, MessageBuilder, MultiPart, SinglePart, header,
        header::{ContentTransferEncoding, Header, HeaderValue, Headers},
        mailbox::{Mailbox, Mailboxes},
        make_message_id,
        mimebody::{BodyOk, ChainOk},
    };

    #[test]
    fn email_missing_originator() {
        assert!(
            Message::builder()
                .body(String::from("Happy new year!"))
                .is_err()
        );
    }

    #[test]
    fn email_minimal_message() {
        assert!(
            Message::builder()
                .from("NoBody <nobody@domain.tld>".parse().unwrap())
                .to("NoBody <nobody@domain.tld>".parse().unwrap())
                .body(String::from("Happy new year!"))
                .is_ok()
        );
    }

    /// A derived envelope freezes address identities per header after
    /// build; presentation edits pass, originator rules still hold, and an
    /// explicit envelope allows readdressing.
    #[test]
    fn adding_a_mailbox_to_an_unreadable_field_fails_instead_of_dropping_it() {
        let result = Message::builder()
            .from("Me <me@example.org>".parse().unwrap())
            .raw_header(header::HeaderValue::new(
                header::HeaderName::new_from_ascii_str("To"),
                String::from("alice@example.org, broken"),
            ))
            .to("bob@example.org".parse().unwrap())
            .body(String::from("hi"));
        assert!(result.is_err());
    }

    #[test]
    fn resent_bcc_stays_private_in_built_messages() {
        fn resent_bcc() -> header::HeaderValue {
            header::HeaderValue::new(
                header::HeaderName::new_from_ascii_str("rEsEnT-bCc"),
                String::from("hidden@example.org"),
            )
        }

        let builder = Message::builder()
            .from("me@example.org".parse().unwrap())
            .to("bob@example.org".parse().unwrap());
        let mut message = builder
            .keep_bcc()
            .raw_header(resent_bcc())
            .body(String::from("hi"))
            .unwrap();
        assert_eq!(message.envelope().to().len(), 1);
        assert!(
            !String::from_utf8(message.formatted())
                .unwrap()
                .contains("hidden@example.org")
        );
        assert!(
            message
                .edit_headers(|h| h.insert_raw(resent_bcc()))
                .is_err()
        );

        let mut part = MultiPart::mixed().singlepart(SinglePart::plain(String::from("hi")));
        part.edit_headers(|h| h.insert_raw(resent_bcc())).unwrap();
        let message = Message::builder()
            .from("me@example.org".parse().unwrap())
            .to("bob@example.org".parse().unwrap())
            .multipart(part)
            .unwrap();
        assert!(
            !String::from_utf8(message.formatted())
                .unwrap()
                .contains("hidden@example.org")
        );
    }

    #[test]
    fn root_address_headers_follow_message_routing_and_bcc_policy() {
        let part = SinglePart::builder()
            .header(header::To::from(Mailboxes::from(
                "alice@example.org".parse::<Mailbox>().unwrap(),
            )))
            .unwrap()
            .body(String::from("hi"))
            .unwrap();
        let part = MultiPart::mixed()
            .header(header::Bcc::from(Mailboxes::from(
                "hidden@example.org".parse::<Mailbox>().unwrap(),
            )))
            .unwrap()
            .singlepart(part);
        let message = Message::builder()
            .from("me@example.org".parse().unwrap())
            .to("bob@example.org".parse().unwrap())
            .multipart(part)
            .unwrap();
        let recipients: Vec<_> = message
            .envelope()
            .to()
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(recipients, ["bob@example.org", "hidden@example.org"]);
        let wire = String::from_utf8(message.formatted()).unwrap();
        assert!(!wire.contains("Bcc:"));
        assert!(wire.contains("To: alice@example.org"));

        let part = SinglePart::builder()
            .header(header::To::from(Mailboxes::from(
                "alice@example.org".parse::<Mailbox>().unwrap(),
            )))
            .unwrap()
            .body(String::from("hi"))
            .unwrap();
        let message = Message::builder()
            .from("me@example.org".parse().unwrap())
            .singlepart(part)
            .unwrap();
        assert_eq!(message.envelope().to()[0].to_string(), "alice@example.org");
    }

    #[test]
    fn checked_group_is_readable_editable_and_appendable() {
        let mut message = Message::builder()
            .from("me@example.org".parse().unwrap())
            .raw_header(header::HeaderValue::new(
                header::HeaderName::new_from_ascii_str("To"),
                String::from("Team: alice@example.org;"),
            ))
            .body(String::from("hi"))
            .unwrap();
        let to = Mailboxes::from(message.headers().get::<header::To>().unwrap());
        assert_eq!(
            to.iter().next().unwrap().email.to_string(),
            "alice@example.org"
        );
        message
            .edit_headers(|h| h.set(header::Subject::from(String::from("s"))))
            .unwrap();

        let message = Message::builder()
            .from("me@example.org".parse().unwrap())
            .raw_header(header::HeaderValue::new(
                header::HeaderName::new_from_ascii_str("To"),
                String::from("Team: alice@example.org;"),
            ))
            .to("bob@example.org".parse().unwrap())
            .body(String::from("hi"))
            .unwrap();
        assert_eq!(message.envelope().to().len(), 2);
        assert_eq!(
            message.headers().get_raw("To"),
            Some("Team: alice@example.org;, bob@example.org")
        );
    }

    #[test]
    fn post_build_edits_keep_addresses_and_originators_consistent() {
        let built = || {
            Message::builder()
                .from("Me <me@example.org>".parse().unwrap())
                .to("A <a@example.org>".parse().unwrap())
                .bcc("hidden@example.org".parse().unwrap())
                .body(String::from("hi"))
                .unwrap()
        };
        let mut message = built();
        let before = message.headers().to_string();

        message
            .edit_headers(|h| h.set(header::To("Renamed <a@example.org>".parse().unwrap())))
            .unwrap();
        message
            .edit_headers(|h| h.set(header::Subject::from(String::from("s"))))
            .unwrap();

        let mut message = built();
        type Edit = fn(&mut Headers) -> Result<(), EmailError>;
        let refused: [Edit; 5] = [
            |h| h.set(header::To("b@example.org".parse().unwrap())),
            |h| h.set(header::Cc("hidden@example.org".parse().unwrap())),
            |h| h.set(header::Bcc("a@example.org".parse().unwrap())),
            |h| {
                h.remove::<header::From>();
                Ok(())
            },
            |h| {
                h.set(header::From(
                    "me@example.org, other@example.org".parse().unwrap(),
                ))
            },
        ];
        for edit in refused {
            assert!(message.edit_headers(edit).is_err());
            assert_eq!(message.headers().to_string(), before);
        }

        let mut explicit = Message::builder()
            .from("me@example.org".parse().unwrap())
            .to("a@example.org".parse().unwrap())
            .envelope(message.envelope().clone())
            .body(String::from("hi"))
            .unwrap();
        explicit
            .edit_headers(|h| h.set(header::To("b@example.org".parse().unwrap())))
            .unwrap();
        assert!(
            explicit
                .edit_headers(|h| {
                    h.remove::<header::From>();
                    Ok(())
                })
                .is_err()
        );
    }

    #[test]
    fn explicit_envelope_header_edits_respect_bcc_policy() {
        for keep_bcc in [false, true] {
            let builder = Message::builder()
                .from("me@example.org".parse().unwrap())
                .envelope(
                    crate::address::Envelope::new(
                        None,
                        vec!["recipient@example.org".parse().unwrap()],
                    )
                    .unwrap(),
                );
            let builder = if keep_bcc {
                builder.keep_bcc()
            } else {
                builder
            };
            let mut message = builder.body(String::from("hi")).unwrap();
            let envelope = message.envelope().clone();
            let result = message.edit_headers(|headers| {
                headers.set(header::Subject::from(String::from("edited")))?;
                headers.set(header::Bcc("hidden@example.org".parse().unwrap()))
            });

            assert_eq!(result.is_ok(), keep_bcc);
            assert_eq!(
                message.headers().get_raw("Subject"),
                keep_bcc.then_some("edited")
            );
            assert_eq!(
                String::from_utf8(message.formatted())
                    .unwrap()
                    .contains("Bcc: hidden@example.org"),
                keep_bcc
            );
            assert_eq!(message.envelope(), &envelope);
        }
    }

    #[test]
    fn email_missing_sender() {
        assert!(
            Message::builder()
                .from("NoBody <nobody@domain.tld>".parse().unwrap())
                .from("AnyBody <anybody@domain.tld>".parse().unwrap())
                .body(String::from("Happy new year!"))
                .is_err()
        );
    }

    #[test]
    fn email_message_no_bcc() {
        // Tue, 15 Nov 1994 08:12:31 GMT
        let date = SystemTime::UNIX_EPOCH + Duration::from_secs(784887151);

        let email = Message::builder()
            .date(date)
            .bcc("hidden@example.com".parse().unwrap())
            .header(header::From(
                vec![Mailbox::new(
                    Some("Каи".into()),
                    "kayo@example.com".parse().unwrap(),
                )]
                .into(),
            ))
            .header(header::To(
                vec!["Pony O.P. <pony@domain.tld>".parse().unwrap()].into(),
            ))
            .header(header::Subject::from(String::from("яңа ел белән!")))
            .body(String::from("Happy new year!"))
            .unwrap();

        assert_eq!(
            String::from_utf8(email.formatted()).unwrap(),
            concat!(
                "Date: Tue, 15 Nov 1994 08:12:31 +0000\r\n",
                "From: =?UTF-8?B?0JrQsNC4?= <kayo@example.com>\r\n",
                "To: \"Pony O.P.\" <pony@domain.tld>\r\n",
                "Subject: =?UTF-8?B?0Y/So9CwINC10Lsg0LHQtdC705nQvSE=?=\r\n",
                "Content-Type: text/plain; charset=utf-8\r\n",
                "Content-Transfer-Encoding: 7bit\r\n",
                "MIME-Version: 1.0\r\n",
                "\r\n",
                "Happy new year!"
            )
        );
    }

    #[test]
    fn email_message_keep_bcc() {
        // Tue, 15 Nov 1994 08:12:31 GMT
        let date = SystemTime::UNIX_EPOCH + Duration::from_secs(784887151);

        let email = Message::builder()
            .date(date)
            .bcc("hidden@example.com".parse().unwrap())
            .keep_bcc()
            .header(header::From(
                vec![Mailbox::new(
                    Some("Каи".into()),
                    "kayo@example.com".parse().unwrap(),
                )]
                .into(),
            ))
            .header(header::To(
                vec!["Pony O.P. <pony@domain.tld>".parse().unwrap()].into(),
            ))
            .raw_header(header::HeaderValue::new(
                header::HeaderName::new_from_ascii_str("Subject"),
                "яңа ел белән!".to_owned(),
            ))
            .body(String::from("Happy new year!"))
            .unwrap();

        assert_eq!(
            String::from_utf8(email.formatted()).unwrap(),
            concat!(
                "Date: Tue, 15 Nov 1994 08:12:31 +0000\r\n",
                "Bcc: hidden@example.com\r\n",
                "From: =?UTF-8?B?0JrQsNC4?= <kayo@example.com>\r\n",
                "To: \"Pony O.P.\" <pony@domain.tld>\r\n",
                "Subject: =?UTF-8?B?0Y/So9CwINC10Lsg0LHQtdC705nQvSE=?=\r\n",
                "Content-Type: text/plain; charset=utf-8\r\n",
                "Content-Transfer-Encoding: 7bit\r\n",
                "MIME-Version: 1.0\r\n",
                "\r\n",
                "Happy new year!"
            )
        );
    }

    #[test]
    fn email_with_png() {
        // Tue, 15 Nov 1994 08:12:31 GMT
        let date = SystemTime::UNIX_EPOCH + Duration::from_secs(784887151);
        let img = b"\x89PNG\r\n\x1a\n".to_vec();
        let m = Message::builder()
            .date(date)
            .from("NoBody <nobody@domain.tld>".parse().unwrap())
            .reply_to("Yuin <yuin@domain.tld>".parse().unwrap())
            .to("Hei <hei@domain.tld>".parse().unwrap())
            .subject("Happy new year")
            .multipart(
                MultiPart::related()
                    .singlepart(
                        SinglePart::builder()
                            .header(header::ContentType::TEXT_HTML)
                            .body(String::from(
                                "<p><b>Hello</b>, <i>world</i>! <img src=cid:123></p>",
                            )),
                    )
                    .singlepart(
                        SinglePart::builder()
                            .header(header::ContentType::parse("image/png").unwrap())
                            .header(header::ContentDisposition::inline())
                            .header(header::ContentId::from(String::from("<123>")))
                            .body(img),
                    ),
            )
            .unwrap();

        let output = String::from_utf8(m.formatted()).unwrap();
        assert!(output.contains("Date: Tue, 15 Nov 1994 08:12:31 +0000\r\n"));
        assert!(output.contains("From: NoBody <nobody@domain.tld>\r\n"));
        assert!(output.contains("To: Hei <hei@domain.tld>\r\n"));
        assert!(output.contains("Subject: Happy new year\r\n"));
        assert!(output.contains("Content-Type: multipart/related;"));
        assert!(output.contains("Content-Type: text/html; charset=utf-8\r\n"));
        assert!(output.contains("<p><b>Hello</b>, <i>world</i>! <img src=cid:123></p>\r\n"));
        assert!(output.contains("Content-Type: image/png\r\n"));
        assert!(output.contains("Content-Disposition: inline\r\n"));
        assert!(output.contains("Content-ID: <123>\r\n"));
        assert!(output.contains("Content-Transfer-Encoding: base64\r\n"));
        assert!(output.contains("iVBORw0KGgo=\r\n"));
    }

    #[test]
    fn a_singlepart_message_ending_in_crlf_gains_no_blank_line() {
        let m = Message::builder()
            .from("NoBody <nobody@domain.tld>".parse().unwrap())
            .to("Hei <hei@domain.tld>".parse().unwrap())
            .singlepart(SinglePart::plain(String::from("hello\r\n")))
            .unwrap();
        let output = m.formatted();
        assert!(output.ends_with(b"\r\n\r\nhello\r\n"));
        assert!(!output.ends_with(b"hello\r\n\r\n"));
    }

    #[test]
    fn generated_id_resolves_author_at_build_time() {
        let message = Message::builder()
            .message_id(None)
            .from("shared@author.example".parse().unwrap())
            .sender("delegate@sender.example".parse().unwrap())
            .to("recipient@example.com".parse().unwrap())
            .envelope(
                crate::address::Envelope::new(
                    Some("bounce@envelope.example".parse().unwrap()),
                    vec!["recipient@example.com".parse().unwrap()],
                )
                .unwrap(),
            )
            .body(String::new())
            .unwrap();
        assert!(
            message
                .formatted()
                .windows(b"@author.example>".len())
                .any(|window| window == b"@author.example>")
        );
    }

    #[test]
    fn generated_id_multiple_authors_and_domain_override() {
        for (domain, expected) in [
            (None, "sender.example"),
            (Some("override.example"), "override.example"),
        ] {
            let mut builder = Message::builder()
                .message_id(None)
                .from("first@one.example".parse().unwrap())
                .from("second@two.example".parse().unwrap())
                .sender("delegate@sender.example".parse().unwrap())
                .to("recipient@example.com".parse().unwrap());
            if let Some(domain) = domain {
                builder = builder.message_id_domain(domain.into());
            }
            let message = builder.body(String::new()).unwrap();
            assert!(
                String::from_utf8(message.formatted())
                    .unwrap()
                    .contains(&format!("@{expected}>"))
            );
        }
    }

    #[test]
    fn generated_id_internationalized_domain_requires_an_exact_round_trip() {
        let builder = |author: &str| {
            Message::builder()
                .from(author.parse().unwrap())
                .to("recipient@example.com".parse().unwrap())
                .message_id(None)
        };
        for (author, expected) in [
            ("author@b\u{fc}cher.test", "@xn--bcher-kva.test>"),
            ("author@B\u{fc}cher.test", "@localhost>"),
        ] {
            let message = builder(author).body(String::new()).unwrap();
            let raw = String::from_utf8(message.formatted()).unwrap();
            assert!(raw.contains(expected), "{author}: {raw}");
        }
        let builder = builder("author@example.com");
        let message = builder
            .clone()
            .message_id_domain("b\u{fc}cher.test".into())
            .body(String::new())
            .unwrap();
        assert!(
            String::from_utf8(message.formatted())
                .unwrap()
                .contains("@xn--bcher-kva.test>")
        );
        assert!(matches!(
            builder
                .message_id_domain("b\u{fc}\u{ad}cher.test".into())
                .body(String::new()),
            Err(EmailError::InvalidInput(_))
        ));
    }

    #[test]
    fn generated_id_refuses_invalid_override_and_preserves_explicit_id() {
        let builder = Message::builder()
            .from("author@example.com".parse().unwrap())
            .to("recipient@example.com".parse().unwrap())
            .message_id_domain("bad..domain".into());
        assert!(
            builder
                .clone()
                .message_id(None)
                .body(String::new())
                .is_err()
        );
        let message = builder
            .message_id(Some("<explicit@elsewhere.example>".into()))
            .body(String::new())
            .unwrap();
        assert!(
            String::from_utf8(message.formatted())
                .unwrap()
                .contains("Message-ID: <explicit@elsewhere.example>\r\n")
        );
    }

    #[test]
    fn generated_id_literal_author_falls_back_but_a_literal_override_is_refused() {
        let builder = || {
            Message::builder()
                .from("author@[127.0.0.1]".parse().unwrap())
                .to("recipient@example.com".parse().unwrap())
                .message_id(None)
        };
        let message = builder().body(String::new()).unwrap();
        assert!(
            String::from_utf8(message.formatted())
                .unwrap()
                .contains("@localhost>\r\n")
        );
        assert!(
            builder()
                .message_id_domain("[127.0.0.1]".into())
                .body(String::new())
                .is_err()
        );
    }

    #[test]
    fn test_make_message_id() {
        let mut ids = std::collections::HashSet::with_capacity(10);
        for _ in 0..1000 {
            ids.insert(make_message_id());
        }

        // Ensure there are no duplicates
        assert_eq!(1000, ids.len());

        // Ensure correct length
        for id in ids {
            assert_eq!(36, id.len());
        }
    }

    #[test]
    fn text_body_gets_default_content_type() {
        let email = Message::builder()
            .from("NoBody <nobody@domain.tld>".parse().unwrap())
            .to("NoBody <nobody@domain.tld>".parse().unwrap())
            .body(String::from("Happy new year!"))
            .unwrap();

        assert!(email.headers().get::<header::ContentType>().is_some());
        assert!(
            String::from_utf8(email.formatted())
                .unwrap()
                .contains("Content-Type: text/plain; charset=utf-8\r\n")
        );
    }

    #[test]
    fn binary_body_does_not_guess_content_type() {
        let email = Message::builder()
            .from("NoBody <nobody@domain.tld>".parse().unwrap())
            .to("NoBody <nobody@domain.tld>".parse().unwrap())
            .body(vec![0, 1, 2, 3])
            .unwrap();

        assert!(email.headers().get::<header::ContentType>().is_none());
    }

    #[test]
    fn byte_message_body_normalizes_bare_lf_before_data_stuffing() {
        let email = Message::builder()
            .from("sender@example.com".parse().unwrap())
            .to("recipient@example.com".parse().unwrap())
            .body(b"before\n.\nafter".to_vec())
            .unwrap();

        let formatted = email.formatted();
        assert!(
            formatted.ends_with(b"\r\nbefore\r\n.\r\nafter"),
            "formatted message: {:?}",
            String::from_utf8_lossy(&formatted)
        );
    }

    /// A caller's Date spelling, hand-folded and longer than 78 octets,
    /// is emitted byte-for-byte: no trim, no refold, no rewrite.
    #[test]
    fn folded_long_raw_date_header_is_preserved_byte_for_byte() {
        let spelled = format!(
            "Fri, 21 Nov 1997 09:55:06 -0600 ({})\r\n\t(second  comment)",
            "c".repeat(80)
        );
        let email = Message::builder()
            .raw_header(header::HeaderValue::new(
                header::HeaderName::new_from_ascii_str("Date"),
                spelled.clone(),
            ))
            .from("NoBody <nobody@domain.tld>".parse().unwrap())
            .to("NoBody <nobody@domain.tld>".parse().unwrap())
            .body(String::new())
            .unwrap();

        assert!(
            String::from_utf8(email.formatted())
                .unwrap()
                .starts_with(&format!("Date: {spelled}\r\n"))
        );
    }

    /// An unencodable header does not stop the builder chain; the build
    /// step reports it, and no message is produced.
    #[test]
    fn unencodable_headers_fail_the_build_step() {
        let long_id = format!("<{}@example.com>", "a".repeat(1000));
        let base = || {
            Message::builder()
                .from("NoBody <nobody@domain.tld>".parse().unwrap())
                .to("NoBody <nobody@domain.tld>".parse().unwrap())
        };
        for builder in [
            base().references(long_id.clone()),
            base().message_id(Some(long_id.clone())),
            base().raw_header(header::HeaderValue::new(
                header::HeaderName::new_from_ascii_str("X-Token"),
                "t".repeat(1000),
            )),
            base().date(SystemTime::UNIX_EPOCH + Duration::from_secs(253_402_300_800)),
            base()
                .subject("ok")
                .header(header::ContentLocation::from("x\u{1}".to_owned())),
        ] {
            assert!(matches!(
                builder.body(String::new()),
                Err(crate::error::Error::InvalidInput(_))
            ));
        }
    }

    #[test]
    fn body_mime_policy_declares_version_for_every_mime_body() {
        use header::ContentTransferEncoding::{self, *};

        // A 7bit text/html body relies on MIME as much as any other: a
        // reader without MIME-Version may show the markup as text.
        let html = Message::builder()
            .from("sender@example.com".parse().unwrap())
            .to("recipient@example.com".parse().unwrap())
            .header(header::ContentType::TEXT_HTML)
            .header(SevenBit)
            .body(b"<p>hi</p>".to_vec())
            .unwrap();
        assert_eq!(
            html.headers().get::<header::MimeVersion>(),
            Some(header::MIME_VERSION_1_0)
        );
        let mut html = html;
        assert!(
            html.edit_headers(|h| {
                h.remove::<header::MimeVersion>();
                Ok(())
            })
            .is_err()
        );

        // Only a type-less 7bit body whose edit drops every MIME field is
        // plain RFC 5322 again, and may drop the version with them.
        let mut plain = Message::builder()
            .from("sender@example.com".parse().unwrap())
            .to("recipient@example.com".parse().unwrap())
            .body(b"hello".to_vec())
            .unwrap();
        assert!(
            plain
                .edit_headers(|h| {
                    h.remove::<header::MimeVersion>();
                    Ok(())
                })
                .is_err()
        );
        plain
            .edit_headers(|h| {
                h.remove::<header::MimeVersion>();
                h.remove::<ContentTransferEncoding>();
                Ok(())
            })
            .unwrap();
        assert_eq!(plain.headers().get::<header::MimeVersion>(), None);

        for (requested, payload, actual) in [
            (None, vec![0xff], Base64),
            (
                Some(SevenBit),
                format!("{}\nend", "a".repeat(999)).into_bytes(),
                QuotedPrintable,
            ),
            (Some(EightBit), vec![0xff], EightBit),
            (Some(Binary), vec![0], Binary),
            (None, b"hello".to_vec(), SevenBit),
        ] {
            let mut builder = Message::builder()
                .from("sender@example.com".parse().unwrap())
                .to("recipient@example.com".parse().unwrap());
            if let Some(encoding) = requested {
                builder = builder.header(encoding);
            }
            let message = builder.body(payload).unwrap();
            assert_eq!(
                message.headers().get::<ContentTransferEncoding>(),
                Some(actual)
            );
            let wire = message.formatted();
            assert!(
                wire.windows(b"MIME-Version: 1.0\r\n".len())
                    .any(|line| line == b"MIME-Version: 1.0\r\n"),
                "{actual}"
            );
        }
    }

    #[test]
    fn body_mime_policy_limits_encodings_in_both_builders() {
        use header::ContentTransferEncoding::{self, *};

        let long_ascii = vec![b'a'; 998];
        let long_line = vec![b'a'; 999];
        let high_byte = [0xff];
        let cases = [
            (
                "message/rfc822",
                None,
                long_ascii.as_slice(),
                Some(SevenBit),
            ),
            ("message/rfc822", None, high_byte.as_slice(), Some(EightBit)),
            ("message/rfc822", None, long_line.as_slice(), None),
            ("message/rfc822", Some(QuotedPrintable), b"body", None),
            ("multipart/mixed; boundary=x", Some(Base64), b"body", None),
            ("message/delivery-status", None, high_byte.as_slice(), None),
            ("message/delivery-status", Some(EightBit), b"body", None),
            (
                "message/disposition-notification",
                Some(Binary),
                b"body",
                None,
            ),
            ("message/partial", Some(EightBit), b"body", None),
            ("message/external-body", Some(EightBit), b"body", None),
            ("message/global-example", Some(Base64), b"body", None),
            ("message/global", Some(Base64), b"body", Some(Base64)),
            (
                "message/global-headers",
                Some(QuotedPrintable),
                b"body",
                Some(QuotedPrintable),
            ),
            (
                "message/global-delivery-status",
                None,
                b"body",
                Some(Base64),
            ),
            (
                "message/global-disposition-notification",
                Some(EightBit),
                b"body",
                Some(EightBit),
            ),
            (
                "message/global-disposition-notification",
                Some(Binary),
                b"body",
                None,
            ),
        ];

        for (media_type, requested, bytes, expected) in cases {
            let content_type = header::ContentType::parse(media_type).unwrap();
            let mut message = Message::builder()
                .from("sender@example.com".parse().unwrap())
                .to("recipient@example.com".parse().unwrap())
                .header(content_type.clone());
            let mut part = SinglePart::builder().header(content_type).unwrap();
            if let Some(encoding) = requested {
                message = message.header(encoding);
                part = part.header(encoding).unwrap();
            }
            for result in [
                message
                    .body(bytes.to_vec())
                    .map(|msg| msg.headers().get::<ContentTransferEncoding>()),
                part.body(bytes.to_vec())
                    .map(|part| part.headers().get::<ContentTransferEncoding>()),
            ] {
                match expected {
                    Some(encoding) => assert_eq!(result.unwrap(), Some(encoding), "{media_type}"),
                    None => assert!(
                        matches!(result, Err(crate::error::Error::InvalidInput(_))),
                        "{media_type}: {result:?}"
                    ),
                }
            }
        }
    }

    #[test]
    fn body_mime_policy_checks_pre_encoded_metadata_and_preserves_bytes() {
        use super::Body;
        use header::ContentTransferEncoding::{self, *};

        let bytes = b"leave\nthese\nbytes".to_vec();
        let content_type = header::ContentType::parse("message/rfc822").unwrap();
        let message = || {
            Message::builder()
                .from("sender@example.com".parse().unwrap())
                .to("recipient@example.com".parse().unwrap())
                .header(content_type.clone())
        };
        let part = || SinglePart::builder().header(content_type.clone()).unwrap();

        let body = Body::dangerous_pre_encoded(bytes.clone(), Base64);
        assert!(matches!(
            message().body(body.clone()),
            Err(crate::error::Error::InvalidInput(_))
        ));
        assert!(matches!(
            part().body(body),
            Err(crate::error::Error::InvalidInput(_))
        ));

        let body = Body::dangerous_pre_encoded(bytes.clone(), SevenBit);
        let msg = message().header(Base64).body(body.clone()).unwrap();
        assert_eq!(
            msg.headers().get::<ContentTransferEncoding>(),
            Some(SevenBit)
        );
        assert!(msg.formatted().ends_with(&bytes));
        let leaf = part().header(Base64).unwrap().body(body).unwrap();
        assert_eq!(
            leaf.headers().get::<ContentTransferEncoding>(),
            Some(SevenBit)
        );
        assert_eq!(leaf.raw_body(), bytes);
    }

    fn cte_raw(value: &str) -> HeaderValue {
        HeaderValue::new(header::ContentTransferEncoding::name(), value.to_owned())
    }

    fn addressed() -> MessageBuilder {
        Message::builder()
            .from("sender@example.com".parse().unwrap())
            .to("recipient@example.com".parse().unwrap())
    }

    /// RFC 2045 transfer-encoding tokens are case-insensitive: a raw
    /// `BASE64` request is honoured in both builders, never overwritten as
    /// if absent, and a token that does not parse is refused.
    #[test]
    fn differently_cased_transfer_encoding_requests_are_honoured() {
        use header::ContentTransferEncoding::Base64;

        let msg = addressed()
            .raw_header(cte_raw("BASE64"))
            .body(String::from("hi"))
            .unwrap();
        assert_eq!(msg.headers().get::<ContentTransferEncoding>(), Some(Base64));
        assert!(msg.formatted().ends_with(b"\r\n\r\naGk="));

        assert!(matches!(
            addressed()
                .raw_header(cte_raw("x-uuencode"))
                .body(String::from("hi")),
            Err(crate::error::Error::InvalidInput(_))
        ));

        let mut multi = MultiPart::mixed().build();
        multi
            .edit_headers(|h| h.insert_raw(cte_raw("7BIT")))
            .unwrap();
        assert_eq!(
            multi.headers().get_raw("Content-Transfer-Encoding"),
            Some("7bit")
        );
    }

    /// An untyped child of a multipart/digest is message/rfc822, so the
    /// base64 its non-ASCII bytes chose before it had a parent is refused at
    /// the delivery gate. The same child elsewhere, or typed, is fine.
    #[test]
    fn untyped_digest_child_is_held_to_message_rfc822() {
        let untyped = || SinglePart::builder().body(vec![b'a', 0xff]).unwrap();
        let digest = || {
            MultiPart::builder()
                .header(header::ContentType::parse("multipart/digest").unwrap())
                .unwrap()
        };

        let err = addressed()
            .multipart(digest().singlepart(untyped()))
            .unwrap_err();
        assert!(matches!(err, crate::error::Error::InvalidInput(ref m) if m.contains("part 0")));
        // The digest subtype set after attaching is still caught.
        let mut late = MultiPart::mixed().singlepart(untyped());
        late.edit_headers(|h| h.set(header::ContentType::parse("multipart/digest").unwrap()))
            .unwrap();
        assert!(addressed().multipart(late).is_err());
        // Nested inside another multipart too.
        assert!(
            addressed()
                .multipart(MultiPart::mixed().multipart(digest().singlepart(untyped())))
                .is_err()
        );

        addressed()
            .multipart(MultiPart::mixed().singlepart(untyped()))
            .unwrap();
        let typed = SinglePart::builder()
            .header(header::ContentType::parse("application/octet-stream").unwrap())
            .unwrap()
            .body(vec![b'a', 0xff])
            .unwrap();
        addressed().multipart(digest().singlepart(typed)).unwrap();
        // A suffixed subtype is not multipart/digest and keeps no default.
        addressed()
            .multipart(
                MultiPart::builder()
                    .header(header::ContentType::parse("multipart/digest+example").unwrap())
                    .unwrap()
                    .singlepart(untyped()),
            )
            .unwrap();
        let seven_bit = SinglePart::builder()
            .body(b"From: a@b\r\n\r\nhi".to_vec())
            .unwrap();
        addressed()
            .multipart(digest().singlepart(seven_bit))
            .unwrap();
    }

    /// A part's transfer domain must fit every enclosing multipart's. An
    /// absent multipart declaration is supplied at any depth, an explicit
    /// narrower one is refused, and nothing below a signed multipart is
    /// rewritten.
    #[test]
    fn nested_parts_fit_their_enclosing_transfer_domain() {
        use super::{MessageBody, mimebody::Part};
        use header::ContentTransferEncoding::{self, *};

        let part = |encoding: ContentTransferEncoding, bytes: &[u8]| {
            SinglePart::builder()
                .header(header::ContentType::parse("application/octet-stream").unwrap())
                .unwrap()
                .header(encoding)
                .unwrap()
                .body(bytes.to_vec())
                .unwrap()
        };
        let eight = || part(EightBit, b"caf\xc3\xa9\r\n");
        let binary = || part(Binary, b"a\0b");
        let cte = |part: &Part| match part {
            Part::Multi(multi) => multi.headers().get::<ContentTransferEncoding>(),
            Part::Single(single) => single.headers().get::<ContentTransferEncoding>(),
        };
        let root = |message: &Message| match &message.body {
            MessageBody::Mime(part) => part.clone(),
            MessageBody::Raw { .. } => unreachable!(),
        };

        // Outer, inner and leaf each declare 8bit on the wire.
        let message = addressed()
            .multipart(MultiPart::mixed().multipart(MultiPart::mixed().singlepart(eight())))
            .unwrap();
        assert_eq!(cte(&root(&message)), Some(EightBit));
        let wire = message.formatted();
        let declared = b"Content-Transfer-Encoding: 8bit\r\n";
        assert_eq!(
            wire.windows(declared.len())
                .filter(|line| *line == declared)
                .count(),
            3
        );

        // The widest child decides.
        let message = addressed()
            .multipart(MultiPart::mixed().singlepart(eight()).singlepart(binary()))
            .unwrap();
        assert_eq!(cte(&root(&message)), Some(Binary));

        // A 7bit-domain tree gains nothing.
        let message = addressed()
            .multipart(MultiPart::mixed().singlepart(part(Base64, b"\xff")))
            .unwrap();
        assert_eq!(cte(&root(&message)), None);

        // An explicit narrower declaration is the caller's and is refused.
        let declared = MultiPart::mixed()
            .header(SevenBit)
            .unwrap()
            .singlepart(eight());
        assert!(addressed().multipart(declared).is_err());
        let wide_enough = MultiPart::mixed()
            .header(Binary)
            .unwrap()
            .singlepart(eight());
        assert_eq!(
            cte(&root(&addressed().multipart(wide_enough).unwrap())),
            Some(Binary)
        );

        // Below a signed multipart nothing is added; the signed multipart's
        // own header block is outside the signature.
        let signed = || MultiPart::signed("application/pgp-signature".into(), "sha256".into());
        let inner = MultiPart::mixed().singlepart(eight());
        assert!(
            addressed()
                .multipart(
                    signed()
                        .multipart(inner)
                        .singlepart(SinglePart::plain("sig".to_owned()))
                )
                .is_err()
        );
        // The signed data itself must be 7bit (RFC 3156, RFC 8551): an 8bit
        // or binary signed part is refused, while an 8bit signature sibling
        // only widens the signed multipart's own declaration.
        for signed_part in [eight(), binary()] {
            assert!(
                addressed()
                    .multipart(
                        signed()
                            .singlepart(signed_part)
                            .singlepart(SinglePart::plain("sig".to_owned())),
                    )
                    .is_err()
            );
        }
        let message = addressed()
            .multipart(
                signed()
                    .singlepart(part(QuotedPrintable, b"caf=C3=A9\r\n"))
                    .singlepart(eight()),
            )
            .unwrap();
        assert_eq!(cte(&root(&message)), Some(EightBit));
        // Raw 8bit octets under a 7bit label are judged by what they are.
        let mislabelled = SinglePart::builder()
            .header(header::ContentType::parse("application/octet-stream").unwrap())
            .unwrap()
            .header(SevenBit)
            .unwrap()
            .body(crate::message::Body::dangerous_pre_encoded(
                b"caf\xc3\xa9\r\n".to_vec(),
                SevenBit,
            ))
            .unwrap();
        assert!(
            addressed()
                .multipart(
                    signed()
                        .singlepart(mislabelled)
                        .singlepart(SinglePart::plain("sig".to_owned())),
                )
                .is_err()
        );

        // A child's header section is octets of its parent's body: a raw
        // UTF-8 address there puts the parent in the 8bit domain even when
        // every body is 7bit, through every ancestor.
        let utf8_headed = || {
            SinglePart::builder()
                .header(header::To::from(Mailboxes::from(
                    "Jos\u{e9} <jos\u{e9}@example.com>"
                        .parse::<Mailbox>()
                        .unwrap(),
                )))
                .unwrap()
                .body(String::from("plain"))
                .unwrap()
        };
        assert!(!utf8_headed().headers().to_string().is_ascii());
        let message = addressed()
            .multipart(MultiPart::mixed().multipart(MultiPart::mixed().singlepart(utf8_headed())))
            .unwrap();
        assert_eq!(cte(&root(&message)), Some(EightBit));
        let wire = message.formatted();
        let declared = b"Content-Transfer-Encoding: 8bit\r\n";
        assert_eq!(
            wire.windows(declared.len())
                .filter(|line| *line == declared)
                .count(),
            2,
            "outer and inner multipart are 8bit, the leaf body stays 7bit"
        );
        // An explicit 7bit on the direct parent is the caller's and refused.
        let declared = MultiPart::mixed()
            .header(SevenBit)
            .unwrap()
            .singlepart(utf8_headed());
        assert!(addressed().multipart(declared).is_err());
        // Raw UTF-8 header octets in the signed data are refused whatever
        // the tree shape, since RFC 3156 signs the MIME headers as 7bit; in
        // a protected nested multipart as well as directly.
        assert!(
            addressed()
                .multipart(
                    signed()
                        .singlepart(utf8_headed())
                        .singlepart(SinglePart::plain("sig".to_owned())),
                )
                .is_err()
        );
        assert!(
            addressed()
                .multipart(
                    signed()
                        .multipart(MultiPart::mixed().singlepart(utf8_headed()))
                        .singlepart(SinglePart::plain("sig".to_owned()))
                )
                .is_err()
        );
    }

    /// A raw body's bytes are already encoded, so a header edit may not make
    /// the MIME metadata describe something else; harmless relabels stay
    /// allowed.
    #[test]
    fn raw_body_header_edits_keep_mime_metadata_true() {
        use header::{ContentTransferEncoding::*, ContentType, MimeVersion};

        let octets = || {
            addressed()
                .header(ContentType::parse("application/octet-stream").unwrap())
                .body(vec![b'a', 0xff])
                .unwrap()
        };
        let refused = |msg: &mut Message, edit: &dyn Fn(&mut Headers) -> Result<(), EmailError>| {
            let before = msg.formatted();
            assert!(matches!(
                msg.edit_headers(edit),
                Err(EmailError::InvalidInput(_))
            ));
            assert_eq!(msg.formatted(), before);
        };

        let mut msg = octets();
        refused(&mut msg, &|h| h.set(SevenBit));
        refused(&mut msg, &|h| {
            h.remove::<ContentTransferEncoding>();
            Ok(())
        });
        refused(&mut msg, &|h| {
            h.set(ContentType::parse("message/rfc822").unwrap())
        });
        refused(&mut msg, &|h| {
            h.remove::<MimeVersion>();
            Ok(())
        });
        refused(&mut msg, &|h| h.set(MimeVersion::new(2, 0)));
        // Respelling and relabeling keep the bytes readable.
        msg.edit_headers(|h| h.insert_raw(cte_raw("BASE64")))
            .unwrap();
        assert_eq!(
            msg.headers().get_raw("Content-Transfer-Encoding"),
            Some("base64")
        );
        // The Content-Type is frozen whole; only its spelling may change.
        refused(&mut msg, &|h| {
            h.set(ContentType::parse("application/pdf").unwrap())
        });
        msg.edit_headers(|h| h.set(ContentType::parse("Application/Octet-Stream").unwrap()))
            .unwrap();

        // A 7bit text body cannot become an encapsulated message, nor a
        // preassembled multipart lose or move its boundary.
        let mut text = addressed().body(String::from("hello")).unwrap();
        refused(&mut text, &|h| {
            h.set(ContentType::parse("message/rfc822").unwrap())
        });
        refused(&mut text, &|h| {
            h.set(ContentType::parse("text/html; charset=utf-8").unwrap())
        });
        // Its charset describes the bytes.
        let mut cafe = addressed().body(String::from("caf\u{e9}")).unwrap();
        refused(&mut cafe, &|h| {
            h.set(ContentType::parse("text/plain; charset=us-ascii").unwrap())
        });
        refused(&mut cafe, &|h| {
            h.set(ContentType::parse("text/plain").unwrap())
        });
        // Every parameter is frozen, in order, including RFC 2231 forms
        // that override the plain one and duplicates a reader resolves by
        // position.
        let mut flowed = addressed()
            .header(
                ContentType::parse("text/plain; charset=utf-8; format=flowed; delsp=no").unwrap(),
            )
            .body(String::from("hello \r\nworld"))
            .unwrap();
        // A charset given twice (plain and RFC 2231) is ambiguous and the
        // grammar refuses it before the freeze is reached.
        assert!(
            ContentType::parse(
                "text/plain; charset=utf-8; charset*=utf-8''iso-8859-1; format=flowed; delsp=no"
            )
            .is_err()
        );
        for changed in [
            "text/plain; charset=utf-8; format=flowed; delsp=yes",
            "text/plain; charset*=utf-8''iso-8859-1; format=flowed; delsp=no",
            "text/plain; delsp=no; format=flowed; charset=utf-8",
        ] {
            refused(&mut flowed, &|h| {
                h.set(ContentType::parse(changed).unwrap())
            });
        }
        flowed
            .edit_headers(|h| {
                h.set(
                    ContentType::parse("text/plain; charset=UTF-8; format=flowed; delsp=no")
                        .unwrap(),
                )
            })
            .unwrap();
        // Bytes cannot be relabeled into text, gaining an implicit charset.
        refused(&mut msg, &|h| {
            h.set(ContentType::parse("text/plain").unwrap())
        });
        // An untyped 7bit byte body permits message/rfc822 by transfer
        // encoding and has no parameters; only the media-type freeze holds,
        // and an absent Content-Type cannot be added.
        let mut untyped = addressed().body(b"hello\r\n".to_vec()).unwrap();
        refused(&mut untyped, &|h| {
            h.set(ContentType::parse("message/rfc822").unwrap())
        });
        let mut framed = addressed()
            .header(ContentType::parse("multipart/mixed; boundary=old").unwrap())
            .body(String::from("--old\r\n\r\nhi\r\n--old--\r\n"))
            .unwrap();
        assert_eq!(
            framed.headers().get::<MimeVersion>(),
            Some(header::MIME_VERSION_1_0)
        );
        refused(&mut framed, &|h| {
            h.set(ContentType::parse("multipart/mixed; boundary=new").unwrap())
        });
        refused(&mut framed, &|h| {
            h.remove::<MimeVersion>();
            Ok(())
        });
        refused(&mut framed, &|h| {
            h.insert_raw(HeaderValue::new(
                ContentType::name(),
                "multipart/mixed; boundary=old; boundary*=utf-8''new".into(),
            ))
        });
        let mut signed = addressed()
            .header(
                ContentType::parse(
                    "multipart/signed; boundary=s; protocol=\"application/pgp-signature\"",
                )
                .unwrap(),
            )
            .body(String::from("--s\r\n\r\nhi\r\n--s--\r\n"))
            .unwrap();
        refused(&mut signed, &|h| {
            h.set(ContentType::parse("multipart/signed; boundary=s").unwrap())
        });
        // At build, without the edit freeze: an extended boundary and a
        // quoted-pair that hides one are refused.
        for value in [
            "multipart/mixed; boundary=old; boundary*=utf-8''new",
            "multipart/mixed; x=\"a\\\"; boundary=old",
        ] {
            assert!(
                addressed()
                    .raw_header(HeaderValue::new(ContentType::name(), value.into()))
                    .body(String::from("--old\r\n\r\nhi\r\n--old--\r\n"))
                    .is_err(),
                "{value}"
            );
        }
        // A legal fold and a commented version are read, not refused.
        let folded = addressed()
            .raw_header(HeaderValue::new(
                ContentType::name(),
                "text/html;\r\n\tcharset=utf-8".into(),
            ))
            .raw_header(HeaderValue::new(
                MimeVersion::name(),
                "1.0 (generated)".into(),
            ))
            .body(String::from("<p>hi</p>"))
            .unwrap();
        assert_eq!(
            folded.headers().get_raw("Content-Type"),
            Some("text/html; charset=utf-8")
        );
        assert!(
            addressed()
                .header(ContentType::parse("multipart/mixed").unwrap())
                .body(String::from("hi"))
                .is_err()
        );
    }

    /// A MIME body keeps MIME-Version 1.0: an explicit other version is
    /// refused at build rather than overwritten, a second one on the root
    /// part is refused, and an edit cannot remove it.
    #[test]
    fn mime_version_is_owned_by_the_message() {
        use header::MimeVersion;

        assert!(
            addressed()
                .header(MimeVersion::new(2, 0))
                .singlepart(SinglePart::plain(String::from("hi")))
                .is_err()
        );
        let root = SinglePart::builder()
            .header(MimeVersion::new(1, 0))
            .unwrap()
            .body(String::from("hi"))
            .unwrap();
        assert!(addressed().singlepart(root).is_err());

        let mut msg = addressed()
            .singlepart(SinglePart::plain(String::from("hi")))
            .unwrap();
        assert!(
            msg.edit_headers(|h| {
                h.remove::<MimeVersion>();
                Ok(())
            })
            .is_err()
        );
        assert!(msg.edit_headers(|h| h.set(MimeVersion::new(1, 1))).is_err());
    }

    /// A caller's `7bit` request on a body with a line past 998 octets is
    /// delivered re-encoded, with the header naming the encoding used; it
    /// used to panic in the builder.
    #[test]
    fn literal_request_past_998_octets_is_reencoded_in_both_builders() {
        let long = format!("{}\nend", "a".repeat(999));
        let message = Message::builder()
            .from("NoBody <nobody@domain.tld>".parse().unwrap())
            .to("NoBody <nobody@domain.tld>".parse().unwrap())
            .header(header::ContentTransferEncoding::SevenBit)
            .body(long.clone())
            .unwrap();
        let wire = String::from_utf8(message.formatted()).unwrap();
        assert!(wire.contains("Content-Transfer-Encoding: quoted-printable\r\n"));
        assert!(wire.split("\r\n").all(|line| line.len() <= 998));

        let part = SinglePart::builder()
            .header(header::ContentTransferEncoding::EightBit)
            .unwrap()
            .body(long.clone())
            .unwrap();
        assert_eq!(
            part.headers().get::<header::ContentTransferEncoding>(),
            Some(header::ContentTransferEncoding::QuotedPrintable)
        );

        // An identity-only media type cannot be re-encoded: refused, not
        // emitted as invalid MIME.
        let refused = SinglePart::builder()
            .header(header::ContentType::parse("message/rfc822").unwrap())
            .unwrap()
            .header(header::ContentTransferEncoding::SevenBit)
            .unwrap()
            .body(long.clone());
        assert!(matches!(refused, Err(crate::error::Error::InvalidInput(_))));
        let refused = Message::builder()
            .from("NoBody <nobody@domain.tld>".parse().unwrap())
            .to("NoBody <nobody@domain.tld>".parse().unwrap())
            .header(header::ContentType::parse("message/rfc822").unwrap())
            .header(header::ContentTransferEncoding::SevenBit)
            .body(long);
        assert!(matches!(refused, Err(crate::error::Error::InvalidInput(_))));
    }

    /// 75 octets plus a bare LF choose 7bit before CRLF canonicalization;
    /// the builder used to re-check the canonical bytes against the
    /// chooser's 76-octet cutoff and panic.
    #[test]
    fn short_text_line_gaining_a_cr_stays_7bit() {
        let message = Message::builder()
            .from("NoBody <nobody@domain.tld>".parse().unwrap())
            .to("NoBody <nobody@domain.tld>".parse().unwrap())
            .body(format!("{}\n", "a".repeat(75)))
            .unwrap();
        let wire = String::from_utf8(message.formatted()).unwrap();
        assert!(wire.contains("Content-Transfer-Encoding: 7bit\r\n"));
        assert!(wire.ends_with(&format!("\r\n\r\n{}\r\n", "a".repeat(75))));
    }

    /// An internationalized author domain is spelled as its A-label in a
    /// generated Message-ID rather than refused.
    #[test]
    fn generated_id_uses_the_a_label_of_an_idn_author_domain() {
        let message = Message::builder()
            .message_id(None)
            .from("user@b\u{fc}cher.example".parse().unwrap())
            .to("recipient@example.com".parse().unwrap())
            .body(String::new())
            .unwrap();
        assert!(
            String::from_utf8(message.formatted())
                .unwrap()
                .contains("@xn--bcher-kva.example>")
        );
    }

    #[test]
    fn binary_message_body_survives_base64_round_trip_with_lf_bytes() {
        // Opaque payload: `0x0A` here is data, not a line ending. It must
        // reach base64 untouched or the peer decodes different bytes.
        let payload = vec![0x00_u8, 0x0a, 0xff, 0x0a, 0x0d, 0x0a, 0x80, 0x0a];
        let email = Message::builder()
            .from("sender@example.com".parse().unwrap())
            .to("recipient@example.com".parse().unwrap())
            .body(payload.clone())
            .unwrap();

        assert_eq!(
            email.headers().get::<header::ContentTransferEncoding>(),
            Some(header::ContentTransferEncoding::Base64)
        );

        let formatted = String::from_utf8(email.formatted()).unwrap();
        let (_headers, body) = formatted.split_once("\r\n\r\n").unwrap();
        let encoded: String = body.split("\r\n").collect();
        let decoded =
            base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded).unwrap();
        assert_eq!(decoded, payload);
    }

    #[test]
    fn raw_date_header_is_preserved() {
        let email = Message::builder()
            .raw_header(header::HeaderValue::new(
                header::HeaderName::new_from_ascii_str("Date"),
                "Wed, 01 Jan 2025 00:00:00 +0800".to_owned(),
            ))
            .from("NoBody <nobody@domain.tld>".parse().unwrap())
            .to("NoBody <nobody@domain.tld>".parse().unwrap())
            .body(String::from("Happy new year!"))
            .unwrap();

        assert!(
            String::from_utf8(email.formatted())
                .unwrap()
                .contains("Date: Wed, 01 Jan 2025 00:00:00 +0800\r\n")
        );
    }

    #[test]
    fn unparseable_raw_date_header_is_preserved() {
        let email = Message::builder()
            .raw_header(header::HeaderValue::new(
                header::HeaderName::new_from_ascii_str("Date"),
                "not a valid date".to_owned(),
            ))
            .from("NoBody <nobody@domain.tld>".parse().unwrap())
            .to("NoBody <nobody@domain.tld>".parse().unwrap())
            .body(String::from("Happy new year!"))
            .unwrap();

        assert!(
            String::from_utf8(email.formatted())
                .unwrap()
                .contains("Date: not a valid date\r\n")
        );
    }

    #[test]
    fn reply_to_accepts_address_list() {
        let replies: Mailboxes = vec![
            "Alice <alice@example.org>".parse().unwrap(),
            "Bob <bob@example.org>".parse().unwrap(),
        ]
        .into();

        let email = Message::builder()
            .from("NoBody <nobody@domain.tld>".parse().unwrap())
            .reply_to_many(replies)
            .to("NoBody <nobody@domain.tld>".parse().unwrap())
            .body(String::from("Happy new year!"))
            .unwrap();

        assert!(
            String::from_utf8(email.formatted())
                .unwrap()
                .contains("Reply-To: Alice <alice@example.org>, Bob <bob@example.org>\r\n")
        );
    }
}

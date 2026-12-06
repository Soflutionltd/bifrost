//! FETCH response and request types, APPEND helpers, and BINARY extension types.
//!
//! FETCH responses are defined in RFC 3501 Section 7.4.2 / RFC 9051 Section 7.5.2.
//! FETCH command attributes are defined in RFC 3501 Section 6.4.5 / RFC 9051 Section 6.4.5.
//! MULTIAPPEND is defined in RFC 3502.
//! BINARY extension is defined in RFC 3516.

use super::{BodyStructure, Envelope, Flag};
use bytes::Bytes;

/// A parsed FETCH response for a single message
/// (RFC 3501 Section 7.4.2 / RFC 9051 Section 7.5.2).
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Default, Hash)]
pub struct FetchResponse {
    // Keep raw observations here: attribute parsing constructs a default value
    // before the outer response parser supplies the nonzero sequence number.
    // Seq would require a separate partial-response representation or a made-up
    // identity during assembly. UID stays numeric with that observation shape;
    // consumers establish addressed identities at their typed boundary.
    /// Message sequence number (RFC 3501 Section 7.4.2 / RFC 9051 Section 7.5.2).
    pub seq: u32,
    /// `UID` value (RFC 3501 Section 2.3.1.1).
    pub uid: Option<u32>,
    /// `FLAGS` value (RFC 3501 Section 2.3.2).
    pub flags: Option<Vec<Flag>>,
    /// Parsed `ENVELOPE` (RFC 3501 Section 7.4.2).
    pub envelope: Option<Envelope>,
    /// Parsed `BODYSTRUCTURE` (RFC 3501 Section 7.4.2).
    pub body_structure: Option<BodyStructure>,
    /// `RFC822.SIZE` in bytes (RFC 3501 Section 7.4.2 / RFC 9051 Section 7.5.2).
    ///
    /// RFC 9051 widens this from `number` to `number64` to support messages > 4 GiB.
    pub rfc822_size: Option<u64>,
    /// `INTERNALDATE` timestamp string (RFC 3501 Section 7.4.2).
    ///
    /// The date-time string in IMAP format, e.g. `"17-Jul-1996 02:44:25 -0700"`.
    pub internal_date: Option<String>,
    /// Fetched body sections per `BODY[section]<partial>` (RFC 3501 Section 6.4.5).
    pub body_sections: Vec<BodySection>,
    /// `MODSEQ` value (RFC 7162 CONDSTORE Section 3.1.3).
    pub mod_seq: Option<super::ModSeqValzer>,
    /// `SAVEDATE` timestamp string (RFC 8514 Section 3).
    ///
    /// The date-time when the message was saved to the mailbox, or `None` if
    /// the server returned NIL (message predates SAVEDATE tracking).
    pub save_date: Option<String>,
    /// `BINARY[section]` data items (RFC 3516 Section 4.2).
    pub binary_sections: Vec<BinarySection>,
    /// `BINARY.SIZE[section]` values (RFC 3516 Section 4.3 / RFC 9051 Section 7.5.2).
    ///
    /// Each entry is `(section_parts, size_in_bytes)`.
    /// RFC 9051 Section 9 defines the size as `number` (u32), but stored as
    /// `u64` for Postel's-law leniency with servers that send larger values.
    pub binary_sizes: Vec<(Vec<u32>, u64)>,
    /// `PREVIEW` text (RFC 8970 Section 3).
    ///
    /// A short plaintext snippet of the message, or `None` if the server
    /// returned NIL (e.g., for LAZY requests where the preview is not yet computed).
    pub preview: Option<String>,
    /// `EMAILID` value (RFC 8474 Section 4).
    ///
    /// A server-assigned unique identifier for this particular instance of a message.
    /// The value is an `objectid` string (1-255 alphanumeric/dash/underscore characters).
    pub email_id: Option<super::validated::ObjectId>,
    /// `THREADID` value (RFC 8474 Section 4).
    ///
    /// A server-assigned identifier grouping related messages into threads,
    /// or `None` if the server returned NIL (no thread association).
    pub thread_id: Option<super::validated::ObjectId>,
    /// Gmail `X-GM-MSGID` value.
    ///
    /// Gmail assigns this stable unsigned 64-bit identifier to each message.
    pub gmail_msg_id: Option<super::ids::GmailMessageId>,
    /// Gmail `X-GM-THRID` value.
    ///
    /// Gmail assigns this stable unsigned 64-bit identifier to each thread.
    pub gmail_thread_id: Option<super::ids::GmailThreadId>,
    /// Gmail `X-GM-LABELS` values.
    ///
    /// These are exposed as the server returned them. The generic IMAP
    /// account layer does not assign Gmail-specific label semantics.
    pub gmail_labels: Option<Vec<String>>,
}

impl FetchResponse {
    /// Fold a later observation of the same message. Mutable state takes the
    /// latest value; immutable data only fills gaps. Enterprise users expect
    /// split FETCH data to survive a later FLAGS-only update.
    ///
    /// FLAGS and MODSEQ fold as a pair, because the folded MODSEQ is a guard
    /// for the folded FLAGS (the Metadata fingerprint a caller passes to
    /// `UID STORE (UNCHANGEDSINCE)`). The invariant is that the held MODSEQ
    /// is never newer than the held FLAGS, or a write could be admitted on
    /// stale flags:
    /// - a later row with FLAGS and MODSEQ takes the pair, unless the held
    ///   row is itself a pair with a higher MODSEQ (it is the fresher state);
    /// - a later FLAGS-only row takes the flags and keeps the held MODSEQ
    ///   only when the held row already carried FLAGS (a paired guard, older
    ///   than the new flags: a spurious conflict at worst); a MODSEQ that
    ///   came with no FLAGS is cleared, since nothing ties it to these flags;
    /// - a later MODSEQ-only row never moves a guard beside held FLAGS, and
    ///   is kept only while no FLAGS are held.
    pub(crate) fn merge(&mut self, later: Self) {
        match (later.flags, later.mod_seq) {
            (Some(flags), Some(mod_seq)) => {
                let held_newer = self.flags.is_some()
                    && self.mod_seq.is_some_and(|held| held.get() > mod_seq.get());
                if !held_newer {
                    self.flags = Some(flags);
                    self.mod_seq = Some(mod_seq);
                }
            }
            (Some(flags), None) => {
                if self.flags.is_none() {
                    self.mod_seq = None;
                }
                self.flags = Some(flags);
            }
            (None, Some(mod_seq)) => {
                if self.flags.is_none() {
                    self.mod_seq = Some(mod_seq);
                }
            }
            (None, None) => {}
        }
        if self.envelope.is_none() {
            self.envelope = later.envelope;
        }
        if self.body_structure.is_none() {
            self.body_structure = later.body_structure;
        }
        if self.rfc822_size.is_none() {
            self.rfc822_size = later.rfc822_size;
        }
        if self.internal_date.is_none() {
            self.internal_date = later.internal_date;
        }
        if self.save_date.is_none() {
            self.save_date = later.save_date;
        }
        if self.preview.is_none() {
            self.preview = later.preview;
        }
        if self.email_id.is_none() {
            self.email_id = later.email_id;
        }
        if self.thread_id.is_none() {
            self.thread_id = later.thread_id;
        }
        if self.gmail_msg_id.is_none() {
            self.gmail_msg_id = later.gmail_msg_id;
        }
        if self.gmail_thread_id.is_none() {
            self.gmail_thread_id = later.gmail_thread_id;
        }
        // Labels are mutable state like FLAGS: the later report is the fresher.
        if later.gmail_labels.is_some() {
            self.gmail_labels = later.gmail_labels;
        }
        for section in later.body_sections {
            if self
                .body_sections
                .iter()
                .any(|held| held.same_fetch_key(&section) && held.data.is_some())
            {
                continue;
            }
            self.body_sections
                .retain(|held| !held.same_fetch_key(&section));
            self.body_sections.push(section);
        }
        for (section, size) in later.binary_sizes {
            if self.binary_sizes.iter().any(|(held, _)| *held == section) {
                continue;
            }
            self.binary_sizes.push((section, size));
        }
        for section in later.binary_sections {
            if self.binary_sections.iter().any(|held| {
                held.section == section.section
                    && held.origin == section.origin
                    && held.data.is_some()
            }) {
                continue;
            }
            self.binary_sections
                .retain(|held| held.section != section.section || held.origin != section.origin);
            self.binary_sections.push(section);
        }
    }
}

/// A single fetched BINARY section (RFC 3516 Section 4.2).
///
/// Returned as `BINARY[section]<origin>` in FETCH responses.
/// The content has been decoded from its Content-Transfer-Encoding
/// (RFC 3516 Section 4.2).
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Default, Hash)]
pub struct BinarySection {
    /// The numeric section path (e.g. `[1, 2, 3]` for `BINARY[1.2.3]`).
    pub section: Vec<u32>,
    /// Byte offset if this was a partial fetch (`<origin>` per RFC 3516 Section 4.2).
    ///
    /// RFC 9051 Section 7.5.2 widens this from `number` (u32) to `number64` (u64)
    /// to support messages > 4 GiB.
    pub origin: Option<u64>,
    /// The decoded binary data, or `None` if the server returned NIL.
    pub data: Option<Bytes>,
}

/// A single fetched body section (RFC 3501 Section 6.4.5).
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Default, Hash)]
pub struct BodySection {
    /// The section specification (e.g. `"HEADER"`, `"1.2"`, `"TEXT"`).
    pub section: String,
    /// Byte offset if this was a partial fetch (`<origin.count>`).
    ///
    /// RFC 9051 Section 7.5.2 widens this from `number` (u32) to `number64` (u64)
    /// to support messages > 4 GiB.
    pub origin: Option<u64>,
    /// The raw body data, or `None` if the server returned NIL.
    pub data: Option<Bytes>,
}

/// Borrowed section identity. Wire spelling is retained because section syntax
/// may contain quoted header names; folding protocol case does not rewrite it.
/// Keep the existing decoder/encoder syntax boundary rather than introducing a
/// second restrictive parser here: raw extension operands remain supported.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SectionSpec<'a>(&'a str);

impl PartialEq for SectionSpec<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.0.eq_ignore_ascii_case(other.0)
    }
}

impl Eq for SectionSpec<'_> {}

impl BodySection {
    pub(crate) fn specification(&self) -> SectionSpec<'_> {
        SectionSpec(&self.section)
    }

    /// Partial chunks at different offsets are distinct observations. An
    /// enterprise user expects every fetched chunk to survive response merging.
    pub(crate) fn same_fetch_key(&self, other: &Self) -> bool {
        self.specification() == other.specification() && self.origin == other.origin
    }
}

/// FETCH item attributes the client can request
/// (RFC 3501 Section 6.4.5 / RFC 9051 Section 6.4.5).
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[allow(
    dead_code,
    reason = "The raw FETCH encoder supports attributes beyond account projections"
)]
pub enum FetchAttr {
    /// UID (RFC 3501 Section 2.3.1.1).
    Uid,
    /// FLAGS (RFC 3501 Section 2.3.2).
    Flags,
    /// ENVELOPE (RFC 3501 Section 7.4.2).
    Envelope,
    /// BODYSTRUCTURE (RFC 3501 Section 7.4.2).
    BodyStructure,
    /// RFC822.SIZE (RFC 3501 Section 7.4.2).
    Rfc822Size,
    /// INTERNALDATE (RFC 3501 Section 6.4.5 / RFC 9051 Section 6.4.5).
    InternalDate,
    /// RFC822  -  functionally equivalent to `BODY[]` (RFC 3501 Section 6.4.5).
    Rfc822,
    /// RFC822.HEADER  -  functionally equivalent to `BODY.PEEK[HEADER]` (RFC 3501 Section 6.4.5).
    Rfc822Header,
    /// RFC822.TEXT  -  functionally equivalent to `BODY[TEXT]` (RFC 3501 Section 6.4.5).
    Rfc822Text,
    /// `BODY.PEEK[section]<partial>` or `BODY[section]<partial>`
    /// (RFC 3501 Section 6.4.5 / RFC 9051 Section 6.4.5).
    ///
    /// RFC 9051 widens partial ranges from `number` to `number64` / `nz-number64`.
    BodySection {
        peek: bool,
        section: Option<String>,
        partial: Option<(u64, u64)>,
    },
    /// MODSEQ (RFC 7162 CONDSTORE Section 3.1.3).
    ModSeq,
    /// SAVEDATE (RFC 8514 Section 3).
    ///
    /// Returns the date-time the message was saved to the mailbox.
    /// Value is a quoted date-time string (same format as INTERNALDATE) or NIL.
    SaveDate,
    /// `BINARY[section]<partial>` or `BINARY.PEEK[section]<partial>`
    /// (RFC 3516 Section 4.5.1).
    ///
    /// Fetches the content of a MIME part, decoded from its
    /// Content-Transfer-Encoding. The section is a dot-separated list of
    /// part numbers (e.g. `[1, 2]` for section `1.2`).
    Binary {
        /// Whether to use `BINARY.PEEK` (no `\Seen` flag set) or `BINARY`.
        peek: bool,
        /// Numeric section path (e.g. `[1, 2, 3]`).
        section: Vec<u32>,
        /// Optional partial range `(offset, count)`.
        ///
        /// RFC 9051 widens partial ranges from `number` to `number64` / `nz-number64`.
        partial: Option<(u64, u64)>,
    },
    /// `BINARY.SIZE[section]` (RFC 3516 Section 4.5.2).
    ///
    /// Returns the decoded size in bytes of a MIME part.
    BinarySize {
        /// Numeric section path (e.g. `[1, 2, 3]`).
        section: Vec<u32>,
    },
    /// `PREVIEW` (RFC 8970 Section 3).
    ///
    /// Returns a short plaintext snippet of the message. The server generates
    /// the preview text from the message body.
    Preview,
    /// `PREVIEW (LAZY)` (RFC 8970 Section 3).
    ///
    /// Like `Preview`, but allows the server to return NIL if the preview
    /// is not yet computed, avoiding delays.
    PreviewLazy,
    /// `EMAILID` (RFC 8474 Section 4).
    ///
    /// Returns the server-assigned unique identifier for this message instance.
    EmailId,
    /// `THREADID` (RFC 8474 Section 4).
    ///
    /// Returns the server-assigned thread identifier, or NIL if no thread association.
    ThreadId,
    /// Gmail `X-GM-MSGID`.
    GmailMsgId,
    /// Gmail `X-GM-THRID`.
    GmailThreadId,
    /// Gmail `X-GM-LABELS`.
    GmailLabels,
}

impl FetchAttr {
    /// Serialize this attribute to its IMAP wire representation
    /// (RFC 3501 Section 6.4.5 / RFC 9051 Section 6.4.5).
    pub fn to_imap_string(&self) -> String {
        use std::fmt::Write;
        match self {
            Self::Uid => "UID".into(),
            Self::Flags => "FLAGS".into(),
            Self::Envelope => "ENVELOPE".into(),
            Self::BodyStructure => "BODYSTRUCTURE".into(),
            Self::Rfc822Size => "RFC822.SIZE".into(),
            Self::InternalDate => "INTERNALDATE".into(),
            Self::Rfc822 => "RFC822".into(),
            Self::Rfc822Header => "RFC822.HEADER".into(),
            Self::Rfc822Text => "RFC822.TEXT".into(),
            Self::BodySection {
                peek,
                section,
                partial,
            } => {
                // RFC 3501 Section 6.4.5: BODY[<section>]<<partial>>
                // or BODY.PEEK[<section>]<<partial>>.
                let mut s = if *peek {
                    "BODY.PEEK[".to_owned()
                } else {
                    "BODY[".to_owned()
                };
                if let Some(sec) = section {
                    s.push_str(sec);
                }
                s.push(']');
                if let Some((offset, count)) = partial {
                    // RFC 3501 Section 6.4.5: partial range <offset.count>.
                    let _ = write!(s, "<{offset}.{count}>");
                }
                s
            }
            Self::ModSeq => "MODSEQ".into(),
            Self::SaveDate => "SAVEDATE".into(),
            Self::Binary {
                peek,
                section,
                partial,
            } => {
                // RFC 3516 Section 4.5.1: BINARY[section]<partial>
                // or BINARY.PEEK[section]<partial>.
                let mut s = if *peek {
                    "BINARY.PEEK[".to_owned()
                } else {
                    "BINARY[".to_owned()
                };
                let sec_str: Vec<String> = section
                    .iter()
                    .map(std::string::ToString::to_string)
                    .collect();
                s.push_str(&sec_str.join("."));
                s.push(']');
                if let Some((offset, count)) = partial {
                    // RFC 3516 Section 4.5.1: partial range <offset.count>.
                    let _ = write!(s, "<{offset}.{count}>");
                }
                s
            }
            Self::BinarySize { section } => {
                // RFC 3516 Section 4.5.2: BINARY.SIZE[section].
                let sec_str: Vec<String> = section
                    .iter()
                    .map(std::string::ToString::to_string)
                    .collect();
                format!("BINARY.SIZE[{}]", sec_str.join("."))
            }
            Self::Preview => "PREVIEW".into(),
            Self::PreviewLazy => "PREVIEW (LAZY)".into(),
            Self::EmailId => "EMAILID".into(),
            Self::ThreadId => "THREADID".into(),
            Self::GmailMsgId => "X-GM-MSGID".into(),
            Self::GmailThreadId => "X-GM-THRID".into(),
            Self::GmailLabels => "X-GM-LABELS".into(),
        }
    }
}

/// Serialize a list of fetch attributes to the parenthesized IMAP wire format
/// (RFC 3501 Section 6.4.5 / RFC 9051 Section 6.4.5).
///
/// A single attribute is serialized without parentheses; multiple attributes
/// are joined with spaces inside parentheses.
pub(crate) fn format_fetch_attrs(attrs: &[FetchAttr]) -> String {
    if attrs.len() == 1 {
        attrs[0].to_imap_string()
    } else {
        let items: Vec<String> = attrs.iter().map(FetchAttr::to_imap_string).collect();
        format!("({})", items.join(" "))
    }
}

/// How flags should be modified in a STORE command
/// (RFC 3501 Section 6.4.6 / RFC 9051 Section 6.4.6).
///
/// RFC 3501 Section 6.4.6 defines:
/// `store-att-flags = (["+" / "-"] "FLAGS" [".SILENT"]) SP (flag-list / NIL)`
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[allow(
    dead_code,
    reason = "The raw STORE encoder also supports non-silent operations"
)]
pub enum StoreOperation {
    /// `+FLAGS`  -  add flags.
    Add,
    /// `-FLAGS`  -  remove flags.
    Remove,
    /// `FLAGS`  -  replace all flags.
    Replace,
    /// `+FLAGS.SILENT`  -  add flags, suppress implicit FETCH response
    /// (RFC 3501 Section 6.4.6).
    AddSilent,
    /// `-FLAGS.SILENT`  -  remove flags, suppress implicit FETCH response
    /// (RFC 3501 Section 6.4.6).
    RemoveSilent,
    /// `FLAGS.SILENT`  -  replace all flags, suppress implicit FETCH response
    /// (RFC 3501 Section 6.4.6).
    ReplaceSilent,
}

/// Result of a STORE or UID STORE command (RFC 3501 Section 6.4.6, RFC 7162 Section 3.1.3).
///
/// When UNCHANGEDSINCE is used (CONDSTORE), the server may return a
/// `[MODIFIED sequence-set]` response code indicating which messages failed
/// the precondition check (RFC 7162 Section 3.1.3). `STORE` uses message
/// sequence numbers, while `UID STORE` uses UIDs. This struct preserves that
/// information so callers can detect partial failures.
///
/// Its public visibility was questioned and kept: the raw connection surface
/// that produces it (`uid_store`) is crate-private, so no external consumer can
/// reach a call that returns one or needs to name the type. Nothing is leaked
/// by it being `pub`, and narrowing a published item is not a change to make on
/// a visibility audit's say-so.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Default, Hash)]
pub struct StoreResult {
    /// Implicit FETCH responses with updated flags (RFC 3501 Section 6.4.6).
    ///
    /// Empty when `.SILENT` operations are used.
    pub fetches: Vec<FetchResponse>,
    /// Completion status from the tagged response.
    ///
    /// Always `Ok` for a STORE sent without `UNCHANGEDSINCE` - a tagged
    /// `NO` there is a plain refusal and surfaces as `crate::error::ServerStatus::No`. A
    /// conditional STORE preserves tagged `NO` so callers can attribute a
    /// `[MODIFIED ...]` rejection to the named messages.
    pub status: super::response::StatusKind,
    /// Human-readable tagged completion text, including guarded refusals.
    pub text: String,
    /// Response code from the tagged response, if any.
    ///
    /// When UNCHANGEDSINCE is used, this will be `Some(ResponseCode::Modified(...))`
    /// for messages that failed the precondition (RFC 7162 Section 3.1.3).
    /// `None` when no response code was returned.
    pub code: Option<super::response::ResponseCode>,
}

/// A message to be appended via MULTIAPPEND (RFC 3502).
///
/// Each message carries its own flags, optional internal date, and raw message data.
/// Multiple `AppendMessage` values are sent in a single APPEND command per
/// RFC 3502 Section 3.
#[non_exhaustive]
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct AppendMessage {
    /// Flags to set on the appended message (RFC 3501 Section 6.3.11).
    pub flags: Vec<Flag>,
    /// Optional INTERNALDATE in IMAP date-time format (RFC 3501 Section 6.3.11).
    pub date: Option<String>,
    /// Raw RFC 5322 message data.
    ///
    /// Held as [`bytes::Bytes`] so the driver can put the body on the wire
    /// by reference: the same allocation travels from the caller through the
    /// driver channel to the socket writes without being copied.
    pub data: bytes::Bytes,
}

impl AppendMessage {
    /// Create an append message with only the raw data (RFC 3501 Section 6.3.11).
    ///
    /// Flags default to empty and date defaults to `None`. A `Vec<u8>` or
    /// `String` is taken over without copying; a `Bytes` is shared.
    pub fn new(data: impl Into<bytes::Bytes>) -> Self {
        Self {
            flags: Vec::new(),
            date: None,
            data: data.into(),
        }
    }
}

/// Prints the body's length, never its content. APPEND is an ordinary
/// `Command`, and the driver traces commands with `?cmd`: a derived `Debug`
/// would put whole messages into logs.
impl std::fmt::Debug for AppendMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppendMessage")
            .field("flags", &self.flags)
            .field("date", &self.date)
            .field("data_len", &self.data.len())
            .finish()
    }
}

#[cfg(test)]
#[path = "fetch_tests.rs"]
mod tests;

/// Preserve typed attributes until encoding. Raw operands remain available for
/// extension FETCH grammar that the built-in attribute enum cannot express.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum FetchItems {
    Attributes(Vec<FetchAttr>),
    Raw(String),
}
impl FetchItems {
    pub(crate) fn wire(&self) -> std::borrow::Cow<'_, str> {
        match self {
            Self::Attributes(attrs) => format_fetch_attrs(attrs).into(),
            Self::Raw(text) => text.as_str().into(),
        }
    }
}
impl From<Vec<FetchAttr>> for FetchItems {
    fn from(attrs: Vec<FetchAttr>) -> Self {
        Self::Attributes(attrs)
    }
}
impl From<String> for FetchItems {
    fn from(text: String) -> Self {
        Self::Raw(text)
    }
}
impl From<&str> for FetchItems {
    fn from(text: &str) -> Self {
        Self::Raw(text.to_owned())
    }
}

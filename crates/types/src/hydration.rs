//! Thread and message hydration shapes.
//!
//! `thread_hydrate` and `message_hydrate` are the typed read-side
//! primitives consumers call when they already know which messages
//! they want and want the parsed shape rather than raw MIME bytes.
//! Distinct from `get_stream` (which is the streaming, projection-
//! driven engine read path) - the hydration primitives are
//! one-shot, request-response, and shaped for a UI consumer.

use std::time::SystemTime;

use bytes::Bytes;

use crate::blob::BlobHandle;
use crate::compose::Address;
use crate::cursor::MembershipScope;
use crate::ids::{ObjectId, ThreadId};

/// Message importance, the uniform representation of the
/// single-valued/exclusive priority bit that Graph (`importance`),
/// JMAP (`$important`-adjacent keywords), and IMAP (no native field)
/// each express differently. Exclusive by construction: a message has
/// exactly one importance at a time, which is the whole point - it is
/// why a consumer must never expand one importance change into two
/// intents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Importance {
    Low,
    Normal,
    High,
}

/// Parsed-message projection selector for `Account::message_hydrate`.
///
/// This always returns a `Message`. `crate::Projection` instead selects
/// flags, inventory metadata or MIME bytes from `Account::get_stream`;
/// sharing a selector would admit requests with no parsed-message meaning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum HydrationProjection {
    /// Headers + memberships only. Cheapest projection.
    Headers,
    /// Headers + N bytes of preview text.
    Preview(usize),
    /// All parts decoded, no attachment bytes.
    Full,
    /// `Full` plus inline-attachment bytes.
    FullWithBlobs,
}

/// Where a hydrated attachment's content is available.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum AttachmentSource {
    /// A provider-owned object that can be fetched through `Account::open_blob`.
    Blob(BlobHandle),
    /// Decoded bytes already carried in the hydration response.
    Inline(Bytes),
    /// Metadata only; this provider cannot offer an openable blob.
    None,
}

/// One user-facing inbound message attachment.
#[derive(Debug, Clone)]
pub struct MessageAttachment {
    pub filename: Option<String>,
    // Preserve the declared wire media type. parse_content_type is a tolerant
    // inbound parser: malformed input becomes text/plain, which would silently
    // change an outbound declaration or hide inbound evidence.
    pub content_type: Option<String>,
    pub content_id: Option<String>,
    pub inline: bool,
    pub size: Option<u64>,
    pub source: AttachmentSource,
    pub truncated: bool,
}

/// A reference to one stored part occurrence of a draft, for removing it with
/// [`crate::DraftEdit::remove_parts`].
///
/// It names an occurrence, never content: two parts with identical bytes are
/// two references. It is bound to the exact stored version of the draft it
/// was read from (the provider's message id, its part id, and a witness of
/// that part's blob and header fields), so after any save that replaces the
/// draft a fresh read is needed, and a reference that no longer names the
/// same stored part makes the whole edit refuse rather than remove a
/// different one. Valid only with the account that returned it, like the
/// draft handle itself. Opaque to consumers; constructed by protocol crates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentPart {
    message: ObjectId,
    part: String,
    blob: String,
    headers: Vec<(String, String)>,
}

impl AttachmentPart {
    /// For protocol crates: the message the part belongs to, the provider's
    /// part id, and the witness (the part's blob id and its header fields
    /// in order, as the provider reports them).
    pub fn new(
        message: ObjectId,
        part: String,
        blob: String,
        headers: Vec<(String, String)>,
    ) -> Self {
        Self {
            message,
            part,
            blob,
            headers,
        }
    }

    /// The message the part belongs to.
    pub fn message(&self) -> &ObjectId {
        &self.message
    }

    /// Set the message id, for a protocol crate that qualifies hydrated ids
    /// after building the reference.
    pub fn set_message(&mut self, message: ObjectId) {
        self.message = message;
    }

    /// The provider's part id.
    pub fn part(&self) -> &str {
        &self.part
    }

    /// The witnessed blob id.
    pub fn blob(&self) -> &str {
        &self.blob
    }

    /// The witnessed header fields, in order.
    pub fn headers(&self) -> &[(String, String)] {
        &self.headers
    }
}

/// One stored part of a draft that `draft_update` can remove by reference:
/// an attachment or a named inline resource (a Content-ID or
/// Content-Location the HTML may load). Listed separately from
/// [`Message::attachments`], which keeps its reader meaning; every field
/// here describes the same stored part the reference names.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct DraftPart {
    pub part: AttachmentPart,
    pub filename: Option<String>,
    pub content_type: Option<String>,
    /// Bare Content-ID, no angle brackets.
    pub content_id: Option<String>,
    pub content_location: Option<String>,
    pub size: Option<u64>,
    pub source: AttachmentSource,
}

impl DraftPart {
    /// For protocol crates.
    pub fn new(part: AttachmentPart, source: AttachmentSource) -> Self {
        Self {
            part,
            filename: None,
            content_type: None,
            content_id: None,
            content_location: None,
            size: None,
            source,
        }
    }
}

/// One hydrated message returned by `message_hydrate` or sitting
/// inside a `ThreadHydration`.
///
/// `mutation::HydratedObject` carries flags, inventory metadata or MIME
/// bytes for bulk reads. `Message` carries parsed content. Both use the
/// inventory membership vocabulary so opening a message preserves its
/// folder/label identity and shared ownership in the user's mailbox view.
///
/// Not `#[non_exhaustive]` because protocol Account impls construct
/// `Message` directly.
#[derive(Debug, Clone)]
pub struct Message {
    pub id: ObjectId,
    pub thread_id: Option<ThreadId>,
    pub from: Vec<Address>,
    pub to: Vec<Address>,
    pub cc: Vec<Address>,
    pub bcc: Vec<Address>,
    pub reply_to: Vec<Address>,
    pub subject: Option<String>,
    pub date: Option<SystemTime>,
    /// Placement and ownership, in the same vocabulary and namespace as
    /// `crate::InventoryEntry::memberships`.
    pub memberships: Vec<MembershipScope>,
    /// Keywords / flags currently set on the message.
    pub flags: crate::FlagSet,
    /// Message importance. The uniform, exclusive importance bit:
    /// Graph maps its `low|normal|high` wire field; JMAP/IMAP map the
    /// `$important` keyword (present -> `High`, absent -> `Normal`);
    /// Gmail has no importance field and is always `Normal`.
    pub importance: Importance,
    /// Plain-text body. `None` when not requested by the projection
    /// or when the message has no text/plain part.
    pub body_text: Option<String>,
    /// HTML body. `None` when not requested or when the message has
    /// no text/html part.
    pub body_html: Option<String>,
    /// Decoded attachment metadata and, where available, content source.
    pub attachments: Vec<MessageAttachment>,
    /// The stored parts of a draft that `draft_update` can remove by
    /// reference. Empty when the message is not a draft, the projection
    /// carries no body, the provider has no part-level removal (only JMAP
    /// has one), or the draft's structure is not one its editor can change:
    /// empty means no removable occurrence was established.
    pub draft_parts: Vec<DraftPart>,
    /// Total size in bytes when the protocol exposes it.
    pub size_bytes: Option<u64>,
    /// In-Reply-To header value.
    pub in_reply_to: Option<String>,
    /// References header values.
    pub references: Vec<String>,
    /// Body or attachment content is known to be incomplete.
    pub incomplete: bool,
}

/// Full thread hydration result. Lists every message in the thread
/// in delivery order plus the thread-level identifier the consumer
/// can pass back to `move_thread` / `delete_thread`.
///
/// Not `#[non_exhaustive]` because protocol Account impls construct
/// `ThreadHydration` directly.
#[derive(Debug, Clone)]
pub struct ThreadHydration {
    pub id: ThreadId,
    pub messages: Vec<Message>,
}

//! Mail composition: send, attachments, drafts.
//!
//! `SendRequest` is the top-level shape `send_message` accepts.
//! `DraftPatch` is the partial-update shape used by the draft
//! lifecycle. `AttachmentHandle` and `DraftHandle` are opaque
//! provider-minted ids returned by their respective primitives.

use bytes::Bytes;

use crate::ids::{ObjectId, PrincipalId};

/// Classify a rejected send-as route using the negotiated capability flag.
///
/// An Outlook user should be asked to fix the mailbox only when send-as is
/// available. An absent feature is Unsupported, and never falls back to the
/// authenticated user's mailbox. Providers retain routing and refusal order.
#[must_use]
pub fn classify_send_as_rejection(
    available: bool,
    protocol: crate::Protocol,
    detail: crate::DiagnosticText,
) -> crate::AccountError {
    use crate::{
        AccountError, AccountErrorBuilder, AccountOperation, PrimaryCause, RequestCause,
        UnsupportedReason,
    };

    if !available {
        return AccountError::unsupported(AccountOperation::Send, protocol)
            .into_builder()
            .unsupported_reason(UnsupportedReason::SendAsUnavailable)
            .text(detail)
            .try_build()
            .expect("valid send-as refusal");
    }
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::InvalidArgument {
        field: Some("send_as.mailbox"),
        message: Some(detail),
    }))
    .operation(AccountOperation::Send)
    .protocol(protocol)
    .try_build()
    .expect("valid send-as rejection")
}

/// Opaque handle to a server-side uploaded attachment.
///
/// `attachment_upload` returns one of these; subsequent
/// `draft_update` calls reference attachments by handle rather than
/// re-uploading the bytes. The handle is protocol-owned bytes;
/// consumers treat it as opaque.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AttachmentHandle(pub String);

/// Opaque handle to a server-side draft.
///
/// `draft_create` returns one when the server identifies the draft (see
/// [`crate::Created`]); `draft_update`, `draft_discard`, and
/// `draft_send` accept one. Distinct from `ObjectId` so the type
/// system catches mix-ups between "this is a draft handle" and "this
/// is a message id"; deliberately no conversion into `ObjectId`, so a
/// draft handle cannot reach a message door.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DraftHandle(pub String);

/// Opaque, provider-minted handle to a pending scheduled send: what
/// [`SubmissionRef::Scheduled`] carries and the only key
/// `cancel_scheduled_send` and `reschedule_send` accept. Not an
/// `ObjectId` and not convertible to one: on JMAP it names an
/// EmailSubmission, on Graph an owner-qualified deferred draft, neither of
/// which the message doors address.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ScheduledSendHandle(pub String);

/// Opaque token for a submission that names no object this
/// account can address. Comparable and persistable, never an `ObjectId`.
/// What it correlates with is provider-specific: IMAP's
/// `imapmsgid1:<Message-ID>` carries a `Message-ID` the submitted bytes hold
/// (a relay may still add or replace it), and its `imaplocal1:` token, for a
/// raw message or DKIM-signed draft that carried none, is unique to the send
/// and matches nothing; Graph's is
/// the pre-send draft id, which is not guaranteed to match anything sync
/// later reports for the Sent copy; JMAP's is the id of an Email the response
/// proved gone, or, for an acknowledged submission whose Email the server
/// never named, `jmap-submission:` and the owner-qualified EmailSubmission id
/// (`jmap-local:` and a locally generated value when the submission was not
/// named either); Gmail generates a local token when the response id is empty.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CorrelationToken(pub String);

/// Evidence returned by a scheduled-send cancellation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CancelSendReceipt {
    /// The provider confirmed withdrawal. Draft placement has its own evidence.
    Withdrawn(DraftRestoration),
    /// The provider acknowledged a message operation without confirming queue withdrawal.
    WithdrawalUnconfirmed,
}

/// What cancellation established about the editable draft.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DraftRestoration {
    /// The provider confirmed the return to Drafts.
    Restored,
    /// The provider confirmed the Email is gone.
    Gone,
    /// The provider refused the restoration.
    Refused,
    /// Restoration could not be confirmed.
    Unconfirmed,
    /// No restoration was attempted.
    NotAttempted,
}

/// What a send's [`SendReceipt::id`] identifies. Each identity has its own
/// type and nothing converts between them, so a scheduled-send handle cannot
/// be handed to a message door, nor a correlation token decoded as a message.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SubmissionRef {
    /// The submitted message, addressable through the message doors (no
    /// promise the lookup succeeds later). Where it sits is what
    /// [`SendReceipt::sent_copy`] reports: JMAP's submitted Email may remain
    /// in Drafts when the Sent move was refused. Gmail's sent message, JMAP's
    /// submitted Email unless the response established it is gone, IMAP's
    /// APPENDUID-identified Sent copy.
    Message(ObjectId),
    /// A pending scheduled send (JMAP, Graph).
    Scheduled(ScheduledSendHandle),
    /// A scheduled send the server accepted without naming it, so there is
    /// no handle to cancel or reschedule it through: JMAP's acknowledged
    /// `EmailSubmission` create with no usable id. The message is queued and
    /// will go out; an enterprise user expects to see it as scheduled, not
    /// as a failed send that invites a duplicate. The token correlates only;
    /// `scheduled_sends_list` may surface the pending send with a handle.
    ScheduledUnidentified(CorrelationToken),
    /// No addressable object: IMAP without an APPENDUID-identified Sent copy,
    /// Graph's immediate sends, JMAP's Email once its `save_to_sent = false`
    /// destroy applied or the server answered it `notFound`, JMAP's
    /// acknowledged immediate sends whose Email the server never named, and Gmail's
    /// acknowledged sends with an empty message id.
    Correlation(CorrelationToken),
}

/// One pending scheduled send, as `Account::scheduled_sends_list` reports it.
///
/// Pending means the provider has not reported the send as delivered or
/// withdrawn (JMAP `undoStatus: pending`, which RFC 8621 defines as "may be
/// possible to cancel"), not that its release time lies ahead nor that a
/// cancel will succeed: a send due a moment ago, or an immediate send the
/// relay is still handing off, is listed, and its cancel may be refused. A
/// consumer never hides a send the user might still stop; `send_at` tells
/// a scheduled send from one already due.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScheduledSend {
    /// The handle `cancel_scheduled_send` and `reschedule_send` accept,
    /// owner-qualified like every handle the account mints.
    pub handle: ScheduledSendHandle,
    /// The message the provider reports the send was made from. It is the
    /// provider's reference, not a promise the message can be opened: it may
    /// name a message since destroyed (by another client, or a JMAP schedule
    /// queued with no Sent copy before such schedules kept their message) or
    /// one this account cannot read. `None` when the provider names
    /// none.
    pub message: Option<ObjectId>,
    /// When the send is due, at the precision the provider reports (whole
    /// seconds on JMAP). `None` when the provider gives no release time.
    pub send_at: Option<std::time::SystemTime>,
}

impl ScheduledSend {
    #[must_use]
    pub fn new(
        handle: ScheduledSendHandle,
        message: Option<ObjectId>,
        send_at: Option<std::time::SystemTime>,
    ) -> Self {
        Self {
            handle,
            message,
            send_at,
        }
    }
}

/// A single named recipient. `name` is `None` when only the address
/// was supplied; consumers render `name <address>` when both are
/// present and `<address>` when only the address is.
///
/// Not `#[non_exhaustive]` so both consumers (`SendRequest` /
/// `DraftPatch` builders) and protocol Account impls (returning
/// `Identity::reply_to`) can construct it freely.
#[derive(Debug, Clone)]
pub struct Address {
    pub name: Option<String>,
    pub address: String,
}

impl Address {
    /// Convenience constructor for an address-only entry.
    #[must_use]
    pub fn bare(address: impl Into<String>) -> Self {
        Self {
            name: None,
            address: address.into(),
        }
    }

    /// Convenience constructor for a named entry.
    #[must_use]
    pub fn named(name: impl Into<String>, address: impl Into<String>) -> Self {
        Self {
            name: Some(name.into()),
            address: address.into(),
        }
    }
}

/// In-band attachment for `SendRequest` / `DraftPatch`. For larger
/// payloads use `attachment_upload` and reference by
/// `AttachmentHandle` instead.
///
/// Not `#[non_exhaustive]` because consumers construct it on the
/// send / draft request side.
#[derive(Debug, Clone)]
pub struct AttachmentInline {
    /// Filename presented in the MIME `Content-Disposition`.
    pub filename: String,
    // Preserve the declared wire media type. parse_content_type is a tolerant
    // inbound parser: malformed input becomes text/plain, which would silently
    // change an outbound declaration or hide inbound evidence.
    /// Content-Type.
    pub mime: String,
    /// Raw payload bytes.
    pub data: Bytes,
    /// Whether the consumer wants `Content-Disposition: inline`
    /// (preview-in-body) rather than `attachment`.
    pub inline: bool,
    /// `Content-ID` (without angle brackets) to stamp on the rendered
    /// MIME part. `Some(cid)` makes a `cid:<cid>` reference in the HTML
    /// body resolve to this part, so an inline image survives the send;
    /// `None` emits no `Content-ID` header. The renderer wraps the value
    /// in angle brackets (`Content-ID: <cid>`) per RFC 2045 §7.
    pub content_id: Option<String>,
}

/// Send-as / send-on-behalf-of identity for a shared or delegate
/// mailbox. `None` on `SendRequest::send_as` is an ordinary personal
/// send. Distinct from `SendRequest::from` (the author/From *header*):
/// `send_as` selects the *sending mailbox / API path*, which on some
/// providers (Microsoft Graph) is a routing dimension separate from
/// the From header. Gated by `PimMethodSupport.send_as`; a request
/// carrying `Some(..)` is never silently sent from the authenticated
/// user's own mailbox. See `SendRequest::send_as` for how a rejection
/// is classified on each branch of that flag.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SendAs {
    /// Send **as** the shared mailbox: the mailbox is both the author
    /// (`From`) and the sender. The authenticated user must hold
    /// Send-As rights on it; the recipient sees only the shared
    /// mailbox. `As` *forces* `from` to the mailbox - any
    /// `SendRequest::from` the consumer set is overridden, because the
    /// whole contract of `As` is "the recipient sees only the shared
    /// mailbox." A consumer that wants `from` to diverge from the
    /// sending mailbox wants `OnBehalfOf`, not `As`.
    As(PrincipalId),
    /// Send **on behalf of** the shared mailbox: when the consumer does not
    /// supply `from`, the mailbox is the author (`From`); the authenticated
    /// user is the sender (`Sender`). A provider may preserve an explicit
    /// consumer `from`. The recipient sees "user on behalf of mailbox".
    OnBehalfOf(PrincipalId),
}

impl SendAs {
    /// The shared mailbox identity, regardless of mode - the
    /// `/users/{id}` routing key.
    #[must_use]
    pub fn mailbox(&self) -> &PrincipalId {
        match self {
            Self::As(m) | Self::OnBehalfOf(m) => m,
        }
    }
}

/// Top-level shape `Account::send_message` accepts.
///
/// `identity` selects which sending identity to attach (relevant for
/// accounts with multiple `Identity` rows from `identities_list`).
/// Most fields are `Option` so a minimal send can omit reply-to,
/// cc, bcc, in-reply-to, etc. without nesting one builder inside
/// another.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct SendRequest {
    /// Sending identity. `None` selects the account's default.
    pub identity: Option<IdentityId>,
    /// From line. `None` uses the identity's address.
    pub from: Option<Address>,
    /// To recipients. At least one of `to`, `cc`, or `bcc` must be
    /// non-empty for the protocol to accept the send; this is
    /// checked by `validate_recipients` at the protocol boundary.
    pub to: Vec<Address>,
    pub cc: Vec<Address>,
    pub bcc: Vec<Address>,
    /// Reply-To header.
    pub reply_to: Vec<Address>,
    /// Subject line.
    pub subject: Option<String>,
    /// Plain-text body. Mutually permissive with `body_html`;
    /// providing both produces a multipart/alternative.
    pub body_text: Option<String>,
    /// HTML body.
    pub body_html: Option<String>,
    /// In-line attachments.
    pub attachments_inline: Vec<AttachmentInline>,
    /// Pre-uploaded attachment handles (from `attachment_upload`).
    pub attachments_uploaded: Vec<AttachmentHandle>,
    /// In-Reply-To and References headers (for threading).
    pub in_reply_to: Option<String>,
    pub references: Vec<String>,
    /// Whether the server should append the sent message to the
    /// Sent folder. `None` leaves the choice to the protocol's
    /// default. JMAP uses the on-success update or destroy on
    /// `EmailSubmission/set`. IMAP uses the configured `bifrost-smtp`
    /// transport plus an APPEND when filing a copy.
    ///
    /// Provider limit: Gmail and Graph file the copy on the server even when
    /// this is `Some(false)`. A successful send reports
    /// [`SentCopy::ProviderManaged`] so callers can expect the copy in Sent.
    pub save_to_sent: Option<bool>,
    /// Requested server-side send time. `None` sends immediately.
    /// `Some(t)` requests delayed delivery where the provider supports
    /// it (`capabilities().pim_methods.scheduled_send`); on providers
    /// that do not, a `Some(t)` request is rejected with
    /// `Unsupported(Send)` rather than silently sent now. `t` is an
    /// absolute wall-clock instant; the provider boundary validates it
    /// is in the future and within the provider's max-delay window.
    ///
    /// On JMAP, `Some(t)` together with `save_to_sent = Some(false)` keeps
    /// the message on the server, held in Drafts as a non-draft, until the
    /// send resolves, so the schedule can be cancelled and rescheduled like
    /// any other. A cancel returns it to Drafts as an editable draft; once
    /// the send is seen to have gone out (`scheduled_sends_list` checks), it
    /// is removed, so no Sent copy remains. A schedule whose message another
    /// client removed is still cancellable but not reschedulable
    /// (`Unsupported(RescheduleSend)`).
    pub scheduled: Option<std::time::SystemTime>,
    /// Send-as / send-on-behalf-of a shared or delegate mailbox.
    /// `None` is an ordinary personal send. See `SendAs`.
    ///
    /// This is the governing statement of how a `Some(..)` request that
    /// cannot be honored is classified. `capabilities().pim_methods.send_as`
    /// decides which of two answers the consumer gets, and the two mean
    /// different things:
    ///
    /// - `send_as == false`: the feature is absent, so `Unsupported(Send)` is
    ///   the only honest answer, and remediation is to reconfigure the account
    ///   or the provider so the feature exists. Why it is absent differs, and
    ///   the flag is what unifies them: imap and google hold no mailbox routing
    ///   table at all; graph holds an EMPTY shared-client map; jmap may hold a
    ///   populated foreign routing table while no entry in it advertises
    ///   submission, so it has ids and still has no route. In every case
    ///   answering `Request(Malformed)` would tell the consumer to correct an
    ///   argument when no argument could have worked.
    /// - `send_as == true` (graph with at least one shared mailbox
    ///   configured; jmap with a seeded, submission-capable foreign
    ///   account): the feature is present, so naming a mailbox the account
    ///   does not hold is a bad argument, not a missing capability. It is
    ///   rejected `Request(Malformed)` with `RequestCause::InvalidArgument`
    ///   carrying `field: Some("send_as.mailbox")`, which a UI can use to
    ///   point at the offending input. Remediation is to correct the
    ///   request. JMAP still answers `Unsupported(Send)` for its genuine
    ///   capability gaps on this path: a known account that does not
    ///   advertise submission, and a scheduled foreign send.
    ///
    /// Both kinds are terminal (`ClientBug` and `Unsupported` respectively),
    /// so nothing retries either; the distinction exists to tell the
    /// consumer whether to fix the request or reconfigure the feature.
    /// A `Some(..)` request is never silently downgraded to a personal send.
    ///
    /// Every backend that can reach this contract asserts it against its OWN
    /// flag, in `capability_contract_tests.rs`, so an implementation that
    /// drifts from this paragraph fails rather than agreeing with a local copy
    /// of the rule. That test found graph and jmap both answering
    /// `Request(Malformed)` while advertising `send_as == false`.
    pub send_as: Option<SendAs>,
    /// Request a read receipt (message disposition notification) for this
    /// send. `true` makes each provider ask the recipient's MUA to confirm
    /// the message was displayed: the SMTP/JMAP/IMAP/Gmail assemblers emit
    /// a `Disposition-Notification-To` header (RFC 8098) targeting the
    /// resolved `from` address, and Graph sets `isReadReceiptRequested`.
    /// Defaults to `false` so existing callers are unaffected. Whether the
    /// recipient honors the request is out of the sender's control on every
    /// provider.
    pub request_read_receipt: bool,
    /// The message's origination date (RFC 5322 section 3.6.1): the instant
    /// the user committed the send. `None` stamps the moment of submission.
    ///
    /// An offline outbox captures this when the user presses Send, persists
    /// it across the delay and every retry, and passes it here, so a message
    /// that leaves hours later still carries the time it was sent from the
    /// user's point of view - what Outlook does for a message queued
    /// offline. It is independent of `scheduled`: a delayed send keeps the
    /// commit time as its `Date`, and the delivery time is the schedule's.
    ///
    /// Written into the `Date` header where
    /// `capabilities().pim_methods.origination_date` is `true` (IMAP and
    /// Gmail through the shared renderer, JMAP as `Email.sentAt`). Graph's
    /// structured send has no writable date: Exchange stamps the submit
    /// time, the field is ignored there, and the flag is `false`. A send is
    /// never refused over it, since the message goes out either way. The flag
    /// describes this field; `Account::draft_send`'s own instant is applied
    /// per provider as that method documents (JMAP cannot restamp a stored
    /// draft and leaves its Date as stored).
    ///
    /// Rendered in UTC, floored to whole seconds. An instant whose UTC year
    /// lies outside `1900..=9999`, or that the date library cannot
    /// represent, is refused `Request(Malformed)` with an `InvalidArgument`
    /// cause naming `origination_date` before any provider I/O; see
    /// [`SendRequest::resolve_origination_date`].
    pub origination_date: Option<std::time::SystemTime>,
    /// A caller-chosen `Message-ID` for the message, with or without its
    /// angle brackets. `None` lets the send path mint one.
    ///
    /// This gives a consumer that journals each send a stable identity for
    /// the message before it leaves. After an ambiguous ending
    /// (`RecoveryClass::Reconcile`), a later run can look for exactly that
    /// message instead of asking the user. A match (in Sent, or wherever the
    /// provider files it) is positive evidence that the message went out. No
    /// match is never proof that it did not: after an unclear submission no
    /// Sent copy is filed, and a relay may still replace the id.
    ///
    /// Written verbatim where `capabilities().pim_methods.caller_message_id`
    /// is `true`: IMAP through the shared renderer (the receipt's
    /// `imapmsgid1:` correlation then carries it), JMAP as
    /// `Email.messageId`. Where it is `false`, a `Some(..)` request is
    /// refused as `Unsupported(Send)` before any provider I/O. Silently
    /// sending under a different id would leave the journal pointing at a
    /// message that does not exist.
    ///
    /// Validated by [`crate::message_id::validate_message_id`] before any
    /// provider I/O. It accepts one `left@right` id holding no whitespace,
    /// control character, or `<>()"\` inside its brackets. A bad id is
    /// refused as `Request(Malformed)`, with an `InvalidArgument` cause
    /// naming `message_id`. The caller owns the id's uniqueness. Reusing
    /// one across distinct messages merges them in every reader's
    /// threading.
    pub message_id: Option<String>,
}

impl SendRequest {
    /// The `Date` instant a send path that honors
    /// [`SendRequest::origination_date`] writes: the requested instant
    /// floored to its UTC second, or the current second when `None`.
    ///
    /// Run before any side effect, so a bad instant leaves nothing behind.
    ///
    /// # Errors
    ///
    /// `Request(Malformed)`, with an `InvalidArgument` cause whose
    /// `field` is `Some("origination_date")`,
    /// when the instant is not representable or its UTC year lies outside
    /// the RFC 5322 range `1900..=9999`.
    pub fn resolve_origination_date(
        &self,
        protocol: crate::Protocol,
    ) -> Result<jiff::Timestamp, crate::AccountError> {
        self.origination_date.map_or_else(
            || Ok(floor_to_second(jiff::Timestamp::now())),
            |at| validate_origination_date(at, protocol, crate::AccountOperation::Send),
        )
    }

    /// Refuse a caller-chosen [`SendRequest::message_id`] on a provider whose
    /// `pim_methods.caller_message_id` is `false`, before any provider I/O.
    /// A `None` id passes.
    ///
    /// # Errors
    ///
    /// `Unsupported(Send)` when `message_id` is `Some`: the provider would
    /// send under an id of its own, and a journal holding the requested one
    /// would match nothing.
    pub fn refuse_caller_message_id(
        &self,
        protocol: crate::Protocol,
    ) -> Result<(), crate::AccountError> {
        let refuse = || {
            crate::AccountError::unsupported(crate::AccountOperation::Send, protocol)
                .into_builder()
                .text(crate::DiagnosticText::user_safe(
                    "this provider cannot send under a caller-chosen Message-ID",
                ))
                .try_build()
                .expect("valid Message-ID refusal")
        };
        self.message_id.as_ref().map_or(Ok(()), |_| Err(refuse()))
    }

    /// Reject a send with no To, Cc or Bcc recipients before provider I/O,
    /// retaining the calling protocol on the local refusal.
    pub fn validate_recipients(
        &self,
        protocol: crate::Protocol,
    ) -> Result<(), crate::AccountError> {
        validate_send_recipients(&self.to, &self.cc, &self.bcc, protocol)
    }
}

/// Validate and floor an explicit origination instant before provider I/O.
///
/// # Errors
///
/// Returns `Request(Malformed)` (an `InvalidArgument` cause) for an instant outside the RFC 5322
/// year range `1900..=9999` or an unrepresentable timestamp.
pub fn validate_origination_date(
    at: std::time::SystemTime,
    protocol: crate::Protocol,
    operation: crate::AccountOperation,
) -> Result<jiff::Timestamp, crate::AccountError> {
    let reject = || {
        crate::AccountErrorBuilder::new(crate::PrimaryCause::Request(
            crate::RequestCause::InvalidArgument {
                field: Some("origination_date"),
                message: Some(crate::DiagnosticText::user_safe(
                    "origination date must fall in the years 1900 to 9999",
                )),
            },
        ))
        .operation(operation)
        .protocol(protocol)
        .try_build()
        .expect("valid origination-date rejection")
    };
    let at = jiff::Timestamp::try_from(at).map_err(|_| reject())?;
    let at = floor_to_second(at);
    let year = at.to_zoned_datetime(jiff::tz::TimeZone::UTC).year();
    if !(1900..=9999).contains(&year) {
        return Err(reject());
    }
    Ok(at)
}

/// Floor to the containing whole second. `as_second` truncates toward the
/// epoch, which would move a pre-epoch instant forward a second.
fn floor_to_second(at: jiff::Timestamp) -> jiff::Timestamp {
    let mut seconds = at.as_second();
    if at.subsec_nanosecond() < 0 {
        seconds -= 1;
    }
    jiff::Timestamp::from_second(seconds).expect("a floored in-range second stays in range")
}

/// Validate resolved recipient lists. Draft patches must first be applied to
/// their stored draft: an omitted patch field does not mean an empty list.
pub fn validate_send_recipients(
    to: &[Address],
    cc: &[Address],
    bcc: &[Address],
    protocol: crate::Protocol,
) -> Result<(), crate::AccountError> {
    use crate::error::{
        AccountErrorBuilder, AccountOperation, DiagnosticText, PrimaryCause, RequestCause,
    };
    // The builder is given a fixed, valid classification; try_build cannot fail.
    #[allow(clippy::unwrap_in_result)]
    if to.is_empty() && cc.is_empty() && bcc.is_empty() {
        return Err(
            AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
                detail: DiagnosticText::user_safe("send requires at least one recipient"),
            }))
            .operation(AccountOperation::Send)
            .protocol(protocol)
            .try_build()
            .expect("valid account error classification"),
        );
    }
    Ok(())
}

/// Validate a requested scheduled-send instant at the provider
/// boundary. Shared so the past-instant and over-window rules are
/// identical across every native provider.
///
/// - `at <= now()` (past or present instant) -> `Request(Malformed)`.
/// - `at - now() > max_window` (when `max_window` is `Some`) ->
///   `Request(Malformed)`. Providers with no documented hard cap pass
///   `None` and rely on server rejection.
///
/// Returns `Ok(())` for a valid future instant inside the window.
///
/// # Errors
///
/// Returns `Request(Malformed)` when `at` is not strictly in the
/// future, or when it exceeds `max_window` past now.
pub fn validate_scheduled(
    at: std::time::SystemTime,
    max_window: Option<std::time::Duration>,
) -> Result<(), crate::error::AccountError> {
    use crate::error::{AccountErrorBuilder, DiagnosticText, PrimaryCause, RequestCause};

    let now = std::time::SystemTime::now();
    let malformed = |detail: &'static str| {
        AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
            detail: DiagnosticText::user_safe(detail),
        }))
        .operation(crate::error::AccountOperation::Send)
        .try_build()
        .expect("valid account error classification")
    };

    let delta = match at.duration_since(now) {
        // Strictly-future requirement: `Ok(0)` (exactly now) and the
        // `Err` arm (at < now) are both rejected as past instants.
        Ok(d) if !d.is_zero() => d,
        _ => return Err(malformed("Scheduled send time must be in the future.")),
    };

    if let Some(window) = max_window
        && delta > window
    {
        return Err(malformed(
            "Scheduled send time exceeds the provider's maximum delay window.",
        ));
    }

    Ok(())
}

/// Partial-update shape used by `draft_create` and `draft_update`.
///
/// Every field is `Option`-shaped so a `draft_update` can change
/// just the body and leave the recipient list alone. Empty `Vec`s
/// in the optional collection fields (e.g. `to: Some(vec![])`)
/// explicitly clear the collection; `None` leaves it unchanged.
///
/// On `draft_update`, `attachments_inline: Some(_)` is the draft's full
/// attachment list: it replaces the attachments the draft already has, while
/// `attachments_uploaded: Some(_)` adds to them. On JMAP, the full list
/// replaces only visible attachments (an attachment disposition, or no
/// Content-ID or Content-Location). A named inline resource the body may
/// show is kept unless a new part with the same Content-ID takes its place,
/// because no reading of the HTML can prove it unused; it is removed by
/// naming it in [`DraftEdit::remove_parts`]. Two new parts with one
/// Content-ID are refused.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct DraftPatch {
    /// The sending identity the draft should use. When `from` is `None`,
    /// JMAP, Gmail and Graph draft saves use this identity's address as
    /// From. An explicit `from` (including a clear) takes precedence.
    /// On Gmail update, a clear uses the account default.
    pub identity: Option<IdentityId>,
    pub from: Option<Option<Address>>,
    pub to: Option<Vec<Address>>,
    pub cc: Option<Vec<Address>>,
    pub bcc: Option<Vec<Address>>,
    pub reply_to: Option<Vec<Address>>,
    pub subject: Option<Option<String>>,
    pub body_text: Option<Option<String>>,
    pub body_html: Option<Option<String>>,
    pub attachments_inline: Option<Vec<AttachmentInline>>,
    pub attachments_uploaded: Option<Vec<AttachmentHandle>>,
    /// In-Reply-To for threading: `None` leaves it, `Some(None)` clears it.
    pub in_reply_to: Option<Option<String>>,
    /// References for threading, in order: `None` leaves it, an empty list
    /// clears it.
    pub references: Option<Vec<String>>,
}

/// What `draft_update` applies: a [`DraftPatch`] plus the stored parts to
/// remove. Only `draft_update` takes it, so a create can never carry a
/// removal. `From<DraftPatch>` builds an edit that removes nothing.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct DraftEdit {
    pub patch: DraftPatch,
    /// Stored parts to drop, each named by the reference a hydration of
    /// this exact draft version returned in `Message::draft_parts`. They
    /// are removed first; `patch.attachments_inline` (the full list) and
    /// the Content-ID takeover rule then apply to what remains. A
    /// reference naming another message or version, no part, a body part,
    /// or a part matched twice refuses the whole edit before anything is
    /// written: a removal is never silently skipped. Only JMAP implements
    /// it; Gmail and Graph refuse a non-empty list.
    pub remove_parts: Vec<crate::AttachmentPart>,
}

impl DraftEdit {
    pub fn new(patch: DraftPatch) -> Self {
        Self {
            patch,
            remove_parts: Vec::new(),
        }
    }

    /// The same edit, also removing `parts`.
    pub fn removing(mut self, parts: impl IntoIterator<Item = crate::AttachmentPart>) -> Self {
        self.remove_parts.extend(parts);
        self
    }
}

impl From<DraftPatch> for DraftEdit {
    fn from(patch: DraftPatch) -> Self {
        Self::new(patch)
    }
}

/// What `draft_update` returns once the edit was saved.
///
/// A provider either edits the draft in place (Graph, Gmail: the handle is
/// unchanged) or saves the edit as a new draft and retires the old one (JMAP,
/// whose stored Emails are immutable apart from keywords and mailboxes, RFC
/// 8621 section 4.6). The consumer adopts [`Self::draft`] as the draft's
/// handle before it saves, sends or discards the draft again: after a
/// replacement the old handle names the previous version, or nothing.
#[derive(Debug, Clone)]
#[non_exhaustive]
#[must_use]
pub struct DraftUpdated {
    /// The handle the edited draft now has. Unidentified when the server
    /// acknowledged the replacement without naming it (see
    /// [`crate::Created`]); the previous version is then always kept.
    pub draft: crate::Created<DraftHandle>,
    /// What became of the version the call was given.
    pub original: OriginalDraft,
    /// `false` when the server reported storing a different message than
    /// the one written (a JMAP server may repair an imported message, RFC
    /// 8621 section 4.8). The replacement exists and the original is kept,
    /// but which parts of the patch survived the repair is unknown: show the
    /// user the stored draft before sending it.
    pub stored_as_written: bool,
    /// The Message-ID (bare, no angle brackets) a replacement was written
    /// with, set on every replacement and absent for an in-place edit. When
    /// [`Self::draft`] is unidentified it is the one way to look the
    /// replacement up. Positive lookup evidence only: a header search is a
    /// text match, a server may rewrite the field (see
    /// [`Self::stored_as_written`]), and a hit does not authorize removing
    /// the original.
    pub written_message_id: Option<String>,
}

impl DraftUpdated {
    /// The draft was edited in place and keeps its handle.
    pub fn in_place(draft: DraftHandle) -> Self {
        Self {
            draft: crate::Created::identified(draft),
            original: OriginalDraft::EditedInPlace,
            stored_as_written: true,
            written_message_id: None,
        }
    }

    /// The edit was saved as a new draft; `original` says what became of the
    /// version the call was given.
    pub fn replaced(draft: crate::Created<DraftHandle>, original: OriginalDraft) -> Self {
        Self {
            draft,
            original,
            stored_as_written: true,
            written_message_id: None,
        }
    }

    /// The Message-ID the replacement was written with; see
    /// [`Self::written_message_id`].
    pub fn written_with(mut self, message_id: String) -> Self {
        self.written_message_id = Some(message_id);
        self
    }

    /// The replacement was stored in a form that differs from what was
    /// written; see [`Self::stored_as_written`].
    pub fn server_modified(mut self) -> Self {
        self.stored_as_written = false;
        self
    }
}

/// The previous version of a draft after `draft_update`. Every variant other
/// than `EditedInPlace` means the edit itself is saved: none of them asks the
/// consumer to save it again, which would duplicate the draft.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum OriginalDraft {
    /// The same object holds the edit; the handle did not change.
    EditedInPlace,
    /// The previous version was removed, or was observed already gone. This
    /// says nothing about another save of the same version: two concurrent
    /// edits of one draft can each leave a replacement, and both survive.
    Replaced,
    /// This call did not remove the previous version; the old handle is not
    /// verified live. `error` is the removal leg's failure when it was tried
    /// and refused. `None` means it was kept on purpose: the replacement is
    /// unidentified, the server's stored copy could not be verified as the
    /// edit that was written, or the previous version changed after it was
    /// read (an enterprise user whose draft changed elsewhere expects to keep
    /// both versions, never to lose one).
    Retained { error: Option<crate::AccountError> },
    /// The removal was sent but its outcome is unknown: the previous version
    /// may or may not remain. The edit itself is saved; never save it again.
    Unconfirmed { error: crate::AccountError },
}

/// Engine-facing identity id. Distinct from `ObjectId` because
/// identities are a separate object class from messages and trying
/// to round-trip an identity id through `ObjectId` would lose the
/// signal that the id namespace is different.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct IdentityId(pub String);

/// What `send_message`, `send_raw_message` and `draft_send` return once the
/// provider accepted the submission.
///
/// Across providers, unknown submission acceptance returns `Err`. An
/// enterprise Outlook user needs an actionable error when acceptance is
/// unknown. A receipt would signal success. Revisit only if a consumer
/// requires a distinct "maybe sent" receipt state in its UI.
///
/// `Ok` means the message was submitted; it never means every follow-up step
/// succeeded. The follow-ups a provider performs as separate requests after the
/// submission commits (IMAP's Sent-folder APPEND and post-send draft discard)
/// are reported here rather than through `Err`, because an `Err` after a
/// committed send would read as "send failed" and invite a duplicating resend.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SendReceipt {
    /// What the submission produced: an addressable message, a scheduled-send
    /// handle, or a correlation token. See [`SubmissionRef`].
    pub id: SubmissionRef,
    /// What became of the sender's Sent copy.
    pub sent_copy: SentCopy,
    /// `draft_send` only: the post-send discard of the draft failed. `None`
    /// means no separately reported discard failure, not that the draft's
    /// disappearance was verified.
    pub draft_discard: Option<DraftDiscardFailure>,
    /// Envelope recipients the submission did not get accepted while at least
    /// one other recipient did (IMAP's SMTP submission reports these per RCPT
    /// / final reply). Empty means no recipient was reported as not accepted,
    /// not that delivery to every recipient was verified: JMAP, Gmail and
    /// Graph report nothing per recipient, and a relay's acceptance is not
    /// delivery (later bounces arrive as DSN mail).
    pub recipients_not_accepted: Vec<RecipientNotAccepted>,
    /// The submitted message's own Email, when the server-side step meant to
    /// file or remove it after the submission was refused or not confirmed,
    /// so it may still exist outside Sent (JMAP: the implicit `Email/set`
    /// RFC 8621 s7.5 runs after the submission). `None` means no such step
    /// failed, not that every follow-up was verified. Set for a scheduled send
    /// too, whose `id` is the schedule handle and names no Email.
    pub staging: Option<StagingEmail>,
}

impl SendReceipt {
    #[must_use]
    pub fn new(id: SubmissionRef, sent_copy: SentCopy) -> Self {
        Self {
            id,
            sent_copy,
            draft_discard: None,
            recipients_not_accepted: Vec::new(),
            staging: None,
        }
    }

    #[must_use]
    pub fn with_staging(mut self, staging: StagingEmail) -> Self {
        self.staging = Some(staging);
        self
    }

    #[must_use]
    pub fn with_recipients_not_accepted(mut self, recipients: Vec<RecipientNotAccepted>) -> Self {
        self.recipients_not_accepted = recipients;
        self
    }

    /// A receipt whose Sent copy is [`SentCopy::ProviderManaged`].
    #[must_use]
    pub fn provider_managed(id: SubmissionRef) -> Self {
        Self::new(id, SentCopy::ProviderManaged)
    }

    #[must_use]
    pub fn with_draft_discard(mut self, failure: DraftDiscardFailure) -> Self {
        self.draft_discard = Some(failure);
        self
    }
}

/// The fate of the Sent copy of a submitted message.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum SentCopy {
    /// This call filed the copy and the server acknowledged it. `id` is the
    /// copy's object id when the server identified it (IMAP APPENDUID), else
    /// `None`.
    Filed { id: Option<ObjectId> },
    /// The caller (or the account default) asked for no Sent copy, and this
    /// call filed none.
    NotRequested,
    /// This call did not file a copy. It does not claim no copy exists
    /// anywhere, only that this call wrote none.
    NotFiled {
        reason: SentCopyNotFiled,
        detail: Option<crate::Warning>,
    },
    /// The filing request failed in a way that leaves its application
    /// unknown: the copy may be in Sent. Check the Sent folder before filing
    /// it again, or it may be duplicated.
    Uncertain { detail: crate::Warning },
    /// The provider files the copy as its own server-side effect of the
    /// submission (Gmail and Graph, unconditionally). This call verifies
    /// neither the filing, nor its absence, nor any draft cleanup, and the
    /// processing may be deferred. JMAP does not report this: it reads the
    /// per-item answer of the implicit `Email/set` that RFC 8621 s7.5 runs in
    /// the same request, and reports `Filed`, `NotFiled`, `Uncertain` or
    /// `NotRequested` from it.
    ProviderManaged,
}

/// Why a Sent copy was not filed by this call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SentCopyNotFiled {
    /// No folder resolved to the Sent role.
    NoSentFolder,
    /// No connection could be obtained; no APPEND was attempted.
    NoConnection,
    /// The APPEND failed and its evidence establishes it did not apply.
    AppendFailed,
    /// The server refused to move the submitted message into Sent (JMAP: the
    /// implicit `Email/set` answered `notUpdated` for it, or failed as a
    /// method that made no change). The warning can report explicit absence
    /// of the Email or that it may remain in Drafts.
    MoveRefused,
    /// The account's Sent-filing deadline expired before an APPEND was sent
    /// (while refreshing the Sent folder or waiting for a connection). The
    /// message itself was sent. An APPEND interrupted after it went out is
    /// [`SentCopy::Uncertain`] instead.
    DeadlineExpired,
}

/// The submitted message's Email after its post-submission filing or removal
/// was refused or not confirmed. The message itself was sent (or, for a
/// scheduled send, queued).
///
/// `email` is a message id, addressed through the message doors, never a
/// [`DraftHandle`]: the Email was submitted, and may sit in Drafts still
/// carrying the draft flag, yet must not be offered for editing or sending
/// again. An enterprise user expects a sent message never to linger unseen
/// in Drafts as if it were unsent, so the consumer shows it or cleans it up.
/// Cleanup of a scheduled send's Email waits for the schedule to resolve: a
/// pending submission still references it, and a reschedule needs it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StagingEmail {
    /// The Email, owner-qualified like every other message id the account
    /// hands out. `None` when the server acknowledged the send without
    /// naming the Email (JMAP: the create answered no usable id and the
    /// submission echoed none): the warning still stands, since an
    /// enterprise user must be told a working copy may remain in Drafts,
    /// but there is no target to open or clean up by id.
    pub email: Option<ObjectId>,
    /// What the follow-up step was meant to do.
    pub action: StagingAction,
    /// How it ended. A refusal proves the step changed nothing; it does not
    /// prove where the Email is now.
    pub outcome: StagingOutcome,
    /// The user-facing explanation, with the server's answer as support
    /// detail.
    pub detail: crate::Warning,
}

impl StagingEmail {
    #[must_use]
    pub fn new(
        email: Option<ObjectId>,
        action: StagingAction,
        outcome: StagingOutcome,
        detail: crate::Warning,
    ) -> Self {
        Self {
            email,
            action,
            outcome,
            detail,
        }
    }
}

/// The post-submission step a [`StagingEmail`] reports on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StagingAction {
    /// Move the submitted Email into Sent and clear its draft flag.
    FileToSent,
    /// Remove the Email, because the caller declined a Sent copy.
    Destroy,
}

/// How the step a [`StagingEmail`] reports on ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StagingOutcome {
    /// The server refused it; the Email was not changed by it.
    Refused,
    /// The server did not confirm it either way; check before acting.
    Unconfirmed,
}

/// A draft whose post-send discard failed. The message itself was sent.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct DraftDiscardFailure {
    /// The draft `draft_send` was handed.
    pub draft: DraftHandle,
    /// The discard's own error, stamped as `DraftDiscard`: its recovery and
    /// any partial-commit record (for instance a draft marked deleted whose
    /// expunge failed) apply to `draft_discard` of `draft`, never to
    /// re-driving `draft_send`, which would send the message again.
    pub error: crate::AccountError,
}

impl DraftDiscardFailure {
    #[must_use]
    pub fn new(draft: DraftHandle, error: crate::AccountError) -> Self {
        Self { draft, error }
    }
}

/// One envelope recipient of a submitted message that the submission did not
/// get accepted, although another recipient did. It names an envelope
/// occurrence: when the same address appears twice and one occurrence was
/// accepted, that address may still have received the message.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RecipientNotAccepted {
    /// The envelope recipient (RCPT TO address).
    pub address: Address,
    /// Whether the recipient is known not to have it, or may have it.
    pub outcome: RecipientOutcome,
    /// The recipient's own error, stamped with the send call's operation. Its
    /// recovery applies to a NEW submission addressed to this recipient
    /// alone, never to re-driving the call: that would deliver again to every
    /// recipient that accepted, and after `draft_send` the draft may already
    /// be discarded. Where `outcome` is `Uncertain` it is authoritative over
    /// `error.recovery()`: do not resend to this recipient blindly, whatever
    /// the recovery says (a malformed final reply classifies as a provider
    /// contract violation yet still leaves acceptance unknown).
    pub error: crate::AccountError,
}

impl RecipientNotAccepted {
    #[must_use]
    pub fn new(address: Address, outcome: RecipientOutcome, error: crate::AccountError) -> Self {
        Self {
            address,
            outcome,
            error,
        }
    }
}

/// The fate of a [`RecipientNotAccepted`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RecipientOutcome {
    /// The server answered negatively for this recipient (RCPT refused, or a
    /// negative final reply), so it did not accept the message for it.
    Failed,
    /// The recipient was accepted at RCPT but its final answer never arrived
    /// or could not be read: the message may have been accepted for it.
    Uncertain,
}

#[cfg(test)]
mod scheduled_send_tests {
    use std::time::{Duration, SystemTime};

    use super::{SendRequest, validate_scheduled};
    use crate::capabilities::PimMethodSupport;
    use crate::error::{AccountErrorKind, AccountOperation, RequestErrorKind};

    #[test]
    fn scheduled_send_default_request_is_immediate() {
        assert!(SendRequest::default().scheduled.is_none());
    }

    #[test]
    fn scheduled_send_capability_defaults_false() {
        assert!(!PimMethodSupport::default().scheduled_send);
    }

    #[test]
    fn scheduled_send_idempotency_placement() {
        // Both scheduled-send mutators are non-idempotent: an in-flight
        // drop on either must reconcile, not blind-retry. (Cancel was
        // previously treated idempotent, diverging from its RescheduleSend
        // sibling and from the wider destructive-op family.)
        assert!(!AccountOperation::CancelScheduledSend.is_idempotent());
        assert!(!AccountOperation::RescheduleSend.is_idempotent());
    }

    #[test]
    fn scheduled_send_validate_rejects_past_instant() {
        let past = SystemTime::now() - Duration::from_secs(60);
        let err = validate_scheduled(past, None).expect_err("past instant must be rejected");
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Request(RequestErrorKind::Malformed)
        );
        assert_eq!(err.operation(), Some(AccountOperation::Send));
    }

    #[test]
    fn scheduled_send_validate_rejects_over_window() {
        let future = SystemTime::now() + Duration::from_secs(3600);
        let err = validate_scheduled(future, Some(Duration::from_secs(60)))
            .expect_err("over-window instant must be rejected");
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Request(RequestErrorKind::Malformed)
        );
    }

    #[test]
    fn scheduled_send_validate_accepts_valid_future() {
        let future = SystemTime::now() + Duration::from_secs(120);
        assert!(validate_scheduled(future, Some(Duration::from_secs(3600))).is_ok());
        assert!(validate_scheduled(future, None).is_ok());
    }
}

#[cfg(test)]
mod send_as_tests {
    use super::{SendAs, SendRequest};
    use crate::capabilities::PimMethodSupport;
    use crate::ids::PrincipalId;

    #[test]
    fn send_as_rejection_uses_capability_for_classification_and_names_the_field() {
        use crate::{
            AccountErrorKind, AccountOperation, Cause, DiagnosticText, Protocol, RequestCause,
            RequestErrorKind, UnsupportedReason,
        };
        for protocol in [Protocol::Graph, Protocol::Jmap] {
            for available in [false, true] {
                let error = super::classify_send_as_rejection(
                    available,
                    protocol,
                    DiagnosticText::support_only("unknown mailbox"),
                );
                assert_eq!(error.operation(), Some(AccountOperation::Send));
                assert_eq!(error.protocol(), Some(protocol));
                assert!(error.recovery().is_terminal());
                if available {
                    assert_eq!(
                        error.kind(),
                        &AccountErrorKind::Request(RequestErrorKind::Malformed)
                    );
                    assert!(error.chain().iter().any(|cause| matches!(
                        cause,
                        Cause::Request(RequestCause::InvalidArgument {
                            field: Some("send_as.mailbox"),
                            ..
                        })
                    )));
                } else {
                    assert_eq!(
                        error.kind(),
                        &AccountErrorKind::Unsupported(AccountOperation::Send)
                    );
                    assert_eq!(
                        error.unsupported_reason(),
                        Some(UnsupportedReason::SendAsUnavailable)
                    );
                }
            }
        }
    }

    #[test]
    fn send_as_defaults_none() {
        assert!(SendRequest::default().send_as.is_none());
    }

    #[test]
    fn send_as_capability_defaults_false() {
        assert!(!PimMethodSupport::default().send_as);
    }

    #[test]
    fn send_as_mailbox_accessor() {
        let mailbox = PrincipalId("shared@contoso.com".to_string());
        assert_eq!(SendAs::As(mailbox.clone()).mailbox(), &mailbox);
        assert_eq!(SendAs::OnBehalfOf(mailbox.clone()).mailbox(), &mailbox);
    }
}

#[cfg(test)]
mod recipient_validation_tests {
    use super::{Address, SendRequest};

    #[test]
    fn empty_send_is_malformed_but_each_recipient_lane_is_sufficient() {
        let error = SendRequest::default()
            .validate_recipients(crate::Protocol::Jmap)
            .expect_err("empty send");
        assert_eq!(
            *error.kind(),
            crate::AccountErrorKind::Request(crate::RequestErrorKind::Malformed)
        );
        assert_eq!(error.protocol(), Some(crate::Protocol::Jmap));
        for lane in 0..3 {
            let mut request = SendRequest::default();
            let recipients = match lane {
                0 => &mut request.to,
                1 => &mut request.cc,
                _ => &mut request.bcc,
            };
            recipients.push(Address::bare("recipient@example.test"));
            request
                .validate_recipients(crate::Protocol::Jmap)
                .expect("recipient present");
        }
    }
}

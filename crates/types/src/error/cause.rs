use std::error::Error as StdError;
use std::fmt;

use serde::Serialize;

use crate::capabilities::CapabilityDelta;

use super::batch::BatchItemId;
use super::diagnostic::DiagnosticText;
use super::kind::*;
use super::recovery::{
    OperatorOverrideReason, RetryHint, StrategyDowngrade, ThrottleBudget, ThrottleScope,
};
use super::scope::{AccountOperation, Protocol};
use crate::CursorScope;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CauseChain {
    causes: Vec<Cause>,
}

impl CauseChain {
    pub(crate) fn try_new(causes: Vec<Cause>) -> Option<Self> {
        (!causes.is_empty()).then_some(Self { causes })
    }

    #[cfg(test)]
    pub(crate) fn new(causes: Vec<Cause>) -> Self {
        Self::try_new(causes).expect("test cause chain must be non-empty")
    }

    #[must_use]
    pub fn outermost(&self) -> &Cause {
        &self.causes[0]
    }

    #[must_use]
    pub fn root(&self) -> &Cause {
        self.causes
            .last()
            .expect("CauseChain is non-empty by construction")
    }

    pub fn iter(&self) -> impl Iterator<Item = &Cause> {
        self.causes.iter()
    }

    /// Consume the chain and return the underlying ordered `Cause` vector.
    /// Used by `AccountError::into_builder` to round-trip a built error
    /// back through `AccountErrorBuilder` for decoration.
    #[must_use]
    pub(crate) fn into_vec(self) -> Vec<Cause> {
        self.causes
    }
}

/// A failure that can classify an account error. Attempts and bare wire signals
/// are secondary evidence, so neither can be supplied as a primary cause.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum PrimaryCause {
    Transport(TransportCause),
    Auth(AuthCause),
    Access(AccessCause),
    Server(ServerCause),
    State(StateCause),
    Request(RequestCause),
    Protocol {
        kind: ProtocolErrorKind,
        wire: WireCause,
    },
    Internal(InternalCause),
}

impl PrimaryCause {
    /// The sole projection from a primary failure to its public taxonomy.
    #[must_use]
    pub fn kind(&self) -> AccountErrorKind {
        match self {
            Self::Transport(c) => AccountErrorKind::Transport(c.kind),
            Self::Auth(c) => AccountErrorKind::Authentication(match c {
                AuthCause::Expired => AuthErrorKind::Expired,
                AuthCause::RefreshTransient => AuthErrorKind::RefreshTransient,
                AuthCause::Revoked => AuthErrorKind::Revoked,
                AuthCause::ReauthorizationRequired { .. } => AuthErrorKind::ReauthorizationRequired,
            }),
            Self::Access(c) => AccountErrorKind::Authorization(match c {
                AccessCause::InsufficientScope { .. } => AccessErrorKind::InsufficientScope,
                AccessCause::AdminConsentRequired { .. } => AccessErrorKind::AdminConsentRequired,
                AccessCause::ConditionalAccessBlocked => AccessErrorKind::ConditionalAccessBlocked,
                AccessCause::PolicyBlocked => AccessErrorKind::PolicyBlocked,
                AccessCause::AccountDisabled => AccessErrorKind::AccountDisabled,
                AccessCause::MailboxUnavailable { kind } => {
                    AccessErrorKind::MailboxUnavailable { kind: *kind }
                }
                AccessCause::MailboxNotLicensed => AccessErrorKind::MailboxNotLicensed,
                AccessCause::PermissionDenied { .. } => AccessErrorKind::PermissionDenied,
            }),
            Self::Server(c) => AccountErrorKind::Server(match c {
                ServerCause::Unavailable { .. } => ServerErrorKind::Unavailable,
                ServerCause::RateLimited { .. } => ServerErrorKind::RateLimited,
                ServerCause::QuotaExhausted { .. } => ServerErrorKind::QuotaExhausted,
                ServerCause::Error { status, .. } => ServerErrorKind::Error { status: *status },
            }),
            Self::State(c) => match c {
                StateCause::AccountClosed => AccountErrorKind::AccountClosed,
                StateCause::ControlWaitEnded { .. } => AccountErrorKind::ControlWaitEnded,
                StateCause::ConcurrencyConflict => AccountErrorKind::ConcurrencyConflict,
                StateCause::CursorInvalid { .. } => {
                    AccountErrorKind::SyncState(SyncStateErrorKind::CursorInvalid)
                }
                StateCause::StrategyFailure { .. } => {
                    AccountErrorKind::SyncState(SyncStateErrorKind::StrategyFailure)
                }
                StateCause::ScopeCapabilityLost { .. } => {
                    AccountErrorKind::SyncState(SyncStateErrorKind::ScopeCapabilityLost)
                }
                StateCause::SchemaIncompatible => {
                    AccountErrorKind::SyncState(SyncStateErrorKind::SchemaIncompatible)
                }
                StateCause::CapabilityChanged { .. } => {
                    AccountErrorKind::SyncState(SyncStateErrorKind::CapabilityChanged)
                }
                StateCause::OperatorOverrideNeeded { .. } => {
                    AccountErrorKind::SyncState(SyncStateErrorKind::OperatorOverrideNeeded)
                }
                StateCause::ScopeRevoked { .. } => {
                    AccountErrorKind::SyncState(SyncStateErrorKind::ScopeRevoked)
                }
            },
            Self::Request(c) => match c {
                RequestCause::NotFound { what, .. } => AccountErrorKind::NotFound(*what),
                RequestCause::Unsupported { operation } => {
                    AccountErrorKind::Unsupported(*operation)
                }
                RequestCause::Malformed { .. } | RequestCause::InvalidArgument { .. } => {
                    AccountErrorKind::Request(RequestErrorKind::Malformed)
                }
                RequestCause::PayloadTooLarge { .. } => {
                    AccountErrorKind::Request(RequestErrorKind::PayloadTooLarge)
                }
                RequestCause::PreconditionFailed { .. } => {
                    AccountErrorKind::Request(RequestErrorKind::PreconditionFailed)
                }
                RequestCause::BatchInputInvalid { .. } | RequestCause::BatchInputEmpty => {
                    AccountErrorKind::Request(RequestErrorKind::BatchInputInvalid)
                }
            },
            Self::Protocol { kind, .. } => AccountErrorKind::Protocol(*kind),
            Self::Internal(c) => AccountErrorKind::Internal(c.kind),
        }
    }

    #[must_use]
    pub fn throttle(&self) -> Option<&Throttle> {
        match self {
            Self::Server(
                ServerCause::RateLimited { throttle, .. }
                | ServerCause::QuotaExhausted { throttle, .. },
            ) => Some(throttle),
            _ => None,
        }
    }

    /// Refine only a throttle cause. Provider policies can inspect this projection
    /// rather than carry a parallel classification boolean.
    pub fn throttle_mut(&mut self) -> Option<&mut Throttle> {
        match self {
            Self::Server(
                ServerCause::RateLimited { throttle, .. }
                | ServerCause::QuotaExhausted { throttle, .. },
            ) => Some(throttle),
            _ => None,
        }
    }

    #[must_use]
    pub fn cursor_scope(&self) -> Option<&CursorScope> {
        match self {
            Self::State(
                StateCause::CursorInvalid { scope }
                | StateCause::ScopeRevoked { scope }
                | StateCause::ScopeCapabilityLost { scope },
            ) => Some(scope),
            _ => None,
        }
    }
}

impl From<PrimaryCause> for Cause {
    fn from(cause: PrimaryCause) -> Self {
        match cause {
            PrimaryCause::Transport(c) => Self::Transport(c),
            PrimaryCause::Auth(c) => Self::Auth(c),
            PrimaryCause::Access(c) => Self::Access(c),
            PrimaryCause::Server(c) => Self::Server(c),
            PrimaryCause::State(c) => Self::State(c),
            PrimaryCause::Request(c) => Self::Request(c),
            PrimaryCause::Protocol { kind, wire } => Self::Protocol { kind, wire },
            PrimaryCause::Internal(c) => Self::Internal(c),
        }
    }
}

/// Provider throttle identity and local gate provenance. This payload can only
/// occur on rate-limit and quota causes; ordinary failures cannot carry a hold.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Throttle {
    pub scope: Option<ThrottleScope>,
    pub budgets: Vec<ThrottleBudget>,
    pub local_hold: bool,
}

impl Throttle {
    pub fn add_budget(&mut self, budget: ThrottleBudget) {
        if !self.budgets.contains(&budget) {
            self.budgets.push(budget);
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Cause {
    Transport(TransportCause),
    Attempt(AttemptCause),
    Auth(AuthCause),
    Access(AccessCause),
    Server(ServerCause),
    State(StateCause),
    Request(RequestCause),
    Wire(WireCause),
    Protocol {
        kind: ProtocolErrorKind,
        wire: WireCause,
    },
    /// A client-side failure; the cause behind `AccountErrorKind::Internal`.
    Internal(InternalCause),
}

impl Cause {
    /// Provider wire evidence, whether it classifies a protocol failure or
    /// accompanies a semantic failure as a secondary cause.
    #[must_use]
    pub fn wire(&self) -> Option<&WireCause> {
        match self {
            Self::Wire(wire) | Self::Protocol { wire, .. } => Some(wire),
            _ => None,
        }
    }

    #[must_use]
    pub(crate) fn transmission_state(&self) -> Option<TransmissionState> {
        match self {
            Self::Attempt(cause) => Some(cause.transmission_state),
            _ => None,
        }
    }

    #[must_use]
    pub(crate) fn summary(&self) -> CauseSummary<'_> {
        match self {
            Self::Transport(cause) => CauseSummary {
                kind: "transport",
                detail: cause.message.as_ref().map(DiagnosticText::as_str),
                transmission_state: None,
                status: None,
                native_code: None,
                transport_kind: Some(cause.kind),
                ..CauseSummary::empty("transport")
            },
            Self::Attempt(cause) => CauseSummary {
                kind: "attempt",
                detail: None,
                transmission_state: Some(cause.transmission_state),
                answer: (cause.answer != AnswerEvidence::Unspecified).then_some(cause.answer),
                status: None,
                native_code: None,
                ..CauseSummary::empty("attempt")
            },
            Self::Auth(cause) => CauseSummary {
                kind: "auth",
                detail: None,
                transmission_state: None,
                status: None,
                native_code: cause.native_code(),
                ..CauseSummary::empty("auth")
            },
            Self::Access(cause) => CauseSummary {
                kind: "access",
                detail: None,
                transmission_state: None,
                status: None,
                native_code: cause.native_code(),
                resource: match cause {
                    AccessCause::PermissionDenied { resource } => *resource,
                    _ => None,
                },
                needed: match cause {
                    AccessCause::InsufficientScope { needed }
                    | AccessCause::AdminConsentRequired { needed } => Some(*needed),
                    _ => None,
                },
                ..CauseSummary::empty("access")
            },
            Self::Server(cause) => CauseSummary {
                kind: "server",
                detail: None,
                transmission_state: None,
                status: cause.status(),
                native_code: None,
                ..CauseSummary::empty("server")
            },
            Self::State(cause) => CauseSummary {
                kind: "state",
                detail: cause.detail(),
                transmission_state: None,
                status: None,
                native_code: None,
                downgrade: match cause {
                    StateCause::StrategyFailure { downgrade } => Some(*downgrade),
                    _ => None,
                },
                capability_delta: match cause {
                    StateCause::CapabilityChanged { delta } => delta.as_ref(),
                    _ => None,
                },
                ..CauseSummary::empty("state")
            },
            Self::Request(cause) => CauseSummary {
                kind: "request",
                detail: cause.detail(),
                transmission_state: None,
                status: None,
                native_code: None,
                resource: match cause {
                    RequestCause::NotFound { what, .. } => Some(*what),
                    _ => None,
                },
                batch_items: match cause {
                    RequestCause::BatchInputInvalid { items } => Some(items.as_slice()),
                    _ => None,
                },
                operation: match cause {
                    RequestCause::Unsupported { operation } => Some(*operation),
                    _ => None,
                },
                field: match cause {
                    RequestCause::InvalidArgument { field, .. } => *field,
                    _ => None,
                },
                ..CauseSummary::empty("request")
            },
            Self::Wire(cause) | Self::Protocol { wire: cause, .. } => CauseSummary {
                kind: "wire",
                detail: cause.detail(),
                transmission_state: None,
                status: cause.status(),
                native_code: cause.native_code(),
                ..CauseSummary::empty("wire")
            },
            Self::Internal(cause) => CauseSummary {
                kind: "internal",
                detail: cause.detail.as_ref().map(DiagnosticText::as_str),
                ..CauseSummary::empty("internal")
            },
        }
    }
}

impl fmt::Display for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(cause) => write!(f, "{cause}"),
            Self::Attempt(cause) => write!(f, "{cause}"),
            Self::Auth(cause) => write!(f, "{cause}"),
            Self::Access(cause) => write!(f, "{cause}"),
            Self::Server(cause) => write!(f, "{cause}"),
            Self::State(cause) => write!(f, "{cause}"),
            Self::Request(cause) => write!(f, "{cause}"),
            Self::Wire(cause) | Self::Protocol { wire: cause, .. } => write!(f, "{cause}"),
            Self::Internal(cause) => write!(f, "{cause}"),
        }
    }
}

impl StdError for Cause {}

/// The cause behind an `AccountErrorKind::Internal`: which client-side
/// failure it was, and support-only detail naming the site.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct InternalCause {
    pub kind: InternalErrorKind,
    pub detail: Option<DiagnosticText>,
}

impl InternalCause {
    #[must_use]
    pub fn new(kind: InternalErrorKind, detail: Option<DiagnosticText>) -> Self {
        Self { kind, detail }
    }
}

impl fmt::Display for InternalCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.detail {
            Some(detail) => write!(f, "internal {:?}: {}", self.kind, detail.as_str()),
            None => write!(f, "internal {:?}", self.kind),
        }
    }
}

impl StdError for InternalCause {}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct TransportCause {
    pub kind: TransportErrorKind,
    pub message: Option<DiagnosticText>,
}

impl TransportCause {
    #[must_use]
    pub fn new(kind: TransportErrorKind, message: Option<DiagnosticText>) -> Self {
        Self { kind, message }
    }
}

impl fmt::Display for TransportCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.message {
            Some(message) => write!(f, "transport {:?}: {}", self.kind, message.as_str()),
            None => write!(f, "transport {:?}", self.kind),
        }
    }
}

impl StdError for TransportCause {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct AttemptCause {
    pub transmission_state: TransmissionState,
    /// What the producer knows about the answer, beyond that one arrived.
    pub answer: AnswerEvidence,
}

impl AttemptCause {
    #[must_use]
    pub fn new(transmission_state: TransmissionState) -> Self {
        Self {
            transmission_state,
            answer: AnswerEvidence::Unspecified,
        }
    }

    /// The exchange was answered with a success status whose body could not
    /// be read. Always `Acknowledged`: the answer arrived. Partial-commit
    /// application reads this as `Uncertain`, because the write the answer
    /// reports on may have landed. Stamp it only where the producer knows the
    /// status was a success; a decoded refusal whose body broke the contract
    /// is plain `Acknowledged`.
    #[must_use]
    pub fn unreadable_success() -> Self {
        Self {
            transmission_state: TransmissionState::Acknowledged,
            answer: AnswerEvidence::UnreadableSuccess,
        }
    }
}

impl fmt::Display for AttemptCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.answer {
            AnswerEvidence::Unspecified => write!(f, "attempt {:?}", self.transmission_state),
            AnswerEvidence::UnreadableSuccess => {
                write!(
                    f,
                    "attempt {:?}, unreadable success",
                    self.transmission_state
                )
            }
        }
    }
}

/// Producer evidence about an answer's content, carried on `AttemptCause`.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize)]
#[non_exhaustive]
pub enum AnswerEvidence {
    /// No claim beyond the transmission state.
    Unspecified,
    /// A success status arrived and its body could not be read.
    UnreadableSuccess,
}

impl StdError for AttemptCause {}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize)]
#[non_exhaustive]
pub enum TransmissionState {
    Unsent,
    InFlight,
    Acknowledged,
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum AuthCause {
    Expired,
    RefreshTransient,
    Revoked,
    /// The resource refused the credential and a new sign-in is needed.
    /// `challenge` is set when the refusal was a claims challenge (a Bearer
    /// `WWW-Authenticate` with `error="insufficient_claims"`): the sign-in
    /// must then request the claims it names, or the resource refuses the
    /// new token too.
    ReauthorizationRequired {
        challenge: Option<ClaimsChallenge>,
    },
}

impl AuthCause {
    /// A reauthorization refusal that carries no claims challenge.
    #[must_use]
    pub const fn reauthorization_required() -> Self {
        Self::ReauthorizationRequired { challenge: None }
    }

    /// The claims challenge this refusal carries, if any.
    #[must_use]
    pub fn claims_challenge(&self) -> Option<&ClaimsChallenge> {
        match self {
            Self::ReauthorizationRequired { challenge } => challenge.as_ref(),
            _ => None,
        }
    }

    fn native_code(&self) -> Option<&'static str> {
        match self {
            Self::Expired => Some("expired"),
            Self::RefreshTransient => Some("refresh_transient"),
            Self::Revoked => Some("revoked"),
            Self::ReauthorizationRequired { .. } => Some("reauthorization_required"),
        }
    }
}

/// A resource's claims challenge: a Bearer `WWW-Authenticate` challenge with
/// `error="insufficient_claims"` (Microsoft Conditional Access
/// authentication-context step-up and Continuous Access Evaluation).
///
/// Its presence means the resource asked for a token carrying more claims. An
/// ordinary sign-in can succeed without them, after which the resource refuses
/// the new token again, so the consumer passes [`Self::claims`] to its token
/// request (MSAL's `claims` / `WithClaims`). When the value is unusable,
/// [`Self::claims`] is `Err` naming why, so a consumer can tell "sign in with
/// these claims" from "the resource demanded claims we could not read" rather
/// than falling back to an ordinary sign-in that cannot satisfy it.
///
/// The value names tenant policy (authentication-context ids), so it is
/// internal-only: `Debug` redacts it, it is not serialized, and no support
/// export carries it. It lives only on the live error and its remediation.
#[derive(Clone, Eq, PartialEq)]
pub struct ClaimsChallenge {
    claims: Result<String, ClaimsDefect>,
}

impl ClaimsChallenge {
    /// A challenge whose `claims` value decoded to this text.
    #[must_use]
    pub fn new(claims: impl Into<String>) -> Self {
        Self {
            claims: Ok(claims.into()),
        }
    }

    /// A challenge whose `claims` value could not be used.
    #[must_use]
    pub fn defective(defect: ClaimsDefect) -> Self {
        Self {
            claims: Err(defect),
        }
    }

    /// The decoded claims request: the UTF-8 text of the challenge's base64
    /// `claims` parameter, which Microsoft documents as a JSON object. It is
    /// not validated as JSON here; the consumer's token library does that.
    pub fn claims(&self) -> Result<&str, ClaimsDefect> {
        self.claims.as_deref().map_err(|defect| *defect)
    }
}

impl fmt::Debug for ClaimsChallenge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.claims {
            Ok(claims) => f
                .debug_struct("ClaimsChallenge")
                .field("claims", &"<redacted>")
                .field("len", &claims.len())
                .finish(),
            Err(defect) => f
                .debug_struct("ClaimsChallenge")
                .field("defect", defect)
                .finish(),
        }
    }
}

/// Why a claims challenge's `claims` value is unusable.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize)]
#[non_exhaustive]
pub enum ClaimsDefect {
    /// The challenge carried no `claims` parameter.
    Missing,
    /// The value was not base64 of UTF-8 text.
    Undecodable,
    /// Several challenges carried different claims values.
    Conflicting,
    /// The value exceeded the size bound and was not decoded.
    TooLarge,
}

impl fmt::Display for AuthCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "auth {self:?}")
    }
}

impl StdError for AuthCause {}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum AccessCause {
    InsufficientScope { needed: &'static str },
    AdminConsentRequired { needed: &'static str },
    ConditionalAccessBlocked,
    PolicyBlocked,
    AccountDisabled,
    MailboxUnavailable { kind: MailboxUnavailableKind },
    MailboxNotLicensed,
    PermissionDenied { resource: Option<ResourceKind> },
}

impl AccessCause {
    fn native_code(&self) -> Option<&'static str> {
        match self {
            Self::InsufficientScope { .. } => Some("insufficient_scope"),
            Self::AdminConsentRequired { .. } => Some("admin_consent_required"),
            Self::ConditionalAccessBlocked => Some("conditional_access_blocked"),
            Self::PolicyBlocked => Some("policy_blocked"),
            Self::AccountDisabled => Some("account_disabled"),
            Self::MailboxUnavailable { .. } => Some("mailbox_unavailable"),
            Self::MailboxNotLicensed => Some("mailbox_not_licensed"),
            Self::PermissionDenied { .. } => Some("permission_denied"),
        }
    }
}

impl fmt::Display for AccessCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "access {self:?}")
    }
}

impl StdError for AccessCause {}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ServerCause {
    Unavailable {
        retry_hint: Option<RetryHint>,
    },
    RateLimited {
        retry_hint: Option<RetryHint>,
        throttle: Throttle,
    },
    QuotaExhausted {
        retry_hint: Option<RetryHint>,
        throttle: Throttle,
    },
    /// A server failure the other variants do not name. `retry_hint` carries
    /// a `Retry-After` the response sent with it (an HTTP 500 can carry one):
    /// bifrost-net hands a long server wait up rather than sleeping it, so
    /// the hint must survive to the engine's pacing or the next attempt would
    /// go out before the server asked for it.
    Error {
        status: Option<u16>,
        retry_hint: Option<RetryHint>,
    },
}

impl ServerCause {
    /// A server failure with a status and no retry hint.
    #[must_use]
    pub fn error(status: Option<u16>) -> Self {
        Self::Error {
            status,
            retry_hint: None,
        }
    }

    #[must_use]
    pub(crate) fn retry_hint(&self) -> Option<RetryHint> {
        match self {
            Self::Unavailable { retry_hint }
            | Self::RateLimited { retry_hint, .. }
            | Self::QuotaExhausted { retry_hint, .. }
            | Self::Error { retry_hint, .. } => *retry_hint,
        }
    }

    #[must_use]
    pub(crate) fn status(&self) -> Option<u16> {
        match self {
            Self::Error { status, .. } => *status,
            Self::Unavailable { .. } | Self::RateLimited { .. } | Self::QuotaExhausted { .. } => {
                None
            }
        }
    }
}

impl fmt::Display for ServerCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "server {self:?}")
    }
}

impl StdError for ServerCause {}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum StateCause {
    /// Local refusal on an already closed account incarnation.
    AccountClosed,
    /// The account stopped or its control channels closed during a boundary wait.
    ControlWaitEnded {
        detail: DiagnosticText,
    },
    CursorInvalid {
        scope: CursorScope,
    },
    StrategyFailure {
        downgrade: StrategyDowngrade,
    },
    ScopeCapabilityLost {
        scope: CursorScope,
    },
    SchemaIncompatible,
    /// Capability shift evidence. The optional delta payload is for
    /// forensic exports only; producers that cannot compute a real
    /// delta pass `None`. Recovery routes any capability shift to
    /// `EngineDirective::RestartAccount` regardless of the payload.
    CapabilityChanged {
        delta: Option<CapabilityDelta>,
    },
    OperatorOverrideNeeded {
        reason: OperatorOverrideReason,
    },
    ConcurrencyConflict,
    /// Access to one cursor scope was revoked mid-sync. Pairs with
    /// `SyncStateErrorKind::ScopeRevoked`.
    ScopeRevoked {
        scope: CursorScope,
    },
}

impl StateCause {
    fn detail(&self) -> Option<&str> {
        match self {
            Self::ControlWaitEnded { detail } => Some(detail.as_str()),
            Self::OperatorOverrideNeeded { reason } => Some(reason.detail()),
            Self::AccountClosed
            | Self::CursorInvalid { .. }
            | Self::StrategyFailure { .. }
            | Self::ScopeCapabilityLost { .. }
            | Self::SchemaIncompatible
            | Self::CapabilityChanged { .. }
            | Self::ConcurrencyConflict
            | Self::ScopeRevoked { .. } => None,
        }
    }
}

impl fmt::Display for StateCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "state {self:?}")
    }
}

impl StdError for StateCause {}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RequestCause {
    Malformed {
        detail: DiagnosticText,
    },
    PayloadTooLarge {
        detail: DiagnosticText,
    },
    PreconditionFailed {
        detail: DiagnosticText,
    },
    BatchInputInvalid {
        items: Vec<BatchInputInvalidItem>,
    },
    /// The batch itself was empty, so there is no item id to report.
    BatchInputEmpty,
    Unsupported {
        operation: AccountOperation,
    },
    /// Deliberately has NO distinct `AccountErrorKind`:
    /// `PrimaryCause::kind` maps it onto `Request(Malformed)`, and
    /// message-key / recovery treat the two identically. It exists as a
    /// richer cause payload (the offending field, a message) for
    /// diagnostics, not as a separate classification - do not expect a
    /// 1:1 cause-to-kind correspondence here.
    InvalidArgument {
        field: Option<&'static str>,
        message: Option<DiagnosticText>,
    },
    NotFound {
        what: ResourceKind,
        id: Option<String>,
        /// What the producer knows about the quality of this absence. Every
        /// constructor states it; there is no default, so a producer that
        /// knows its reply is masked or local cannot forget to say so.
        evidence: AbsenceEvidence,
    },
}

/// How far a `RequestCause::NotFound` can be read as "the resource is gone".
///
/// The kind stays `NotFound` whatever this says: hydration, message keys and
/// recovery are unchanged. Only a consumer that settles an outcome on
/// absence (destroy read-back, a move whose source vanished, a cursor bridge)
/// reads it, through `AccountError::permits_absence_inference`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum AbsenceEvidence {
    /// The producer adds nothing beyond the kind. This makes no claim of
    /// certainty; it is the absence every provider reported before this
    /// field existed, and absence-settling consumers accept it.
    Unqualified,
    /// A server answered, but the answer is documented to mean something
    /// other than absence as well. Exchange's `ErrorItemNotFound` is returned
    /// for a missing item and for denied access alike, so it cannot show that
    /// an item the user could still see is gone.
    Ambiguous,
    /// No server reported this resource absent; the classification is the
    /// client's. The client refused the request, rebuilt the absence from
    /// local state, or read as "gone" an answer about something else: a
    /// scheduled submission that is no longer pending, a calendar object
    /// lacking the requested component or instance, a filter a listing
    /// omitted before an update that was never sent. A protocol's own
    /// specified way of answering a miss for the addressed object (a JMAP
    /// `notFound` id, an IMAP `UID FETCH` that returns no row for the UID) is
    /// not this; it is `Unqualified`.
    Local,
}

impl RequestCause {
    fn detail(&self) -> Option<&str> {
        match self {
            Self::Malformed { detail }
            | Self::PayloadTooLarge { detail }
            | Self::PreconditionFailed { detail } => Some(detail.as_str()),
            Self::InvalidArgument {
                message: Some(message),
                ..
            } => Some(message.as_str()),
            Self::NotFound { id: Some(id), .. } => Some(id.as_str()),
            Self::BatchInputInvalid { .. }
            | Self::BatchInputEmpty
            | Self::Unsupported { .. }
            | Self::InvalidArgument { message: None, .. }
            | Self::NotFound { id: None, .. } => None,
        }
    }
}

impl fmt::Display for RequestCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "request {self:?}")
    }
}

impl StdError for RequestCause {}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum WireCause {
    Graph(GraphSignal),
    Jmap(JmapMethod),
    Imap(ImapResponseCode),
    Smtp(EnhancedStatusCode),
    Gmail(GmailSignal),
    GoogleCalendar(GmailSignal),
    GooglePeople(GmailSignal),
    GoogleDrive(GmailSignal),
    MalformedResponse {
        protocol: Protocol,
        detail: Option<DiagnosticText>,
    },
}

impl WireCause {
    fn detail(&self) -> Option<&str> {
        match self {
            Self::Graph(GraphSignal::Unknown { code })
            | Self::Jmap(JmapMethod::Unknown { code })
            | Self::GoogleCalendar(GmailSignal::Unknown { code })
            | Self::GooglePeople(GmailSignal::Unknown { code })
            | Self::GoogleDrive(GmailSignal::Unknown { code })
            | Self::Gmail(GmailSignal::Unknown { code }) => Some(code.as_str()),
            Self::Imap(ImapResponseCode::Unknown {
                value: Some(value), ..
            }) => Some(value.as_str()),
            Self::Smtp(code) => code.text.as_ref().map(DiagnosticText::as_str),
            Self::MalformedResponse {
                detail: Some(detail),
                ..
            } => Some(detail.as_str()),
            Self::Graph(_)
            | Self::Jmap(_)
            | Self::Imap(_)
            | Self::GoogleCalendar(_)
            | Self::GooglePeople(_)
            | Self::GoogleDrive(_)
            | Self::Gmail(_)
            | Self::MalformedResponse { detail: None, .. } => None,
        }
    }

    fn native_code(&self) -> Option<&str> {
        match self {
            Self::Graph(signal) => Some(signal.code()),
            Self::Jmap(method) => Some(method.code()),
            Self::Imap(code) => Some(code.code()),
            Self::Smtp(code) => code.enhanced.as_ref().map(DiagnosticText::as_str),
            Self::Gmail(signal)
            | Self::GoogleCalendar(signal)
            | Self::GooglePeople(signal)
            | Self::GoogleDrive(signal) => Some(signal.code()),
            Self::MalformedResponse { .. } => None,
        }
    }

    fn status(&self) -> Option<u16> {
        match self {
            Self::Smtp(code) => Some(code.reply),
            Self::Graph(_)
            | Self::Jmap(_)
            | Self::Imap(_)
            | Self::GoogleCalendar(_)
            | Self::GooglePeople(_)
            | Self::GoogleDrive(_)
            | Self::Gmail(_)
            | Self::MalformedResponse { .. } => None,
        }
    }
}

impl fmt::Display for WireCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "wire {self:?}")
    }
}

impl StdError for WireCause {}

/// Declares one provider wire vocabulary in one place: each named variant,
/// its canonical spelling, and any alias spellings the provider is known to
/// send. The enum, `code()`, `from_code()` and `KNOWN` are all generated from
/// the same list, so the two directions cannot drift apart and no variant can
/// be missing from the decoder.
///
/// These enums stay in the neutral crate on purpose: they are the typed
/// vocabulary consumers branch on without depending on each provider crate.
/// A provider-owned code behind a trait object would cost consumers typed
/// matching (and `Cause` its plain `Clone`/`Eq`), and an opaque string would
/// lose it entirely. Adding a provider code is therefore a change here.
macro_rules! wire_vocabulary {
    (
        $(#[$meta:meta])*
        $name:ident {
            $( $variant:ident => $code:literal $(| $alias:literal)* , )*
        }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Debug, Eq, PartialEq)]
        #[non_exhaustive]
        pub enum $name {
            $( $variant, )*
            /// A code outside the named vocabulary, as the protocol crate
            /// admitted it.
            Unknown { code: String },
        }

        impl $name {
            /// Every named variant, in declaration order.
            pub const KNOWN: &'static [Self] = &[$( Self::$variant ),*];

            /// Canonical spelling of the code. For a named variant this is the
            /// documented spelling, not necessarily the one received: an alias
            /// decodes to the same variant and reports the canonical form. The
            /// received spelling is kept in the error's own `native_code`.
            /// `Unknown` returns the admitted code as stored.
            #[must_use]
            pub fn code(&self) -> &str {
                match self {
                    $( Self::$variant => $code, )*
                    Self::Unknown { code } => code.as_str(),
                }
            }

            /// Decode a canonical or alias spelling to its named variant.
            /// `None` for anything else: the protocol crate decides what an
            /// unrecognized code becomes, including any shape check on it.
            #[must_use]
            pub fn from_code(code: &str) -> Option<Self> {
                match code {
                    $( $code $(| $alias)* => Some(Self::$variant), )*
                    _ => None,
                }
            }

            #[cfg(test)]
            fn spellings() -> Vec<(&'static str, Self)> {
                let mut all = Vec::new();
                $(
                    all.push(($code, Self::$variant));
                    $( all.push(($alias, Self::$variant)); )*
                )*
                all
            }
        }
    };
}

wire_vocabulary! {
    /// Microsoft Graph `error.code` vocabulary.
    GraphSignal {
        Gone => "Gone",
        InvalidAuthenticationToken => "InvalidAuthenticationToken",
        AccessDenied => "AccessDenied",
        Forbidden => "Forbidden",
        AccessRestricted => "AccessRestricted",
        ConditionalAccessBlocked => "ConditionalAccessBlocked",
        AdminConsentRequired => "AdminConsentRequired",
        MailboxNotEnabledForRestApi => "MailboxNotEnabledForRESTAPI",
        MailboxStoreUnavailable => "MailboxStoreUnavailable",
        ResyncRequired => "ResyncRequired",
        InvalidDeltaToken => "InvalidDeltaToken",
        // Microsoft has shipped both capitalizations in the wild.
        SyncStateNotFound => "SyncStateNotFound" | "syncStateNotFound",
        TooManyRequests => "TooManyRequests",
        GenericFileError => "GenericFileError",
        PreconditionFailed => "PreconditionFailed",
        NotFound => "NotFound",
    }
}

wire_vocabulary! {
    /// JMAP method-level, request-level and set-error type vocabulary.
    /// Protocol crates pick the variant by wire code, not by JMAP
    /// method-vs-set context; `Forbidden` and `AlreadyExists` are shared by
    /// both. `from_code` is a vocabulary lookup only: the JMAP crate decodes
    /// through its own typed protocol enums.
    JmapMethod {
        // Method-level errors (RFC 8620 section 3.6.2).
        ServerUnavailable => "serverUnavailable",
        ServerFail => "serverFail",
        ServerPartialFail => "serverPartialFail",
        UnknownMethod => "unknownMethod",
        InvalidArguments => "invalidArguments",
        InvalidResultReference => "invalidResultReference",
        Forbidden => "forbidden",
        AccountNotFound => "accountNotFound",
        AccountNotSupportedByMethod => "accountNotSupportedByMethod",
        AccountReadOnly => "accountReadOnly",
        RequestTooLarge => "requestTooLarge",
        CannotCalculateChanges => "cannotCalculateChanges",
        StateMismatch => "stateMismatch",
        AlreadyExists => "alreadyExists",
        FromAccountNotFound => "fromAccountNotFound",
        FromAccountNotSupportedByMethod => "fromAccountNotSupportedByMethod",
        AnchorNotFound => "anchorNotFound",
        UnsupportedSort => "unsupportedSort",
        UnsupportedFilter => "unsupportedFilter",
        TooManyChanges => "tooManyChanges",
        UnknownCapability => "unknownCapability",
        NotJson => "notJSON",
        NotRequest => "notRequest",
        Limit => "limit",
        // Set-error vocabulary (RFC 8620 section 5.3, RFC 8621).
        OverQuota => "overQuota",
        TooLarge => "tooLarge",
        RateLimit => "rateLimit",
        NotFound => "notFound",
        InvalidPatch => "invalidPatch",
        WillDestroy => "willDestroy",
        Singleton => "singleton",
        MailboxHasChild => "mailboxHasChild",
        MailboxHasEmail => "mailboxHasEmail",
        BlobNotFound => "blobNotFound",
        TooManyKeywords => "tooManyKeywords",
        TooManyMailboxes => "tooManyMailboxes",
        ForbiddenFrom => "forbiddenFrom",
        InvalidEmail => "invalidEmail",
        TooManyRecipients => "tooManyRecipients",
        NoRecipients => "noRecipients",
        InvalidRecipients => "invalidRecipients",
        ForbiddenMailFrom => "forbiddenMailFrom",
        ForbiddenToSend => "forbiddenToSend",
        CannotUnsend => "cannotUnsend",
        InvalidScript => "invalidScript",
        ScriptIsActive => "scriptIsActive",
        InvalidProperties => "invalidProperties",
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ImapResponseCode {
    Alert,
    BadCharset,
    Capability,
    Parse,
    PermanentFlags,
    ReadOnly,
    ReadWrite,
    TryCreate,
    UidNext,
    UidValidity,
    Unseen,
    AppendUid,
    CopyUid,
    HighestModSeq,
    Modified,
    NoModSeq,
    Closed,
    MailboxId,
    Unavailable,
    AuthenticationFailed,
    AuthorizationFailed,
    Expired,
    PrivacyRequired,
    ContactAdmin,
    NoPerm,
    InUse,
    ExpungeIssued,
    Corruption,
    ServerBug,
    ClientBug,
    Cannot,
    Limit,
    OverQuota,
    AlreadyExists,
    NonExistent,
    NewName,
    Referral,
    UrlMech,
    BadUrl,
    BadComparator,
    Annotate,
    Annotations,
    TempFail,
    MaxConvertMessages,
    MaxConvertParts,
    NoUpdate,
    NotificationOverflow,
    BadEvent,
    UndefinedFilter,
    UidNotSticky,
    NotSaved,
    HasChildren,
    UnknownCte,
    TooBig,
    CompressionActive,
    UseAttr,
    MetadataLongEntries,
    MetadataMaxSize,
    MetadataTooMany,
    MetadataNoPrivate,
    Unknown {
        code: String,
        value: Option<DiagnosticText>,
    },
}

impl ImapResponseCode {
    /// Canonical diagnostic response-code name, retaining the server spelling
    /// for unknown codes. Every named variant's name is a valid telemetry
    /// token.
    pub fn code(&self) -> &str {
        match self {
            Self::Alert => "ALERT",
            Self::BadCharset => "BADCHARSET",
            Self::Capability => "CAPABILITY",
            Self::Parse => "PARSE",
            Self::PermanentFlags => "PERMANENTFLAGS",
            Self::ReadOnly => "READ-ONLY",
            Self::ReadWrite => "READ-WRITE",
            Self::TryCreate => "TRYCREATE",
            Self::UidNext => "UIDNEXT",
            Self::UidValidity => "UIDVALIDITY",
            Self::Unseen => "UNSEEN",
            Self::AppendUid => "APPENDUID",
            Self::CopyUid => "COPYUID",
            Self::HighestModSeq => "HIGHESTMODSEQ",
            Self::Modified => "MODIFIED",
            Self::NoModSeq => "NOMODSEQ",
            Self::Closed => "CLOSED",
            Self::MailboxId => "MAILBOXID",
            Self::Unavailable => "UNAVAILABLE",
            Self::AuthenticationFailed => "AUTHENTICATIONFAILED",
            Self::AuthorizationFailed => "AUTHORIZATIONFAILED",
            Self::Expired => "EXPIRED",
            Self::PrivacyRequired => "PRIVACYREQUIRED",
            Self::ContactAdmin => "CONTACTADMIN",
            Self::NoPerm => "NOPERM",
            Self::InUse => "INUSE",
            Self::ExpungeIssued => "EXPUNGEISSUED",
            Self::Corruption => "CORRUPTION",
            Self::ServerBug => "SERVERBUG",
            Self::ClientBug => "CLIENTBUG",
            Self::Cannot => "CANNOT",
            Self::Limit => "LIMIT",
            Self::OverQuota => "OVERQUOTA",
            Self::AlreadyExists => "ALREADYEXISTS",
            Self::NonExistent => "NONEXISTENT",
            Self::NewName => "NEWNAME",
            Self::Referral => "REFERRAL",
            Self::UrlMech => "URLMECH",
            Self::BadUrl => "BADURL",
            Self::BadComparator => "BADCOMPARATOR",
            Self::Annotate => "ANNOTATE",
            Self::Annotations => "ANNOTATIONS",
            Self::TempFail => "TEMPFAIL",
            Self::MaxConvertMessages => "MAXCONVERTMESSAGES",
            Self::MaxConvertParts => "MAXCONVERTPARTS",
            Self::NoUpdate => "NOUPDATE",
            Self::NotificationOverflow => "NOTIFICATIONOVERFLOW",
            Self::BadEvent => "BADEVENT",
            Self::UndefinedFilter => "UNDEFINED-FILTER",
            Self::UidNotSticky => "UIDNOTSTICKY",
            Self::NotSaved => "NOTSAVED",
            Self::HasChildren => "HASCHILDREN",
            Self::UnknownCte => "UNKNOWN-CTE",
            Self::TooBig => "TOOBIG",
            Self::CompressionActive => "COMPRESSIONACTIVE",
            Self::UseAttr => "USEATTR",
            // RFC 5464 puts these on the wire as `METADATA <sub>`, an atom
            // plus an argument. The diagnostic name joins them with a hyphen
            // so it is a single token: IMAP translation uses `code()` as the
            // error's `native_code`, and the telemetry token check refuses a
            // space, which dropped all four codes from telemetry. The numeric
            // limits ride as support-only payload text in the wire spelling.
            Self::MetadataLongEntries => "METADATA-LONGENTRIES",
            Self::MetadataMaxSize => "METADATA-MAXSIZE",
            Self::MetadataTooMany => "METADATA-TOOMANY",
            Self::MetadataNoPrivate => "METADATA-NOPRIVATE",
            Self::Unknown { code, .. } => code.as_str(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct EnhancedStatusCode {
    /// SMTP numeric reply code (250, 550, etc.). Named `reply` to
    /// disambiguate from the dotted enhanced status (`X.Y.Z`), which
    /// lives in the `enhanced` field as a `DiagnosticText`.
    pub reply: u16,
    pub enhanced: Option<DiagnosticText>,
    /// Non-secret enhanced status components: (class, subject, detail).
    /// Consumers can inspect these without reading consent-tier diagnostics.
    pub components: Option<(u8, u16, u16)>,
    pub text: Option<DiagnosticText>,
}

impl EnhancedStatusCode {
    #[must_use]
    pub fn new(
        reply: u16,
        components: Option<(u8, u16, u16)>,
        text: Option<DiagnosticText>,
    ) -> Self {
        let enhanced = components.map(|(class, subject, detail)| {
            DiagnosticText::support_only(format!("{class}.{subject}.{detail}"))
        });
        Self {
            reply,
            enhanced,
            components,
            text,
        }
    }
}

wire_vocabulary! {
    /// Google API error `reason` vocabulary, shared by every Google surface
    /// (Gmail, Calendar, People, Drive). Aliases are the `google.rpc` status
    /// spellings Google sends in place of a reason for the same condition.
    GmailSignal {
        InvalidQuery => "invalidQuery",
        FailedPrecondition => "failedPrecondition",
        InvalidCredentials => "invalidCredentials",
        AuthError => "authError",
        QuotaExceeded => "quotaExceeded",
        DailyLimitExceeded => "dailyLimitExceeded",
        RateLimitExceeded => "rateLimitExceeded",
        UserRateLimitExceeded => "userRateLimitExceeded",
        Forbidden => "forbidden",
        NotFound => "notFound",
        PreconditionFailed => "preconditionFailed",
        BackendError => "backendError",
        HistoryNotFound => "historyNotFound",
        PubSubSubscriptionDeleted => "pubsubSubscriptionDeleted",
        PubSubSubscriptionExpired => "pubsubSubscriptionExpired",
        InvalidArgument => "invalidArgument" | "INVALID_ARGUMENT",
        InsufficientPermissions => "insufficientPermissions" | "ACCESS_TOKEN_SCOPE_INSUFFICIENT",
        DomainPolicy => "domainPolicy",
        ConditionNotMet => "conditionNotMet",
        NotAuthorizedToAccessThisResource => "notAuthorizedToAccessThisResource",
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct CauseSummary<'a> {
    pub kind: &'static str,
    pub detail: Option<&'a str>,
    pub transmission_state: Option<TransmissionState>,
    /// Set only when the attempt carries evidence beyond its state.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub answer: Option<AnswerEvidence>,
    pub status: Option<u16>,
    pub native_code: Option<&'a str>,
    pub transport_kind: Option<TransportErrorKind>,
    pub resource: Option<ResourceKind>,
    pub needed: Option<&'a str>,
    pub downgrade: Option<StrategyDowngrade>,
    pub capability_delta: Option<&'a CapabilityDelta>,
    pub batch_items: Option<&'a [BatchInputInvalidItem]>,
    pub operation: Option<AccountOperation>,
    pub field: Option<&'static str>,
}

impl<'a> CauseSummary<'a> {
    fn empty(kind: &'static str) -> Self {
        Self {
            kind,
            detail: None,
            transmission_state: None,
            answer: None,
            status: None,
            native_code: None,
            transport_kind: None,
            resource: None,
            needed: None,
            downgrade: None,
            capability_delta: None,
            batch_items: None,
            operation: None,
            field: None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct BatchInputInvalidItem {
    pub id: BatchItemId,
    pub reason: BatchInputInvalidReason,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[non_exhaustive]
pub enum BatchInputInvalidReason {
    Malformed,
    Duplicate,
    Empty,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every declared spelling decodes to its own variant, no spelling is
    /// claimed by two variants, every named variant reports a canonical
    /// spelling that decodes back to it, and `Unknown` never comes out of
    /// the decoder.
    macro_rules! assert_vocabulary {
        ($name:ident) => {{
            let spellings = $name::spellings();
            for (index, (spelling, variant)) in spellings.iter().enumerate() {
                assert_eq!(
                    $name::from_code(spelling).as_ref(),
                    Some(variant),
                    "{spelling} must decode to {variant:?}"
                );
                assert!(
                    spellings[index + 1..]
                        .iter()
                        .all(|(other, _)| other != spelling),
                    "{spelling} is declared twice"
                );
            }
            for variant in $name::KNOWN {
                assert_eq!($name::from_code(variant.code()).as_ref(), Some(variant));
            }
            assert_eq!($name::from_code("notAKnownCodeAnywhere"), None);
            let unknown = $name::Unknown {
                code: "notAKnownCodeAnywhere".into(),
            };
            assert_eq!(unknown.code(), "notAKnownCodeAnywhere");
        }};
    }

    #[test]
    fn provider_vocabularies_decode_every_declared_spelling() {
        assert_vocabulary!(GraphSignal);
        assert_vocabulary!(JmapMethod);
        assert_vocabulary!(GmailSignal);
    }

    #[test]
    fn aliases_normalize_to_the_canonical_spelling() {
        for (alias, canonical) in [
            ("syncStateNotFound", "SyncStateNotFound"),
            ("MailboxNotEnabledForRESTAPI", "MailboxNotEnabledForRESTAPI"),
        ] {
            let signal = GraphSignal::from_code(alias).expect("known Graph code");
            assert_eq!(signal.code(), canonical);
        }
        for (alias, canonical) in [
            ("INVALID_ARGUMENT", "invalidArgument"),
            ("ACCESS_TOKEN_SCOPE_INSUFFICIENT", "insufficientPermissions"),
        ] {
            let signal = GmailSignal::from_code(alias).expect("known Google code");
            assert_eq!(signal.code(), canonical);
        }
    }

    #[test]
    fn cause_chain_preserves_order() {
        let chain = CauseChain::new(vec![
            Cause::Attempt(AttemptCause::new(TransmissionState::InFlight)),
            Cause::Wire(WireCause::Jmap(JmapMethod::StateMismatch)),
        ]);

        assert!(matches!(
            chain.outermost(),
            Cause::Attempt(AttemptCause {
                transmission_state: TransmissionState::InFlight,
                ..
            })
        ));
        assert!(matches!(
            chain.root(),
            Cause::Wire(WireCause::Jmap(JmapMethod::StateMismatch))
        ));
        assert_eq!(chain.iter().count(), 2);
    }

    #[test]
    fn cause_chain_rejects_empty_input() {
        assert!(CauseChain::try_new(Vec::new()).is_none());
    }

    #[test]
    fn cause_summary_carries_attempt_state() {
        let cause = Cause::Attempt(AttemptCause::new(TransmissionState::Acknowledged));

        assert_eq!(
            cause.summary().transmission_state,
            Some(TransmissionState::Acknowledged)
        );
    }

    #[test]
    fn cause_summary_preserves_structured_internal_evidence() {
        let items = vec![BatchInputInvalidItem {
            id: BatchItemId("duplicate".into()),
            reason: BatchInputInvalidReason::Duplicate,
        }];
        let request = Cause::Request(RequestCause::BatchInputInvalid { items });
        assert_eq!(request.summary().batch_items.expect("items").len(), 1);

        let access = Cause::Access(AccessCause::PermissionDenied {
            resource: Some(ResourceKind::Calendar),
        });
        assert_eq!(access.summary().resource, Some(ResourceKind::Calendar));

        let state = Cause::State(StateCause::StrategyFailure {
            downgrade: StrategyDowngrade::QResyncToCondstore,
        });
        assert_eq!(
            state.summary().downgrade,
            Some(StrategyDowngrade::QResyncToCondstore)
        );
    }
}

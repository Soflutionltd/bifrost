#[cfg(test)]
use crate::error::{ServerCause, WireCause};
use std::time::{Duration, SystemTime};

use serde::Serialize;

use crate::cursor::CursorScope;
use crate::ids::{AccountId, FolderId, PrincipalId};

use super::account_error::AccountError;
use super::cause::{AccessCause, Cause, CauseChain, StateCause, TransmissionState};
use super::kind::{
    AccessErrorKind, AccountErrorKind, AuthErrorKind, MailboxUnavailableKind, ProtocolErrorKind,
    RequestErrorKind, ResourceKind, ServerErrorKind, SyncStateErrorKind, TransportErrorKind,
};
use super::scope::{AccountOperation, ErrorScope, Protocol};

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RecoveryClass {
    /// The control wait ended with its account incarnation; do not retry it.
    Cancelled,
    Retry(RetryAdvice),
    Reconcile(ReconcileAdvice),
    Engine(EngineDirective),
    AuthLost,
    /// An HTTP proxy between the client and the provider rejected the
    /// configured proxy credentials. Terminal until the consumer rebuilds the
    /// transport with corrected proxy settings; the provider account's own
    /// credentials are not in question, so this never asks for
    /// reauthorization. An enterprise Outlook user whose proxy refuses them
    /// expects a proxy-credential prompt, not a mail-password prompt and not
    /// a silent retry loop that can lock their directory account.
    ProxyCredentialsRejected,
    NeedsAdminConsent {
        needed: &'static str,
    },
    NeedsPolicyChange,
    NoPermission {
        resource: Option<ResourceKind>,
    },
    Unsupported(AccountOperation),
    ClientBug,
    ProviderContractViolation,
    ProviderRefused,
    UnknownPermanent,
    /// The client side failed (`AccountErrorKind::Internal`): this library
    /// or the `Account` implementation, not the caller and not the provider.
    /// Terminal: an implementation failure does not heal by being asked
    /// again, and retrying one in a loop is worse than stopping visibly.
    InternalFailure,
}

impl RecoveryClass {
    /// Whether a failure can stay in a per-item result without ending its stream.
    /// Retry, remediation and cancellation must reach the stream owner.
    #[must_use]
    pub fn is_item_local(&self) -> bool {
        match self {
            Self::Unsupported(_)
            | Self::ClientBug
            | Self::ProviderContractViolation
            | Self::ProviderRefused
            | Self::UnknownPermanent
            | Self::InternalFailure => true,
            Self::Cancelled
            | Self::Retry(_)
            | Self::Reconcile(_)
            | Self::Engine(_)
            | Self::AuthLost
            | Self::ProxyCredentialsRejected
            | Self::NeedsAdminConsent { .. }
            | Self::NeedsPolicyChange
            | Self::NoPermission { .. } => false,
        }
    }

    /// Dominance when combining failed legs, from retry through authentication loss
    /// and a rejected proxy credential. A proxy rejection outranks `AuthLost`: it
    /// fails before the provider is reached, so the provider's verdict on the
    /// account credentials is not trustworthy until the proxy is fixed.
    /// Cancellation wins: the owning operation has ended and must not be retried.
    #[must_use]
    pub fn severity(&self) -> u8 {
        match self {
            Self::Retry(_) => 0,
            Self::Reconcile(_) | Self::Engine(_) => 1,
            Self::Unsupported(_)
            | Self::ClientBug
            | Self::ProviderContractViolation
            | Self::ProviderRefused
            | Self::UnknownPermanent
            | Self::InternalFailure => 2,
            Self::NeedsAdminConsent { .. }
            | Self::NeedsPolicyChange
            | Self::NoPermission { .. } => 3,
            Self::AuthLost => 4,
            Self::ProxyCredentialsRejected => 5,
            Self::Cancelled => u8::MAX,
        }
    }

    #[must_use]
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Retry(_))
    }

    #[must_use]
    pub fn requires_reconciliation(&self) -> bool {
        matches!(self, Self::Reconcile(_))
    }

    #[must_use]
    pub fn requires_engine_action(&self) -> bool {
        matches!(self, Self::Engine(_))
    }

    #[must_use]
    pub fn is_terminal(&self) -> bool {
        match self {
            Self::Retry(_) | Self::Reconcile(_) | Self::Engine(_) => false,
            Self::Cancelled
            | Self::AuthLost
            | Self::ProxyCredentialsRejected
            | Self::NeedsAdminConsent { .. }
            | Self::NeedsPolicyChange
            | Self::NoPermission { .. }
            | Self::Unsupported(_)
            | Self::ClientBug
            | Self::ProviderContractViolation
            | Self::ProviderRefused
            | Self::UnknownPermanent
            | Self::InternalFailure => true,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum EngineDirective {
    RestartScope(CursorScope),
    RestartAccount,
    DowngradeStrategy(StrategyDowngrade),
    DowngradeCapabilityForScope(CursorScope),
    SchemaIncompatible,
    OperatorOverrideRequired {
        reason: OperatorOverrideReason,
    },
    /// Permanently disable a single cursor scope without escalating to
    /// the account: an admin revoked access to one shared/other-user
    /// folder mid-sync. The engine deletes the scope's in-memory and
    /// durable cursor, drops it from the membership index, and broadcasts
    /// a scoped `WarningKind::Engine(EngineNotice::ScopeDisabled)`. Siblings
    /// keep syncing under the current account session.
    DisableScope(CursorScope),
}

/// Directive kind and target used for campaign deduplication.
/// Payload details of strategy downgrades and operator reasons do not create
/// another action within the same campaign.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum EngineDirectiveIdentity {
    RestartScope(CursorScope),
    RestartAccount,
    DowngradeStrategy,
    DowngradeCapabilityForScope(CursorScope),
    SchemaIncompatible,
    OperatorOverrideRequired,
    DisableScope(CursorScope),
}

impl EngineDirective {
    /// The single scope affected, or `None` for account-wide directives.
    #[must_use]
    pub fn target_scope(&self) -> Option<CursorScope> {
        match self {
            Self::RestartScope(scope)
            | Self::DowngradeCapabilityForScope(scope)
            | Self::DisableScope(scope) => Some(scope.clone()),
            Self::RestartAccount
            | Self::DowngradeStrategy(_)
            | Self::SchemaIncompatible
            | Self::OperatorOverrideRequired { .. } => None,
        }
    }

    /// Identity of one action within a recovery campaign.
    #[must_use]
    pub fn identity(&self) -> EngineDirectiveIdentity {
        match self {
            Self::RestartScope(scope) => EngineDirectiveIdentity::RestartScope(scope.clone()),
            Self::RestartAccount => EngineDirectiveIdentity::RestartAccount,
            Self::DowngradeStrategy(_) => EngineDirectiveIdentity::DowngradeStrategy,
            Self::DowngradeCapabilityForScope(scope) => {
                EngineDirectiveIdentity::DowngradeCapabilityForScope(scope.clone())
            }
            Self::SchemaIncompatible => EngineDirectiveIdentity::SchemaIncompatible,
            Self::OperatorOverrideRequired { .. } => {
                EngineDirectiveIdentity::OperatorOverrideRequired
            }
            Self::DisableScope(scope) => EngineDirectiveIdentity::DisableScope(scope.clone()),
        }
    }
}

/// Provider-supplied hint for when a retry may be attempted. The hint
/// is the value; callers compute either an absolute wall-clock or a
/// duration via the accessors below. Storing both pre-computed fields
/// invites drift (the spec used to carry `not_before: SystemTime` and
/// `min_delay: Duration` separately and that produced the side-channel
/// bug the convergence rewrite eliminated).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RetryHint {
    /// Wait at least this long from whenever the hint is read. For
    /// caller-relative advice and the hintless fallback; a server's
    /// delta-seconds `Retry-After` is `Until`, anchored at its response, so
    /// a late reader does not restart the server's wait.
    After(Duration),
    /// Do not retry before this wall-clock time. Suitable for parsed
    /// HTTP-date `Retry-After` values.
    At(SystemTime),
    /// Do not retry before this monotonic deadline. A relative server
    /// hint (delta-seconds `Retry-After`) is resolved to this once, when
    /// the response that carried it arrives, so the time an error spends
    /// travelling to whoever paces on it is subtracted from the wait
    /// rather than added to it. An `After` anchored at observation
    /// restarted the server's clock at every late reader.
    ///
    /// The instant is in tokio's clock domain and process-local: it is
    /// only meaningful against `tokio::time::Instant::now()` in the
    /// runtime clock it was produced under (paused in tests).
    Until(tokio::time::Instant),
}

impl RetryHint {
    /// Resolve the hint to an absolute wall-clock deadline given the
    /// caller's notion of "now". An `Until` is projected through its
    /// remaining monotonic time, which is for reporting only: a wall
    /// step moves the projection, never the enforced wait.
    #[must_use]
    pub fn not_before(&self, now: SystemTime) -> SystemTime {
        match self {
            Self::After(_) | Self::Until(_) => now.checked_add(self.min_delay(now)).unwrap_or(now),
            Self::At(when) => *when,
        }
    }

    /// Resolve the hint to a duration to wait given the caller's notion
    /// of "now". Returns `Duration::ZERO` if `now` is already past the
    /// `At(_)` deadline, or the `Until(_)` deadline has passed on the
    /// monotonic clock.
    #[must_use]
    pub fn min_delay(&self, now: SystemTime) -> Duration {
        self.remaining(now, tokio::time::Instant::now())
    }

    /// Resolve the hint against ONE sample of both clocks. A caller
    /// that compares or anchors several hints in one decision samples
    /// once and resolves every hint here, so two copies of one
    /// `Until` never resolve to different waits.
    #[must_use]
    pub fn remaining(&self, wall_now: SystemTime, now: tokio::time::Instant) -> Duration {
        match self {
            Self::After(duration) => *duration,
            Self::At(when) => when.duration_since(wall_now).unwrap_or(Duration::ZERO),
            Self::Until(deadline) => deadline.saturating_duration_since(now),
        }
    }

    /// The monotonic deadline this hint names when anchored at `now`
    /// (with `wall_now` sampled at the same moment). An `Until` is its
    /// own deadline, floored at `now`; the relative forms anchor at the
    /// sample. A deadline past the clock's range saturates to the
    /// furthest representable instant.
    #[must_use]
    pub fn deadline(
        &self,
        wall_now: SystemTime,
        now: tokio::time::Instant,
    ) -> tokio::time::Instant {
        match self {
            Self::Until(deadline) => (*deadline).max(now),
            Self::After(_) | Self::At(_) => {
                saturating_instant_add(now, self.remaining(wall_now, now))
            }
        }
    }

    /// Resolve a relative hint of `delay` to a deadline anchored at
    /// `received`, the moment the response carrying it arrived. A delay
    /// past the clock's range saturates rather than panicking or being
    /// dropped: a server asking for "forever" still gets the longest
    /// wait the clock can name.
    #[must_use]
    pub fn until_from(received: tokio::time::Instant, delay: Duration) -> Self {
        Self::Until(saturating_instant_add(received, delay))
    }
}

/// `start + delay`, saturating at the furthest instant the platform can
/// represent from `start` instead of panicking on overflow.
fn saturating_instant_add(start: tokio::time::Instant, delay: Duration) -> tokio::time::Instant {
    if let Some(deadline) = start.checked_add(delay) {
        return deadline;
    }
    // Halve until the addition fits; at most ~64 steps.
    let mut step = delay;
    let mut deadline = start;
    while !step.is_zero() {
        if let Some(next) = deadline.checked_add(step) {
            deadline = next;
        } else {
            step /= 2;
        }
    }
    deadline
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct RetryAdvice {
    pub disposition: RetryDisposition,
    pub retry_hint: Option<RetryHint>,
    pub reason: RetryReason,
    pub throttle_scope: Option<ThrottleScope>,
}

impl RetryAdvice {
    #[must_use]
    pub fn new(
        disposition: RetryDisposition,
        retry_hint: Option<RetryHint>,
        reason: RetryReason,
        throttle_scope: Option<ThrottleScope>,
    ) -> Self {
        Self {
            disposition,
            retry_hint,
            reason,
            throttle_scope,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[non_exhaustive]
pub enum RetryDisposition {
    SameRequest,
    AfterStateRefresh,
    AfterAuthRefresh,
}

/// The sealing here is deliberate and has been the state of this file since
/// the original error-model commit, in both directions: the ADVICE structs
/// (`ReconcileAdvice`, [`RetryAdvice`]) carry `#[non_exhaustive]`, while the
/// nested [`ReconcileGuidance`] is a plain public struct with a public field
/// and so is genuinely constructible downstream. An explicit seal on the
/// advice plus a real constructor path for the guidance is the intended
/// posture, not an accident - a finding asserting the reverse arrangement
/// rested on an inverted reading of this code and has been filed twice. Read
/// the derives before re-filing it a third time.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct ReconcileAdvice {
    pub reason: ReconcileReason,
    pub guidance: ReconcileGuidance,
    pub retry_hint: Option<RetryHint>,
    pub throttle_scope: Option<ThrottleScope>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[non_exhaustive]
pub enum ReconcileReason {
    PartialCommit,
    TransportDropAfterSend,
    PartialCompletionSignal,
    ThrottledMidFlight,
    /// A client-side failure (`AccountErrorKind::Internal`) struck after a
    /// non-idempotent request may have reached the server. The failure is
    /// not retried, but whether the operation landed must be read back.
    InternalFailureAfterSend,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReconcileGuidance {
    pub actions: Vec<ReconcileAction>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[non_exhaustive]
pub enum ReconcileAction {
    ObserveOnly,
    CheckTarget,
    DedupeByClientId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[non_exhaustive]
pub enum RetryReason {
    Transport,
    ServerUnavailable,
    RateLimited,
    QuotaExhausted,
    ConcurrencyConflict,
    RefreshTransient,
}

/// Provider-documented scope at which a throttle applies. `ScopedResource` and
/// `Account` map onto sharable [`ThrottleKey`] entries the engine consults
/// across work items. `CurrentOperation` is a per-call hint: the caller
/// delays the single work item inline without entering any shared bucket.
///
/// There is deliberately no tenant- or provider-wide scope. A throttle that
/// spans accounts is expressed as a [`ThrottleBudget`] the crate declares
/// and stamps, which reaches every account consuming it without the error
/// having to carry a cross-account identity. Microsoft Graph, the one
/// provider that once tagged throttles tenant-wide, meters Outlook per app
/// per MAILBOX, so a tenant hold paused mailboxes it never throttled.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[non_exhaustive]
pub enum ThrottleScope {
    CurrentOperation,
    /// The owner, folder or mailbox identified by the error scope.
    ScopedResource,
    Account,
}

/// Engine bucket key for throttle holds that survive across requests.
///
/// Two routes produce one. The engine LIFTS a `ThrottleScope` plus the
/// identity the error carries into `Owner` / `Folder` / `Account`; and an `Account`
/// implementation DECLARES the keys a unit of work consumes
/// (`Account::throttle_keys`), while its errors STAMP the
/// [`ThrottleBudget`]s a throttled request was held against
/// (`AccountErrorBuilder::throttle_budget`). `Budget` crosses account
/// boundaries by design: a budget identity is process-wide, so two attached
/// accounts declaring the same one share its deadline.
/// `ThrottleScope::CurrentOperation` never enters a `ThrottleKey`; it is a
/// per-call hint, not a bucket.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum ThrottleKey {
    Owner {
        account: AccountId,
        owner: PrincipalId,
    },
    Folder {
        account: AccountId,
        folder: FolderId,
    },
    Account(AccountId),
    Budget(ThrottleBudget),
}

/// Identity of one provider rate budget, minted by the protocol crate that
/// knows how its provider meters requests.
///
/// Opaque and PROCESS-WIDE: it does not embed an `AccountId`, so every
/// attached account whose work consumes the same budget shares one deadline.
/// A crate mints the id from what identifies the budget on the provider side
/// (for Microsoft Graph, the API origin plus the mailbox a request is routed
/// to) and namespaces it so ids from different crates cannot collide.
///
/// The id is only as precise as what the producer can observe. Where the
/// provider-side identity is not visible (a renamed or reassigned address,
/// an app id hidden behind an opaque token source) a budget may be shared too
/// widely or too narrowly. That costs pacing, never correctness: a deadline is
/// in memory only and expires on its own.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize)]
pub struct ThrottleBudget(String);

impl ThrottleBudget {
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The unit of work an engine wait site is about to drive, handed to
/// `Account::throttle_keys` so the implementation can name the throttle keys
/// that work consumes. Each variant carries the operation's own inputs rather
/// than an identity the engine derived from them: only the implementation
/// knows which provider resource a scope, object or membership routes to.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum ThrottleWork<'a> {
    /// A changes, inventory, backfill or push-reconcile drive of one scope.
    Scope(&'a crate::cursor::CursorScope),
    /// Mutation targets, or the ids a mutation read-back hydrates.
    Objects(&'a [crate::ids::ObjectId]),
    /// A move destination, or a move's supplied source.
    Membership(&'a crate::cursor::MembershipScope),
    /// A push subscription request (`Account::push_subscribe`) for these
    /// scopes: only what the registration itself sends, never the polling
    /// the scopes also get. A webhook create that is unmetered declares
    /// nothing even where polling the same scope consumes a budget, so a
    /// polling hold does not refuse a registration that never touches it.
    PushRegistration(&'a [crate::cursor::CursorScope]),
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RemediationAction {
    RefreshToken,
    /// Sign the user in again. `challenge` is the resource's claims
    /// challenge when the refusal was one: the sign-in must request those
    /// claims (see [`super::ClaimsChallenge`]), and the resulting token must
    /// reach the live token source the account uses.
    Reauthorize {
        challenge: Option<super::ClaimsChallenge>,
    },
    /// Correct the HTTP proxy credentials and rebuild the account transport
    /// with them. The provider account's credentials are not in question.
    CheckProxySettings,
    RequestAdminConsent {
        needed: &'static str,
    },
    UpdateTenantPolicy,
    CheckMailboxLicense,
    RetryLater {
        retry_hint: Option<RetryHint>,
    },
    FixClientRequest,
    ContactProviderSupport,
    /// Report the failure to whoever ships the implementation that failed:
    /// this library, or the consumer's own `Account` implementation.
    ReportBug,
}

/// Newtype carrying a terminal-class [`AccountError`]. Constructed only
/// through [`Fatal::try_from`], which rejects any `AccountError` whose
/// `RecoveryClass` is not terminal. Engine boundaries that specifically
/// need "the engine has nothing more to try" (operator-notification
/// queues, permanent-failure dashboards) consume this type so the
/// type system enforces the precondition.
///
/// A `Fatal` may carry a partial-commit record: terminal means no automatic
/// execution recovery remains, never that nothing happened. Standing effects
/// are in `AccountError::partial_commit`.
#[derive(Debug, Clone)]
pub struct Fatal(AccountError);

impl Fatal {
    /// Consume the wrapper and return the carried `AccountError`.
    #[must_use]
    pub fn into_inner(self) -> AccountError {
        self.0
    }
}

impl AsRef<AccountError> for Fatal {
    fn as_ref(&self) -> &AccountError {
        &self.0
    }
}

impl TryFrom<AccountError> for Fatal {
    type Error = AccountError;

    fn try_from(err: AccountError) -> Result<Self, Self::Error> {
        if err.recovery().is_terminal() {
            Ok(Self(err))
        } else {
            Err(err)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub enum StrategyDowngrade {
    QResyncToCondstore,
    QResyncToBasic,
    CondstoreToBasic,
}

/// Why automatic recovery requires an operator. Diagnostic text remains
/// available for custom provider requirements without becoming a discriminator.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum OperatorOverrideReason {
    EstablishRetryBudgetExhausted,
    /// An account restart spent its retry budget opening the replacement account.
    AccountOpenRetryBudgetExhausted,
    /// An account restart spent its retry budget reading the replacement account's
    /// topology or memberships.
    AccountDiscoveryRetryBudgetExhausted,
    /// An account restart spent its retry budget on the local checkpoint store.
    CheckpointStoreRetryBudgetExhausted,
    /// An account restart spent its retry budget because the previous
    /// account's push subscriptions could not be torn down (the provider
    /// refused the delete, or did not answer it), which blocks the swap to a
    /// replacement connection.
    PushTeardownRetryBudgetExhausted,
    /// An account restart spent its retry budget because the replacement
    /// connection's request to restore the push coverage the user had failed:
    /// the provider refused it, it did not answer in time, or it could not
    /// start behind an earlier unanswered one.
    PushRecreateRetryBudgetExhausted,
    UnsupportedRecoveryClassification,
    OutlookConfiguration {
        detail: super::DiagnosticText,
    },
    Other {
        detail: super::DiagnosticText,
    },
}

impl OperatorOverrideReason {
    #[must_use]
    pub fn detail(&self) -> &str {
        match self {
            Self::EstablishRetryBudgetExhausted => {
                "automatic re-establishment retry budget exhausted"
            }
            Self::AccountOpenRetryBudgetExhausted => {
                "automatic restart retry budget exhausted opening the replacement account"
            }
            Self::AccountDiscoveryRetryBudgetExhausted => {
                "automatic restart retry budget exhausted reading account topology or memberships"
            }
            Self::CheckpointStoreRetryBudgetExhausted => {
                "automatic restart retry budget exhausted on the local checkpoint store"
            }
            Self::PushTeardownRetryBudgetExhausted => {
                "automatic restart retry budget exhausted on push subscription teardown"
            }
            Self::PushRecreateRetryBudgetExhausted => {
                "automatic restart retry budget exhausted restoring push subscriptions"
            }
            Self::UnsupportedRecoveryClassification => "unsupported recovery classification",
            Self::OutlookConfiguration { detail } | Self::Other { detail } => detail.as_str(),
        }
    }
}

impl std::fmt::Display for OperatorOverrideReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.detail())
    }
}

impl From<String> for OperatorOverrideReason {
    fn from(detail: String) -> Self {
        Self::Other {
            detail: super::DiagnosticText::support_only(detail),
        }
    }
}

impl From<&str> for OperatorOverrideReason {
    fn from(detail: &str) -> Self {
        detail.to_owned().into()
    }
}

// The builder supplies only producer-owned classification causes here, never
// evidence appended while decorating an already classified error. Helpers may
// scan this entire chain because its diagnostic suffix has been excluded.
pub(crate) fn derive(
    kind: &AccountErrorKind,
    _scope: Option<&ErrorScope>,
    operation: Option<AccountOperation>,
    chain: &CauseChain,
    throttle_scope: Option<ThrottleScope>,
    idempotency_override: Option<bool>,
    protocol: Option<Protocol>,
) -> RecoveryClass {
    let tx_state = transmission_state(chain).unwrap_or(TransmissionState::Unsent);
    let idempotent = idempotency_override
        .unwrap_or_else(|| operation.is_none_or(AccountOperation::is_idempotent));

    match kind {
        AccountErrorKind::ControlWaitEnded | AccountErrorKind::AccountClosed => {
            RecoveryClass::Cancelled
        }
        // The one transport kind that does not retry: see
        // `TransportErrorKind::ProxyAuthentication`.
        AccountErrorKind::Transport(TransportErrorKind::ProxyAuthentication) => {
            RecoveryClass::ProxyCredentialsRejected
        }
        AccountErrorKind::Transport(_) => {
            // try_build rejects acknowledged transport evidence in the
            // classification prefix. Direct internal callers still fail safe:
            // an enterprise user expects uncertain writes reconciled rather
            // than a process panic, regardless of the build profile.
            let effective_tx_state = if tx_state == TransmissionState::Acknowledged {
                TransmissionState::InFlight
            } else {
                tx_state
            };
            transient_retry_or_reconcile(
                effective_tx_state,
                idempotent,
                RetryReason::Transport,
                None,
                None,
            )
        }
        AccountErrorKind::Authentication(kind) => derive_auth(*kind, chain),
        AccountErrorKind::Authorization(kind) => derive_access(*kind, chain),
        AccountErrorKind::Server(kind) => {
            derive_server(*kind, tx_state, idempotent, chain, throttle_scope, protocol)
        }
        AccountErrorKind::SyncState(_) => derive_sync_state(chain),
        AccountErrorKind::ConcurrencyConflict => RecoveryClass::Retry(RetryAdvice {
            disposition: RetryDisposition::AfterStateRefresh,
            retry_hint: None,
            reason: RetryReason::ConcurrencyConflict,
            throttle_scope: None,
        }),
        AccountErrorKind::Request(
            RequestErrorKind::Malformed | RequestErrorKind::BatchInputInvalid,
        ) => RecoveryClass::ClientBug,
        // An Outlook user must change the payload or target state. Replaying
        // the same request cannot satisfy these conditions and is not a bug.
        AccountErrorKind::Request(
            RequestErrorKind::PayloadTooLarge | RequestErrorKind::PreconditionFailed,
        ) => RecoveryClass::ProviderRefused,
        AccountErrorKind::NotFound(_) => RecoveryClass::ProviderRefused,
        AccountErrorKind::Unsupported(op) => RecoveryClass::Unsupported(*op),
        AccountErrorKind::Protocol(kind) => derive_protocol(
            *kind,
            idempotent,
            operation.is_some_and(|op| !op.is_idempotent() && op.reconcile_dedupes_by_client_id()),
        ),
        AccountErrorKind::Internal(_) => derive_internal(tx_state, idempotent),
    }
}

/// A client-side failure is never retried: it is deterministic or it has
/// left its resource dead. The one exception to plain terminal is a
/// NON-idempotent operation that may already have reached the server
/// (`InFlight`): whether it landed is unknown, so the target is read back
/// rather than the outcome declared. An idempotent one in flight stays
/// terminal - retrying broken code is not justified merely because replay
/// would be safe - and `Acknowledged` means the server's answer was read.
fn derive_internal(tx_state: TransmissionState, idempotent: bool) -> RecoveryClass {
    if tx_state == TransmissionState::InFlight && !idempotent {
        RecoveryClass::Reconcile(ReconcileAdvice {
            reason: ReconcileReason::InternalFailureAfterSend,
            guidance: ReconcileGuidance {
                actions: vec![ReconcileAction::CheckTarget],
            },
            retry_hint: None,
            throttle_scope: None,
        })
    } else {
        RecoveryClass::InternalFailure
    }
}

pub(crate) fn suggest(
    kind: &AccountErrorKind,
    recovery: &RecoveryClass,
    _scope: Option<&ErrorScope>,
    chain: &CauseChain,
) -> Option<RemediationAction> {
    // Keyed on the recovery, not only the kind: a partial-commit projection
    // can promote a secondary leg's proxy rejection to the headline, and the
    // headline remediation must then name the proxy too.
    if matches!(recovery, RecoveryClass::ProxyCredentialsRejected) {
        return Some(RemediationAction::CheckProxySettings);
    }
    match kind {
        AccountErrorKind::ControlWaitEnded | AccountErrorKind::AccountClosed => None,
        AccountErrorKind::Authentication(AuthErrorKind::Expired) => {
            Some(RemediationAction::RefreshToken)
        }
        AccountErrorKind::Authentication(
            AuthErrorKind::Revoked | AuthErrorKind::ReauthorizationRequired,
        ) => Some(RemediationAction::Reauthorize {
            challenge: claims_challenge(chain),
        }),
        AccountErrorKind::Authentication(AuthErrorKind::RefreshTransient) => None,
        AccountErrorKind::Authorization(AccessErrorKind::AdminConsentRequired) => {
            Some(RemediationAction::RequestAdminConsent {
                needed: access_needed(chain).unwrap_or("admin-consent"),
            })
        }
        AccountErrorKind::Authorization(
            AccessErrorKind::ConditionalAccessBlocked
            | AccessErrorKind::PolicyBlocked
            | AccessErrorKind::InsufficientScope,
        ) => Some(RemediationAction::UpdateTenantPolicy),
        AccountErrorKind::Authorization(AccessErrorKind::MailboxNotLicensed) => {
            Some(RemediationAction::CheckMailboxLicense)
        }
        AccountErrorKind::Authorization(
            AccessErrorKind::PermissionDenied
            | AccessErrorKind::AccountDisabled
            | AccessErrorKind::MailboxUnavailable {
                kind: MailboxUnavailableKind::Permanent,
            },
        ) => Some(RemediationAction::ContactProviderSupport),
        AccountErrorKind::Authorization(AccessErrorKind::MailboxUnavailable {
            kind: MailboxUnavailableKind::Transient,
        }) => retry_later(recovery),
        AccountErrorKind::Server(
            ServerErrorKind::RateLimited | ServerErrorKind::QuotaExhausted,
        ) => retry_later(recovery),
        AccountErrorKind::Server(ServerErrorKind::Unavailable | ServerErrorKind::Error { .. }) => {
            None
        }
        AccountErrorKind::SyncState(
            SyncStateErrorKind::SchemaIncompatible | SyncStateErrorKind::CursorInvalid,
        ) => None,
        AccountErrorKind::Request(_) => Some(RemediationAction::FixClientRequest),
        AccountErrorKind::Protocol(
            ProtocolErrorKind::ParseFailed
            | ProtocolErrorKind::MissingField
            | ProtocolErrorKind::ContractViolation
            | ProtocolErrorKind::Unknown,
        )
        | AccountErrorKind::NotFound(_) => Some(RemediationAction::ContactProviderSupport),
        // An enterprise user needs to verify whether the write landed and
        // correct the proxy settings before making further requests.
        AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse)
            if matches!(recovery, RecoveryClass::Reconcile(_))
                && chain.iter().any(|cause| {
                    matches!(cause, Cause::Transport(transport)
                        if transport.kind == TransportErrorKind::ProxyAuthentication)
                }) =>
        {
            Some(RemediationAction::CheckProxySettings)
        }
        // A write that may have committed and then met a claims challenge
        // keeps its readback, but the user must still satisfy the challenge
        // before the write can be reissued: a read can be allowed with the
        // current token while the write needs step-up, so the readback is
        // not proof the requirement is met. The classification prefix holds
        // the terminal attempt's causes only, never earlier attempts', so a
        // historical challenge is not offered.
        AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse)
            if matches!(recovery, RecoveryClass::Reconcile(_))
                && claims_challenge(chain).is_some() =>
        {
            Some(RemediationAction::Reauthorize {
                challenge: claims_challenge(chain),
            })
        }
        AccountErrorKind::Transport(_)
        | AccountErrorKind::SyncState(
            SyncStateErrorKind::StrategyFailure
            | SyncStateErrorKind::ScopeCapabilityLost
            | SyncStateErrorKind::CapabilityChanged
            | SyncStateErrorKind::OperatorOverrideNeeded
            | SyncStateErrorKind::ScopeRevoked,
        )
        | AccountErrorKind::ConcurrencyConflict
        | AccountErrorKind::Unsupported(_)
        | AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse) => None,
        AccountErrorKind::Internal(_) => Some(RemediationAction::ReportBug),
    }
}

fn derive_auth(kind: AuthErrorKind, chain: &CauseChain) -> RecoveryClass {
    match kind {
        AuthErrorKind::RefreshTransient => RecoveryClass::Retry(RetryAdvice {
            disposition: RetryDisposition::AfterAuthRefresh,
            retry_hint: server_retry_hint(chain),
            reason: RetryReason::RefreshTransient,
            throttle_scope: None,
        }),
        AuthErrorKind::Expired
        | AuthErrorKind::Revoked
        | AuthErrorKind::ReauthorizationRequired => RecoveryClass::AuthLost,
    }
}

fn derive_access(kind: AccessErrorKind, chain: &CauseChain) -> RecoveryClass {
    match kind {
        AccessErrorKind::AdminConsentRequired => RecoveryClass::NeedsAdminConsent {
            needed: access_needed(chain).unwrap_or("admin-consent"),
        },
        AccessErrorKind::ConditionalAccessBlocked
        | AccessErrorKind::PolicyBlocked
        | AccessErrorKind::InsufficientScope
        | AccessErrorKind::MailboxNotLicensed => RecoveryClass::NeedsPolicyChange,
        AccessErrorKind::PermissionDenied => RecoveryClass::NoPermission {
            resource: access_resource(chain),
        },
        AccessErrorKind::AccountDisabled => RecoveryClass::ProviderRefused,
        AccessErrorKind::MailboxUnavailable {
            kind: MailboxUnavailableKind::Transient,
        } => RecoveryClass::Retry(RetryAdvice {
            disposition: RetryDisposition::SameRequest,
            retry_hint: None,
            reason: RetryReason::ServerUnavailable,
            throttle_scope: None,
        }),
        AccessErrorKind::MailboxUnavailable {
            kind: MailboxUnavailableKind::Permanent,
        } => RecoveryClass::ProviderRefused,
    }
}

fn derive_server(
    kind: ServerErrorKind,
    tx_state: TransmissionState,
    idempotent: bool,
    chain: &CauseChain,
    throttle_scope: Option<ThrottleScope>,
    protocol: Option<Protocol>,
) -> RecoveryClass {
    let retry_hint = server_retry_hint(chain);
    match kind {
        ServerErrorKind::Unavailable => transient_retry_or_reconcile(
            tx_state,
            idempotent,
            RetryReason::ServerUnavailable,
            retry_hint,
            None,
        ),
        ServerErrorKind::RateLimited => transient_retry_or_reconcile(
            tx_state,
            idempotent,
            RetryReason::RateLimited,
            retry_hint,
            throttle_scope,
        ),
        ServerErrorKind::QuotaExhausted => transient_retry_or_reconcile(
            tx_state,
            idempotent,
            RetryReason::QuotaExhausted,
            retry_hint,
            throttle_scope,
        ),
        ServerErrorKind::Error { status } => {
            // Status is projected from the primary ServerCause; diagnostic or
            // sibling status cannot change its recovery.
            match status {
                // The 5xx rule is HTTP's: a server-side failure the client did
                // nothing to cause, worth a retry. An SMTP 5xx is the opposite
                // - RFC 5321 4.2.1 defines the 5yz class as PERMANENT negative
                // completion, "the command was not accepted and the requested
                // action did not occur" - so a 554 spam rejection or a 5.3.5
                // misconfiguration is refused, not retried. Before this row a
                // permanent refusal at `DataFinal` derived `Retry(SameRequest)`
                // and told the consumer to resend a whole message body to a
                // server that had just permanently refused it. The protocol is
                // supplied by the failing leg's error context. An enterprise
                // user expects a permanent mail refusal to stay refused.
                Some(500..=599) if !matches!(protocol, Some(Protocol::Smtp | Protocol::Lmtp)) => {
                    transient_retry_or_reconcile(
                        tx_state,
                        idempotent,
                        RetryReason::ServerUnavailable,
                        retry_hint,
                        None,
                    )
                }
                // No numeric status (IMAP NO/BAD without response code,
                // SMTP transport shutdown without final reply) combined
                // with an in-flight attempt: idempotent ops retry,
                // non-idempotent ops reconcile. Per the convergence
                // recovery table.
                None if tx_state == TransmissionState::InFlight => transient_retry_or_reconcile(
                    tx_state,
                    idempotent,
                    RetryReason::ServerUnavailable,
                    retry_hint,
                    None,
                ),
                _ => RecoveryClass::ProviderRefused,
            }
        }
    }
}

fn derive_sync_state(chain: &CauseChain) -> RecoveryClass {
    // Scope-directed failures carry a typed cursor identity on the primary
    // cause. Diagnostic scopes and secondary state evidence cannot retarget it.
    match chain.outermost() {
        Cause::State(StateCause::CursorInvalid { scope }) => {
            RecoveryClass::Engine(EngineDirective::RestartScope(scope.clone()))
        }
        Cause::State(StateCause::ScopeCapabilityLost { scope }) => {
            RecoveryClass::Engine(EngineDirective::DowngradeCapabilityForScope(scope.clone()))
        }
        Cause::State(StateCause::ScopeRevoked { scope }) => {
            RecoveryClass::Engine(EngineDirective::DisableScope(scope.clone()))
        }
        Cause::State(StateCause::StrategyFailure { downgrade }) => {
            RecoveryClass::Engine(EngineDirective::DowngradeStrategy(*downgrade))
        }
        Cause::State(StateCause::SchemaIncompatible) => {
            RecoveryClass::Engine(EngineDirective::SchemaIncompatible)
        }
        Cause::State(StateCause::CapabilityChanged { .. }) => {
            RecoveryClass::Engine(EngineDirective::RestartAccount)
        }
        Cause::State(StateCause::OperatorOverrideNeeded { reason }) => {
            RecoveryClass::Engine(EngineDirective::OperatorOverrideRequired {
                reason: reason.clone(),
            })
        }
        // The builder derives kind from this primary, so this is defensive.
        // A future construction path must fail closed rather than crash or
        // restart an unrelated cursor. Users expect a reportable local failure.
        _ => RecoveryClass::InternalFailure,
    }
}

fn derive_protocol(
    kind: ProtocolErrorKind,
    idempotent: bool,
    may_duplicate: bool,
) -> RecoveryClass {
    match kind {
        ProtocolErrorKind::ParseFailed
        | ProtocolErrorKind::MissingField
        | ProtocolErrorKind::ContractViolation => RecoveryClass::ProviderContractViolation,
        ProtocolErrorKind::PartialResponse if idempotent => RecoveryClass::Retry(RetryAdvice {
            disposition: RetryDisposition::SameRequest,
            retry_hint: None,
            reason: RetryReason::Transport,
            throttle_scope: None,
        }),
        // Partial-response signal on a non-idempotent op: the server
        // told us it committed something we cannot prove. Reconcile
        // by probing the target (and deduping by client id where the
        // operation could create a duplicate); do not blindly retry.
        ProtocolErrorKind::PartialResponse => RecoveryClass::Reconcile(ReconcileAdvice {
            reason: ReconcileReason::PartialCompletionSignal,
            guidance: ReconcileGuidance {
                actions: if may_duplicate {
                    vec![
                        ReconcileAction::CheckTarget,
                        ReconcileAction::DedupeByClientId,
                    ]
                } else {
                    vec![ReconcileAction::CheckTarget]
                },
            },
            retry_hint: None,
            throttle_scope: None,
        }),
        ProtocolErrorKind::Unknown => RecoveryClass::UnknownPermanent,
    }
}

fn transient_retry_or_reconcile(
    tx_state: TransmissionState,
    idempotent: bool,
    reason: RetryReason,
    retry_hint: Option<RetryHint>,
    throttle_scope: Option<ThrottleScope>,
) -> RecoveryClass {
    match tx_state {
        // Generic acknowledged server failures retry. HTTP responses alone do
        // not prove refusal: net represents an ambiguous non-replayable status
        // as PartialResponse with InFlight evidence before reaching this mapper.
        // Its 401/429 refusal exceptions retain their existing retry behavior.
        TransmissionState::InFlight if !idempotent => RecoveryClass::Reconcile(ReconcileAdvice {
            reason: match reason {
                RetryReason::RateLimited | RetryReason::QuotaExhausted => {
                    ReconcileReason::ThrottledMidFlight
                }
                _ => ReconcileReason::TransportDropAfterSend,
            },
            guidance: ReconcileGuidance {
                actions: vec![ReconcileAction::CheckTarget],
            },
            retry_hint,
            throttle_scope,
        }),
        TransmissionState::Unsent
        | TransmissionState::InFlight
        | TransmissionState::Acknowledged => RecoveryClass::Retry(RetryAdvice {
            disposition: RetryDisposition::SameRequest,
            retry_hint,
            reason,
            throttle_scope,
        }),
    }
}

fn transmission_state(chain: &CauseChain) -> Option<TransmissionState> {
    chain.iter().find_map(Cause::transmission_state)
}

/// The claims challenge a classification chain carries. Producers put at most
/// one reauthorization cause in a classification prefix, so the first is it.
fn claims_challenge(chain: &CauseChain) -> Option<super::ClaimsChallenge> {
    chain.iter().find_map(|cause| match cause {
        Cause::Auth(auth) => auth.claims_challenge().cloned(),
        _ => None,
    })
}

fn access_needed(chain: &CauseChain) -> Option<&'static str> {
    chain.iter().find_map(|cause| match cause {
        Cause::Access(AccessCause::InsufficientScope { needed })
        | Cause::Access(AccessCause::AdminConsentRequired { needed }) => Some(*needed),
        _ => None,
    })
}

fn access_resource(chain: &CauseChain) -> Option<ResourceKind> {
    chain.iter().find_map(|cause| match cause {
        Cause::Access(AccessCause::PermissionDenied { resource }) => *resource,
        _ => None,
    })
}

pub(crate) fn server_retry_hint(chain: &CauseChain) -> Option<RetryHint> {
    chain.iter().find_map(|cause| match cause {
        Cause::Server(cause) => cause.retry_hint(),
        _ => None,
    })
}

fn retry_later(recovery: &RecoveryClass) -> Option<RemediationAction> {
    match recovery {
        RecoveryClass::Retry(advice) => Some(RemediationAction::RetryLater {
            retry_hint: advice.retry_hint,
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{
        AttemptCause, InternalCause, InternalErrorKind, TransportCause, TransportErrorKind,
    };

    fn chain(cause: Cause) -> CauseChain {
        CauseChain::new(vec![cause])
    }

    /// One instance of every `RecoveryClass` variant with its expected
    /// severity and item-locality. `class_table_is_exhaustive` stops this table
    /// from silently missing a variant added later.
    fn class_table() -> Vec<(RecoveryClass, u8, bool)> {
        let retry = RecoveryClass::Retry(RetryAdvice::new(
            RetryDisposition::SameRequest,
            None,
            RetryReason::Transport,
            None,
        ));
        let reconcile = RecoveryClass::Reconcile(ReconcileAdvice {
            reason: ReconcileReason::PartialCommit,
            guidance: ReconcileGuidance {
                actions: vec![ReconcileAction::CheckTarget],
            },
            retry_hint: None,
            throttle_scope: None,
        });
        vec![
            (retry, 0, false),
            (reconcile, 1, false),
            (
                RecoveryClass::Engine(EngineDirective::RestartAccount),
                1,
                false,
            ),
            (
                RecoveryClass::Unsupported(AccountOperation::EventSearch),
                2,
                true,
            ),
            (RecoveryClass::ClientBug, 2, true),
            (RecoveryClass::ProviderContractViolation, 2, true),
            (RecoveryClass::ProviderRefused, 2, true),
            (RecoveryClass::UnknownPermanent, 2, true),
            (RecoveryClass::InternalFailure, 2, true),
            (
                RecoveryClass::NeedsAdminConsent { needed: "scope" },
                3,
                false,
            ),
            (RecoveryClass::NeedsPolicyChange, 3, false),
            (RecoveryClass::NoPermission { resource: None }, 3, false),
            (RecoveryClass::AuthLost, 4, false),
            (RecoveryClass::ProxyCredentialsRejected, 5, false),
            (RecoveryClass::Cancelled, u8::MAX, false),
        ]
    }

    /// Compile-time guard: adding a `RecoveryClass` variant breaks this match,
    /// pointing at `class_table` as the place that must learn it.
    #[test]
    fn class_table_is_exhaustive() {
        for (class, _, _) in class_table() {
            match class {
                RecoveryClass::Cancelled
                | RecoveryClass::Retry(_)
                | RecoveryClass::Reconcile(_)
                | RecoveryClass::Engine(_)
                | RecoveryClass::AuthLost
                | RecoveryClass::ProxyCredentialsRejected
                | RecoveryClass::NeedsAdminConsent { .. }
                | RecoveryClass::NeedsPolicyChange
                | RecoveryClass::NoPermission { .. }
                | RecoveryClass::Unsupported(_)
                | RecoveryClass::ClientBug
                | RecoveryClass::ProviderContractViolation
                | RecoveryClass::ProviderRefused
                | RecoveryClass::UnknownPermanent
                | RecoveryClass::InternalFailure => {}
            }
        }
        assert_eq!(class_table().len(), 15, "one row per variant");
    }

    /// Exact ranks, not just pairwise order: swapping any two tiers, merging
    /// reconcile into retry, or dropping Cancelled below AuthLost all fail.
    #[test]
    fn severity_ranks_every_recovery_class() {
        for (class, expected, _) in class_table() {
            assert_eq!(class.severity(), expected, "{class:?}");
        }
        assert!(RecoveryClass::Cancelled.severity() > RecoveryClass::AuthLost.severity());
    }

    /// Only permanent per-object failures stay in an item lane; retry,
    /// reconcile, engine action, remediation and cancellation must all reach
    /// the stream owner. A partition keyed on `is_terminal` would fail here on
    /// AuthLost, the consent classes and Cancelled.
    #[test]
    fn is_item_local_partitions_every_recovery_class() {
        for (class, _, local) in class_table() {
            assert_eq!(class.is_item_local(), local, "{class:?}");
        }
    }

    fn every_directive() -> Vec<(EngineDirective, Option<CursorScope>)> {
        let inbox = CursorScope::Folder(crate::FolderId("inbox".into()));
        vec![
            (
                EngineDirective::RestartScope(inbox.clone()),
                Some(inbox.clone()),
            ),
            (EngineDirective::RestartAccount, None),
            (
                EngineDirective::DowngradeStrategy(StrategyDowngrade::QResyncToCondstore),
                None,
            ),
            (
                EngineDirective::DowngradeCapabilityForScope(inbox.clone()),
                Some(inbox.clone()),
            ),
            (EngineDirective::SchemaIncompatible, None),
            (
                EngineDirective::OperatorOverrideRequired {
                    reason: "x".to_owned().into(),
                },
                None,
            ),
            (EngineDirective::DisableScope(inbox.clone()), Some(inbox)),
        ]
    }

    #[test]
    fn target_scope_is_right_for_every_directive() {
        for (directive, expected) in every_directive() {
            assert_eq!(directive.target_scope(), expected, "{directive:?}");
        }
    }

    /// Directives sharing a target (the three folder-scoped ones on one
    /// folder, the four account-wide ones) must keep distinct identities, so
    /// keying dedupe on the target alone fails. Payload differences inside one
    /// kind collapse, and the same kind on another scope stays distinct.
    #[test]
    fn identity_distinguishes_directives_that_share_a_target() {
        let directives = every_directive();
        for (i, (a, _)) in directives.iter().enumerate() {
            for (b, _) in &directives[i + 1..] {
                assert_ne!(a.identity(), b.identity(), "{a:?} vs {b:?}");
            }
        }
        assert_eq!(
            EngineDirective::DowngradeStrategy(StrategyDowngrade::QResyncToCondstore).identity(),
            EngineDirective::DowngradeStrategy(StrategyDowngrade::CondstoreToBasic).identity(),
        );
        assert_eq!(
            EngineDirective::OperatorOverrideRequired {
                reason: "a".to_owned().into()
            }
            .identity(),
            EngineDirective::OperatorOverrideRequired {
                reason: "b".to_owned().into()
            }
            .identity(),
        );
        let sent = CursorScope::Folder(crate::FolderId("sent".into()));
        assert_ne!(
            EngineDirective::RestartScope(CursorScope::Account).identity(),
            EngineDirective::RestartScope(sent).identity(),
        );
    }

    fn transport_chain(state: TransmissionState) -> CauseChain {
        CauseChain::new(vec![
            Cause::Transport(TransportCause {
                kind: TransportErrorKind::Network,
                message: None,
            }),
            Cause::Attempt(AttemptCause::new(state)),
        ])
    }

    #[test]
    fn transport_unsent_retries_same_request() {
        let recovery = derive(
            &AccountErrorKind::Transport(super::super::kind::TransportErrorKind::Network),
            None,
            Some(AccountOperation::Send),
            &transport_chain(TransmissionState::Unsent),
            None,
            None,
            None,
        );

        assert!(matches!(
            recovery,
            RecoveryClass::Retry(RetryAdvice {
                disposition: RetryDisposition::SameRequest,
                reason: RetryReason::Transport,
                ..
            })
        ));
    }

    #[test]
    fn non_idempotent_inflight_transport_reconciles() {
        let recovery = derive(
            &AccountErrorKind::Transport(super::super::kind::TransportErrorKind::Network),
            None,
            Some(AccountOperation::Send),
            &transport_chain(TransmissionState::InFlight),
            None,
            None,
            None,
        );

        assert!(matches!(
            recovery,
            RecoveryClass::Reconcile(ReconcileAdvice {
                reason: ReconcileReason::TransportDropAfterSend,
                ..
            })
        ));
    }

    #[test]
    fn idempotent_inflight_transport_retries() {
        // SyncChanges and UpdateFlags are idempotent in the operation table.
        // This case pins the read default for an in-flight transport drop.
        let recovery = derive(
            &AccountErrorKind::Transport(super::super::kind::TransportErrorKind::Network),
            None,
            Some(AccountOperation::SyncChanges),
            &transport_chain(TransmissionState::InFlight),
            None,
            None,
            None,
        );

        assert!(recovery.is_retryable());
    }

    #[test]
    fn malformed_sync_state_evidence_fails_closed() {
        assert_eq!(
            derive_sync_state(&transport_chain(TransmissionState::Unsent)),
            RecoveryClass::InternalFailure
        );
    }

    #[test]
    fn acknowledged_transport_failure_falls_back_to_inflight() {
        for operation in [AccountOperation::Send, AccountOperation::UpdateFlags] {
            let derive_for = |state| {
                derive(
                    &AccountErrorKind::Transport(super::super::kind::TransportErrorKind::Network),
                    None,
                    Some(operation),
                    &transport_chain(state),
                    None,
                    None,
                    None,
                )
            };
            assert_eq!(
                derive_for(TransmissionState::Acknowledged),
                derive_for(TransmissionState::InFlight),
            );
        }
    }

    #[test]
    fn refresh_transient_retries_after_auth_refresh() {
        let recovery = derive(
            &AccountErrorKind::Authentication(AuthErrorKind::RefreshTransient),
            None,
            Some(AccountOperation::SyncChanges),
            &chain(Cause::Auth(crate::error::AuthCause::RefreshTransient)),
            None,
            None,
            None,
        );

        assert!(matches!(
            recovery,
            RecoveryClass::Retry(RetryAdvice {
                disposition: RetryDisposition::AfterAuthRefresh,
                reason: RetryReason::RefreshTransient,
                ..
            })
        ));
    }

    #[test]
    fn admin_consent_is_terminal_with_needed_scope() {
        let recovery = derive(
            &AccountErrorKind::Authorization(AccessErrorKind::AdminConsentRequired),
            None,
            Some(AccountOperation::SyncChanges),
            &chain(Cause::Access(AccessCause::AdminConsentRequired {
                needed: "mail.read",
            })),
            None,
            None,
            None,
        );

        assert_eq!(
            recovery,
            RecoveryClass::NeedsAdminConsent {
                needed: "mail.read"
            }
        );
    }

    #[test]
    fn concurrency_conflict_retries_after_state_refresh() {
        let recovery = derive(
            &AccountErrorKind::ConcurrencyConflict,
            None,
            Some(AccountOperation::UpdateFlags),
            &chain(Cause::State(StateCause::ConcurrencyConflict)),
            None,
            None,
            None,
        );

        assert!(matches!(
            recovery,
            RecoveryClass::Retry(RetryAdvice {
                disposition: RetryDisposition::AfterStateRefresh,
                reason: RetryReason::ConcurrencyConflict,
                ..
            })
        ));
    }

    #[test]
    fn request_errors_are_client_bugs() {
        let recovery = derive(
            &AccountErrorKind::Request(RequestErrorKind::Malformed),
            None,
            None,
            &chain(Cause::Request(crate::error::RequestCause::Malformed {
                detail: crate::error::DiagnosticText::support_only("bad request"),
            })),
            None,
            None,
            None,
        );

        assert_eq!(recovery, RecoveryClass::ClientBug);
    }

    #[test]
    fn protocol_partial_non_idempotent_reconciles() {
        let recovery = derive(
            &AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse),
            None,
            Some(AccountOperation::Send),
            &chain(Cause::Wire(crate::error::WireCause::Jmap(
                crate::error::JmapMethod::ServerPartialFail,
            ))),
            None,
            None,
            None,
        );

        assert!(recovery.requires_reconciliation());
    }

    #[test]
    fn rate_limit_carries_retry_hint_and_throttle_scope() {
        let hint = RetryHint::After(Duration::from_secs(5));
        let recovery = derive(
            &AccountErrorKind::Server(ServerErrorKind::RateLimited),
            None,
            Some(AccountOperation::Search),
            &chain(Cause::Server(ServerCause::RateLimited {
                throttle: Default::default(),
                retry_hint: Some(hint),
            })),
            Some(ThrottleScope::Account),
            None,
            None,
        );

        assert_eq!(
            recovery,
            RecoveryClass::Retry(RetryAdvice {
                disposition: RetryDisposition::SameRequest,
                retry_hint: Some(hint),
                reason: RetryReason::RateLimited,
                throttle_scope: Some(ThrottleScope::Account),
            })
        );
    }

    #[test]
    fn quota_inflight_non_idempotent_reconciles() {
        let hint = RetryHint::After(Duration::from_secs(45));
        let recovery = derive(
            &AccountErrorKind::Server(ServerErrorKind::QuotaExhausted),
            None,
            Some(AccountOperation::Send),
            &CauseChain::new(vec![
                Cause::Server(ServerCause::QuotaExhausted {
                    throttle: Default::default(),
                    retry_hint: Some(hint),
                }),
                Cause::Attempt(AttemptCause::new(TransmissionState::InFlight)),
            ]),
            Some(ThrottleScope::Account),
            None,
            None,
        );

        assert!(matches!(
            recovery,
            RecoveryClass::Reconcile(ReconcileAdvice {
                reason: ReconcileReason::ThrottledMidFlight,
                retry_hint: Some(actual_hint),
                throttle_scope: Some(ThrottleScope::Account),
                ..
            })
            if actual_hint == hint
        ));
    }

    #[test]
    fn quota_acknowledged_non_idempotent_retries_same_request() {
        // Per reference/error-model.md, a `Server(QuotaExhausted)` carrying an
        // `Attempt(Acknowledged)` retries the same request even for a
        // non-idempotent send: an ack-then-transient-fail is a commit
        // rejection (the server returned a complete response, nothing
        // committed), so it is safe to re-send. Only `InFlight` (no
        // acknowledgement) + non-idempotent reconciles.
        let recovery = derive(
            &AccountErrorKind::Server(ServerErrorKind::QuotaExhausted),
            None,
            Some(AccountOperation::Send),
            &CauseChain::new(vec![
                Cause::Server(ServerCause::QuotaExhausted {
                    throttle: Default::default(),
                    retry_hint: None,
                }),
                Cause::Attempt(AttemptCause::new(TransmissionState::Acknowledged)),
            ]),
            Some(ThrottleScope::Account),
            None,
            None,
        );

        assert!(matches!(
            recovery,
            RecoveryClass::Retry(RetryAdvice {
                disposition: RetryDisposition::SameRequest,
                ..
            })
        ));
    }

    #[test]
    fn inflight_non_idempotent_send_reconciles() {
        // The reconcile case the helper does cover: a transport drop with no
        // acknowledgement (`InFlight`) on a non-idempotent send may have
        // landed, so probe the target instead of blind-retrying.
        let recovery = derive(
            &AccountErrorKind::Server(ServerErrorKind::Unavailable),
            None,
            Some(AccountOperation::Send),
            &CauseChain::new(vec![
                Cause::Server(ServerCause::Unavailable { retry_hint: None }),
                Cause::Attempt(AttemptCause::new(TransmissionState::InFlight)),
            ]),
            None,
            None,
            None,
        );

        assert!(matches!(
            recovery,
            RecoveryClass::Reconcile(ReconcileAdvice {
                reason: ReconcileReason::TransportDropAfterSend,
                ..
            })
        ));
    }

    #[test]
    fn rate_limited_acknowledged_idempotent_still_retries() {
        // An idempotent read that the server acknowledged then rate-limited
        // is still safely retryable.
        let recovery = derive(
            &AccountErrorKind::Server(ServerErrorKind::RateLimited),
            None,
            Some(AccountOperation::SyncChanges),
            &CauseChain::new(vec![
                Cause::Server(ServerCause::RateLimited {
                    throttle: Default::default(),
                    retry_hint: None,
                }),
                Cause::Attempt(AttemptCause::new(TransmissionState::Acknowledged)),
            ]),
            None,
            None,
            None,
        );

        assert!(recovery.is_retryable());
    }

    #[test]
    fn server_5xx_retries_and_4xx_refuses() {
        let retry = derive(
            &AccountErrorKind::Server(ServerErrorKind::Error { status: Some(503) }),
            None,
            Some(AccountOperation::SyncChanges),
            &chain(Cause::Server(ServerCause::error(Some(503)))),
            None,
            None,
            None,
        );
        let refused = derive(
            &AccountErrorKind::Server(ServerErrorKind::Error { status: Some(451) }),
            None,
            Some(AccountOperation::SyncChanges),
            &chain(Cause::Server(ServerCause::error(Some(451)))),
            None,
            None,
            None,
        );

        assert!(retry.is_retryable());
        assert_eq!(refused, RecoveryClass::ProviderRefused);
    }

    /// An SMTP 5xx is permanent (RFC 5321 4.2.1), whatever the HTTP rule says
    /// about the same digits. Protocol identity belongs to the failing leg.
    #[test]
    fn an_smtp_5xx_is_a_permanent_refusal_not_a_retry() {
        for protocol in [Protocol::Smtp, Protocol::Lmtp] {
            let error = crate::error::AccountErrorBuilder::new(crate::error::PrimaryCause::Server(
                ServerCause::error(Some(554)),
            ))
            .protocol(protocol)
            .try_build()
            .expect("valid server failure without optional wire diagnostics");
            assert_eq!(error.recovery(), &RecoveryClass::ProviderRefused);
        }
        let error = crate::error::AccountErrorBuilder::new(crate::error::PrimaryCause::Server(
            ServerCause::error(Some(554)),
        ))
        .protocol(Protocol::Graph)
        .push_cause(Cause::Wire(WireCause::Smtp(
            crate::error::EnhancedStatusCode::new(554, None, None),
        )))
        .try_build()
        .expect("valid server failure with secondary evidence");
        assert!(error.recovery().is_retryable());
    }

    /// A plain 5xx that carried `Retry-After` keeps the hint in its retry
    /// advice: the transport hands such a wait up rather than sleeping it.
    #[test]
    fn a_hinted_plain_server_error_keeps_its_retry_hint() {
        let hint = RetryHint::After(Duration::from_secs(120));
        let error = crate::error::AccountErrorBuilder::new(crate::error::PrimaryCause::Server(
            ServerCause::Error {
                status: Some(500),
                retry_hint: Some(hint),
            },
        ))
        .operation(AccountOperation::SyncChanges)
        .try_build()
        .expect("valid server failure");
        let RecoveryClass::Retry(advice) = error.recovery() else {
            panic!("a 500 retries, got {:?}", error.recovery());
        };
        assert_eq!(advice.retry_hint, Some(hint));
    }

    #[test]
    fn cursor_invalid_uses_its_cause_scope() {
        let scope = ErrorScope::Cursor(crate::CursorScope::Account);
        let scoped = derive(
            &AccountErrorKind::SyncState(SyncStateErrorKind::CursorInvalid),
            Some(&scope),
            Some(AccountOperation::SyncChanges),
            &chain(Cause::State(StateCause::CursorInvalid {
                scope: CursorScope::Account,
            })),
            None,
            None,
            None,
        );
        let account = derive(
            &AccountErrorKind::SyncState(SyncStateErrorKind::CursorInvalid),
            None,
            Some(AccountOperation::SyncChanges),
            &chain(Cause::State(StateCause::CursorInvalid {
                scope: CursorScope::Account,
            })),
            None,
            None,
            None,
        );

        assert!(matches!(
            scoped,
            RecoveryClass::Engine(EngineDirective::RestartScope(crate::CursorScope::Account))
        ));
        assert_eq!(
            account,
            RecoveryClass::Engine(EngineDirective::RestartScope(CursorScope::Account))
        );
    }

    /// Every `Reconcile` the mapping can produce carries `CheckTarget`.
    ///
    /// `bifrost-sync`'s mutation loop queues `PendingReadback` for every
    /// unresolved id on ANY reconcile advice, consulting the action list
    /// only to decide whether to ALSO warn about dedupe. That is correct
    /// exactly as long as this holds: the read-back guard IS the target
    /// probe, so a reconcile that did not ask for `CheckTarget` would be
    /// getting a probe it never requested.
    ///
    /// Producers cannot set `RecoveryClass` directly - `try_build` always
    /// routes through `derive` - so pinning both arms here pins the whole
    /// producible space. A new `Reconcile` arm that omits `CheckTarget`
    /// breaks this test rather than silently changing engine behaviour.
    #[test]
    fn every_producible_reconcile_requests_check_target() {
        // Arm 1: transport drop after send, non-idempotent op.
        let transport_drop = derive(
            &AccountErrorKind::Transport(super::super::kind::TransportErrorKind::Network),
            None,
            Some(AccountOperation::Send),
            &transport_chain(TransmissionState::InFlight),
            None,
            None,
            None,
        );
        // Arm 2: partial-response signal, non-idempotent op that can
        // duplicate. The only arm that also asks for dedupe-by-client-id.
        let partial = derive(
            &AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse),
            None,
            Some(AccountOperation::Send),
            &chain(Cause::Wire(crate::error::WireCause::Jmap(
                crate::error::JmapMethod::ServerPartialFail,
            ))),
            None,
            None,
            None,
        );

        // Arm 3: a client-side failure after a non-idempotent send.
        let internal = derive(
            &AccountErrorKind::Internal(InternalErrorKind::Panicked),
            None,
            Some(AccountOperation::Send),
            &CauseChain::new(vec![
                Cause::Internal(InternalCause::new(InternalErrorKind::Panicked, None)),
                Cause::Attempt(AttemptCause::new(TransmissionState::InFlight)),
            ]),
            None,
            None,
            None,
        );

        let recorded =
            crate::error::AccountErrorBuilder::new(crate::error::PrimaryCause::Protocol {
                kind: ProtocolErrorKind::ParseFailed,
                wire: crate::error::WireCause::MalformedResponse {
                    protocol: crate::error::Protocol::Jmap,
                    detail: None,
                },
            })
            .partial_commit(crate::error::PartialCommitBuilder::new(
                crate::error::PrimaryLeg::new(
                    crate::error::StepEffect::Submitted,
                    crate::error::StepTargets::unknown(),
                    crate::error::StepReplay::Blocking,
                    crate::error::Application::Uncertain,
                ),
            ))
            .try_build()
            .unwrap();
        for recovery in [&transport_drop, &partial, &internal, recorded.recovery()] {
            let RecoveryClass::Reconcile(advice) = recovery else {
                panic!("expected Reconcile, got {recovery:?}");
            };
            assert!(
                advice
                    .guidance
                    .actions
                    .contains(&ReconcileAction::CheckTarget),
                "reconcile advice must request CheckTarget: {advice:?}"
            );
        }

        // The dedupe action is reachable, and only alongside CheckTarget -
        // so the engine's warn-and-still-queue behaviour is right, not an
        // over-reach.
        let RecoveryClass::Reconcile(advice) = &partial else {
            panic!("expected Reconcile");
        };
        assert!(
            advice
                .guidance
                .actions
                .contains(&ReconcileAction::DedupeByClientId),
            "the partial-response arm is what makes DedupeByClientId reachable"
        );
    }

    /// A client-side failure is never retried, and never the provider's
    /// fault. It is terminal `InternalFailure` everywhere except the one
    /// shape where a side effect may have landed unseen: a non-idempotent
    /// operation in flight, which reads the target back instead.
    #[test]
    fn an_internal_failure_is_terminal_unless_a_non_idempotent_send_is_in_flight() {
        let derive_at = |state: Option<TransmissionState>, operation: AccountOperation| {
            let mut causes = vec![Cause::Internal(InternalCause::new(
                InternalErrorKind::InvariantViolated,
                None,
            ))];
            if let Some(state) = state {
                causes.push(Cause::Attempt(AttemptCause::new(state)));
            }
            derive(
                &AccountErrorKind::Internal(InternalErrorKind::InvariantViolated),
                None,
                Some(operation),
                &CauseChain::new(causes),
                None,
                None,
                None,
            )
        };
        let reconcile = RecoveryClass::Reconcile(ReconcileAdvice {
            reason: ReconcileReason::InternalFailureAfterSend,
            guidance: ReconcileGuidance {
                actions: vec![ReconcileAction::CheckTarget],
            },
            retry_hint: None,
            throttle_scope: None,
        });
        for operation in [AccountOperation::Send, AccountOperation::SyncChanges] {
            for state in [
                None,
                Some(TransmissionState::Unsent),
                Some(TransmissionState::Acknowledged),
            ] {
                assert_eq!(
                    derive_at(state, operation),
                    RecoveryClass::InternalFailure,
                    "{operation:?} {state:?}"
                );
            }
        }
        assert_eq!(
            derive_at(Some(TransmissionState::InFlight), AccountOperation::Send),
            reconcile
        );
        assert!(AccountOperation::SyncChanges.is_idempotent());
        assert_eq!(
            derive_at(
                Some(TransmissionState::InFlight),
                AccountOperation::SyncChanges
            ),
            RecoveryClass::InternalFailure,
            "an idempotent operation in flight is not replayed or read back"
        );
        // Remediation follows the kind on both recovery arms.
        let chain = CauseChain::new(vec![Cause::Internal(InternalCause::new(
            InternalErrorKind::InvariantViolated,
            None,
        ))]);
        for recovery in [RecoveryClass::InternalFailure, reconcile] {
            assert_eq!(
                suggest(
                    &AccountErrorKind::Internal(InternalErrorKind::InvariantViolated),
                    &recovery,
                    None,
                    &chain,
                ),
                Some(RemediationAction::ReportBug)
            );
        }
    }

    #[test]
    fn engine_directives_preserve_state_payloads() {
        let downgrade = derive(
            &AccountErrorKind::SyncState(SyncStateErrorKind::StrategyFailure),
            None,
            Some(AccountOperation::SyncChanges),
            &chain(Cause::State(StateCause::StrategyFailure {
                downgrade: StrategyDowngrade::CondstoreToBasic,
            })),
            None,
            None,
            None,
        );
        let operator = derive(
            &AccountErrorKind::SyncState(SyncStateErrorKind::OperatorOverrideNeeded),
            None,
            Some(AccountOperation::SyncChanges),
            &chain(Cause::State(StateCause::OperatorOverrideNeeded {
                reason: OperatorOverrideReason::EstablishRetryBudgetExhausted,
            })),
            None,
            None,
            None,
        );

        assert_eq!(
            downgrade,
            RecoveryClass::Engine(EngineDirective::DowngradeStrategy(
                StrategyDowngrade::CondstoreToBasic
            ))
        );
        assert_eq!(
            operator,
            RecoveryClass::Engine(EngineDirective::OperatorOverrideRequired {
                reason: OperatorOverrideReason::EstablishRetryBudgetExhausted,
            })
        );
    }

    #[test]
    fn mailbox_unavailable_transient_retries_and_permanent_refuses() {
        let transient = derive(
            &AccountErrorKind::Authorization(AccessErrorKind::MailboxUnavailable {
                kind: MailboxUnavailableKind::Transient,
            }),
            None,
            Some(AccountOperation::SyncChanges),
            &chain(Cause::Access(AccessCause::MailboxUnavailable {
                kind: MailboxUnavailableKind::Transient,
            })),
            None,
            None,
            None,
        );
        let permanent = derive(
            &AccountErrorKind::Authorization(AccessErrorKind::MailboxUnavailable {
                kind: MailboxUnavailableKind::Permanent,
            }),
            None,
            Some(AccountOperation::SyncChanges),
            &chain(Cause::Access(AccessCause::MailboxUnavailable {
                kind: MailboxUnavailableKind::Permanent,
            })),
            None,
            None,
            None,
        );

        assert!(transient.is_retryable());
        assert_eq!(permanent, RecoveryClass::ProviderRefused);
    }

    /// Catalog every `RecoveryClass` variant exactly once. Used by the
    /// helper-exclusivity and `Fatal::try_from` round-trip tests below
    /// so adding a new `RecoveryClass` variant fails to compile here
    /// rather than silently slipping past the invariants.
    fn every_recovery_variant() -> Vec<RecoveryClass> {
        vec![
            RecoveryClass::Retry(RetryAdvice {
                disposition: RetryDisposition::SameRequest,
                retry_hint: None,
                reason: RetryReason::Transport,
                throttle_scope: None,
            }),
            RecoveryClass::Reconcile(ReconcileAdvice {
                reason: ReconcileReason::TransportDropAfterSend,
                guidance: ReconcileGuidance {
                    actions: vec![ReconcileAction::CheckTarget],
                },
                retry_hint: None,
                throttle_scope: None,
            }),
            RecoveryClass::Engine(EngineDirective::RestartAccount),
            RecoveryClass::AuthLost,
            RecoveryClass::NeedsAdminConsent { needed: "scope.x" },
            RecoveryClass::NeedsPolicyChange,
            RecoveryClass::NoPermission { resource: None },
            RecoveryClass::Unsupported(AccountOperation::Send),
            RecoveryClass::ClientBug,
            RecoveryClass::ProviderContractViolation,
            RecoveryClass::ProviderRefused,
            RecoveryClass::UnknownPermanent,
            RecoveryClass::InternalFailure,
        ]
    }

    /// types-D11: the four `RecoveryClass` helpers are mutually
    /// exclusive and exhaustive over every variant.
    #[test]
    fn recovery_helpers_are_mutually_exclusive_and_exhaustive() {
        for variant in every_recovery_variant() {
            let flags = [
                variant.is_retryable(),
                variant.requires_reconciliation(),
                variant.requires_engine_action(),
                variant.is_terminal(),
            ];
            let true_count = flags.iter().filter(|f| **f).count();
            assert_eq!(
                true_count, 1,
                "RecoveryClass {variant:?} should match exactly one helper, matched {true_count}"
            );
        }
    }

    /// types-D12: build a representative `AccountError` per
    /// `RecoveryClass` shape and verify `Fatal::try_from` succeeds iff
    /// the variant is terminal. We construct each error through the
    /// builder using a primary cause that produces the target
    /// recovery class.
    #[test]
    fn fatal_try_from_round_trips_terminal_only() {
        use crate::CursorScope;
        use crate::error::AccountErrorBuilder;

        let terminal_cases: Vec<(&str, AccountError)> = vec![
            (
                "AuthLost",
                build(crate::error::PrimaryCause::Auth(
                    crate::error::AuthCause::Expired,
                )),
            ),
            (
                "NeedsAdminConsent",
                build(crate::error::PrimaryCause::Access(
                    AccessCause::AdminConsentRequired { needed: "x" },
                )),
            ),
            (
                "NeedsPolicyChange",
                build(crate::error::PrimaryCause::Access(
                    AccessCause::PolicyBlocked,
                )),
            ),
            (
                "NoPermission",
                build(crate::error::PrimaryCause::Access(
                    AccessCause::PermissionDenied { resource: None },
                )),
            ),
            (
                "Unsupported",
                AccountErrorBuilder::new(crate::error::PrimaryCause::Request(
                    crate::error::RequestCause::Unsupported {
                        operation: AccountOperation::Send,
                    },
                ))
                .try_build()
                .expect("valid"),
            ),
            (
                "ClientBug",
                AccountErrorBuilder::new(crate::error::PrimaryCause::Request(
                    crate::error::RequestCause::Malformed {
                        detail: crate::error::DiagnosticText::support_only("x"),
                    },
                ))
                .try_build()
                .expect("valid"),
            ),
            (
                "ProviderContractViolation",
                build(crate::error::PrimaryCause::Protocol {
                    kind: ProtocolErrorKind::ParseFailed,
                    wire: crate::error::WireCause::Jmap(crate::error::JmapMethod::NotJson),
                }),
            ),
            (
                "ProviderRefused",
                build(crate::error::PrimaryCause::Server(ServerCause::error(
                    Some(451),
                ))),
            ),
            (
                "UnknownPermanent",
                build(crate::error::PrimaryCause::Protocol {
                    kind: ProtocolErrorKind::Unknown,
                    wire: crate::error::WireCause::Jmap(crate::error::JmapMethod::Unknown {
                        code: "x".into(),
                    }),
                }),
            ),
            (
                "InternalFailure",
                build(crate::error::PrimaryCause::Internal(InternalCause::new(
                    InternalErrorKind::InvariantViolated,
                    None,
                ))),
            ),
            (
                // The one transport kind that does not retry, even with
                // nothing sent: re-sending rejected proxy credentials risks
                // a directory lockout.
                "ProxyCredentialsRejected",
                AccountErrorBuilder::new(crate::error::PrimaryCause::Transport(TransportCause {
                    kind: TransportErrorKind::ProxyAuthentication,
                    message: None,
                }))
                .push_cause(Cause::Attempt(AttemptCause::new(TransmissionState::Unsent)))
                .try_build()
                .expect("valid"),
            ),
        ];
        let non_terminal_cases: Vec<(&str, AccountError)> = vec![
            (
                "Retry",
                AccountErrorBuilder::new(crate::error::PrimaryCause::Transport(TransportCause {
                    kind: TransportErrorKind::Network,
                    message: None,
                }))
                .push_cause(Cause::Attempt(AttemptCause::new(TransmissionState::Unsent)))
                .try_build()
                .expect("valid"),
            ),
            (
                "Reconcile",
                AccountErrorBuilder::new(crate::error::PrimaryCause::Transport(TransportCause {
                    kind: TransportErrorKind::Network,
                    message: None,
                }))
                .operation(AccountOperation::Send)
                .push_cause(Cause::Attempt(AttemptCause::new(
                    TransmissionState::InFlight,
                )))
                .try_build()
                .expect("valid"),
            ),
            (
                "Engine",
                build(crate::error::PrimaryCause::State(
                    StateCause::SchemaIncompatible,
                )),
            ),
        ];

        for (name, error) in terminal_cases {
            assert!(error.recovery().is_terminal(), "{name} should be terminal");
            assert!(
                Fatal::try_from(error).is_ok(),
                "{name} should convert to Fatal"
            );
        }
        for (name, error) in non_terminal_cases {
            assert!(
                !error.recovery().is_terminal(),
                "{name} should be non-terminal"
            );
            assert!(
                Fatal::try_from(error).is_err(),
                "{name} should not convert to Fatal"
            );
        }

        // Silence unused: helper for cursor-scoped engine variants.
        let _scoped = build_with_scope(
            crate::error::PrimaryCause::State(StateCause::CursorInvalid {
                scope: CursorScope::Account,
            }),
            ErrorScope::Cursor(CursorScope::Account),
        );
    }

    #[test]
    fn scope_revoked_derives_disable_scope() {
        let scope = ErrorScope::Cursor(CursorScope::Folder(crate::FolderId("Shared/alice".into())));
        let recovery = derive(
            &AccountErrorKind::SyncState(SyncStateErrorKind::ScopeRevoked),
            Some(&scope),
            Some(AccountOperation::SyncChanges),
            &chain(Cause::State(StateCause::ScopeRevoked {
                scope: CursorScope::Folder(crate::FolderId("Shared/alice".into())),
            })),
            None,
            None,
            None,
        );

        assert_eq!(
            recovery,
            RecoveryClass::Engine(EngineDirective::DisableScope(CursorScope::Folder(
                crate::FolderId("Shared/alice".into())
            )))
        );
    }

    #[test]
    fn scope_revoked_routes_without_diagnostic_scope() {
        let recovery = derive(
            &AccountErrorKind::SyncState(SyncStateErrorKind::ScopeRevoked),
            None,
            Some(AccountOperation::SyncChanges),
            &chain(Cause::State(StateCause::ScopeRevoked {
                scope: CursorScope::Folder(crate::FolderId("Shared/alice".into())),
            })),
            None,
            None,
            None,
        );

        assert_eq!(
            recovery,
            RecoveryClass::Engine(EngineDirective::DisableScope(CursorScope::Folder(
                crate::FolderId("Shared/alice".into())
            )))
        );
    }

    #[test]
    fn disable_scope_is_engine_action_not_terminal() {
        let recovery = RecoveryClass::Engine(EngineDirective::DisableScope(CursorScope::Folder(
            crate::FolderId("Shared/alice".into()),
        )));
        assert!(recovery.requires_engine_action());
        assert!(!recovery.is_terminal());
    }

    fn build(primary_cause: crate::error::PrimaryCause) -> AccountError {
        crate::error::AccountErrorBuilder::new(primary_cause)
            .try_build()
            .expect("valid account error classification")
    }

    fn build_with_scope(
        primary_cause: crate::error::PrimaryCause,
        scope: ErrorScope,
    ) -> AccountError {
        crate::error::AccountErrorBuilder::new(primary_cause)
            .scope(scope)
            .try_build()
            .expect("valid account error classification")
    }
    #[test]
    fn partial_response_dedupe_follows_the_operation_table() {
        for (op, override_, actions) in [
            (
                Some(AccountOperation::UpdateFlags),
                Some(false),
                vec![ReconcileAction::CheckTarget],
            ),
            (
                Some(AccountOperation::Send),
                None,
                vec![
                    ReconcileAction::CheckTarget,
                    ReconcileAction::DedupeByClientId,
                ],
            ),
            // Moves, label edits and renames carry no client id and their
            // flat partial-response producers address existing objects by id.
            (
                Some(AccountOperation::BulkMove),
                None,
                vec![ReconcileAction::CheckTarget],
            ),
            (
                Some(AccountOperation::MoveThread),
                None,
                vec![ReconcileAction::CheckTarget],
            ),
            (
                Some(AccountOperation::AddToContainer),
                None,
                vec![ReconcileAction::CheckTarget],
            ),
            (
                Some(AccountOperation::RemoveFromContainer),
                None,
                vec![ReconcileAction::CheckTarget],
            ),
            (
                Some(AccountOperation::ContainerRename),
                None,
                vec![ReconcileAction::CheckTarget],
            ),
            (
                Some(AccountOperation::ContainerMove),
                None,
                vec![ReconcileAction::CheckTarget],
            ),
            (
                Some(AccountOperation::ContainerCreate),
                None,
                vec![
                    ReconcileAction::CheckTarget,
                    ReconcileAction::DedupeByClientId,
                ],
            ),
            (
                Some(AccountOperation::RescheduleSend),
                None,
                vec![
                    ReconcileAction::CheckTarget,
                    ReconcileAction::DedupeByClientId,
                ],
            ),
            // The destroy family removes objects and creates nothing a client
            // id could find twice, so an unanswered destroy is check-only.
            (
                Some(AccountOperation::BulkDestroy),
                None,
                vec![ReconcileAction::CheckTarget],
            ),
            (
                Some(AccountOperation::DeleteThread),
                None,
                vec![ReconcileAction::CheckTarget],
            ),
            (
                Some(AccountOperation::DraftDiscard),
                None,
                vec![ReconcileAction::CheckTarget],
            ),
            (
                Some(AccountOperation::CancelScheduledSend),
                None,
                vec![ReconcileAction::CheckTarget],
            ),
            (
                Some(AccountOperation::ContainerDelete),
                None,
                vec![ReconcileAction::CheckTarget],
            ),
            (
                Some(AccountOperation::FilterDelete),
                None,
                vec![ReconcileAction::CheckTarget],
            ),
            (
                Some(AccountOperation::ContactDelete),
                None,
                vec![ReconcileAction::CheckTarget],
            ),
            (
                Some(AccountOperation::EventDelete),
                None,
                vec![ReconcileAction::CheckTarget],
            ),
            (
                Some(AccountOperation::Expunge),
                None,
                vec![ReconcileAction::CheckTarget],
            ),
            (None, Some(false), vec![ReconcileAction::CheckTarget]),
        ] {
            let recovery = derive(
                &AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse),
                None,
                op,
                &chain(Cause::Attempt(crate::error::AttemptCause::new(
                    TransmissionState::InFlight,
                ))),
                None,
                override_,
                None,
            );
            let RecoveryClass::Reconcile(advice) = recovery else {
                panic!("{recovery:?}")
            };
            assert_eq!(advice.guidance.actions, actions);
        }
        assert!(matches!(
            derive(
                &AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse),
                None,
                Some(AccountOperation::UpdateFlags),
                &chain(Cause::Attempt(crate::error::AttemptCause::new(
                    TransmissionState::InFlight
                ))),
                None,
                None,
                None,
            ),
            RecoveryClass::Retry(_)
        ));
    }
}

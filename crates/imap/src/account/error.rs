//! IMAP -> `AccountError` translation boundary.
//!
//! This module owns IMAP account error classification and decoration.
//! Account-trait call sites translate crate-private `crate::Error` through
//! `into_account_error` with an `ImapErrorContext`, or use the domain
//! constructors below. Submission translation belongs to its sibling boundary;
//! shared classifications remain owned by `bifrost-types`.
//!
//! Why this matters: the central recovery mapping in
//! `bifrost_types::error::recovery` derives `RecoveryClass` from
//! `(kind, scope, operation, primary_cause)`, where the primary cause is
//! often a `Cause::Attempt(AttemptCause { transmission_state })`. IMAP
//! is its own transport (no `bifrost-net` for protocol traffic), so the
//! driver / pipeline owns the wire-level evidence of whether a command's
//! bytes ever crossed the side-effect boundary. That evidence has to
//! survive into the chain or the engine will silently retry
//! non-idempotent operations across `InFlight` transport drops.
//!
//! The crate root sets `#![allow(dead_code)]`, which is load-bearing for the
//! protocol surface (command builders and response types that consumers use
//! but the crate itself does not). It is actively harmful HERE: a guard in
//! this module that nothing arms is a silent hole in the contract above, and
//! `Translation::skip_attempt_cause` was exactly that - documented as
//! suppressing a `try_build` invariant violation, never assigned `true`, so
//! the guarantee was upheld by comment only. This module opts back in so the
//! compiler reports an unreachable translation rather than a human catching
//! it on the next audit.
#![warn(dead_code)]

use bifrost_types::{
    AbsenceEvidence, AccessCause, AccountError, AccountErrorBuilder, AccountErrorKind,
    AccountOperation, AttemptCause, AuthCause, Cause, CursorScope, DiagnosticText, ErrorScope,
    ImapResponseCode, InternalCause, InternalErrorKind, PrimaryCause, Protocol, ProtocolErrorKind,
    Provider, RequestCause, ResourceKind, ServerCause, StateCause, StrategyDowngrade,
    ThrottleScope, TransmissionState, TransportCause, TransportErrorKind, WireCause,
};

use crate::Error;
use crate::types::{MailboxName, ResponseCode};

/// Context carried alongside `crate::Error` across the account boundary.
///
/// Constructed at every account-trait call site with the operation under
/// way and the scope identifying which mailbox / message / thread the
/// error pertains to. `transmission_state` is a fallback only - the
/// translation prefers `Error::attempt()` when the driver populated it.
#[derive(Clone, Debug)]
pub(crate) struct ImapErrorContext {
    pub(crate) operation: AccountOperation,
    pub(crate) scope: Option<ErrorScope>,
    pub(crate) provider: Option<Provider>,
    pub(crate) idempotency_override: Option<bool>,
    pub(crate) transmission_state: Option<TransmissionState>,
    /// Extra support-only diagnostics the call site knows and the wire
    /// error does not - notably a confirmed partial side effect that
    /// already landed before this failure. Appended to whatever text the
    /// classification produces; it never replaces the classification, so
    /// the `RecoveryClass` derivation still sees the real failure.
    pub(crate) extra_text: Vec<DiagnosticText>,
    /// The failing leg: `Imap`, or `ManageSieve` for the filter connection.
    protocol: Protocol,
}

const ERROR_CONTEXT: bifrost_types::AccountErrorContext =
    bifrost_types::AccountErrorContext::new(None, Protocol::Imap);

impl ImapErrorContext {
    fn identity(&self) -> bifrost_types::AccountErrorContext {
        bifrost_types::AccountErrorContext::new(self.provider, self.protocol)
    }

    pub(crate) fn operation(operation: AccountOperation) -> Self {
        Self {
            operation,
            scope: None,
            provider: None,
            idempotency_override: None,
            transmission_state: None,
            extra_text: Vec::new(),
            protocol: Protocol::Imap,
        }
    }

    /// A failure on the ManageSieve leg. Filter failures carry their own
    /// protocol identity so they are never attributed to the IMAP session.
    pub(crate) fn sieve(operation: AccountOperation) -> Self {
        Self {
            protocol: Protocol::ManageSieve,
            ..Self::operation(operation)
        }
    }

    /// Unused: every producer reaches for a scope-shaped helper below
    /// (`with_cursor_scope` / `with_folder_scope` / `with_message_id`)
    /// rather than naming an `ErrorScope` directly.
    #[allow(dead_code)]
    #[must_use]
    pub(crate) fn with_scope(mut self, scope: ErrorScope) -> Self {
        self.scope = Some(scope);
        self
    }

    /// Unused today: folder producers use `with_folder_scope`; kept as the
    /// cursor-scope sibling for non-folder cursors.
    #[allow(dead_code)]
    #[must_use]
    pub(crate) fn with_cursor_scope(mut self, scope: CursorScope) -> Self {
        self.scope = Some(ErrorScope::Cursor(scope));
        self
    }

    /// Production-dead: every folder producer migrated to
    /// `with_folder_scope` (`ErrorScope::Cursor(Folder(_))`). Tests still
    /// use it, so the scope READERS must keep accepting `Mailbox { id }` -
    /// see `id_from_scope` / `mailbox_throttle`, where assuming otherwise
    /// made `ThrottleScope::ScopedResource` unreachable in production while its
    /// test kept passing.
    #[allow(dead_code)]
    #[must_use]
    pub(crate) fn with_mailbox(mut self, mailbox: &MailboxName) -> Self {
        self.scope = Some(ErrorScope::Mailbox {
            id: mailbox.account_id().into(),
        });
        self
    }

    /// Like `with_mailbox` but produces an `ErrorScope::Cursor(Folder(_))`
    /// instead of `Mailbox { id }`. Folder-scoped operations (STORE,
    /// FETCH against a folder, mutation paths) use this so that the
    /// `EXPUNGEISSUED` / `CLOSED` / `NotificationOverflow` response
    /// codes - which classify as `SyncState(CursorInvalid)` - build a
    /// structurally valid error. The previous shape paired
    /// `ErrorScope::Mailbox` with `CursorInvalid` and relied on a
    /// translation-boundary auto-promote shim to fix it up; this
    /// helper makes the cursor scoping explicit at the producer.
    #[must_use]
    pub(crate) fn with_folder_scope(mut self, mailbox: &MailboxName) -> Self {
        self.scope = Some(ErrorScope::Cursor(CursorScope::Folder(
            bifrost_types::FolderId(mailbox.account_id()),
        )));
        self
    }

    #[must_use]
    pub(crate) fn with_message_id(mut self, id: impl Into<String>) -> Self {
        self.scope = Some(ErrorScope::Message {
            id: (id.into()).into(),
        });
        self
    }

    /// The IMAP driver stamps transmission state on the `Error` itself
    /// (`error.attempt()`), which `into_account_error` prefers over the
    /// context, so IMAP callers leave this unset. ManageSieve has no driver:
    /// its account layer sets `InFlight` here for a write whose answer never
    /// confirmed it (`WriteOutcome::Unconfirmed`), and `sieve_account_error`
    /// lets that override the `Acknowledged` a tagged `BYE` would otherwise
    /// read as.
    #[must_use]
    pub(crate) fn with_transmission_state(mut self, state: TransmissionState) -> Self {
        self.transmission_state = Some(state);
        self
    }

    /// Unused by design: IMAP lets `derive` recompute idempotency from the
    /// operation via the central `AccountOperation::is_idempotent` table
    /// rather than overriding per error. Builder round-trips preserve any
    /// explicit override, including through submission restamping.
    #[allow(dead_code)]
    #[must_use]
    pub(crate) fn with_idempotency_override(mut self, idempotent: bool) -> Self {
        self.idempotency_override = Some(idempotent);
        self
    }
}

/// Preserve the shared OAuth classification for IMAP and ManageSieve.
pub(crate) fn oauth_token_error(error: bifrost_net_core::Error, protocol: Protocol) -> Error {
    // The operation is a placeholder: into_account_error restamps the
    // caller's operation, scope, provider and protocol when it surfaces this
    // error.
    let classified =
        bifrost_net_core::token_source_account_error(error, protocol, AccountOperation::Discover);
    Error::OAuthToken(crate::error::OAuthFailure(std::sync::Arc::new(classified)))
}

/// Translate an internal IMAP error into a public `AccountError`.
pub(crate) fn into_account_error(error: Error, ctx: ImapErrorContext) -> AccountError {
    let mut error = error;
    let mut operation_not_sent = false;
    let mut operation_unverified = false;
    let error = loop {
        error = match error {
            Error::MoveFallbackIncomplete { source, .. } => *source,
            Error::OperationNotSent(source) => {
                operation_not_sent = true;
                *source
            }
            Error::OperationUnverified(source) => {
                operation_unverified = true;
                *source
            }
            error => break error,
        };
    };
    // A token endpoint outage must retry without asking the user to replace
    // valid credentials. It supplies no IMAP server-acknowledgement evidence.
    if let Error::OAuthToken(classified) = &error {
        let mut builder = classified
            .as_ref()
            .clone()
            .into_builder()
            .context(ctx.identity())
            .operation(ctx.operation);
        if let Some(scope) = ctx.scope {
            builder = builder.scope(scope);
        }
        if let Some(idempotent) = ctx.idempotency_override {
            builder = builder.idempotency_override(idempotent);
        }
        for text in ctx.extra_text {
            builder = builder.text(text);
        }
        return builder
            .try_build()
            .expect("valid token error classification");
    }
    let attempt = error.attempt().or(ctx.transmission_state);
    let mut translation = classify(&error, &ctx);
    if operation_not_sent {
        translation.attempt = Some(TransmissionState::Unsent);
    } else if operation_unverified {
        translation.attempt = Some(TransmissionState::InFlight);
    }
    finish_translation(translation, attempt, ctx)
}

fn finish_translation(
    translation: Translation,
    attempt: Option<TransmissionState>,
    ctx: ImapErrorContext,
) -> AccountError {
    let Translation {
        primary_cause,
        wire_code,
        attempt: explicit_attempt,
        diagnostic_text,
        native_code,
        unsupported_reason,
    } = translation;
    let is_transport = matches!(primary_cause.kind(), AccountErrorKind::Transport(_));

    // Folder-scoped producers use the same typed cursor identity for recovery
    // and diagnostics, including mailbox responses translated outside changes.
    let diagnostic_scope = ctx.scope.clone();
    let mut builder = AccountErrorBuilder::new(primary_cause)
        .context(ctx.identity())
        .operation(ctx.operation);

    if let Some(reason) = unsupported_reason {
        builder = builder.unsupported_reason(reason);
    }
    if let Some(scope) = diagnostic_scope {
        builder = builder.scope(scope);
    }
    if let Some(override_) = ctx.idempotency_override {
        builder = builder.idempotency_override(override_);
    }
    if let Some(code) = native_code {
        builder = builder.native_code(code);
    }
    if let Some(text) = diagnostic_text {
        builder = builder.text(text);
    }
    for text in ctx.extra_text {
        builder = builder.text(text);
    }

    // Wire cause (IMAP response code) is pushed before the attempt
    // cause so that support exports walk wire evidence first.
    if let Some(code) = wire_code {
        builder = builder.push_cause(Cause::Wire(WireCause::Imap(code)));
    }

    // A `Transport(_)` kind means no complete server response arrived, so
    // pairing it with `Acknowledged` is a contradiction `try_build`
    // rejects outright (`TransportAcknowledged`) - which at this boundary
    // means the `.expect` below panics. Nothing constructs that pair
    // today, but nothing prevents it either: `Error::with_attempt` accepts
    // any state on the transport variants, and the driver does apply
    // `Acknowledged` after a tagged response.
    //
    // Demote rather than drop. Dropping the cause entirely would leave
    // `derive` reading its `Unsent` default, which routes a non-idempotent
    // operation to a blind retry; `InFlight` routes it to reconciliation
    // instead, and matches what `recovery::derive` itself does with this
    // pair in release builds.
    let effective_attempt = explicit_attempt.or(attempt).map(|state| {
        if is_transport && state == TransmissionState::Acknowledged {
            TransmissionState::InFlight
        } else {
            state
        }
    });
    if let Some(state) = effective_attempt {
        builder = builder.push_cause(Cause::Attempt(AttemptCause::new(state)));
    }

    builder
        .try_build()
        .expect("valid account error classification")
}

/// Adapt the sibling protocol without putting its status vocabulary in IMAP errors.
pub(crate) fn sieve_account_error(
    error: crate::sieve::Error,
    ctx: ImapErrorContext,
) -> AccountError {
    use crate::sieve::Error as Se;
    let common = match error {
        Se::Sieve { code, message } => {
            let mut translation = classify_sieve(code.as_ref(), &message, &ctx);
            // A caller-supplied state is evidence classify_sieve cannot see:
            // a BYE after a write is a tagged response that confirms nothing.
            if let Some(state) = ctx.transmission_state {
                translation.attempt = Some(state);
            }
            return finish_translation(translation, ctx.transmission_state, ctx);
        }
        Se::Io { source } => Error::Transport {
            kind: crate::error::TransportFailure::Io(crate::error::IoFailure(source)),
            attempt: None,
        },
        Se::Timeout => Error::Transport {
            kind: crate::error::TransportFailure::Timeout,
            attempt: None,
        },
        Se::StartTlsUnavailable => {
            Error::LocalRefusal(crate::error::LocalRefusal::StartTlsUnavailable)
        }
        Se::Internal(message) => Error::Internal {
            kind: crate::error::InternalFailure::Invariant(message),
            mid_exchange: None,
        },
        Se::Parse(message) => Error::Provider(crate::error::ProviderFailure::Parse(message)),
        Se::InvalidInput(message) => {
            Error::LocalRefusal(crate::error::LocalRefusal::InvalidInput(message.into()))
        }
        Se::AuthPolicy(failure) => {
            Error::LocalRefusal(crate::error::LocalRefusal::AuthPolicy(failure))
        }
        Se::Auth { message, mechanism } => Error::auth_with_mechanism(message, None, mechanism),
        Se::OAuthToken(error) => oauth_token_error(error, Protocol::ManageSieve),
        Se::Sasl(error) => Error::from(error),
    };
    into_account_error(common, ctx)
}

pub(crate) fn unsupported_with_reason(
    operation: AccountOperation,
    reason: bifrost_types::UnsupportedReason,
) -> AccountError {
    unsupported(operation)
        .into_builder()
        .unsupported_reason(reason)
        .try_build()
        .expect("valid reason on unsupported refusal")
}

/// Build an `AccountError` for a locally detected `Unsupported` PIM
/// operation. The PIM layer used to return `AccountError::Unsupported`;
/// in the new contract every unsupported call is structured.
pub(crate) fn unsupported(operation: AccountOperation) -> AccountError {
    AccountError::unsupported(operation, Protocol::Imap)
}

/// `unsupported` for a request shape the configured ManageSieve leg cannot
/// carry. An account with no ManageSieve configured keeps the IMAP refusal:
/// there is no filter leg to name.
pub(crate) fn sieve_unsupported(operation: AccountOperation) -> AccountError {
    AccountError::unsupported(operation, Protocol::ManageSieve)
}

/// Build a fatal-stream error for UIDVALIDITY change on a folder cursor.
pub(crate) fn uidvalidity_changed(
    folder: &MailboxName,
    expected: crate::types::UidValidity,
    actual: crate::types::UidValidity,
) -> AccountError {
    uidvalidity_changed_error(AccountOperation::SyncChanges, folder)
        .into_builder()
        .text(DiagnosticText::support_only(format!(
            "IMAP UIDVALIDITY changed for {} from {} to {}",
            folder.as_str(),
            expected,
            actual,
        )))
        .try_build()
        .expect("valid account error classification")
}

/// Build a fatal-stream error for HIGHESTMODSEQ regression on a folder cursor.
pub(crate) fn modseq_reset(
    folder: &MailboxName,
    previous: crate::types::ModSeq,
    current: Option<crate::types::ModSeq>,
) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::State(StateCause::CursorInvalid {
        scope: super::folder_scope(folder),
    }))
    .context(ERROR_CONTEXT)
    .operation(AccountOperation::SyncChanges)
    .scope(ErrorScope::Cursor(super::folder_scope(folder)))
    .text(DiagnosticText::support_only(format!(
        "IMAP HIGHESTMODSEQ reset for {} from {} to {:?}",
        folder.as_str(),
        previous,
        current,
    )))
    .try_build()
    .expect("valid account error classification")
}

/// Build a recoverable cursor error when a legacy QRESYNC cursor has no exact
/// membership baseline. Current server state cannot reconstruct past consumer
/// state, so the engine must inventory the scope again.
pub(crate) fn incomplete_uid_baseline(folder: &MailboxName) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::State(StateCause::CursorInvalid {
        scope: super::folder_scope(folder),
    }))
    .context(ERROR_CONTEXT)
    .operation(AccountOperation::SyncChanges)
    .scope(ErrorScope::Cursor(super::folder_scope(folder)))
    .text(DiagnosticText::support_only(format!(
        "IMAP cursor for {} has no complete UID membership baseline",
        folder.as_str(),
    )))
    .try_build()
    .expect("valid account error classification")
}

/// Build a fatal-stream error for a terminal QRESYNC/CONDSTORE strategy
/// downgrade that cannot be served on the current connection.
///
/// Unreachable today, and structurally so: a downgrade always has somewhere
/// to land (QRESYNC -> CONDSTORE -> Basic, and Basic is plain FETCH, which
/// every server serves), so the sync lanes report one as a non-fatal
/// `WarningKind::StrategyDowngraded` and continue on the weaker strategy
/// instead of failing the stream. Kept because "no terminal downgrade" is a
/// property of the current strategy ladder rather than of the error model:
/// a future strategy with no weaker peer would need exactly this.
#[allow(dead_code)]
pub(crate) fn strategy_failure(folder: &MailboxName, downgrade: StrategyDowngrade) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::State(StateCause::StrategyFailure {
        downgrade,
    }))
    .context(ERROR_CONTEXT)
    .operation(AccountOperation::SyncChanges)
    .scope(ErrorScope::Cursor(super::folder_scope(folder)))
    .try_build()
    .expect("valid account error classification")
}

/// The one folder-scoped classification every mailbox command uses:
/// `FolderWalk::error` supplies its retained entry's owner; hermetic tests
/// also call this directly with the owner they need. A
/// permission denial on a shared folder becomes `SyncState(ScopeRevoked)`
/// scoped to that folder (deriving `Engine(DisableScope(Folder(id)))`), so a
/// withdrawn share disables only that folder; every other failure keeps its
/// normal mapping.
pub(crate) fn folder_error(
    error: Error,
    folder: &MailboxName,
    shared_owner: Option<&bifrost_types::PrincipalId>,
    ctx: ImapErrorContext,
) -> AccountError {
    // A narrower scope the caller already chose (one message, for a raw
    // fetch or a poll hydrate) survives: replacing it with the folder would
    // widen an item-local failure to the whole folder. Only an unscoped
    // context defaults to the folder; a revocation re-scopes below.
    let ctx = if ctx.scope.is_none() {
        ctx.with_folder_scope(folder)
    } else {
        ctx
    };
    shared_folder_error(error, folder, shared_owner, ctx)
}

pub(crate) fn permission_denied(error: &Error, ctx: &ImapErrorContext) -> bool {
    // Token errors carry their own classification and must not reach
    // `classify`, which refuses them; unwrap the MOVE fallback wrapper too.
    let mut inner = error;
    while let Error::MoveFallbackIncomplete { source, .. }
    | Error::OperationNotSent(source)
    | Error::OperationUnverified(source) = inner
    {
        inner = source;
    }
    let kind = match inner {
        Error::OAuthToken(classified) => classified.kind().clone(),
        other => classify(other, ctx).primary_cause.kind(),
    };
    matches!(
        kind,
        AccountErrorKind::Authorization(bifrost_types::AccessErrorKind::PermissionDenied)
    )
}

/// Map a per-folder failure for a shared/other-user folder. When the
/// failure is a permission/access denial (the class that would otherwise
/// derive terminal `NoPermission`) and the folder is shared
/// (`shared_owner.is_some()`), produce a scoped `ScopeRevoked` that
/// quarantines just this folder instead of escalating account-wide. A
/// personal folder (`shared_owner == None`), or any non-permission
/// failure, flows through the normal `into_account_error` mapping - a
/// personal-folder permission loss is a genuine account-level signal.
pub(crate) fn shared_folder_error(
    error: Error,
    folder: &MailboxName,
    shared_owner: Option<&bifrost_types::PrincipalId>,
    ctx: ImapErrorContext,
) -> AccountError {
    let mut ctx = ctx;
    if let Some(owner) = shared_owner {
        ctx.extra_text.push(DiagnosticText::support_only(format!(
            "shared folder {} (owner {})",
            folder.as_str(),
            owner.0,
        )));
    }
    // The target folder is separate from the original error's scope: only
    // revocation widens an item-local denial to quarantine its shared folder.
    into_account_error(error, ctx).revoke_foreign_scope(super::folder_scope(folder), shared_owner)
}

// ---------------------------------------------------------------------
// Internal classification machinery.
// ---------------------------------------------------------------------

struct Translation {
    primary_cause: PrimaryCause,
    wire_code: Option<ImapResponseCode>,
    /// Explicit attempt-state override (used by `Bye` during command
    /// response loop, etc.). When `None`, the builder uses the
    /// `Error::attempt()` evidence.
    attempt: Option<TransmissionState>,
    diagnostic_text: Option<DiagnosticText>,
    native_code: Option<String>,
    unsupported_reason: Option<bifrost_types::UnsupportedReason>,
}

impl Translation {
    fn new(primary_cause: PrimaryCause) -> Self {
        Self {
            primary_cause,
            wire_code: None,
            attempt: None,
            diagnostic_text: None,
            native_code: None,
            unsupported_reason: None,
        }
    }
}

/// A client-side failure: `Internal(kind)`, never a provider fault. The
/// attempt state is whatever the error carries (`Error::attempt()`).
fn internal(kind: InternalErrorKind, detail: String) -> Translation {
    Translation::new(PrimaryCause::Internal(InternalCause::new(
        kind,
        Some(DiagnosticText::support_only(detail)),
    )))
}

fn classify(error: &Error, ctx: &ImapErrorContext) -> Translation {
    match error {
        Error::OAuthToken(_) => unreachable!("token errors bypass IMAP classification"),
        Error::MoveFallbackIncomplete { source, .. } => classify(source, ctx),
        Error::OperationNotSent(source) => {
            let mut translation = classify(source, ctx);
            translation.attempt = Some(TransmissionState::Unsent);
            translation
        }
        Error::OperationUnverified(source) => {
            let mut translation = classify(source, ctx);
            translation.attempt = Some(TransmissionState::InFlight);
            translation
        }
        Error::Transport {
            kind: crate::error::TransportFailure::Io(crate::error::IoFailure(source)),
            ..
        } => Translation::new(PrimaryCause::Transport(TransportCause::new(
            TransportErrorKind::Network,
            Some(DiagnosticText::support_only(source.to_string())),
        ))),
        Error::Transport {
            kind: crate::error::TransportFailure::Timeout,
            ..
        } => Translation::new(PrimaryCause::Transport(TransportCause::new(
            TransportErrorKind::Timeout,
            None,
        ))),
        Error::Transport {
            kind: crate::error::TransportFailure::Closed,
            ..
        } => Translation::new(PrimaryCause::Transport(TransportCause::new(
            TransportErrorKind::Network,
            Some(DiagnosticText::support_only("IMAP connection closed")),
        ))),
        Error::Transport {
            kind: crate::error::TransportFailure::DriverGone,
            ..
        } => Translation::new(PrimaryCause::Transport(TransportCause::new(
            TransportErrorKind::Network,
            Some(DiagnosticText::support_only("IMAP driver task gone")),
        ))),
        // Client-side failures (`reference/error-model.md`): the driver
        // panicked, never the server's fault. Its attempt state is the
        // caller's phase (`observe_driver_panic`), so a non-idempotent
        // command the driver owned when it died reconciles rather than
        // terminating.
        Error::Internal {
            kind: crate::error::InternalFailure::Panicked(message),
            ..
        } => internal(
            InternalErrorKind::Panicked,
            format!("IMAP driver panicked: {message}"),
        ),
        Error::ServerStatus(crate::error::ServerStatus::Auth {
            text,
            code,
            mechanism,
            scram,
        }) => {
            let mut translation = classify_auth(text, code.as_ref(), *mechanism);
            if let Some(refusal) = scram {
                use bifrost_sasl::RefusalClass;
                let cause = match refusal.refusal_class() {
                    RefusalClass::Credential => {
                        PrimaryCause::Auth(AuthCause::reauthorization_required())
                    }
                    RefusalClass::Policy => PrimaryCause::Access(AccessCause::PolicyBlocked),
                    RefusalClass::Protocol => PrimaryCause::Protocol {
                        kind: ProtocolErrorKind::ContractViolation,
                        wire: WireCause::MalformedResponse {
                            protocol: ctx.protocol,
                            detail: Some(DiagnosticText::support_only(text.to_owned())),
                        },
                    },
                    RefusalClass::Unavailable => {
                        PrimaryCause::Server(ServerCause::Unavailable { retry_hint: None })
                    }
                    _ => unreachable!("unmapped SCRAM refusal class"),
                };
                translation.primary_cause = cause;
            }
            translation
        }
        Error::LocalRefusal(crate::error::LocalRefusal::AuthPolicy(failure)) => {
            let mut t = Translation::new(PrimaryCause::Access(AccessCause::PolicyBlocked));
            t.diagnostic_text = Some(DiagnosticText::support_only(failure.to_string()));
            t
        }
        Error::LocalRefusal(crate::error::LocalRefusal::StartTlsUnavailable) => {
            let mut t = Translation::new(PrimaryCause::Access(AccessCause::PolicyBlocked));
            // PREAUTH can make the required upgrade illegal even when the
            // greeting advertises STARTTLS. Describe the session requirement.
            t.diagnostic_text = Some(DiagnosticText::support_only(
                "required STARTTLS upgrade is unavailable in this session",
            ));
            t
        }
        Error::ServerStatus(crate::error::ServerStatus::No { text, code, .. }) => {
            classify_status(text, code.as_ref(), StatusFallback::No, ctx)
        }
        Error::ServerStatus(crate::error::ServerStatus::Bad { text, code, .. }) => {
            classify_status(text, code.as_ref(), StatusFallback::Bad, ctx)
        }
        Error::Bye { text, code, .. } => {
            classify_status(text, code.as_ref(), StatusFallback::Bye, ctx)
        }
        Error::Provider(crate::error::ProviderFailure::Protocol(msg)) => {
            Translation::new(PrimaryCause::Protocol {
                kind: ProtocolErrorKind::ContractViolation,
                wire: WireCause::MalformedResponse {
                    protocol: ctx.protocol,
                    detail: Some(DiagnosticText::support_only(msg.clone())),
                },
            })
        }
        Error::Provider(kind @ crate::error::ProviderFailure::MessageViewChanged) => {
            Translation::new(PrimaryCause::Protocol {
                kind: ProtocolErrorKind::ContractViolation,
                wire: WireCause::MalformedResponse {
                    protocol: ctx.protocol,
                    detail: Some(DiagnosticText::support_only(kind.to_string())),
                },
            })
        }
        // Same recovery class as `Protocol` (`ProviderContractViolation`);
        // the kind only records that the server omitted something mandatory.
        Error::Provider(crate::error::ProviderFailure::Missing(msg)) => {
            Translation::new(PrimaryCause::Protocol {
                kind: ProtocolErrorKind::MissingField,
                wire: WireCause::MalformedResponse {
                    protocol: ctx.protocol,
                    detail: Some(DiagnosticText::support_only(msg.clone())),
                },
            })
        }
        Error::Provider(crate::error::ProviderFailure::Parse(msg)) => {
            Translation::new(PrimaryCause::Protocol {
                kind: ProtocolErrorKind::ParseFailed,
                wire: WireCause::MalformedResponse {
                    protocol: ctx.protocol,
                    detail: Some(DiagnosticText::support_only(msg.clone())),
                },
            })
        }
        Error::LocalRefusal(crate::error::LocalRefusal::StaleSelection(folder)) => {
            Translation::new(PrimaryCause::State(StateCause::CursorInvalid {
                scope: super::folder_scope(folder),
            }))
        }
        Error::LocalRefusal(crate::error::LocalRefusal::InvalidInput(msg)) => {
            Translation::new(PrimaryCause::Request(RequestCause::Malformed {
                detail: DiagnosticText::support_only(msg.clone()),
            }))
        }
        // Local refusals, all made before the first byte. None of them is a
        // provider fault (`reference/error-model.md`, "Local refusals").
        Error::LocalRefusal(crate::error::LocalRefusal::InvalidState(msg)) => {
            Translation::new(PrimaryCause::Request(RequestCause::Malformed {
                detail: DiagnosticText::support_only(msg.clone()),
            }))
        }
        Error::LocalRefusal(crate::error::LocalRefusal::StateChangedBeforeSend(msg)) => {
            let mut t = Translation::new(PrimaryCause::State(
                bifrost_types::StateCause::ConcurrencyConflict,
            ));
            t.diagnostic_text = Some(DiagnosticText::support_only(msg.clone()));
            t.attempt = Some(TransmissionState::Unsent);
            t
        }
        Error::LocalRefusal(crate::error::LocalRefusal::UnsupportedOperation(msg)) => {
            let operation = ctx.operation;
            let mut t = Translation::new(PrimaryCause::Request(RequestCause::Unsupported {
                operation,
            }));
            t.diagnostic_text = Some(DiagnosticText::support_only(msg.clone()));
            t
        }
        Error::Internal {
            kind: crate::error::InternalFailure::Invariant(msg),
            ..
        } => internal(InternalErrorKind::InvariantViolated, msg.clone()),
        Error::Internal {
            kind: crate::error::InternalFailure::Runtime(msg),
            ..
        } => internal(InternalErrorKind::RuntimeFailure, msg.clone()),
        Error::LocalRefusal(crate::error::LocalRefusal::MissingCapability(cap)) => {
            let operation = ctx.operation;
            let mut t = Translation::new(PrimaryCause::Request(RequestCause::Unsupported {
                operation,
            }));
            t.unsupported_reason = Some(bifrost_types::UnsupportedReason::CapabilityUnavailable);
            t.diagnostic_text = Some(DiagnosticText::support_only(cap.clone()));
            t
        }
        Error::LocalRefusal(crate::error::LocalRefusal::AppendLimit { size, limit }) => {
            Translation::new(PrimaryCause::Request(RequestCause::PayloadTooLarge {
                detail: DiagnosticText::support_only(format!(
                    "message size {size} exceeds server APPENDLIMIT of {limit}"
                )),
            }))
        }
        // These budgets protect the implementation's retained results. An
        // Outlook user did not submit malformed data by opening a large mail.
        Error::ResultLimit(crate::error::ResultLimit::Fetch {
            estimated, limit, ..
        }) => {
            let mut t = internal(
                InternalErrorKind::LimitExceeded,
                format!("FETCH estimated size {estimated} exceeds caller budget {limit}"),
            );
            t.attempt = Some(TransmissionState::Acknowledged);
            t
        }
        Error::ResultLimit(crate::error::ResultLimit::FetchLiteral { estimated, limit }) => {
            let mut t = internal(
                InternalErrorKind::LimitExceeded,
                format!("FETCH literal bytes {estimated} exceed caller budget {limit}"),
            );
            // The literal was refused before its bytes and tagged completion
            // were read; no complete server answer has been acknowledged.
            t.attempt = Some(TransmissionState::InFlight);
            t
        }
        Error::ResultLimit(crate::error::ResultLimit::SearchTruncated { returned, omitted }) => {
            let mut t = internal(
                InternalErrorKind::LimitExceeded,
                format!(
                    "UID SEARCH result exceeded the local expansion limit after {returned} IDs; \
                         omitted {omitted:?}"
                ),
            );
            // The server answered the search. The account boundary must not
            // return a partial Page as a successful result.
            t.attempt = Some(TransmissionState::Acknowledged);
            t
        }
        Error::LocalRefusal(crate::error::LocalRefusal::InvalidAppendDate(msg)) => {
            Translation::new(PrimaryCause::Request(RequestCause::Malformed {
                detail: DiagnosticText::support_only(msg.clone()),
            }))
        }
    }
}

/// Map a ManageSieve rejection (RFC 5804 1.3) onto the shared taxonomy.
///
/// An unrecognized or absent code falls through to the same
/// `Server(Error { status: None })` this crate produced for every sieve
/// rejection before the codes were parsed - terminal `ProviderRefused`,
/// which is the right default for "the server refused and did not say
/// why". The point of the table is the codes where that default is
/// actively wrong.
fn classify_sieve(
    code: Option<&crate::sieve::SieveResponseCode>,
    message: &str,
    ctx: &ImapErrorContext,
) -> Translation {
    use crate::sieve::SieveResponseCode as Sc;

    // Classify by what the code means (unrecognized hierarchical detail
    // resolves to its recognized ancestor), record what the server sent.
    let meaning = code.map(Sc::meaning);
    let mut t = match meaning.as_ref() {
        // Explicitly transient: the server asked to be retried. Deriving
        // this terminal was the imap-S1 defect.
        Some(Sc::TryLater) => Translation::new(PrimaryCause::Server(ServerCause::Unavailable {
            retry_hint: None,
        })),
        // A script over the per-script size limit can never be stored
        // unchanged, so retrying it is wrong; like IMAP TOOBIG it is a
        // fixed limit on the submitted item. An enterprise user expects
        // "this rule is too large", not a silent retry. `native_code` keeps
        // `QUOTA/MAXSIZE` as the quota evidence.
        Some(Sc::QuotaMaxSize) => {
            Translation::new(PrimaryCause::Request(RequestCause::PayloadTooLarge {
                detail: DiagnosticText::support_only(
                    "ManageSieve script exceeds the server's per-script size limit",
                ),
            }))
        }
        // Bare QUOTA and QUOTA/MAXSCRIPTS are stored-inventory capacity: the
        // same request succeeds once a script is deleted, the shape of IMAP
        // OVERQUOTA and HTTP 507, so they stay QuotaExhausted.
        Some(Sc::Quota | Sc::QuotaMaxScripts) => {
            Translation::new(PrimaryCause::Server(ServerCause::QuotaExhausted {
                throttle: bifrost_types::Throttle {
                    scope: Some(ThrottleScope::Account),
                    ..Default::default()
                },
                retry_hint: None,
            }))
        }
        Some(Sc::NonExistent) => Translation::new(PrimaryCause::Request(RequestCause::NotFound {
            what: ResourceKind::Filter,
            id: None,
            evidence: AbsenceEvidence::Unqualified,
        })),
        // ManageSieve names are the script identity, so ALREADYEXISTS
        // (RENAMESCRIPT onto a taken name, RFC 5804 2.11.1) is a name
        // collision. Refreshing state does not free the name, so this is not
        // the ConcurrencyConflict a retry-after-refresh would follow: an
        // Outlook user creating a rule with a taken name expects "choose
        // another name". Same taxonomy as the account layer's own refusal
        // when it sees the name taken before writing.
        Some(Sc::AlreadyExists) => {
            Translation::new(PrimaryCause::Request(RequestCause::PreconditionFailed {
                detail: DiagnosticText::support_only(
                    "a ManageSieve script with this name already exists",
                ),
            }))
        }
        // Deleting or overwriting the active script. A precondition the
        // caller must satisfy (deactivate first), not a server fault.
        Some(Sc::Active) => {
            Translation::new(PrimaryCause::Request(RequestCause::PreconditionFailed {
                detail: DiagnosticText::support_only(
                    "ManageSieve refused the operation on the ACTIVE script",
                ),
            }))
        }
        // Mechanism / channel strength refusals during AUTHENTICATE.
        Some(Sc::AuthTooWeak | Sc::EncryptNeeded) => {
            Translation::new(PrimaryCause::Access(AccessCause::PolicyBlocked))
        }
        Some(Sc::TransitionNeeded | Sc::Sasl) => {
            Translation::new(PrimaryCause::Auth(AuthCause::reauthorization_required()))
        }
        Some(Sc::Referral) => {
            let operation = ctx.operation;
            Translation::new(PrimaryCause::Request(RequestCause::Unsupported {
                operation,
            }))
        }
        // `WARNINGS` and `TAG` are advisory and ride on `OK` too, so on a
        // rejection they say nothing about why. Unknown extension codes
        // likewise. Both take the status-level default.
        Some(Sc::Warnings | Sc::Tag | Sc::Other(_)) | None => {
            Translation::new(PrimaryCause::Server(ServerCause::error(None)))
        }
    };

    if let Some(code) = code {
        t.native_code = Some(code.code().to_owned());
    }
    if !message.is_empty() {
        t.diagnostic_text = Some(DiagnosticText::support_only(message.to_owned()));
    }
    // A tagged ManageSieve response is server-acknowledged.
    t.attempt = Some(TransmissionState::Acknowledged);
    t
}

/// Translate a server AUTHENTICATE / LOGIN rejection.
///
/// `mechanism` names the rung the server refused. It rides into the
/// SUPPORT-ONLY diagnostic tier (`DetailVisibility::SupportOnly`), never the
/// telemetry tier: not because the token is sensitive - it crosses the wire in
/// clear on both the AUTHENTICATE line and the CAPABILITY advertisement - but
/// because the telemetry tier carries no free-form text at all
/// (`telemetry_has_no_free_form_text`), and a mechanism name is not a stable
/// discriminant the shared error model declares. It is deliberately not a new
/// typed field on `AccountError`: the failure information belongs in the
/// existing diagnostics-consent machinery, reachable through
/// `support_consented()`.
///
/// This closes the asymmetry with the LOCAL-policy path, where
/// `AuthPolicyFailure::Display` already names mechanisms. Before this, the
/// paths where a SERVER refused a mechanism were the only ones that could not
/// say which one.
fn classify_auth(
    text: &str,
    code: Option<&ResponseCode>,
    mechanism: Option<crate::types::AuthMechanism>,
) -> Translation {
    let cause = match code {
        Some(ResponseCode::Expired) => PrimaryCause::Auth(AuthCause::Expired),
        Some(ResponseCode::AuthenticationFailed) | None => {
            PrimaryCause::Auth(AuthCause::reauthorization_required())
        }
        Some(ResponseCode::AuthorizationFailed) => {
            PrimaryCause::Access(AccessCause::PermissionDenied { resource: None })
        }
        Some(ResponseCode::PrivacyRequired) => PrimaryCause::Access(AccessCause::PolicyBlocked),
        _ => PrimaryCause::Auth(AuthCause::reauthorization_required()),
    };
    let mut t = Translation::new(cause);
    let mechanism = mechanism.map(crate::types::AuthMechanism::name);
    let detail = match (text.is_empty(), mechanism) {
        (false, Some(mechanism)) => Some(format!("{text} (mechanism {mechanism})")),
        (true, Some(mechanism)) => Some(format!("server refused mechanism {mechanism}")),
        (false, None) => Some(text.to_owned()),
        (true, None) => None,
    };
    if let Some(detail) = detail {
        t.diagnostic_text = Some(DiagnosticText::support_only(detail));
    }
    if let Some(code) = code {
        let wire_code = ImapResponseCode::from(code);
        t.native_code = Some(wire_code.code().to_owned());
        t.wire_code = Some(wire_code);
    }
    // Auth failures are server-acknowledged tagged responses.
    t.attempt = Some(TransmissionState::Acknowledged);
    t
}

enum StatusFallback {
    No,
    Bad,
    Bye,
}

fn classify_status(
    text: &str,
    code: Option<&ResponseCode>,
    fallback: StatusFallback,
    ctx: &ImapErrorContext,
) -> Translation {
    let mut t = if let Some(code) = code {
        classify_response_code(code, ctx).unwrap_or_else(|| fallback_status(text, &fallback))
    } else {
        fallback_status(text, &fallback)
    };
    if let Some(code) = code {
        let wire_code = ImapResponseCode::from(code);
        // An unknown extension code keeps the server's own spelling here on
        // purpose. A fixed `OTHER` was tried and was a defect: it erased the
        // one fact an operator needs about an unrecognized code. The field is
        // bounded in length and charset by the telemetry token, not in
        // cardinality; a spelling the token refuses (an unknown `METADATA`
        // sub-code with its space, for example) drops to support-only text.
        t.native_code = Some(wire_code.code().to_owned());
        t.wire_code = Some(wire_code);
        // For parameterized codes whose payload is interesting, attach
        // as support-only text if not already set.
        if t.diagnostic_text.is_none()
            && let Some(payload) = response_code_payload(code)
        {
            t.diagnostic_text = Some(payload);
        }
    }
    if !text.is_empty() && t.diagnostic_text.is_none() {
        t.diagnostic_text = Some(DiagnosticText::support_only(text.to_owned()));
    }
    t
}

fn fallback_status(_text: &str, fallback: &StatusFallback) -> Translation {
    match fallback {
        StatusFallback::No => Translation::new(PrimaryCause::Server(ServerCause::error(None))),
        StatusFallback::Bad => Translation::new(PrimaryCause::Request(RequestCause::Malformed {
            detail: DiagnosticText::support_only("server returned BAD with no response code"),
        })),
        StatusFallback::Bye => Translation::new(PrimaryCause::Server(ServerCause::Unavailable {
            retry_hint: None,
        })),
    }
}

fn classify_response_code(code: &ResponseCode, ctx: &ImapErrorContext) -> Option<Translation> {
    let resource_from_scope = || match ctx.scope.as_ref() {
        Some(ErrorScope::Mailbox { .. }) | Some(ErrorScope::Cursor(CursorScope::Folder(_))) => {
            Some(ResourceKind::Mailbox)
        }
        Some(ErrorScope::Message { .. }) => Some(ResourceKind::Message),
        Some(ErrorScope::Thread { .. }) => Some(ResourceKind::Thread),
        _ => None,
    };
    // All three scope readers must accept BOTH mailbox shapes. Folder
    // producers carry `ErrorScope::Cursor(Folder(id))` (see
    // `with_folder_scope`), not `ErrorScope::Mailbox { id }` - so a reader
    // matching only the latter silently degrades on every real
    // folder-scoped failure rather than on none of them.
    let id_from_scope = || match ctx.scope.as_ref() {
        Some(ErrorScope::Mailbox { id }) => Some(id.0.clone()),
        Some(ErrorScope::Cursor(CursorScope::Folder(folder))) => Some(folder.0.clone()),
        Some(ErrorScope::Message { id }) => Some(id.0.clone()),
        Some(ErrorScope::Thread { id }) => Some(id.0.clone()),
        _ => None,
    };
    let mailbox_throttle = || match ctx.scope.as_ref() {
        Some(ErrorScope::Mailbox { .. } | ErrorScope::Cursor(CursorScope::Folder(_))) => {
            ThrottleScope::ScopedResource
        }
        _ => ThrottleScope::Account,
    };

    // A mailbox response can arrive outside a cursor operation. Without a
    // known folder, rediscover the account instead of inventing a scope. Users
    // expect lost selected state to recover without quarantining another folder.
    let cursor_state = || {
        let scope = match ctx.scope.as_ref() {
            Some(ErrorScope::Cursor(scope)) => Some(scope.clone()),
            Some(ErrorScope::Mailbox { id }) => {
                Some(CursorScope::Folder(bifrost_types::FolderId(id.0.clone())))
            }
            _ => None,
        };
        match scope {
            Some(scope) => PrimaryCause::State(StateCause::CursorInvalid { scope }),
            None => PrimaryCause::State(StateCause::CapabilityChanged { delta: None }),
        }
    };
    let t = match code {
        // Each arm produces an owned Translation. Some arms below mutate
        // it locally before yielding; the outer binding stays immutable.
        // Auth / policy
        ResponseCode::AuthenticationFailed => {
            Translation::new(PrimaryCause::Auth(AuthCause::reauthorization_required()))
        }
        ResponseCode::Expired => Translation::new(PrimaryCause::Auth(AuthCause::Expired)),
        ResponseCode::AuthorizationFailed | ResponseCode::NoPerm => {
            Translation::new(PrimaryCause::Access(AccessCause::PermissionDenied {
                resource: resource_from_scope(),
            }))
        }
        ResponseCode::PrivacyRequired | ResponseCode::ContactAdmin => {
            Translation::new(PrimaryCause::Access(AccessCause::PolicyBlocked))
        }
        ResponseCode::MetadataNoPrivate => {
            Translation::new(PrimaryCause::Access(AccessCause::PermissionDenied {
                resource: Some(ResourceKind::Mailbox),
            }))
        }

        // Transient server
        ResponseCode::Unavailable
        | ResponseCode::InUse
        | ResponseCode::Corruption
        | ResponseCode::TempFail(_) => {
            Translation::new(PrimaryCause::Server(ServerCause::Unavailable {
                retry_hint: None,
            }))
        }
        ResponseCode::ServerBug => Translation::new(PrimaryCause::Protocol {
            kind: ProtocolErrorKind::ContractViolation,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Imap,
                detail: Some(DiagnosticText::support_only("server returned [SERVERBUG]")),
            },
        }),

        // Mailbox / cursor state
        ResponseCode::ExpungeIssued | ResponseCode::Closed => Translation::new(cursor_state()),
        ResponseCode::NoModSeq => {
            Translation::new(PrimaryCause::State(StateCause::StrategyFailure {
                downgrade: StrategyDowngrade::CondstoreToBasic,
            }))
        }
        ResponseCode::Modified(_)
        | ResponseCode::AlreadyExists
        | ResponseCode::HasChildren
        | ResponseCode::NoUpdate(_) => {
            Translation::new(PrimaryCause::State(StateCause::ConcurrencyConflict))
        }
        ResponseCode::NonExistent => {
            let resource = resource_from_scope().unwrap_or(ResourceKind::Mailbox);
            Translation::new(PrimaryCause::Request(RequestCause::NotFound {
                what: resource,
                id: id_from_scope(),
                evidence: AbsenceEvidence::Unqualified,
            }))
        }
        ResponseCode::TryCreate => {
            Translation::new(PrimaryCause::Request(RequestCause::NotFound {
                what: ResourceKind::Mailbox,
                id: id_from_scope(),
                evidence: AbsenceEvidence::Unqualified,
            }))
        }

        // Quota / limits. RFC 5530 OVERQUOTA is mailbox storage capacity: it
        // frees as mail is deleted or expunged, so the unchanged request can
        // succeed later and QuotaExhausted is right. A fixed per-item limit
        // has its own code (TOOBIG, below) and is PayloadTooLarge.
        ResponseCode::OverQuota => {
            Translation::new(PrimaryCause::Server(ServerCause::QuotaExhausted {
                throttle: bifrost_types::Throttle {
                    scope: Some(ThrottleScope::Account),
                    ..Default::default()
                },
                retry_hint: None,
            }))
        }
        ResponseCode::Limit => Translation::new(PrimaryCause::Server(ServerCause::RateLimited {
            throttle: bifrost_types::Throttle {
                scope: Some(mailbox_throttle()),
                ..Default::default()
            },
            retry_hint: None,
        })),
        ResponseCode::MetadataTooMany => {
            Translation::new(PrimaryCause::Server(ServerCause::QuotaExhausted {
                throttle: bifrost_types::Throttle {
                    scope: Some(ThrottleScope::Account),
                    ..Default::default()
                },
                retry_hint: None,
            }))
        }
        ResponseCode::TooBig
        | ResponseCode::MaxConvertMessages(_)
        | ResponseCode::MaxConvertParts(_)
        | ResponseCode::MetadataMaxSize(_) => {
            Translation::new(PrimaryCause::Request(RequestCause::PayloadTooLarge {
                detail: DiagnosticText::support_only(
                    ImapResponseCode::from(code).code().to_owned(),
                ),
            }))
        }

        // Unsupported / unknown feature
        ResponseCode::BadCharset(_) => {
            let operation = ctx.operation;
            Translation::new(PrimaryCause::Request(RequestCause::Unsupported {
                operation,
            }))
        }
        ResponseCode::Cannot | ResponseCode::Annotate(_) | ResponseCode::Annotations(_) => {
            let operation = ctx.operation;
            Translation::new(PrimaryCause::Request(RequestCause::Unsupported {
                operation,
            }))
        }
        ResponseCode::BadComparator(_) => {
            Translation::new(PrimaryCause::Request(RequestCause::Unsupported {
                operation: AccountOperation::Search,
            }))
        }
        ResponseCode::BadEvent(_) | ResponseCode::UndefinedFilter(_) => {
            Translation::new(PrimaryCause::Request(RequestCause::Unsupported {
                operation: AccountOperation::PushSubscribe,
            }))
        }
        ResponseCode::UnknownCte => {
            let operation = ctx.operation;
            Translation::new(PrimaryCause::Request(RequestCause::Unsupported {
                operation,
            }))
        }
        ResponseCode::CompressionActive => Translation::new(PrimaryCause::Protocol {
            kind: ProtocolErrorKind::ContractViolation,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Imap,
                detail: Some(DiagnosticText::support_only(
                    "server returned [COMPRESSIONACTIVE]",
                )),
            },
        }),
        ResponseCode::UseAttr => {
            let operation = ctx.operation;
            Translation::new(PrimaryCause::Request(RequestCause::Unsupported {
                operation,
            }))
        }

        // Referral and URL
        ResponseCode::Referral(_) => {
            let operation = ctx.operation;
            Translation::new(PrimaryCause::Request(RequestCause::Unsupported {
                operation,
            }))
        }
        ResponseCode::NewName(_) => Translation::new(PrimaryCause::Protocol {
            kind: ProtocolErrorKind::Unknown,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Imap,
                detail: Some(DiagnosticText::support_only("[NEWNAME]")),
            },
        }),
        ResponseCode::UrlMech(_) => {
            let operation = ctx.operation;
            Translation::new(PrimaryCause::Request(RequestCause::Unsupported {
                operation,
            }))
        }
        ResponseCode::BadUrl(_) => {
            Translation::new(PrimaryCause::Request(RequestCause::Malformed {
                detail: DiagnosticText::support_only("[BADURL]"),
            }))
        }

        // Parse and bug
        ResponseCode::Parse => Translation::new(PrimaryCause::Protocol {
            kind: ProtocolErrorKind::ParseFailed,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Imap,
                detail: Some(DiagnosticText::support_only("[PARSE]")),
            },
        }),
        ResponseCode::ClientBug => {
            Translation::new(PrimaryCause::Request(RequestCause::Malformed {
                detail: DiagnosticText::support_only("[CLIENTBUG]"),
            }))
        }

        // Search / saved-result / notification
        ResponseCode::NotSaved => {
            Translation::new(PrimaryCause::Request(RequestCause::Malformed {
                detail: DiagnosticText::support_only("[NOTSAVED]"),
            }))
        }
        ResponseCode::NotificationOverflow(_) => Translation::new(cursor_state()),

        // Other / unknown
        ResponseCode::Other { name, value } => Translation::new(PrimaryCause::Protocol {
            kind: ProtocolErrorKind::Unknown,
            wire: WireCause::Imap(ImapResponseCode::Unknown {
                code: name.clone(),
                value: value
                    .as_ref()
                    .map(|v| DiagnosticText::support_only(v.clone())),
            }),
        }),

        // Informational / state-carrying codes that don't change error semantics.
        // The caller will fall back to status classification. UIDNOTSTICKY
        // describes a selection and gives no reason to restart a scope when
        // a tagged command is refused.
        ResponseCode::Alert
        | ResponseCode::Capability(_)
        | ResponseCode::PermanentFlags(_)
        | ResponseCode::ReadOnly
        | ResponseCode::ReadWrite
        | ResponseCode::UidNext(_)
        | ResponseCode::UidNotSticky
        | ResponseCode::UidValidity(_)
        | ResponseCode::Unseen(_)
        | ResponseCode::AppendUid { .. }
        | ResponseCode::CopyUid(_)
        | ResponseCode::HighestModSeq(_)
        | ResponseCode::MailboxId(_)
        | ResponseCode::MetadataLongEntries(_) => return None,
    };

    Some(t)
}

/// Render parameterized response-code payloads as support-only diagnostic
/// text. Returns `None` when there is no useful payload.
fn response_code_payload(code: &ResponseCode) -> Option<DiagnosticText> {
    let value = match code {
        ResponseCode::BadCharset(items) if !items.is_empty() => {
            format!("BADCHARSET {}", items.join(" "))
        }
        ResponseCode::Modified(ranges) if !ranges.is_empty() => {
            format!("MODIFIED ({} ranges)", ranges.len())
        }
        ResponseCode::TempFail(Some(text))
        | ResponseCode::NoUpdate(Some(text))
        | ResponseCode::Referral(Some(text))
        | ResponseCode::UrlMech(Some(text))
        | ResponseCode::BadUrl(Some(text))
        | ResponseCode::BadComparator(Some(text))
        | ResponseCode::Annotate(Some(text))
        | ResponseCode::Annotations(Some(text))
        | ResponseCode::MaxConvertMessages(Some(text))
        | ResponseCode::MaxConvertParts(Some(text))
        | ResponseCode::NotificationOverflow(Some(text))
        | ResponseCode::BadEvent(Some(text))
        | ResponseCode::UndefinedFilter(Some(text))
        | ResponseCode::NewName(Some(text)) => text.clone(),
        ResponseCode::MetadataMaxSize(n) => format!("METADATA MAXSIZE {n}"),
        ResponseCode::MetadataLongEntries(n) => format!("METADATA LONGENTRIES {n}"),
        _ => return None,
    };
    Some(DiagnosticText::support_only(value))
}

pub(super) fn invalid_move_destination_error() -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
        detail: DiagnosticText::support_only("bulk-move destination is not a sendable mailbox"),
    }))
    .context(ERROR_CONTEXT)
    .operation(AccountOperation::BulkMove)
    .try_build()
    .expect("valid account error classification")
}

/// Build a `ConcurrencyConflict` `AccountError` for STORE UNCHANGEDSINCE
/// conflicts. Takes the caller's `AccountOperation` so flag, move, and
/// destroy paths each surface their own operation - the central recovery
/// mapping needs the correct op to pick `Retry::AfterStateRefresh` for
/// the right kind of work.
pub(super) fn concurrency_conflict_error(
    operation: AccountOperation,
    folder: &MailboxName,
) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::State(StateCause::ConcurrencyConflict))
        .context(ERROR_CONTEXT)
        .operation(operation)
        .scope(bifrost_types::ErrorScope::Cursor(
            bifrost_types::CursorScope::Folder(bifrost_types::FolderId(folder.account_id())),
        ))
        .try_build()
        .expect("valid account error classification")
}

/// Stop access to an obsolete UID generation and request folder re-inventory.
/// An enterprise Outlook user expects a rebuilt folder to refresh so the action
/// can be retried against fresh identities. RestartScope provides that recovery;
/// replaying the old UID could instead access or modify a different message.
pub(super) fn uidvalidity_changed_error(
    operation: AccountOperation,
    folder: &MailboxName,
) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::State(StateCause::CursorInvalid {
        scope: super::folder_scope(folder),
    }))
    .context(ERROR_CONTEXT)
    .operation(operation)
    .scope(ErrorScope::Cursor(super::folder_scope(folder)))
    .text(DiagnosticText::support_only(
        "target UIDVALIDITY no longer matches the selected mailbox; re-inventory the folder",
    ))
    .try_build()
    .expect("valid account error classification")
}

/// A stored inventory position that cannot be resumed (or was handed to a
/// door other than resume): the walk restarts for this folder only. The user
/// expects the folder relisted, not every folder of the account reset.
pub(super) fn inventory_restart_error(
    operation: AccountOperation,
    scope: &CursorScope,
    detail: &'static str,
) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::State(StateCause::CursorInvalid {
        scope: scope.clone(),
    }))
    .context(ERROR_CONTEXT)
    .operation(operation)
    .scope(ErrorScope::Cursor(scope.clone()))
    .text(DiagnosticText::support_only(detail))
    .try_build()
    .expect("valid account error classification")
}

/// Build a generic server refusal for a STORE command failure without a
/// specific per-item response code. Takes the caller's `AccountOperation`
/// so move / destroy / flag mutations each carry their own op.
pub(super) fn store_failed_error(
    operation: AccountOperation,
    folder: &MailboxName,
) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::error(None)))
        .context(ERROR_CONTEXT)
        .operation(operation)
        .scope(bifrost_types::ErrorScope::Cursor(
            bifrost_types::CursorScope::Folder(bifrost_types::FolderId(folder.account_id())),
        ))
        .push_cause(Cause::Attempt(AttemptCause::new(
            TransmissionState::Acknowledged,
        )))
        .text(DiagnosticText::support_only(
            "STORE command failed with no per-item response code",
        ))
        .try_build()
        .expect("valid account error classification")
}

pub(super) fn finish_partial(
    error: AccountError,
    record: bifrost_types::PartialCommitBuilder,
) -> AccountError {
    error
        .into_builder()
        .partial_commit(record)
        .try_build()
        .expect("valid IMAP partial commitment")
}

pub(super) fn hydration_uidvalidity_changed_error(folder: &MailboxName) -> AccountError {
    uidvalidity_changed_error(AccountOperation::Hydrate, folder)
}

pub(super) fn message_not_found_error(id: &super::envelope::DecodedObjectId) -> AccountError {
    fetched_message_not_found(
        &id.id,
        AccountOperation::Hydrate,
        TransmissionState::Acknowledged,
    )
}

/// A folder restriction (`SearchFilter::In`) nested inside an `Or` has no
/// faithful single-mailbox IMAP SEARCH encoding.
pub(super) fn or_folder_restriction_error(op: AccountOperation) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::InvalidArgument {
        field: Some("folder"),
        message: Some(DiagnosticText::support_only(
            "a folder restriction (In) inside an Or cannot be expressed as a \
                 single-mailbox IMAP SEARCH; restructure the query so folder scoping \
                 is not OR-ed with other criteria",
        )),
    }))
    .context(ERROR_CONTEXT)
    .operation(op)
    .try_build()
    .expect("valid account error classification")
}

/// The cursor's folder answered with a different UIDVALIDITY, so the UID
/// the walk resumes after no longer names anything there.
///
/// The folder generation is invalid, just as for a stale message id. Request
/// the same folder re-inventory; the caller must also restart search paging.
pub(super) fn search_cursor_voided(op: AccountOperation, folder: &MailboxName) -> AccountError {
    uidvalidity_changed_error(op, folder)
        .into_builder()
        .text(DiagnosticText::support_only(
            "UIDVALIDITY of the folder this search page cursor resumes in changed; repeat the search",
        ))
        .try_build()
        .expect("valid account error classification")
}

/// The message a completed `UID FETCH` did not answer for.
///
/// `hydrate_decoded` only reaches the FETCH once `valid_uids` has confirmed the
/// id's UIDVALIDITY matches the selected mailbox, so the UID is a live name in
/// the current epoch and the id was well-formed. A tagged OK with no FETCH for
/// that UID is how RFC 3501 6.4.8 / RFC 9051 6.4.9 report a UID that no longer
/// exists: the message was expunged between the caller learning the id and
/// this FETCH. That is `NotFound(Message)`, not the caller's malformed request.
/// The server answered, so the attempt is `Acknowledged`.
pub(super) fn expunged_message(id: bifrost_types::ObjectId) -> AccountError {
    fetched_message_not_found(
        &id,
        AccountOperation::HydrateMessage,
        TransmissionState::Acknowledged,
    )
}

/// Deleting a non-empty mailbox needs an explicit caller decision. An Outlook
/// user expects to empty it first, not a bug report or an automatic retry.
pub(super) fn non_empty_mailbox(folder: &MailboxName) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::PreconditionFailed {
        detail: DiagnosticText::support_only("refusing to delete non-empty IMAP mailbox"),
    }))
    .context(ERROR_CONTEXT)
    .operation(AccountOperation::ContainerDelete)
    .scope(ErrorScope::Cursor(CursorScope::Folder(
        bifrost_types::FolderId(folder.account_id()),
    )))
    .try_build()
    .expect("valid mailbox precondition classification")
}

/// Build a `Request(Malformed)` `AccountError` for local PIM failures
/// where the caller provided invalid or internally inconsistent state.
///
/// The operation is threaded in from the caller. Helpers reachable from
/// more than one PIM surface (id decode, mailbox-name validation,
/// search-criteria assembly, page-cursor parsing) take the op as a
/// parameter rather than guessing, so a locally-malformed request is
/// attributable to the PIM call that produced it. The recovery class is
/// `ClientBug` for all of them; the operation is the telemetry.
pub(super) fn pim_malformed(op: AccountOperation, detail: impl Into<String>) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
        detail: DiagnosticText::support_only(detail.into()),
    }))
    .context(ERROR_CONTEXT)
    .operation(op)
    .try_build()
    .expect("valid account error classification")
}

/// Re-stamp an `AccountError` from the submission boundary with the IMAP
/// operation that drove it, so recovery/telemetry attribute it correctly.
///
/// `into_builder` preserves idempotency and throttle overrides. Restamping
/// changes the operation without discarding the submission boundary's evidence.
/// Keep its SMTP/LMTP protocol: an enterprise user expects a permanent relay
/// refusal to stop the send queue rather than become an IMAP retry.
pub(super) fn restamp(err: AccountError, op: AccountOperation) -> AccountError {
    err.into_builder()
        .operation(op)
        .try_build()
        .expect("valid account error classification")
}

/// Attribute a provider-neutral assembler error to IMAP. The shared
/// `bifrost-types` MIME assembler leaves the protocol unset (it is shared
/// across providers); the IMAP send path stamps `Protocol::Imap` so
/// telemetry and recovery attribute the failure to this account.
pub(super) fn stamp_imap_protocol(err: AccountError) -> AccountError {
    err.into_builder()
        .context(ERROR_CONTEXT)
        .try_build()
        .expect("valid account error classification")
}

/// `NotFound(Message)` for a raw read whose UID the server no longer holds,
/// keyed by the id exactly as submitted.
pub(super) fn raw_message_not_found(id: &bifrost_types::ObjectId) -> AccountError {
    fetched_message_not_found(
        id,
        AccountOperation::OpenRawRfc822,
        TransmissionState::Acknowledged,
    )
}

pub(super) fn folder_of(
    container: &bifrost_types::ContainerId,
    op: AccountOperation,
) -> Result<MailboxName, AccountError> {
    MailboxName::from_account_id(&container.0).map_err(|err| {
        AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
            detail: DiagnosticText::support_only(format!("not an IMAP folder identity: {err}")),
        }))
        .context(ERROR_CONTEXT)
        .operation(op)
        .try_build()
        .expect("valid account error classification")
    })
}

/// `Unsupported`, scoped to the folder: a `UIDNOTSTICKY` folder's UIDs do
/// not persist across selections, so it cannot be tracked by UID.
pub(super) fn not_sticky(folder: &MailboxName, op: AccountOperation) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Unsupported {
        operation: op,
    }))
    .context(ERROR_CONTEXT)
    .operation(op)
    .scope(ErrorScope::Cursor(super::folder_scope(folder)))
    .text(DiagnosticText::support_only(
        "folder is UIDNOTSTICKY: its UIDs do not persist across selections",
    ))
    .try_build()
    .expect("valid account error classification")
}

pub(super) fn excluded_from_operand_error(
    operation: AccountOperation,
    folder: &MailboxName,
) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
        detail: DiagnosticText::support_only(
            "message id could not be placed in an IMAP UID operand",
        ),
    }))
    .context(ERROR_CONTEXT)
    .operation(operation)
    .scope(bifrost_types::ErrorScope::Cursor(super::folder_scope(
        folder,
    )))
    .try_build()
    .expect("valid account error classification")
}

/// Build a `Request(Malformed)` `AccountError` for IMAP object-id or
/// cursor decode failures. These are caller-side invalid inputs (the
/// object id was not produced by this crate or was corrupted in transit).
///
/// The operation is threaded in from the caller: `decode_object_id` and
/// `decode_thread_id` are always reached while servicing one specific
/// account-trait call (hydration, a mutation lane, a blob open, a PIM
/// primitive), so the op is known at every call site and the resulting
/// error carries it. The recovery class is `ClientBug` either way; the
/// operation is what makes the telemetry attributable to a lane.
pub(super) fn malformed(detail: &str, op: AccountOperation) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
        detail: DiagnosticText::support_only(detail.to_owned()),
    }))
    .context(ERROR_CONTEXT)
    .operation(op)
    .try_build()
    .expect("valid account error classification")
}

/// Build a `SyncState(SchemaIncompatible)` `AccountError` for IMAP
/// cursor envelope decoding failures. The cursor bytes are structurally
/// unrecognizable, which triggers the `SchemaIncompatible` engine
/// directive to clear cursor state and re-establish from inventory.
pub(super) fn schema_incompatible(detail: &str) -> AccountError {
    bifrost_types::CursorDecodeFault::Malformed
        .builder(Protocol::Imap, AccountOperation::SyncChanges)
        .text(DiagnosticText::support_only(detail.to_owned()))
        .try_build()
        .expect("valid account error classification")
}

/// A raw read refused because the selected mailbox changed epoch.
pub(super) fn raw_uidvalidity_changed(folder: &MailboxName) -> AccountError {
    uidvalidity_changed_error(AccountOperation::OpenRawRfc822, folder)
}

pub(super) fn search_folders_conflict(
    a: &MailboxName,
    b: &MailboxName,
    op: AccountOperation,
) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::InvalidArgument {
        field: Some("folder"),
        message: Some(DiagnosticText::support_only(format!(
            "search filter spans two folders ({} and {}); \
                 IMAP SEARCH cannot span multiple mailboxes in one command",
            a.as_str(),
            b.as_str()
        ))),
    }))
    .context(ERROR_CONTEXT)
    .operation(op)
    .try_build()
    .expect("valid account error classification")
}

pub(super) fn cursor_decode_fault(
    fault: bifrost_types::CursorDecodeFault,
    scope: &CursorScope,
) -> AccountError {
    fault
        .builder(Protocol::Imap, AccountOperation::SyncChanges)
        .scope(ErrorScope::Cursor(scope.clone()))
        .try_build()
        .expect("valid account error classification")
}

pub(super) fn cursor_scope_error(error: AccountError, scope: &CursorScope) -> AccountError {
    error
        .into_builder()
        .scope(ErrorScope::Cursor(scope.clone()))
        .try_build()
        .expect("valid account error classification")
}

/// A tagged successful FETCH with no matching UID proves absence and answers
/// the command. The attempt evidence describes the public operation: a read
/// was acknowledged, while a submission that depended on the read was unsent.
fn fetched_message_not_found(
    id: &bifrost_types::ObjectId,
    op: AccountOperation,
    attempt: TransmissionState,
) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::NotFound {
        what: ResourceKind::Message,
        id: Some(id.0.clone()),
        evidence: AbsenceEvidence::Unqualified,
    }))
    .context(ERROR_CONTEXT)
    .operation(op)
    .scope(ErrorScope::Message { id: id.clone() })
    .push_cause(Cause::Attempt(AttemptCause::new(attempt)))
    .try_build()
    .expect("valid account error classification")
}

/// A vanished draft is a message absence, with the SMTP submission unsent.
pub(super) fn draft_not_found(id: &bifrost_types::ObjectId) -> AccountError {
    fetched_message_not_found(id, AccountOperation::DraftSend, TransmissionState::Unsent)
}

/// One rejected scope in the `push_subscribe` failed lane.
///
/// Both refusals are `Unsupported(PushSubscribe)`: neither is a whole-request
/// fault (`Err` stays reserved for that), neither is retryable as issued, and
/// a rejected scope must not fail its siblings. They are distinguished by the
/// diagnostic text, not the kind, because a capacity refusal and a
/// scope-shape refusal need different operator action even though they carry
/// the same recovery class - bifrost-sync keeps polling either way.
pub(super) fn rejected_scope_error(detail: &'static str) -> AccountError {
    AccountError::unsupported(
        AccountOperation::PushSubscribe,
        bifrost_types::Protocol::Imap,
    )
    .into_builder()
    .text(bifrost_types::DiagnosticText::user_safe(detail))
    .try_build()
    .expect("valid push scope error")
}

/// Build a `map_err` closure that stamps every internal IMAP `Error` with
/// the operation of the calling public method. Threading operation
/// per call site is what lets the central recovery mapping distinguish
/// `Reconcile` vs `Retry::SameRequest` on non-idempotent operations.
pub(super) fn op_err(op: AccountOperation) -> impl Fn(Error) -> AccountError + Copy {
    move |e| super::account_error_with(e, ImapErrorContext::operation(op))
}

pub(super) fn folder_err<'a>(
    walk: &'a super::FolderWalk,
    op: AccountOperation,
) -> impl Fn(Error) -> AccountError + Copy + 'a {
    move |error| walk.error(error, ImapErrorContext::operation(op))
}

/// Folder-aware classification for a failure in the PREFLIGHT of a per-folder step - the
/// checkout, the SELECT/EXAMINE, the UIDVALIDITY read - restamped `Unsent`
/// relative to the operation, the rule `connection::append`'s
/// `unsent_preflight` states for APPEND. The preflight command carries its own
/// transmission evidence (a tagged `NO` to SELECT is `Acknowledged`), but that
/// is about the SELECT, not about the COPY / STORE / FETCH the operation is
/// made of, which was never sent. Publishing the SELECT's evidence would make
/// recovery reconcile a non-idempotent mutation that never reached the server.
///
/// This speaks only for the folder being prepared. Earlier folders' committed
/// effects remain in FolderProgress and are attached by the public operation;
/// an unsent preparation does not erase them.
pub(super) fn folder_preflight_err<'a>(
    walk: &'a super::FolderWalk,
    op: AccountOperation,
) -> impl Fn(Error) -> AccountError + Copy + 'a {
    move |error| folder_err(walk, op)(error.for_unsent_operation())
}

#[cfg(test)]
#[path = "error_tests.rs"]
mod tests;

#[cfg(test)]
mod unsupported_constructor_tests {
    use super::*;

    #[test]
    fn unsupported_constructor_stamps_protocol_and_kind() {
        let operation = bifrost_types::AccountOperation::Send;
        let protocol = bifrost_types::Protocol::Imap;
        let error = unsupported(operation);
        assert_eq!(error.protocol(), Some(protocol));
        assert_eq!(error.operation(), Some(operation));
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(operation)
        );
    }
}

#[cfg(test)]
pub(super) mod test_support {
    use super::*;

    pub(in crate::account) fn discovery_transport(op: AccountOperation) -> AccountError {
        bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::Transport(
            bifrost_types::TransportCause::new(bifrost_types::TransportErrorKind::Network, None),
        ))
        .operation(op)
        .try_build()
        .expect("valid account error classification")
    }

    #[cfg(feature = "dav")]
    pub(in crate::account) fn factory_transport() -> AccountError {
        bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::Transport(
            bifrost_types::TransportCause::new(bifrost_types::TransportErrorKind::Network, None),
        ))
        .operation(AccountOperation::Discover)
        .try_build()
        .expect("valid account error classification")
    }

    #[cfg(feature = "dav")]
    pub(in crate::account) fn factory_auth_lost() -> AccountError {
        bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::Auth(
            bifrost_types::AuthCause::reauthorization_required(),
        ))
        .operation(AccountOperation::Discover)
        .try_build()
        .expect("valid account error classification")
    }

    pub(in crate::account) fn smtp_unsupported() -> AccountError {
        bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::Request(
            bifrost_types::RequestCause::Unsupported {
                operation: AccountOperation::Send,
            },
        ))
        .protocol(Protocol::Smtp)
        .operation(AccountOperation::Send)
        .try_build()
        .expect("valid account error classification")
    }

    pub(in crate::account) fn expired_auth() -> AccountError {
        AccountErrorBuilder::new(PrimaryCause::Auth(AuthCause::Expired))
            .context(ERROR_CONTEXT)
            .operation(AccountOperation::UpdateFlags)
            .try_build()
            .expect("auth error")
    }

    pub(in crate::account) fn incompatible_schema() -> AccountError {
        AccountErrorBuilder::new(PrimaryCause::State(StateCause::SchemaIncompatible))
            .context(ERROR_CONTEXT)
            .operation(AccountOperation::UpdateFlags)
            .try_build()
            .expect("schema error")
    }

    pub(in crate::account) fn personal_permission_denied() -> AccountError {
        AccountErrorBuilder::new(PrimaryCause::Access(AccessCause::PermissionDenied {
            resource: None,
        }))
        .context(ERROR_CONTEXT)
        .operation(AccountOperation::UpdateFlags)
        .try_build()
        .expect("personal-folder permission error")
    }

    pub(in crate::account) fn unavailable_update() -> AccountError {
        AccountErrorBuilder::new(PrimaryCause::Server(
            bifrost_types::ServerCause::Unavailable { retry_hint: None },
        ))
        .context(ERROR_CONTEXT)
        .operation(AccountOperation::UpdateFlags)
        .try_build()
        .expect("server error")
    }

    pub(in crate::account) fn unavailable_update_at(state: TransmissionState) -> AccountError {
        AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::Unavailable {
            retry_hint: None,
        }))
        .context(ERROR_CONTEXT)
        .operation(AccountOperation::UpdateFlags)
        .push_cause(Cause::Attempt(AttemptCause::new(state)))
        .try_build()
        .expect("valid mutation error")
    }

    pub(in crate::account) fn retryable_move() -> AccountError {
        AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::Unavailable {
            retry_hint: None,
        }))
        .operation(AccountOperation::BulkMove)
        .try_build()
        .unwrap()
    }
}

#[cfg(test)]
mod fetched_message_tests {
    use super::*;

    #[test]
    fn completed_fetch_misses_share_acknowledged_evidence() {
        let id = bifrost_types::ObjectId("imap1:5:INBOX:7:9".into());
        let decoded = super::super::decode_object_id(&id, AccountOperation::Hydrate).unwrap();
        for (error, operation) in [
            (message_not_found_error(&decoded), AccountOperation::Hydrate),
            (
                expunged_message(id.clone()),
                AccountOperation::HydrateMessage,
            ),
            (raw_message_not_found(&id), AccountOperation::OpenRawRfc822),
        ] {
            assert_eq!(
                error.kind(),
                &AccountErrorKind::NotFound(ResourceKind::Message)
            );
            assert_eq!(error.operation(), Some(operation));
            assert_eq!(error.scope(), Some(&ErrorScope::Message { id: id.clone() }));
            assert!(error.chain().iter().any(|cause| matches!(
                cause,
                Cause::Attempt(attempt) if attempt.transmission_state == TransmissionState::Acknowledged
            )));
        }
    }
}

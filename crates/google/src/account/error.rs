//! Gmail-side translation boundary from `crate::Error` to the public
//! `AccountError`.
//!
//! The new error model has exactly one public path to `AccountError`:
//! `bifrost_types::AccountErrorBuilder`. This module funnels every
//! Gmail-internal failure through that builder, deriving recovery
//! centrally rather than emitting `RecoveryClass` values directly.
//!
//! Transport-only signals use
//! `bifrost_net::into_account_error_with_throttle_scope` with Gmail's
//! explicit throttle policy, reusing the net layer's transmission-state
//! evidence and parsed `RetryHint`. Where Gmail has a more precise
//! interpretation (Gmail JSON error reason, history-id staleness,
//! cursor envelope failure), this module builds directly with
//! `AccountErrorBuilder` and attaches the surface's wire cause
//! (`WireCause::Gmail`, `GoogleCalendar`, `GooglePeople` or `GoogleDrive`).
//!
//! Audit boundary: the 2026-07 google bug sweep did NOT line-audit this
//! module; it was skipped as already test-dense. A later auditor should read
//! it fresh rather than assuming that sweep covered it.

use bifrost_types::{
    AccessCause, AccountError, AccountErrorBuilder, AccountOperation, AttemptCause, AuthCause,
    Cause, CursorScope, DiagnosticText, ErrorScope, GmailSignal, InternalCause, InternalErrorKind,
    ItemOutcome, MutationSuccess, ObjectId, PrimaryCause, Protocol, ProtocolErrorKind, Provider,
    RequestCause, ResourceKind, RetryHint, ServerCause, StateCause, ThrottleScope,
    TransmissionState, WireCause,
};
#[cfg(test)]
use bifrost_types::{
    AccessErrorKind, AccountErrorKind, AuthErrorKind, RequestErrorKind, ServerErrorKind,
    SyncStateErrorKind,
};
use bifrost_types::{BatchFailure, BatchSuccess};

use crate::error::{Error, GmailErrorEnvelope, GmailLocalError, GmailResponseError, ProviderFault};

/// Resource hint that drives `NotFound` and `PermissionDenied` payloads.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum GmailResource {
    Account,
    Message,
    Thread,
    Label,
    Draft,
    Identity,
    Vacation,
    Blob,
    PubSubWatch,
    Calendar,
    Contact,
}

impl GmailResource {
    fn to_resource_kind(self) -> Option<ResourceKind> {
        match self {
            Self::Message => Some(ResourceKind::Message),
            Self::Thread => Some(ResourceKind::Thread),
            Self::Label => Some(ResourceKind::Mailbox),
            Self::Draft => Some(ResourceKind::Draft),
            Self::Identity => Some(ResourceKind::Identity),
            Self::Vacation => Some(ResourceKind::Vacation),
            Self::PubSubWatch => Some(ResourceKind::PushSubscription),
            Self::Calendar => Some(ResourceKind::Calendar),
            Self::Contact => Some(ResourceKind::Contact),
            // `Blob` NotFound semantically means the parent message
            // cannot be opened; classify as the parent's message kind so
            // consumer routing surfaces the message-not-found UX.
            Self::Blob => Some(ResourceKind::Message),
            Self::Account => Some(ResourceKind::Account),
        }
    }
}

/// Per-call context for translating a Gmail error.
///
/// Constructors below should be preferred over building this by hand;
/// they encode the operation/scope/resource defaults for each Gmail
/// entry point.
#[derive(Clone, Debug)]
pub(crate) struct GmailErrorContext {
    pub(crate) surface: crate::quota::ApiSurface,
    observed_headers: Option<crate::error::GmailResponseHeaders>,
    pub(crate) operation: AccountOperation,
    pub(crate) scope: Option<ErrorScope>,
    pub(crate) resource: Option<GmailResource>,
    pub(crate) throttle_scope: Option<ThrottleScope>,
    pub(crate) idempotency_override: Option<bool>,
    /// Endpoint identity when the failing request targets `users.history.list`. The
    /// 404/410/`historyNotFound`/`failedPrecondition` mappings need
    /// this signal to route to `SyncState(CursorInvalid)` rather than
    /// `NotFound` or a generic provider refusal.
    pub(crate) endpoint: Option<crate::client::GmailEndpoint>,
    /// Optional secondary diagnostic identifier (currently
    /// the Gmail attachment / blob id) that the central error model
    /// does not represent as an `ErrorScope`. Surfaced as
    /// `DiagnosticText::support_only` so support exports retain it.
    pub(crate) diagnostic_id: Option<String>,
}

impl GmailErrorContext {
    pub(crate) fn identity(&self) -> bifrost_types::AccountErrorContext {
        bifrost_types::AccountErrorContext::new(provider_for(self), protocol_for(self))
    }

    pub(crate) fn base(operation: AccountOperation) -> Self {
        Self {
            surface: crate::quota::ApiSurface::Gmail,
            observed_headers: None,
            operation,
            scope: None,
            resource: None,
            throttle_scope: Some(ThrottleScope::Account),
            idempotency_override: None,
            endpoint: None,
            diagnostic_id: None,
        }
    }

    pub(crate) fn open() -> Self {
        let mut ctx = Self::base(AccountOperation::Discover);
        ctx.resource = Some(GmailResource::Account);
        ctx
    }

    pub(crate) fn inventory() -> Self {
        let mut ctx = Self::base(AccountOperation::SyncInventory);
        ctx.scope = Some(ErrorScope::Cursor(CursorScope::Account));
        ctx.resource = Some(GmailResource::Message);
        ctx
    }

    /// The label-vocabulary refresh `repair_inventory` needs before it can
    /// answer any repair request. Sibling of `hydrate_labels`: the failing
    /// call is `labels.list`, so the resource is `Label` (not `Message`,
    /// which would classify a 404/403 as a missing or forbidden MESSAGE),
    /// and the scope is the account rather than
    /// `Cursor(CursorScope::Account)` - a transient `labels.list` fault must
    /// not hand bifrost-sync the scope coordinate its cursor directives are
    /// routed by. The operation stays the repair lane's own
    /// `SyncInventory`.
    pub(crate) fn repair_labels() -> Self {
        let mut ctx = Self::base(AccountOperation::SyncInventory);
        ctx.scope = Some(ErrorScope::Account);
        ctx.resource = Some(GmailResource::Label);
        ctx
    }

    /// The `users.history.list` request of a changes walk: the one request
    /// that presents the history cursor, so the only one whose refusal
    /// proves history loss.
    pub(crate) fn changes() -> Self {
        let mut ctx = Self::changes_prelude();
        ctx.endpoint = Some(crate::client::GmailEndpoint::History);
        ctx
    }

    /// A changes-walk failure before `users.history.list` is sent: the
    /// `users.getProfile` identity probe, or a persisted cursor that does
    /// not decode. The cursor scope is diagnostic only. The probe presents
    /// no history id, so its 404 or 410 says nothing about history, and an
    /// enterprise user expects a profile hiccup to retry rather than resync
    /// the whole mailbox.
    pub(crate) fn changes_prelude() -> Self {
        let mut ctx = Self::base(AccountOperation::SyncChanges);
        ctx.scope = Some(ErrorScope::Cursor(CursorScope::Account));
        ctx
    }

    pub(crate) fn establish_cursor() -> Self {
        let mut ctx = Self::base(AccountOperation::EstablishCursor);
        ctx.scope = Some(ErrorScope::Cursor(CursorScope::Account));
        ctx
    }

    pub(crate) fn hydrate_message(id: impl Into<String>) -> Self {
        let mut ctx = Self::base(AccountOperation::HydrateMessage);
        ctx.scope = Some(ErrorScope::Message {
            id: (id.into()).into(),
        });
        ctx.resource = Some(GmailResource::Message);
        ctx
    }

    /// The label-vocabulary refresh a hydration batch needs before it can
    /// canonicalize flags. The failure belongs to the account-wide
    /// `labels.list` resource, not to any one message of the batch that
    /// happened to be waiting on it: scoping it to an arbitrary id would
    /// name a message the request never touched, and there is no
    /// message-collection `ErrorScope` to name the batch as a whole.
    pub(crate) fn hydrate_labels() -> Self {
        let mut ctx = Self::base(AccountOperation::HydrateMessage);
        ctx.scope = Some(ErrorScope::Account);
        ctx.resource = Some(GmailResource::Label);
        ctx
    }

    pub(crate) fn hydrate_thread(id: impl Into<String>) -> Self {
        let mut ctx = Self::base(AccountOperation::HydrateThread);
        ctx.scope = Some(ErrorScope::Thread {
            id: (id.into()).into(),
        });
        ctx.resource = Some(GmailResource::Thread);
        ctx
    }

    pub(crate) fn mutation(operation: AccountOperation) -> Self {
        let mut ctx = Self::base(operation);
        ctx.resource = Some(GmailResource::Message);
        ctx
    }

    pub(crate) fn push_subscribe() -> Self {
        let mut ctx = Self::base(AccountOperation::PushSubscribe);
        // The watch covers account changes, but losing it does not invalidate
        // the history cursor. Keep this scope for diagnostics only.
        ctx.scope = Some(ErrorScope::Cursor(CursorScope::Account));
        ctx.resource = Some(GmailResource::PubSubWatch);
        ctx
    }

    pub(crate) fn push_unsubscribe() -> Self {
        let mut ctx = Self::base(AccountOperation::PushUnsubscribe);
        ctx.resource = Some(GmailResource::PubSubWatch);
        ctx
    }

    pub(crate) fn open_blob(id: impl Into<String>) -> Self {
        let id = id.into();
        let mut ctx = Self::base(AccountOperation::OpenBlob);
        ctx.resource = Some(GmailResource::Blob);
        // Blob lives below a message in Gmail. Anchor diagnostics on
        // the parent message scope so consumer routing can find the
        // owning message.
        ctx.scope = Some(ErrorScope::Message { id: id.into() });
        ctx
    }

    pub(crate) fn open_blob_range() -> Self {
        let mut ctx = Self::base(AccountOperation::OpenBlobRange);
        ctx.resource = Some(GmailResource::Blob);
        ctx
    }

    pub(crate) fn open_raw_rfc822(id: impl Into<String>) -> Self {
        let id = id.into();
        let mut ctx = Self::base(AccountOperation::OpenRawRfc822);
        ctx.resource = Some(GmailResource::Message);
        ctx.scope = Some(ErrorScope::Message {
            id: (id.clone()).into(),
        });
        ctx.diagnostic_id = Some(id);
        ctx
    }

    pub(crate) fn send() -> Self {
        Self::base(AccountOperation::Send)
    }

    pub(crate) fn draft(operation: AccountOperation) -> Self {
        let mut ctx = Self::base(operation);
        ctx.resource = Some(GmailResource::Draft);
        ctx
    }

    pub(crate) fn search() -> Self {
        Self::base(AccountOperation::Search)
    }

    pub(crate) fn search_messages() -> Self {
        Self::base(AccountOperation::SearchMessages)
    }

    pub(crate) fn containers_list() -> Self {
        let mut ctx = Self::base(AccountOperation::ContainersList);
        ctx.resource = Some(GmailResource::Label);
        ctx
    }

    pub(crate) fn container(op: AccountOperation) -> Self {
        let mut ctx = Self::base(op);
        ctx.resource = Some(GmailResource::Label);
        ctx
    }

    pub(crate) fn identities_list() -> Self {
        let mut ctx = Self::base(AccountOperation::IdentitiesList);
        ctx.resource = Some(GmailResource::Identity);
        ctx
    }

    pub(crate) fn identity_update() -> Self {
        let mut ctx = Self::base(AccountOperation::IdentityUpdate);
        ctx.resource = Some(GmailResource::Identity);
        ctx
    }

    pub(crate) fn vacation_get() -> Self {
        let mut ctx = Self::base(AccountOperation::VacationGet);
        ctx.resource = Some(GmailResource::Vacation);
        ctx
    }

    pub(crate) fn vacation_set() -> Self {
        let mut ctx = Self::base(AccountOperation::VacationSet);
        ctx.resource = Some(GmailResource::Vacation);
        ctx
    }

    pub(crate) fn calendar_collection(operation: AccountOperation) -> Self {
        let mut ctx = Self::base(operation);
        ctx.surface = crate::quota::ApiSurface::Calendar;
        ctx.scope = Some(ErrorScope::CalendarCollection);
        ctx.resource = Some(GmailResource::Calendar);
        ctx
    }

    pub(crate) fn calendar_event(operation: AccountOperation, id: impl Into<String>) -> Self {
        let mut ctx = Self::base(operation);
        ctx.surface = crate::quota::ApiSurface::Calendar;
        ctx.scope = Some(ErrorScope::Calendar {
            id: (id.into()).into(),
        });
        ctx.resource = Some(GmailResource::Calendar);
        ctx
    }

    pub(crate) fn contact_collection(operation: AccountOperation) -> Self {
        let mut ctx = Self::base(operation);
        ctx.surface = crate::quota::ApiSurface::People;
        ctx.scope = Some(ErrorScope::ContactCollection);
        ctx.resource = Some(GmailResource::Contact);
        ctx
    }

    pub(crate) fn contact(operation: AccountOperation, id: impl Into<String>) -> Self {
        let mut ctx = Self::base(operation);
        ctx.surface = crate::quota::ApiSurface::People;
        ctx.scope = Some(ErrorScope::Contact {
            id: (id.into()).into(),
        });
        ctx.resource = Some(GmailResource::Contact);
        ctx
    }
}

/// Translate a `crate::Error` into the public `AccountError`. This is
/// the sole boundary; no other public path produces an `AccountError`
/// in this crate.
#[must_use]
pub(crate) fn into_account_error(error: Error, mut ctx: GmailErrorContext) -> AccountError {
    match error {
        Error::Net(net_error) => translate_net_error(net_error, &ctx),
        Error::ObservedNet(observed) => {
            ctx.surface = observed.surface;
            ctx.observed_headers = Some(observed.headers);
            translate_net_error(observed.error, &ctx)
        }
        // `Error::Response` is a terminal HTTP response; the request was
        // acknowledged. `Error::JsonDecode` / `Error::Base64` happen
        // post-200 (decoding a successful response body), so they carry
        // unreadable-success evidence: acknowledged, and the write the body
        // reports on may have landed.
        Error::Response(resp) => {
            ctx.surface = resp.service;
            translate_response(*resp, &ctx)
        }
        Error::JsonDecode { service, source } => {
            ctx.surface = service;
            parse_failed(&ctx, format!("{service} JSON decode: {source}"))
        }
        Error::Base64 { encoding, source } => {
            parse_failed(&ctx, format!("Gmail {encoding} decode failed: {source}"))
        }
        Error::Local(local) => translate_local(local, &ctx),
    }
}

/// Translate a per-batch mutation error into `ItemOutcome` lanes.
///
/// Returns `Err(AccountError)` when the failure terminates the stream
/// (retryable transport / auth / server-rate / quota / unknown-pre-
/// commit). Returns `Ok(Vec<ItemOutcome<MutationSuccess>>)` when the
/// failure is per-item (permanent provider refusal of a transmitted
/// batch, 404 for every id, etc.). `AccountError` is cloneable, so the
/// per-id outcomes carry direct clones - no template helper is needed.
pub(crate) fn mutation_error(
    ids: &[ObjectId],
    error: Error,
    ctx: GmailErrorContext,
) -> Result<Vec<ItemOutcome<MutationSuccess>>, AccountError> {
    let account_error = into_account_error(error, ctx);
    if !account_error.recovery().is_item_local() {
        return Err(account_error);
    }

    // Build per-id outcomes. 404 for a transmitted batch is a
    // `NotFound(Message)` per id; any other permanent provider error
    // also lands as `Failed` per id with the cloned error.
    let outcomes = ids
        .iter()
        .map(|id| ItemOutcome::Failed(BatchFailure::new(id.clone(), account_error.clone())))
        .collect();
    Ok(outcomes)
}

/// The terminal error for a mutation batch whose request had already
/// been dispatched when the account shut down.
///
/// The lane follows the EVIDENCE, not the loop that caught the error:
/// the bytes left this process and the answer was never read, which is
/// `TransmissionState::InFlight`, so the central mapping routes a
/// non-idempotent mutation to reconciliation rather than to a blind
/// retry. Reporting these ids `Failed` would assert the write did not
/// land, which we cannot know, and dropping them would lose the write
/// silently.
pub(crate) fn shutdown_inflight_error(operation: AccountOperation) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Transport(bifrost_types::TransportCause::new(
        bifrost_types::TransportErrorKind::Network,
        Some(DiagnosticText::support_only(
            "google account closed while a mutation request was in flight",
        )),
    )))
    .context(GmailErrorContext::base(operation).identity())
    .operation(operation)
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::InFlight,
    )))
    .native_code("account_closed_in_flight")
    .try_build()
    .expect("valid account error classification")
}

/// Build per-id `MutationSuccess::Skipped` outcomes for a legitimate
/// empty patch.
pub(crate) fn skipped_outcomes(ids: &[ObjectId]) -> Vec<ItemOutcome<MutationSuccess>> {
    ids.iter()
        .map(|id| ItemOutcome::Succeeded(BatchSuccess::new(id.clone(), MutationSuccess::Skipped)))
        .collect()
}

/// Detection helper for the TRASH-fallback path. Returns true only when
/// Gmail's structured reason is `insufficientPermissions` or
/// `forbidden` - i.e. the token cannot permanently delete and the driver
/// should retry the batch as a TRASH label patch.
///
/// A 403 that carries no parseable Gmail envelope, or one whose envelope
/// names no reason we recognize, is NOT a fallback trigger. A proxy or
/// policy layer answering 403 says nothing about delete scope, and
/// treating it as one silently downgrades a permanent delete into a move
/// to Trash that is then reported as applied.
///
/// The 403 can reach us in several shapes. `post_no_content` converts a
/// terminal HTTP error into `Error::Response` itself, but a 403 that
/// surfaces from bifrost-net's retry loop retains its net error (with or
/// without observation metadata): a plain
/// `Status { code: 403, .. }`, or - when the final attempt was a
/// rate-limit / budget-exhaustion - wrapped in `RateLimited` /
/// `RetryBudgetExhausted` with the 403 preserved as `final_response`.
/// The detector reads these response shapes when the attempt ledger
/// permits another write.
pub(crate) fn is_batch_delete_scope_failure(error: &Error) -> bool {
    let reason = match error {
        // `Error::Response` carries a pre-parsed envelope; use it directly.
        Error::Response(resp) => {
            if resp.status != 403 {
                return false;
            }
            match resp.envelope.as_ref() {
                None => return false,
                Some(env) => env.primary_reason(),
            }
        }
        // The bifrost-net shapes preserve only the raw body bytes; parse
        // the Gmail envelope out of them.
        _ => {
            let Some((status, body)) = response_parts_for_write(error) else {
                return false;
            };
            if status != 403 {
                return false;
            }
            match parse_envelope(body) {
                None => return false,
                Some(env) => {
                    return matches!(
                        env.primary_reason(),
                        Some("forbidden") | Some("insufficientPermissions")
                    );
                }
            }
        }
    };
    matches!(reason, Some("forbidden") | Some("insufficientPermissions"))
}

/// Terminal response evidence for decisions that can start another write or
/// absorb a failure. Users need reconciliation when an earlier write may
/// have landed, even if the final response would otherwise allow a fallback.
pub(crate) fn response_parts_for_write(error: &Error) -> Option<(u16, &[u8])> {
    let net = match error {
        Error::Response(response) => return Some((response.status, &response.body)),
        Error::Net(net) => net,
        Error::ObservedNet(observed) => &observed.error,
        _ => return None,
    };
    let mut terminal = net;
    while let bifrost_net::Error::AttemptHistory { source, evidence } = terminal {
        if evidence.verdict() == bifrost_net::CommitEvidence::MayHaveCommitted {
            return None;
        }
        terminal = source;
    }
    net_response_parts(terminal).map(|(status, _, body, _)| (status, body.as_ref()))
}

fn net_response_parts(
    terminal: &bifrost_net::Error,
) -> Option<(
    u16,
    &reqwest::header::HeaderMap,
    &bytes::Bytes,
    Option<RetryHint>,
)> {
    match terminal {
        bifrost_net::Error::Status {
            code,
            headers,
            body,
            retry_after,
        } => Some((code.as_u16(), headers, body, *retry_after)),
        bifrost_net::Error::RateLimited { final_response }
        | bifrost_net::Error::RetryBudgetExhausted {
            final_response: Some(final_response),
            ..
        } => Some((
            final_response.status.as_u16(),
            &final_response.headers,
            &final_response.body,
            final_response.retry_after,
        )),
        _ => None,
    }
}

/// Build a Gmail-specific `AccountError` for the TRASH fallback path
/// when both primary delete and fallback fail. The fallback error is
/// the outermost interpretation; the primary delete's outermost cause
/// is attached as a secondary cause so the support export carries
/// both signals.
///
/// Uses `AccountError::into_builder()` to preserve all fallback fields
/// and derived values, then pushes the primary's outermost cause as
/// secondary evidence and adds a diagnostic note.
pub(crate) fn merge_delete_fallback_error(
    fallback: AccountError,
    primary: &AccountError,
) -> AccountError {
    let primary_outermost = primary.chain().outermost().clone();
    let primary_kind = primary
        .telemetry_fields()
        .native_code
        .map(str::to_owned)
        .unwrap_or_else(|| format!("{:?}", primary.kind()));
    fallback
        .into_builder()
        .push_cause(primary_outermost)
        .text(DiagnosticText::support_only(format!(
            "primary batchDelete failed before TRASH fallback: {primary_kind}"
        )))
        .try_build()
        .expect("valid account error classification")
}

// ---------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------

// The provider identifies the account vendor; the protocol identifies the API.
fn provider_for(ctx: &GmailErrorContext) -> Option<Provider> {
    Some(if ctx.surface == crate::quota::ApiSurface::Gmail {
        Provider::Gmail
    } else {
        Provider::Google
    })
}

fn protocol_for(ctx: &GmailErrorContext) -> Protocol {
    match ctx.surface {
        crate::quota::ApiSurface::Gmail => Protocol::Gmail,
        crate::quota::ApiSurface::Calendar => Protocol::GoogleCalendar,
        crate::quota::ApiSurface::People => Protocol::GooglePeople,
        crate::quota::ApiSurface::Drive => Protocol::GoogleDrive,
    }
}

fn scope_for(ctx: &GmailErrorContext) -> &'static str {
    use crate::quota::ApiSurface;
    use AccountOperation::*;
    match ctx.surface {
        ApiSurface::Gmail => gmail_scope_for(ctx.operation),
        ApiSurface::Drive => "drive.file",
        ApiSurface::Calendar => match ctx.operation {
            CalendarsList => "calendar.calendarlist.readonly",
            EventsInRange | EventGet | EventSearch | EventAutocomplete => {
                "calendar.events.readonly"
            }
            _ => "calendar.events",
        },
        ApiSurface::People => match ctx.operation {
            DirectorySearch => "directory.readonly",
            ContactCreate | ContactUpdate | ContactDelete => "contacts",
            _ => "contacts.readonly",
        },
    }
}

fn translate_net_error(net_error: bifrost_net::Error, ctx: &GmailErrorContext) -> AccountError {
    if let bifrost_net::Error::LocalHold { ref key, .. } = net_error {
        let budget = (ctx.surface == crate::quota::ApiSurface::Gmail)
            .then(|| crate::quota::project_budget_from_hold(key))
            .flatten();
        let mut policy = http_error_policy(ctx);
        policy.throttle_budget = budget;
        let error = bifrost_net::into_account_error_with_throttle_scope(
            net_error,
            bifrost_net::NetErrorContext {
                provider: provider_for(ctx),
                protocol: protocol_for(ctx),
                operation: ctx.operation,
                scope: ctx.scope.clone(),
            },
            policy,
        );
        let mut builder = error.into_builder();
        if let Some(idempotent) = ctx.idempotency_override {
            builder = builder.idempotency_override(idempotent);
        }
        return builder
            .try_build()
            .expect("valid local hold classification");
    }
    let net_ctx = bifrost_net::NetErrorContext {
        provider: provider_for(ctx),
        protocol: protocol_for(ctx),
        operation: ctx.operation,
        scope: ctx.scope.clone(),
    };
    // Users need the provider's recovery signal after a retry. Net owns
    // the attempt ledger and keeps uncertain writes in reconciliation.
    bifrost_net::account_error::into_account_error_with_terminal(
        net_error,
        net_ctx,
        http_error_policy(ctx),
        |terminal| {
            let (status, headers, body, retry_after) = net_response_parts(terminal)?;
            let envelope = parse_envelope(body)?;
            let headers = ctx.observed_headers.clone().unwrap_or_else(|| {
                crate::error::GmailResponseHeaders::from_headers(headers, retry_after)
            });
            Some(translate_response(
                GmailResponseError {
                    service: ctx.surface,
                    status,
                    headers,
                    body: body.clone(),
                    envelope: Some(envelope),
                },
                ctx,
            ))
        },
    )
}

fn parse_envelope(body: &[u8]) -> Option<GmailErrorEnvelope> {
    #[derive(serde::Deserialize)]
    struct Wrapper {
        error: GmailErrorEnvelope,
    }
    serde_json::from_slice::<Wrapper>(body)
        .ok()
        .map(|w| w.error)
}

fn translate_response(resp: GmailResponseError, ctx: &GmailErrorContext) -> AccountError {
    let status = resp.status;
    let env = resp.envelope.as_ref();
    let reason = env
        .and_then(GmailErrorEnvelope::primary_reason)
        .map(str::to_owned);
    let signal = reason
        .as_deref()
        .map(map_reason_to_signal)
        .unwrap_or_else(|| GmailSignal::Unknown {
            code: status.to_string(),
        });

    let project = resp.headers.project.as_ref().filter(|_| {
        ctx.surface == crate::quota::ApiSurface::Gmail
            && crate::quota::project_kind(status, &resp.body).is_some()
    });
    let retry_hint = project
        // The monotonic deadline net enforces for the project hold, so the
        // engine's pacing and the transport's refusal end together whatever
        // the wall clock does; `deadline.at` is only its report.
        .map(|observation| RetryHint::Until(observation.deadline.instant))
        // Otherwise the hint bifrost-net anchored at receipt paces as it is.
        .or(resp.headers.retry_after);

    let cause = classify_response(status, &signal, ctx, retry_hint);
    let mut policy = http_error_policy(ctx);
    policy.throttle_budget = project.map(|project| project.budget.clone());

    let mut builder = AccountErrorBuilder::new(policy.apply_throttle(cause))
        .context(ctx.identity())
        .operation(ctx.operation)
        .status(Some(status));

    if let Some(scope) = ctx.scope.clone() {
        builder = builder.scope(scope);
    }

    // Native code: prefer Gmail reason, then top-level status, then HTTP status.
    let native = reason
        .clone()
        .or_else(|| env.and_then(|e| e.status.clone()))
        .unwrap_or_else(|| status.to_string());
    builder = builder.native_code(native);

    let wire = match ctx.surface {
        crate::quota::ApiSurface::Gmail => WireCause::Gmail(signal.clone()),
        crate::quota::ApiSurface::Calendar => WireCause::GoogleCalendar(signal.clone()),
        crate::quota::ApiSurface::People => WireCause::GooglePeople(signal.clone()),
        crate::quota::ApiSurface::Drive => WireCause::GoogleDrive(signal.clone()),
    };
    builder = builder.push_cause(Cause::Wire(wire));
    builder = builder.text(DiagnosticText::support_only(format!(
        "{} response",
        resp.service
    )));

    // the response was acknowledged. Push the attempt
    // evidence so non-idempotent ops with a `Server(Error)` cause
    // route to `Retry::SameRequest` (commit-rejection) rather than
    // `Reconcile(TransportDropAfterSend)`.
    builder = builder.push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::Acknowledged,
    )));

    if let Some(id) = resp.headers.request_id.as_deref() {
        builder = builder.request_id(id.to_owned());
    }
    if let Some(id) = resp.headers.trace_id.as_deref() {
        builder = builder.trace_id(id.to_owned());
    }

    // Support consent never authorizes exporting echoed credentials.
    builder = builder.text(bifrost_net::account_error::body_size_text(resp.body.len()));

    if let Some(extra) = ctx.diagnostic_id.as_deref() {
        builder = builder.text(DiagnosticText::support_only(format!(
            "gmail diagnostic id: {extra}"
        )));
    }

    if let Some(idem) = ctx.idempotency_override {
        builder = builder.idempotency_override(idem);
    }

    builder
        .try_build()
        .expect("valid account error classification")
}

fn classify_response(
    status: u16,
    signal: &GmailSignal,
    ctx: &GmailErrorContext,
    retry_hint: Option<RetryHint>,
) -> PrimaryCause {
    // First, dispatch on Gmail reason (most precise).
    match signal {
        GmailSignal::InvalidQuery => {
            return malformed_cause(format!("HTTP {status} invalidQuery"));
        }
        GmailSignal::InvalidCredentials | GmailSignal::AuthError => {
            return PrimaryCause::Auth(AuthCause::reauthorization_required());
        }
        GmailSignal::Forbidden => {
            return PrimaryCause::Access(AccessCause::PermissionDenied {
                resource: ctx.resource.and_then(GmailResource::to_resource_kind),
            });
        }
        GmailSignal::QuotaExceeded | GmailSignal::DailyLimitExceeded => {
            return PrimaryCause::Server(ServerCause::QuotaExhausted {
                throttle: Default::default(),
                retry_hint,
            });
        }
        GmailSignal::RateLimitExceeded | GmailSignal::UserRateLimitExceeded => {
            return PrimaryCause::Server(ServerCause::RateLimited {
                throttle: Default::default(),
                retry_hint,
            });
        }
        GmailSignal::BackendError => {
            return PrimaryCause::Server(ServerCause::Unavailable { retry_hint });
        }
        // The history arms below name `CursorScope::Account` directly. That
        // is the real target, not a placeholder awaiting a builder rebind:
        // Gmail keeps one account-wide historyId, and the only context that
        // sets the history endpoint (`GmailErrorContext::changes`) also sets
        // `Cursor(Account)`, so the later `.scope(..)` writes the same value.
        // Reading `ctx.scope` instead would let optional diagnostic metadata
        // override a target the endpoint already fixes.
        GmailSignal::FailedPrecondition
            if ctx
                .endpoint
                .is_some_and(crate::client::GmailEndpoint::is_history) =>
        {
            return PrimaryCause::State(StateCause::CursorInvalid {
                scope: CursorScope::Account,
            });
        }
        // outside the history endpoint a `failedPrecondition`
        // signals an etag/version mismatch on the targeted resource,
        // not a malformed client request.
        GmailSignal::FailedPrecondition if ctx.surface != crate::quota::ApiSurface::Drive => {
            return PrimaryCause::State(StateCause::ConcurrencyConflict);
        }
        GmailSignal::HistoryNotFound
            if ctx
                .endpoint
                .is_some_and(crate::client::GmailEndpoint::is_history) =>
        {
            return PrimaryCause::State(StateCause::CursorInvalid {
                scope: CursorScope::Account,
            });
        }
        // Only a history response proves cursor loss. Elsewhere preserve the
        // HTTP classification: users must not lose sync progress because an
        // unrelated endpoint returned a misplaced history reason.
        GmailSignal::HistoryNotFound => {}
        GmailSignal::NotFound
            if ctx
                .endpoint
                .is_some_and(crate::client::GmailEndpoint::is_history) =>
        {
            return PrimaryCause::State(StateCause::CursorInvalid {
                scope: CursorScope::Account,
            });
        }
        GmailSignal::NotFound => return not_found_cause(ctx),
        GmailSignal::PreconditionFailed => {
            return PrimaryCause::State(StateCause::ConcurrencyConflict);
        }
        // A missing registration is retryable watch unavailability. Outlook
        // users expect polling to retain mail progress while push recovers;
        // a registration gap is not evidence that history has expired.
        GmailSignal::PubSubSubscriptionDeleted | GmailSignal::PubSubSubscriptionExpired
            if ctx.surface == crate::quota::ApiSurface::Gmail =>
        {
            return PrimaryCause::Server(ServerCause::Unavailable { retry_hint });
        }
        GmailSignal::InvalidArgument => {
            return malformed_cause(format!("HTTP {status} invalidArgument"));
        }
        GmailSignal::InsufficientPermissions => {
            return PrimaryCause::Access(AccessCause::InsufficientScope {
                needed: scope_for(ctx),
            });
        }
        GmailSignal::DomainPolicy => {
            return PrimaryCause::Access(AccessCause::PolicyBlocked);
        }
        GmailSignal::ConditionNotMet => {
            return PrimaryCause::State(StateCause::ConcurrencyConflict);
        }
        GmailSignal::NotAuthorizedToAccessThisResource => {
            return PrimaryCause::Access(AccessCause::PermissionDenied {
                resource: ctx.resource.and_then(GmailResource::to_resource_kind),
            });
        }
        // An unrecognized reason classifies on the HTTP status; unknown
        // vocabulary is never string-matched.
        GmailSignal::Unknown { .. } => {}
        // GmailSignal is non-exhaustive in another crate, so a variant added
        // there compiles here and takes the status fallback until dispatched.
        _ => {}
    }

    // HTTP status fallback (used when no recognized Gmail reason
    // matched, e.g. an unknown reason with a stable status code).
    classify_by_status(status, ctx, retry_hint)
}

fn classify_by_status(
    status: u16,
    ctx: &GmailErrorContext,
    retry_hint: Option<RetryHint>,
) -> PrimaryCause {
    bifrost_net::classify_status(
        status,
        ctx.scope.as_ref(),
        retry_hint,
        &http_error_policy(ctx).status,
    )
}

/// pick the OAuth scope `needed` for an `InsufficientScope`
/// `AccessCause` based on which operation tripped it. Returns the
/// shortest scope that grants the operation according to Google's
/// documented scope matrix.
fn gmail_scope_for(op: AccountOperation) -> &'static str {
    match op {
        // Composition / send flows.
        AccountOperation::Send => "gmail.send",
        AccountOperation::DraftCreate
        | AccountOperation::DraftUpdate
        | AccountOperation::DraftDiscard
        | AccountOperation::DraftSend => "gmail.compose",
        // Label CRUD lives under the labels scope.
        AccountOperation::ContainerCreate
        | AccountOperation::ContainerRename
        | AccountOperation::ContainerMove
        | AccountOperation::ContainerDelete
        | AccountOperation::ContainersList => "gmail.labels",
        // Settings (sendAs / vacation).
        AccountOperation::IdentitiesList | AccountOperation::IdentityUpdate => {
            "gmail.settings.basic"
        }
        AccountOperation::VacationGet
        | AccountOperation::VacationSet
        | AccountOperation::FiltersList
        | AccountOperation::FilterCreate
        | AccountOperation::FilterUpdate
        | AccountOperation::FilterDelete
        | AccountOperation::FilterValidate => "gmail.settings.basic",
        // Read-only hydration / inventory paths.
        AccountOperation::SyncInventory
        | AccountOperation::SyncChanges
        | AccountOperation::Hydrate
        | AccountOperation::HydrateThread
        | AccountOperation::HydrateMessage
        | AccountOperation::OpenBlob
        | AccountOperation::OpenBlobRange
        | AccountOperation::OpenRawRfc822
        | AccountOperation::Search
        | AccountOperation::SearchMessages
        | AccountOperation::Discover
        | AccountOperation::EstablishCursor
        | AccountOperation::DiscoverCursorScopes
        | AccountOperation::DiscoverMemberships
        | AccountOperation::ScopeLifecycle
        | AccountOperation::QuotaGet => "gmail.readonly",
        // Organization-directory lookup uses the People directory scope.
        AccountOperation::DirectorySearch => "directory.readonly",
        // `users.watch` reads the mailbox to seed the watch and emits
        // message bodies/labels on the topic, so the metadata scope is
        // insufficient; advertise the broader read scope.
        AccountOperation::PushSubscribe
        | AccountOperation::PushUnsubscribe
        | AccountOperation::PushStream => "gmail.readonly",
        // Drive hosting (`host_attachment`) uploads to and shares from
        // Google Drive, not Gmail; it needs a Drive scope.
        AccountOperation::HostAttachment => "drive.file",
        // Everything else - flag mutation, label membership, move,
        // destroy, etc. - requires gmail.modify.
        AccountOperation::UpdateFlags
        | AccountOperation::BulkMove
        | AccountOperation::BulkDestroy
        | AccountOperation::AddToContainer
        | AccountOperation::RemoveFromContainer
        | AccountOperation::SetKeyword
        | AccountOperation::SetLabelMembership
        | AccountOperation::SetCategory
        | AccountOperation::SetExtendedProperty
        | AccountOperation::SetIsRead
        | AccountOperation::AttachmentUpload
        | AccountOperation::Close
        | AccountOperation::Expunge => "gmail.modify",
        // AccountOperation is #[non_exhaustive] from bifrost-types; new
        // ops default to gmail.modify until explicit mapping is added.
        _ => "gmail.modify",
    }
}

fn malformed_cause(detail: String) -> PrimaryCause {
    PrimaryCause::Request(RequestCause::Malformed {
        detail: DiagnosticText::support_only(detail),
    })
}

fn not_found_cause(ctx: &GmailErrorContext) -> PrimaryCause {
    bifrost_net::classify_status(
        404,
        ctx.scope.as_ref(),
        None,
        &http_error_policy(ctx).status,
    )
}

fn http_error_policy(ctx: &GmailErrorContext) -> bifrost_net::HttpErrorPolicy {
    let history = ctx
        .endpoint
        .is_some_and(crate::client::GmailEndpoint::is_history);
    bifrost_net::HttpErrorPolicy {
        status: bifrost_net::StatusPolicy {
            // Explicit hints preserve operation-specific meanings such as a
            // blob miss naming its parent message. Without a resource or
            // scope, permission and absence errors cannot identify a message:
            // users expect filter and directory refusals to name no false target.
            resource: ctx
                .resource
                .and_then(GmailResource::to_resource_kind)
                .or_else(|| ctx.scope.as_ref().and_then(ErrorScope::resource)),
            // Only the history endpoint proves history loss. Enterprise users
            // expect unrelated resource errors to preserve sync progress.
            overrides: if history {
                &[
                    (400, bifrost_net::StatusOverride::CursorInvalid),
                    (404, bifrost_net::StatusOverride::CursorInvalid),
                    (410, bifrost_net::StatusOverride::CursorInvalid),
                ]
            } else {
                &[]
            },
            // Gmail has one history cursor for the whole account. Inventory
            // and push contexts carry `Cursor(Account)` for diagnostics but
            // present no history id, so they name no recovery target.
            cursor_recovery_target: history.then_some(CursorScope::Account),
            claims_challenge_on_403: false,
        },
        throttle_scope: ctx.throttle_scope.or(Some(ThrottleScope::Account)),
        throttle_budget: None,
    }
}

fn parse_failed(ctx: &GmailErrorContext, detail: String) -> AccountError {
    let mut builder = AccountErrorBuilder::new(PrimaryCause::Protocol {
        kind: ProtocolErrorKind::ParseFailed,
        wire: WireCause::MalformedResponse {
            protocol: protocol_for(ctx),
            detail: Some(DiagnosticText::support_only(detail.clone())),
        },
    })
    .context(ctx.identity())
    .operation(ctx.operation)
    .text(DiagnosticText::support_only(detail))
    // Post-200 decode failures (`JsonDecode`, `Base64`): the response was
    // received with a success status before the decode failed.
    .push_cause(Cause::Attempt(AttemptCause::unreadable_success()));
    if let Some(scope) = ctx.scope.clone() {
        builder = builder.scope(scope);
    }
    builder
        .try_build()
        .expect("valid account error classification")
}

fn malformed_request(ctx: &GmailErrorContext, detail: String) -> AccountError {
    let mut builder = AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
        detail: DiagnosticText::support_only(detail.clone()),
    }))
    .context(ctx.identity())
    .operation(ctx.operation)
    .text(DiagnosticText::support_only(detail));
    if let Some(scope) = ctx.scope.clone() {
        builder = builder.scope(scope);
    }
    builder
        .try_build()
        .expect("valid account error classification")
}

/// A provider response broke its contract: `Protocol(_)` by `fault`, the
/// provider's fault, never the caller's (`Request`) or this crate's
/// (`Internal`). `state` is this exchange's transmission evidence:
/// `Acknowledged` when the offending response answered this exchange,
/// `Unsent` when the offending value came from an earlier one and this
/// exchange was refused before it was sent.
fn provider_fault(
    ctx: &GmailErrorContext,
    fault: ProviderFault,
    detail: String,
    state: TransmissionState,
) -> AccountError {
    let kind = match fault {
        ProviderFault::MissingField => ProtocolErrorKind::MissingField,
        ProviderFault::ParseFailed => ProtocolErrorKind::ParseFailed,
        ProviderFault::ContractViolation => ProtocolErrorKind::ContractViolation,
    };
    let detail = DiagnosticText::support_only(detail);
    let mut builder = AccountErrorBuilder::new(PrimaryCause::Protocol {
        kind,
        wire: WireCause::MalformedResponse {
            protocol: protocol_for(ctx),
            detail: Some(detail.clone()),
        },
    })
    .push_cause(Cause::Attempt(AttemptCause::new(state)))
    .context(ctx.identity())
    .operation(ctx.operation)
    .text(detail);
    if let Some(scope) = ctx.scope.clone() {
        builder = builder.scope(scope);
    }
    builder
        .try_build()
        .expect("valid account error classification")
}

fn translate_local(local: GmailLocalError, ctx: &GmailErrorContext) -> AccountError {
    match local {
        GmailLocalError::Unsupported { operation, detail } => {
            let mut builder = AccountError::unsupported(operation, protocol_for(ctx))
                .into_builder()
                .context(ctx.identity());
            if let Some(scope) = ctx.scope.clone() {
                builder = builder.scope(scope);
            }
            if let Some(text) = detail {
                builder = builder.text(DiagnosticText::support_only(text));
            }
            builder
                .try_build()
                .expect("valid account error classification")
        }
        GmailLocalError::InvalidRequest { operation, detail } => {
            let mut new_ctx = ctx.clone();
            new_ctx.operation = operation;
            malformed_request(&new_ctx, detail)
        }
        // Shared cursor decoding rebuilds unreadable durable state, including
        // dependent backfill state. Users expect a clean resync rather than
        // repeated failures on a poisoned checkpoint.
        GmailLocalError::InvalidCursor { fault, detail } => {
            let mut builder = fault
                .builder(protocol_for(ctx), ctx.operation)
                .context(ctx.identity())
                .operation(ctx.operation)
                .scope(ErrorScope::Cursor(CursorScope::Account))
                .text(DiagnosticText::support_only(detail));
            // These retained labels are diagnostics, not message keys. The
            // shared builder derives the message key from CursorDecodeFault's
            // kind, so consumers must not branch recovery on these strings.
            // The label is derived from the fault, so the two cannot disagree.
            builder = builder.native_code(match fault {
                bifrost_types::CursorDecodeFault::ProtocolMismatch => "cursor_protocol_mismatch",
                bifrost_types::CursorDecodeFault::FutureVersion => "cursor_future_version",
                bifrost_types::CursorDecodeFault::RetiredVersion => "cursor_retired_version",
                bifrost_types::CursorDecodeFault::ScopeMismatch { .. } => "cursor_scope_mismatch",
                bifrost_types::CursorDecodeFault::IdentityMismatch => {
                    "cursor_account_identity_mismatch"
                }
                _ => "cursor_malformed",
            });
            builder
                .try_build()
                .expect("valid account error classification")
        }
        GmailLocalError::AccountIdentityMismatch {
            cursor_email,
            profile_email,
        } => bifrost_types::CursorDecodeFault::IdentityMismatch
            .builder(protocol_for(ctx), ctx.operation)
            .context(ctx.identity())
            .operation(ctx.operation)
            .scope(ErrorScope::Cursor(CursorScope::Account))
            .native_code("cursor_account_identity_mismatch")
            .text(DiagnosticText::support_only(format!(
                "cursor account {cursor_email} != open account {profile_email}"
            )))
            .try_build()
            .expect("valid account error classification"),
        // Every producer raises this after a complete response lacked the
        // field, so the evidence is `Acknowledged` (see the variant's doc).
        GmailLocalError::MissingField { field, detail } => provider_fault(
            ctx,
            ProviderFault::MissingField,
            format!("missing field `{field}`: {detail}"),
            TransmissionState::Acknowledged,
        ),
        GmailLocalError::BlobRangeUnsupported { blob_id } => {
            let mut builder =
                AccountError::unsupported(AccountOperation::OpenBlobRange, protocol_for(ctx))
                    .into_builder()
                    .unsupported_reason(bifrost_types::UnsupportedReason::RangeTransport)
                    .context(ctx.identity())
                    .text(DiagnosticText::support_only(format!(
                        "gmail blob {blob_id} does not support range reads"
                    )));
            if let Some(scope) = ctx.scope.clone() {
                builder = builder.scope(scope);
            }
            builder
                .try_build()
                .expect("valid account error classification")
        }
        // Client-side failures (`reference/error-model.md`): terminal
        // `InternalFailure`, remediation `ReportBug`, never the provider.
        GmailLocalError::Internal { detail } => {
            internal(ctx, InternalErrorKind::InvariantViolated, detail, None)
        }
        GmailLocalError::PageBudgetExceeded { detail } => {
            internal(ctx, InternalErrorKind::LimitExceeded, detail, None)
        }
        GmailLocalError::LimitExceededAfterResponse { detail } => internal(
            ctx,
            InternalErrorKind::LimitExceeded,
            detail,
            Some(TransmissionState::Acknowledged),
        ),
        // A whole response arrived and broke its contract: the provider's
        // fault, never the caller's (`Request`) or this crate's (`Internal`).
        GmailLocalError::ProviderResponse { fault, detail } => {
            provider_fault(ctx, fault, detail, TransmissionState::Acknowledged)
        }
        // The provider supplied the value earlier; this exchange was refused
        // before it was sent.
        GmailLocalError::ProviderValueUnusable { fault, detail } => {
            provider_fault(ctx, fault, detail, TransmissionState::Unsent)
        }
        // The provider handed back a page token it had already served: a
        // complete response carried it, so the evidence is `Acknowledged`.
        GmailLocalError::PageTokenRepeated { detail } => {
            let detail = DiagnosticText::support_only(detail);
            let mut builder = AccountErrorBuilder::new(PrimaryCause::Protocol {
                kind: ProtocolErrorKind::ContractViolation,
                wire: WireCause::MalformedResponse {
                    protocol: protocol_for(ctx),
                    detail: Some(detail.clone()),
                },
            })
            .push_cause(Cause::Attempt(AttemptCause::new(
                TransmissionState::Acknowledged,
            )))
            .context(ctx.identity())
            .operation(ctx.operation)
            .text(detail);
            if let Some(scope) = ctx.scope.clone() {
                builder = builder.scope(scope);
            }
            builder
                .try_build()
                .expect("valid account error classification")
        }
    }
}

fn internal(
    ctx: &GmailErrorContext,
    kind: InternalErrorKind,
    detail: String,
    attempt: Option<TransmissionState>,
) -> AccountError {
    let detail = DiagnosticText::support_only(detail);
    let mut builder = AccountErrorBuilder::new(PrimaryCause::Internal(InternalCause::new(
        kind,
        Some(detail.clone()),
    )))
    .context(ctx.identity())
    .operation(ctx.operation)
    .text(detail);
    if let Some(state) = attempt {
        builder = builder.push_cause(Cause::Attempt(AttemptCause::new(state)));
    }
    if let Some(scope) = ctx.scope.clone() {
        builder = builder.scope(scope);
    }
    builder
        .try_build()
        .expect("valid account error classification")
}

/// Decode a Google reason (or `google.rpc` status spelling) through the
/// shared vocabulary's own table; anything it does not name stays `Unknown`.
fn map_reason_to_signal(reason: &str) -> GmailSignal {
    GmailSignal::from_code(reason).unwrap_or_else(|| GmailSignal::Unknown {
        code: reason.to_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bifrost_types::{
        EngineDirective, RecoveryClass, RetryDisposition, RetryReason, TransportErrorKind,
    };
    use bytes::Bytes;

    fn gmail_response(status: u16, body: &str) -> Error {
        Error::response_from_parts(
            crate::quota::ApiSurface::Gmail,
            status,
            crate::error::GmailResponseHeaders::default(),
            Bytes::copy_from_slice(body.as_bytes()),
        )
    }

    fn body_with_reason(reason: &str) -> String {
        format!(
            r#"{{"error":{{"code":429,"message":"x","errors":[{{"domain":"usageLimits","reason":"{reason}"}}]}}}}"#
        )
    }

    #[test]
    fn shared_http_status_envelope_and_plain_body_agree() {
        for ctx in [
            GmailErrorContext::base(AccountOperation::Hydrate),
            GmailErrorContext::changes(),
        ] {
            for status in [
                408, 400, 404, 409, 410, 412, 413, 422, 429, 500, 502, 503, 504, 507, 599,
            ] {
                let envelope = into_account_error(
                    gmail_response(status, &body_with_reason("newUnknownReason")),
                    ctx.clone(),
                );
                let plain = into_account_error(
                    Error::Net(bifrost_net::Error::Status {
                        code: reqwest::StatusCode::from_u16(status).unwrap(),
                        headers: reqwest::header::HeaderMap::new(),
                        body: Bytes::from_static(b"plain failure"),
                        retry_after: None,
                    }),
                    ctx.clone(),
                );
                assert_eq!(envelope.kind(), plain.kind(), "status {status}");
                assert_eq!(envelope.recovery(), plain.recovery(), "status {status}");
                assert_eq!(
                    envelope.chain().iter().next(),
                    plain.chain().iter().next(),
                    "status {status}"
                );
                assert_eq!(
                    envelope.telemetry_fields().throttle_scope,
                    plain.telemetry_fields().throttle_scope
                );
            }
        }
    }

    #[test]
    fn non_mail_errors_keep_surface_and_permission_scope() {
        for (surface, operation, scope) in [
            (
                crate::quota::ApiSurface::Calendar,
                AccountOperation::EventGet,
                "calendar.events.readonly",
            ),
            (
                crate::quota::ApiSurface::Calendar,
                AccountOperation::EventUpdate,
                "calendar.events",
            ),
            (
                crate::quota::ApiSurface::Calendar,
                AccountOperation::CalendarsList,
                "calendar.calendarlist.readonly",
            ),
            (
                crate::quota::ApiSurface::People,
                AccountOperation::ContactGet,
                "contacts.readonly",
            ),
            (
                crate::quota::ApiSurface::People,
                AccountOperation::ContactUpdate,
                "contacts",
            ),
            (
                crate::quota::ApiSurface::People,
                AccountOperation::DirectorySearch,
                "directory.readonly",
            ),
            (
                crate::quota::ApiSurface::Drive,
                AccountOperation::HostAttachment,
                "drive.file",
            ),
        ] {
            let mut ctx = GmailErrorContext::base(operation);
            ctx.surface = surface;
            assert_eq!(scope_for(&ctx), scope);
            let error = Error::response_from_parts(
                surface,
                403,
                crate::error::GmailResponseHeaders::default(),
                Bytes::from_static(
                    br#"{"error":{"errors":[{"reason":"insufficientPermissions"}]}}"#,
                ),
            );
            let translated = into_account_error(error, ctx);
            assert_eq!(translated.provider(), Some(Provider::Google));
            let expected_protocol = match surface {
                crate::quota::ApiSurface::Calendar => Protocol::GoogleCalendar,
                crate::quota::ApiSurface::People => Protocol::GooglePeople,
                crate::quota::ApiSurface::Drive => Protocol::GoogleDrive,
                crate::quota::ApiSurface::Gmail => unreachable!(),
            };
            assert_eq!(translated.protocol(), Some(expected_protocol));
            assert!(translated.chain().iter().any(|cause| matches!(
                (surface, cause),
                (
                    crate::quota::ApiSurface::Calendar,
                    Cause::Wire(WireCause::GoogleCalendar(_))
                ) | (
                    crate::quota::ApiSurface::People,
                    Cause::Wire(WireCause::GooglePeople(_))
                ) | (
                    crate::quota::ApiSurface::Drive,
                    Cause::Wire(WireCause::GoogleDrive(_))
                )
            )));
            assert_eq!(
                translated.kind(),
                &AccountErrorKind::Authorization(AccessErrorKind::InsufficientScope)
            );
        }
    }

    #[test]
    fn send_contexts_inherit_shared_idempotency() {
        for context in [
            GmailErrorContext::send(),
            GmailErrorContext::draft(AccountOperation::DraftSend),
        ] {
            assert_eq!(context.idempotency_override, None);
        }
    }

    #[test]
    fn generic_throttle_honors_context_scope() {
        let mut ctx = GmailErrorContext::inventory();
        ctx.throttle_scope = Some(ThrottleScope::ScopedResource);
        let error = translate_net_error(
            bifrost_net::Error::Status {
                code: reqwest::StatusCode::TOO_MANY_REQUESTS,
                headers: reqwest::header::HeaderMap::new(),
                body: bytes::Bytes::from_static(b"proxy throttle"),
                retry_after: None,
            },
            &ctx,
        );
        assert_eq!(
            error.telemetry_fields().throttle_scope,
            Some(ThrottleScope::ScopedResource)
        );
    }

    #[test]
    fn invalid_query_maps_to_malformed_request() {
        let err = gmail_response(400, &body_with_reason("invalidQuery"));
        let acc = into_account_error(err, GmailErrorContext::search());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::Request(RequestErrorKind::Malformed)
        ));
        assert!(acc.recovery().is_terminal());
    }

    #[test]
    fn invalid_argument_signal_is_malformed() {
        let err = gmail_response(400, &body_with_reason("invalidArgument"));
        let acc = into_account_error(err, GmailErrorContext::search());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::Request(RequestErrorKind::Malformed)
        ));
        // The builder sets native_code on diagnostics; telemetry exposes it.
        assert_eq!(acc.telemetry_fields().native_code, Some("invalidArgument"));
    }

    /// A `google.rpc` status spelling decodes to the typed reason, while the
    /// error's own native code keeps the spelling the server sent.
    #[test]
    fn rpc_status_spelling_is_a_typed_reason_with_its_received_native_code() {
        let err = gmail_response(
            400,
            r#"{"error":{"code":400,"status":"INVALID_ARGUMENT","message":"bad"}}"#,
        );
        let acc = into_account_error(err, GmailErrorContext::search());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::Request(RequestErrorKind::Malformed)
        ));
        assert_eq!(acc.telemetry_fields().native_code, Some("INVALID_ARGUMENT"));
        assert!(acc.chain().iter().any(|cause| matches!(
            cause.wire(),
            Some(WireCause::Gmail(GmailSignal::InvalidArgument))
        )));
    }

    #[test]
    fn invalid_credentials_maps_to_reauth() {
        let err = gmail_response(401, &body_with_reason("invalidCredentials"));
        let acc = into_account_error(err, GmailErrorContext::inventory());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::Authentication(AuthErrorKind::ReauthorizationRequired)
        ));
        assert!(matches!(acc.recovery(), RecoveryClass::AuthLost));
    }

    #[test]
    fn auth_error_maps_to_reauth() {
        let err = gmail_response(401, &body_with_reason("authError"));
        let acc = into_account_error(err, GmailErrorContext::inventory());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::Authentication(AuthErrorKind::ReauthorizationRequired)
        ));
    }

    #[test]
    fn forbidden_maps_to_permission_denied() {
        let err = gmail_response(403, &body_with_reason("forbidden"));
        let acc = into_account_error(err, GmailErrorContext::inventory());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::Authorization(AccessErrorKind::PermissionDenied)
        ));
    }

    #[test]
    fn insufficient_permissions_maps_to_insufficient_scope() {
        let err = gmail_response(403, &body_with_reason("insufficientPermissions"));
        let acc = into_account_error(
            err,
            GmailErrorContext::mutation(AccountOperation::UpdateFlags),
        );
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::Authorization(AccessErrorKind::InsufficientScope)
        ));
    }

    #[test]
    fn domain_policy_maps_to_policy_blocked() {
        let err = gmail_response(403, &body_with_reason("domainPolicy"));
        let acc = into_account_error(err, GmailErrorContext::send());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::Authorization(AccessErrorKind::PolicyBlocked)
        ));
    }

    #[test]
    fn quota_exceeded_maps_to_quota_with_throttle() {
        let err = gmail_response(429, &body_with_reason("quotaExceeded"));
        let acc = into_account_error(err, GmailErrorContext::inventory());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::Server(ServerErrorKind::QuotaExhausted)
        ));
        let RecoveryClass::Retry(advice) = acc.recovery() else {
            panic!("expected retry");
        };
        assert_eq!(advice.reason, RetryReason::QuotaExhausted);
        assert_eq!(advice.throttle_scope, Some(ThrottleScope::Account));
    }

    #[test]
    fn rate_limit_exceeded_maps_to_rate_limited() {
        let err = gmail_response(429, &body_with_reason("rateLimitExceeded"));
        let acc = into_account_error(err, GmailErrorContext::inventory());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::Server(ServerErrorKind::RateLimited)
        ));
        let RecoveryClass::Retry(advice) = acc.recovery() else {
            panic!("expected retry");
        };
        assert_eq!(advice.reason, RetryReason::RateLimited);
        assert_eq!(advice.throttle_scope, Some(ThrottleScope::Account));
    }

    #[test]
    fn user_rate_limit_uses_account_throttle() {
        let err = gmail_response(429, &body_with_reason("userRateLimitExceeded"));
        let acc = into_account_error(err, GmailErrorContext::inventory());
        let RecoveryClass::Retry(advice) = acc.recovery() else {
            panic!("expected retry");
        };
        assert_eq!(advice.throttle_scope, Some(ThrottleScope::Account));
    }

    #[test]
    fn history_failed_precondition_maps_to_cursor_invalid() {
        let err = gmail_response(400, &body_with_reason("failedPrecondition"));
        let acc = into_account_error(err, GmailErrorContext::changes());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::SyncState(SyncStateErrorKind::CursorInvalid)
        ));
        assert!(matches!(
            acc.recovery(),
            RecoveryClass::Engine(EngineDirective::RestartScope(CursorScope::Account))
        ));
    }

    #[test]
    fn history_not_found_requires_history_endpoint() {
        let history = into_account_error(
            gmail_response(404, &body_with_reason("historyNotFound")),
            GmailErrorContext::changes(),
        );
        assert!(matches!(
            history.kind(),
            AccountErrorKind::SyncState(SyncStateErrorKind::CursorInvalid)
        ));
        for status in [400, 404, 500] {
            let actual = into_account_error(
                gmail_response(status, &body_with_reason("historyNotFound")),
                GmailErrorContext::inventory(),
            );
            let fallback = into_account_error(
                gmail_response(status, &body_with_reason("unrecognized")),
                GmailErrorContext::inventory(),
            );
            assert_eq!(actual.kind(), fallback.kind());
            assert_eq!(actual.recovery(), fallback.recovery());
        }
    }

    #[test]
    fn lost_push_registration_preserves_history_cursor() {
        for reason in ["pubsubSubscriptionDeleted", "pubsubSubscriptionExpired"] {
            let body = format!(r#"{{"error":{{"errors":[{{"reason":"{reason}"}}]}}}}"#);
            let acc = into_account_error(
                gmail_response(400, &body),
                GmailErrorContext::push_subscribe(),
            );
            assert!(matches!(
                acc.kind(),
                AccountErrorKind::Server(ServerErrorKind::Unavailable)
            ));
            assert!(!acc.recovery().requires_engine_action());
        }
    }

    #[test]
    fn history_404_maps_to_cursor_invalid() {
        let err = gmail_response(404, r#"{"error":{"code":404,"message":"x"}}"#);
        let acc = into_account_error(err, GmailErrorContext::changes());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::SyncState(SyncStateErrorKind::CursorInvalid)
        ));
    }

    #[test]
    fn history_410_maps_to_cursor_invalid() {
        let err = gmail_response(410, r#"{"error":{"code":410}}"#);
        let acc = into_account_error(err, GmailErrorContext::changes());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::SyncState(SyncStateErrorKind::CursorInvalid)
        ));
    }

    /// Requests that carry `Cursor(Account)` for diagnostics but present no
    /// history id (the changes walk's profile probe, the inventory prelude)
    /// cannot lose the history cursor: their 404 and 410 must not restart it.
    #[test]
    fn cursor_scoped_non_history_requests_keep_the_history_cursor() {
        for ctx in [
            GmailErrorContext::changes_prelude,
            GmailErrorContext::inventory,
        ] {
            for status in [400, 404, 410] {
                let err = gmail_response(status, &format!(r#"{{"error":{{"code":{status}}}}}"#));
                let acc = into_account_error(err, ctx());
                assert!(
                    !matches!(acc.kind(), AccountErrorKind::SyncState(_)),
                    "{status}: got {:?}",
                    acc.kind()
                );
            }
        }
    }

    #[test]
    fn scopeless_permission_errors_do_not_invent_a_message_resource() {
        for operation in [
            AccountOperation::FilterCreate,
            AccountOperation::DirectorySearch,
        ] {
            for body in ["", r#"{"error":{"code":403}}"#] {
                let error = into_account_error(
                    gmail_response(403, body),
                    GmailErrorContext::base(operation),
                );
                assert!(error.chain().iter().any(|cause| matches!(
                    cause,
                    Cause::Access(AccessCause::PermissionDenied { resource: None })
                )));
            }
        }
    }

    #[test]
    fn non_history_404_maps_to_not_found() {
        let err = gmail_response(404, r#"{"error":{"code":404}}"#);
        let acc = into_account_error(err, GmailErrorContext::hydrate_message("m1"));
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::NotFound(ResourceKind::Message)
        ));
    }

    #[test]
    fn http_500_retains_status_and_retry() {
        let err = gmail_response(500, "internal server error");
        let acc = into_account_error(err, GmailErrorContext::inventory());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::Server(ServerErrorKind::Error { status: Some(500) })
        ));
        let RecoveryClass::Retry(advice) = acc.recovery() else {
            panic!("expected retry");
        };
        assert_eq!(advice.reason, RetryReason::ServerUnavailable);
    }

    #[test]
    fn http_503_maps_to_server_unavailable() {
        let err = gmail_response(503, "");
        let acc = into_account_error(err, GmailErrorContext::inventory());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::Server(ServerErrorKind::Unavailable)
        ));
    }

    #[test]
    fn provider_message_is_not_exported() {
        // An envelope is still untrusted text: consent cannot admit credentials.
        let error = into_account_error(
            gmail_response(
                403,
                r#"{"error":{"message":"Bearer echoed-credential","errors":[{"reason":"forbidden","message":"Bearer echoed-credential"}]}}"#,
            ),
            GmailErrorContext::inventory(),
        );
        assert_eq!(error.telemetry_fields().native_code, Some("forbidden"));
        assert!(!format!("{:?}", error.support_internal()).contains("echoed-credential"));
    }

    #[test]
    fn unparseable_body_falls_back_by_status() {
        let err = gmail_response(500, "<html>oops</html>");
        let acc = into_account_error(err, GmailErrorContext::inventory());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::Server(ServerErrorKind::Error { status: Some(500) })
        ));
        // Support consent must not export a server page that can echo credentials.
        let support = acc.support_consented();
        assert!(
            !support
                .support_text
                .iter()
                .any(|t| t.contains("html") || t.contains("oops"))
        );
    }

    #[test]
    fn net_transport_delegates_with_gmail_context() {
        let net_err = bifrost_net::Error::Network {
            message: "dns failure".to_owned(),
            transmission_state: bifrost_types::TransmissionState::Unsent,
            source: None,
        };
        let acc = into_account_error(Error::Net(net_err), GmailErrorContext::inventory());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::Transport(TransportErrorKind::Network)
        ));
        assert_eq!(acc.provider(), Some(Provider::Gmail));
        assert_eq!(acc.protocol(), Some(Protocol::Gmail));
        let RecoveryClass::Retry(advice) = acc.recovery() else {
            panic!("expected retry");
        };
        assert_eq!(advice.disposition, RetryDisposition::SameRequest);
    }

    #[test]
    fn cursor_protocol_mismatch_maps_to_schema_incompatible() {
        let err = Error::Local(GmailLocalError::InvalidCursor {
            fault: bifrost_types::CursorDecodeFault::ProtocolMismatch,
            detail: "expected gmail".to_owned(),
        });
        let acc = into_account_error(err, GmailErrorContext::establish_cursor());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::SyncState(SyncStateErrorKind::SchemaIncompatible)
        ));
        assert!(matches!(
            acc.recovery(),
            RecoveryClass::Engine(EngineDirective::SchemaIncompatible)
        ));
    }

    #[test]
    fn cursor_from_a_newer_bifrost_is_labelled_future_not_retired() {
        let future = super::super::cursor::decode_gmail_state(&bifrost_types::OpaqueChangeState {
            protocol: bifrost_types::ProtocolKind::Gmail,
            envelope_version: bifrost_types::PayloadVersion::new(
                super::super::cursor::GMAIL_ENVELOPE_VERSION + 1,
            ),
            bytes: Vec::new(),
        })
        .expect_err("future envelope");
        let acc = into_account_error(future, GmailErrorContext::establish_cursor());
        assert_eq!(
            acc.telemetry_fields().native_code,
            Some("cursor_future_version")
        );
        assert!(matches!(
            acc.recovery(),
            RecoveryClass::Engine(EngineDirective::SchemaIncompatible)
        ));
    }

    #[test]
    fn cursor_malformed_payload_maps_to_schema_incompatible() {
        let err = Error::Local(GmailLocalError::InvalidCursor {
            fault: bifrost_types::CursorDecodeFault::Malformed,
            detail: "truncated".to_owned(),
        });
        let acc = into_account_error(err, GmailErrorContext::establish_cursor());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::SyncState(SyncStateErrorKind::SchemaIncompatible)
        ));
        assert!(matches!(
            acc.recovery(),
            RecoveryClass::Engine(EngineDirective::SchemaIncompatible)
        ));
    }

    #[test]
    fn cursor_account_identity_mismatch_maps_to_schema_incompatible() {
        let err = Error::Local(GmailLocalError::AccountIdentityMismatch {
            cursor_email: "old@example.com".to_owned(),
            profile_email: "new@example.com".to_owned(),
        });
        let acc = into_account_error(err, GmailErrorContext::changes());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::SyncState(SyncStateErrorKind::SchemaIncompatible)
        ));
    }

    #[test]
    fn unsupported_local_maps_to_unsupported() {
        let err = Error::unsupported(AccountOperation::SyncInventory);
        let acc = into_account_error(
            err,
            GmailErrorContext::base(AccountOperation::SyncInventory),
        );
        assert!(matches!(acc.kind(), AccountErrorKind::Unsupported(_)));
    }

    #[test]
    fn mutation_empty_patch_yields_skipped() {
        let ids = vec![ObjectId("m1".into()), ObjectId("m2".into())];
        let outcomes = skipped_outcomes(&ids);
        assert_eq!(outcomes.len(), 2);
        assert!(matches!(
            outcomes[0],
            ItemOutcome::Succeeded(BatchSuccess {
                output: MutationSuccess::Skipped,
                ..
            })
        ));
    }

    #[test]
    fn mutation_permanent_404_becomes_failed_per_id() {
        let ids = vec![ObjectId("m1".into()), ObjectId("m2".into())];
        let err = gmail_response(404, &body_with_reason("notFound"));
        let outcomes = mutation_error(
            &ids,
            err,
            GmailErrorContext::mutation(AccountOperation::UpdateFlags),
        )
        .expect("per-item failures");
        assert_eq!(outcomes.len(), 2);
        assert!(matches!(
            outcomes[0],
            ItemOutcome::Failed(BatchFailure { .. })
        ));
    }

    #[test]
    fn mutation_429_terminates_stream() {
        let ids = vec![ObjectId("m1".into())];
        let err = gmail_response(429, &body_with_reason("rateLimitExceeded"));
        let result = mutation_error(
            &ids,
            err,
            GmailErrorContext::mutation(AccountOperation::UpdateFlags),
        );
        assert!(result.is_err(), "rate-limit must terminate stream");
    }

    #[test]
    fn mutation_auth_loss_terminates_stream() {
        let ids = vec![ObjectId("m1".into())];
        let err = gmail_response(401, &body_with_reason("authError"));
        let result = mutation_error(
            &ids,
            err,
            GmailErrorContext::mutation(AccountOperation::UpdateFlags),
        );
        assert!(result.is_err(), "auth loss must terminate stream");
    }

    #[test]
    fn batch_delete_403_with_forbidden_triggers_fallback() {
        let err = gmail_response(403, &body_with_reason("forbidden"));
        assert!(is_batch_delete_scope_failure(&err));
    }

    #[test]
    fn batch_delete_403_with_insufficient_permissions_triggers_fallback() {
        let err = gmail_response(403, &body_with_reason("insufficientPermissions"));
        assert!(is_batch_delete_scope_failure(&err));
    }

    #[test]
    fn batch_delete_500_does_not_trigger_fallback() {
        let err = gmail_response(500, "x");
        assert!(!is_batch_delete_scope_failure(&err));
    }

    #[test]
    fn batch_delete_unparseable_response_403_does_not_trigger_fallback() {
        let err = gmail_response(403, "proxy policy response");
        assert!(!is_batch_delete_scope_failure(&err));
    }

    /// A well-formed Gmail envelope that names no reason we recognize is
    /// not evidence about delete scope either, on either shape the 403
    /// can arrive in.
    #[test]
    fn batch_delete_403_without_a_recognized_reason_does_not_trigger_fallback() {
        let body = r#"{"error":{"code":403,"message":"blocked by policy","errors":[{"domain":"global","reason":"domainPolicy"}]}}"#;
        assert!(!is_batch_delete_scope_failure(&gmail_response(403, body)));

        let wrapped = Error::Net(bifrost_net::Error::Status {
            code: reqwest::StatusCode::FORBIDDEN,
            body: Bytes::copy_from_slice(body.as_bytes()),
            headers: reqwest::header::HeaderMap::new(),
            retry_after: None,
        });
        assert!(!is_batch_delete_scope_failure(&wrapped));

        // The envelope parses but names no reason at all - the shape that
        // the fallback used to treat as a permission failure.
        let reasonless = r#"{"error":{"code":403,"message":"blocked by policy"}}"#;
        assert!(!is_batch_delete_scope_failure(&gmail_response(
            403, reasonless
        )));
        let wrapped_reasonless = Error::Net(bifrost_net::Error::Status {
            code: reqwest::StatusCode::FORBIDDEN,
            body: Bytes::copy_from_slice(reasonless.as_bytes()),
            headers: reqwest::header::HeaderMap::new(),
            retry_after: None,
        });
        assert!(!is_batch_delete_scope_failure(&wrapped_reasonless));
    }

    fn final_response(status: u16, body: &str) -> bifrost_net::FinalResponse {
        bifrost_net::FinalResponse {
            status: reqwest::StatusCode::from_u16(status).expect("status"),
            headers: reqwest::header::HeaderMap::new(),
            body: Bytes::copy_from_slice(body.as_bytes()),
            retry_after: None,
        }
    }

    fn retried_google_refusal(reason: &str, verdict: bifrost_net::CommitEvidence) -> Error {
        Error::Net(bifrost_net::Error::AttemptHistory {
            source: Box::new(bifrost_net::Error::Status {
                code: reqwest::StatusCode::FORBIDDEN,
                headers: reqwest::header::HeaderMap::new(),
                body: Bytes::from(body_with_reason(reason)),
                retry_after: None,
            }),
            evidence: bifrost_net::RequestEvidence::new(
                vec![bifrost_net::Error::Status {
                    code: reqwest::StatusCode::TOO_MANY_REQUESTS,
                    headers: reqwest::header::HeaderMap::new(),
                    body: Bytes::new(),
                    retry_after: None,
                }],
                verdict,
            ),
        })
    }

    #[test]
    fn retried_google_refusal_uses_final_reason_and_keeps_write_evidence() {
        let translate = |verdict| {
            into_account_error(
                retried_google_refusal("rateLimitExceeded", verdict),
                GmailErrorContext::mutation(AccountOperation::BulkDestroy),
            )
        };
        let refused = translate(bifrost_net::CommitEvidence::Acknowledged);
        assert!(matches!(
            refused.recovery(),
            RecoveryClass::Retry(advice) if advice.reason == RetryReason::RateLimited
        ));

        let uncertain = translate(bifrost_net::CommitEvidence::MayHaveCommitted);
        assert!(matches!(uncertain.recovery(), RecoveryClass::Reconcile(_)));
        assert_eq!(
            uncertain.telemetry_fields().native_code,
            Some("rateLimitExceeded")
        );
    }

    #[test]
    fn retried_google_refusal_allows_trash_only_without_possible_commit() {
        let confirmed =
            retried_google_refusal("forbidden", bifrost_net::CommitEvidence::Acknowledged);
        assert!(is_batch_delete_scope_failure(&confirmed));

        let uncertain =
            retried_google_refusal("forbidden", bifrost_net::CommitEvidence::MayHaveCommitted);
        assert!(!is_batch_delete_scope_failure(&uncertain));
    }

    #[test]
    fn batch_delete_wrapped_net_status_403_triggers_fallback() {
        // bifrost-net keeps a terminal HTTP failure as `Error::Net(Status)`
        // when the retry loop didn't repackage it; the detector must look
        // through it.
        let err = Error::Net(bifrost_net::Error::Status {
            code: reqwest::StatusCode::FORBIDDEN,
            body: Bytes::copy_from_slice(body_with_reason("insufficientPermissions").as_bytes()),
            headers: reqwest::header::HeaderMap::new(),
            retry_after: None,
        });
        assert!(is_batch_delete_scope_failure(&err));
    }

    #[test]
    fn batch_delete_wrapped_net_status_403_no_body_does_not_trigger_fallback() {
        let err = Error::Net(bifrost_net::Error::Status {
            code: reqwest::StatusCode::FORBIDDEN,
            body: Bytes::new(),
            headers: reqwest::header::HeaderMap::new(),
            retry_after: None,
        });
        assert!(!is_batch_delete_scope_failure(&err));
    }

    #[test]
    fn batch_delete_rate_limited_403_final_response_triggers_fallback() {
        // A 429 retry loop whose final attempt returned 403 lands in
        // `RateLimited { final_response }`.
        let err = Error::Net(bifrost_net::Error::RateLimited {
            final_response: final_response(403, &body_with_reason("forbidden")),
        });
        assert!(is_batch_delete_scope_failure(&err));
    }

    #[test]
    fn batch_delete_retry_budget_exhausted_403_triggers_fallback() {
        let err = Error::Net(bifrost_net::Error::RetryBudgetExhausted {
            final_response: Some(final_response(403, &body_with_reason("forbidden"))),
            retry_after_history: Vec::new(),
            stop_reason: bifrost_net::error::RetryStopReason::AttemptBudget,
        });
        assert!(is_batch_delete_scope_failure(&err));
    }

    #[test]
    fn batch_delete_wrapped_net_status_429_does_not_trigger_fallback() {
        // A genuine rate-limit (not a permission failure) must not be
        // misread as a scope failure.
        let err = Error::Net(bifrost_net::Error::Status {
            code: reqwest::StatusCode::TOO_MANY_REQUESTS,
            body: Bytes::copy_from_slice(body_with_reason("rateLimitExceeded").as_bytes()),
            headers: reqwest::header::HeaderMap::new(),
            retry_after: None,
        });
        assert!(!is_batch_delete_scope_failure(&err));
    }

    #[test]
    fn batch_delete_transport_failure_does_not_trigger_fallback() {
        let err = Error::Net(bifrost_net::Error::Network {
            message: "dns".to_owned(),
            transmission_state: bifrost_types::TransmissionState::Unsent,
            source: None,
        });
        assert!(!is_batch_delete_scope_failure(&err));
    }

    #[test]
    fn batch_delete_403_quota_reason_does_not_trigger_fallback() {
        // A 403 whose reason is a quota signal is not a delete-scope
        // failure; only forbidden/insufficientPermissions qualify.
        let err = Error::Net(bifrost_net::Error::Status {
            code: reqwest::StatusCode::FORBIDDEN,
            body: Bytes::copy_from_slice(body_with_reason("dailyLimitExceeded").as_bytes()),
            headers: reqwest::header::HeaderMap::new(),
            retry_after: None,
        });
        assert!(!is_batch_delete_scope_failure(&err));
    }

    #[test]
    fn blob_range_unsupported_maps_to_unsupported_open_blob_range() {
        let err = Error::Local(GmailLocalError::BlobRangeUnsupported {
            blob_id: "b1".to_owned(),
        });
        let acc = into_account_error(err, GmailErrorContext::open_blob_range());
        assert_eq!(
            acc.unsupported_reason(),
            Some(bifrost_types::UnsupportedReason::RangeTransport)
        );
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::Unsupported(AccountOperation::OpenBlobRange)
        ));
    }

    #[test]
    fn invalid_blob_id_maps_to_malformed_request() {
        let err = Error::invalid_request(AccountOperation::OpenBlob, "bad json");
        let acc = into_account_error(err, GmailErrorContext::open_blob("b1"));
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::Request(RequestErrorKind::Malformed)
        ));
    }

    #[test]
    fn gmail_base64_decode_maps_to_protocol_parse_failed() {
        use base64::Engine;
        let decode_err = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode("!!!not-base64!!!")
            .expect_err("invalid base64");
        let err = Error::base64url(decode_err);
        let acc = into_account_error(err, GmailErrorContext::hydrate_message("m1"));
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::Protocol(ProtocolErrorKind::ParseFailed)
        ));
    }

    #[test]
    fn send_uses_non_idempotent_context() {
        let err = gmail_response(500, "internal");
        let acc = into_account_error(err, GmailErrorContext::send());
        // Server(Unavailable) + non-idempotent + Acknowledged should
        // be `Retry(SameRequest)` (commit-rejection semantics).
        let RecoveryClass::Retry(advice) = acc.recovery() else {
            panic!("expected retry");
        };
        assert_eq!(advice.disposition, RetryDisposition::SameRequest);
        assert_eq!(acc.operation(), Some(AccountOperation::Send));
    }

    #[test]
    fn request_id_header_preserved() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::HeaderName::from_static("x-goog-request-id"),
            reqwest::header::HeaderValue::from_static("abc-123"),
        );
        let resp_headers = crate::error::GmailResponseHeaders::from_headers(&headers, None);
        let resp = GmailResponseError {
            service: crate::quota::ApiSurface::Gmail,
            status: 500,
            headers: resp_headers,
            body: bytes::Bytes::from_static(b"x"),
            envelope: None,
        };
        let acc = translate_response(resp, &GmailErrorContext::inventory());
        let view = acc.telemetry_fields();
        assert_eq!(view.request_id, Some("abc-123"));
    }

    #[test]
    fn unknown_gmail_reason_preserves_native_code() {
        let err = gmail_response(418, &body_with_reason("teapot"));
        let acc = into_account_error(err, GmailErrorContext::inventory());
        // The builder sets native_code from the Gmail reason; telemetry
        // exposes it verbatim so dashboards can filter on unknown
        // reasons until the gap is closed.
        assert_eq!(acc.telemetry_fields().native_code, Some("teapot"));
    }

    // ---------------------------------------------------------------
    // Phase 5C decision coverage
    // ---------------------------------------------------------------

    /// every HTTP `Response` carries an
    /// `AttemptCause(Acknowledged)` so the central recovery mapping
    /// can distinguish acknowledged-vs-unsent for non-idempotent ops.
    #[test]
    fn response_pushes_acknowledged_attempt_cause() {
        let err = gmail_response(500, "x");
        let acc = into_account_error(err, GmailErrorContext::inventory());
        let attempt = acc
            .chain()
            .iter()
            .find_map(|cause| match cause {
                bifrost_types::Cause::Attempt(a) => Some(a.transmission_state),
                _ => None,
            })
            .expect("response carries an Attempt cause");
        assert_eq!(attempt, bifrost_types::TransmissionState::Acknowledged);
    }

    /// post-200 decode failures classify as an unreadable success, so a
    /// write leg they fail reads as Uncertain, not NotApplied.
    #[test]
    fn json_decode_pushes_acknowledged_attempt_cause() {
        let source = serde_json::from_slice::<serde_json::Value>(b"not json").expect_err("decode");
        let err = Error::JsonDecode {
            service: crate::quota::ApiSurface::Gmail,
            source,
        };
        let acc = into_account_error(err, GmailErrorContext::inventory());
        let attempt = acc
            .chain()
            .iter()
            .find_map(|cause| match cause {
                bifrost_types::Cause::Attempt(a) => Some(*a),
                _ => None,
            })
            .expect("decode error carries an Attempt cause");
        assert_eq!(attempt, bifrost_types::AttemptCause::unreadable_success());
        assert_eq!(
            bifrost_types::Application::from_leaf(&acc),
            bifrost_types::Application::Uncertain
        );
    }

    /// Every `missing_field` producer raises it after a complete response
    /// lacked the field, so it must carry `Acknowledged` evidence; before,
    /// it carried none and read as `Unsent`.
    #[test]
    fn missing_field_pushes_acknowledged_attempt_cause() {
        let acc = into_account_error(
            Error::missing_field("id", "created Gmail filter has no id"),
            GmailErrorContext::base(AccountOperation::FilterCreate),
        );
        assert_eq!(
            acc.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::MissingField)
        );
        let attempt = acc
            .chain()
            .iter()
            .find_map(|cause| match cause {
                bifrost_types::Cause::Attempt(a) => Some(a.transmission_state),
                _ => None,
            })
            .expect("a missing field carries an Attempt cause");
        assert_eq!(attempt, bifrost_types::TransmissionState::Acknowledged);
    }

    /// A value an earlier response supplied, refused before this exchange
    /// is sent: the provider's fault, but `Unsent`, not `Acknowledged`.
    #[test]
    fn provider_value_unusable_is_a_protocol_fault_with_unsent_evidence() {
        let acc = into_account_error(
            Error::provider_value_unusable(ProviderFault::ParseFailed, "profile email"),
            GmailErrorContext::base(AccountOperation::HostAttachment),
        );
        assert_eq!(
            acc.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::ParseFailed)
        );
        let attempt = acc.chain().iter().find_map(|cause| match cause {
            bifrost_types::Cause::Attempt(a) => Some(a.transmission_state),
            _ => None,
        });
        assert_eq!(attempt, Some(bifrost_types::TransmissionState::Unsent));
    }

    /// drafts route to `NotFound(Draft)`, not `Message`.
    #[test]
    fn not_found_draft_uses_draft_resource() {
        let err = gmail_response(404, &body_with_reason("notFound"));
        let acc = into_account_error(err, GmailErrorContext::draft(AccountOperation::DraftUpdate));
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::NotFound(ResourceKind::Draft)
        ));
    }

    /// identities route to `NotFound(Identity)`.
    #[test]
    fn not_found_identity_uses_identity_resource() {
        let err = gmail_response(404, &body_with_reason("notFound"));
        let acc = into_account_error(err, GmailErrorContext::identity_update());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::NotFound(ResourceKind::Identity)
        ));
    }

    /// vacation responder routes to `NotFound(Vacation)`.
    #[test]
    fn not_found_vacation_uses_vacation_resource() {
        let err = gmail_response(404, &body_with_reason("notFound"));
        let acc = into_account_error(err, GmailErrorContext::vacation_get());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::NotFound(ResourceKind::Vacation)
        ));
    }

    /// Pub/Sub watch routes to `NotFound(PushSubscription)`.
    #[test]
    fn not_found_pubsub_uses_push_subscription_resource() {
        let err = gmail_response(404, &body_with_reason("notFound"));
        let acc = into_account_error(err, GmailErrorContext::push_unsubscribe());
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::NotFound(ResourceKind::PushSubscription)
        ));
    }

    #[test]
    fn not_found_scope_fallback_uses_collection_resource_without_object_id() {
        for (scope, what) in [
            (ErrorScope::CalendarCollection, ResourceKind::Calendar),
            (ErrorScope::ContactCollection, ResourceKind::Contact),
        ] {
            let mut ctx = GmailErrorContext::base(AccountOperation::SyncInventory);
            ctx.scope = Some(scope);
            let acc = into_account_error(gmail_response(404, ""), ctx);
            assert_eq!(acc.kind(), &AccountErrorKind::NotFound(what));
            assert!(acc.chain().iter().any(|cause| {
                matches!(
                    cause,
                    Cause::Request(RequestCause::NotFound { what: actual, id: None, .. })
                        if *actual == what
                )
            }));
        }
    }

    #[test]
    fn not_found_scope_fallback_uses_event_resource_and_object_id() {
        let mut ctx = GmailErrorContext::base(AccountOperation::EventGet);
        ctx.scope = Some(ErrorScope::Event {
            id: bifrost_types::EventId("calendar::event".to_owned()),
        });
        let acc = into_account_error(gmail_response(404, ""), ctx);
        assert_eq!(acc.kind(), &AccountErrorKind::NotFound(ResourceKind::Event));
        assert!(acc.chain().iter().any(|cause| {
            matches!(
                cause,
                Cause::Request(RequestCause::NotFound {
                    what: ResourceKind::Event,
                    id: Some(id),
                    ..
                }) if id == "calendar::event"
            )
        }));
    }

    #[test]
    fn not_found_calendar_event_uses_calendar_resource_and_scope_id() {
        let err = gmail_response(404, &body_with_reason("notFound"));
        let acc = into_account_error(
            err,
            GmailErrorContext::calendar_event(AccountOperation::EventGet, "calendar::event"),
        );
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::NotFound(ResourceKind::Calendar)
        ));
        assert!(acc.chain().iter().any(|cause| {
            matches!(
                cause,
                Cause::Request(RequestCause::NotFound {
                    what: ResourceKind::Calendar,
                    id: Some(id),
                    ..
                }) if id == "calendar::event"
            )
        }));
    }

    #[test]
    fn not_found_contact_uses_contact_resource_and_scope_id() {
        let err = gmail_response(404, &body_with_reason("notFound"));
        let acc = into_account_error(
            err,
            GmailErrorContext::contact(AccountOperation::ContactGet, "people/c1"),
        );
        assert!(matches!(
            acc.kind(),
            AccountErrorKind::NotFound(ResourceKind::Contact)
        ));
        assert!(acc.chain().iter().any(|cause| {
            matches!(
                cause,
                Cause::Request(RequestCause::NotFound {
                    what: ResourceKind::Contact,
                    id: Some(id),
                    ..
                }) if id == "people/c1"
            )
        }));
    }

    /// `InsufficientScope::needed` reflects the operation.
    #[test]
    fn insufficient_scope_needed_for_send_is_gmail_send() {
        let err = gmail_response(403, &body_with_reason("insufficientPermissions"));
        let acc = into_account_error(err, GmailErrorContext::send());
        let outermost = acc.chain().outermost();
        match outermost {
            bifrost_types::Cause::Access(bifrost_types::AccessCause::InsufficientScope {
                needed,
            }) => assert_eq!(*needed, "gmail.send"),
            other => panic!("expected InsufficientScope, got {other:?}"),
        }
    }

    #[test]
    fn insufficient_scope_needed_for_container_is_gmail_labels() {
        let err = gmail_response(403, &body_with_reason("insufficientPermissions"));
        let acc = into_account_error(
            err,
            GmailErrorContext::container(AccountOperation::ContainerCreate),
        );
        let outermost = acc.chain().outermost();
        match outermost {
            bifrost_types::Cause::Access(bifrost_types::AccessCause::InsufficientScope {
                needed,
            }) => assert_eq!(*needed, "gmail.labels"),
            other => panic!("expected InsufficientScope, got {other:?}"),
        }
    }

    #[test]
    fn insufficient_scope_needed_for_inventory_is_readonly() {
        let err = gmail_response(403, &body_with_reason("insufficientPermissions"));
        let acc = into_account_error(err, GmailErrorContext::inventory());
        let outermost = acc.chain().outermost();
        match outermost {
            bifrost_types::Cause::Access(bifrost_types::AccessCause::InsufficientScope {
                needed,
            }) => assert_eq!(*needed, "gmail.readonly"),
            other => panic!("expected InsufficientScope, got {other:?}"),
        }
    }

    /// `failedPrecondition` outside the history endpoint
    /// routes to `ConcurrencyConflict`, not `Request(Malformed)`.
    #[test]
    fn non_history_failed_precondition_maps_to_concurrency_conflict() {
        let err = gmail_response(412, &body_with_reason("failedPrecondition"));
        let acc = into_account_error(
            err,
            GmailErrorContext::mutation(AccountOperation::UpdateFlags),
        );
        assert!(matches!(acc.kind(), AccountErrorKind::ConcurrencyConflict));
        let RecoveryClass::Retry(advice) = acc.recovery() else {
            panic!("expected retry");
        };
        assert_eq!(advice.disposition, RetryDisposition::AfterStateRefresh);
        assert_eq!(advice.reason, RetryReason::ConcurrencyConflict);
    }

    /// `Retry-After` flows structurally through `ServerCause`
    /// and surfaces as `RetryAdvice::retry_hint`.
    #[tokio::test(start_paused = true)]
    async fn retry_after_propagates_to_retry_hint() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::RETRY_AFTER,
            reqwest::header::HeaderValue::from_static("42"),
        );
        let now = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000);
        let received = tokio::time::Instant::now();
        let response = bifrost_net::FinalResponse::received(
            reqwest::StatusCode::TOO_MANY_REQUESTS,
            headers.clone(),
            bytes::Bytes::new(),
            received,
        );
        let resp_headers = crate::error::GmailResponseHeaders::from_headers(
            &response.headers,
            response.retry_after,
        );
        let body = body_with_reason("rateLimitExceeded");
        let resp = GmailResponseError {
            service: crate::quota::ApiSurface::Gmail,
            status: 429,
            headers: resp_headers,
            body: bytes::Bytes::copy_from_slice(body.as_bytes()),
            envelope: super::parse_envelope(body.as_bytes()),
        };
        let acc = translate_response(resp, &GmailErrorContext::inventory());
        let RecoveryClass::Retry(advice) = acc.recovery() else {
            panic!("expected retry");
        };
        let hint = advice
            .retry_hint
            .expect("retry hint flows from Retry-After");
        assert_eq!(hint.min_delay(now), std::time::Duration::from_secs(42));

        let resp = GmailResponseError {
            service: crate::quota::ApiSurface::Gmail,
            status: 429,
            headers: crate::error::GmailResponseHeaders::from_headers(
                &headers,
                response.retry_after,
            ),
            body: bytes::Bytes::copy_from_slice(body.as_bytes()),
            envelope: super::parse_envelope(body.as_bytes()),
        };
        let unobserved = translate_response(resp, &GmailErrorContext::inventory());
        let RecoveryClass::Retry(advice) = unobserved.recovery() else {
            panic!("expected retry");
        };
        assert_eq!(
            advice.retry_hint,
            Some(RetryHint::Until(
                received + std::time::Duration::from_secs(42)
            ))
        );
    }

    /// a 401 from Pub/Sub watch translates as terminal so
    /// the renewer can emit `WatchEvent::Terminated(AccountError)`
    /// rather than swallowing the failure into `Disconnected`.
    #[test]
    fn pubsub_auth_failure_is_terminal() {
        let err = gmail_response(401, &body_with_reason("authError"));
        let acc = into_account_error(err, GmailErrorContext::push_subscribe());
        assert!(acc.recovery().is_terminal());
        assert!(matches!(acc.recovery(), RecoveryClass::AuthLost));
    }

    /// a 500 from Pub/Sub watch is transient (Retry) so the
    /// renewer keeps trying and emits `Disconnected` instead of
    /// `Terminated`.
    #[test]
    fn pubsub_5xx_is_transient_retry() {
        let err = gmail_response(503, "");
        let acc = into_account_error(err, GmailErrorContext::push_subscribe());
        assert!(acc.recovery().is_retryable());
    }

    /// scope helper maps each gmail operation to a scope.
    #[test]
    fn gmail_scope_for_covers_canonical_operations() {
        assert_eq!(gmail_scope_for(AccountOperation::Send), "gmail.send");
        assert_eq!(
            gmail_scope_for(AccountOperation::DraftCreate),
            "gmail.compose"
        );
        assert_eq!(
            gmail_scope_for(AccountOperation::ContainerCreate),
            "gmail.labels"
        );
        assert_eq!(
            gmail_scope_for(AccountOperation::UpdateFlags),
            "gmail.modify"
        );
        assert_eq!(
            gmail_scope_for(AccountOperation::HydrateMessage),
            "gmail.readonly"
        );
    }

    /// `host_attachment` uploads to Google Drive, so an InsufficientScope
    /// must advertise a Drive scope - not `gmail.modify`.
    #[test]
    fn gmail_scope_for_host_attachment_is_drive() {
        assert_eq!(
            gmail_scope_for(AccountOperation::HostAttachment),
            "drive.file"
        );
    }

    /// `users.watch` reads message content, so the metadata scope is
    /// insufficient; the hint must advertise the broader read scope.
    #[test]
    fn gmail_scope_for_push_subscribe_is_readonly() {
        assert_eq!(
            gmail_scope_for(AccountOperation::PushSubscribe),
            "gmail.readonly"
        );
        assert_eq!(
            gmail_scope_for(AccountOperation::PushUnsubscribe),
            "gmail.readonly"
        );
    }
}

#[cfg(test)]
mod unsupported_constructor_tests {
    use super::*;

    #[test]
    fn unsupported_constructor_stamps_protocol_and_kind() {
        let operation = bifrost_types::AccountOperation::Send;
        let protocol = bifrost_types::Protocol::Gmail;
        let error = into_account_error(
            crate::error::Error::unsupported(operation),
            GmailErrorContext::base(operation),
        );
        assert_eq!(error.protocol(), Some(protocol));
        assert_eq!(error.operation(), Some(operation));
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(operation)
        );
    }
}

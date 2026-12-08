//! JMAP -> AccountError conversion boundary.
//!
//! Every `crate::Error` exits the JMAP crate through
//! [`into_account_error`]. Transport-level failures from the default
//! reqwest transport use `bifrost_net::into_account_error_with_throttle_scope`
//! with JMAP's explicit account throttle scope;
//! parsed JMAP method errors, problem-details responses, set-error
//! responses, and local crate errors all funnel through
//! `AccountErrorBuilder` here with operation, scope, and
//! provider/protocol context attached.
//!
//! Local account error classification and builder decoration also live here,
//! including capability validation, persisted cursors, PIM and push errors.
//! Shared classifications remain owned by `bifrost-types`; protocol modules
//! pass observations to this boundary rather than rebuilding their taxonomy.
//!
//! No `RecoveryClass` or `Fatal` is constructed in this crate. The
//! central recovery mapping in `bifrost_types::error::recovery` derives
//! recovery from `(kind, scope, operation, primary_cause)` at builder
//! `build()` time.
//!
//! Retained per-RFC protocol modules allow dead code for their unused
//! `get`/`set`/`query` surface. That allowance is the wrong default HERE: an
//! unreachable arm of this boundary is a silent hole in the contract above,
//! not unused API. This module enables the lint explicitly so the compiler
//! reports one, whatever any enclosing scope allows.
#![warn(dead_code)]

#[cfg(feature = "websockets")]
use std::error::Error as StdError;

#[cfg(test)]
use bifrost_types::{AccountErrorKind, RequestErrorKind};
#[cfg(test)]
use std::time::Duration;

use bifrost_net::{
    NetErrorContext, into_account_error_with_throttle_scope as net_into_account_error,
};
use bifrost_types::{
    AbsenceEvidence, AccessCause, AccountError, AccountErrorBuilder, AccountOperation,
    AttemptCause, Cause, CursorScope, DiagnosticText, ErrorScope, InternalCause, InternalErrorKind,
    JmapMethod, PartialCommitBuilder, PrimaryCause, Protocol, ProtocolErrorKind, RequestCause,
    ResourceKind, RetryHint, ServerCause, StateCause, SyncEvent, ThrottleScope, TransmissionState,
    TransportCause, TransportErrorKind, WireCause,
};
#[cfg(test)]
use bifrost_types::{BatchSuccess, ItemOutcome, MutationSuccess};

use crate::core::error::{JMAPError, MethodErrorType, ProblemDetails, ProblemType};
use crate::core::set::{SetError, SetErrorType};

const ERROR_CONTEXT: bifrost_types::AccountErrorContext =
    bifrost_types::AccountErrorContext::new(None, Protocol::Jmap);

// State-bearing contracts own their recovery scope. A caller cannot describe
// an anchored or state-based request without saying which cursor to restart.
#[derive(Clone, Debug)]
enum RequestContract {
    Plain,
    StateRead(CursorScope),
    AnchoredQuery(CursorScope),
    Send,
}

/// Context attached at the JMAP conversion boundary. Mirrors
/// `bifrost_net::NetErrorContext` but with `protocol` fixed to
/// `Protocol::Jmap` and operation non-optional so call sites cannot
/// silently classify a non-idempotent in-flight failure with the
/// idempotent-true default of the central recovery mapper.
#[derive(Clone, Debug)]
pub(crate) struct JmapErrorContext {
    pub(crate) operation: AccountOperation,
    scope: Option<ErrorScope>,
    contract: RequestContract,
    /// An HTTP 404 on this request is an answer about the endpoint or a blob,
    /// not about the scoped object. The scope stays as diagnostics and still
    /// names the resource of every other status (a 403 is still
    /// `PermissionDenied` on it); only the 404 drops to the unscoped
    /// `Server(Error)` classification.
    status_miss_is_foreign: bool,
}

impl JmapErrorContext {
    #[must_use]
    pub(crate) fn new(operation: AccountOperation) -> Self {
        Self {
            operation,
            scope: None,
            contract: RequestContract::Plain,
            status_miss_is_foreign: false,
        }
    }

    /// The scope `classify_status` may read a resource from for `status`.
    fn status_scope(&self, status: u16) -> Option<ErrorScope> {
        if self.status_miss_is_foreign && status == 404 {
            None
        } else {
            self.scope()
        }
    }

    #[must_use]
    pub(crate) fn with_scope(mut self, scope: ErrorScope) -> Self {
        self.scope = Some(scope);
        self
    }

    fn scope(&self) -> Option<ErrorScope> {
        match &self.contract {
            RequestContract::StateRead(scope) | RequestContract::AnchoredQuery(scope) => {
                Some(ErrorScope::Cursor(scope.clone()))
            }
            RequestContract::Plain | RequestContract::Send => self.scope.clone(),
        }
    }

    /// The cursor a state-based request presented (`sinceState` /
    /// `sinceQueryState`), the target a state-expiry error restarts.
    fn state_read_target(&self) -> Option<CursorScope> {
        match &self.contract {
            RequestContract::StateRead(scope) => Some(scope.clone()),
            _ => None,
        }
    }

    /// The cursor an anchored query presented, the target `anchorNotFound`
    /// restarts.
    fn anchored_target(&self) -> Option<CursorScope> {
        match &self.contract {
            RequestContract::AnchoredQuery(scope) => Some(scope.clone()),
            _ => None,
        }
    }

    /// HTTP status policy for this request. Only a request that presented a
    /// cursor names a target for a status-level cursor refusal; a get or a
    /// stateless query filed under a cursor scope for diagnostics does not,
    /// whichever path (problem details or bare transport status) the
    /// refusal arrives on.
    fn http_error_policy(&self) -> bifrost_net::HttpErrorPolicy {
        bifrost_net::HttpErrorPolicy {
            status: bifrost_net::StatusPolicy {
                cursor_recovery_target: self.state_read_target().or_else(|| self.anchored_target()),
                ..Default::default()
            },
            throttle_scope: Some(ThrottleScope::Account),
            throttle_budget: None,
        }
    }

    #[must_use]
    pub(crate) fn cursor(operation: AccountOperation, scope: CursorScope) -> Self {
        Self::new(operation).with_scope(ErrorScope::Cursor(scope))
    }

    #[must_use]
    pub(crate) fn state_cursor(operation: AccountOperation, scope: CursorScope) -> Self {
        Self {
            operation,
            scope: None,
            contract: RequestContract::StateRead(scope),
            status_miss_is_foreign: false,
        }
    }

    #[must_use]
    pub(crate) fn anchored_cursor(operation: AccountOperation, scope: CursorScope) -> Self {
        Self {
            operation,
            scope: None,
            contract: RequestContract::AnchoredQuery(scope),
            status_miss_is_foreign: false,
        }
    }

    #[must_use]
    pub(crate) fn send(operation: AccountOperation) -> Self {
        Self {
            operation,
            scope: None,
            contract: RequestContract::Send,
            status_miss_is_foreign: false,
        }
    }

    #[cfg(test)]
    pub(crate) fn is_state_read(&self) -> bool {
        matches!(self.contract, RequestContract::StateRead(_))
    }

    #[cfg(test)]
    pub(crate) fn is_anchored_query(&self) -> bool {
        matches!(self.contract, RequestContract::AnchoredQuery(_))
    }

    #[must_use]
    pub(crate) fn message(operation: AccountOperation, id: impl Into<String>) -> Self {
        Self::new(operation).with_scope(ErrorScope::Message {
            id: (id.into()).into(),
        })
    }

    /// A request that moves a message's content (the raw read's `Email/get`
    /// and its blob download) rather than answering for the message itself.
    /// An HTTP 404 from the API endpoint or the download route cannot tell a
    /// deletion race from a route or content-store failure, so it is reported
    /// as the server refusal it is: an Outlook user looking at a message the
    /// server just listed must not be told it was deleted. Only the
    /// correlated per-id `notFound` inside an `Email/get` answer settles the
    /// message's absence.
    #[must_use]
    pub(crate) fn message_transfer(operation: AccountOperation, id: impl Into<String>) -> Self {
        let mut ctx = Self::message(operation, id);
        ctx.status_miss_is_foreign = true;
        ctx
    }

    /// Unused convenience wrappers: both scopes ARE produced (see
    /// `pim.rs` / `factory.rs`), but producers reach for `with_scope`
    /// directly. Kept because they are the readable spelling, and harmless
    /// because the shared `ErrorScope` resource and id readers accept both
    /// shapes. A reader must not handle only what a dead constructor produces.
    #[allow(dead_code)]
    #[must_use]
    pub(crate) fn mailbox(operation: AccountOperation, id: impl Into<String>) -> Self {
        Self::new(operation).with_scope(ErrorScope::Mailbox {
            id: (id.into()).into(),
        })
    }

    #[allow(dead_code)]
    #[must_use]
    pub(crate) fn thread(operation: AccountOperation, id: impl Into<String>) -> Self {
        Self::new(operation).with_scope(ErrorScope::Thread {
            id: (id.into()).into(),
        })
    }
}

/// Convert a JMAP crate error into an opaque `AccountError`. This is
/// the only conversion path from `crate::Error` to the consumer surface.
#[must_use]
pub(crate) fn into_account_error(error: crate::Error, ctx: JmapErrorContext) -> AccountError {
    match error {
        crate::Error::Transport(transport) => convert_transport(transport, ctx),
        crate::Error::Problem { details, transport } => convert_problem(*details, transport, ctx),
        crate::Error::Method(method) => convert_method(method, ctx),
        crate::Error::Set(set) => set_error_to_account_error(set, ctx, None),
        crate::Error::RequestEncode(_) => build(
            PrimaryCause::Request(RequestCause::Malformed {
                detail: DiagnosticText::support_only("JMAP request encoding failed"),
            }),
            &ctx,
        )
        .try_build()
        .expect("valid account error classification"),
        // Batches are assembled inside this library. An Outlook user cannot
        // repair our failure to honor the session's advertised call budget.
        crate::Error::RequestCallLimit { max } => build(
            PrimaryCause::Internal(InternalCause::new(
                InternalErrorKind::InvariantViolated,
                Some(DiagnosticText::support_only(format!(
                    "JMAP batch exceeds maxCallsInRequest ({max})"
                ))),
            )),
            &ctx,
        )
        .try_build()
        .expect("valid account error classification"),
        crate::Error::RequestSizeLimit { max, size } => build(
            PrimaryCause::Request(RequestCause::PayloadTooLarge {
                detail: DiagnosticText::support_only(format!(
                    "JMAP request of {size} bytes exceeds maxSizeRequest ({max})"
                )),
            }),
            &ctx,
        )
        .try_build()
        .expect("valid account error classification"),
        crate::Error::UploadSizeLimit { max, size } => build(
            PrimaryCause::Request(RequestCause::PayloadTooLarge {
                detail: DiagnosticText::support_only(format!(
                    "JMAP upload of {size} bytes exceeds maxSizeUpload ({max})"
                )),
            }),
            &ctx,
        )
        .try_build()
        .expect("valid account error classification"),
        crate::Error::EnvelopeDecode(err) => decode_error(err, None, &ctx),
        crate::Error::ResultDecode { call_id, source } => decode_error(source, Some(call_id), &ctx),
        crate::Error::MissingResponseField(field) => build(
            PrimaryCause::Protocol {
                kind: ProtocolErrorKind::MissingField,
                wire: WireCause::MalformedResponse {
                    protocol: Protocol::Jmap,
                    detail: Some(DiagnosticText::support_only(format!(
                        "response omitted {field}"
                    ))),
                },
            },
            &ctx,
        )
        .try_build()
        .expect("valid account error classification"),
        crate::Error::CallNotFound(id) => build(
            PrimaryCause::Protocol {
                kind: ProtocolErrorKind::PartialResponse,
                wire: WireCause::MalformedResponse {
                    protocol: Protocol::Jmap,
                    detail: Some(DiagnosticText::support_only(format!(
                        "call {id} not found in response"
                    ))),
                },
            },
            &ctx,
        )
        // An omitted call is unanswered, so retry/reconciliation remains possible.
        .push_cause(Cause::Attempt(AttemptCause::new(
            TransmissionState::Acknowledged,
        )))
        .try_build()
        .expect("valid account error classification"),
        crate::Error::UnexpectedMethodResponse {
            call_id,
            expected,
            actual,
            write,
        } => mismatched_answer(
            format!("call {call_id} returned {actual}, expected {expected}"),
            write,
            &ctx,
        ),
        crate::Error::CallContradicted { call_id, context } => {
            call_contradicted(call_id, context, &ctx)
        }
        crate::Error::ResponseAccountMismatch {
            call_id,
            expected,
            actual,
            write,
        } => mismatched_answer(
            match actual {
                Some(actual) => {
                    format!("call {call_id} answered for account {actual}, expected {expected}")
                }
                None => format!("call {call_id} answer omitted accountId, expected {expected}"),
            },
            write,
            &ctx,
        ),
        crate::Error::IdNotFound(id) => convert_id_not_found(id, ctx),
        crate::Error::IdUnanswered { id, context } => {
            if context.write {
                set_id_unanswered(context.method, &id, ctx, context.guarded)
            } else {
                get_id_unanswered(context.method, &id, ctx)
            }
        }
        crate::Error::IdContradicted { id, context, lanes } => {
            let detail = format!(
                "submitted {} id {id} was answered as {lanes} in one response",
                context.method
            );
            if context.write {
                set_id_uncertain(detail, ctx, context.guarded)
            } else {
                get_id_uncertain(detail, ctx)
            }
        }
        crate::Error::UnsupportedFlagOperation(reason) => unsupported_error(
            ctx.operation,
            ctx.scope,
            bifrost_types::UnsupportedReason::FlagOperation,
            reason,
        ),
        crate::Error::NotParsable(_) => build(
            PrimaryCause::Protocol {
                kind: ProtocolErrorKind::ParseFailed,
                wire: WireCause::MalformedResponse {
                    protocol: Protocol::Jmap,
                    detail: Some(DiagnosticText::support_only("unparseable JMAP response")),
                },
            },
            &ctx,
        )
        .try_build()
        .expect("valid account error classification"),
        crate::Error::InvalidUrl(_) => build(
            PrimaryCause::Request(RequestCause::InvalidArgument {
                field: Some("url"),
                message: Some(DiagnosticText::support_only("invalid JMAP URL")),
            }),
            &ctx,
        )
        .try_build()
        .expect("valid account error classification"),
        // The server's own session object published a URL that cannot be
        // used. The same lane as `MalformedCapability` below: the provider
        // described itself wrongly, and a reopen re-reads the same session,
        // so it is a terminal contract violation naming the property - not
        // the caller's `Request(Malformed)` it was once filed under.
        crate::Error::MalformedSessionUrl {
            property,
            detail: _,
        } => build(
            PrimaryCause::Protocol {
                kind: ProtocolErrorKind::ContractViolation,
                wire: WireCause::MalformedResponse {
                    protocol: Protocol::Jmap,
                    detail: Some(DiagnosticText::support_only(format!(
                        "session property {property} is not a usable URL"
                    ))),
                },
            },
            &ctx,
        )
        .try_build()
        .expect("valid account error classification"),
        // The server advertised the capability and then sent an object
        // that is not one. Nothing about this session changes on a reopen,
        // so it takes the contract-violation lane rather than the
        // `CapabilityChanged -> RestartAccount` reopen loop an ABSENT
        // capability takes, and the URI rides in the diagnostic.
        crate::Error::MalformedCapability { capability } => build(
            PrimaryCause::Protocol {
                kind: ProtocolErrorKind::ContractViolation,
                wire: WireCause::MalformedResponse {
                    protocol: Protocol::Jmap,
                    detail: Some(DiagnosticText::support_only(format!(
                        "JMAP capability object {capability} is present but not parseable"
                    ))),
                },
            },
            &ctx,
        )
        .try_build()
        .expect("valid account error classification"),
        // The session names no primary account for the capability the
        // request needs, so nothing was sent: a local refusal because the
        // server offers no account for that capability, which is
        // `Unsupported(operation)` - terminal, like the `AuthLost` this
        // used to borrow, but without telling the operator to
        // re-authorize, which cannot add an account to the session. Not
        // `CapabilityChanged -> RestartAccount` either: that reopen loop
        // would re-run discovery against the same session forever.
        crate::Error::AccountCapability {
            account_id,
            capability,
        } => build(
            PrimaryCause::Request(RequestCause::Unsupported {
                operation: ctx.operation,
            }),
            &ctx,
        )
        .unsupported_reason(bifrost_types::UnsupportedReason::CapabilityUnavailable)
        .text(DiagnosticText::support_only(format!(
            "account {account_id} does not serve capability {capability}"
        )))
        .try_build()
        .expect("valid account error classification"),
        crate::Error::NoPrimaryAccount { capability } => build(
            PrimaryCause::Request(RequestCause::Unsupported {
                operation: ctx.operation,
            }),
            &ctx,
        )
        .unsupported_reason(bifrost_types::UnsupportedReason::CapabilityUnavailable)
        .text(DiagnosticText::support_only(format!(
            "session lists no primary account for capability {capability}"
        )))
        .try_build()
        .expect("valid account error classification"),
        #[cfg(feature = "websockets")]
        crate::Error::WebSocketHandshake(err) => websocket_handshake_error(err, ctx),
        #[cfg(feature = "websockets")]
        crate::Error::WebSocketRuntime(err) => {
            websocket_runtime_error(websocket_error_label(&err), ctx)
        }
        #[cfg(feature = "websockets")]
        crate::Error::WebSocketSend(err) => websocket_send_error(&err, ctx),
        #[cfg(feature = "websockets")]
        crate::Error::WebSocketClosed => websocket_runtime_error("WebSocket stream closed", ctx),
        #[cfg(feature = "websockets")]
        crate::Error::WebSocketNotConnected => build(
            PrimaryCause::Request(RequestCause::Unsupported {
                operation: ctx.operation,
            }),
            &ctx,
        )
        .try_build()
        .expect("valid account error classification"),
        #[cfg(feature = "websockets")]
        crate::Error::WebSocketSetup(setup) => match setup {
            crate::WebSocketSetupError::Tls(message) => build(
                PrimaryCause::Transport(TransportCause::new(
                    TransportErrorKind::Tls,
                    Some(DiagnosticText::support_only(message)),
                )),
                &ctx,
            )
            .push_cause(Cause::Attempt(AttemptCause::new(TransmissionState::Unsent)))
            .try_build()
            .expect("valid account error classification"),
            crate::WebSocketSetupError::InvalidHeader(_) => build(
                PrimaryCause::Request(RequestCause::InvalidArgument {
                    field: Some("authorization"),
                    message: Some(DiagnosticText::support_only("invalid authorization header")),
                }),
                &ctx,
            )
            .try_build()
            .expect("valid account error classification"),
            crate::WebSocketSetupError::Subprotocol(_) => build(
                PrimaryCause::State(StateCause::CapabilityChanged { delta: None }),
                &ctx,
            )
            .text(DiagnosticText::support_only(
                "WebSocket subprotocol mismatch",
            ))
            .try_build()
            .expect("valid account error classification"),
        },
    }
}

/// True if `err` is a JMAP `stateMismatch` method-level error. Used by
/// the mutation pipeline to gate an `Email/set` retry after refreshing
/// the cached state. The predicate inspects only `MethodErrorType` -
/// it does not construct recovery advice.
#[must_use]
pub(crate) fn is_state_mismatch(err: &crate::Error) -> bool {
    matches!(
        err,
        crate::Error::Method(method)
            if matches!(method.error_type(), MethodErrorType::StateMismatch)
    )
}

/// Emit `SyncEvent::Terminated(AccountError)` for stream termination.
#[must_use]
pub(crate) fn terminated<T>(error: AccountError) -> SyncEvent<T> {
    SyncEvent::Terminated(error)
}

#[must_use]
pub(crate) fn terminated_from_jmap<T>(err: crate::Error, ctx: JmapErrorContext) -> SyncEvent<T> {
    terminated(into_account_error(err, ctx))
}

/// `Unsupported` for an operation that JMAP does not provide. Lets
/// stream call sites emit a Terminated event without constructing
/// `RecoveryClass` directly.
#[must_use]
// An Outlook user needs to distinguish unavailable submission, scheduling and
// shared-mailbox support without parsing provider or support prose.
pub(crate) fn unsupported_error(
    operation: AccountOperation,
    scope: Option<ErrorScope>,
    reason: bifrost_types::UnsupportedReason,
    message: impl Into<String>,
) -> AccountError {
    let mut builder = AccountError::unsupported(operation, Protocol::Jmap)
        .into_builder()
        .unsupported_reason(reason)
        .text(DiagnosticText::support_only(message));
    if let Some(scope) = scope {
        builder = builder.scope(scope);
    }
    builder
        .try_build()
        .expect("valid account error classification")
}

/// A search filter whose `In` containers name two different owning
/// accounts.
///
/// One `Email/query` carries one `accountId`, so this is not expressible;
/// running it as a cross-account union is a deliberate non-goal (no other
/// provider in the workspace offers one, so the shared trait cannot promise
/// it). Silently picking one owner would answer a different question than
/// the one asked.
#[must_use]
pub(crate) fn search_cross_account_filter(
    operation: AccountOperation,
    first_owner: Option<&str>,
    second_owner: Option<&str>,
) -> AccountError {
    let first = super::foreign::owner_label(first_owner);
    let second = super::foreign::owner_label(second_owner);
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::InvalidArgument {
        field: Some("filter.in"),
        message: Some(DiagnosticText::support_only(format!(
            "search filter names containers in accounts {first} and {second}; \
                 one Email/query cannot span two accounts"
        ))),
    }))
    .context(ERROR_CONTEXT)
    .operation(operation)
    .try_build()
    .expect("valid account error classification")
}

/// A search page cursor minted against one account, replayed with a filter
/// that routes to another.
///
/// The cursor is a bare position into one account's `Email/query` result
/// order, so honouring it across accounts would page account B by account
/// A's offsets: duplicates and skips with no signal.
#[must_use]
pub(crate) fn search_cursor_account_mismatch(
    operation: AccountOperation,
    cursor_owner: Option<&str>,
    filter_owner: Option<&str>,
) -> AccountError {
    let cursor_owner = super::foreign::owner_label(cursor_owner);
    let filter_owner = super::foreign::owner_label(filter_owner);
    AccountError::invalid_page_cursor(
        operation,
        Protocol::Jmap,
        format!(
            "search page cursor belongs to account {cursor_owner}, but this filter routes to account {filter_owner}"
        ),
    )
}

/// The `Email/query` result set moved between the page that minted the
/// search cursor and the page that presented it (`queryState` changed).
///
/// The cursor is a position into a server-recomputed order, so continuing
/// against a moved order silently duplicates and skips results.
///
/// This is a `ConcurrencyConflict` -> `Retry(AfterStateRefresh)`, which is
/// precisely the shape of the event: the caller's state (the page cursor)
/// is stale, refreshing it means running the search again from the first
/// page, and the retry then succeeds. The two neighbouring lanes are both
/// wrong. `SyncState(CursorInvalid)` is reserved for an ENGINE cursor
/// scope (its state cause requires a `CursorScope`), and a search page cursor never enters
/// the cursor envelope, so there is no scope to restart. `Request(Malformed)`
/// derives `ClientBug`, and a single delivered message advancing
/// `queryState` is not the caller's bug and must not be reported as
/// permanently unfixable.
#[must_use]
pub(crate) fn search_result_set_superseded(operation: AccountOperation) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::State(
        bifrost_types::StateCause::ConcurrencyConflict,
    ))
    .context(ERROR_CONTEXT)
    .operation(operation)
    .text(DiagnosticText::support_only(
        "search result set changed between pages \
         (Email/query queryState moved); repeat the search",
    ))
    .try_build()
    .expect("valid account error classification")
}

/// A caller operand that cannot safely form a JMAP request.
#[must_use]
pub(crate) fn request_malformed(operation: AccountOperation, detail: &'static str) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
        detail: DiagnosticText::support_only(detail),
    }))
    .context(ERROR_CONTEXT)
    .operation(operation)
    .try_build()
    .expect("valid account error classification")
}

/// A send-as mailbox id that was not present in the successfully seeded
/// foreign-account routing table. Consumers receive these ids from foreign
/// membership ownership, so an unknown id is a malformed request.
#[must_use]
pub(crate) fn send_as_unknown_account(mailbox: &bifrost_types::PrincipalId) -> AccountError {
    bifrost_types::compose::classify_send_as_rejection(
        true,
        Protocol::Jmap,
        DiagnosticText::support_only(format!("unknown foreign submission account {}", mailbox.0)),
    )
}

/// The public subscribe request carried no scopes to account for.
#[must_use]
pub(crate) fn empty_push_scopes() -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::InvalidArgument {
        field: Some("push_subscribe.scopes"),
        message: Some(DiagnosticText::support_only(
            "push subscribe requires at least one cursor scope",
        )),
    }))
    .context(ERROR_CONTEXT)
    .operation(AccountOperation::PushSubscribe)
    .try_build()
    .expect("valid account error classification")
}

/// A mutation whose message and whose destination mailbox belong to
/// different JMAP accounts.
///
/// `Email/set` addresses exactly one `accountId` and JMAP ids are
/// account-scoped, so no single request can express "move this shared-account
/// message into my primary Inbox". Sending it anyway is worse than an error:
/// the destination id is interpreted in the ROUTED account's namespace, so if
/// that account holds a mailbox with the same id the move succeeds against
/// the wrong container and the caller is never told. Reject before the wire.
///
/// Classified `Request(Malformed)` (a caller-side request-shape fault routing
/// to `ClientBug`) rather than `Unsupported`, which would wrongly imply the
/// protocol has no move at all. Mirrors bifrost-graph's cross-mailbox
/// `bulk_move` rejection.
#[must_use]
pub(crate) fn cross_account_destination(
    operation: AccountOperation,
    target_id: &str,
    target_owner: Option<&str>,
    destination_id: &str,
    destination_owner: Option<&str>,
) -> AccountError {
    let target_owner = super::foreign::owner_label(target_owner);
    let destination_owner = super::foreign::owner_label(destination_owner);
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::InvalidArgument {
        field: Some("destination"),
        message: Some(DiagnosticText::support_only(format!(
            "mailbox {destination_id} belongs to account {destination_owner}, \
                 but object {target_id} belongs to account {target_owner}; \
                 one Email/set cannot span two accounts"
        ))),
    }))
    .context(ERROR_CONTEXT)
    .operation(operation)
    .scope(ErrorScope::Message {
        id: (target_id.to_string()).into(),
    })
    .try_build()
    .expect("valid account error classification")
}

/// A contact or event move whose object and destination container belong to
/// different JMAP accounts. `ContactCard/set` and `CalendarEvent/set` address
/// one accountId, so stripping both qualifiers would file the object into the
/// routed account's same-id container. Same classification and reasoning as
/// [`cross_account_destination`].
#[must_use]
pub(crate) fn pim_cross_account_move(
    operation: AccountOperation,
    scope: ErrorScope,
    object_owner: Option<&str>,
    destination_id: &str,
    destination_owner: Option<&str>,
) -> AccountError {
    let object_owner = super::foreign::owner_label(object_owner);
    let destination_owner = super::foreign::owner_label(destination_owner);
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::InvalidArgument {
        field: Some("destination"),
        message: Some(DiagnosticText::support_only(format!(
            "collection {destination_id} belongs to account {destination_owner}, \
                 but the object belongs to account {object_owner}; \
                 one set call cannot span two accounts"
        ))),
    }))
    .context(ERROR_CONTEXT)
    .operation(operation)
    .scope(scope)
    .try_build()
    .expect("valid account error classification")
}

/// A contact, event, address book or calendar id with no usable route in
/// this session; see [`no_route`].
#[must_use]
pub(crate) fn pim_departed(
    operation: AccountOperation,
    what: ResourceKind,
    id: &str,
    scope: ErrorScope,
) -> AccountError {
    no_route(operation, what, id, scope)
}

/// An id this session has no usable route to: its account is not in the
/// session with the needed capability (a revoked share, a withdrawn family),
/// or it names no account at all (an id minted before every JMAP id carried
/// its owner). To an Outlook user the item is gone from here: a scoped
/// `NotFound`, answered locally (`AbsenceEvidence::Local`), never by sending
/// the id to some other account where a same-id object could answer. Local
/// evidence is not server-confirmed absence, so no mutation lane reads it
/// as a vanished target to skip.
#[must_use]
pub(crate) fn no_route(
    operation: AccountOperation,
    what: ResourceKind,
    id: &str,
    scope: ErrorScope,
) -> AccountError {
    local_not_found(operation, what, id, scope)
}

/// [`no_route`] for an id with no error scope of its own: a blob (reported
/// against the message content it belongs to) or an identity.
#[must_use]
pub(crate) fn no_route_unscoped(
    operation: AccountOperation,
    what: ResourceKind,
    id: &str,
) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::NotFound {
        what,
        id: Some(id.to_string()),
        evidence: AbsenceEvidence::Local,
    }))
    .context(ERROR_CONTEXT)
    .operation(operation)
    .try_build()
    .expect("valid account error classification")
}

/// A scoped `NotFound` this client concluded itself (`AbsenceEvidence::Local`)
/// rather than one the server answered: a departed share, or a patched
/// occurrence its returned series no longer holds.
#[must_use]
pub(crate) fn local_not_found(
    operation: AccountOperation,
    what: ResourceKind,
    id: &str,
    scope: ErrorScope,
) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::NotFound {
        what,
        id: Some(id.to_string()),
        evidence: AbsenceEvidence::Local,
    }))
    .context(ERROR_CONTEXT)
    .operation(operation)
    .scope(scope)
    .try_build()
    .expect("valid account error classification")
}

/// The method-level answer that says a share is gone: the account no
/// longer exists for this user, or access to it was withdrawn. Only these
/// let a union listing omit a share; any other failure fails the listing,
/// because an omitted collection reads to the consumer as a deletion.
#[must_use]
#[cfg_attr(
    not(any(feature = "contacts", feature = "calendars")),
    allow(
        dead_code,
        reason = "only the PIM collection listings read share revocation"
    )
)]
pub(crate) fn is_share_revoked(err: &crate::Error) -> bool {
    matches!(
        err,
        crate::Error::Method(method)
            if matches!(
                method.error_type(),
                MethodErrorType::AccountNotFound | MethodErrorType::Forbidden
            )
    )
}

/// Convenience for stream call sites that need to emit a
/// `SyncEvent::Terminated(Unsupported(op))`. Callers pass the
/// operation the stream is performing; the helper previously
/// hard-coded `AccountOperation::Discover` for every caller,
/// which mis-classified inventory / hydrate / blob-range streams
/// and produced consumer-visible "discovery unsupported" copy for
/// operations that have nothing to do with discovery.
#[must_use]
pub(crate) fn terminated_unsupported<T>(
    operation: AccountOperation,
    scope: Option<ErrorScope>,
    reason: bifrost_types::UnsupportedReason,
    message: impl Into<String>,
) -> SyncEvent<T> {
    terminated(unsupported_error(operation, scope, reason, message))
}

/// Stream-side variant for protocol-shape failures that are
/// `Protocol(ContractViolation)`, not `Unsupported`. Pagination
/// overflows, response-shape mismatches, and similar producer-side
/// limits that the protocol cannot represent in a request live here.
/// `Discover`-coded `Unsupported` was the wrong consumer-facing
/// classification - the server is not refusing the operation; the
/// library cannot encode the request shape.
///
/// The crate's one correct terminator for a response the library cannot
/// encode: the change walks' forward-progress guards reach for it, and the
/// next stream that meets such a response should too rather than re-deriving
/// the classification - which is exactly how `Discover`-coded `Unsupported`
/// got onto inventory in the first place.
#[must_use]
pub(crate) fn terminated_contract_violation<T>(
    operation: AccountOperation,
    scope: Option<ErrorScope>,
    message: impl Into<String>,
) -> SyncEvent<T> {
    terminated(contract_violation(operation, scope, message))
}

/// The bare `AccountError` behind `terminated_contract_violation`, for
/// the streams that carry their own terminal envelope rather than
/// `SyncEvent::Terminated` - `ScopeLifecycleEvent::Terminated` is the
/// current one. The classification must not fork per envelope.
#[must_use]
pub(crate) fn contract_violation(
    operation: AccountOperation,
    scope: Option<ErrorScope>,
    message: impl Into<String>,
) -> AccountError {
    let mut builder = AccountErrorBuilder::new(PrimaryCause::Protocol {
        kind: ProtocolErrorKind::ContractViolation,
        wire: WireCause::MalformedResponse {
            protocol: Protocol::Jmap,
            detail: Some(DiagnosticText::support_only(message)),
        },
    })
    .context(ERROR_CONTEXT)
    .operation(operation);
    if let Some(scope) = scope {
        builder = builder.scope(scope);
    }
    builder
        .try_build()
        .expect("valid account error classification")
}

/// Convert a JMAP `SetError` to an `AccountError`. When `item_scope`
/// is present, the resource-bearing classifications (NotFound,
/// PermissionDenied) derive their resource from it.
#[must_use]
pub(crate) fn set_error_to_account_error(
    set_error: SetError<String>,
    ctx: JmapErrorContext,
    item_scope: Option<ErrorScope>,
) -> AccountError {
    let context_scope = ctx.scope();
    let scope_for_resource = item_scope.as_ref().or(context_scope.as_ref());
    let error_type = set_error.error_type().clone();
    let primary = match error_type {
        SetErrorType::Forbidden
        | SetErrorType::ForbiddenFrom
        | SetErrorType::ForbiddenMailFrom
        | SetErrorType::ForbiddenToSend => PrimaryCause::Access(AccessCause::PermissionDenied {
            resource: scope_for_resource.and_then(ErrorScope::resource),
        }),
        SetErrorType::OverQuota => PrimaryCause::Server(ServerCause::QuotaExhausted {
            throttle: Default::default(),
            retry_hint: None,
        }),
        SetErrorType::RateLimit => PrimaryCause::Server(ServerCause::RateLimited {
            throttle: Default::default(),
            retry_hint: None,
        }),
        // `blobNotFound` names a missing INPUT (an expired upload, an
        // attachment or import blob), not the object being written: RFC 8621
        // returns it when a referenced blobId does not exist. The write is a
        // valid request the server cannot carry out without that content, so
        // the caller decides (re-attach, re-upload); an Outlook user must not
        // be told the message was deleted because an attachment upload expired.
        SetErrorType::BlobNotFound => PrimaryCause::Request(RequestCause::PreconditionFailed {
            detail: DiagnosticText::support_only(
                "JMAP set referenced a blob the server does not hold",
            ),
        }),
        SetErrorType::NotFound => {
            if let Some(resource) = scope_for_resource.and_then(ErrorScope::resource) {
                let id = scope_for_resource
                    .and_then(ErrorScope::object_id)
                    .map(str::to_owned);
                PrimaryCause::Request(RequestCause::NotFound {
                    what: resource,
                    id,
                    evidence: AbsenceEvidence::Unqualified,
                })
            } else {
                // Without a resource identity, the wire signal cannot name a
                // missing target. Preserve it as an unknown protocol failure.
                PrimaryCause::Protocol {
                    kind: ProtocolErrorKind::Unknown,
                    wire: WireCause::Jmap(JmapMethod::NotFound),
                }
            }
        }
        SetErrorType::AlreadyExists => PrimaryCause::State(StateCause::ConcurrencyConflict),
        SetErrorType::TooLarge
        | SetErrorType::TooManyKeywords
        | SetErrorType::TooManyMailboxes
        | SetErrorType::TooManyRecipients => PrimaryCause::Request(RequestCause::PayloadTooLarge {
            detail: DiagnosticText::support_only("JMAP set request refused"),
        }),
        SetErrorType::InvalidPatch
        | SetErrorType::InvalidProperties
        | SetErrorType::InvalidEmail
        | SetErrorType::InvalidRecipients
        | SetErrorType::NoRecipients
        | SetErrorType::InvalidScript => PrimaryCause::Request(RequestCause::Malformed {
            detail: DiagnosticText::support_only("JMAP set request refused"),
        }),
        // Valid requests refused because of target state need a caller decision.
        // Repeating the write or blaming the provider would not help the user.
        SetErrorType::WillDestroy
        | SetErrorType::Singleton
        | SetErrorType::ScriptIsActive
        | SetErrorType::CannotUnsend
        | SetErrorType::MailboxHasChild
        | SetErrorType::MailboxHasEmail => {
            PrimaryCause::Request(RequestCause::PreconditionFailed {
                detail: DiagnosticText::support_only("JMAP set request refused"),
            })
        }
        SetErrorType::Other(code) => PrimaryCause::Protocol {
            kind: ProtocolErrorKind::Unknown,
            wire: WireCause::Jmap(JmapMethod::Unknown { code }),
        },
    };

    let mut builder = build_with(&ctx, primary)
        // Set errors are returned in a successful JMAP response, which
        // already crossed the side-effect boundary.
        .push_cause(Cause::Attempt(AttemptCause::new(
            TransmissionState::Acknowledged,
        )));
    // Preserve the server's typed refusal alongside the request classification.
    let primary_was_wire = matches!(set_error.error_type(), SetErrorType::Other(_));
    if !primary_was_wire
        && let Some(wire) = set_error_type_to_jmap_method(set_error.error_type().clone())
    {
        builder = builder.push_cause(Cause::Wire(WireCause::Jmap(wire)));
    }
    // Typed refusal evidence survives; descriptions may echo credentials.
    if matches!(set_error.error_type(), &SetErrorType::RateLimit) {
        builder = builder.with_throttle(|throttle| throttle.scope = Some(ThrottleScope::Account));
    }
    if let Some(scope) = item_scope {
        builder = builder.scope(scope);
    }
    builder
        .try_build()
        .expect("valid account error classification")
}

/// The typed native signal retained as forensic evidence for each known code.
///
/// Every known type lands on its own same-spelled variant, so the support
/// export's `native_code` is the code the server sent. The primary
/// classification may collapse several types (the forbidden family all mean
/// `PermissionDenied`), but the evidence must not: an admin has to tell a
/// sender-identity refusal (`forbiddenFrom`, `forbiddenMailFrom`) or a
/// sending-right refusal (`forbiddenToSend`) from a plain `forbidden`.
fn set_error_type_to_jmap_method(error_type: SetErrorType) -> Option<JmapMethod> {
    match error_type {
        SetErrorType::Forbidden => Some(JmapMethod::Forbidden),
        SetErrorType::ForbiddenFrom => Some(JmapMethod::ForbiddenFrom),
        SetErrorType::ForbiddenMailFrom => Some(JmapMethod::ForbiddenMailFrom),
        SetErrorType::ForbiddenToSend => Some(JmapMethod::ForbiddenToSend),
        SetErrorType::OverQuota => Some(JmapMethod::OverQuota),
        SetErrorType::RateLimit => Some(JmapMethod::RateLimit),
        SetErrorType::NotFound => Some(JmapMethod::NotFound),
        SetErrorType::BlobNotFound => Some(JmapMethod::BlobNotFound),
        SetErrorType::AlreadyExists => Some(JmapMethod::AlreadyExists),
        SetErrorType::TooLarge => Some(JmapMethod::TooLarge),
        SetErrorType::TooManyKeywords => Some(JmapMethod::TooManyKeywords),
        SetErrorType::TooManyMailboxes => Some(JmapMethod::TooManyMailboxes),
        SetErrorType::TooManyRecipients => Some(JmapMethod::TooManyRecipients),
        SetErrorType::InvalidPatch => Some(JmapMethod::InvalidPatch),
        SetErrorType::InvalidProperties => Some(JmapMethod::InvalidProperties),
        SetErrorType::InvalidEmail => Some(JmapMethod::InvalidEmail),
        SetErrorType::InvalidRecipients => Some(JmapMethod::InvalidRecipients),
        SetErrorType::InvalidScript => Some(JmapMethod::InvalidScript),
        SetErrorType::NoRecipients => Some(JmapMethod::NoRecipients),
        SetErrorType::WillDestroy => Some(JmapMethod::WillDestroy),
        SetErrorType::Singleton => Some(JmapMethod::Singleton),
        SetErrorType::ScriptIsActive => Some(JmapMethod::ScriptIsActive),
        SetErrorType::CannotUnsend => Some(JmapMethod::CannotUnsend),
        SetErrorType::MailboxHasChild => Some(JmapMethod::MailboxHasChild),
        SetErrorType::MailboxHasEmail => Some(JmapMethod::MailboxHasEmail),
        // Unknown codes already carry their wire spelling in the primary cause.
        SetErrorType::Other(_) => None,
    }
}

/// A `Folder` scope that parses as a foreign (shared/delegate) mailbox
/// but whose account is no longer registered (the share/delegation
/// disappeared from the session since the cursor was seeded). The scope
/// can no longer route to a real account handle, and falling back to the
/// primary account would conflate the foreign mailbox id with a primary
/// one. Classify as `SyncState(ScopeRevoked)` scoped to the cursor so the
/// engine quarantines just this scope (`Engine(DisableScope)`) rather
/// than misrouting it to the primary mailbox or escalating account-wide.
#[must_use]
pub(crate) fn unregistered_foreign_scope(
    scope: CursorScope,
    operation: AccountOperation,
) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::State(StateCause::ScopeRevoked {
        scope: scope.clone(),
    }))
    .context(ERROR_CONTEXT)
    .operation(operation)
    .scope(ErrorScope::Cursor(scope))
    .text(DiagnosticText::support_only(
        "foreign account for this mailbox scope is no longer registered in the session",
    ))
    .try_build()
    .expect("valid account error classification")
}

/// Map a per-scope failure for a foreign (shared/delegate) account
/// mailbox. When the scope belongs to a shared account (`owner.is_some()`)
/// and the failure classifies as permission-denied (the class that would
/// otherwise derive terminal `NoPermission` - JMAP `forbidden`),
/// quarantine just this foreign scope via `ScopeRevoked` instead of
/// escalating account-wide. A primary scope (`owner == None`), or any
/// non-permission failure, flows through the unchanged `into_account_error`
/// path - a primary-account permission loss is a genuine account-level
/// signal.
#[must_use]
pub(crate) fn shared_scope_error(
    err: crate::Error,
    scope: &CursorScope,
    owner: Option<&bifrost_types::PrincipalId>,
    ctx: JmapErrorContext,
) -> AccountError {
    into_account_error(err, ctx).revoke_foreign_scope(scope.clone(), owner)
}

// ---- local account errors ---------------------------------------------

/// Session document does not advertise the `urn:ietf:params:jmap:core`
/// capability at all. This is a server-side capability change relative
/// to whatever the session previously claimed: the engine must reopen.
fn missing_core_capability() -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::State(StateCause::CapabilityChanged {
        delta: None,
    }))
    .context(ERROR_CONTEXT)
    .operation(AccountOperation::Discover)
    .text(DiagnosticText::support_only(
        "JMAP session does not advertise the core capability",
    ))
    .try_build()
    .expect("valid account error classification")
}

/// A method response named a different session state. Account construction
/// derives routing, limits, and capabilities from the old session, so the
/// only safe consumer action is to reopen against a freshly fetched session.
pub(super) fn session_state_changed() -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::State(StateCause::CapabilityChanged {
        delta: None,
    }))
    .context(ERROR_CONTEXT)
    .operation(AccountOperation::ScopeLifecycle)
    .text(DiagnosticText::support_only(
        "JMAP response sessionState diverged from the open session",
    ))
    .try_build()
    .expect("valid account error classification")
}

/// Server advertises the core capability but omits a required field or gives
/// zero for one of the request limits this account requires to be positive.
/// That is a `Protocol(ContractViolation)`: the server claimed conformance
/// and then withheld required information or advertised an unusable limit.
/// Zero is valid for `maxSizeUpload` and the concurrency limits because they
/// are `UnsignedInt`; an omitted `maxSizeUpload` takes the same error lane.
/// It is not a capability change.
fn unusable_core_limits() -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Protocol {
        kind: ProtocolErrorKind::ContractViolation,
        wire: WireCause::MalformedResponse {
            protocol: Protocol::Jmap,
            detail: Some(DiagnosticText::support_only(
                "JMAP core capability omits required fields or advertises unusable limits",
            )),
        },
    })
    .context(ERROR_CONTEXT)
    .operation(AccountOperation::Discover)
    .try_build()
    .expect("valid account error classification")
}

/// The `urn:ietf:params:jmap:core` block is PRESENT but does not parse as
/// the RFC 8620 §2 core object (`"maxCallsInRequest": "16"` as a string is
/// the canonical shape). The server advertised the capability and then
/// described it wrongly, so this is the same `Protocol(ContractViolation)`
/// lane as a zero-valued limit, and deliberately NOT the
/// `SyncState(CapabilityChanged)` lane an absent block takes: nothing about
/// this session changes on a reopen, so classifying it as a capability
/// change would buy an endless reopen loop.
fn malformed_core_capability() -> AccountError {
    malformed_required_capability(
        <crate::core::capability::Core as crate::core::capability::Capability>::URI,
    )
}

/// A capability block the account DEPENDS on is present but does not
/// parse. Same lane and same reasoning as the core block: the server
/// advertised the capability and then described it wrongly, so a reopen
/// buys nothing and the honest classification is a contract violation.
/// The URI is named in the diagnostic - "some capability is malformed" is
/// not an actionable report when a session advertises a dozen.
pub(super) fn malformed_required_capability(uri: &str) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Protocol {
        kind: ProtocolErrorKind::ContractViolation,
        wire: WireCause::MalformedResponse {
            protocol: Protocol::Jmap,
            detail: Some(DiagnosticText::support_only(format!(
                "JMAP capability object {uri} is present but not parseable"
            ))),
        },
    })
    .context(ERROR_CONTEXT)
    .operation(AccountOperation::Discover)
    .try_build()
    .expect("valid account error classification")
}

pub(super) fn core_limits_error(error: crate::core::session::CoreLimitsError) -> AccountError {
    match error {
        crate::core::session::CoreLimitsError::Absent => missing_core_capability(),
        crate::core::session::CoreLimitsError::Malformed => malformed_core_capability(),
        crate::core::session::CoreLimitsError::Unusable => unusable_core_limits(),
    }
}

pub(super) fn finish_partial(error: AccountError, record: PartialCommitBuilder) -> AccountError {
    error
        .into_builder()
        .partial_commit(record)
        .try_build()
        .expect("valid JMAP partial commitment")
}

/// A shared mailbox whose `Mailbox/get` answered without `myRights`.
///
/// RFC 8621 s2 makes `myRights` a server-set Mailbox property, and
/// `fetch_mailboxes` asks for it by name, so an answer that omits it is
/// a missing field rather than a protocol that has no rights notion. It
/// matters only on a SHARE: `Container::rights` gates submit and the
/// read-only-share distinction, and `None` there is indistinguishable
/// from a personal mailbox where rights are not consulted. Reported as
/// a degradation, not a failure - the container is still listed, since
/// a share with unknown rights is far more useful than a share missing
/// from the sidebar.
pub(super) fn missing_shared_rights(container_id: &str, op: AccountOperation) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Protocol {
        kind: ProtocolErrorKind::MissingField,
        wire: WireCause::MalformedResponse {
            protocol: Protocol::Jmap,
            detail: Some(DiagnosticText::support_only(format!(
                "shared Mailbox/get answered without myRights: {container_id}"
            ))),
        },
    })
    .context(ERROR_CONTEXT)
    .operation(op)
    .try_build()
    .expect("valid account error classification")
}

pub(super) fn invalid_attachment_handle(op: AccountOperation) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
        detail: DiagnosticText::support_only(
            "JMAP attachment handle has no source account; upload it again before sending",
        ),
    }))
    .context(ERROR_CONTEXT)
    .operation(op)
    .try_build()
    .expect("valid attachment handle classification")
}

/// A scheduled JMAP send needs a concrete mailFrom and recipients to carry
/// the hold parameter. A caller-selected Identity can supply mailFrom when
/// `from` is absent; without either, JMAP defines no default identity to use.
/// Maps to `Request(Malformed)`.
pub(super) fn scheduled_requires_envelope(operation: AccountOperation) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
            detail: DiagnosticText::user_safe(
                "Scheduled send requires a from address or selected identity and at least one recipient.",
            ),
        }),
    )
    .context(ERROR_CONTEXT)
    .operation(operation)
    .try_build()
    .expect("valid account error classification")
}

pub(super) fn reschedule_missing_field(detail: &'static str) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Protocol {
        kind: ProtocolErrorKind::MissingField,
        wire: WireCause::MalformedResponse {
            protocol: Protocol::Jmap,
            detail: Some(DiagnosticText::support_only(detail)),
        },
    })
    .context(ERROR_CONTEXT)
    .operation(AccountOperation::RescheduleSend)
    .try_build()
    .expect("valid account error classification")
}

/// The reschedule preflight could not find what it must replay. `scope`
/// says which object vanished: `Submission` for the scheduled send itself
/// (gone, already sent, or canceled by a concurrent reschedule), `Message`
/// for its linked Email. The kind stays `NotFound(Message)` because to the
/// user a scheduled send is a message, as on every other provider.
///
/// Only the linked Email's own `notFound` is evidence that a message is
/// gone. A missing, sent or canceled submission says nothing about the
/// Email (RFC 8621 keeps the two lifetimes apart: a losing concurrent
/// reschedule finds its old submission canceled while the Email and the
/// replacement live on), so those are `Local`: the client reads the
/// submission answer as "this scheduled send is gone", and no consumer may
/// settle a message's absence on it. The scope says which object it was.
pub(super) fn reschedule_not_found(scope: ErrorScope) -> AccountError {
    // Every caller scopes this to the submission: a schedule that is gone,
    // sent or withdrawn. A missing linked Email is not a vanished schedule
    // (it is refused as unsupported by the preflight), so no absence here
    // speaks for an Email.
    let id = scope.object_id().map(ToOwned::to_owned);
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::NotFound {
        what: ResourceKind::Message,
        id,
        evidence: AbsenceEvidence::Local,
    }))
    .scope(scope)
    .context(ERROR_CONTEXT)
    .operation(AccountOperation::RescheduleSend)
    .try_build()
    .expect("valid account error classification")
}

/// A reschedule canceled its submission and then found the same Email held
/// by another pending or final submission (a concurrent send of it), so it
/// created no replacement: `Request(PreconditionFailed)`, terminal, since
/// repeating the reschedule cannot help. An enterprise user is told the
/// scheduled send was replaced by another send of the same message, which is
/// queued or already went out, not that it vanished; the caller's partial
/// record carries the committed cancel.
pub(super) fn reschedule_rival_submitted(scope: ErrorScope) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::PreconditionFailed {
        detail: DiagnosticText::user_safe(
            "The scheduled send was canceled, and the message has meanwhile been sent or \
             scheduled by another send of it, so it was not rescheduled.",
        ),
    }))
    .scope(scope)
    .context(ERROR_CONTEXT)
    .operation(AccountOperation::RescheduleSend)
    .try_build()
    .expect("valid account error classification")
}

pub(super) fn reschedule_intent_conflict(scope: ErrorScope, withdrawn: bool) -> AccountError {
    let text = if withdrawn {
        "The original send was canceled, but the message could not be claimed for rescheduling."
    } else {
        "Another operation is recorded on this scheduled message. Its send time was not changed."
    };
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::PreconditionFailed {
        detail: DiagnosticText::user_safe(text),
    }))
    .scope(scope)
    .context(ERROR_CONTEXT)
    .operation(AccountOperation::RescheduleSend)
    .try_build()
    .expect("valid reschedule intent conflict")
}

/// The per-id answer to an `undoStatus: canceled` update of one scheduled
/// submission, on `cancel_scheduled_send` and the cancel leg of
/// `reschedule_send`, scoped to that submission.
///
/// The two refusals a user reads differently stay apart. A `notFound` is a
/// schedule the server no longer holds: `NotFound(Message)` with `Local`
/// evidence, as [`reschedule_not_found`] reports it, because a gone
/// submission says nothing about its Email. A `cannotUnsend` is a schedule
/// the server holds but can no longer withdraw, typically one already
/// released: `Request(PreconditionFailed)`, terminal, since repeating the
/// cancel cannot help; an enterprise user is told it is too late to cancel,
/// not that the message vanished. Both keep the acknowledged attempt and
/// the server's code. Whole-request failures never come here: an HTTP 404
/// from an endpoint is no statement about the submission.
pub(super) fn withdraw_answer_error(
    operation: AccountOperation,
    scope: ErrorScope,
) -> impl Fn(crate::Error) -> AccountError + Send + 'static {
    move |error| match &error {
        crate::Error::Set(set) if set.error_type() == &SetErrorType::NotFound => {
            AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::NotFound {
                what: ResourceKind::Message,
                id: scope.object_id().map(ToOwned::to_owned),
                evidence: AbsenceEvidence::Local,
            }))
            .push_cause(Cause::Attempt(AttemptCause::new(
                TransmissionState::Acknowledged,
            )))
            .push_cause(Cause::Wire(WireCause::Jmap(JmapMethod::NotFound)))
            .scope(scope.clone())
            .context(ERROR_CONTEXT)
            .operation(operation)
            .try_build()
            .expect("valid account error classification")
        }
        _ => scoped_answer_error(operation, scope.clone())(error),
    }
}

/// Classify persisted change state before constructing a changes stream.
pub(super) fn change_cursor_error(
    error: super::state::JmapCursorError,
    scope: CursorScope,
) -> AccountError {
    let fault = match &error {
        super::state::JmapCursorError::DecodeFault(fault) => fault.clone(),
        // A readable scope disagreement restarts only that scope. Keep
        // this exhaustive so new faults cannot inherit that policy.
        super::state::JmapCursorError::ScopeMismatch => {
            bifrost_types::CursorDecodeFault::ScopeMismatch {
                scope: scope.clone(),
            }
        }
        super::state::JmapCursorError::UnsupportedScope
        | super::state::JmapCursorError::SchemaIncompatible => {
            bifrost_types::CursorDecodeFault::Malformed
        }
    };
    fault
        .builder(Protocol::Jmap, AccountOperation::SyncChanges)
        .scope(ErrorScope::Cursor(scope))
        .text(DiagnosticText::support_only(format!(
            "JMAP cursor decode: {error:?}"
        )))
        .try_build()
        .expect("valid account error classification")
}

/// A cursor payload this crate cannot honour: an older, retired, malformed or
/// out-of-range encoding.
///
/// Classified `Request(Malformed)` (recovery `ClientBug`, so the ENGINE takes
/// no action) with `RequestCause::InvalidArgument { field: Some("page_cursor") }`.
/// That field is the contract: a consumer seeing it restarts this paging walk
/// from page one, silently - an Outlook user whose saved search page went
/// stale after an upgrade expects the results to reload, not an error.
pub(super) fn page_cursor_error(operation: AccountOperation, message: String) -> AccountError {
    // Restart only this caller-owned walk. Invalid page state must never clear
    // an enterprise user's account-wide durable mail or sync checkpoints, which
    // is what `SyncState(SchemaIncompatible)` would have directed the engine to do.
    AccountError::invalid_page_cursor(operation, Protocol::Jmap, message)
}

pub(super) fn invalid_argument(
    operation: AccountOperation,
    field: &'static str,
    message: String,
) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::InvalidArgument {
        field: Some(field),
        message: Some(DiagnosticText::support_only(message)),
    }))
    .context(ERROR_CONTEXT)
    .operation(operation)
    .try_build()
    .expect("valid account error classification")
}

/// Classify a failed push-set frame for the consumer.
///
/// The frame is replay-safe, whatever the central table says about
/// `PushSubscribe`. That operation is non-idempotent because on webhook
/// providers a subscribe CREATES a server resource, and replaying it after
/// an in-flight drop can create a second one. A JMAP `WebSocketPushEnable`
/// or `WebSocketPushDisable` creates nothing: it carries the complete
/// desired data-type set for the connection, so applying it twice leaves
/// the same state as applying it once. Without the override an in-flight
/// sink failure derives `Reconcile(TransportDropAfterSend, [CheckTarget])`,
/// which asks the consumer to read back a target that does not exist.
///
/// `WebSocketNotConnected` never reaches here: both callers absorb it as a
/// deferred success.
pub(super) fn push_set_error(err: crate::Error) -> AccountError {
    into_account_error(err, JmapErrorContext::new(AccountOperation::PushSubscribe))
        .into_builder()
        .idempotency_override(true)
        .try_build()
        .expect("valid account error classification")
}

/// Shared local refusals retain their canonical types-owned classification.
pub(super) fn unsupported(operation: AccountOperation) -> AccountError {
    AccountError::unsupported(operation, Protocol::Jmap)
        .into_builder()
        .unsupported_reason(bifrost_types::UnsupportedReason::RequestShape)
        .try_build()
        .expect("valid unsupported request shape")
}

pub(super) fn account_closed(operation: AccountOperation) -> AccountError {
    AccountError::account_closed(operation, Protocol::Jmap)
}

/// Concurrent activity moved the state a caller-owned walk or read-modify-
/// write was built on: repeat it from a fresh read.
pub(super) fn concurrency_conflict(operation: AccountOperation, message: String) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::State(StateCause::ConcurrencyConflict))
        .context(ERROR_CONTEXT)
        .operation(operation)
        .text(DiagnosticText::support_only(message))
        .try_build()
        .expect("valid account error classification")
}

pub(super) fn eligibility_conflict(operation: AccountOperation, scope: ErrorScope) -> AccountError {
    concurrency_conflict(
        operation,
        "Email state changed during mutation eligibility reads".into(),
    )
    .into_builder()
    .scope(scope)
    .try_build()
    .expect("valid message-scoped concurrency conflict")
}

/// A missing anchor on an anchored caller-owned walk is ordinary concurrent
/// deletion. An Outlook user expects to repeat paging, not a provider defect.
/// Without an anchor, keep the protocol contract-violation classification.
#[cfg_attr(
    not(any(feature = "contacts", feature = "calendars")),
    allow(dead_code, reason = "only the PIM page walks page anchored")
)]
pub(super) fn page_call_error(
    error: crate::Error,
    operation: AccountOperation,
    anchored: bool,
    item: &str,
    method: &str,
    repeat: &str,
) -> AccountError {
    if anchored
        && matches!(&error, crate::Error::Method(error)
            if matches!(error.error_type(), MethodErrorType::AnchorNotFound))
    {
        return concurrency_conflict(
            operation,
            format!(
                "the {item} this page cursor resumes after was removed ({method} anchorNotFound); \
                 repeat the {repeat}"
            ),
        );
    }
    into_account_error(error, JmapErrorContext::new(operation))
}

pub(super) fn raw_message_not_found(id: &str) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::NotFound {
        what: ResourceKind::Message,
        id: Some(id.to_owned()),
        evidence: AbsenceEvidence::Unqualified,
    }))
    .operation(AccountOperation::OpenRawRfc822)
    .context(ERROR_CONTEXT)
    .try_build()
    .expect("valid account error classification")
}

/// `Email/get` returned the requested Email but without the `blobId` the
/// raw read asked for. RFC 8621 makes `blobId` a server-set property every
/// Email has, so this is a server fault, not a vanished message: the server
/// just showed the message exists, and an Outlook user must not be told it
/// was deleted.
pub(super) fn raw_message_missing_blob(id: &str) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Protocol {
        kind: ProtocolErrorKind::MissingField,
        wire: WireCause::MalformedResponse {
            protocol: Protocol::Jmap,
            detail: Some(DiagnosticText::support_only(
                "Email/get returned the requested Email without its blobId",
            )),
        },
    })
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::Acknowledged,
    )))
    .scope(ErrorScope::Message {
        id: id.to_owned().into(),
    })
    .operation(AccountOperation::OpenRawRfc822)
    .context(ERROR_CONTEXT)
    .try_build()
    .expect("valid account error classification")
}

pub(super) fn invalid_timestamp(operation: AccountOperation, message: String) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
        detail: DiagnosticText::user_safe(message),
    }))
    .context(ERROR_CONTEXT)
    .operation(operation)
    .try_build()
    .expect("valid timestamp refusal")
}

// ---- internal helpers --------------------------------------------------

pub(crate) fn internal_invariant(
    operation: AccountOperation,
    message: impl Into<String>,
) -> AccountError {
    let detail = DiagnosticText::support_only(message.into());
    let context = JmapErrorContext::new(operation);
    build(
        PrimaryCause::Internal(InternalCause::new(
            InternalErrorKind::InvariantViolated,
            Some(detail.clone()),
        )),
        &context,
    )
    .text(detail)
    .try_build()
    .expect("valid internal invariant error")
}

/// A local facility of this host failed (the entropy source, say): the
/// client's own runtime, terminal, never blamed on the network or the server.
pub(crate) fn internal_runtime_failure(
    operation: AccountOperation,
    message: impl Into<String>,
) -> AccountError {
    let detail = DiagnosticText::support_only(message.into());
    let context = JmapErrorContext::new(operation);
    build(
        PrimaryCause::Internal(InternalCause::new(
            InternalErrorKind::RuntimeFailure,
            Some(detail.clone()),
        )),
        &context,
    )
    .text(detail)
    .try_build()
    .expect("valid internal runtime failure")
}

fn build(primary: PrimaryCause, ctx: &JmapErrorContext) -> AccountErrorBuilder {
    build_with(ctx, primary)
}

fn build_with(ctx: &JmapErrorContext, primary: PrimaryCause) -> AccountErrorBuilder {
    let mut builder = AccountErrorBuilder::new(primary)
        .context(ERROR_CONTEXT)
        .operation(ctx.operation);
    if let Some(scope) = ctx.scope() {
        builder = builder.scope(scope);
    }
    builder
}

// Provenance is stamped where JSON is decoded, never inferred from operation
// context. An unreadable success may hide an accepted enterprise mail write.
// Reads also received an answer: removing acknowledgement would falsify the
// evidence. ParseFailed remains ProviderContractViolation under the shared
// classifier, not a retryable transport failure. Enterprise users should see
// the malformed server response rather than an automatic retry loop.
fn decode_error(
    error: serde_json::Error,
    call_id: Option<String>,
    ctx: &JmapErrorContext,
) -> AccountError {
    // Decoder prose can quote rejected values, including credentials.
    let mut detail = format!(
        "JMAP JSON decode failed at line {}, column {} ({:?})",
        error.line(),
        error.column(),
        error.classify()
    );
    if let Some(id) = call_id
        .as_deref()
        .and_then(bifrost_net::account_error::correlation_id)
    {
        detail.push_str(&format!("; call {id}"));
    }
    build(
        PrimaryCause::Protocol {
            kind: ProtocolErrorKind::ParseFailed,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Jmap,
                detail: Some(DiagnosticText::support_only(detail)),
            },
        },
        ctx,
    )
    .push_cause(Cause::Attempt(AttemptCause::unreadable_success()))
    .try_build()
    .expect("valid account error classification")
}

fn convert_transport(
    transport: crate::core::transport::TransportError,
    ctx: JmapErrorContext,
) -> AccountError {
    // Every transport error carries its provenance by construction: the net
    // error the wire produced, or a local failure. There is no
    // unknown-provenance case to guess a classification for.
    match transport.cause {
        crate::core::transport::TransportCause::Local(local) => {
            let kind = match local {
                crate::core::transport::LocalFailure::InvariantViolated => {
                    InternalErrorKind::InvariantViolated
                }
                crate::core::transport::LocalFailure::LimitExceeded => {
                    InternalErrorKind::LimitExceeded
                }
            };
            // Support needs the crate-authored reason to identify which guard
            // tripped. Keep attached source errors out of exported diagnostics.
            let detail = DiagnosticText::support_only(transport.message);
            build(
                PrimaryCause::Internal(InternalCause::new(kind, Some(detail.clone()))),
                &ctx,
            )
            .text(detail)
            .try_build()
            .expect("valid account error classification")
        }
        crate::core::transport::TransportCause::Net(net) => {
            let status_scope = match status_from_net(Some(&net)) {
                Some(status) => ctx.status_scope(status),
                None => ctx.scope(),
            };
            let diagnostic_scope = ctx.scope();
            let error = net_into_account_error(
                net,
                NetErrorContext {
                    provider: None,
                    protocol: Protocol::Jmap,
                    operation: ctx.operation,
                    scope: status_scope.clone(),
                },
                ctx.http_error_policy(),
            );
            // A status classified without its scope keeps that scope as
            // diagnostics; the primary cause is not touched.
            match diagnostic_scope {
                Some(scope) if status_scope.is_none() => error
                    .into_builder()
                    .scope(scope)
                    .try_build()
                    .expect("valid account error classification"),
                _ => error,
            }
        }
    }
}

fn convert_problem(
    details: ProblemDetails,
    transport: Option<crate::core::transport::TransportError>,
    ctx: JmapErrorContext,
) -> AccountError {
    let net_status = transport.as_ref().and_then(|t| status_from_net(t.net()));
    let status_u16 = net_status.or_else(|| details.status().and_then(|s| u16::try_from(s).ok()));
    let retry_hint = transport
        .as_ref()
        .and_then(|t| retry_after_from_net(t.net()));

    let status_policy = ctx.http_error_policy().status;
    let classify_http = |status| {
        bifrost_net::classify_status(
            status,
            ctx.status_scope(status).as_ref(),
            retry_hint,
            &status_policy,
        )
    };
    // A consistent JMAP problem can explain a generic bad request. Keep
    // specific wire recovery (including 429 and Retry-After) even when an
    // intermediary supplies a recognized JMAP problem type.
    let use_wire = net_status
        .filter(|&status| !matches!(status, 400 | 422) || !details.is_request_refusal(status));
    let primary = match (use_wire, details.error(), details.limit(), status_u16) {
        (Some(status), _, _, _) => classify_http(status),
        // Concurrent uploads and API requests both recover when in-flight work
        // finishes. An Outlook user expects a retry, not an input-error prompt.
        (
            None,
            ProblemType::JMAP(JMAPError::Limit),
            Some("maxConcurrentRequests" | "maxConcurrentUpload"),
            _,
        ) => PrimaryCause::Server(ServerCause::RateLimited {
            throttle: Default::default(),
            retry_hint,
        }),
        // An enterprise user expects an oversized attachment or request to
        // identify the input limit, not retry the same payload indefinitely.
        (None, ProblemType::JMAP(JMAPError::Limit), Some(limit), _)
            if matches!(limit, "maxSizeRequest" | "maxCallsInRequest")
                || limit.starts_with("maxObjectsIn") =>
        {
            PrimaryCause::Request(RequestCause::PayloadTooLarge {
                detail: DiagnosticText::support_only("JMAP request exceeds a provider input limit"),
            })
        }
        (None, ProblemType::JMAP(JMAPError::UnknownCapability), _, _) => {
            PrimaryCause::State(StateCause::CapabilityChanged { delta: None })
        }
        // The server claims our request was not JSON or not a valid
        // JMAP request envelope; the client side did send valid JSON
        // (any deserialization issue is caught locally before the
        // request leaves), so the server's claim is a protocol contract
        // violation, not a client bug. Per jmap-F2.
        (None, ProblemType::JMAP(JMAPError::NotJSON | JMAPError::NotRequest), _, _) => {
            PrimaryCause::Protocol {
                kind: ProtocolErrorKind::ContractViolation,
                wire: WireCause::MalformedResponse {
                    protocol: Protocol::Jmap,
                    detail: Some(DiagnosticText::support_only(
                        "invalid JMAP request envelope",
                    )),
                },
            }
        }
        // An absent or unfamiliar limit does not itself prove throttling.
        // Use HTTP evidence when present, just as for an unknown problem type.
        (None, ProblemType::JMAP(JMAPError::Limit) | ProblemType::Other(_), _, Some(status)) => {
            classify_http(status)
        }
        (None, error @ (ProblemType::JMAP(JMAPError::Limit) | ProblemType::Other(_)), _, None) => {
            PrimaryCause::Protocol {
                kind: ProtocolErrorKind::Unknown,
                wire: wire_for_problem(error),
            }
        }
    };

    let mut builder = build_with(
        &ctx,
        bifrost_net::HttpErrorPolicy::from(Some(ThrottleScope::Account)).apply_throttle(primary),
    )
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::Acknowledged,
    )))
    .push_cause(Cause::Wire(wire_for_problem(details.error())));
    if let Some(status) = status_u16 {
        builder = builder.status(Some(status));
    }
    if let Some(request_id) = details
        .request_id()
        .and_then(bifrost_net::account_error::correlation_id)
    {
        builder = builder.request_id(request_id);
    }
    if let Some(
        limit @ ("maxSizeRequest"
        | "maxCallsInRequest"
        | "maxObjectsInGet"
        | "maxObjectsInSet"
        | "maxConcurrentRequests"
        | "maxConcurrentUpload"),
    ) = details.limit()
    {
        builder = builder.text(DiagnosticText::support_only(format!("JMAP limit: {limit}")));
    }
    // Problem title/detail and arbitrary limit names are server prose.
    // Support consent must not expose credentials echoed by a server.
    builder
        .try_build()
        .expect("valid account error classification")
}

fn wire_for_problem(error: &ProblemType) -> WireCause {
    match error {
        ProblemType::JMAP(JMAPError::UnknownCapability) => {
            WireCause::Jmap(JmapMethod::UnknownCapability)
        }
        ProblemType::JMAP(JMAPError::NotJSON) => WireCause::Jmap(JmapMethod::NotJson),
        ProblemType::JMAP(JMAPError::NotRequest) => WireCause::Jmap(JmapMethod::NotRequest),
        ProblemType::JMAP(JMAPError::Limit) => WireCause::Jmap(JmapMethod::Limit),
        ProblemType::Other(code) => WireCause::Jmap(JmapMethod::Unknown { code: code.clone() }),
    }
}

/// The HTTP status behind a problem-details response. All three shapes
/// are reachable: `Status` for a terminal 4xx, and `RateLimited` /
/// `RetryBudgetExhausted` for a 429 / 5xx whose problem body the
/// transport lifted out of the preserved final response.
pub(super) fn status_from_net(net: Option<&bifrost_net::Error>) -> Option<u16> {
    match net?.terminal() {
        bifrost_net::Error::Status { code, .. } => Some(code.as_u16()),
        bifrost_net::Error::RateLimited { final_response }
        | bifrost_net::Error::RetryBudgetExhausted {
            final_response: Some(final_response),
            ..
        } => Some(final_response.status.as_u16()),
        _ => None,
    }
}

/// The server's retry hint for the final problem-details response, as the
/// transport anchored it when the response arrived. Never reparsed from the
/// headers: a reparse here would restart a delta-seconds wait at
/// classification time, after the transport may already have slept it.
fn retry_after_from_net(net: Option<&bifrost_net::Error>) -> Option<RetryHint> {
    match net?.terminal() {
        bifrost_net::Error::Status { retry_after, .. } => *retry_after,
        bifrost_net::Error::RateLimited { final_response }
        | bifrost_net::Error::RetryBudgetExhausted {
            final_response: Some(final_response),
            ..
        } => final_response.retry_after,
        _ => None,
    }
}

fn state_expiry_error(wire: JmapMethod, ctx: &JmapErrorContext) -> (PrimaryCause, JmapMethod) {
    let Some(scope) = ctx.state_read_target() else {
        // The request supplied no prior state, so the server answering that
        // it cannot calculate changes from one contradicts the request.
        return (
            PrimaryCause::Protocol {
                kind: ProtocolErrorKind::ContractViolation,
                wire: WireCause::MalformedResponse {
                    protocol: Protocol::Jmap,
                    detail: Some(DiagnosticText::support_only(
                        "state-expiry method error was returned for a request without prior state"
                            .to_string(),
                    )),
                },
            },
            wire,
        );
    };

    (
        PrimaryCause::State(StateCause::CursorInvalid { scope }),
        wire,
    )
}

fn convert_method(method: crate::core::error::MethodError, ctx: JmapErrorContext) -> AccountError {
    if method.repeated_unknown_method {
        return unsupported_error(
            ctx.operation,
            ctx.scope(),
            bifrost_types::UnsupportedReason::OperationUnavailable,
            "server repeatedly refused a typed method after capability rediscovery",
        )
        .into_builder()
        .push_cause(Cause::Wire(WireCause::Jmap(JmapMethod::UnknownMethod)))
        .push_cause(Cause::Attempt(AttemptCause::new(
            TransmissionState::Acknowledged,
        )))
        .try_build()
        .expect("valid terminal method refusal");
    }
    let method_type = method.error_type();
    let (primary, wire) = match method_type {
        MethodErrorType::ServerUnavailable => (
            PrimaryCause::Server(ServerCause::Unavailable { retry_hint: None }),
            JmapMethod::ServerUnavailable,
        ),
        MethodErrorType::ServerFail => (
            PrimaryCause::Server(ServerCause::Unavailable { retry_hint: None }),
            JmapMethod::ServerFail,
        ),
        MethodErrorType::ServerPartialFail => (
            PrimaryCause::Protocol {
                kind: ProtocolErrorKind::PartialResponse,
                wire: WireCause::Jmap(JmapMethod::ServerPartialFail),
            },
            JmapMethod::ServerPartialFail,
        ),
        // A typed method was dispatched under its capability contract. If
        // the server no longer recognizes it, an Outlook user expects the
        // account to rediscover support rather than permanently lose the action.
        MethodErrorType::UnknownMethod => (
            PrimaryCause::State(StateCause::CapabilityChanged { delta: None }),
            JmapMethod::UnknownMethod,
        ),
        MethodErrorType::InvalidArguments => (
            PrimaryCause::Request(RequestCause::Malformed {
                detail: DiagnosticText::support_only("invalidArguments".to_string()),
            }),
            JmapMethod::InvalidArguments,
        ),
        MethodErrorType::InvalidResultReference => (
            PrimaryCause::Request(RequestCause::Malformed {
                detail: DiagnosticText::support_only("invalidResultReference".to_string()),
            }),
            JmapMethod::InvalidResultReference,
        ),
        MethodErrorType::Forbidden => (
            PrimaryCause::Access(AccessCause::PermissionDenied {
                resource: ctx.scope().as_ref().and_then(ErrorScope::resource),
            }),
            JmapMethod::Forbidden,
        ),
        MethodErrorType::AccountNotFound => (
            PrimaryCause::State(StateCause::CapabilityChanged { delta: None }),
            JmapMethod::AccountNotFound,
        ),
        MethodErrorType::FromAccountNotFound => (
            PrimaryCause::State(StateCause::CapabilityChanged { delta: None }),
            JmapMethod::FromAccountNotFound,
        ),
        MethodErrorType::AccountNotSupportedByMethod => (
            PrimaryCause::State(StateCause::CapabilityChanged { delta: None }),
            JmapMethod::AccountNotSupportedByMethod,
        ),
        MethodErrorType::FromAccountNotSupportedByMethod => (
            PrimaryCause::State(StateCause::CapabilityChanged { delta: None }),
            JmapMethod::FromAccountNotSupportedByMethod,
        ),
        MethodErrorType::AccountReadOnly => (
            PrimaryCause::Access(AccessCause::PermissionDenied {
                resource: ctx.scope().as_ref().and_then(ErrorScope::resource),
            }),
            JmapMethod::AccountReadOnly,
        ),
        MethodErrorType::RequestTooLarge => (
            PrimaryCause::Request(RequestCause::PayloadTooLarge {
                detail: DiagnosticText::support_only("requestTooLarge".to_string()),
            }),
            JmapMethod::RequestTooLarge,
        ),
        MethodErrorType::CannotCalculateChanges => {
            state_expiry_error(JmapMethod::CannotCalculateChanges, &ctx)
        }
        MethodErrorType::StateMismatch => (
            PrimaryCause::State(StateCause::ConcurrencyConflict),
            JmapMethod::StateMismatch,
        ),
        MethodErrorType::AlreadyExists => (
            PrimaryCause::State(StateCause::ConcurrencyConflict),
            JmapMethod::AlreadyExists,
        ),
        MethodErrorType::AnchorNotFound => (
            match ctx.anchored_target() {
                Some(scope) => PrimaryCause::State(StateCause::CursorInvalid { scope }),
                // No anchor was sent, so its loss contradicts the request.
                None => PrimaryCause::Protocol {
                    kind: ProtocolErrorKind::ContractViolation,
                    wire: WireCause::Jmap(JmapMethod::AnchorNotFound),
                },
            },
            JmapMethod::AnchorNotFound,
        ),
        MethodErrorType::UnsupportedSort => (
            PrimaryCause::Request(RequestCause::Unsupported {
                operation: ctx.operation,
            }),
            JmapMethod::UnsupportedSort,
        ),
        MethodErrorType::UnsupportedFilter => (
            PrimaryCause::Request(RequestCause::Unsupported {
                operation: ctx.operation,
            }),
            JmapMethod::UnsupportedFilter,
        ),
        MethodErrorType::TooManyChanges => state_expiry_error(JmapMethod::TooManyChanges, &ctx),
        MethodErrorType::Other(code) => {
            let unknown = JmapMethod::Unknown { code: code.clone() };
            (
                PrimaryCause::Protocol {
                    kind: ProtocolErrorKind::Unknown,
                    wire: WireCause::Jmap(unknown.clone()),
                },
                unknown,
            )
        }
    };

    let mut builder = build_with(&ctx, primary).push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::Acknowledged,
    )));
    // Descriptions and arbitrary limit names are not safe support evidence.
    // The typed method cause below retains the provider's refusal code.
    // Push the wire cause as a forensic-only layer only if it differs
    // from the primary cause already on the chain (ServerPartialFail
    // and Other already use Wire as primary).
    let primary_was_wire = matches!(
        method_type,
        MethodErrorType::ServerPartialFail | MethodErrorType::Other(_)
    );
    if !primary_was_wire {
        builder = builder.push_cause(Cause::Wire(WireCause::Jmap(wire)));
    }
    builder
        .try_build()
        .expect("valid account error classification")
}

/// A server-side filter (SieveScript) id that a `/get` reported in
/// `notFound`. `ErrorScope` has no filter variant, so the resource is
/// named directly instead of through the scope.
#[must_use]
pub(crate) fn get_filter_not_found(id: &str, ctx: JmapErrorContext) -> AccountError {
    build(
        PrimaryCause::Request(RequestCause::NotFound {
            what: ResourceKind::Filter,
            id: Some(id.to_owned()),
            evidence: AbsenceEvidence::Unqualified,
        }),
        &ctx,
    )
    .try_build()
    .expect("valid account error classification")
}

/// An id that a `/get` answered in NEITHER `list` nor `notFound`.
///
/// RFC 8620 s5.1 requires a conforming server to account for every
/// requested id in exactly one of the two, so an unanswered id is a
/// contract breach - but it must not classify as
/// `Protocol(ContractViolation)`, which derives the terminal
/// `ProviderContractViolation` and would drop the id for good. `/get` is
/// idempotent and the omission says nothing about the object, so
/// `Protocol(PartialResponse)` is the right class: the shared recovery
/// mapping retries it and the next `/get` normally answers. Transmission
/// evidence is `Acknowledged` - the method response itself arrived, only
/// this id's answer is missing.
///
/// This is the same shape `bifrost-graph` uses for a `$batch` request
/// that comes back with fewer responses than it submitted.
#[must_use]
fn get_id_unanswered(method: &str, id: &str, ctx: JmapErrorContext) -> AccountError {
    get_id_uncertain(
        format!("requested {method} id {id} appeared in neither `list` nor `notFound`"),
        ctx,
    )
}

/// The read-side uncertain class `get_id_unanswered` documents, with its
/// diagnostic supplied. A read id the server answered in two lanes at once
/// (`list` and `notFound`) shares it: the contradiction proves nothing about
/// the object, and a fresh `/get` normally answers cleanly.
fn get_id_uncertain(detail: String, ctx: JmapErrorContext) -> AccountError {
    build(
        PrimaryCause::Protocol {
            kind: ProtocolErrorKind::PartialResponse,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Jmap,
                detail: Some(DiagnosticText::support_only(detail)),
            },
        },
        &ctx,
    )
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::Acknowledged,
    )))
    .try_build()
    .expect("valid account error classification")
}

/// An `Email/get` answer that omitted a property the requested projection
/// needs. A `FlagsOnly` hydration without `keywords` cannot establish the
/// object's whole flag state, so it fails per item instead of reading as an
/// empty keyword set.
#[must_use]
pub(crate) fn missing_property(
    id: String,
    property: &'static str,
    ctx: JmapErrorContext,
) -> AccountError {
    build(
        PrimaryCause::Protocol {
            kind: ProtocolErrorKind::MissingField,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Jmap,
                detail: Some(DiagnosticText::support_only(format!(
                    "Email {id} response omitted {property}"
                ))),
            },
        },
        &ctx,
    )
    .try_build()
    .expect("valid missing property classification")
}

/// An id a `/query` returned that the hydrating `/get` then failed to
/// materialize - either declared `notFound` or answered in neither lane.
///
/// This is the classification for a door whose return type has NO
/// per-item lane (`filters_list` hands back a plain `Vec`), so the id
/// cannot ride a failed-ids channel and must not simply be dropped:
/// silently returning a shorter list reads to the consumer as "that
/// filter does not exist", which is exactly the deletion this cannot
/// prove. `Protocol(PartialResponse)` (retryable, acknowledged
/// transmission) is the same class `get_id_unanswered` uses and the same
/// answer `contact_update` gives when a read it depends on materializes
/// nothing. `notFound` deliberately shares it rather than taking the
/// terminal explicit-object-miss lane: at page level the honest reading of
/// a script that the query named and the get disclaimed is a delete that
/// raced the two calls, and the retry's fresh `/query` will not name it
/// again.
pub(crate) fn query_answer<T>(
    answer: crate::core::answer::IdAnswer<T>,
    id: &str,
    request: crate::core::answer::AnswerContext,
    ctx: JmapErrorContext,
) -> Result<T, AccountError> {
    let crate::core::answer::IdAnswer::NotFound(_) = answer else {
        return answer
            .into_result(id, request)
            .map_err(|error| into_account_error(error, ctx));
    };
    let lane = "declared notFound by";
    Err(query_miss(id, lane, ctx))
}

fn query_miss(id: &str, lane: &str, ctx: JmapErrorContext) -> AccountError {
    build(
        PrimaryCause::Protocol {
            kind: ProtocolErrorKind::PartialResponse,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Jmap,
                detail: Some(DiagnosticText::support_only(format!(
                    "id {id} returned by /query was {lane} the follow-up /get"
                ))),
            },
        },
        &ctx,
    )
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::Acknowledged,
    )))
    .try_build()
    .expect("valid account error classification")
}

/// A write response (`method`, e.g. `Email/set` or `Email/import`) that
/// accounted for a submitted create, update or destroy id in neither its
/// success nor its error map.
/// RFC 8620 requires exactly one answer per submitted id, but the omission
/// says nothing about whether the write landed. The method response did
/// arrive, so preserve acknowledged transmission evidence and let
/// non-idempotent work reconcile.
///
/// `guarded` says the set carried `ifInState`. A same-request retry of a
/// guarded set whose write landed answers `stateMismatch`, so a guarded
/// omission is narrowed to non-idempotent and reconciles (CheckTarget only for
/// an idempotent operation); an unguarded one keeps the operation default.
/// `guarded` rather than "the caller supplied the state" is deliberate: a
/// conditional request is not auto-replayed whoever minted its validator.
#[must_use]
pub(crate) fn set_id_unanswered(
    method: &str,
    id: &str,
    ctx: JmapErrorContext,
    guarded: bool,
) -> AccountError {
    set_id_uncertain(
        format!("submitted {method} id {id} appeared in neither a success nor an error map"),
        ctx,
        guarded,
    )
}

/// The write-side uncertain class `set_id_unanswered` documents, with its
/// diagnostic supplied. A write id the server answered in more than one lane
/// (a success entry and a refusal) shares it: the contradiction proves
/// neither outcome, so the retained refusal is never the classification.
/// Recovery follows the operation table exactly as for an omission:
/// non-idempotent operations (every create, send and destroy) and guarded
/// writes reconcile; an unguarded idempotent update retries the same request.
fn set_id_uncertain(detail: String, ctx: JmapErrorContext, guarded: bool) -> AccountError {
    let builder = build(
        PrimaryCause::Protocol {
            kind: ProtocolErrorKind::PartialResponse,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Jmap,
                detail: Some(DiagnosticText::support_only(detail)),
            },
        },
        &ctx,
    )
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::Acknowledged,
    )));
    let builder = if guarded {
        builder.idempotency_override(false)
    } else {
        builder
    };
    builder
        .try_build()
        .expect("valid account error classification")
}

/// A success answer that does not belong to the call it is filed under (wrong
/// method name, or another account's `accountId`). The server broke its
/// contract, so the kind is `Protocol(ContractViolation)`. For a write the
/// call itself was answered with a success the crate cannot read as this
/// call's, so the write may have landed: the leaf carries
/// [`AttemptCause::unreadable_success`], which partial-commit application
/// reads as `Uncertain` rather than `NotApplied`.
fn mismatched_answer(detail: String, write: bool, ctx: &JmapErrorContext) -> AccountError {
    let builder = build(
        PrimaryCause::Protocol {
            kind: ProtocolErrorKind::ContractViolation,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Jmap,
                detail: Some(DiagnosticText::support_only(detail)),
            },
        },
        ctx,
    );
    let builder = if write {
        builder.push_cause(Cause::Attempt(AttemptCause::unreadable_success()))
    } else {
        builder
    };
    builder
        .try_build()
        .expect("valid account error classification")
}

/// A call the server answered more than once (`Error::CallContradicted`).
///
/// The answers disagree or cannot be told apart, so none is the outcome. A
/// read is a retryable partial answer. A write may have landed whatever the
/// first answer said, so the leaf carries [`AttemptCause::unreadable_success`]
/// and every reader of it, `Application::from_leaf` included, sees an
/// uncertain write rather than a same-request retry of an unapplied one; a
/// guarded write is narrowed to non-idempotent, as its per-id twin is.
fn call_contradicted(
    call_id: String,
    context: crate::core::answer::AnswerContext,
    ctx: &JmapErrorContext,
) -> AccountError {
    let detail = format!(
        "call {call_id} was answered more than once for {}",
        context.method
    );
    let builder = build(
        PrimaryCause::Protocol {
            kind: ProtocolErrorKind::PartialResponse,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Jmap,
                detail: Some(DiagnosticText::support_only(detail)),
            },
        },
        ctx,
    );
    let builder = if context.write {
        let builder = builder.push_cause(Cause::Attempt(AttemptCause::unreadable_success()));
        if context.guarded {
            builder.idempotency_override(false)
        } else {
            builder
        }
    } else {
        builder.push_cause(Cause::Attempt(AttemptCause::new(
            TransmissionState::Acknowledged,
        )))
    };
    builder
        .try_build()
        .expect("valid account error classification")
}

/// Adapt a protocol error after per-id extraction. The request already stamped
/// the method and guard, so callers supply only their account operation.
pub(crate) fn answer_error(
    operation: AccountOperation,
) -> impl Fn(crate::Error) -> AccountError + Send + 'static {
    move |error| into_account_error(error, JmapErrorContext::new(operation))
}

/// [`answer_error`] for a write that targets one object: the refusal carries
/// the object's consumer-facing scope, so a per-item `notFound` reaches the
/// consumer as a scoped `NotFound` naming that contact or event rather than
/// an unattributable `Protocol(Unknown)`. One-object reads (a thread, a
/// message, a scheduled submission) use it for the same reason.
pub(crate) fn scoped_answer_error(
    operation: AccountOperation,
    scope: ErrorScope,
) -> impl Fn(crate::Error) -> AccountError + Send + 'static {
    move |error| {
        into_account_error(
            error,
            JmapErrorContext::new(operation).with_scope(scope.clone()),
        )
    }
}

/// The refusal for a write whose `method` answered a create in its success
/// map but without a usable server id (absent or empty). The success entry
/// proves the response arrived, so the leaf carries acknowledged evidence;
/// the kind stays the terminal `Protocol(MissingField)`, since an empty id
/// handed back as success would be a handle that names nothing. IdAnswer
/// already proved this request was answered; validating the resulting handle
/// is a separate invariant and must not be collapsed into Unanswered. The
/// standalone create doors (draft, mailbox, filter, event, contact) never
/// return it: through [`created_or_unidentified`] they report the create as
/// an unidentified success with this leaf as the warning's evidence. The send
/// doors return it inside their own partial-commit record, since their
/// operation did not complete.
#[must_use]
pub(crate) fn created_id_unusable(
    operation: AccountOperation,
    method: &'static str,
) -> AccountError {
    build(
        PrimaryCause::Protocol {
            kind: ProtocolErrorKind::MissingField,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Jmap,
                detail: Some(DiagnosticText::support_only(format!(
                    "JMAP {method} create result omitted a usable id"
                ))),
            },
        },
        &JmapErrorContext::new(operation),
    )
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::Acknowledged,
    )))
    .try_build()
    .expect("valid missing created id classification")
}

/// A send whose Email create answer and acknowledged submission name
/// different Emails, or whose submission names an Email the server refused
/// to create: neither id can be trusted as the submitted message.
pub(crate) fn submitted_email_contradicted(operation: AccountOperation) -> AccountError {
    build(
        PrimaryCause::Protocol {
            kind: ProtocolErrorKind::ContractViolation,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Jmap,
                detail: Some(DiagnosticText::support_only(
                    "JMAP EmailSubmission/set named an Email the Email create did not answer",
                )),
            },
        },
        &JmapErrorContext::new(operation),
    )
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::Acknowledged,
    )))
    .try_build()
    .expect("valid contradicted submitted email classification")
}

/// A submission create the method answer refused while the response's
/// `createdIds` holds an entry under its creation id. The two disagree about
/// whether a message was queued, so neither may decide: the send is
/// uncertain, never a refusal that invites a resend or a cleanup.
pub(crate) fn submission_refusal_contradicted(operation: AccountOperation) -> AccountError {
    build(
        PrimaryCause::Protocol {
            kind: ProtocolErrorKind::ContractViolation,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Jmap,
                detail: Some(DiagnosticText::support_only(
                    "JMAP EmailSubmission/set refused a submission create that createdIds names",
                )),
            },
        },
        &JmapErrorContext::new(operation),
    )
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::Acknowledged,
    )))
    .try_build()
    .expect("valid contradicted submission refusal classification")
}

/// The usable server id of a create result, or [`created_id_unusable`].
pub(crate) fn require_created_id(
    id: Option<&str>,
    operation: AccountOperation,
    method: &'static str,
) -> Result<String, AccountError> {
    id.filter(|id| !id.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| created_id_unusable(operation, method))
}

/// A standalone create door's result from the id of its `created` entry.
///
/// The entry proves the create applied, so an absent or empty id is an
/// unidentified success, never a failure: an enterprise user whose save
/// worked expects it reported as saved, and a failure would invite a
/// duplicating retry. The warning carries [`created_id_unusable`] as evidence.
pub(crate) fn created_or_unidentified(
    id: Option<&str>,
    operation: AccountOperation,
    method: &'static str,
) -> bifrost_types::Created<String> {
    match require_created_id(id, operation, method) {
        Ok(id) => bifrost_types::Created::identified(id),
        Err(leaf) => bifrost_types::Created::unidentified_because(
            DiagnosticText::support_only(format!(
                "JMAP {method} created the object without a usable id"
            )),
            Some(leaf),
        ),
    }
}

/// Test assertion: `created` is an unidentified success explained by one
/// warning whose evidence is the acknowledged `MissingField` leaf.
#[cfg(test)]
pub(crate) fn assert_unidentified_create<T: std::fmt::Debug>(created: &bifrost_types::Created<T>) {
    assert!(created.id().is_none(), "{created:?}");
    let [warning] = created.warnings() else {
        panic!("one warning explains the missing identity: {created:?}");
    };
    assert_eq!(
        warning.kind,
        bifrost_types::WarningKind::CreatedWithoutIdentity
    );
    let leaf = warning
        .error
        .as_ref()
        .expect("the contract violation is kept");
    assert_eq!(
        leaf.kind(),
        &AccountErrorKind::Protocol(bifrost_types::ProtocolErrorKind::MissingField)
    );
    assert!(leaf.chain().iter().any(|cause| matches!(
        cause,
        Cause::Attempt(attempt) if attempt.transmission_state == TransmissionState::Acknowledged
    )));
}

fn convert_id_not_found(id: String, ctx: JmapErrorContext) -> AccountError {
    if let Some(resource) = ctx.scope().as_ref().and_then(ErrorScope::resource) {
        build(
            PrimaryCause::Request(RequestCause::NotFound {
                what: resource,
                id: Some(id),
                evidence: AbsenceEvidence::Unqualified,
            }),
            &ctx,
        )
        .try_build()
        .expect("valid account error classification")
    } else {
        build(
            PrimaryCause::Protocol {
                kind: ProtocolErrorKind::MissingField,
                wire: WireCause::MalformedResponse {
                    protocol: Protocol::Jmap,
                    detail: Some(DiagnosticText::support_only(format!(
                        "id not found in response: {id}"
                    ))),
                },
            },
            &ctx,
        )
        .try_build()
        .expect("valid account error classification")
    }
}

#[cfg(feature = "websockets")]
fn websocket_runtime_error(label: &'static str, ctx: JmapErrorContext) -> AccountError {
    // Per the plan, post-handshake WebSocket errors classify as
    // `Protocol(PartialResponse)` with `Attempt(Acknowledged)`. The
    // pre-handshake `WebSocketSetup(Tls)` arm is handled in the main
    // `match` and routes through `Transport(Tls) + Unsent`. This
    // helper covers stream-level errors and post-handshake closes.
    build(
        PrimaryCause::Protocol {
            kind: ProtocolErrorKind::PartialResponse,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Jmap,
                detail: Some(DiagnosticText::support_only(label)),
            },
        },
        &ctx,
    )
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::Acknowledged,
    )))
    .try_build()
    .expect("valid account error classification")
}

// Fixed categories retain structural evidence without formatting foreign sources.
#[cfg(feature = "websockets")]
fn websocket_error_label(err: &tokio_websockets::Error) -> &'static str {
    match err {
        tokio_websockets::Error::AlreadyClosed => "WebSocket already closed",
        tokio_websockets::Error::CannotResolveHost => "WebSocket DNS lookup failed",
        tokio_websockets::Error::Io(_) => "WebSocket I/O failed",
        tokio_websockets::Error::NativeTls(_) => "WebSocket TLS failed",
        tokio_websockets::Error::Protocol(_) => "WebSocket protocol violation",
        tokio_websockets::Error::PayloadTooLong { .. } => "WebSocket payload limit exceeded",
        tokio_websockets::Error::Upgrade(_) => "WebSocket HTTP upgrade failed",
        _ => "WebSocket failed",
    }
}

/// A frame write to an established WebSocket's sink failed.
///
/// `Transport(Network)`, because the connection is gone and nothing the
/// server said is involved: this used to share `websocket_runtime_error`,
/// which stamps `Acknowledged` on a frame nothing acknowledged and, for a
/// non-idempotent operation, derived a `PartialCompletionSignal` reconcile.
/// `AlreadyClosed` is `tokio_websockets` refusing in `start_send`, before
/// the frame is queued, so it is `Unsent`; any other error came out of the
/// flush, after some of the frame may have been written, so it is
/// `InFlight`. Whether an in-flight failure replays or reconciles is then
/// the operation's idempotency, which the caller owns.
#[cfg(feature = "websockets")]
fn websocket_send_error(err: &tokio_websockets::Error, ctx: JmapErrorContext) -> AccountError {
    let transmission = if matches!(err, tokio_websockets::Error::AlreadyClosed) {
        TransmissionState::Unsent
    } else {
        TransmissionState::InFlight
    };
    build(
        PrimaryCause::Transport(TransportCause::new(
            TransportErrorKind::Network,
            Some(DiagnosticText::support_only("WebSocket frame write failed")),
        )),
        &ctx,
    )
    .push_cause(Cause::Attempt(AttemptCause::new(transmission)))
    .try_build()
    .expect("valid account error classification")
}

/// Pre-handshake WebSocket failure. A typed proxy tunnel source is kept
/// specific; all other handshake failures are `Transport(Network)` with
/// `Attempt(Unsent)`, since no bytes from the JMAP request crossed the
/// side-effect boundary.
#[cfg(feature = "websockets")]
fn websocket_handshake_error(err: tokio_websockets::Error, ctx: JmapErrorContext) -> AccountError {
    // Foreign error sources can echo credentials; export fixed labels only.
    let message = websocket_error_label(&err).to_string();
    let upgrade_status = match &err {
        tokio_websockets::Error::Upgrade(
            tokio_websockets::upgrade::Error::DidNotSwitchProtocols(status),
        ) => Some(*status),
        _ => None,
    };
    let tunnel_error = StdError::source(&err)
        .and_then(|source| source.downcast_ref::<std::io::Error>())
        .and_then(std::io::Error::get_ref)
        .and_then(|source| source.downcast_ref::<bifrost_net::proxy::TunnelError>());

    // A typed proxy refusal is classified by net, exhaustively over its own
    // enum (a 407 is the terminal ProxyCredentialsRejected, never AuthLost: the
    // proxy refused, not the JMAP origin, so the push lane parks instead of
    // re-sending a rejected, often directory, password). Only the absence of a
    // typed tunnel source falls to the generic network arm, so a variant net
    // adds later cannot silently become a transient network error here.
    let (primary, status, detail) = match tunnel_error {
        Some(tunnel) => {
            let (primary, status) =
                tunnel.primary_cause(DiagnosticText::support_only(message.clone()));
            (
                primary,
                status,
                format!("proxy CONNECT failed for WebSocket: {message}"),
            )
        }
        None => (
            PrimaryCause::Transport(TransportCause::new(
                TransportErrorKind::Network,
                Some(DiagnosticText::support_only(message.clone())),
            )),
            None,
            message,
        ),
    };

    build(primary, &ctx)
        .status(status.or(upgrade_status))
        .text(DiagnosticText::support_only(detail))
        .push_cause(Cause::Attempt(AttemptCause::new(TransmissionState::Unsent)))
        .try_build()
        .expect("valid account error classification")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::error::{MethodError, ProblemDetails};
    use bifrost_types::{
        AccessErrorKind, AccountErrorKind, AccountOperation, ProtocolErrorKind, RecoveryClass,
        RetryDisposition, ServerErrorKind, SyncStateErrorKind, ThrottleScope,
    };

    #[cfg(feature = "websockets")]
    use bifrost_types::AuthErrorKind;

    #[cfg(feature = "websockets")]
    fn proxy_tunnel_handshake_error(tunnel_error: bifrost_net::proxy::TunnelError) -> crate::Error {
        crate::Error::WebSocketHandshake(tokio_websockets::Error::Io(std::io::Error::other(
            tunnel_error,
        )))
    }

    fn method_error(kind: &str) -> crate::Error {
        let err: MethodError = serde_json::from_str(&format!(r#"{{"type":"{kind}"}}"#)).unwrap();
        crate::Error::Method(err)
    }

    fn problem_with_status(error: ProblemType, status: Option<u32>) -> crate::Error {
        crate::Error::Problem {
            details: Box::new(ProblemDetails::new(error, status, None, None, None, None)),
            transport: None,
        }
    }

    #[cfg(feature = "websockets")]
    #[test]
    fn websocket_foreign_errors_never_enter_support_exports() {
        for error in [
            crate::Error::WebSocketRuntime(tokio_websockets::Error::Io(std::io::Error::other(
                "Bearer echoed-credential",
            ))),
            crate::Error::WebSocketHandshake(tokio_websockets::Error::Io(std::io::Error::other(
                "Bearer echoed-credential",
            ))),
            crate::Error::WebSocketSend(tokio_websockets::Error::Io(std::io::Error::other(
                "Bearer echoed-credential",
            ))),
            crate::Error::WebSocketSetup(crate::WebSocketSetupError::Subprotocol(
                "Bearer echoed-credential".to_string(),
            )),
        ] {
            let error = into_account_error(
                error,
                JmapErrorContext::new(AccountOperation::PushSubscribe),
            );
            assert!(!format!("{:?}", error.support_internal()).contains("echoed-credential"));
        }
        let error = websocket_handshake_error(
            tokio_websockets::Error::Upgrade(
                tokio_websockets::upgrade::Error::DidNotSwitchProtocols(403),
            ),
            JmapErrorContext::new(AccountOperation::PushSubscribe),
        );
        assert_eq!(error.telemetry_fields().status, Some(403));
    }

    fn retry_after_headers(seconds: &'static str) -> reqwest::header::HeaderMap {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::RETRY_AFTER,
            reqwest::header::HeaderValue::from_static(seconds),
        );
        headers
    }

    #[test]
    fn provider_descriptions_never_enter_support_exports() {
        // Descriptions can echo credentials, even on a structured refusal.
        for kind in ["tooLarge", "invalidProperties", "willDestroy"] {
            let set: SetError<String> = serde_json::from_value(serde_json::json!({
                "type": kind, "description": "Bearer echoed-credential"
            }))
            .unwrap();
            let error = set_error_to_account_error(
                set,
                JmapErrorContext::new(AccountOperation::UpdateFlags),
                None,
            );
            assert!(!format!("{:?}", error.support_internal()).contains("echoed-credential"));
        }
        let method: MethodError = serde_json::from_value(serde_json::json!({
            "type": "invalidArguments", "description": "Bearer echoed-credential",
            "limit": "Bearer echoed-credential"
        }))
        .unwrap();
        let error = convert_method(
            method,
            JmapErrorContext::new(AccountOperation::SyncInventory),
        );
        assert!(!format!("{:?}", error.support_internal()).contains("echoed-credential"));
    }

    #[test]
    fn problem_exports_only_typed_evidence_and_shaped_request_ids() {
        for (request_id, expected) in [("req-123", Some("req-123")), ("Bearer-credential", None)] {
            // Check the complete internal export, including primary-cause details.
            let details: ProblemDetails = serde_json::from_value(serde_json::json!({
                "type": "urn:ietf:params:jmap:error:notRequest", "status": 400,
                "title": "echoed-credential", "detail": "echoed-credential",
                "request_id": request_id, "limit": "echoed-credential"
            }))
            .unwrap();
            let error = convert_problem(
                details,
                None,
                JmapErrorContext::new(AccountOperation::SyncInventory),
            );
            assert_eq!(error.telemetry_fields().status, Some(400));
            assert_eq!(error.telemetry_fields().request_id, expected);
            assert!(!format!("{:?}", error.support_internal()).contains("echoed-credential"));
        }
    }

    #[test]
    fn shared_http_status_problem_and_plain_body_agree() {
        for status in [
            408, 400, 404, 409, 410, 412, 413, 422, 429, 500, 502, 503, 504, 507, 599,
        ] {
            let received = tokio::time::Instant::now();
            let translate = |body| {
                into_account_error(
                    from_net(net_status(
                        reqwest::StatusCode::from_u16(status).unwrap(),
                        retry_after_headers("17"),
                        bytes::Bytes::from_static(body),
                        received,
                    )),
                    JmapErrorContext::new(AccountOperation::SyncChanges),
                )
            };
            let problem = translate(br#"{"type":"about:blank"}"#);
            let plain = translate(b"plain failure");
            assert_eq!(problem.kind(), plain.kind(), "status {status}");
            assert_eq!(problem.recovery(), plain.recovery(), "status {status}");
            assert_eq!(
                problem.chain().iter().next(),
                plain.chain().iter().next(),
                "status {status}"
            );
            assert_eq!(
                problem.telemetry_fields().throttle_scope,
                plain.telemetry_fields().throttle_scope
            );
            assert!(problem.chain().iter().any(|cause| matches!(cause.wire(), Some(WireCause::Jmap(JmapMethod::Unknown { code })) if code == "about:blank")));
        }
    }

    /// A raw read moves a message's content. An HTTP 404 on it, bare,
    /// problem-shaped or body-only, is a server refusal that keeps the
    /// message as diagnostic scope but never settles the message's absence,
    /// while every other status still names the message as its resource.
    #[test]
    fn a_message_transfer_404_is_a_refusal_not_the_message_gone() {
        let ctx = || JmapErrorContext::message_transfer(AccountOperation::OpenRawRfc822, "M1");
        let message = ErrorScope::Message { id: "M1".into() };
        let status = |code: u16, body: &'static [u8]| {
            from_net(bifrost_net::Error::Status {
                code: reqwest::StatusCode::from_u16(code).unwrap(),
                headers: reqwest::header::HeaderMap::new(),
                body: bytes::Bytes::from_static(body),
                retry_after: None,
            })
        };
        for error in [
            status(404, b"plain failure"),
            status(404, br#"{"type":"about:blank"}"#),
            problem_with_status(ProblemType::Other("about:blank".into()), Some(404)),
        ] {
            let error = into_account_error(error, ctx());
            assert_eq!(
                error.kind(),
                &AccountErrorKind::Server(ServerErrorKind::Error { status: Some(404) })
            );
            assert!(!error.permits_absence_inference(ResourceKind::Message));
            assert_eq!(error.scope(), Some(&message));
        }
        // The plain message context still reads a 404 as the message gone;
        // only the transfer context withholds it.
        assert!(
            into_account_error(
                status(404, b"plain failure"),
                JmapErrorContext::message(AccountOperation::OpenRawRfc822, "M1"),
            )
            .permits_absence_inference(ResourceKind::Message)
        );
        // A 403 whose problem body claims 404 classifies by the wire status
        // and keeps the message as the denied resource in the primary.
        for body in [
            &b"plain failure"[..],
            br#"{"type":"about:blank","status":404}"#,
        ] {
            let error = into_account_error(status(403, body), ctx());
            assert!(matches!(
                error.chain().iter().next(),
                Some(Cause::Access(AccessCause::PermissionDenied {
                    resource: Some(ResourceKind::Message)
                }))
            ));
        }
    }

    /// A 410 restarts a cursor only on a request that presented one, and
    /// the problem-details and bare-status paths agree on that.
    #[test]
    fn http_410_restarts_only_a_request_that_presented_its_cursor() {
        let translate = |body: &'static [u8], ctx: JmapErrorContext| {
            into_account_error(
                from_net(bifrost_net::Error::Status {
                    code: reqwest::StatusCode::GONE,
                    headers: reqwest::header::HeaderMap::new(),
                    body: bytes::Bytes::from_static(body),
                    retry_after: None,
                }),
                ctx,
            )
        };
        for body in [&br#"{"type":"about:blank"}"#[..], b"plain failure"] {
            let stateful = translate(
                body,
                JmapErrorContext::state_cursor(AccountOperation::SyncChanges, CursorScope::Account),
            );
            assert!(matches!(
                stateful.recovery(),
                RecoveryClass::Engine(bifrost_types::EngineDirective::RestartScope(
                    CursorScope::Account
                ))
            ));
            let diagnostic = translate(
                body,
                JmapErrorContext::cursor(AccountOperation::SyncInventory, CursorScope::Account),
            );
            assert!(
                !matches!(diagnostic.kind(), AccountErrorKind::SyncState(_)),
                "got {:?}",
                diagnostic.kind()
            );
        }
    }

    #[test]
    fn oversized_upload_is_a_local_payload_limit() {
        let error = into_account_error(
            crate::Error::UploadSizeLimit { max: 3, size: 4 },
            JmapErrorContext::new(AccountOperation::AttachmentUpload),
        );

        assert_eq!(
            error.kind(),
            &AccountErrorKind::Request(RequestErrorKind::PayloadTooLarge)
        );
        assert_eq!(error.operation(), Some(AccountOperation::AttachmentUpload));
    }

    #[test]
    fn generic_throttle_without_provider_uses_account_scope() {
        let error = into_account_error(
            from_net(bifrost_net::Error::Status {
                code: reqwest::StatusCode::TOO_MANY_REQUESTS,
                headers: reqwest::header::HeaderMap::new(),
                body: bytes::Bytes::from_static(b"proxy throttle"),
                retry_after: None,
            }),
            JmapErrorContext::new(AccountOperation::SyncChanges),
        );
        assert_eq!(
            error.telemetry_fields().throttle_scope,
            Some(ThrottleScope::Account)
        );
    }

    /// Route a wire response through the same `TransportError` ->
    /// `crate::Error` conversion the transports use, so these tests see
    /// exactly what a live response produces.
    fn from_net(error: bifrost_net::Error) -> crate::Error {
        crate::Error::from(crate::core::transport::TransportError::from_net(error))
    }

    /// A terminal status the way the transport builds one: its
    /// `Retry-After` anchored at `received`, the moment its headers arrived.
    fn net_status(
        code: reqwest::StatusCode,
        headers: reqwest::header::HeaderMap,
        body: bytes::Bytes,
        received: tokio::time::Instant,
    ) -> bifrost_net::Error {
        bifrost_net::Error::Status {
            code,
            body,
            retry_after: bifrost_net::request::retry_after_hint(&headers, received),
            headers,
        }
    }

    /// A local failure is the client's own invariant and stops; it is never
    /// classified as a network fault for the engine to retry forever.
    #[test]
    fn a_local_transport_failure_is_internal_not_a_network_retry() {
        use crate::core::transport::TransportError;
        for local in [
            TransportError::invariant("unsupported HTTP method: PUT"),
            TransportError::invariant_with_source(
                "Invalid forwarded-for header",
                std::io::Error::other("bad byte"),
            ),
        ] {
            let reason = local.message.clone();
            let err = into_account_error(
                crate::Error::from(local),
                JmapErrorContext::new(AccountOperation::SyncChanges),
            );
            assert_eq!(
                err.kind(),
                &AccountErrorKind::Internal(InternalErrorKind::InvariantViolated)
            );
            assert_eq!(
                err.recovery(),
                &bifrost_types::RecoveryClass::InternalFailure
            );
            assert_eq!(err.support_consented().support_text, [reason]);
            assert!(err.user_safe_text().next().is_none());
        }
    }

    /// The EventSource block cap is this crate's bound on a stream the
    /// protocol leaves unbounded, so tripping it is the client's limit, not
    /// the provider's fault and not a network drop. Driven through the real
    /// parser: the error it yields used to carry no local mark and fell to
    /// the no-evidence `Transport(Network)` fallback, a retryable class for a
    /// block a reconnect replays unchanged.
    #[test]
    fn an_oversized_event_source_block_is_an_internal_limit_not_a_network_retry() {
        use crate::event_source::parser::{EventParser, MAX_EVENT_SIZE};
        let mut parser = EventParser::default();
        let mut frame = Vec::from(":");
        frame.extend_from_slice(&vec![b'z'; MAX_EVENT_SIZE + 1]);
        parser.push_bytes(frame);
        let parse_error = parser.next().expect("an item").expect_err("the cap trips");

        let err = into_account_error(
            parse_error,
            JmapErrorContext::new(AccountOperation::PushStream),
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Internal(InternalErrorKind::LimitExceeded)
        );
        assert_eq!(err.recovery(), &RecoveryClass::InternalFailure);
        assert_eq!(
            err.support_consented().support_text,
            ["EventSource response is too long."]
        );
        assert!(err.user_safe_text().next().is_none());
        assert!(
            err.chain().iter().any(|cause| matches!(
                cause,
                Cause::Internal(internal) if internal.kind == InternalErrorKind::LimitExceeded
            )),
            "the primary cause must name the same internal kind"
        );
    }

    /// A JMAP `limit` problem is not retried by bifrost-net when the
    /// server states it as a terminal 4xx, so it arrives as
    /// `Error::Status` and its only retry hint is the `Retry-After`
    /// header. Reading the hint off `RateLimited` - a shape that cannot
    /// reach this branch, because a 429 is retried and never surfaces as
    /// a status - dropped the server's hint on every one of them.
    #[test]
    fn a_terminal_limit_problem_keeps_the_servers_retry_after_header() {
        let received = tokio::time::Instant::now();
        let err = into_account_error(
            from_net(net_status(
                reqwest::StatusCode::BAD_REQUEST,
                retry_after_headers("120"),
                bytes::Bytes::from_static(
                    br#"{"type":"urn:ietf:params:jmap:error:limit","limit":"maxConcurrentRequests"}"#,
                ),
                received,
            )),
            JmapErrorContext::new(AccountOperation::SyncChanges),
        );

        assert_eq!(
            err.kind(),
            &AccountErrorKind::Server(ServerErrorKind::RateLimited)
        );
        let RecoveryClass::Retry(advice) = err.recovery() else {
            panic!("expected Retry, got {:?}", err.recovery());
        };
        assert_eq!(
            advice.retry_hint,
            Some(bifrost_types::RetryHint::Until(
                received + Duration::from_secs(120)
            )),
            "the server's Retry-After must survive the problem-details path"
        );
    }

    #[test]
    fn elapsed_retry_after_date_survives_problem_classification() {
        let date = "Sun, 06 Nov 1994 08:49:37 GMT";
        let at = std::time::UNIX_EPOCH + Duration::from_secs(784111777);
        let err = into_account_error(
            from_net(net_status(
                reqwest::StatusCode::BAD_REQUEST,
                retry_after_headers(date),
                bytes::Bytes::from_static(
                    br#"{"type":"urn:ietf:params:jmap:error:limit","limit":"maxConcurrentRequests"}"#,
                ),
                tokio::time::Instant::now(),
            )),
            JmapErrorContext::new(AccountOperation::SyncChanges),
        );
        let RecoveryClass::Retry(advice) = err.recovery() else {
            panic!("expected retry");
        };
        assert_eq!(advice.retry_hint, Some(RetryHint::At(at)));
    }

    /// A 429 is retried, so it reaches the JMAP boundary as
    /// `RateLimited` with the response preserved on the error rather
    /// than as a status. Its problem document must still be read.
    #[test]
    fn a_retried_429_still_reaches_the_problem_details_mapping() {
        let received = tokio::time::Instant::now();
        let final_response = bifrost_net::FinalResponse::received(
            reqwest::StatusCode::TOO_MANY_REQUESTS,
            retry_after_headers("30"),
            bytes::Bytes::from_static(br#"{"type":"urn:ietf:params:jmap:error:limit"}"#),
            received,
        );
        let err = into_account_error(
            from_net(bifrost_net::Error::RateLimited { final_response }),
            JmapErrorContext::new(AccountOperation::SyncChanges),
        );

        assert_eq!(
            err.kind(),
            &AccountErrorKind::Server(ServerErrorKind::RateLimited)
        );
        let RecoveryClass::Retry(advice) = err.recovery() else {
            panic!("expected Retry, got {:?}", err.recovery());
        };
        assert_eq!(
            advice.retry_hint,
            Some(bifrost_types::RetryHint::Until(
                received + Duration::from_secs(30)
            ))
        );
        assert_eq!(advice.throttle_scope, Some(ThrottleScope::Account));
    }

    /// The transport may already have slept part of a 429's wait before it
    /// gave up, and classification can run later still. The hint must be
    /// the one anchored when the response arrived, so reaching this
    /// boundary late shortens the remaining wait instead of restarting it.
    #[tokio::test(start_paused = true)]
    async fn a_late_classified_429_keeps_the_wait_anchored_at_receipt() {
        let received = tokio::time::Instant::now();
        let final_response = bifrost_net::FinalResponse::received(
            reqwest::StatusCode::TOO_MANY_REQUESTS,
            retry_after_headers("30"),
            bytes::Bytes::from_static(br#"{"type":"urn:ietf:params:jmap:error:limit"}"#),
            received,
        );
        let error = from_net(bifrost_net::Error::RateLimited { final_response });
        tokio::time::advance(Duration::from_secs(5)).await;
        let err = into_account_error(error, JmapErrorContext::new(AccountOperation::SyncChanges));
        let RecoveryClass::Retry(advice) = err.recovery() else {
            panic!("expected Retry, got {:?}", err.recovery());
        };
        let hint = advice.retry_hint.expect("the server hint survives");
        assert_eq!(
            hint.min_delay(std::time::SystemTime::now()),
            Duration::from_secs(25)
        );
    }

    #[test]
    fn wire_throttle_survives_recognized_problem_types() {
        for body in [
            br#"{"type":"urn:ietf:params:jmap:error:notRequest","status":429}"#.as_slice(),
            br#"{"type":"urn:ietf:params:jmap:error:notRequest","status":400}"#,
            br#"{"type":"urn:ietf:params:jmap:error:limit","limit":"maxSizeRequest"}"#,
            br#"{"type":"about:blank","status":400}"#,
        ] {
            let received = tokio::time::Instant::now();
            let final_response = bifrost_net::FinalResponse::received(
                reqwest::StatusCode::TOO_MANY_REQUESTS,
                retry_after_headers("30"),
                bytes::Bytes::copy_from_slice(body),
                received,
            );
            let error = into_account_error(
                from_net(bifrost_net::Error::RateLimited { final_response }),
                JmapErrorContext::new(AccountOperation::SyncChanges),
            );

            assert_eq!(error.telemetry_fields().status, Some(429));
            assert_eq!(
                error.kind(),
                &AccountErrorKind::Server(ServerErrorKind::RateLimited)
            );
            let RecoveryClass::Retry(advice) = error.recovery() else {
                panic!("expected throttle retry");
            };
            assert_eq!(
                advice.retry_hint,
                Some(RetryHint::Until(received + Duration::from_secs(30)))
            );
            assert_eq!(advice.throttle_scope, Some(ThrottleScope::Account));
        }
    }

    /// The 5xx counterpart: a retryable status arrives as
    /// `RetryBudgetExhausted`, and the hint the loop recorded on the
    /// final attempt is the one to surface.
    #[test]
    fn a_retry_exhausted_5xx_problem_keeps_its_final_retry_hint() {
        let received = tokio::time::Instant::now();
        let final_response = bifrost_net::FinalResponse::received(
            reqwest::StatusCode::SERVICE_UNAVAILABLE,
            retry_after_headers("45"),
            bytes::Bytes::from_static(br#"{"type":"about:blank"}"#),
            received,
        );
        let err = into_account_error(
            from_net(bifrost_net::Error::RetryBudgetExhausted {
                retry_after_history: final_response.retry_after.into_iter().collect(),
                final_response: Some(final_response),
                stop_reason: bifrost_net::RetryStopReason::AttemptBudget,
            }),
            JmapErrorContext::new(AccountOperation::SyncChanges),
        );

        assert_eq!(
            err.kind(),
            &AccountErrorKind::Server(ServerErrorKind::Unavailable)
        );
        let RecoveryClass::Retry(advice) = err.recovery() else {
            panic!("expected Retry, got {:?}", err.recovery());
        };
        assert_eq!(
            advice.retry_hint,
            Some(bifrost_types::RetryHint::Until(
                received + Duration::from_secs(45)
            ))
        );
        // The generic net mapping reaches the same kind and hint, so pin
        // the one thing only the problem-details path can produce: the
        // document's own type code in the cause chain.
        assert!(
            err.chain().iter().any(|cause| matches!(cause.wire(), Some(WireCause::Jmap(JmapMethod::Unknown { code })) if code == "about:blank")),
            "the problem document itself must have been read"
        );
    }

    #[test]
    fn host_attachment_unsupported() {
        // JMAP has no cloud-drive hosting; the leg builds an
        // `Unsupported(HostAttachment)` error via the shared helper.
        let err = unsupported_error(
            AccountOperation::HostAttachment,
            None,
            bifrost_types::UnsupportedReason::OperationUnavailable,
            "JMAP has no cloud-drive attachment hosting",
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Unsupported(AccountOperation::HostAttachment)
        );
    }

    #[test]
    fn send_as_unknown_account_is_malformed() {
        let err = send_as_unknown_account(&bifrost_types::PrincipalId("foreign-id".to_string()));
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );
        assert_eq!(err.operation(), Some(AccountOperation::Send));
        assert!(err.recovery().is_terminal());
    }

    #[test]
    fn state_mismatch_maps_to_concurrency_conflict() {
        let err = into_account_error(
            method_error("stateMismatch"),
            JmapErrorContext::new(AccountOperation::UpdateFlags),
        );
        assert_eq!(err.kind(), &AccountErrorKind::ConcurrencyConflict);
        match err.recovery() {
            RecoveryClass::Retry(advice) => {
                assert_eq!(advice.disposition, RetryDisposition::AfterStateRefresh);
            }
            other => panic!("expected Retry, got {other:?}"),
        }
        // Last-but-one cause carries the wire JmapMethod::StateMismatch.
        let wire_seen = err
            .chain()
            .iter()
            .any(|c| matches!(c.wire(), Some(WireCause::Jmap(JmapMethod::StateMismatch))));
        assert!(wire_seen, "wire cause missing");
    }

    #[test]
    fn state_expiry_restarts_the_supplied_scope() {
        for (code, wire) in [
            ("cannotCalculateChanges", JmapMethod::CannotCalculateChanges),
            ("tooManyChanges", JmapMethod::TooManyChanges),
        ] {
            for operation in [
                AccountOperation::SyncChanges,
                AccountOperation::ScopeLifecycle,
            ] {
                let scope = CursorScope::Type(bifrost_types::ObjectType::Mailbox);
                let err = into_account_error(
                    method_error(code),
                    JmapErrorContext::state_cursor(operation, scope.clone()),
                );
                assert_eq!(
                    err.kind(),
                    &AccountErrorKind::SyncState(SyncStateErrorKind::CursorInvalid),
                );
                assert_eq!(
                    err.recovery(),
                    &RecoveryClass::Engine(bifrost_types::EngineDirective::RestartScope(scope)),
                );
                assert_eq!(err.operation(), Some(operation));
                assert!(err.chain().iter().any(
                    |cause| matches!(cause.wire(), Some(WireCause::Jmap(method)) if method == &wire,
                    )
                ));
            }
        }
    }

    #[test]
    fn state_expiry_on_a_stateless_request_is_a_contract_violation() {
        let scope = CursorScope::Type(bifrost_types::ObjectType::Email);
        for code in ["cannotCalculateChanges", "tooManyChanges"] {
            let err = into_account_error(
                method_error(code),
                JmapErrorContext::cursor(AccountOperation::SyncInventory, scope.clone()),
            );
            assert_eq!(
                err.kind(),
                &AccountErrorKind::Protocol(ProtocolErrorKind::ContractViolation),
                "{code}"
            );
            assert!(err.recovery().is_terminal(), "{code}");
            assert!(
                err.chain()
                    .iter()
                    .any(|cause| matches!(cause.wire(), Some(WireCause::Jmap(_)))),
                "{code}: the typed JMAP method cause must remain in the chain"
            );
        }
    }

    #[test]
    fn server_partial_fail_reconciles_for_send() {
        let err = into_account_error(
            method_error("serverPartialFail"),
            JmapErrorContext::new(AccountOperation::Send),
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse)
        );
        assert!(err.recovery().requires_reconciliation());
    }

    #[test]
    fn server_partial_fail_retries_for_idempotent_update() {
        let err = into_account_error(
            method_error("serverPartialFail"),
            JmapErrorContext::new(AccountOperation::UpdateFlags),
        );
        assert!(err.recovery().is_retryable());
    }

    #[test]
    fn forbidden_maps_to_no_permission() {
        let err = into_account_error(
            method_error("forbidden"),
            JmapErrorContext::new(AccountOperation::UpdateFlags),
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Authorization(AccessErrorKind::PermissionDenied)
        );
        assert!(err.recovery().is_terminal());
        assert!(matches!(err.recovery(), RecoveryClass::NoPermission { .. }));
    }

    #[test]
    fn shared_account_permission_loss_derives_disable_scope() {
        use bifrost_types::{EngineDirective, PrincipalId};
        let scope = CursorScope::Folder(super::super::foreign::encode_foreign("acct-9", "mbx-3"));
        let owner = PrincipalId("acct-9".to_string());
        let err = shared_scope_error(
            method_error("forbidden"),
            &scope,
            Some(&owner),
            JmapErrorContext::cursor(AccountOperation::SyncChanges, scope.clone()),
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::SyncState(SyncStateErrorKind::ScopeRevoked)
        );
        assert_eq!(
            *err.recovery(),
            RecoveryClass::Engine(EngineDirective::DisableScope(scope.clone()))
        );
        assert_eq!(err.scope(), Some(&ErrorScope::Cursor(scope)));
        let original = std::error::Error::source(&err)
            .unwrap()
            .downcast_ref::<AccountError>()
            .unwrap();
        assert_eq!(
            original.kind(),
            &AccountErrorKind::Authorization(AccessErrorKind::PermissionDenied),
        );
        assert_eq!(err.protocol(), original.protocol());
        assert!(
            original
                .chain()
                .iter()
                .all(|cause| { err.chain().iter().any(|retained| retained == cause) })
        );
    }

    #[test]
    fn primary_account_permission_loss_stays_terminal() {
        // A primary scope passes no owner: the same `forbidden` stays
        // terminal `NoPermission`, not quarantine.
        let scope = CursorScope::Type(bifrost_types::ObjectType::Email);
        let err = shared_scope_error(
            method_error("forbidden"),
            &scope,
            None,
            JmapErrorContext::cursor(AccountOperation::SyncChanges, scope.clone()),
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Authorization(AccessErrorKind::PermissionDenied)
        );
        assert!(err.recovery().is_terminal());
        assert!(matches!(err.recovery(), RecoveryClass::NoPermission { .. }));
    }

    #[test]
    fn unknown_method_requires_capability_rediscovery() {
        let err = into_account_error(
            method_error("unknownMethod"),
            JmapErrorContext::new(AccountOperation::Search),
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::SyncState(bifrost_types::SyncStateErrorKind::CapabilityChanged)
        );
        assert_eq!(
            err.recovery(),
            &RecoveryClass::Engine(bifrost_types::EngineDirective::RestartAccount)
        );
    }

    #[test]
    fn jmap_limit_problem_payload_refusals_do_not_retry_or_throttle() {
        for limit in [
            "maxSizeRequest",
            "maxCallsInRequest",
            "maxObjectsIn",
            "maxObjectsInGet",
            "maxObjectsInSet",
        ] {
            for status in [400, 413] {
                let body = serde_json::to_vec(&serde_json::json!({
                    "type": "urn:ietf:params:jmap:error:limit",
                    "limit": limit,
                }))
                .unwrap();
                let net_error = net_status(
                    reqwest::StatusCode::from_u16(status).unwrap(),
                    retry_after_headers("120"),
                    body.into(),
                    tokio::time::Instant::now(),
                );
                let err = into_account_error(
                    from_net(net_error),
                    JmapErrorContext::new(AccountOperation::Send),
                );
                assert_eq!(
                    err.kind(),
                    &AccountErrorKind::Request(RequestErrorKind::PayloadTooLarge),
                    "{limit}, HTTP {status}"
                );
                assert!(matches!(err.recovery(), RecoveryClass::ProviderRefused));
                assert!(matches!(
                    err.chain().iter().next(),
                    Some(Cause::Request(RequestCause::PayloadTooLarge { .. }))
                ));
                assert!(
                    err.chain().iter().any(|cause| matches!(
                        cause.wire(),
                        Some(WireCause::Jmap(JmapMethod::Limit))
                    ))
                );
                assert_eq!(err.telemetry_fields().throttle_scope, None);
                assert!(err.throttle_budgets().is_empty());
            }
        }
    }

    #[test]
    fn jmap_limit_problem_without_http_status_uses_the_named_limit() {
        for (limit, expected) in [
            (
                "maxSizeRequest",
                AccountErrorKind::Request(RequestErrorKind::PayloadTooLarge),
            ),
            (
                "maxConcurrentRequests",
                AccountErrorKind::Server(ServerErrorKind::RateLimited),
            ),
            (
                "maxConcurrentUpload",
                AccountErrorKind::Server(ServerErrorKind::RateLimited),
            ),
        ] {
            let err = into_account_error(
                crate::Error::Problem {
                    details: Box::new(ProblemDetails::new(
                        ProblemType::JMAP(JMAPError::Limit),
                        None,
                        None,
                        None,
                        Some(limit.to_owned()),
                        Some("request-1".to_owned()),
                    )),
                    transport: None,
                },
                JmapErrorContext::new(AccountOperation::Send),
            );
            assert_eq!(err.kind(), &expected, "{limit}");
            assert!(
                err.support_consented()
                    .support_text
                    .iter()
                    .any(|s| s.contains(limit))
            );
        }
    }

    #[test]
    fn concurrent_upload_limit_overrides_http_input_error() {
        let err = into_account_error(
            from_net(net_status(
                reqwest::StatusCode::BAD_REQUEST,
                retry_after_headers("120"),
                br#"{"type":"urn:ietf:params:jmap:error:limit","limit":"maxConcurrentUpload"}"#
                    .as_slice()
                    .into(),
                tokio::time::Instant::now(),
            )),
            JmapErrorContext::new(AccountOperation::Send),
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Server(ServerErrorKind::RateLimited)
        );
        // Budgets are attached only when the policy configures one, so pin
        // the recovery class instead, as the maxConcurrentRequests tests do.
        assert!(matches!(err.recovery(), RecoveryClass::Retry(_)));
    }

    #[test]
    fn jmap_limit_problem_with_unknown_or_missing_limit_uses_status_fallback() {
        for limit in [None, Some("futureLimit")] {
            for (status, expected) in [
                (
                    Some(413),
                    AccountErrorKind::Request(RequestErrorKind::PayloadTooLarge),
                ),
                (
                    Some(400),
                    AccountErrorKind::Request(RequestErrorKind::Malformed),
                ),
                (None, AccountErrorKind::Protocol(ProtocolErrorKind::Unknown)),
            ] {
                let err = into_account_error(
                    crate::Error::Problem {
                        details: Box::new(ProblemDetails::new(
                            ProblemType::JMAP(JMAPError::Limit),
                            status,
                            None,
                            None,
                            limit.map(str::to_owned),
                            None,
                        )),
                        transport: None,
                    },
                    JmapErrorContext::new(AccountOperation::Send),
                );
                assert_eq!(err.kind(), &expected, "{limit:?}, status {status:?}");
                assert_eq!(err.telemetry_fields().throttle_scope, None);
            }
        }
    }

    #[test]
    fn jmap_limit_problem_maps_rate_limited() {
        let err = into_account_error(
            problem_with_status(ProblemType::JMAP(JMAPError::Limit), Some(429)),
            JmapErrorContext::new(AccountOperation::Send),
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Server(ServerErrorKind::RateLimited)
        );
        match err.recovery() {
            RecoveryClass::Retry(advice) => {
                assert_eq!(advice.throttle_scope, Some(ThrottleScope::Account));
            }
            // Acknowledged + non-idempotent Send is still retryable
            // because the server rejected before commit (the 429 is
            // an acknowledged terminal response, no side effect).
            other => panic!("expected Retry, got {other:?}"),
        }
    }

    /// A session naming no primary account for the capability a request
    /// needs is refused before a byte is sent, and what is missing is the
    /// server's offer, not the credential: `Unsupported` of the caller's own
    /// operation. It used to derive `AuthLost`, whose remediation
    /// (re-authorize) cannot add an account to the session. Both call sites
    /// are covered: the open-time `primary_account::<Mail>()` lookup
    /// (`Discover`) and `Request::call` on an empty default account id.
    #[test]
    fn no_primary_account_is_unsupported_not_auth_lost() {
        for operation in [AccountOperation::Discover, AccountOperation::SyncInventory] {
            let err = into_account_error(
                crate::Error::NoPrimaryAccount {
                    capability: "urn:ietf:params:jmap:mail",
                },
                JmapErrorContext::new(operation).with_scope(ErrorScope::Account),
            );
            assert_eq!(
                err.kind(),
                &AccountErrorKind::Unsupported(operation),
                "{operation:?}"
            );
            assert_eq!(
                err.recovery(),
                &RecoveryClass::Unsupported(operation),
                "{operation:?}"
            );
            assert!(
                !matches!(
                    err.suggested_remediation(),
                    Some(bifrost_types::RemediationAction::Reauthorize { challenge: None })
                ),
                "{operation:?}: re-authorizing cannot add a primary account"
            );
        }
    }

    /// A URL the server published in its session is the provider's
    /// malformed response: `Protocol(ContractViolation)`, the lane
    /// `MalformedCapability` takes, with the property in the diagnostic. The
    /// caller's own unusable URL (`InvalidUrl`) stays `Request(Malformed)`;
    /// before the split, server URLs were filed there too and told the
    /// operator to fix a request the client never made.
    #[test]
    fn a_malformed_session_url_is_the_providers_fault_not_the_callers() {
        let err = into_account_error(
            crate::Error::MalformedSessionUrl {
                property: "uploadUrl",
                detail: "unterminated parameter in URL template: https://x/{accountId".to_string(),
            },
            JmapErrorContext::new(AccountOperation::Discover).with_scope(ErrorScope::Account),
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::ContractViolation)
        );
        assert_eq!(err.recovery(), &RecoveryClass::ProviderContractViolation);
        assert!(
            err.chain().iter().any(|cause| matches!(cause.wire(), Some(WireCause::MalformedResponse { detail: Some(detail), .. })
                    if detail.value.contains("uploadUrl"))),
            "the diagnostic must name the session property"
        );

        let caller = into_account_error(
            crate::Error::InvalidUrl(
                "a pre-built transport client needs a session URL".to_string(),
            ),
            JmapErrorContext::new(AccountOperation::Discover),
        );
        assert_eq!(
            caller.kind(),
            &AccountErrorKind::Request(RequestErrorKind::Malformed)
        );
    }

    #[test]
    fn unregistered_foreign_scope_disables_scope() {
        use bifrost_types::EngineDirective;
        let scope =
            CursorScope::Folder(super::super::foreign::encode_foreign("acct-gone", "mbx-1"));
        let err = unregistered_foreign_scope(scope.clone(), AccountOperation::SyncChanges);
        assert_eq!(
            err.kind(),
            &AccountErrorKind::SyncState(SyncStateErrorKind::ScopeRevoked)
        );
        assert_eq!(
            *err.recovery(),
            RecoveryClass::Engine(EngineDirective::DisableScope(scope.clone()))
        );
        assert_eq!(err.scope(), Some(&ErrorScope::Cursor(scope)));
    }

    #[test]
    fn problem_status_401_maps_auth_lost() {
        let err = into_account_error(
            problem_with_status(ProblemType::Other("token".into()), Some(401)),
            JmapErrorContext::new(AccountOperation::SyncInventory),
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Authentication(AuthErrorKind::ReauthorizationRequired)
        );
        assert!(matches!(err.recovery(), RecoveryClass::AuthLost));
    }

    #[test]
    fn problem_not_json_maps_protocol_contract_violation() {
        // jmap-F2: the server's "not JSON" / "not request" complaints
        // describe a protocol contract violation, not a client bug. The
        // local serializer would have caught any client-side malformed
        // JSON before sending; if the server insists otherwise, that is
        // a server-side conformance failure.
        let err = into_account_error(
            problem_with_status(ProblemType::JMAP(JMAPError::NotJSON), Some(400)),
            JmapErrorContext::new(AccountOperation::Send),
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::ContractViolation)
        );
    }

    #[test]
    fn response_decode_maps_protocol_parse_failed() {
        let json_err = serde_json::from_str::<serde_json::Value>("not json").unwrap_err();
        let err = into_account_error(
            crate::Error::EnvelopeDecode(json_err),
            JmapErrorContext::new(AccountOperation::SyncInventory),
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::ParseFailed)
        );
        let attempt = |err: &AccountError| {
            err.chain().iter().find_map(|cause| match cause {
                Cause::Attempt(attempt) => Some(attempt.transmission_state),
                _ => None,
            })
        };
        // Decode provenance proves an answer at every operation boundary.
        assert_eq!(err.recovery(), &RecoveryClass::ProviderContractViolation);
        assert_eq!(attempt(&err), Some(TransmissionState::Acknowledged));
        let ctx = JmapErrorContext::send(AccountOperation::Send);
        let json_err = serde_json::from_str::<serde_json::Value>("not json").unwrap_err();
        let err = into_account_error(crate::Error::EnvelopeDecode(json_err), ctx);
        assert_eq!(attempt(&err), Some(TransmissionState::Acknowledged));
    }

    #[test]
    fn result_decode_retains_call_identity_and_missing_fields_are_distinct() {
        let error = into_account_error(
            crate::Error::ResultDecode {
                call_id: "call-7".to_string(),
                source: serde_json::from_str::<serde_json::Value>("bad json").unwrap_err(),
            },
            JmapErrorContext::new(AccountOperation::SyncInventory),
        );
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::ParseFailed)
        );
        assert!(error.chain().iter().any(|cause| matches!(cause.wire(), Some(WireCause::MalformedResponse { detail: Some(detail), .. })
                if detail.as_str().contains("call-7"))));
        let missing = into_account_error(
            crate::Error::MissingResponseField("Email/get.state"),
            JmapErrorContext::new(AccountOperation::SyncInventory),
        );
        assert_eq!(
            missing.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::MissingField)
        );
    }

    #[test]
    fn set_not_found_for_collections_is_typed_without_inventing_an_object() {
        for (scope, resource) in [
            (ErrorScope::CalendarCollection, ResourceKind::Calendar),
            (ErrorScope::ContactCollection, ResourceKind::Contact),
        ] {
            let set: SetError<String> = serde_json::from_str(r#"{"type":"notFound"}"#).unwrap();
            let err = set_error_to_account_error(
                set,
                JmapErrorContext::new(AccountOperation::HydrateMessage),
                Some(scope),
            );
            assert_eq!(err.kind(), &AccountErrorKind::NotFound(resource));
            assert!(err.chain().iter().any(|cause| matches!(
                cause,
                Cause::Request(RequestCause::NotFound { what, id: None, .. }) if *what == resource
            )));
        }
    }

    #[test]
    fn set_not_found_with_message_scope_maps_not_found() {
        let set: SetError<String> = serde_json::from_str(r#"{"type":"notFound"}"#).unwrap();
        let err = set_error_to_account_error(
            set,
            JmapErrorContext::new(AccountOperation::HydrateMessage),
            Some(ErrorScope::Message { id: "msg-1".into() }),
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::NotFound(ResourceKind::Message)
        );
    }

    #[test]
    fn set_rate_limit_maps_rate_limited() {
        let set: SetError<String> = serde_json::from_str(r#"{"type":"rateLimit"}"#).unwrap();
        let err = set_error_to_account_error(
            set,
            JmapErrorContext::new(AccountOperation::UpdateFlags),
            None,
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Server(ServerErrorKind::RateLimited)
        );
    }

    #[cfg(feature = "websockets")]
    #[test]
    fn websocket_subprotocol_maps_capability_changed() {
        let err = into_account_error(
            crate::Error::WebSocketSetup(crate::WebSocketSetupError::Subprotocol(
                "server did not accept jmap".to_string(),
            )),
            JmapErrorContext::new(AccountOperation::PushSubscribe),
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::SyncState(SyncStateErrorKind::CapabilityChanged)
        );
    }

    #[test]
    fn live_mail_set_skips_notfound_for_bulk_destroy() {
        let set: SetError<String> = serde_json::from_str(r#"{"type":"notFound"}"#).unwrap();
        let outcome = super::super::mail_set::classify_set_response(
            Err(crate::Error::Set(set)),
            bifrost_types::ObjectId("msg-1".into()),
            AccountOperation::BulkDestroy,
        );
        assert!(matches!(
            outcome,
            ItemOutcome::Succeeded(BatchSuccess {
                output: MutationSuccess::Skipped,
                ..
            })
        ));
    }

    #[test]
    fn live_mail_set_fails_for_real_error() {
        let set: SetError<String> = serde_json::from_str(r#"{"type":"rateLimit"}"#).unwrap();
        let outcome = super::super::mail_set::classify_set_response(
            Err(crate::Error::Set(set)),
            bifrost_types::ObjectId("msg-2".into()),
            AccountOperation::UpdateFlags,
        );
        match outcome {
            ItemOutcome::Failed(failure) => {
                assert_eq!(failure.item.0, "msg-2");
                assert_eq!(
                    failure.error.kind(),
                    &AccountErrorKind::Server(ServerErrorKind::RateLimited)
                );
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    /// jmap-N2: `SetErrorType::Other` carries the actual wire code so
    /// `JmapMethod::Unknown { code }` reflects what the server sent,
    /// instead of synthesizing a placeholder `"other"` literal.
    #[test]
    fn set_error_other_preserves_wire_code() {
        let set: SetError<String> = serde_json::from_str(r#"{"type":"someNovelCode"}"#).unwrap();
        let err = set_error_to_account_error(
            set,
            JmapErrorContext::new(AccountOperation::UpdateFlags),
            None,
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::Unknown)
        );
        let mut saw_real_code = false;
        for cause in err.chain().iter() {
            if let Some(WireCause::Jmap(JmapMethod::Unknown { code })) = cause.wire() {
                saw_real_code = true;
                assert_eq!(code, "someNovelCode");
                assert_ne!(code, "other", "must not synthesize the 'other' placeholder");
            }
        }
        assert!(
            saw_real_code,
            "Unknown wire cause with the real code missing"
        );
    }

    /// jmap-N1: `terminated_unsupported(op, scope, reason, msg)` carries the
    /// caller's operation. The pre-fix helper hard-coded
    /// `AccountOperation::Discover`, mis-classifying every stream that
    /// emitted an unsupported event.
    #[test]
    fn terminated_unsupported_threads_operation() {
        let event = terminated_unsupported::<()>(
            AccountOperation::SyncInventory,
            Some(ErrorScope::Cursor(CursorScope::Type(
                bifrost_types::ObjectType::Thread,
            ))),
            bifrost_types::UnsupportedReason::CursorScope,
            "JMAP thread inventory is derived from Email inventory",
        );
        match event {
            SyncEvent::Terminated(err) => {
                assert_eq!(
                    err.kind(),
                    &AccountErrorKind::Unsupported(AccountOperation::SyncInventory)
                );
                assert_eq!(err.operation(), Some(AccountOperation::SyncInventory));
            }
            other => panic!("expected Terminated, got {other:?}"),
        }
    }

    /// jmap-N1 follow-on: pagination overflows reclassify as
    /// `Protocol(ContractViolation)` because the server response shape
    /// is incompatible with the request; "unsupported" was the wrong
    /// consumer-facing classification.
    #[test]
    fn terminated_contract_violation_classifies_pagination_overflow() {
        let event = terminated_contract_violation::<()>(
            AccountOperation::SyncInventory,
            Some(ErrorScope::Cursor(CursorScope::Type(
                bifrost_types::ObjectType::Email,
            ))),
            "JMAP inventory position overflowed",
        );
        match event {
            SyncEvent::Terminated(err) => {
                assert_eq!(
                    err.kind(),
                    &AccountErrorKind::Protocol(ProtocolErrorKind::ContractViolation)
                );
                assert!(err.recovery().is_terminal());
            }
            other => panic!("expected Terminated, got {other:?}"),
        }
    }

    /// jmap-D1: WebSocket pre-handshake failures classify as
    /// `Transport(Network)` with `Attempt(Unsent)`, not
    /// `Protocol(PartialResponse) + Acknowledged`.
    #[cfg(feature = "websockets")]
    #[test]
    fn websocket_handshake_classifies_as_transport_network_unsent() {
        // Construct a `tokio_websockets::Error` indirectly via a known
        // failure path. We can't easily build one directly, so synthesize
        // the classification helper and assert its shape.
        let ctx = JmapErrorContext::new(AccountOperation::PushSubscribe);
        let err = websocket_handshake_error(
            tokio_websockets::Error::Io(std::io::Error::other("handshake aborted")),
            ctx,
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Transport(TransportErrorKind::Network)
        );
        let mut saw_unsent = false;
        for cause in err.chain().iter() {
            if let Cause::Attempt(attempt) = cause
                && attempt.transmission_state == TransmissionState::Unsent
            {
                saw_unsent = true;
            }
        }
        assert!(saw_unsent, "expected Attempt(Unsent) on the chain");
        match err.recovery() {
            RecoveryClass::Retry(advice) => {
                assert_eq!(advice.disposition, RetryDisposition::SameRequest);
            }
            other => panic!("expected Retry::SameRequest, got {other:?}"),
        }
    }

    #[cfg(feature = "websockets")]
    #[test]
    fn proxy_connect_authentication_is_a_proxy_credential_failure() {
        let err = into_account_error(
            proxy_tunnel_handshake_error(
                bifrost_net::proxy::TunnelError::ProxyAuthenticationRequired,
            ),
            JmapErrorContext::new(AccountOperation::PushSubscribe),
        );

        assert_eq!(
            err.kind(),
            &AccountErrorKind::Transport(TransportErrorKind::ProxyAuthentication)
        );
        assert_eq!(err.recovery(), &RecoveryClass::ProxyCredentialsRejected);
        assert!(err.recovery().is_terminal());
        assert_eq!(err.telemetry_fields().status, Some(407));
        assert_eq!(
            err.suggested_remediation(),
            Some(&bifrost_types::RemediationAction::CheckProxySettings)
        );
        assert!(err.chain().iter().any(|cause| matches!(
            cause,
            Cause::Attempt(attempt)
                if attempt.transmission_state == TransmissionState::Unsent
        )));
    }

    #[cfg(feature = "websockets")]
    #[test]
    fn proxy_tls_failure_is_a_tls_transport_error() {
        let err = into_account_error(
            proxy_tunnel_handshake_error(bifrost_net::proxy::TunnelError::ProxyTls {
                source: Box::new(std::io::Error::other("certificate rejected")),
            }),
            JmapErrorContext::new(AccountOperation::PushSubscribe),
        );

        assert_eq!(
            err.kind(),
            &AccountErrorKind::Transport(TransportErrorKind::Tls)
        );
        assert!(matches!(
            err.recovery(),
            RecoveryClass::Retry(advice)
                if advice.disposition == RetryDisposition::SameRequest
        ));
        assert!(err.chain().iter().any(|cause| matches!(
            cause,
            Cause::Attempt(attempt)
                if attempt.transmission_state == TransmissionState::Unsent
        )));
    }

    #[cfg(feature = "websockets")]
    #[test]
    fn proxy_connect_refusal_preserves_status_and_server_recovery() {
        let err = into_account_error(
            proxy_tunnel_handshake_error(bifrost_net::proxy::TunnelError::ProxyRefused {
                status: 403,
            }),
            JmapErrorContext::new(AccountOperation::PushSubscribe),
        );

        assert_eq!(
            err.kind(),
            &AccountErrorKind::Server(ServerErrorKind::Error { status: Some(403) })
        );
        assert_eq!(err.telemetry_fields().status, Some(403));
        assert_eq!(err.recovery(), &RecoveryClass::ProviderRefused);
        assert!(err.chain().iter().any(|cause| matches!(
            cause,
            Cause::Attempt(attempt)
                if attempt.transmission_state == TransmissionState::Unsent
        )));
    }

    /// jmap-D1: WebSocket post-handshake (runtime) failures classify as
    /// `Protocol(PartialResponse)` with `Attempt(Acknowledged)`.
    #[cfg(feature = "websockets")]
    #[test]
    fn websocket_runtime_classifies_as_protocol_partial_response_acknowledged() {
        let ctx = JmapErrorContext::new(AccountOperation::PushSubscribe);
        let err = websocket_runtime_error("WebSocket stream closed", ctx);
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse)
        );
        let mut saw_acknowledged = false;
        for cause in err.chain().iter() {
            if let Cause::Attempt(attempt) = cause
                && attempt.transmission_state == TransmissionState::Acknowledged
            {
                saw_acknowledged = true;
            }
        }
        assert!(
            saw_acknowledged,
            "expected Attempt(Acknowledged) on the chain"
        );
    }

    fn transmission_state(err: &AccountError) -> Option<TransmissionState> {
        err.chain().iter().find_map(|cause| match cause {
            Cause::Attempt(attempt) => Some(attempt.transmission_state),
            _ => None,
        })
    }

    /// A frame the library refused to queue on a closed stream reached
    /// nobody. It used to classify with the read side as
    /// `Protocol(PartialResponse)` + `Acknowledged`, which for a
    /// non-idempotent operation derives a `PartialCompletionSignal`
    /// reconcile of a write that never left the process.
    #[cfg(feature = "websockets")]
    #[test]
    fn a_frame_refused_on_a_closed_websocket_is_an_unsent_transport_failure() {
        let err = into_account_error(
            crate::Error::WebSocketSend(tokio_websockets::Error::AlreadyClosed),
            JmapErrorContext::new(AccountOperation::PushSubscribe),
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Transport(TransportErrorKind::Network)
        );
        assert_eq!(transmission_state(&err), Some(TransmissionState::Unsent));
        match err.recovery() {
            RecoveryClass::Retry(advice) => {
                assert_eq!(advice.disposition, RetryDisposition::SameRequest);
            }
            other => panic!("an unsent frame is replayable, got {other:?}"),
        }
    }

    /// An I/O failure while flushing may have put part of the frame on the
    /// wire, so it is `InFlight`: the operation's idempotency decides
    /// between replay and read-back, not a fabricated acknowledgement.
    #[cfg(feature = "websockets")]
    #[test]
    fn a_frame_write_that_failed_mid_flush_is_an_in_flight_transport_failure() {
        let err = into_account_error(
            crate::Error::WebSocketSend(tokio_websockets::Error::Io(std::io::Error::from(
                std::io::ErrorKind::BrokenPipe,
            ))),
            JmapErrorContext::new(AccountOperation::Send),
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Transport(TransportErrorKind::Network)
        );
        assert_eq!(transmission_state(&err), Some(TransmissionState::InFlight));
        assert!(
            matches!(err.recovery(), RecoveryClass::Reconcile(_)),
            "a non-idempotent write lost mid-flight is read back, got {:?}",
            err.recovery()
        );
    }

    /// Every `type` string RFC 8620 s3.6.2 defines for a method-level
    /// error, plus an unregistered one.
    const METHOD_ERROR_CODES: &[&str] = &[
        "serverUnavailable",
        "serverFail",
        "serverPartialFail",
        "unknownMethod",
        "invalidArguments",
        "invalidResultReference",
        "forbidden",
        "accountNotFound",
        "accountNotSupportedByMethod",
        "accountReadOnly",
        "requestTooLarge",
        "cannotCalculateChanges",
        "stateMismatch",
        "alreadyExists",
        "fromAccountNotFound",
        "fromAccountNotSupportedByMethod",
        "anchorNotFound",
        "unsupportedSort",
        "unsupportedFilter",
        "tooManyChanges",
        "someCodeThisBuildHasNeverSeen",
    ];

    /// Every `SetError` `type` string the crate recognises, plus an
    /// unregistered one.
    const SET_ERROR_CODES: &[&str] = &[
        "forbidden",
        "overQuota",
        "tooLarge",
        "rateLimit",
        "notFound",
        "invalidPatch",
        "willDestroy",
        "invalidProperties",
        "singleton",
        "mailboxHasChild",
        "mailboxHasEmail",
        "blobNotFound",
        "tooManyKeywords",
        "tooManyMailboxes",
        "forbiddenFrom",
        "invalidEmail",
        "tooManyRecipients",
        "noRecipients",
        "invalidRecipients",
        "forbiddenMailFrom",
        "forbiddenToSend",
        "cannotUnsend",
        "alreadyExists",
        "invalidScript",
        "scriptIsActive",
        "someCodeThisBuildHasNeverSeen",
    ];

    fn assert_wire_shape(err: &AccountError, code: &str) {
        assert_eq!(err.protocol(), Some(Protocol::Jmap), "{code}");
        let mut saw_wire = false;
        let mut saw_acknowledged = false;
        for cause in err.chain().iter() {
            if let Some(WireCause::Jmap(method)) = cause.wire() {
                saw_wire = true;
                // The wire evidence is the only native code JMAP exports, so
                // it must be the spelling the server sent, not a collapsed one.
                assert_eq!(method.code(), code, "{code}: wire cause respells it");
            }
            match cause {
                Cause::Attempt(attempt)
                    if attempt.transmission_state == TransmissionState::Acknowledged =>
                {
                    saw_acknowledged = true;
                }
                _ => {}
            }
        }
        assert!(saw_wire, "{code}: no typed JMAP wire cause on the chain");
        assert!(
            saw_acknowledged,
            "{code}: a server-returned error crossed the side-effect boundary \
             and must carry Attempt(Acknowledged)"
        );
    }

    /// Total conformance sweep over the method-error code space. Every
    /// arm of `convert_method` ends in
    /// `try_build().expect("valid account error classification")`, so a
    /// contradictory transmission or effect evidence would panic in
    /// production rather than degrading.
    /// This pins that no code panics, that each carries the protocol,
    /// the caller's operation, a typed wire cause, and acknowledged
    /// transmission evidence, and that a scoped call keeps its scope.
    #[test]
    fn every_method_error_code_builds_a_well_formed_account_error() {
        let scope = CursorScope::Type(bifrost_types::ObjectType::Email);
        for code in METHOD_ERROR_CODES {
            let bare = into_account_error(
                method_error(code),
                JmapErrorContext::new(AccountOperation::SyncChanges),
            );
            assert_eq!(
                bare.operation(),
                Some(AccountOperation::SyncChanges),
                "{code}"
            );
            assert_eq!(bare.scope(), None, "{code}");
            assert_wire_shape(&bare, code);

            let scoped = into_account_error(
                method_error(code),
                JmapErrorContext::cursor(AccountOperation::SyncChanges, scope.clone()),
            );
            assert_eq!(
                scoped.scope(),
                Some(&ErrorScope::Cursor(scope.clone())),
                "{code}"
            );
            assert_wire_shape(&scoped, code);
        }
    }

    /// A cursor scope alone is not evidence that a method could return
    /// `anchorNotFound`: only an explicitly anchored query takes the restart
    /// lane. A scoped `/get` error remains a protocol contract violation.
    #[test]
    fn anchor_method_errors_need_an_anchored_query_and_cursor_scope() {
        let scope = CursorScope::Type(bifrost_types::ObjectType::Email);
        let scoped_get = into_account_error(
            method_error("anchorNotFound"),
            JmapErrorContext::cursor(AccountOperation::SyncInventory, scope.clone()),
        );
        assert_eq!(
            scoped_get.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::ContractViolation),
        );

        let anchored = into_account_error(
            method_error("anchorNotFound"),
            JmapErrorContext::anchored_cursor(AccountOperation::SyncInventory, scope.clone()),
        );
        assert_eq!(
            anchored.kind(),
            &AccountErrorKind::SyncState(SyncStateErrorKind::CursorInvalid),
        );
        assert_eq!(
            anchored.recovery(),
            &RecoveryClass::Engine(bifrost_types::EngineDirective::RestartScope(scope)),
        );
    }

    /// A method error naming an account the session no longer resolves
    /// is a capability shift, not a permission or protocol failure: the
    /// engine must reopen and re-run discovery.
    #[test]
    fn account_scoped_method_errors_reopen_the_account() {
        for code in [
            "accountNotFound",
            "fromAccountNotFound",
            "accountNotSupportedByMethod",
            "fromAccountNotSupportedByMethod",
        ] {
            let err = into_account_error(
                method_error(code),
                JmapErrorContext::new(AccountOperation::SyncChanges),
            );
            assert_eq!(
                err.kind(),
                &AccountErrorKind::SyncState(SyncStateErrorKind::CapabilityChanged),
                "{code}"
            );
            assert_eq!(
                err.recovery(),
                &RecoveryClass::Engine(bifrost_types::EngineDirective::RestartAccount),
                "{code}"
            );
        }
    }

    fn set_error(code: &str) -> SetError<String> {
        serde_json::from_str(&format!(r#"{{"type":"{code}"}}"#)).expect("set error parses")
    }

    /// Total conformance sweep over the set-error code space, in both
    /// scope shapes. Missing-resource signals without a resource identity
    /// must preserve their wire evidence rather than invent a target.
    #[test]
    fn every_set_error_code_builds_a_well_formed_account_error() {
        for code in SET_ERROR_CODES {
            let bare = set_error_to_account_error(
                set_error(code),
                JmapErrorContext::new(AccountOperation::UpdateFlags),
                None,
            );
            assert_eq!(
                bare.operation(),
                Some(AccountOperation::UpdateFlags),
                "{code}"
            );
            assert_wire_shape(&bare, code);

            let item_scope = ErrorScope::Message {
                id: ("msg-1".to_string()).into(),
            };
            let scoped = set_error_to_account_error(
                set_error(code),
                JmapErrorContext::new(AccountOperation::UpdateFlags),
                Some(item_scope.clone()),
            );
            assert_eq!(scoped.scope(), Some(&item_scope), "{code}");
            assert_wire_shape(&scoped, code);
        }
    }

    /// `/set` `notFound` only resolves to a typed `NotFound` when a scope
    /// names WHAT was missing. Without one there is no resource to report,
    /// and the classification falls back to a typed protocol-shape error
    /// rather than inventing a resource.
    #[test]
    fn set_not_found_without_a_scope_stays_a_protocol_shape_error() {
        let err = set_error_to_account_error(
            set_error("notFound"),
            JmapErrorContext::new(AccountOperation::UpdateFlags),
            None,
        );
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::Unknown)
        );
    }

    /// `blobNotFound` is a missing input, never the written object gone:
    /// with or without a Message item scope it is a precondition the caller
    /// decides on, and it never settles the message's absence.
    #[test]
    fn set_blob_not_found_is_a_missing_input_not_a_missing_subject() {
        for item_scope in [
            None,
            Some(ErrorScope::Message {
                id: "msg-1".to_string().into(),
            }),
        ] {
            let err = set_error_to_account_error(
                set_error("blobNotFound"),
                JmapErrorContext::new(AccountOperation::DraftCreate),
                item_scope.clone(),
            );
            assert_eq!(
                err.kind(),
                &AccountErrorKind::Request(RequestErrorKind::PreconditionFailed),
                "{item_scope:?}"
            );
            assert!(!err.permits_absence_inference(ResourceKind::Message));
            assert_eq!(err.scope(), item_scope.as_ref());
        }
    }

    /// The live mail-set boundary skips confirmed absent mail subjects
    /// under the shared operation policy. Every other
    /// operation must surface the miss as a failure - absorbing a
    /// `notFound` on a create or a send would report success for work
    /// the server never did.
    #[test]
    fn live_mail_set_absence_uses_subject_policy_and_retains_missing_blobs() {
        let absorbing = [
            AccountOperation::UpdateFlags,
            AccountOperation::BulkMove,
            AccountOperation::BulkDestroy,
            AccountOperation::SetKeyword,
            AccountOperation::SetIsRead,
            AccountOperation::SetImportance,
            AccountOperation::AddToContainer,
            AccountOperation::RemoveFromContainer,
        ];
        for operation in absorbing {
            for code in ["notFound", "blobNotFound"] {
                let outcome = super::super::mail_set::classify_set_response(
                    Err(crate::Error::Set(set_error(code))),
                    bifrost_types::ObjectId("msg-1".into()),
                    operation,
                );
                if code == "notFound" {
                    assert!(
                        matches!(
                            outcome,
                            ItemOutcome::Succeeded(BatchSuccess {
                                output: MutationSuccess::Skipped,
                                ..
                            })
                        ),
                        "{operation:?} / {code}"
                    );
                } else {
                    let ItemOutcome::Failed(failure) = outcome else {
                        panic!("{operation:?} must retain missing input content");
                    };
                    let error = failure.error;
                    // The missing input is not the subject: a failure that
                    // read as the message gone would invite a consumer to
                    // settle the edit as moot.
                    assert_eq!(
                        error.kind(),
                        &AccountErrorKind::Request(RequestErrorKind::PreconditionFailed),
                        "{operation:?}"
                    );
                    assert!(!error.permits_absence_inference(ResourceKind::Message));
                    assert!(error.chain().iter().any(|cause| matches!(
                        cause.wire(),
                        Some(WireCause::Jmap(JmapMethod::BlobNotFound))
                    )));
                    assert!(error.chain().iter().any(|cause| matches!(
                        cause,
                        Cause::Attempt(a) if a.transmission_state == TransmissionState::Acknowledged
                    )));
                }
            }
        }

        for operation in [
            AccountOperation::Send,
            AccountOperation::DraftCreate,
            AccountOperation::ContainerCreate,
            AccountOperation::EventUpdate,
        ] {
            let outcome = super::super::mail_set::classify_set_response(
                Err(crate::Error::Set(set_error("notFound"))),
                bifrost_types::ObjectId("msg-1".into()),
                operation,
            );
            assert!(
                matches!(outcome, ItemOutcome::Failed(_)),
                "{operation:?} must not absorb a notFound"
            );
        }
    }

    /// BITES the object scope on single-object PIM writes. The same per-item
    /// `notFound` is an unattributable `Protocol(Unknown)` through the
    /// unscoped adapter and a `NotFound` naming the contact or event through
    /// the scoped one the update, delete and RSVP doors use.
    #[test]
    #[cfg(any(feature = "contacts", feature = "calendars"))]
    fn a_scoped_pim_write_refusal_names_its_object() {
        for (operation, scope, resource) in [
            (
                AccountOperation::ContactUpdate,
                ErrorScope::Contact {
                    id: bifrost_types::ContactId("owner\u{1f}c1".into()),
                },
                bifrost_types::ResourceKind::Contact,
            ),
            (
                AccountOperation::EventRsvp,
                ErrorScope::Event {
                    id: bifrost_types::EventId("e1".into()),
                },
                bifrost_types::ResourceKind::Event,
            ),
        ] {
            let unscoped = answer_error(operation)(crate::Error::Set(set_error("notFound")));
            assert!(
                matches!(
                    unscoped.kind(),
                    bifrost_types::AccountErrorKind::Protocol(ProtocolErrorKind::Unknown)
                ),
                "{unscoped:?}"
            );
            let scoped = scoped_answer_error(operation, scope.clone())(crate::Error::Set(
                set_error("notFound"),
            ));
            assert_eq!(
                scoped.kind(),
                &bifrost_types::AccountErrorKind::NotFound(resource)
            );
            assert_eq!(scoped.scope(), Some(&scope));
        }
    }
}

#[cfg(test)]
mod unsupported_constructor_tests {
    use super::*;

    #[test]
    fn unsupported_constructor_stamps_protocol_and_kind() {
        let operation = bifrost_types::AccountOperation::Send;
        let protocol = bifrost_types::Protocol::Jmap;
        let error = unsupported_error(
            operation,
            Some(bifrost_types::ErrorScope::Account),
            bifrost_types::UnsupportedReason::OperationUnavailable,
            "unavailable",
        );
        assert_eq!(error.protocol(), Some(protocol));
        assert_eq!(error.operation(), Some(operation));
        assert_eq!(
            error.unsupported_reason(),
            Some(bifrost_types::UnsupportedReason::OperationUnavailable)
        );
        let flag = into_account_error(
            crate::Error::UnsupportedFlagOperation("wording is diagnostic only"),
            JmapErrorContext::new(AccountOperation::UpdateFlags),
        );
        assert_eq!(
            flag.unsupported_reason(),
            Some(bifrost_types::UnsupportedReason::FlagOperation)
        );

        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(operation)
        );
    }
}

#[cfg(test)]
mod replay_tests {
    use super::*;
    #[test]
    fn an_unanswered_id_from_a_guarded_set_reconciles() {
        for guarded in [true, false] {
            let error = set_id_unanswered(
                "Email/set",
                "m1",
                JmapErrorContext::new(AccountOperation::UpdateFlags),
                guarded,
            );
            if guarded {
                assert!(
                    matches!(error.recovery(), bifrost_types::RecoveryClass::Reconcile(a) if a.guidance.actions == [bifrost_types::ReconcileAction::CheckTarget])
                );
            } else {
                assert!(matches!(
                    error.recovery(),
                    bifrost_types::RecoveryClass::Retry(_)
                ));
            }
        }
    }
    /// The generic translation reads the actual request guard even when
    /// extraction uses no operation-specific mapper.
    #[test]
    fn an_unanswered_set_id_without_a_mapper_reconciles() {
        let error = into_account_error(
            crate::Error::IdUnanswered {
                id: "m1".into(),
                context: crate::core::answer::AnswerContext {
                    method: "Email/set",
                    guarded: true,
                    write: true,
                },
            },
            JmapErrorContext::new(AccountOperation::UpdateFlags),
        );
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse)
        );
        assert!(
            matches!(error.recovery(), bifrost_types::RecoveryClass::Reconcile(a) if a.guidance.actions == [bifrost_types::ReconcileAction::CheckTarget])
        );
    }
    /// A self-contradicting answer is uncertain on every lane: a guarded
    /// write and a create reconcile, a read retries. Never the retained
    /// refusal's class and never success.
    #[test]
    fn a_contradicted_id_is_uncertain_on_writes_and_reads() {
        let contradicted = |method, guarded, write| crate::Error::IdContradicted {
            id: "x1".into(),
            context: crate::core::answer::AnswerContext {
                method,
                guarded,
                write,
            },
            lanes: crate::core::answer::Lanes {
                success: true,
                refusal: true,
                not_found: false,
                repeated_success: false,
            },
        };
        let partial = AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse);

        let guarded = into_account_error(
            contradicted("Email/set", true, true),
            JmapErrorContext::new(AccountOperation::UpdateFlags),
        );
        assert_eq!(guarded.kind(), &partial);
        assert!(
            matches!(guarded.recovery(), bifrost_types::RecoveryClass::Reconcile(a) if a.guidance.actions == [bifrost_types::ReconcileAction::CheckTarget]),
            "{guarded:?}"
        );

        let create = into_account_error(
            contradicted("SieveScript/set", false, true),
            JmapErrorContext::new(AccountOperation::FilterCreate),
        );
        assert_eq!(create.kind(), &partial);
        assert!(
            matches!(
                create.recovery(),
                bifrost_types::RecoveryClass::Reconcile(_)
            ),
            "{create:?}"
        );

        let read = into_account_error(
            contradicted("Email/get", false, false),
            JmapErrorContext::new(AccountOperation::OpenRawRfc822),
        );
        assert_eq!(read.kind(), &partial);
        assert!(
            !matches!(read.recovery(), bifrost_types::RecoveryClass::Reconcile(_)),
            "{read:?}"
        );
    }

    /// BITES the whole-call contradiction's evidence. A write the server
    /// answered twice reaches `SetProgress::call_failure`, which reads the
    /// leaf alone: an unguarded keyword patch must read `Uncertain` there,
    /// not a same-request retry of an unapplied write. A guarded one
    /// reconciles; a read retries.
    #[test]
    fn a_call_answered_twice_is_an_uncertain_write_and_a_retryable_read() {
        let contradicted = |method, guarded, write| crate::Error::CallContradicted {
            call_id: "s0".into(),
            context: crate::core::answer::AnswerContext {
                method,
                guarded,
                write,
            },
        };
        let partial = AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse);
        for guarded in [false, true] {
            let write = into_account_error(
                contradicted("Email/set", guarded, true),
                JmapErrorContext::new(AccountOperation::UpdateFlags),
            );
            assert_eq!(write.kind(), &partial);
            assert_eq!(
                bifrost_types::Application::from_leaf(&write),
                bifrost_types::Application::Uncertain,
                "guarded {guarded}: {write:?}"
            );
            if guarded {
                assert!(
                    matches!(write.recovery(), bifrost_types::RecoveryClass::Reconcile(_)),
                    "{write:?}"
                );
            }
        }
        let read = into_account_error(
            contradicted("Email/get", false, false),
            JmapErrorContext::new(AccountOperation::OpenRawRfc822),
        );
        assert_eq!(read.kind(), &partial);
        assert!(
            matches!(read.recovery(), bifrost_types::RecoveryClass::Retry(_)),
            "{read:?}"
        );
    }

    #[tokio::test]
    async fn a_dropped_set_reconciles_under_an_idempotent_operation() {
        let script = bifrost_net::test_support::ScriptedDispatch::new([
            bifrost_net::test_support::Canned::Error(bifrost_net::Error::Network {
                message: "lost".into(),
                transmission_state: bifrost_types::TransmissionState::InFlight,
                source: None,
            }),
        ]);
        let transport = crate::transport_reqwest::ReqwestTransport::scripted_with_retry(
            &script,
            bifrost_net::RetryPolicy::disabled(),
        );
        let error = transport
            .api_request(
                "https://jmap.test/api",
                vec![],
                bifrost_net::ReplayPolicy::Never,
            )
            .await
            .unwrap_err();
        let error = into_account_error(
            crate::Error::from(error),
            JmapErrorContext::new(AccountOperation::UpdateFlags),
        );
        assert!(
            matches!(error.recovery(), bifrost_types::RecoveryClass::Reconcile(a) if a.guidance.actions == [bifrost_types::ReconcileAction::CheckTarget])
        );
    }
}

#[cfg(test)]
mod refusal_contract_tests {
    use super::*;
    use bifrost_types::RecoveryClass;

    #[test]
    fn local_call_budget_overflow_is_an_internal_fault() {
        let error = into_account_error(
            crate::Error::RequestCallLimit { max: 1 },
            JmapErrorContext::new(AccountOperation::Send),
        );
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Internal(InternalErrorKind::InvariantViolated)
        );
        assert_eq!(error.recovery(), &RecoveryClass::InternalFailure);
    }

    #[test]
    fn local_frame_and_upload_limits_are_payload_refusals() {
        for input in [
            crate::Error::RequestSizeLimit { max: 1, size: 2 },
            crate::Error::UploadSizeLimit { max: 1, size: 2 },
        ] {
            let error = into_account_error(input, JmapErrorContext::new(AccountOperation::Send));
            assert_eq!(
                error.kind(),
                &AccountErrorKind::Request(RequestErrorKind::PayloadTooLarge)
            );
            assert_eq!(error.recovery(), &RecoveryClass::ProviderRefused);
        }
    }

    #[test]
    fn wire_payload_and_precondition_refusals_retain_each_native_code() {
        for (codes, kind) in [
            (
                &[
                    "tooLarge",
                    "tooManyKeywords",
                    "tooManyMailboxes",
                    "tooManyRecipients",
                ][..],
                RequestErrorKind::PayloadTooLarge,
            ),
            (
                &[
                    "willDestroy",
                    "singleton",
                    "scriptIsActive",
                    "cannotUnsend",
                    "mailboxHasChild",
                    "mailboxHasEmail",
                ][..],
                RequestErrorKind::PreconditionFailed,
            ),
        ] {
            for code in codes {
                let native: SetError<String> =
                    serde_json::from_value(serde_json::json!({"type": code}))
                        .expect("native error");
                let error = into_account_error(
                    crate::Error::Set(native),
                    JmapErrorContext::new(AccountOperation::Send),
                );
                assert_eq!(error.kind(), &AccountErrorKind::Request(kind), "{code}");
                assert_eq!(error.recovery(), &RecoveryClass::ProviderRefused, "{code}");
                assert!(
                    error
                        .support_internal()
                        .chain
                        .iter()
                        .any(|cause| cause.native_code == Some(*code)),
                    "{code}"
                );
                assert!(error.chain().iter().any(|c| matches!(c, Cause::Attempt(a) if a.transmission_state == TransmissionState::Acknowledged)), "{code}");
            }
        }
        let method = serde_json::from_value(serde_json::json!({"type": "requestTooLarge"}))
            .expect("method error");
        let error = into_account_error(
            crate::Error::Method(method),
            JmapErrorContext::new(AccountOperation::Send),
        );
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Request(RequestErrorKind::PayloadTooLarge)
        );
    }
}

#[cfg(test)]
mod safe_decode_tests {
    use super::*;

    #[test]
    fn decode_exports_withhold_foreign_prose() {
        let marker = "password=echoed-credential";
        let decode = serde_json::from_value::<u64>(serde_json::json!(marker)).unwrap_err();
        let error = decode_error(
            decode,
            Some(marker.into()),
            &JmapErrorContext::new(AccountOperation::SyncChanges),
        );
        assert!(!format!("{error:?}").contains(marker));
        assert!(
            !error
                .support_consented()
                .support_text
                .iter()
                .any(|s| s.contains(marker))
        );
    }
}

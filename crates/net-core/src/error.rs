//! Typed errors surfaced by the HTTP transport and by OAuth token sources.
//!
//! Protocol crates map each variant onto their own typed errors and
//! recovery classes. The engine never sees this `Error` directly.
//!
//! The type lives here rather than beside the transport in `bifrost-net`
//! because `TokenSource` returns it, and the SMTP and IMAP clients, which
//! consume token sources but never speak HTTP, must not compile an HTTP
//! stack to name it. `Error::Status` carries the `http` crate's
//! `StatusCode` and `HeaderMap`, which are status and header vocabulary
//! only; reqwest re-exports the same types.

use std::sync::Arc;

use bifrost_types::{RetryHint, TransmissionState};
use bytes::Bytes;
use http::{StatusCode, header::HeaderMap};
use thiserror::Error;

/// Maximum body bytes captured in `Error::Status`. The terminal-error
/// path runs to completion regardless of body size, so a multi-megabyte
/// HTML error page would otherwise be moved into the typed error and
/// kept alive until the protocol crate dropped the error. 4 KB is large
/// enough to fit a typical JSON error envelope plus stack hint while
/// keeping the error allocation small.
pub const STATUS_BODY_CAP: usize = 4096;
/// Marker appended when `Error::Status::body` was truncated. Callers
/// that pattern-match the body for diagnostics can detect truncation
/// without an extra field on the variant.
const STATUS_BODY_TRUNCATED_MARKER: &[u8] = b" ... (truncated)";
#[doc(hidden)]
pub const STATUS_BODY_TIMEOUT_MARKER: &[u8] = b" ... (body read timed out)";
#[doc(hidden)]
pub const STATUS_BODY_CONNECTION_MARKER: &[u8] = b" ... (body read failed)";

/// Final HTTP response evidence preserved for retry-budget,
/// rate-limit, and repeated-auth failures. `body` is capped with the
/// same policy as `Error::Status`.
///
/// Deliberately NOT `#[non_exhaustive]`: this is crate-produced EVIDENCE that
/// consumers read, not configuration they build, so sealing it would only stop
/// a consumer from pattern-matching what this crate handed them.
/// `NetErrorContext` is likewise unsealed for the mirror-image reason - it is
/// consumer-constructed and has no constructor. Both are considered; an audit
/// that flags either as a missing seal has found the intended state.
#[derive(Clone)]
pub struct FinalResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
    /// The response's `Retry-After`, resolved once when its headers
    /// arrived (`crate::retry_after::retry_after_hint`). Readers take this
    /// rather than reparsing `headers`: a reparse later anchors a
    /// delta-seconds hint at the reader's moment and restarts the
    /// server's clock.
    pub retry_after: Option<bifrost_types::RetryHint>,
}

impl FinalResponse {
    /// Evidence for a response whose headers arrived at `received`.
    #[must_use]
    pub fn received(
        status: StatusCode,
        headers: HeaderMap,
        body: Bytes,
        received: tokio::time::Instant,
    ) -> Self {
        let retry_after = crate::retry_after::retry_after_hint(&headers, received);
        Self {
            status,
            headers,
            body,
            retry_after,
        }
    }
}

// A server can echo credentials in any header or body, including on failure.
impl std::fmt::Debug for FinalResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FinalResponse")
            .field("status", &self.status)
            .field("header_names", &self.headers.keys().collect::<Vec<_>>())
            .field("header_count", &self.headers.len())
            .field("body_bytes", &self.body.len())
            .finish()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RangeFailureKind {
    LocalInvalid,
    ResponseNotPartial,
    MissingContentRange,
    ContentRangeMismatch,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum MalformedRedirectKind {
    InvalidLocationEncoding,
    UnresolvableLocation,
}

/// Truncate a response body to at most `STATUS_BODY_CAP` bytes,
/// appending a visible marker when truncation occurred. Used by the
/// retry loop before constructing `Error::Status` so terminal errors
/// do not retain megabyte-sized response payloads.
#[must_use]
pub fn cap_status_body(body: Bytes) -> Bytes {
    if body.len() <= STATUS_BODY_CAP {
        return body;
    }
    let mut buf = Vec::with_capacity(STATUS_BODY_CAP + STATUS_BODY_TRUNCATED_MARKER.len());
    buf.extend_from_slice(&body[..STATUS_BODY_CAP]);
    buf.extend_from_slice(STATUS_BODY_TRUNCATED_MARKER);
    Bytes::from(buf)
}

/// Why the transport stopped retrying a response.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RetryStopReason {
    AttemptBudget,
    ReplayForbidden,
    /// The wait before the next attempt was longer than the transport
    /// absorbs, or would have outlived the request's deadline. The caller
    /// owns that wait; the final response carries the server's hint.
    ServerWait,
}

/// Errors returned by `Net`, `AccountNet`, and `RequestBuilder`.
///
/// Marked `#[non_exhaustive]` to allow new variants without breaking
/// downstream matches.
#[non_exhaustive]
#[derive(Error)]
pub enum Error {
    /// A protocol hook refused a target before dispatch. The shared attempt
    /// envelope still retains earlier responses and possible commits.
    #[error("request hop policy refused the target: {0}")]
    HopPolicy(Box<bifrost_types::AccountError>),

    /// Local refusal before a wire attempt. Prior outcomes are retained in
    /// order; an empty list is the only case with no dispatched attempt.
    #[error("request refused by local hold")]
    LocalHold {
        key: String,
        held: crate::Held,
        evidence: crate::RequestEvidence,
    },

    /// A later stage failed after earlier wire attempts. The terminal error
    /// describes that stage; earlier outcomes remain ordered and must be
    /// considered before deciding whether the logical operation is replayable.
    /// The evidence ledger retains MayHaveCommitted when a non-replayable
    /// request passed Unsent or received a status that may follow a commit.
    /// Its diagnostic history may be empty in that case.
    #[error("logical request failed after earlier attempts: {source}")]
    AttemptHistory {
        #[source]
        source: Box<Error>,
        evidence: crate::RequestEvidence,
    },

    /// Connect, reset, DNS, TLS handshake, or other transport-level
    /// failure surfaced by the underlying HTTP stack. The source is
    /// boxed so the public surface does not leak the `hyper` /
    /// `reqwest` error types directly.
    #[error("network error: {message}")]
    Network {
        /// Human-readable description of the underlying failure.
        message: String,
        /// Whether bytes crossed the target request boundary.
        transmission_state: TransmissionState,
        /// Boxed underlying error. Optional because some call sites
        /// synthesize a `Network` error without a backing source.
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync + 'static>>,
    },

    /// Per-request timeout elapsed.
    #[error("request timed out")]
    Timeout {
        /// Whether bytes crossed the target request boundary.
        transmission_state: TransmissionState,
    },

    /// TLS handshake or certificate validation failure. Kept distinct
    /// from `Network` so consumers can present trust-store-specific
    /// guidance without sniffing error strings.
    #[error("TLS error: {message}")]
    Tls {
        /// Description of the TLS failure.
        message: String,
        /// Whether bytes crossed the target request boundary.
        transmission_state: TransmissionState,
    },

    /// The selected HTTP proxy answered the CONNECT for an HTTPS origin with
    /// 407: it requires, or refused, the proxy credentials. Nothing reached
    /// the origin. Never replayed: a retry re-sends the rejected (often
    /// directory) password and risks a lockout, so this classifies as the
    /// terminal `Transport(ProxyAuthentication)`, not a transient network
    /// failure. Carries no foreign source, which could quote the request URL.
    ///
    /// Also returned without dialing when this Net already latched the
    /// route's credential as refused (see `bifrost_net::Net::clear_proxy_rejections`).
    /// A 407 arriving as a forward-proxy response is
    /// [`Error::ProxyAuthenticationResponse`].
    #[error("proxy authentication required for CONNECT (HTTP 407)")]
    ProxyAuthentication,

    /// A plain-http request sent in absolute form to the selected forward
    /// proxy was answered 407. The same terminal
    /// `Transport(ProxyAuthentication)` as a CONNECT refusal and never
    /// replayed, but it is a response, not a refusal before dispatch: a
    /// proxy chain may have relayed it after forwarding, so the attempt is
    /// recorded as an answered one (a non-replayable write reads back), and
    /// it does not latch the credential, which it cannot be attributed to.
    /// A 407 on a direct route or inside an HTTPS tunnel stays `Status`.
    #[error("forward proxy answered HTTP 407")]
    ProxyAuthenticationResponse {
        /// The 407's status and headers; the body is not read.
        final_response: FinalResponse,
    },

    /// Terminal status outside the retry-candidate set. A selected status stopped
    /// by budget or replay policy uses RetryBudgetExhausted (429 uses RateLimited).
    #[error("HTTP {code}")]
    Status {
        /// HTTP status code.
        code: StatusCode,
        /// Response body bytes as received.
        body: Bytes,
        /// Response headers as received.
        headers: HeaderMap,
        /// The `Retry-After` resolved when the headers arrived; see
        /// `FinalResponse::retry_after`. Read this, never `headers`.
        retry_after: Option<bifrost_types::RetryHint>,
    },

    /// A protocol expected a successful response but received a passed-through
    /// status (for example 304 or a redirect without Location). The transport
    /// itself returns these responses as data; callers opt into this error.
    #[error("unexpected HTTP response {}", response.status)]
    UnexpectedResponse {
        /// Status, headers and bounded diagnostic excerpt of the response.
        response: FinalResponse,
    },

    /// Retrying stopped because the attempt budget was spent or the request's
    /// replay policy forbids another attempt. The final response is preserved.
    #[error("request retries stopped by attempt budget or replay policy")]
    RetryBudgetExhausted {
        /// Preserved final response when one was received.
        final_response: Option<FinalResponse>,
        /// Lossless server `Retry-After` hints observed across attempts, in order.
        /// Diagnostic history only; current advice comes from final_response.
        retry_after_history: Vec<RetryHint>,
        /// Why another wire attempt was refused.
        stop_reason: RetryStopReason,
    },

    /// OAuth token refresh failed or the server returned 401 after a
    /// forced refresh and retry. The protocol crate maps this to a
    /// terminal-auth recovery class.
    #[error("auth lost")]
    AuthLost {
        /// Attempt state for the target request, when there was one.
        transmission_state: Option<TransmissionState>,
        /// Final 401 response evidence for repeated target failures.
        final_response: Option<FinalResponse>,
        /// A claims challenge an earlier 401 of the same authenticated hop
        /// made, when `final_response` carries none of its own: the forced
        /// refresh in between was ordinary, so the requirement still stands.
        /// The account-error projection prefers the final response's own
        /// challenge over this one.
        claims: Option<bifrost_types::ClaimsChallenge>,
    },

    /// Server returned 429 and the retry budget was exhausted.
    #[error("rate limited")]
    RateLimited {
        /// Preserved 429 response, including its server retry hint.
        final_response: FinalResponse,
    },

    /// Request was cancelled before completion.
    #[error("request cancelled")]
    Cancelled,

    /// A buffered response body exceeded
    /// `AccountSpec::max_buffered_response`.
    ///
    /// A contract violation rather than a transport failure: the server
    /// answered, and what it answered with is not something this client
    /// agreed to hold in memory. Retrying cannot help, so it must not
    /// classify as transient.
    #[error("response body exceeded the {limit}-byte buffered ceiling")]
    ResponseTooLarge {
        /// The configured ceiling, in bytes.
        limit: usize,
    },

    /// Caller asked the per-host governor to debit a cost that exceeds
    /// the bucket's burst capacity. The bucket can never fill that high,
    /// so the request would block forever; we surface a typed error
    /// instead. Configuration bug rather than runtime condition.
    #[error("request cost {cost} exceeds bucket burst {burst}")]
    CostExceedsBurst {
        /// Requested debit in quota units.
        cost: u32,
        /// Configured burst capacity for the host.
        burst: u32,
    },

    /// Request body could not be serialized to bytes (e.g. `RequestBuilder::json`
    /// received a value whose `Serialize` impl returned an error). The
    /// error is captured at the builder call site and surfaced on the
    /// subsequent `send` so the fluent API does not have to return a
    /// `Result` on every chained setter.
    #[error("request body encoding failed")]
    EncodeBody {
        /// Human-readable description of the encoding failure.
        message: String,
        /// Boxed underlying error (typically `serde_json::Error`).
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync + 'static>>,
    },

    /// Request header name or value could not be encoded. Surfaced
    /// lazily from `send` like `EncodeBody` so the fluent builder API
    /// remains chainable while malformed headers do not disappear
    /// silently.
    #[error("invalid request header")]
    InvalidHeader {
        /// Human-readable description of the header failure.
        message: String,
        /// Boxed underlying error from the HTTP header parser.
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync + 'static>>,
    },

    /// Local request construction failed before the request crossed
    /// the wire boundary.
    #[error("invalid request {field}")]
    InvalidRequest {
        /// Stable producer field name.
        field: &'static str,
        /// Human-readable detail for support diagnostics.
        detail: String,
    },

    /// OAuth refresh attempt failed for a reason other than the refresh
    /// token being rejected. The original error is preserved behind an
    /// `Arc` so multiple waiters on a single-flight refresh can share
    /// it without `Error` having to be `Clone`. Surfaced when the
    /// refresher would otherwise have to flatten a `Network` or
    /// `Timeout` failure into `AuthLost` and lose the transient-vs-
    /// permanent distinction.
    #[error("OAuth refresh failed")]
    RefreshFailed {
        /// Provider-supplied retry hint parsed by the auth layer,
        /// when the token endpoint returned a `Retry-After` hint.
        retry_after: Option<RetryHint>,
        /// Underlying error from the token source. Shared with any
        /// concurrent waiters that were single-flighted onto the same
        /// refresh attempt.
        source: Arc<Error>,
    },

    /// Caller requested a byte range but the server returned a response
    /// that did not honor it (either `200 OK` collapsed the range, or
    /// `206 Partial Content` with a `Content-Range` that disagrees with
    /// the request). Returned before any body bytes are yielded so the
    /// caller does not assemble a misaligned blob.
    #[error("range not honored")]
    RangeNotHonored {
        /// Whether the failure is local input or response evidence.
        kind: RangeFailureKind,
        /// Description of the mismatch.
        message: String,
    },

    /// Server attempted to redirect to a host outside the configured
    /// `RedirectPolicy::cross_origin` admission policy. Returned by the
    /// `bifrost-net` redirect loop before any further request is
    /// issued.
    #[error("redirect rejected")]
    RedirectRejected {
        /// Description of why the redirect was rejected.
        message: String,
    },

    /// A hop in a redirect chain answered `401 Unauthorized` on a
    /// request whose `Authorization` header **this transport itself
    /// stripped** on an earlier cross-origin hop.
    ///
    /// This is deliberately not `AuthLost`. A bare 401 normally means
    /// the credential is dead and the user must re-authorize; here the
    /// credential was never presented, because the redirect walker
    /// removed it when the chain crossed an origin boundary (and a
    /// chain that bounces `A -> B -> A` arrives back at its own origin
    /// unauthenticated). Reporting that as credential loss would drive
    /// a re-authorization prompt for a working account, so the
    /// self-stripped provenance is carried here instead and classifies
    /// as a provider contract violation.
    #[error("unauthenticated redirect hop")]
    UnauthenticatedRedirectHop {
        /// Description of the chain and the hop that answered 401.
        message: String,
        /// The rejecting hop's response evidence.
        final_response: FinalResponse,
    },

    /// Server returned a malformed redirect response.
    #[error("malformed redirect")]
    MalformedRedirect {
        /// Malformed redirect category.
        kind: MalformedRedirectKind,
        /// Description of the malformed redirect.
        message: String,
    },

    /// Redirect chain exceeded `RedirectPolicy::max_hops`. The
    /// `bifrost-net` redirect loop surfaces this rather than spin
    /// indefinitely.
    #[error("redirect loop: {hops} hops exceeded the configured maximum")]
    RedirectLoop {
        /// Hops walked before the loop was aborted.
        hops: u16,
    },
}

impl Error {
    /// A stable name for the variant, for logs and metric labels. Carries no
    /// response evidence, URL or foreign error text. An `AttemptHistory` is
    /// named by the terminal error it wraps.
    #[must_use]
    pub fn kind_name(&self) -> &'static str {
        match self {
            Self::HopPolicy(_) => "hop_policy",
            Self::LocalHold { .. } => "local_hold",
            Self::AttemptHistory { source, .. } => source.kind_name(),
            Self::Network { .. } => "network",
            Self::Timeout { .. } => "timeout",
            Self::Tls { .. } => "tls",
            Self::ProxyAuthentication | Self::ProxyAuthenticationResponse { .. } => {
                "proxy_authentication"
            }
            Self::Status { .. } => "status",
            Self::UnexpectedResponse { .. } => "unexpected_response",
            Self::RetryBudgetExhausted { .. } => "retry_budget_exhausted",
            Self::AuthLost { .. } => "auth_lost",
            Self::RateLimited { .. } => "rate_limited",
            Self::Cancelled => "cancelled",
            Self::ResponseTooLarge { .. } => "response_too_large",
            Self::CostExceedsBurst { .. } => "cost_exceeds_burst",
            Self::EncodeBody { .. } => "encode_body",
            Self::InvalidHeader { .. } => "invalid_header",
            Self::InvalidRequest { .. } => "invalid_request",
            Self::RefreshFailed { .. } => "refresh_failed",
            Self::RangeNotHonored { .. } => "range_not_honored",
            Self::RedirectRejected { .. } => "redirect_rejected",
            Self::UnauthenticatedRedirectHop { .. } => "unauthenticated_redirect_hop",
            Self::MalformedRedirect { .. } => "malformed_redirect",
            Self::RedirectLoop { .. } => "redirect_loop",
        }
    }
}

// Debug must not expose raw response evidence or foreign error text.
impl std::fmt::Debug for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Status {
                code,
                headers,
                body,
                retry_after,
            } => f
                .debug_struct("Status")
                .field("status", code)
                .field("header_names", &headers.keys().collect::<Vec<_>>())
                .field("header_count", &headers.len())
                .field("body_bytes", &body.len())
                .field("retry_after", retry_after)
                .finish(),
            Self::HopPolicy(_) => f.write_str("HopPolicy"),
            Self::LocalHold { .. } => f.write_str("LocalHold"),
            Self::AttemptHistory { source, evidence } => f
                .debug_struct("AttemptHistory")
                .field("source", source)
                .field("evidence", evidence)
                .finish(),
            Self::Network {
                message,
                transmission_state,
                ..
            } => f
                .debug_struct("Network")
                .field("message", message)
                .field("transmission_state", transmission_state)
                .finish(),
            Self::Timeout {
                transmission_state, ..
            } => f
                .debug_struct("Timeout")
                .field("transmission_state", transmission_state)
                .finish(),
            Self::Tls {
                message,
                transmission_state,
            } => f
                .debug_struct("Tls")
                .field("message", message)
                .field("transmission_state", transmission_state)
                .finish(),
            Self::ProxyAuthentication => f.write_str("ProxyAuthentication"),
            Self::ProxyAuthenticationResponse { final_response } => f
                .debug_struct("ProxyAuthenticationResponse")
                .field("final_response", final_response)
                .finish(),
            Self::UnexpectedResponse { response } => std::fmt::Debug::fmt(response, f),
            Self::RetryBudgetExhausted {
                final_response,
                retry_after_history,
                stop_reason,
            } => f
                .debug_struct("RetryBudgetExhausted")
                .field("final_response", final_response)
                .field("retry_after_history", retry_after_history)
                .field("stop_reason", stop_reason)
                .finish(),
            Self::AuthLost {
                transmission_state,
                final_response,
                claims,
            } => f
                .debug_struct("AuthLost")
                .field("transmission_state", transmission_state)
                .field("final_response", final_response)
                .field("claims", claims)
                .finish(),
            Self::RateLimited { final_response } => f
                .debug_struct("RateLimited")
                .field("final_response", final_response)
                .finish(),
            Self::Cancelled => f.write_str("Cancelled"),
            Self::ResponseTooLarge { limit, .. } => f
                .debug_struct("ResponseTooLarge")
                .field("limit", limit)
                .finish(),
            Self::CostExceedsBurst { cost, burst, .. } => f
                .debug_struct("CostExceedsBurst")
                .field("cost", cost)
                .field("burst", burst)
                .finish(),
            Self::EncodeBody { .. } => f.write_str("EncodeBody"),
            Self::InvalidHeader { .. } => f.write_str("InvalidHeader"),
            Self::InvalidRequest { field, .. } => f
                .debug_struct("InvalidRequest")
                .field("field", field)
                .finish(),
            Self::RefreshFailed { retry_after, .. } => f
                .debug_struct("RefreshFailed")
                .field("retry_after", retry_after)
                .finish(),
            Self::RangeNotHonored { kind, .. } => f
                .debug_struct("RangeNotHonored")
                .field("kind", kind)
                .finish(),
            Self::RedirectRejected { .. } => f.write_str("RedirectRejected"),
            Self::UnauthenticatedRedirectHop { .. } => f.write_str("UnauthenticatedRedirectHop"),
            Self::MalformedRedirect { kind, .. } => f
                .debug_struct("MalformedRedirect")
                .field("kind", kind)
                .finish(),
            Self::RedirectLoop { hops, .. } => {
                f.debug_struct("RedirectLoop").field("hops", hops).finish()
            }
        }
    }
}

impl Error {
    /// The error at the failing stage of a logical request. Earlier attempt
    /// evidence remains on `AttemptHistory`; classification must use the whole
    /// error rather than this diagnostic view.
    #[must_use]
    pub fn terminal(&self) -> &Self {
        match self {
            Self::AttemptHistory { source, .. } => source.terminal(),
            error => error,
        }
    }

    /// Whether this failure proves a non-replayable request committed
    /// nothing: the target answered with a status [`crate::is_proven_refusal`]
    /// accepts, and no earlier attempt of the logical request may have
    /// committed. Every other shape is `false`, including a forward proxy's
    /// 407 (the origin may have seen the request) and an `AuthLost` whose
    /// response came from the token issuer with no target attempt. A caller
    /// classifying a write leg reads `false` as "may have landed" unless it
    /// holds other evidence; an enterprise user must be able to retry a
    /// throttled save without being told to hunt for a duplicate, and must
    /// never be offered a blind retry of one that may have landed.
    #[must_use]
    pub fn proves_refusal(&self) -> bool {
        match self {
            Self::AttemptHistory { source, evidence } => {
                evidence.verdict() != crate::CommitEvidence::MayHaveCommitted
                    && source.proves_refusal()
            }
            Self::Status { code, .. } => crate::is_proven_refusal(*code),
            Self::RateLimited { final_response }
            | Self::UnauthenticatedRedirectHop { final_response, .. }
            | Self::RetryBudgetExhausted {
                final_response: Some(final_response),
                ..
            }
            | Self::AuthLost {
                transmission_state: Some(_),
                final_response: Some(final_response),
                ..
            } => crate::is_proven_refusal(final_response.status),
            Self::UnexpectedResponse { response } => crate::is_proven_refusal(response.status),
            _ => false,
        }
    }

    /// Whether this failure is, at bottom, the selected proxy answering 407,
    /// on CONNECT or as a forward-proxy response. Follows both `AttemptHistory` and `RefreshFailed`,
    /// so a token source that wraps an inner refresher's failure again does
    /// not flatten the refusal back into a transient refresh failure.
    #[must_use]
    pub fn is_proxy_authentication_refusal(&self) -> bool {
        match self.terminal() {
            Self::ProxyAuthentication | Self::ProxyAuthenticationResponse { .. } => true,
            Self::RefreshFailed { source, .. } => source.is_proxy_authentication_refusal(),
            _ => false,
        }
    }

    /// This error with every free-text field that can quote the request URL
    /// replaced by fixed text, and every boxed foreign source that can render
    /// it dropped. Variants, transmission states, attempt evidence and
    /// response evidence are kept, so the error classifies exactly as before.
    ///
    /// For a request whose URL is itself a credential (a pre-authenticated
    /// upload session): the transport copies the HTTP stack's error text,
    /// which names the URL, into `Network`, `Tls` and `InvalidRequest`, and
    /// that text travels into support diagnostics. Server-supplied response
    /// bodies and headers are not touched.
    #[must_use]
    pub fn redact_request_text(self) -> Self {
        const REDACTED: &str = "detail withheld: the request URL is a credential";
        match self {
            Self::LocalHold {
                key,
                held,
                evidence,
            } => Self::LocalHold {
                key,
                held,
                evidence: evidence.redact_request_text(),
            },
            Self::AttemptHistory { source, evidence } => Self::AttemptHistory {
                source: Box::new(source.redact_request_text()),
                evidence: evidence.redact_request_text(),
            },
            Self::Network {
                transmission_state, ..
            } => Self::Network {
                message: REDACTED.to_owned(),
                transmission_state,
                source: None,
            },
            Self::Tls {
                transmission_state, ..
            } => Self::Tls {
                message: REDACTED.to_owned(),
                transmission_state,
            },
            Self::InvalidRequest { field, .. } => Self::InvalidRequest {
                field,
                detail: REDACTED.to_owned(),
            },
            Self::RedirectRejected { .. } => Self::RedirectRejected {
                message: REDACTED.to_owned(),
            },
            Self::MalformedRedirect { kind, .. } => Self::MalformedRedirect {
                kind,
                message: REDACTED.to_owned(),
            },
            Self::UnauthenticatedRedirectHop { final_response, .. } => {
                Self::UnauthenticatedRedirectHop {
                    message: REDACTED.to_owned(),
                    final_response,
                }
            }
            error => error,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transport_debug_keeps_local_messages_and_redacts_credential_urls() {
        for error in [
            Error::Network {
                message: "DNS lookup failed".to_owned(),
                transmission_state: TransmissionState::Unsent,
                source: None,
            },
            Error::Tls {
                message: "certificate verification failed".to_owned(),
                transmission_state: TransmissionState::Unsent,
            },
        ] {
            let message = match &error {
                Error::Network { message, .. } | Error::Tls { message, .. } => message.clone(),
                _ => unreachable!(),
            };
            assert!(format!("{error:?}").contains(&message));
            let redacted = error.redact_request_text();
            assert!(!format!("{redacted:?}").contains(&message));
            assert!(format!("{redacted:?}").contains("detail withheld"));
        }
    }

    #[test]
    fn bodies_at_or_under_the_cap_pass_through_unchanged() {
        let short = Bytes::from_static(b"{\"error\":\"nope\"}");
        assert_eq!(cap_status_body(short.clone()), short);

        let exact = Bytes::from(vec![b'x'; STATUS_BODY_CAP]);
        let capped = cap_status_body(exact.clone());
        assert_eq!(capped.len(), STATUS_BODY_CAP);
        assert_eq!(capped, exact, "exactly at the cap is not truncation");
    }

    #[test]
    fn oversize_bodies_are_truncated_with_a_visible_marker() {
        let huge = Bytes::from(vec![b'x'; STATUS_BODY_CAP * 4]);
        let capped = cap_status_body(huge);
        assert_eq!(
            capped.len(),
            STATUS_BODY_CAP + STATUS_BODY_TRUNCATED_MARKER.len()
        );
        assert!(capped.ends_with(STATUS_BODY_TRUNCATED_MARKER));
        assert_eq!(&capped[..STATUS_BODY_CAP], vec![b'x'; STATUS_BODY_CAP]);
    }

    /// One byte past the cap still truncates, so the marker is the
    /// unambiguous signal rather than a length comparison.
    #[test]
    fn one_byte_over_the_cap_truncates() {
        let over = Bytes::from(vec![b'y'; STATUS_BODY_CAP + 1]);
        let capped = cap_status_body(over);
        assert!(capped.ends_with(STATUS_BODY_TRUNCATED_MARKER));
    }

    /// The cap slices on a byte boundary, not a character boundary, so
    /// a multi-byte glyph straddling the cap is split. Pin it: callers
    /// must treat the body as bytes, and `String::from_utf8` on it can
    /// fail even when the original body was valid UTF-8.
    #[test]
    fn truncation_can_split_a_multibyte_character() {
        let mut raw = vec![b'a'; STATUS_BODY_CAP - 1];
        raw.extend_from_slice("é".as_bytes());
        raw.extend_from_slice(&[b'b'; 16]);
        let capped = cap_status_body(Bytes::from(raw));
        assert!(std::str::from_utf8(&capped[..STATUS_BODY_CAP]).is_err());
    }

    #[test]
    fn empty_body_is_preserved() {
        assert_eq!(cap_status_body(Bytes::new()), Bytes::new());
    }

    /// `Error` renders without leaking the response body into the
    /// Display text; consumers read `body` explicitly when they want it.
    #[test]
    fn status_display_names_only_the_code() {
        let err = Error::Status {
            code: StatusCode::IM_A_TEAPOT,
            body: Bytes::from_static(b"secret-token-in-body"),
            headers: HeaderMap::new(),
            retry_after: None,
        };
        let rendered = err.to_string();
        // `StatusCode` renders its canonical reason too, so pin the prefix
        // rather than coupling this to the `http` crate's reason phrases.
        assert!(rendered.starts_with("HTTP 418"), "got {rendered:?}");
        assert!(!rendered.contains("secret-token-in-body"));
    }

    /// Every text that can quote the request URL is withheld, through the
    /// attempt-history envelope too, while the variant and transmission
    /// state that classification reads survive.
    #[test]
    fn redact_request_text_withholds_the_url_and_keeps_the_shape() {
        const URL: &str = "https://upload.example/session?token=secret";
        let network = |state| Error::Network {
            message: format!("error sending request for url ({URL})"),
            transmission_state: state,
            source: Some(Box::new(std::io::Error::other(URL))),
        };
        let error = Error::AttemptHistory {
            source: Box::new(network(TransmissionState::InFlight)),
            evidence: crate::RequestEvidence::new(
                vec![
                    network(TransmissionState::Unsent),
                    Error::Tls {
                        message: URL.to_owned(),
                        transmission_state: TransmissionState::Unsent,
                    },
                    Error::InvalidRequest {
                        field: "request",
                        detail: URL.to_owned(),
                    },
                ],
                crate::CommitEvidence::MayHaveCommitted,
            ),
        }
        .redact_request_text();
        assert!(!format!("{error:?} {error}").contains("upload.example"));
        let Error::AttemptHistory { source, evidence } = error else {
            panic!("the envelope survives");
        };
        assert!(matches!(
            *source,
            Error::Network {
                transmission_state: TransmissionState::InFlight,
                source: None,
                ..
            }
        ));
        assert_eq!(evidence.verdict(), crate::CommitEvidence::MayHaveCommitted);
        assert!(matches!(
            evidence.attempts(),
            [
                Error::Network {
                    transmission_state: TransmissionState::Unsent,
                    ..
                },
                Error::Tls {
                    transmission_state: TransmissionState::Unsent,
                    ..
                },
                Error::InvalidRequest {
                    field: "request",
                    ..
                },
            ]
        ));
    }
}

#[cfg(test)]
mod safe_display_tests {
    use super::*;

    #[test]
    fn foreign_constructor_prose_stays_out_of_display() {
        let marker = "password=echoed-credential";
        for error in [
            Error::EncodeBody {
                message: marker.into(),
                source: None,
            },
            Error::InvalidHeader {
                message: marker.into(),
                source: None,
            },
            Error::InvalidRequest {
                field: "url",
                detail: marker.into(),
            },
            Error::RedirectRejected {
                message: marker.into(),
            },
            Error::MalformedRedirect {
                kind: MalformedRedirectKind::UnresolvableLocation,
                message: marker.into(),
            },
        ] {
            assert!(!format!("{error} {error:?}").contains(marker));
        }
    }
}

# Errors, evidence and classification

The `Error` type net and net-core return, the attempt ledger that decides
whether a failed exchange may have committed, receipt-anchored
`Retry-After` hints, the projection into `AccountError`, the shared HTTP
status table, status-line parsing, and what diagnostics may export. The
`AccountError` contract itself is in [error-model.md](../error-model.md).

## Error variants

`Error` is `#[non_exhaustive]` and `thiserror`-derived. `Status` and
`Response` carry `reqwest::StatusCode` and `HeaderMap` directly.

| Variant | Meaning |
|---|---|
| `AttemptHistory { source, evidence }` | a stage failure with earlier wire outcomes; see [Attempt history](#attempt-history) |
| `LocalHold { key, held, evidence }` | a hold gate refusal, same evidence ([admission.md](admission.md#provider-holds)) |
| `Network { message, transmission_state, source }` | DNS, TCP reset, generic transport; acknowledged body failures convert to `Protocol(PartialResponse)` |
| `Timeout { transmission_state }` | deadline expiry, state by phase ([request.md](request.md#timeouts-and-deadlines)) |
| `Tls { message, transmission_state }` | handshake or certificate failure, `Unsent`; a synthetic acknowledged value converts as a partial response |
| `Status { code, body, headers }` | terminal non-retryable status, body capped at 4 KB |
| `RetryBudgetExhausted { final_response, retry_after_history, stop_reason }` | retrying stopped: attempts spent, replay forbidden, or a server wait returned |
| `RateLimited { final_response }` | a 429 stopped by budget or deadline; the hint is in `final_response.retry_after` |
| `AuthLost { transmission_state, final_response, claims }` | irrecoverable token failure ([auth.md](auth.md#target-401-recovery)) |
| `RefreshFailed { retry_after, source }` | transient refresh failure keeping the original |
| `ResponseTooLarge { limit }` | buffered body over the ceiling; `Protocol(ContractViolation)`, since a retry gets the same answer |
| `Cancelled` | cancelled before completion, including a lost refresh driver |
| `CostExceedsBurst { cost, burst }` | rate configuration bug |
| `EncodeBody`, `InvalidHeader`, `InvalidRequest { field, detail }` | local failures, deferred to send |
| `RangeNotHonored { kind, message }` | invalid range input or an unhonored range |
| `RedirectRejected`, `MalformedRedirect`, `RedirectLoop` | redirect refusals ([routing.md](routing.md#redirect-classification)) |
| `HopPolicy`, `UnauthenticatedRedirectHop`, `UnexpectedResponse` | per-hop and consumer refusals ([routing.md](routing.md)) |
| `ProxyAuthentication`, `ProxyAuthenticationResponse` | proxy 407s ([routing.md](routing.md#proxy-authentication-refusals)) |

`RetryStopReason::{AttemptBudget, ReplayForbidden, ServerWait}` says why
retrying stopped; replay refusal wins over an exhausted budget.
`AuthLost` from a local token source has no final response; a repeated target
401 keeps the 401 with `Acknowledged` state; an issuer 401 or 403 keeps its
response but leaves `transmission_state` unset, since it is not evidence
about the target.

## Attempt ledger and refusal

`AttemptLedger` records ordered `AttemptOutcome::Response(StatusCode)` and
`AttemptOutcome::Transport(TransmissionState)` observations with a sticky
verdict, `CommitEvidence::{Unsent, Acknowledged, MayHaveCommitted}`. The
send loop feeds it each attempt's resolved replay policy, across method
rewrites too. DAV runs on the same loop and ledger.

`is_proven_refusal` is the shared predicate: 401, 429, 405 and 501 prove the
attempt did no work (authentication, quota, unsupported method). 503 does
not: a gateway can return it after an upstream write committed.
`Error::proves_refusal` applies it to a finished error: true only when the
target's answered status passes and no earlier attempt has a
`MayHaveCommitted` verdict. A forward proxy's 407, an `AuthLost` with no
target attempt, and every status-less failure are false. An enterprise mail
user must never get a duplicate write from a blind retry of possibly
committed work, and must get a retry when work provably did not happen.

Replayable attempts do not turn a later unsent failure into a partial
response. Non-replayable uncertainty survives later local, credential and
unsent failures, and requires reconciliation. A direct terminal status is a
complete answer with its normal class.

## Attempt history

Every error exit after earlier wire attempts is
`AttemptHistory { source, evidence }`. One completion boundary,
`AttemptEvidence::finish`, covers every exit: deadline checks, retry sleeps,
rate admission, token lookup and refresh, cancellation, redirect refusals and
hop limits, diagnostic drains. The evidence also follows a successful
response's body through buffering, ceiling checks, range validation and
streaming failures. A response whose drain failed still contributes status
and headers. `evidence.attempts()` may be empty when an unreplayable
request's only attempt may have committed
([request.md](request.md#replay-safety)).

`AttemptHistory` and `LocalHold` carry `RequestEvidence`, exposing
`ledger()`, `verdict()` and `attempts()`. Construction flattens nested
envelopes, and the loop transfers its ledger without recording the terminal
response twice. `RequestEvidence::new` admits synthetic history with a typed
verdict but never weakens what that history shows. Account translation reads
this ledger; translated cause chains do not decide replay safety.
`Error::terminal()` shows the failing stage for diagnostics; classification
consumes the complete error.

When the history has a possible commit on a non-replayable request,
translation narrows idempotency (`idempotency_override(false)`) and maps to
`Protocol(PartialResponse)` with an effective `Attempt(InFlight)`, the
reconcile lane for an incomplete logical exchange, even when the later
failure is auth or redirect policy. It stops a committed POST being replayed
after its redirected GET times out in token lookup, or after a quota wait
passes the deadline. An empty transport history keeps the terminal transport
kind. Otherwise the effective state is `InFlight` for a possible commit,
`Acknowledged` if a response arrived, else `Unsent`; a lone `RateLimited` or
`Status` is not wrapped.

The verdict survives redirect method rewrites: a committed POST answered by
303 and followed by a held GET reconciles as `ThrottledMidFlight` for a
non-idempotent operation, never a replayed POST, and the acknowledged
response stays in the secondary evidence. A refresh failure before a
replacement dispatch keeps its own retry class with the auth cause in the
chain. The operation table stays the default otherwise; widening is a
producer decision on declared replayable requests.

## Retry-After hints

`bifrost_net::request::parse_retry_after_hint(value, received)` and
`retry_after_hint(headers, received)` are the one parser. Delta-seconds give
`RetryHint::Until(received + delta)`, anchored at the instant headers
arrived; HTTP-dates (RFC 9110) give `RetryHint::At`, elapsed ones included,
without reading the wall clock. A delta past the clock's range saturates to
the furthest deadline; a non-digit delta (`+5`, `1.5`) is invalid. The loop
parses once per response in `FinalResponse::received`, before any drain.

`Error::Status::retry_after`, `Response::retry_after` and
`StreamingResponse::retry_after` hold the hint from receipt, and every reader
(net's translation and auth refresh, Graph, JMAP, Google, DAV) reads that
field. Reparsing the header anchors a delta at the reader's moment and
restarts the server's wait, so a 429 whose body stalled, or whose backoff
was already slept, would hand the engine the whole wait again. The
`retry_hint` fields on `ServerCause::{Unavailable, RateLimited,
QuotaExhausted}` and `RetryAdvice` carry it.

The transport caps only the wait it performs; stored hints stay uncapped.
`RetryBudgetExhausted.retry_after_history` keeps every hint as diagnostics,
but terminal advice comes from the final response alone, never
`retry_after_history.last()`, which skips unhinted responses.

## Account-error projection

`account_error.rs` converts a net error with a request context and status
policy:

```rust
pub struct NetErrorContext {
    pub provider: Option<Provider>,
    pub protocol: Protocol,
    pub operation: AccountOperation,
    pub scope: Option<ErrorScope>,
}

pub fn into_account_error_with_throttle_scope(
    error: Error,
    ctx: NetErrorContext,
    policy: impl Into<HttpErrorPolicy>,
) -> AccountError;
```

`operation` is required so an in-flight non-idempotent failure cannot fall
through the central mapper as retry-safe. The conversion attaches
`Cause::Attempt` when there is target-attempt evidence, keeps status, header
names and counts and body byte counts, and leaves provider JSON to JMAP,
Gmail and Graph. The policy carries status overrides, resource hints,
throttle scope and an optional budget through every mapping;
`Option<ThrottleScope>` converts for callers needing only the common table.
Graph, Google, JMAP and DAV pass their scope explicitly; net never infers it.
`into_account_error_with_terminal` accepts a provider class for the final
failure while net translates earlier ones and keeps the ledger
authoritative.

`HttpErrorPolicy::apply_throttle` refines the typed `Throttle` payload with
provider scope and budget, including classes refined by typed provider
signals; non-throttle classes get neither. DAV does not restamp net errors,
and Graph passes its mailbox budget in rather than rebuilding the error.

## Shared HTTP status classification

`http_status::classify_status(code, scope, retry_hint, &StatusPolicy)` owns
the HTTP table for net, DAV, Graph, Google and JMAP problem details and
returns a `PrimaryCause`. Typed provider body signals take precedence;
provider policies declare only exceptions and resource hints. An enterprise
user expects the same refusal to recover the same way whether it arrives as
JSON, problem details or a proxy's plain body.

| Status | Class |
|---|---|
| 400, 422 | `Request(Malformed)` |
| 401 | reauthorization |
| 403 | permission denied |
| 404 | `NotFound` when the context names a resource, else server error |
| 409, 412 | state conflict |
| 410 | cursor invalid when `cursor_recovery_target` is set, else server error |
| 413 | `Request(PayloadTooLarge)`, terminal `ProviderRefused` |
| 408, 502, 503, 504 | unavailable |
| 429 | rate limited |
| 507 | quota exhausted |
| other 4xx, 500, unknown 5xx | `Server(Error { status })`, 5xx still retried by shared recovery |

An enterprise user with an oversized attachment expects a terminal size
refusal, so 413 neither reports a client bug nor throttles the account.
Provider overrides: DAV declares 423 a conflict, Graph 400 cursor invalid,
Google history-endpoint 400, 404 and 410 cursor invalid; JMAP overrides only
its typed problems.

Cursor invalidation reads `StatusPolicy::cursor_recovery_target`, never the
diagnostic `scope`. Only the producer that presented a cursor sets it: Graph
on a delta walk, Google on `history.list`, JMAP on a `sinceState` or anchored
request. A request filed under `ErrorScope::Cursor` only for support has no
target, so a 410 stays a server error: an enterprise user expects an
unrelated refusal to leave sync progress alone.

## Status-line helpers

`status_line::status_line_code(&str) -> Option<u16>` and
`status_line_is_success(&str)` parse an HTTP status line (RFC 9112). Both
DAV clients need them, since RFC 4918 puts a status line in each
`<D:propstat>`; the grammar is HTTP's, so it lives here. The code is the
first token of the protocol-less form (`200 OK`) or the token after an
`HTTP/` version, within 100 to 599; later prose is never scanned. A line
without a readable code is not success: an unreadable status is no evidence
the property was returned, and treating it as success would commit a value
the server may have refused. An absent status is different: DAV callers read
it as success, since RFC 4918 section 14.22 requires one and a server
omitting it is describing a success.

## Credential-safe diagnostics

`FinalResponse` `Debug` prints status, header names and count, and body
size. `Error` `Debug` keeps local `Network` and `Tls` messages and
transmission states and omits other free text and foreign sources;
`RefreshFailed` omits its source. Ordinary `Display` omits arbitrary messages
and foreign sources except local `Network` and `Tls` text, and generic
account translation omits foreign sources and encoding, header, URL and
redirect prose while keeping typed categories and evidence. Raw headers and
capped bodies stay available to protocol code and observers for typed
interpretation; they are not safe to log.

`Error::redact_request_text()` replaces every field that can quote the
request URL (`Network`, `Tls`, `InvalidRequest`, redirect messages,
recursively through history and holds) with fixed text and drops boxed
foreign sources, keeping variants, states and response evidence, so the
class is unchanged. `RequestBuilder::credential_url()` declares a URL that is
itself a credential, such as an upload session, and the transport then
redacts every error `send` returns and every error `send_streaming` or its
body yields. It is separate from `without_bearer_auth()` because Basic-auth
requests to ordinary URLs are bearer-less too and keep their URL in
diagnostics.

Generic account diagnostics export no body text at any consent tier.
`account_error` owns the one id-validation channel, and every provider mapper
exports correlation ids only through it: `correlation_id` is the shape
check, `correlation_header` applies it to one header,
`request_id_from_headers` and `trace_id_from_headers` apply the shared lists,
and `traceparent_trace_id` validates a W3C value. `push_header_names` and
`body_size_text` are the structural lines that replace values and text. A
provider needing another id header extends the shared list.

- **request id**: first valid value from `REQUEST_ID_HEADERS` (`x-request-id`,
  `request-id`, `x-ms-request-id`, `x-goog-request-id`,
  `x-google-request-id`, `x-guploader-uploadid`, in that order)
- **trace id**: traceparent's trace id, else the part before the first slash
  of a valid `x-cloud-trace-context`; an empty one is rejected
- **traceparent**: four lowercase hex fields of lengths 2, 32, 16 and 2,
  version not `ff`, nonzero trace and parent ids
- **other values**: 1 to 256 ASCII bytes of alphanumerics and `-_./;=`, no
  whitespace, rejecting case-insensitive substrings `authorization`,
  `bearer`, `basic`, `password`, `secret`, `token`, `cookie`, `credential`,
  `api-key`, `api_key`, `apikey`

The whole header is validated before extraction; invalid values are skipped,
never trimmed. These shapes keep the escalation ids enterprise users need
while refusing recognizable echoed credentials, though an opaque credential
matching an id shape cannot be told apart. Support keeps status, header names
and counts and captured body sizes (of the captured prefix, marker
included). Arbitrary error pages and extension headers cannot be scrubbed
reliably, and enterprise users expect support consent to protect credentials
too. OAuth refresh diagnostics likewise keep typed causes and hints and omit
foreign prose, which may quote a rejected credential.

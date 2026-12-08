# Errors and their translation

This page covers the crate-internal JMAP error type, its translation into
`AccountError` at `sync/error.rs`, the `unknownMethod` refusal history,
partial-commit evidence, local unsupported refusals and support exports. The
shared contract these map onto (`AccountErrorKind`, `RecoveryClass`, the
central `derive`) is [error-model.md](../error-model.md).

## The crate error type

The crate-internal `Error` uses structured variants and has no
`Error::Internal(String)`:

| Group | Variants |
|---|---|
| Transport | `Transport(TransportError)` (see [transport.md](transport.md#transport-errors)) |
| Problem details | `Problem { details, transport }` |
| Method and set | `Method(MethodError)`, `Set(SetError)` |
| Local request refusals | `RequestEncode`, `RequestCallLimit { max }`, `RequestSizeLimit { max, size }`, `UploadSizeLimit`, `NoPrimaryAccount { capability }`, `InvalidUrl` |
| Response shape | `EnvelopeDecode`, `ResultDecode { call_id, source }`, `MissingResponseField`, `CallNotFound`, `CallContradicted`, `UnexpectedMethodResponse`, `ResponseAccountMismatch`, `IdNotFound`, `IdUnanswered`, `IdContradicted`, `NotParsable` |
| Server self-description | `MalformedSessionUrl { property, detail }`, `MalformedCapability { capability }` |
| WebSocket (`websockets` feature) | `WebSocketHandshake`, `WebSocketRuntime`, `WebSocketSend`, `WebSocketClosed`, `WebSocketSetup(WebSocketSetupError)`, `WebSocketNotConnected` |

`From<TransportError>` parses a carried body as ProblemDetails and, when it
parses, produces `Problem` instead, keeping the transport error for its status
and retry evidence. An omitted problem `type` decodes as `about:blank`, as RFC
7807 section 3.1 requires, keeping status, title and detail.

`InvalidUrl` is a URL or component the crate's own caller supplied (an empty
session URL, an empty EventSource type list). `MalformedSessionUrl` is one the
server published: `apiUrl`, a template, or the WebSocket capability's `url`.

Decode provenance is explicit at the source: `EnvelopeDecode` covers HTTP
envelopes, session and upload documents and correlated WebSocket envelopes,
and `ResultDecode` keeps the call id from typed extraction. There is no
blanket `From<serde_json::Error>`; outbound serialization uses
`RequestEncode`. There is no `From<tokio_websockets::Error>`; call sites map
explicitly.

## Error translation

`sync/error.rs::into_account_error(error, ctx)` is the single translation
boundary, under `#![warn(dead_code)]`. It consumes `crate::Error` plus a
`JmapErrorContext { operation, scope, .. }` and builds an `AccountError`,
routing one `PrimaryCause` plus operation, scope and any `AttemptCause`
through `bifrost-types::recovery::derive`. Capability validation, persisted
cursor faults, caller-owned paging, blob misses, PIM refusals, partial-commit
attachment and push replay decoration all go through it. Call sites pass
observations and context, not kinds and causes. Provider identity is unset at
this generic boundary, and generic net throttles use account scope.

The request contract is one of `Plain`, `StateRead(CursorScope)`,
`AnchoredQuery(CursorScope)` or `Send`. Only `Send` adds evidence-less
in-flight evidence. A plain request may still have a diagnostic scope without
gaining state-read or anchor recovery. Decode errors carry acknowledgement at
every operation, since a malformed answer still arrived, and stay terminal
`ProviderContractViolation`: retrying a malformed response would hide the
failure from the enterprise user.

### Method errors

Every method error has `Attempt(Acknowledged)` and, unless its primary cause
already is one, the typed `WireCause::Jmap(JmapMethod::*)` as a forensic
layer.

| Method error | Kind | Recovery |
|---|---|---|
| `stateMismatch`, `alreadyExists` | `State(ConcurrencyConflict)` | `Retry::AfterStateRefresh` |
| `cannotCalculateChanges`, `tooManyChanges` on a `StateRead` | `SyncState(CursorInvalid)` | `Engine(RestartScope)` |
| The same on any other request | `Protocol(ContractViolation)` | |
| `anchorNotFound` on an `AnchoredQuery` | `SyncState(CursorInvalid)` | `Engine(RestartScope)` |
| `anchorNotFound` on a get or unanchored query | `Protocol(ContractViolation)` | |
| `serverUnavailable`, `serverFail` | `Server(Unavailable)` | `Retry::SameRequest` |
| `serverPartialFail` | `Protocol(PartialResponse)`, wire cause primary | Retry if idempotent, else `Reconcile`: some calls may have committed |
| `invalidArguments`, `invalidResultReference` | `Request(Malformed)` | `ClientBug` |
| `requestTooLarge` | `Request(PayloadTooLarge)` | Terminal `ProviderRefused` |
| `unsupportedSort`, `unsupportedFilter` | `Unsupported(operation)` | |
| `unknownMethod` | See [Refusal history](#unknownmethod-refusal-history) | |
| `accountNotFound`, `fromAccountNotFound`, `accountNotSupportedByMethod`, `fromAccountNotSupportedByMethod` | `SyncState(CapabilityChanged)` | `Engine(RestartAccount)` |
| `accountReadOnly`, `forbidden` | `Authorization(PermissionDenied)` | `NoPermission` |
| Unrecognized type | `Protocol(Unknown)` with `JmapMethod::Unknown { code }` | `UnknownPermanent` |

The state-read and anchored constructors require their recovery scope, so the
missing-scope combination is unrepresentable. Lifecycle handles
`CursorInvalid` locally by reconciling a name snapshot.

A `PermissionDenied` (from `forbidden`, `accountReadOnly` or any other
source) on a shared `Folder` scope is intercepted by `shared_scope_error`
into `AccountError::revoke_foreign_scope`, `SyncState(ScopeRevoked)`,
`Engine(DisableScope(scope))`: one scope is quarantined, not the account,
since losing a delegated folder must leave the user's own mailbox usable. The
original error is kept as the source with its cause and diagnostics. A
primary scope stays terminal.

### Set errors

`Set` goes through the per-item `set_error_to_account_error`. Known
`SetErrorType` vocabulary maps to typed `WireCause::Jmap(JmapMethod::*)`
variants of the same spelling, so `native_code` is the code the server sent.
The primary may collapse types (`forbidden`, `forbiddenFrom`,
`forbiddenMailFrom` and `forbiddenToSend` all classify `PermissionDenied`),
but the wire evidence does not, so a support export tells a sender-identity
refusal from a plain permission refusal. `SetErrorType::Other(code)` is the
only path to `JmapMethod::Unknown { code }`, with the actual wire code;
unknown vocabulary is never string-matched.

| Set error | Kind |
|---|---|
| `tooLarge`, `tooManyKeywords`, `tooManyMailboxes`, `tooManyRecipients` | `Request(PayloadTooLarge)`, terminal |
| `willDestroy`, `singleton`, `scriptIsActive`, `cannotUnsend`, `mailboxHasChild`, `mailboxHasEmail` | `Request(PreconditionFailed)` |
| `blobNotFound` | `Request(PreconditionFailed)`, with or without an item scope |

The user must change the input or the target state; repeating the write
cannot help. Each refusal keeps its typed wire cause and acknowledged
evidence. Mail-set specific outcomes are on [mail.md](mail.md#per-id-outcomes).

### HTTP and problem documents

- The wire HTTP status drives recovery for problem documents. A recognized
  JMAP problem can refine a generic 400 or 422 when its body status is absent
  or matches the wire; with no wire status, the problem's type and reported
  status classify. Typed problem codes stay in diagnostics either way.
- `Problem(limit)` splits on its `limit` property: `maxConcurrentRequests`
  and `maxConcurrentUpload` are `Server(RateLimited)` with account throttle
  scope and the server's retry hint; `maxSizeRequest`, `maxCallsInRequest`
  and `maxObjectsIn*` are `Request(PayloadTooLarge)`, terminal
  `ProviderRefused`, since an enterprise user with an oversized request
  expects to reduce the input. `unknownCapability` is
  `SyncState(CapabilityChanged)`, `Engine(RestartAccount)`; `notJSON` and
  `notRequest` are `Protocol(ContractViolation)`. Unknown types and missing
  or unknown limits use the shared status table, and with no status
  `Protocol(Unknown)`.
- Shared HTTP classification keeps 429 throttling, 408, 502, 503 and 504
  unavailability, 507 quota exhaustion and status-bearing errors for other
  5xx; 409 and 412 are state conflicts, 400 and 422 malformed requests, 413 a
  payload limit, and a scope-less 404 is `Server(Error { 404 })`. A 410
  invalidates the cursor only of a request that presented one (`sinceState`
  or an anchor), on both the problem and bare-status paths. Enterprise users
  get the same recovery for a throttle in plain text or as a problem
  document.
- The transport reads a problem document from `Error::Status` or the final
  response in `RateLimited` or `RetryBudgetExhausted`. Retry advice uses
  that response's `retry_after`, anchored by bifrost-net when the response
  arrived; the header is never reparsed, since a reparse would restart a wait
  the transport may already have partly slept. `AuthLost` keeps net's typed
  401 classification and evidence.

### Transport, WebSocket and local errors

| Error | Kind | Notes |
|---|---|---|
| `Transport`, net provenance | `bifrost_net::into_account_error_with_throttle_scope`, account throttle scope | Keeps `AttemptCause::transmission_state` |
| `Transport`, `LocalFailure::InvariantViolated` | `Internal(InvariantViolated)` | Not retried; exports keep the crate's reason, not the source |
| `Transport`, `LocalFailure::LimitExceeded` | `Internal(LimitExceeded)` | Not retried |
| Proxy CONNECT 407 | `Transport(ProxyAuthentication)` | Terminal `ProxyCredentialsRejected`, `CheckProxySettings` |
| Proxy TLS | `Transport(Tls)` | Retried as the same unsent request |
| Other CONNECT refusal | `Server(Error { status })` | |
| `WebSocketHandshake` | `Transport(Network)`, `Attempt(Unsent)` | |
| `WebSocketRuntime`, `WebSocketClosed` | `Protocol(PartialResponse)`, `Attempt(Acknowledged)` | |
| `WebSocketSend`, `AlreadyClosed` | `Transport(Network)`, `Attempt(Unsent)` | Raised before the frame was queued |
| `WebSocketSend`, other | `Transport(Network)`, `Attempt(InFlight)` | From the flush; never `Acknowledged` |
| `WebSocketSetup` | `Tls`: `Transport(Tls)`, `Unsent`; `InvalidHeader`: `Request(Malformed)`; `Subprotocol`: `SyncState(CapabilityChanged)` | |
| `WebSocketNotConnected` | `Unsupported(operation)` | Push subscribe and unsubscribe absorb it instead |
| `NoPrimaryAccount` | `Unsupported(operation)`, capability in the diagnostic | |
| `MalformedSessionUrl`, `MalformedCapability` | `Protocol(ContractViolation)`, terminal, naming the property or URI | |
| `UnexpectedMethodResponse`, `ResponseAccountMismatch` | `Protocol(ContractViolation)` | On a write also `unreadable_success()`, so application is `Uncertain` |
| `EnvelopeDecode`, `ResultDecode`, `NotParsable` | `Protocol(ParseFailed)` | `ProviderContractViolation` |
| `MissingResponseField` | `Protocol(MissingField)` | `ProviderContractViolation` |
| `CallNotFound` | `Protocol(PartialResponse)`, acknowledged | Retry or reconcile |
| `CallContradicted` | `Protocol(PartialResponse)` | A read retries; a write has `unreadable_success()` and a guarded write reconciles |
| `IdNotFound` | `NotFound(resource)` (`ProviderRefused`) when the scope names one, else `Protocol(MissingField)` | |
| `IdUnanswered`, `IdContradicted` | `Protocol(PartialResponse)`, acknowledged | Request-stamped method, kind and guard decide recovery; guarded writes narrow idempotency |
| `RequestEncode`, `InvalidUrl` | `Request(Malformed)`, `ClientBug` | `InvalidUrl` names field `url` |
| `RequestCallLimit` | `Internal(InvariantViolated)`, `InternalFailure` | Not dispatched |
| `RequestSizeLimit`, `UploadSizeLimit` | `Request(PayloadTooLarge)` | Not dispatched |

A proxy 407 is never `AuthLost`: the proxy refused, not the JMAP origin, so
the user is asked to fix proxy credentials rather than reauthorize the mail
account, and the push lane parks rather than resend a rejected password. The
tunnel classification is net's own `TunnelError::primary_cause`, run before
the generic handshake mapping, so a variant net adds cannot fall into JMAP's
network arm. Push-set frames (`push_set_error`) add an idempotency override:
an enable or disable frame carries the connection's complete desired
data-type set, so replaying it is safe, unlike the central table's
non-idempotent `PushSubscribe`.

`NoPrimaryAccount` is not `AuthLost`, since reauthorizing cannot add an
account to the session, and not `CapabilityChanged`, since the reopen would
read the same session forever. An omitted call permits retry or
reconciliation. A missing method response is `Protocol(PartialResponse)`
with acknowledged evidence, not a terminal missing field. Exceeding
`maxCallsInRequest` while assembling a library-owned batch is
`Internal(InvariantViolated)`, while a server limit refusal for a request the
local budget admitted keeps its provider-refusal classification.

`terminated_unsupported` (`Unsupported(op)`) and
`terminated_contract_violation` (`Protocol(ContractViolation)`) take the
caller's `AccountOperation`; the latter handles non-progressing responses such
as re-served anchors. Cursor decode failures are on
[sync.md](sync.md#decoding-and-refusals).

## unknownMethod refusal history

The first `unknownMethod` refusal of a door is `SyncState(CapabilityChanged)`,
`RestartAccount`: a typed dispatched method has a capability contract, and
losing recognition of it needs rediscovery, as an enterprise Outlook user
expects a previously available action to recover against current server
capabilities. Further refusals of that door are terminal
`Unsupported(OperationUnavailable)`, even if the server still advertises the
capability: the user expects one reconnect followed by a clear unsupported
result, not repeated reconnects. The native `unknownMethod` cause and
acknowledged evidence survive both.

- The factory keeps the history per engine account and native account and
  method pair, across fresh clients, factory clones and session rediscovery.
  Other method doors keep their own discovery attempt.
- A successfully decoded response clears that pair's entry, implicit
  responses included. Implicit responses use the same history as explicit
  handles: an implicit `Email/set` refusal is keyed as `Email/set` in the
  submission handle's native account, never as `EmailSubmission/set`, also
  for state-only extraction after a failed Email create or import.
- Rediscovery compares session capability URI sets and each native account's
  set; a changed advertisement clears history, an unchanged one keeps the
  terminal guard. State tokens and capability configuration values alone do
  not reset it.
- `SyncEngine::remove_account` calls `AccountFactory::forget_account`, which
  prunes the engine account's entry across factory clones and clears the
  history handed to live clients. Handle drop during restart, `detach` and
  `reattach` keep history, and dropping the last factory owner releases the
  map. A consumer removing an account it already detached calls
  `forget_account` itself.

Initial local capability selection failures stay `Unsupported`; unsupported
sort and filter shapes keep their classifications.

## Acknowledged creates without an id

A success-map entry whose id is absent or empty never yields an id: no create
returns an empty filter, container, event, contact, Email, draft or
submission id. The standalone draft, mailbox, filter, event and contact
creates report it through `error::created_or_unidentified` as an acknowledged
success, `Created` without an id, with a `CreatedWithoutIdentity` warning
holding the `Protocol(MissingField)` leaf and acknowledged evidence: the
object exists, and an enterprise user whose save worked expects "saved", not a
failure inviting a second save. The send doors return the same leaf
(`error::require_created_id`) in their committed-unidentified partial-commit
record (see [send.md](send.md#unidentified-sends)). An omitted create entry
is `IdUnanswered`, not this case.

Every direct single-id reader and the mail-set classifier translate the
request-stamped answer through the ordinary boundary; no caller supplies a
substitute method name or guessed guard. Guarded unanswered writes narrow
idempotency, unguarded ones keep the operation's advice. Send cleanup reports
an unanswered destroy as `CompensationOutcome::Unconfirmed`.

## Partial-commit evidence

The public operation attaches a partial-commit record once; transport and set
helpers return typed progress. Primary application comes from
`Application::from_leaf`. An unreadable send envelope or a missing or
malformed submission result raises application to `Uncertain`, keeping the
protocol leaf and recording the observation barrier. Every transport failure
has net or local evidence, so no boundary guesses a transmission state.
`EnvelopeDecode` and `ResultDecode` carry acknowledged unreadable-success
evidence at every operation boundary.

The single-write legs (the reschedule cancel and replacement create, the
draft-update replacement create and original destroy) share one classifier,
`write_leg_error`: the leaf's own application, raised to `Uncertain` for an
undecodable or missing result or an HTTP answer that may have landed, never
over explicit `Unsent` evidence. An HTTP answer may have landed unless:

- `bifrost_net::Error::proves_refusal` says otherwise: a 429, 401, 405 or 501
  with no earlier possibly committing attempt; or
- it is a bare 4xx with a recognized RFC 8620 section 3.6.1 request-level
  problem (`unknownCapability`, `notJSON`, `notRequest`, or `limit` naming
  its limit) whose body `status`, if any, matches the wire.

A generic problem body is no evidence either way, and a 5xx body cannot
establish refusal. An enterprise user expects a throttled save or reschedule
to be plainly retryable, and never to be offered a blind retry of one that may
have landed. A wrong-method or wrong-account answer to a write is already
`Uncertain` in its leaf.

Calendar and contact writes each use one set call, and bulk streams keep
per-item lanes, so neither needs a separate producer. Send cleanup and its
compensation rules are on [send.md](send.md#refused-submissions-and-cleanup).

## Unsupported refusals

Local refusal helpers use `AccountError::unsupported` through the shared
funnel, keeping provider, scope and diagnostics, and attach a shared
`UnsupportedReason`, read through `AccountError::unsupported_reason`. The
builder checks the reason belongs to an Unsupported kind and keeps it through
decoration. Call sites pass explicit reasons for absent submission, absent
scheduled-send support, unavailable send-as, shared scheduled sends, a shared
account lacking submission, container, label and flag variants, cursor
scopes, MIME projections and the range transport hook; other request and data
shapes use `RequestShape` or `DataRepresentation`. Consumers branch on the
reason, never on diagnostic text or invented native codes.

## Support exports

The mapper keeps typed set, method and problem codes plus HTTP status, and
problem request ids use bifrost-net's correlation shape check. Server
descriptions, problem titles and details and arbitrary limit names are left
out of exports, primary-cause detail included; limit classification still
reads the original name, and exact known limit names stay available. Problem
and method formatting omits raw descriptions and unknown identifiers, and
decode diagnostics keep JSON positions and categories without rejected
values. WebSocket runtime, frame-write and handshake diagnostics use fixed
categories rather than formatting foreign errors, keeping the handshake
refusal status and typed proxy classification; subprotocol mismatches omit
the returned header text. Enterprise users expect support consent to protect
credentials echoed by a server or peer while keeping typed failure and retry
evidence.

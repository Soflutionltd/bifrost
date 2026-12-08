# bifrost error model reference

The shared `AccountError` contract every protocol crate produces and
every consumer (`bifrost-sync`, downstream apps) reads. Lives in
`crates/types/src/error/` and is re-exported from
`bifrost_types::error`. Per-provider wire-to-`AccountError` mapping is
documented in each `reference/<crate>.md`; this doc is the shared
target they map onto. The code is authoritative for anything derivable
(the kind/cause/recovery enums and the `derive` table); this file
captures the load-bearing shape and the invariants the table enforces.

## AccountError

`AccountError` (`account_error.rs`) is an opaque
`Arc<AccountErrorInner>` newtype: `Clone` is one Arc bump, so it rides
through batch lanes, broadcast channels, and `Fatal` wrappers without
deep copies. `#[non_exhaustive]`, no public fields; construction passes through
`AccountErrorBuilder`. The inner
struct carries `kind`, derived `recovery` / `remediation` /
`message_key`, optional `scope` / `operation` / `provider` /
`protocol`, the `DiagnosticInfo`, and the `CauseChain`.

Accessors (all `&self`, cheap): `kind`, `recovery`,
`suggested_remediation`, `scope`, `operation`, `provider`, `protocol`,
`message_key`, `chain`, plus the diagnostic projections below.
`Display` prints `"{message_key} ({kind:?})"` - never free-form
provider text. `StdError::source()` bridges to `chain.outermost()` (or the retained original
AccountError for a foreign-scope revocation) so
`?`-chaining and `anyhow`-style walkers reach the primary cause. Rust's
`StdError` source interface is linear and cannot represent the remaining
sibling evidence; the full ordered chain is available through `chain()` and
the internal support export. Each `Cause` variant is itself `StdError`.

`into_builder(self)` is the **decoration** path, not reclassification.
It unwraps the Arc (clone-on-share), splits the chain into primary +
extras, and returns a builder pre-loaded with the original
primary `PrimaryCause`, top-level fields, and diagnostics. The builder exposes
no kind-changing method. On this rebuilt builder, `push_cause` only appends
secondary diagnostic evidence. The error retains the length of its original
classification prefix across repeated rebuilds; derivation and transmission
validation read only that prefix. On a fresh builder, all supplied causes
participate in classification, including transmission and wire evidence.
Multi-step writes attach a partial-commit record to the unchanged leaf.
Rebuilt builders allow one attachment and preserve an existing record;
decoration never promotes historical evidence into the classification prefix.
Net attempt-history/local-hold classifications retain their own evidence.
Derived fields recompute on `try_build`. The idempotency override and the
primary cause, including its throttle payload and retry hint, are preserved
across the round-trip. Reclassifying to a
different primary kind/cause requires a fresh `AccountErrorBuilder::new`, except
for the types-owned foreign-scope revocation constructor, which prepends its
state cause while preserving the original classification prefix boundary.

`AccountError::unsupported(operation, protocol)` is the canonical local refusal
constructor. It supplies the unsupported request cause, operation and protocol through
`try_build`; `into_builder` adds provider, scope and diagnostics. Provider helpers
retain their existing provider and scope choices. The required `Account::protocol`
supplies the primary protocol for inherited default-method refusals. Implementors
can explicitly return `Protocol::Unknown` when identity is unavailable.
`unsupported_inventory_stream(operation, protocol)` takes explicit protocol
identity and emits only a termination, with no scope or completeness claim.
The provider-neutral MIME renderer uses `Unknown` for unsupported inputs; its
consuming account stamps the protocol at the boundary.

Protocol and provider remain properties of the failing leg, rather than a
blanket account stamp. Composed accounts can fail through DAV, SMTP, EWS or
Google auxiliary APIs while their primary protocol stays IMAP, Graph or Gmail.
`AccountErrorContext`, re-exported from `error` and the crate root alongside
`AccountErrorBuilder`, owns provider and protocol identity
for a translation boundary; builders apply it through `.context(..)`. Context
always replaces protocol. A `Some` provider replaces the existing provider;
`None` preserves it because a provider-neutral transport boundary supplies no
replacement for known account provider identity. Provider
contexts choose the actual failing API once: Gmail, Calendar, People and Drive;
Graph REST or EWS; SMTP or LMTP; IMAP, JMAP and DAV keep their own identities.
Provider-neutral rendering errors acquire identity only at the account boundary.
`ProtocolKind` cursor provenance converts exhaustively to `Protocol` inside
`bifrost-types`. Server recovery reads the error's protocol field: SMTP and LMTP
5xx replies are permanent refusals, while HTTP 5xx replies are transient.
Optional wire diagnostics never supply a competing protocol identity. Contexts
must preserve the failing leg when decorating errors from composed accounts.

Local unsupported refusals may attach `UnsupportedReason` through
`AccountErrorBuilder::unsupported_reason`, read through
`AccountError::unsupported_reason`. It distinguishes submission, scheduling,
foreign sends, container/label/flag variants, cursor scopes, projections and
transport hooks without parsing diagnostic prose. The reason is optional for
other producers and survives cloning and `into_builder` decoration. Recovery
and `unsupported.operation` stay derived from the kind; native codes remain
provider wire evidence. `try_build` rejects a reason on any other kind with
`UnsupportedReasonNotApplicable`. The ledger error digest retains the optional `UnsupportedReason` alongside
the kind, scope, operation, provider, protocol and diagnostics. Ledger envelope
version 15 persists reasons for entries and barriers; versions 3-14 restore
them as unknown. Digests do not reconstruct causes or live recovery advice.

A local `Unsupported` refusal of a write payload may also name what it could
not store: `AccountErrorBuilder::field_violations`, read through
`AccountError::field_violations`, a list of `FieldViolation { field:
PayloadField, indices, constraint: FieldConstraint }` (`error/violation.rs`).
`indices` are positions in the submitted collection before any provider
bucketing; a slot-capacity violation lists every competing position. A
non-empty list promises the operation was refused before any write leg:
`try_build` rejects violations on any other kind
(`FieldViolationsNotApplicable`) and alongside a partial-commit record, so the
caller can edit the payload and resubmit without duplicating an effect. The
list is complete over the checks that run locally once the destination itself
is eligible (a refusal of the destination carries none); constraints a server
enforces later are not promised. For a contact create the same refusal is
available without the write: `Account::contact_create_preflight` runs the
create's routing and payload preparation, shared in each provider with the
create itself, and returns its error (or `Ok` when nothing local refuses)
without sending a request. `ExclusiveWith` states an incompatible pair
and licenses dropping neither. Violations survive decoration and accumulate
across builder calls. They are live-only: not exported in the diagnostic
tiers and not persisted in the ledger digest, since the write doors return the
live error to the caller that can act on it.

## AccountErrorBuilder funnel

`builder.rs`. `AccountErrorBuilder::new(primary_cause)` takes a
`PrimaryCause`. Its exhaustive `kind()` projection is the sole owner of
classification. Attempts and bare wire signals are secondary `Cause` evidence,
so neither can classify a fresh error. Protocol failures carry
`PrimaryCause::Protocol { kind: ProtocolErrorKind, wire: WireCause }`;
`Cause::Protocol` retains both on the frozen chain. Other primary variants
retain their existing chain vocabulary through `From<PrimaryCause> for Cause`.
`Cause::wire()` projects wire evidence from both primary protocol failures and
secondary wire layers; readers do not need to repeat that distinction.

Setters are `#[must_use]` consuming-self decorators: operation, scope, provider,
protocol, secondary evidence, diagnostics, idempotency, unsupported reason,
partial commitment and `with_throttle`. A throttle refinement receives a
`&mut Throttle` only for rate-limit and quota causes; `try_build` rejects a
refinement on other causes with `ThrottleNotApplicable`. Local-hold provenance
cannot be cleared by decoration.

`ServerCause::{RateLimited, QuotaExhausted}` each carry a `Throttle` containing
optional scope, budget identities and local-hold provenance. These fields
cannot occur on other primary failures. `StateCause::{CursorInvalid,
ScopeRevoked, ScopeCapabilityLost}` each require a `CursorScope`. The cause
owns the error's scope and recovery target through construction and
decoration. `.scope(..)` sets diagnostic scope when the primary cause does
not already own it. An enterprise user losing one delegated folder expects
only that folder quarantined. DAV explicitly calls
`AccountError::rebind_cursor_invalidation` so an expired collection token
restarts the exact active cursor key, including legacy keys and equivalent
URL spellings. Rebinding retains the error's evidence.

`ServerCause::Error { status }` owns the classification status. Its kind is
recomputed on every build; a missing primary status never borrows another
cause's status. A fresh builder initializes `DiagnosticInfo::status` from that
primary status. The `.status(..)` decorator replaces diagnostic status for every
family, including an explicit `None`, and survives `into_builder`. Diagnostics
never change classification or recovery. This preserves actual response evidence
supplied by a later protocol boundary without changing whether replay is safe;
an enterprise user expects support telemetry to retain the observed response.

The terminator remains **`try_build` -> `Result<AccountError,
AccountErrorBuildError>`**. The Err arm diagnoses producer bugs. Transmission,
unsupported-reason and partial-commit evidence still have relational invariants
that these cause payloads cannot encode. Remaining build errors are:

- `EmptyChain`: the defensive chain boundary; every builder supplies a primary.
- `UnsupportedReasonNotApplicable`: a local refusal reason on another family.
- `ThrottleNotApplicable`: a throttle refinement on a non-throttle primary.
- `TransportAcknowledged`: transport failure combined with an acknowledged
  attempt in the classification prefix.
- `PartialCommitAlreadyAttached`, `PartialCommitEmpty`,
  `PartialCommitApplication`, `PartialCommitCompensation`,
  `PartialCommitNested` and `PartialCommitTargetLocalUngated`: contradictory or
  invalid operation-effect evidence.

Kind/cause agreement and cursor applicability checks are unnecessary:
the primary cause determines the kind and carries the applicable typed data.
The fallible terminator and translation-boundary expects remain intentional.
Independent attempt evidence can contradict the primary; a shared decorator can
supply a refusal reason for another family; a multi-leg record requires reference,
application and attachment validation. Removing these checks would accept unsafe
replay evidence or silently discard committed work. They cannot be proved by the
primary cause payload alone.

On success `try_build` derives `recovery` (`recovery::derive`),
`remediation` (`recovery::suggest`), and `message_key`
(`message_key::derive`) from the validated parts, then freezes the
Arc. Derivation is pure: same parts in, same classification out.
A malformed sync-state chain passed directly to the internal derivation helper
fails closed as terminal `InternalFailure`; it never panics or invents a cursor
target. The builder's primary-derived kind prevents that shape in normal use.
Acknowledged transport evidence is rejected by `try_build` in the classification
prefix. If passed directly to internal derivation, it is conservatively read as
InFlight in every build profile, without a panic: an enterprise user expects
uncertain writes reconciled rather than a crashed client.

## AccountErrorKind and message keys

`kind.rs`. `AccountErrorKind` (`#[non_exhaustive]`) is the stable
top-level taxonomy with per-family subkind enums:

- `Transport(TransportErrorKind)` - `Network` / `Timeout` / `Tls` /
  `ProxyAuthentication` (an HTTP proxy refused the client's proxy credentials,
  CONNECT 407; key `transport.proxy-authentication`).
- `Authentication(AuthErrorKind)` - `Expired` / `RefreshTransient` /
  `Revoked` / `ReauthorizationRequired`.
- `Authorization(AccessErrorKind)` - admin consent, conditional
  access, policy, scope, permission, account-disabled, mailbox
  unavailable (`MailboxUnavailableKind::{Transient,Permanent}`),
  not-licensed.
- `Server(ServerErrorKind)` - `Unavailable` / `RateLimited` /
  `QuotaExhausted` / `Error { status: Option<u16> }`.
- `SyncState(SyncStateErrorKind)` - cursor invalid, strategy failure,
  scope-capability lost, schema incompatible, capability changed,
  operator-override needed, scope revoked.
- `ControlWaitEnded` (flat): pause or checkpoint wait interrupted by account
  stop or control-channel closure. Cause `StateCause::ControlWaitEnded` retains
  support-only detail; message key `control.wait-ended`.
- `AccountClosed` (flat): local refusal before dispatch on a closed account
  incarnation. Cause `StateCause::AccountClosed`; key `account.closed`.
  Recovery is terminal `Cancelled`, with no suggested remediation. An enterprise
  Outlook user closing an account expects its work to stop, without a retry,
  credential prompt, bug report or claim that an advertised feature is unsupported.
  `bifrost_types::ClosingAccount` is the shared admission boundary that produces it
  for every `Account` method of the account it wraps: a future or stream first polled after `close` is
  called refuses before reaching the provider, admitted work keeps the provider's
  result, and synchronous accessors and cursor classification stay live. The
  post-close contract is stated on `Account::close`.
  `AccountError::account_closed(operation, protocol)` owns construction, including
  account scope; providers decorate it with their identity. This does not erase
  transmission evidence for operations interrupted after dispatch: those retain
  their existing failure and reconciliation classification.
- `ConcurrencyConflict` (flat).
- `Request(RequestErrorKind)` - `Malformed` / `BatchInputInvalid` (caller
  shape faults), `PayloadTooLarge` (provider size or cardinality limit), and
  `PreconditionFailed` (valid request refused by target state). The latter two
  derive terminal `ProviderRefused`, with `FixClientRequest` remediation;
  the user must change the input or refresh and choose a new target. They are
  not `ClientBug` and never automatically replay an unchanged request.
- `NotFound(ResourceKind)` - message, mailbox, thread, calendar, event,
  contact, draft, identity, vacation, push-subscription, account,
  filter (a server-side mail rule: ManageSieve script, Gmail filter,
  JMAP SieveScript - the operation enum already treats filters as first
  class, so a missing one does not borrow an unrelated resource).
- `Unsupported(AccountOperation)`.
- `Protocol(ProtocolErrorKind)` - parse-failed, missing-field,
  contract-violation, partial-response, unknown.
- `Internal(InternalErrorKind)` - a failure on the CLIENT side of the
  wire: this library, or any `Account` implementation (bifrost's own or a
  consumer's), never the provider and never the caller's request.
  `InvariantViolated` (a state the implementation believes impossible: a
  poisoned lock, a type-erased result of the wrong type, a cursor this code
  built that will not serialize), `RuntimeFailure` (a local facility failed:
  the entropy source for a SCRAM nonce), `Panicked` (a contained panic; the
  resource it ran on is dead), `AccountContract` (the sync engine caught an
  `Account` implementation breaking its batch contract), `LimitExceeded`
  (an implementation-defined safety or resource limit, such as a pagination
  walk's page budget: the operation is supported, the implementation
  declined to go further). Its cause is `Cause::Internal(InternalCause {
  kind, detail })`; keys `internal.invariant-violated`,
  `internal.runtime-failure`, `internal.panicked`,
  `internal.account-contract`, `internal.limit-exceeded`.

The three blame families are deliberately disjoint: `Request(_)` describes the
request shape, provider input limit or unsatisfied target precondition;
`Protocol(_)` is the provider sending something wrong, `Internal(_)` is the code in between. Before
`Internal` existed, client-side failures borrowed
`Protocol(ContractViolation)` and told operators to contact the provider
about a bifrost bug.

`message_key::derive(&kind) -> &'static str` is the stable telemetry
namespace: dotted, family-prefixed, hyphenated leaf
(`transport.network`, `auth.refresh-transient`,
`authz.admin-consent-required`, `server.rate-limited`,
`syncstate.cursor-invalid`, `concurrency.conflict`,
`request.batch-input-invalid`, `notfound.message`,
`protocol.partial-response`, `unsupported.operation`, ...). The keys are
exhaustively pinned by
`documented_message_keys_are_derived`. Two collapse subkind detail:
`Server(Error { status })` is always `server.error` (status rides in
`DiagnosticInfo`, not the key), and `Unsupported(_)` is
`unsupported.operation`. The dotted convention is the contract; read
`message_key.rs` for the live list rather than copying it here.

## RecoveryClass

`recovery.rs`. `RecoveryClass` (`#[non_exhaustive]`) is the consumer's
dispatch surface. Four mutually-exclusive, exhaustive helpers partition
it (proven by `recovery_helpers_are_mutually_exclusive_and_exhaustive`):

- `is_retryable()` -> `Retry(RetryAdvice)`.
- `requires_reconciliation()` -> `Reconcile(ReconcileAdvice)`.
- `requires_engine_action()` -> `Engine(EngineDirective)`.
- `is_terminal()` - an explicit match over the terminal variants (`AuthLost`,
  `ProxyCredentialsRejected`, `NeedsAdminConsent`, `NeedsPolicyChange`, `NoPermission`,
  `Unsupported`, `ClientBug`, `ProviderContractViolation`,
  `ProviderRefused`, `UnknownPermanent`, `InternalFailure`).

`EngineDirective`: `RestartScope(CursorScope)`, `RestartAccount`,
`DowngradeStrategy(StrategyDowngrade)`,
`DowngradeCapabilityForScope(CursorScope)`, `SchemaIncompatible`,
`OperatorOverrideRequired { reason }`, `DisableScope(CursorScope)`
(quarantine one cursor scope without escalating account-wide: a revoked
shared/other-user IMAP folder). There is no longer a
`CapabilityChanged` directive - capability shifts route to
`RestartAccount` so the engine re-runs discovery (the
`StateCause::CapabilityChanged` delta is forensic-only).

`RetryAdvice { disposition, retry_hint, reason, throttle_scope }`.
Retry timing is a single **`RetryHint` enum**, not split fields:
`Until(tokio::time::Instant)` (a relative server hint anchored when its
response arrived), `At(SystemTime)` (HTTP-date `Retry-After`) or
`After(Duration)` (caller-relative advice and the hintless fallback, which
anchors wherever it is read). `not_before(now)` and `min_delay(now)` resolve
any of them; a caller comparing or anchoring several hints in one decision
samples both clocks once and uses `remaining(wall, now)` /
`deadline(wall, now)`, so two copies of one `Until` never resolve
differently (the split `not_before` + `min_delay` fields the spec once
carried produced the side-channel bug the convergence rewrite eliminated).
A delta-seconds `Retry-After` is never stored as `After`: bifrost-net
resolves it to `Until` at header receipt and carries it on its evidence
(`FinalResponse::retry_after`, `Error::Status::retry_after`,
`Response::retry_after`), and every classifier reads that field instead of
reparsing headers. An `After` read late restarted the server's clock at each
reader - a 429 whose body drain stalled, a transport that slept part of the
wait before giving up, a push subscribe whose other chunks ran first - so the
user's account waited longer than the server asked, every time. `Until` is
process-local and in tokio's clock domain; it is not serialized. `disposition` is
`RetryDisposition::{SameRequest, AfterStateRefresh, AfterAuthRefresh}`;
`reason` is `RetryReason::{Transport, ServerUnavailable, RateLimited,
QuotaExhausted, ConcurrencyConflict, RefreshTransient}`. Net's rate-limit,
retry-stop and refresh-failure envelopes store this same `RetryHint` type.
Transport wait caps never rewrite the stored server hint. Public net request
evidence couples its private diagnostic history to `AttemptLedger`; consumers
read its typed commit verdict rather than a separate possible-commit flag.

`ReconcileAdvice { reason, guidance, retry_hint, throttle_scope }`:
`ReconcileReason::{TransportDropAfterSend, PartialCompletionSignal,
ThrottledMidFlight, InternalFailureAfterSend, PartialCommit}`
plus `guidance.actions: Vec<ReconcileAction>` where `ReconcileAction`
is `CheckTarget` / `DedupeByClientId` / `ObserveOnly`.
Both advice structs are explicitly `#[non_exhaustive]`.
`ReconcileGuidance` is an ordinary constructible public struct, so the nested
shape is not accidentally sealed.

`ThrottleScope::{CurrentOperation, ScopedResource, Account}`
is the producer hint; the engine lifts the sharable scopes into a
`ThrottleKey::{Owner, Folder, Account, Budget}` bucket.
`CurrentOperation` is a per-call inline delay and never enters a key.

A producer that knows which provider rate budget a throttled request was
charged to names it in the primary cause's `Throttle::budgets`
(or adds it with `Throttle::add_budget`, which deduplicates). Read it back
through `AccountError::throttle_budgets()`. Only rate-limit and quota causes
carry this payload. A `ThrottleBudget` is an opaque,
process-wide identity minted by the protocol crate; it does not embed an
`AccountId`. When an error stamps budgets, the engine records the deadline on
exactly `ThrottleKey::Budget(_)` for each and does NOT also lift the
`ThrottleScope` (recording the account key too would pause every sibling
mailbox the budget exists to keep running); a stamped budget with no retry
hint is held for the one-second local retry fallback. The other half of the
contract is `Account::throttle_keys(account, ThrottleWork)`: the keys a unit of
work (`ThrottleWork::{Scope, Objects, Membership, PushRegistration}`)
consumes, defaulting to none. `PushRegistration` names only what the push
subscribe request itself spends, not the polling of its scopes. A crate that stamps a budget must declare it for the same work, through
the same function of the same routing decision, or the hold is recorded where
no wait site looks. Budgets survive `into_builder`.

There is no tenant- or provider-wide scope. A throttle that spans accounts is
a stamped and declared budget, which reaches every account consuming it
without the error carrying a cross-account identity. Graph once tagged every
throttle tenant-wide, but Microsoft documents the Outlook mail, calendar and
contacts limits per app per mailbox, so a tenant hold paused mailboxes the
provider never throttled; Graph emits `Account` and stamps the mailbox budget
where it can attribute the request.

`Fatal(AccountError)` is the terminal-only newtype. `TryFrom` accepts
iff `recovery().is_terminal()`, returning the error back on the `Err`
arm otherwise. `Fatal` is the type-system collapse point that enforces
"the engine has nothing left to try": every terminal `RecoveryClass`
variant funnels into one carrier. The engine does not ship a built-in
operator-notification queue or permanent-failure dashboard - both
terminal arms emit a structured `TelemetryView` `warn!`; any operator
queue is the consumer's to build off the broadcast
`SyncEvent::Terminated`.

`RemediationAction` (operator-facing suggestion, derived by `suggest`):
`RefreshToken`, `Reauthorize { challenge }` (sign in again; `challenge` is
the resource's `ClaimsChallenge` when the refusal was a Bearer
`insufficient_claims` challenge, read from
`AuthCause::ReauthorizationRequired { challenge }` in the classification
chain. Its `claims()` is the decoded claims request the sign-in must pass,
or a `ClaimsDefect` (missing, undecodable, conflicting, too large) so a
consumer never mistakes an unreadable challenge for an ordinary sign-in. The
value names tenant policy and is internal-only: redacted `Debug`, not
serialized, in no support export, not in the wire ledger, which stores the
unchanged `ReauthorizationRequired` kind. A reconciling `PartialResponse`
whose classification prefix carries a challenge also suggests it: a read can
pass with the current token while the write needs step-up, so the readback
does not prove the requirement met), `CheckProxySettings` (correct the proxy
credentials and rebuild the transport; derived from the
`ProxyCredentialsRejected` recovery itself, so a partial-commit projection that
promotes a secondary leg's proxy rejection still names the proxy, or from
a typed proxy-authentication cause in a reconciling partial response's
classification prefix),
`RequestAdminConsent { needed }`,
`UpdateTenantPolicy`, `CheckMailboxLicense`,
`RetryLater { retry_hint }`, `FixClientRequest`,
`ContactProviderSupport`, `ReportBug` (report to whoever ships the
implementation that failed: this library, or the consumer's own `Account`
implementation; derived for every `Internal(_)` kind, on either of its
recovery arms).

When a partial-commit projection makes a secondary leg's barrier the
headline recovery (`AuthLost`, `NoPermission`, ...), the remediation is that
leg's own suggested remediation, including none: the projection reports which
leg it selected, and the primary leg's chain says nothing about that leg's
failure. A claims challenge on a sibling leg therefore reaches the sign-in it
asks for.

Lifecycle streams report their first classified failure and end. The engine
owns reconnect pacing, throttle holds and directive routing; it treats Retry
and Reconcile as a paced re-run of the lifecycle read. Completed `Polled`
heartbeats or lifecycle changes reset the consecutive-failure count, while
account replacement carries it forward.

### Central derivation

`recovery::derive(kind, scope, operation, chain, throttle_scope,
idempotency_override)` is the single mapping. Two inputs come from
outside the kind: `tx_state` = the first `Attempt` cause's
`TransmissionState` (default `Unsent`), and `idempotent` =
`idempotency_override` else `operation.is_idempotent()` (a `None`
operation is treated idempotent). The rules at altitude (read
`derive_*` for exact rows):

- **Transport(ProxyAuthentication)** -> terminal `ProxyCredentialsRejected`,
  the one transport kind that is not transient. Proxies commonly authenticate
  against the user's directory account, and the transport keeps the proxy
  settings it was built with, so a retry re-sends the rejected password and
  risks a lockout; an enterprise Outlook user expects a proxy-credential
  prompt instead. Never `AuthLost`: the provider's credentials are not in
  question. Its severity ranks above `AuthLost`, because the failure precedes
  the provider and makes any provider verdict on the account untrustworthy;
  partial-commit projection treats it as a barrier like `AuthLost`.
  Producers: JMAP's WebSocket handshake (net's own `connect_tunnel`, typed
  `proxy::TunnelError`, classified by `TunnelError::primary_cause` inside net
  so the match is exhaustive), and every ordinary HTTP request through net
  (`bifrost_net::Error::ProxyAuthentication`, recognised from reqwest's
  CONNECT 407 for an HTTPS origin, never replayed inside the request). A
  token-endpoint CONNECT 407 (`RefreshFailed` whose source, through any
  nesting of `RefreshFailed` and `AttemptHistory`, is `ProxyAuthentication`:
  `Error::is_proxy_authentication_refusal`) projects to the same kind rather
  than `Auth(RefreshTransient)`, with no attempt cause for the outer request.
  A CONNECT refusal after earlier possible-commit evidence still projects to
  `Protocol(PartialResponse)`, keeping the proxy cause and status 407 and
  pairing readback guidance with `CheckProxySettings`.
  A 407 that arrives as a response to a plain-http request net sent to a
  forward proxy (`Error::ProxyAuthenticationResponse`) projects to the same
  kind with no attempt cause: a response cannot prove the origin never saw the
  request, so a non-replayable write reclassifies to `Protocol(PartialResponse)`
  with the proxy cause in its classification prefix. The user can verify the
  write and correct the proxy settings from that same error. A 407 on a direct
  route stays on the status path. Net also latches a CONNECT-refused proxy
  credential and fails later requests through it locally with this kind
  (reference/net/routing.md, "The proxy latch").
- **Transport** (every other kind) -> transient. `transient_retry_or_reconcile`:
  `Unsent`/`Acknowledged`, or `InFlight`+idempotent -> `Retry(SameRequest,
  Transport)`; `InFlight`+non-idempotent ->
  `Reconcile(TransportDropAfterSend, [CheckTarget])`. `Acknowledged` is
  a producer bug here: `debug_assert!` in debug, defensive demotion to
  `InFlight` in release (and `try_build` rejects it upstream anyway).
- **Authentication** -> `RefreshTransient` is `Retry(AfterAuthRefresh,
  RefreshTransient)` (carries the chain's server retry hint); `Expired` /
  `Revoked` / `ReauthorizationRequired` collapse to `AuthLost`.
- **Authorization** -> `AdminConsentRequired` ->
  `NeedsAdminConsent { needed }`; conditional-access / policy / scope /
  not-licensed -> `NeedsPolicyChange`; `PermissionDenied` ->
  `NoPermission { resource }`; `AccountDisabled` and
  `MailboxUnavailable(Permanent)` -> `ProviderRefused`;
  `MailboxUnavailable(Transient)` -> `Retry(SameRequest)`.
- **Server** -> `Unavailable`/`RateLimited`/`QuotaExhausted` route
  through `transient_retry_or_reconcile` (rate/quota propagate
  `throttle_scope` and the retry hint). A rate/quota response on an
  in-flight non-idempotent operation reconciles as `ThrottledMidFlight`
  while retaining both fields, so engine buckets and the reconciliation
  delay still honor the provider signal. `Error { status }`: 5xx (or no
  numeric status while `InFlight`) is transient; everything else (4xx,
  IMAP `NO`/`BAD` not in-flight) -> `ProviderRefused`. The 5xx rule is
  HTTP's, and it does not apply to an SMTP reply: RFC 5321 4.2.1 defines
  the 5yz class as PERMANENT negative completion, so `derive_server` reads
  the error's own `protocol` field (stamped by the failing leg's
  `AccountErrorContext`) and derives an SMTP or LMTP 5xx as
  `ProviderRefused`. Before that row a 554 at the end-of-data terminator
  was `Retry(SameRequest)`: advice to resend a whole message body to a
  server that had just permanently refused it. Pinned by
  `an_smtp_5xx_is_a_permanent_refusal_not_a_retry`.
- **SyncState** -> all `Engine(_)`: `CursorInvalid` -> `RestartScope`
  (scope required by the cause); `StrategyFailure` ->
  `DowngradeStrategy`; `ScopeCapabilityLost` ->
  `DowngradeCapabilityForScope`;
  `SchemaIncompatible` -> `SchemaIncompatible`; `CapabilityChanged` ->
  `RestartAccount`; `OperatorOverrideNeeded` ->
  `OperatorOverrideRequired { reason }`; `ScopeRevoked` ->
  `DisableScope`. CardDAV uses this for a
  personal contact collection reclassified as a directory: no sync strategy is
  eligible, so it retires the original cursor scope rather than retrying or
  downgrading. The directory refusal's redirect evidence is preserved.
- **ControlWaitEnded** -> terminal `Cancelled`, with no retry, engine action,
  or suggested remediation. The account incarnation can no longer satisfy the
  wait; this does not blame the caller or claim a durable boundary.
- **AccountClosed** -> terminal `Cancelled`, with no suggested remediation.
- **ConcurrencyConflict** -> `Retry(AfterStateRefresh,
  ConcurrencyConflict)`.
- **Request** -> `Malformed` / `BatchInputInvalid` derive `ClientBug`;
  `PayloadTooLarge` / `PreconditionFailed` derive terminal `ProviderRefused`.
- **NotFound** -> `ProviderRefused` (unconditional; the per-operation
  "this NotFound is benign, absorb it" policy is **not** in this module
  - it lives at the call site in each protocol crate's operation, which
  swallows the absent-resource case before building an error).
- **Unsupported** -> `Unsupported(op)`.
- **Protocol** -> parse / missing-field / contract-violation ->
  `ProviderContractViolation`; `PartialResponse` -> `Retry(SameRequest)`
  if idempotent else `Reconcile(PartialCompletionSignal, [CheckTarget])`,
  plus `DedupeByClientId` only for a table-non-idempotent operation outside
  the destroy and relocation families;
  `Unknown` -> `UnknownPermanent`.
- **Internal** -> never retried: an implementation failure is deterministic
  or has left its resource dead, and retrying one in a loop is worse than
  stopping visibly. `InternalFailure` (terminal), except `InFlight` on a
  non-idempotent operation -> `Reconcile(InternalFailureAfterSend,
  [CheckTarget])`: the failure struck after the request may have reached the
  server, so whether it landed is read back rather than declared. `InFlight`
  on an idempotent operation stays terminal - replay being safe does not
  justify re-running broken code. The reconcile arm is only as good as the
  producer's attempt evidence, since a missing `Attempt` reads as `Unsent`:
  every producer that fails mid-exchange must stamp its transmission state
  (IMAP's driver death stamps the caller's phase - `Unsent` when the driver
  never committed the command to its first write, `InFlight` once it had).

State-history expiry is not a provider contract violation. A producer with an
engine cursor reports `SyncState(CursorInvalid)` with its cursor scope so the
engine can restart it. A long-lived producer that owns its position locally
may instead recover before exporting an error: JMAP mailbox lifecycle diffs
a fresh name snapshot and resumes polling when change history expires.

Remote cursor loss is evidence about the request, not about the error's
diagnostic scope. Only a request that presented a cursor (a JMAP `sinceState`
or anchored query, a Graph delta page, a Gmail `history.list`) names a
recovery target, and the producer types that target into the request's
context: JMAP's `RequestContract`, Graph's delta context, and
`bifrost_net::StatusPolicy::cursor_recovery_target` for the shared HTTP status
ladder. A request merely filed under `ErrorScope::Cursor` for support (a
profile probe, a label fetch, a public-folder full scan) has no server position
to lose: its 404 or 410 keeps the status classification, and an enterprise
user sees a retry or a refusal rather than a mailbox resync. A typed cursor-loss
signal (JMAP `cannotCalculateChanges` or `anchorNotFound`, Graph
`ResyncRequired` / `InvalidDeltaToken` / `SyncStateNotFound`) sent to a
request that presented no cursor contradicts the request and maps to
`Protocol(ContractViolation)`; it is remote input, so it never panics. Local
cursor failures (a cursor that does not decode, a scope mismatch) always know
their cursor, and their converters take it as a required argument. IMAP is the
one producer whose evidence is not a request: a mailbox-state response code
without a known folder maps to `CapabilityChanged`, an account rediscovery,
rather than inventing a folder to restart.

For a non-idempotent PartialResponse input, reconciliation always includes
CheckTarget. DedupeByClientId is added only when the operation table itself
calls the operation non-idempotent and
`AccountOperation::reconcile_dedupes_by_client_id` holds, independent of an
override. Creates, sends, uploads and subscriptions need duplicate detection.
The relocation family (bulk and thread moves, container add and remove,
container renames and moves) gets CheckTarget only: none carries a client id,
and every flat PartialResponse producer for them addresses an existing object
by id (Graph and EWS move, JMAP `mailboxIds` and Mailbox updates, Gmail label
modify). EWS move does create a replacement item, but nothing correlates it by
client id; whether it landed is the destination read-back CheckTarget already
asks for. IMAP's COPY-based move fallback, the one path that can leave a second
copy, reports through a partial-commit record (`Copied`, `Blocking`) whose
replay protection never consults the table. An Outlook user whose move got no
answer expects the message shown where it actually is, not a duplicate hunt,
and a same-submission item the server explicitly declined keeps its own retry
rather than being promoted into protected read-back. The destroy family (destroys, thread
deletes, draft discards, scheduled-send cancels, container, filter, contact
and event deletes, expunges) gets CheckTarget only: removing an object
creates nothing a client id could find twice, and an Outlook user whose
delete got no answer expects the client to check whether the item is still
there and delete it again. That CheckTarget means the ORIGINAL target - its
ids, validator or epoch - never a same-named replacement or a re-resolved
thread membership, and an absent scheduled-send handle does not prove the
cancel landed (the send may have gone out). Narrowed absolute writes and an
absent operation get CheckTarget only.

### Local refusals

**A request a protocol crate refuses LOCALLY, before any byte of it is sent,
is never a provider fault.** `Protocol(_)` means the provider sent something
malformed, out of sequence, or incomplete; it derives
`ProviderContractViolation` - terminal, remediation "contact provider
support" - and filing a local refusal there tells the operator to blame the
provider for the client's own decision. Every producer maps a local refusal by
what the refusal is about:

- **The caller's input cannot be expressed** (malformed or out-of-range
  arguments, an empty list the grammar forbids, a command the caller issued in
  a state that does not permit it) -> `Request(Malformed)`, so `ClientBug`. A
  state refresh does not make such a request valid, so it must not be
  retryable.
- **The server lacks a capability the request needs** (an extension it does
  not advertise, a command its protocol revision removed), or the client does
  not implement a variant of a published `#[non_exhaustive]` request type ->
  `Unsupported(operation)`.
- **Local state moved under a queued command** (the session left the states
  the command needs while it waited behind another) -> transient:
  `ConcurrencyConflict`, so `Retry(AfterStateRefresh)`, with an `Unsent`
  `Attempt` cause. The one exception is state that moved because the
  connection is gone (a completed LOGOUT or BYE): that is a transport condition,
  `Transport(Network)` with `Unsent`.

A missing `Attempt` cause reads as `Unsent` in `derive`, so a refusal with no
transmission evidence is already classified as unsent; stamping `Unsent`
explicitly is still right wherever the producer knows it.

The rule is about the refusal, not about where it is raised: a validation made
AFTER bytes of the same exchange are on the wire (a SASL step mid-exchange, a
post-OK stream upgrade) is not a local refusal of an unsent request, and its
classification and connection handling are the producer's to argue
separately. A local INVARIANT failing there is still the client's fault
(`Internal(InvariantViolated)`, with the exchange's transmission state);
whether the connection survives is the producer's call, and IMAP retires it.

## Cause chain

`cause.rs`. `CauseChain` is a non-empty ordered `Vec<Cause>`:
`outermost()` (the primary, index 0) and `root()` (last). `Cause`
(`#[non_exhaustive]`) variants:

- `Transport(TransportCause { kind, message })`,
- `Attempt(AttemptCause { transmission_state, answer })`,
- `Auth(AuthCause)`, `Access(AccessCause)`, `Server(ServerCause)`,
  `State(StateCause)`, `Request(RequestCause)`,
- `Wire(WireCause)`,
- `Internal(InternalCause { kind, detail })` - the cause an
  `Internal(kind)` error must carry, `kind` matching.

`AttemptCause` / `TransmissionState::{Unsent, InFlight, Acknowledged}`
is the **transmission-evidence** carrier: it is what `derive` reads to
choose retry-vs-reconcile, and what `try_build` cross-checks against
`Transport`. Producers thread it via `push_cause` on a fresh builder.
An attempt appended after `into_builder` is diagnostic evidence only.

`answer: AnswerEvidence` is what the producer knows about the answer beyond
its arrival: `Unspecified` (the `AttemptCause::new` default) or
`UnreadableSuccess` (`AttemptCause::unreadable_success()`, always
`Acknowledged`): a success status arrived and its body could not be read.
`derive` ignores it; partial-commit application reads it (below).
JMAP response decode failures retain this evidence for reads as well as writes:
an answer arrived even when unreadable. Their `Protocol(ParseFailed)` kind
still derives terminal `ProviderContractViolation`, not a transport retry.
Transmission evidence describes what happened; protocol classification decides
whether another attempt is useful. Only a
producer that knows the status was a success stamps it - Google's post-200
`JsonDecode`/`Base64` and Graph's `GraphError::Json`. A decoded refusal whose
body broke the contract (an IMAP tagged `BAD` response code, a malformed Graph
400 body) is plain `Acknowledged`: kind plus acknowledgement is not evidence of
an unreadable success. The cause summary exports `answer` only when it is not
`Unspecified`.

`ServerCause` carries the optional `RetryHint` for the
unavailable/rate/quota arms (the only structural channel for retry
timing). `StateCause` carries engine-directive payloads
(`StrategyDowngrade`, `CapabilityChanged { delta }`,
`OperatorOverrideNeeded { reason }`).

`RequestCause::NotFound { what, id, evidence }` carries an `AbsenceEvidence`
every constructor must state; there is no default. `Unqualified` means the
producer adds nothing beyond the kind (every provider's ordinary not-found).
`Ambiguous` means a server answered but the answer is documented to mean
something other than absence as well: Exchange's EWS `ErrorItemNotFound`, which
also covers denied access, and SMTP's bare 550 and 551 and the X.1.2, X.1.6 and
recipient X.4.4 enhanced codes, which are routing or policy refusals (SMTP's
X.1.1 says the mailbox does not exist and stays `Unqualified`). `Local` means no
server reported the resource absent and the classification is the client's: a
client-side refusal, absence rebuilt from a cursor, a ManageSieve update refused
because the listing omitted the script, a JMAP scheduled send whose submission
is missing, sent or canceled (the Email may live on), a CalDAV object that lacks
the requested component or instance. A protocol's own specified miss for the
addressed object (HTTP 404, a JMAP `notFound` id, an IMAP `UID FETCH` with no row)
is `Unqualified`. The kind, message key and recovery ignore the evidence.
`AccountError::permits_absence_inference(what)`
reads it from the primary cause only, so decoration cannot change it, and is the
predicate consumers use before settling an outcome on an `AccountError`'s
absence: sync destroy read-back, Graph's absent-subject skip and its `$batch`
404 skip, Gmail's permanent thread delete and the Gmail cursor bridge. A
protocol answer that is settled before any `AccountError` is built does not pass
through it: JMAP's mail `/set` classifier skips a correlated per-item `notFound`
directly, which is the protocol's own specified miss. It is
policy, not proof: `Unqualified` is accepted because it is what every provider
reported before the evidence was typed. Requiring positive evidence instead was
considered and refused: a correctly routed, correlated ordinary miss is each
provider's documented absence, and refusing it would turn a message deleted
elsewhere into an error on every move and delete, where an Outlook user expects
it simply gone. The cause summary does not export it.

`WireCause` preserves native diagnostic evidence. Its raw code does not
classify the error or choose its protocol. The failing leg's protocol field
chooses the meaning of numeric statuses: SMTP and LMTP 5xx replies are permanent
refusals, unlike HTTP 5xx retries. Wire causes do not affect this decision. The native
vocabulary preserved for support exports includes:
`Graph(GraphSignal)`, `Jmap(JmapMethod)`, `Imap(ImapResponseCode)`,
`Smtp(EnhancedStatusCode)`, `Gmail(GmailSignal)`, and
`MalformedResponse { protocol, detail }`. These provider vocabularies live in
`bifrost-types` on purpose, as the typed vocabulary a consumer branches on
without depending on each provider crate; a new provider code is a change
there. `GraphSignal`, `JmapMethod` and `GmailSignal` are each declared once
(variant, canonical spelling, known aliases), which generates their public
`code()`, `from_code()` and `KNOWN`, so the two directions cannot drift; the
Graph and Google crates decode through `from_code()` and keep only their own
`Unknown` construction. `ImapResponseCode::code()` is public and hand-written,
because the IMAP codec owns decoding. `code()` is the canonical spelling, not
necessarily the received one: an alias (Graph `syncStateNotFound`, Google's
`google.rpc` status spellings such as `INVALID_ARGUMENT`) decodes to the named
variant, so a wire cause's summary carries the canonical code and no detail,
while the error's own `native_code` keeps the spelling the server sent. A
provider projection can still be lossier than the vocabulary: that is a defect
in the projection, not a property of the vocabulary. `Cause::summary()` projects any
cause into a flat `CauseSummary` for the internal export tier. Alongside kind,
detail, transmission state, status, and native code, the projection preserves
structured transport kind, access resource and needed scope, strategy
downgrade, capability delta, invalid batch items, unsupported operation, and
invalid argument field evidence.

### An `AccountError` is not durably serializable, on purpose

Several `Cause` payloads are `&'static str` (`AccessCause::InsufficientScope
{ needed }`, `AccessCause::AdminConsentRequired { needed }`,
`RequestCause::InvalidArgument { field }`). A decoder holding bytes cannot
produce a `&'static str` without leaking, so a byte-exact `AccountError` round
trip is not merely expensive - it is unrepresentable, and no amount of codec
work changes that. Nothing in this workspace offers one.

`bifrost-sync`'s ledger envelope is the one place that persists an error, and it
persists a DIGEST: the exact classification (`AccountErrorKind`, `ErrorScope`,
operation, provider, protocol) plus the whole `DiagnosticInfo`, decoded into the
plain `ErrorDigest` record. No `AccountError` is reconstructed, so no cause
chain, `recovery()` or remediation is synthesized for it. The primary cause,
secondary causes, throttle payload, `idempotency_override` and the
partial-commit record are not persisted. Ledger rows are coverage/repair
evidence an operator reads, never replayed and never an input to a decision;
see `reference/sync/formats.md` under "Ledger envelope". Any future caller wanting to
persist an error owes the same argument, because an error rebuilt from a digest
would carry recovery derived from an invented cause rather than the
classification the producer made.

## Batch and stream outcomes

`batch.rs`. `BatchOutcome<T, K = BatchItemId>` (`#[non_exhaustive]`, immutable) is the
**three-lane** result of a `Vec<BatchItem<_>>` operation:
`succeeded: [BatchSuccess<T, K>]`, `failed: [BatchFailure<K>]`,
`uncertain: [BatchUncertain<K>]`, plus an `order` index so `iter()`
replays stable builder push order. Consumers correlate by each outcome's
`item` key because iterator position carries no submission meaning. The lanes are closed by design - a fourth
lane is a deliberate breaking change, never a wildcard-absorbed
extension. `BatchFailure` and `BatchUncertain` each carry an
`AccountError`; the uncertain lane is the batch analogue of an
`InFlight` non-idempotent drop and always queues for read-back.

The key type `K` distinguishes identity domains. `BatchItemId(String)`
correlates caller-minted Vec-batch entries back to their submitted `BatchItem`;
`ObjectId` keys object operations; `SubmissionIndex(usize)` keys positional
ledgers. `BatchInvariantError<K>` retains typed missing, duplicate and unknown
keys. `BatchOutcome::map_keys` can attach a caller payload after ledger closure,
preserving every lane and the order index. `BatchOutcomeBuilder` accumulates via `push_succeeded` /
`push_failed` / `push_uncertain`, then `finalize(&expected)` enforces
the **accounting invariant**: every submitted id appears in exactly one
lane, with no missing / duplicate / unknown ids, else
`BatchInvariantError { missing, duplicates, unknown }`. This is a
producer-bug surface caught by per-crate tests.

Boundary contract for batch-shaped `Account` methods: **`Err(_)` means
nothing was transmitted** (whole-request failure); **`Ok(BatchOutcome)`
means every item is accounted for exactly once** across the three
lanes. `validate_batch_input` is the pre-flight guard - empty input or
empty/duplicate `BatchItemId`s surface as
`Request(BatchInputInvalid)` before any byte crosses the side-effect
boundary. The guard returns the classified `AccountError` directly. Empty
input uses `RequestCause::BatchInputEmpty`, with no fabricated item id;
item-specific failures use `BatchInputInvalid { items }`.

`validate_batch_input(items, protocol, operation)` takes the operation as a
required parameter, not as something the caller decorates afterwards.
Centralizing the construction is exactly what made dropping it possible -
the first centralization did drop it, and SMTP's rejections stopped
reporting `AccountOperation::Send`, leaving telemetry and support exports
unable to say which operation refused the input and the derived idempotency
wrong on top of that.

`Protocol::Unknown` exists for provider-neutral errors and engine errors whose
failing-leg identity is unavailable. Checkpoint-only contract constructors
cannot infer a protocol from an untagged backfill checkpoint; the primary
`Account::protocol()` is not necessarily the origin of a composed payload.
Protocol crates know their own failing leg and must stamp it explicitly.

The same three lanes carry `push_subscribe`, whose input is a scope list
rather than a `Vec<BatchItem<_>>`. `PushSubscription { handle, outcomes }`
puts a `BatchOutcome<CursorScope, SubmissionIndex>` beside an optional handle: the handle
covers exactly the succeeded lane, refused scopes carry their own
scope-correlated `AccountError` in the failed lane, and the handle is absent
when no scope was accepted. `SubmissionIndex` keys are the scopes' submission
positions, because a `CursorScope` is not an id and one request may legitimately
name the same folder twice. No fourth lane and no parallel contract: an
`Err(_)` from `push_subscribe` still means no scope was subscribed at all,
and is a whole-request fault (push unavailable, an outage or lost
authorization that left nothing subscribed, a rolled-back create). The
converse does not hold: a request whose every scope was refused for its own
standing reason is `Ok` with no handle and every scope on the failed lane, so
the caller can tell a per-scope verdict from a fault to retry.

`stream.rs`. `ItemOutcome<T, K = ObjectId>` is the streaming counterpart -
`Succeeded(BatchSuccess<T, K>)` / `Failed(BatchFailure<K>)` /
`Uncertain(BatchUncertain<K>)` - the same closed three-lane model, emitted
per item instead of collected. Account streaming methods use `ObjectId` keys,
echoing the requested identity without converting through `BatchItemId`.
The mutation campaign checks each key against the current submission before
accounting or recovery side effects; hydrated payload identity is independently
checked by read-back. `ItemOutcome::from_submission_error(item, error)`
owns whole-submission failure attribution. It uses the partial record's primary
application when present, otherwise `Application::from_leaf`: classification-prefix
InFlight, unreadable-success evidence or reconciling leaf recovery is Uncertain;
other errors are Failed. Retry advice alone cannot decide application: an
idempotent in-flight write can retry while still being uncertain. An HTTP 5xx
on a message submission can follow queueing, so providers record an uncertain
submission and require observation before retry. A primary with explicit
refusal evidence retains its classification when earlier legs committed.
Producers retain per-id
progress outside the helper when it proves earlier accepted bodies or non-dispatch.
Enterprise mail users expect ambiguous writes checked and explicit refusals reported
without losing known earlier effects.
Deliberately not `#[non_exhaustive]`: a
wildcard arm would let stale consumer policy silently apply to a new
lane. `MutationSuccess::{Applied, Skipped, Downgraded { actual }}` is the
mutation success payload, and the three are distinct answers to
distinct questions: `Applied` means the target is in the requested
state, `Skipped` means no write was needed or the subject was confirmed absent under
`AccountOperation::skips_absent_target`, and nothing was done by this call;
`Downgraded` means the provider accepted a WEAKER operation - a real write
landed, but not the one requested, and `actual: MutationEffect` says
what weaker operation landed.

`Downgraded` exists because reporting either neighbour in its place is
a wrong answer a consumer cannot detect. Gmail `bulk_destroy` under the
`gmail.modify` OAuth scope cannot permanently delete, so it falls back
to moving the messages to Trash: reported `Applied`, the engine believed
a state it re-observed as false on every subsequent pass and re-issued
the destroy forever; reported `Skipped`, a real mutation would be
hidden. `bifrost-sync` reports it in its own `TargetOutcome::Downgraded`
lane, carrying the reported effect. It neither retries nor
reads the target back against the original request: the campaign preserves
the provider's weaker-effect report as its accounting.
Gmail reports `MovedToContainer(TRASH)`. A provider that applied only the
representable subset of a flag operation reports
`FlagsPartiallyApplied { unsupported }`, preserving the flags it could not
apply for read-back and diagnostics. It is deliberately NOT queued for
resubmission: a downgrade is not
transient, and replaying it earns the same downgrade.

An acknowledged, non-empty weaker write is the precondition of
`Downgraded`. It proves the provider accepted the weaker operation, not that
the target's observable state moved: a partial flag write against a message
already in that state is still `Downgraded`. The weaker write need not name
a requested flag - a Graph full-replace `Set` naming only flags Graph does
not model still clears read, flagged and categories, and is reported
`FlagsPartiallyApplied`. An operation the provider could not perform at
all - its projection is empty, so no request is even sent - is not a
downgrade and must not borrow the lane. It produces `ItemOutcome::Failed`
per id with `Unsupported(operation)` -> `RecoveryClass::Unsupported`,
which is permanent and not retried. This matters beyond tidiness:
`bifrost-sync` treats `Downgraded` as a completed reported effect, reports it
as `TargetOutcome::Downgraded` with the effect, and excludes the
target from read-back. A no-op wearing the downgrade lane would therefore be
misreported as a successful weaker mutation and bypass observation that could
expose the non-landing. Protocol crates: if there is nothing you could do,
say so in the failure lane.

## Diagnostics and consent tiers

`diagnostic.rs`. `DiagnosticInfo` holds `request_id`, `trace_id`,
`status`, `native_code`, and `text: Vec<DiagnosticText>`.
`DiagnosticText { value, visibility }` tags each string
`DetailVisibility::{UserSafe, SupportOnly}` (constructors
`user_safe` / `support_only`). This tagging drives a graduated
consent-tier export off `AccountError`:

- `telemetry_fields()` / `support_minimal()` -> `TelemetryView`:
  discriminants + ids + structured recovery fields + transmission state.
  Producer-supplied ids and native codes pass through the bounded, single-line
  `TelemetryToken`; rejected values remain support-only text and are omitted
  from telemetry. **No free-form text** (`telemetry_has_no_free_form_text`); safe
  to ship to metrics unconditionally. The token bounds length and charset, not
  cardinality: `request_id` and `trace_id` are per request, and `native_code`
  keeps a provider's unknown extension codes as received, because a fixed
  placeholder erased what an operator needs about an unrecognized code. Bounded
  metric labels come from `kind_discriminant` and `message_key`.
- `user_safe_text()` -> iterator over only the `UserSafe` strings.
- `support_consented()` -> `SupportExportConsented`: telemetry +
  user-safe text + support-only text + `scope`. Requires user consent.
- `support_internal()` -> `SupportExportInternal`: the consented export
  plus the full `chain` as `CauseSummary`s. Internal tier only.

Consent grants access to diagnostic detail, never credentials. Shared HTTP
response diagnostics retain status, header names/counts and captured body byte
counts, but omit body text and arbitrary response header values at every tier.
Every HTTP mapper (generic net, Google, Graph, JMAP) exports validated provider
correlation ids through request_id and trace_id, including telemetry, and
validates them only through the public `bifrost_net::account_error` helpers
(`correlation_id` is the single shape check). Request headers are x-request-id,
request-id, x-ms-request-id, x-goog-request-id, x-google-request-id and
x-guploader-uploadid in priority order. Trace headers are traceparent, then x-cloud-trace-context (prefix before
slash). Traceparent requires four lowercase hex fields of lengths 2/32/16/2,
a version other than ff and nonzero trace and parent ids. Other values require
1 to 256 ASCII alphanumeric or `-_./;=` bytes, no whitespace, and no
case-insensitive authorization, bearer, basic, password, secret, token, cookie,
credential, api-key, api_key or apikey substring. Entire values are checked
before extraction, invalid values are skipped without trimming, and empty cloud
trace ids are rejected. Shape checks cannot identify opaque credentials that
share the accepted id shape. Net Error Debug retains local Network/Tls messages;
credential-URL redaction replaces them with fixed text. Foreign refresh sources
remain absent from Debug and diagnostic prose. Protocol code still receives raw
wire evidence for typed interpretation; it must not export arbitrary server text
as diagnostic detail. Token-source failure diagnostics preserve classification
and retry hints without foreign error prose.

Graph REST unknown error codes and `innerError.code` pass through the public
`bifrost_net::account_error::correlation_id` shape check before entering exported
cause chains or diagnostic text. Rejected unknown codes retain an empty unknown
signal and status-based classification; rejected inner codes are omitted. Known
Graph codes are classified before filtering, so names containing credential
markers (for example `InvalidDeltaToken`) retain their typed meaning.

All export structs are `Serialize`; `TelemetryView` projects the
recovery fields (disposition/reason/throttle for retry,
reason/actions/throttle for reconcile, none for terminal) via the
`recovery_fields` / `recovery_discriminant` matches in
`account_error.rs`.

Historical sync debt uses the same text visibility distinction without
reconstructing live error advice. `SyncEngine::debt` removes support-only text
from its inspection snapshot; `debt_support_consented` retains it and requires
user consent. Both entries and barrier incidents follow this rule. The store
codec retains full historical diagnostics for persistence. A debt snapshot is
not a telemetry export: unconditional telemetry must still omit all free-form
text, including user-safe text. No cause chain is reconstructed for either
inspection tier.

## Scope, operation, provider, protocol

`scope.rs`. `ErrorScope` (`#[non_exhaustive]`, custom `Serialize`)
locates the failure: `Account`, `Cursor(CursorScope)`, and id-bearing
`Mailbox` / `Owner` / `Message` / `Thread` / `Calendar` / `Event` / `Contact` plus the
collection variants, `Filter { id: ServerFilterId }` for a native filter or
script, `Submission`, `CloudFile`, `UploadSession`, `Namespace { prefix }`
for an IMAP namespace prefix, plus `DirectoryGateway { url }` for a
read-only directory endpoint that a multi-gateway lookup skipped. The id-bearing variants use the same typed ids as
the account surface (`MailboxId`, `PrincipalId`, `ObjectId`, `ThreadId`, `CalendarId`,
`EventId`, `ContactId`, `ServerFilterId`) and serialize their inner strings for support exports.
`Mailbox` names a native container; `Owner` names a principal whose shared
surface failed. Owner scopes serialize as `kind = owner` and have no resource
kind, so a missing principal is never mistaken for a missing mail folder.
`AccountError::throttle_holds` preserves that distinction in `HoldTarget`:
Owner carries PrincipalId; native Mailbox and folder or folder-type cursor
errors carry the canonical FolderId through the explicit Mailbox-to-Folder
conversion. Engine keys keep principals separate from containers.
`ErrorScope::resource()` and `object_id()` centralize the exhaustive resource and borrowed-id projections: Event maps to Event; `CalendarCollection` and `ContactCollection` map to Calendar and Contact with no id, so a collection-scoped not-found or permission refusal stays typed in every crate; cursor scopes have neither; and Submission/CloudFile retain ids without a matching resource kind.
`scope_fields` is the single source for both the declared struct field
count and the fields written, so the count cannot drift from the body
across the variable-width cursor shapes - a drift that self-describing
JSON hides but length-prefixed formats turn into corrupt output.
`AccountOperation` is the large
`#[non_exhaustive]` operation enum; its exhaustive `is_idempotent()` table
requires an explicit replay classification for each new operation. It is the
default idempotency source `derive` consults when no explicit
`idempotency_override` is supplied. This is a logical-operation recovery
policy, not proof that every HTTP leg of that operation is replayable.
An event/contact update can contain a MOVE or conditional create-PUT; its
request failures narrow through net evidence, and multi-step writes derive
operation recovery through their partial-commit record.
The request's `ReplayPolicy` decides wire replay. When a non-replayable
request may have committed, net stamps `idempotency_override(false)` during
translation. The operation table is the default otherwise and for every
non-HTTP protocol. Widening is an operation-level producer decision on requests
declared replayable only. Overrides compose monotonically: `false` wins in
either setter order and survives cloning and `into_builder` decoration. A
later request guard cannot erase earlier evidence that replay is unsafe.

An HTTP acknowledgement does not prove refusal: net preserves 401/429 refusal
retries, but stops at a 5xx or other configured ambiguous status on an
unreplayable request. It translates that ambiguity to PartialResponse with
InFlight evidence and a false override before invoking the generic server
mapper, whose acknowledged retry rule remains unchanged.

## Warning is outside the error model

`warning.rs`. `Warning` is advisory: it never aborts a stream or instructs
replay of its successful parent operation. Alongside diagnostic text it carries
optional `scope`, originating `error: AccountError`, and `strategy_downgrade`.
The error retains its recovery class, remediation and consent-controlled
cause chain; consumers may inspect it without reclassifying the warning as an
operation failure. Explicit warning scope takes precedence over the error's
optional scope.

Discovery's skip lane is `WarningKind::ScopeSkipped` with this classified
evidence, using the same scope/error vocabulary as `SkippedScope` in pages and
factory results. A delegate outage must leave primary mail usable while still
letting an enterprise user distinguish retryable downtime from a revoked grant.
`StrategyDowngraded` carries `StrategyDowngrade` for IMAP transitions, including
a direct QRESYNC-to-Basic fallback. `UidCountMismatch` carries both counts;
`NotifyRefused` retains the classified refusal. Engine advisories use
`WarningKind::Engine(EngineNotice)`, with bounded cases and counts for recovery
budgets, scope disable/downgrade, operator override, barriers, incomplete coverage,
push health and reconciliation. Scope lives on the enclosing warning.

`OperatorOverrideReason` crosses `StateCause::OperatorOverrideNeeded` and
`EngineDirective::OperatorOverrideRequired` without flattening. Known reasons
name exhausted establishment, an account restart exhausted opening the
replacement connection (`AccountOpenRetryBudgetExhausted`), reading the
replacement's topology or memberships (`AccountDiscoveryRetryBudgetExhausted`),
waiting on local sync storage (`CheckpointStoreRetryBudgetExhausted`), tearing down push subscriptions (`PushTeardownRetryBudgetExhausted`), or restoring
push subscriptions (`PushRecreateRetryBudgetExhausted`), unsupported recovery
classification and Outlook configuration. A restart names the failed step so
the operator can investigate the connection, folder and membership listing,
checkpoint store, push service or mailbox sync. Custom reasons retain support-only text in `Other`.

`ChangeStreamLagged` is structural on purpose - the multiplexer's
`ChangesReceiver` mints it (and only it) when broadcast ring overflow
destroys batches, and a consumer's detach/reconcile recovery keys on the
kind rather than on message text. `InventoryEndedUnannounced` is structural
for the same reason: both engine inventory front ends mint it when a
provider's inventory stream ends with neither `Done` nor `Terminated`, and
the scope it names is not treated as complete.

## File map

```
crates/types/src/error/
  mod.rs           // module + public re-exports
  account_error.rs // AccountError, accessors, into_builder,
                   // StdError bridge, TelemetryView projection
  builder.rs       // AccountErrorBuilder + try_build invariants
                   // (AccountErrorBuildError)
  kind.rs          // AccountErrorKind + subkind enums
  message_key.rs   // derive() stable dotted namespace
  partial.rs       // historical effects, compensation, derived operation plan
  recovery.rs      // RecoveryClass, derive/suggest, RetryHint,
                   // EngineDirective, Fatal, ThrottleKey/Scope
  cause.rs         // PrimaryCause, Throttle, Cause/CauseChain, Attempt/TransmissionState,
                   // WireCause provider vocabularies, CauseSummary
  batch.rs         // BatchOutcome three-lane + builder/finalize,
                   // BatchItemId, validate_batch_input
  stream.rs        // ItemOutcome, MutationSuccess
  diagnostic.rs    // DiagnosticInfo/Text, DetailVisibility,
                   // TelemetryView, support-export tiers
  scope.rs         // ErrorScope, AccountOperation (is_idempotent),
                   // Provider, Protocol
  warning.rs       // Warning + WarningKind (outside the error model)
```

## Page completeness

`Page::truncated` defaults to false at every constructor. It signals a result
limit that cut results short with no continuation for the cut part. That page
need not be terminal: a Graph search walk sets it where one mailbox hit the
`$search` ceiling and still continues into the next, so consumers OR it across
a walk's pages. It is independent of `failed_ids`
(resources that could not materialize) and `skipped_scopes` (scopes that failed).
A missing `next_cursor` means terminal, not necessarily complete. CardDAV
directory gateways use this signal for collection-level 507 truncation and
local overflow beyond the global caller limit. A skipped gateway uses
`ErrorScope::DirectoryGateway { url }`, so its omission is identifiable.

Thread search answers a `ThreadSearchPage`, which adds one lane beside its
`Page<ThreadId>`: `unplaced`, the confirmed matches the provider could not
place in a thread, each its owner-qualified message id plus a
`Protocol(ContractViolation)` scoped to that message. It is advisory, like
`skipped_scopes`: the page and its continuation stand, and an unplaced hit
is a known match (shown as a lone message), not a scope whose results are
unknown. A page whose every hit is unplaced has empty `items` and is still a
success.

## Caller mutation preconditions

A supplied shared patch or bulk target `expected_version` must either reach a native atomic
precondition or be refused with `Unsupported(operation)` before I/O. Unsupported
token kinds, weak DAV validators and multi-request relocations that cannot keep
the guard use that refusal, never a blind write. A server precondition rejection
is `ConcurrencyConflict`, deriving `Retry(AfterStateRefresh, ConcurrencyConflict)`.

## Partial commitment

`partial.rs` records effects of a write without changing the failed leg's kind,
message key, cause chain, classification prefix, scope, budgets or override.
`recovery()` applies to the original operation; `leg_recovery()` preserves the
primary failed leg's full advice. It is evidence, not an executable continuation.
Terminal recovery means automatic execution has stopped, never that no effect
occurred. A `Fatal` can carry a record.

The public boundary attaches exactly once through `PartialCommitBuilder`.
Composed operations accumulate crate-local progress and attach at their owner;
there is no merge. `into_builder` preserves a record and allows decoration,
but a second attachment fails `PartialCommitAlreadyAttached`. Other build
invariants reject empty records, inconsistent application, nested records, and
invalid compensation references or contradictory compensation evidence.

Primary and sibling legs name optional effects and role-tagged `StepTargets`.
Incomplete targets mean unknown identities or at least the supplied identities.
`StepTargets::correlation` carries a client-chosen value the target holds
where its server identity is unknown. A message create can record a bare
Message-ID or an exact JMAP keyword. It is positive lookup evidence
only: a miss proves nothing, so it changes no gate or replay judgment.
`Application::from_leaf` is the producer rule: explicit classification-prefix
InFlight, classification-prefix `UnreadableSuccess` answer evidence, or
reconciling recovery means Uncertain, otherwise NotApplied. NotApplied is the
absence of evidence that the leg landed, not proof that it did not: a terminal
leaf on a decoded answer - JMAP's `Protocol(MissingField)` for a send's Email
answered without a usable id, say - reads NotApplied, and a producer that
knows the write may have landed raises to Uncertain itself or records the
effect as committed. A standalone create whose decoded success answer lacks a
usable id is not an error at all: it returns `Created` without an id and a
`CreatedWithoutIdentity` warning (see `Created` in `bifrost-types`), because
reporting a save that worked as failed is the wrong answer for the user and
invites a duplicate. Primary and sibling validation and
`CompensationOutcome::from_error` read the same evidence: an unreadable
success answer makes cleanup Unconfirmed, never Failed.
Effectless reads/local failures use NotApplicable. Decoration cannot influence
this judgment. Committed steps remain historical facts. Successful compensation
resolves only the named effect-bearing committed or uncertain steps; failed or
unconfirmed cleanup preserves its own error. Unattempted targets are omitted.

`StepReplay::Blocking` means replay duplicates the intended effect, changes
identity or violates a precondition already made false. Repeatable includes
orphan drafts and unlinked files, accepted by-products bounded by retry budgets.
Where a record names such a draft by a handle the provider accepts back (Graph
`send_message`), the retry resumes that draft through `draft_send` instead of
replaying the operation, so failed attempts leave one draft rather than one per
attempt; the per-crate reference states the resume rule.
The derived `OperationPlan` retains all distinct engine directives and origins,
auth and state prerequisites, terminal barriers, gating and residual effects.
Unresolved committed Blocking effects or barriers force Never. Uncertain
Blocking effects gate AfterObservation; observation must conclusively establish
non-application before replay. Incomplete committed Blocking identities also
gate. Uncertain Repeatable effects are residual, unless their leaf reconciles.
Unconfirmed cleanup gates Blocking effects and retains Repeatable residuals.
An `AuxiliaryResidual` sibling preserves its committed or uncertain effect
and its original failure evidence, if any. Its recovery contributes no gates,
prerequisites, directives or barriers to the operation plan. Successful
compensation clears that residual. JMAP uses this role when a refused send may
have left a draft the user cannot identify.
InternalFailureAfterSend contributes a terminal InternalFailure barrier.

A leg may be target-local (`PrimaryLeg::target_local`,
`PartialCommitBuilder::target_local_outcome`): its error is a disposition of
its own targets, not advice for the operation. The producer is SMTP
submission with no acknowledged recipient: one recipient refused with
`550 5.7.1` must not headline `NoPermission` over another that may hold the
message, and an uncertain recipient's malformed final reply must not read as
terminal. A target-local leg contributes nothing to the plan through its
recovery class (no directive, prerequisite, barrier, reconcile reason, leg
action, retry hint or throttle scope; a projection gated only by target-local
legs reads `PartialCompletionSignal`); it contributes only through its
application, so an uncertain
Blocking effect still gates. Its own error and `leg_recovery()` stay on the
leg for the caller to decide per target. A record holding any target-local leg
must keep an unresolved gate, else it fails `PartialCommitTargetLocalUngated`:
without a gate the scalar projection's fallback would advise a whole-operation
retry from per-target evidence. The resulting `AfterObservation` governs the
operation's duplicate risk only; it does not authorize resending to a target
whose own leg refused.

Across providers, unknown submission acceptance returns `Err`. An enterprise
Outlook user needs an actionable error when acceptance is unknown. A
`SendReceipt` would signal success. Revisit only if a consumer requires a
distinct "maybe sent" receipt state in its UI.

Scalar projection first preserves auth/permission remediation barriers, since
observation cannot replace user action and terminal advice authorizes no replay.
It then projects the first directive (all remain in the plan), but only when no
leg gates and no unresolved committed Blocking effect stands: a caller that
performs a directive and reissues the operation would otherwise repeat the
committed effect, and an enterprise user expects no duplicate. In that case the
reconcile below heads the operation and the directive stays visible through the
failed leg's `leg_recovery()` and `plan().directives`. Directives never lift
Never or bypass observation. Gating projects CheckTarget plus leg actions,
record-driven DedupeByClientId and ObserveOnly when replay is Never. The reason
is PartialCommit only with an unresolved committed Blocking effect, otherwise
the first gating leg's reconcile reason or PartialCompletionSignal. Remaining
barriers stay terminal. A committed Blocking prefix without gating projects a
protected PartialCommit reconcile. Safe plans retry with state refresh before
auth refresh in the scalar, retaining both prerequisites in the plan.
Built-in request dispatch re-enters auth on every attempt; downstream accounts
must honor both prerequisites themselves.

ObserveOnly forbids resubmitting the original operation after read-back.
Unresolved Blocking creates and submissions can duplicate on replay.
`DedupeByClientId` from a partial-commit record requires a lookup value on
the specific effect. A nonblank Message-ID or JMAP keyword on a create can
locate a candidate message. Submission acceptance requires its own evidence so the user can
avoid sending twice. A lookup miss leaves the replay gate in force.
Projected reconciliation retains primary timing and scope, but a projected
PartialCommit reason replaces ThrottledMidFlight. Repair reads carry no record
today; any consumer needing throttle facts must use `throttle_observations()`,
which yields primary, failed siblings and failed/unconfirmed cleanup with each
leg's own recovery, scope and stamped budgets.

Telemetry exports bounded per-effect committed counts, primary application,
sibling and compensation counts, replay safety and the leg recovery class,
without targets or text. Consented exports add role-tagged targets, completeness, correlation,
step ids and compensation references/outcomes. Internal exports add sibling and
compensation cause summaries. Submission and CloudFile scopes identify those
resources; UploadSession deliberately carries no credential-bearing URL.

`RecoveryClass::is_item_local` owns the per-item versus stream termination
partition. `severity` owns failed-leg dominance: retry, reconcile/engine,
permanent failure, permission/policy/consent, authentication loss, then
cancellation. Cancellation ends its owning operation and cannot authorize a
retry. Both projections exhaustively classify variants in bifrost-types.
`EngineDirective::target_scope` and `identity` likewise own directive shape
projections; identity retains kind and target while grouping downgrade payloads
and operator reasons within a campaign.

## Shared revocation and page cursor constructors

`AccountError::revoke_foreign_scope(scope, owner)` converts only PermissionDenied
on a foreign-owned scope to ScopeRevoked / DisableScope. Other errors and primary
scopes pass unchanged. The original AccountError remains the standard error source
through decoration; its classification prefix, complete cause chain, partial-commit
record and diagnostics also remain in the
revocation's support evidence. An enterprise Outlook user losing a delegated
folder expects their own mailbox to remain usable.

`AccountError::invalid_page_cursor(operation, protocol, detail)` owns the
Request(Malformed) / InvalidArgument field `page_cursor` signal. Consumers restart
only that caller-owned page walk from page one. Stale saved results should reload,
not clear durable sync state.

Non-mail Google errors use Provider::Google and Protocol::{GoogleCalendar,
GooglePeople, GoogleDrive}, with matching WireCause variants retaining the
structured Google reason vocabulary currently represented by GmailSignal. Gmail
retains its existing provider, protocol and wire identities.

ManageSieve failures on an IMAP account use `Protocol::ManageSieve`, so a server
filter failure is never attributed to the IMAP mail session. A filter request
on an account with no ManageSieve leg stays `Protocol::Imap`.

`ImapResponseCode::code()` exposes the diagnostic response-code name, including
the retained server name for `Unknown`. IMAP's protocol type owns conversion
into this shared vocabulary; account translation uses the same projection for
wire causes and `native_code`, so for IMAP the error's `native_code` is the
canonical name, not the received bytes. Every named variant's name is a single
telemetry token: RFC 5464's two-word `METADATA <sub>` codes are spelled
`METADATA-LONGENTRIES`, `METADATA-MAXSIZE`, `METADATA-TOOMANY` and
`METADATA-NOPRIVATE`, because a space fails the `TelemetryToken` check and
would drop the code from telemetry. The numeric limit of `MAXSIZE` and
`LONGENTRIES` rides as support-only text in the wire spelling.

SMTP `EnhancedStatusCode::components` preserves the optional numeric
(class, subject, detail) triple independently of consent-tier diagnostics.
Its constructor accepts that triple and derives the dotted `enhanced`
diagnostic text, retaining existing internal summary and native-code exports.
Consumers inspect the numeric triple directly rather than parsing prose.

The sync engine's `recovery::dispatch_stream_failure` records all throttle
observations and resolves retry/reconcile timing before returning its closed
plan. A missing provider hint means one second; stream-owned reconnect backoff
may impose a larger floor. Publication remains producer-owned: a terminal
outcome already broadcast by drive/fusion is not broadcast again by recovery.
An injected watch has no incarnation identity and retains unstamped routing.

## Persisted cursor decode ownership

`cursor::CursorDecodeFault::builder` is the shared classification owner for
protocol-tag mismatch, future/retired payload layout, malformed payload, scope
mismatch and account identity mismatch. All but a readable scope mismatch use
`SyncState(SchemaIncompatible)`; a scope mismatch carries its required `CursorScope` in
`CursorDecodeFault::ScopeMismatch { scope }` and builds `CursorInvalid`. Rebuilding unreadable durable state, including dependent
backfill state, is preferable to silent gaps for an enterprise user. Account
identity mismatch clears account state because none of its retained scopes can
safely consume another account's token. These are local durable-state faults,
never provider protocol faults. Provider-native expired tokens retain their
existing scope-restart policy.

`AccountError::throttle_holds()` owns hold extraction across primary, sibling
and cleanup legs. It returns `(HoldTarget, RetryHint)` pairs. Budgets suppress
scope lifting; hintless budgets and mailbox holds get `HINTLESS_HOLD_WAIT`
(one second), the same constant the engine's hintless retry sleep uses. Account
holds require a hint. Unresolved mailbox identities and operation-only advice
remain `CurrentOperation`, which paces repair without widening shared holds.
The engine supplies account identity and anchors hints on its monotonic clock.

A producer that answers a multi-part request with ONE promoted failure (Graph's
EWS push subscribe, whose whole-request `Err` speaks for every failed scope)
attaches the other failures' holds with
`AccountErrorBuilder::displaced_throttle(&sibling)`. Only the sibling's
resolved `(HoldTarget, RetryHint)` pairs are kept, flattened and deduplicated;
`throttle_holds()` appends them after its own observations and
`displaced_holds()` exposes them alone. They touch nothing else: not recovery,
remediation, message key, cause chain, `throttle_observations()` or any export.
They survive decoration and foreign-scope revocation. Without them, a 429
outranked by lost authorization would let the next attempt resend before the
provider's wait, since the engine paces only from the error it is handed. A
`PartialCommit` leg was not used: that record asserts committed effects, and an
`Err` here means nothing was committed.

`Throttle::local_hold` marks a gate refusal against a hold already
recorded by its transport owner; `AccountError::is_local_hold()` exposes this
per-leg provenance. Net sets it when translating `Error::LocalHold`; provider
decoration and partial-commit records retain it. `throttle_holds()` projects
that leg as `CurrentOperation` even when it carries a budget or account scope.
Retry/reconcile advice, timing and budget evidence remain intact, but the engine
does not install or extend a second shared hold. Real server failures on sibling
or cleanup legs still record their own holds. An enterprise user expects the
existing provider wait to be honored once without stalling unrelated work.

`compose::validate_send_recipients` and `SendRequest::validate_recipients`
require a protocol identity for their local empty-send refusal. Neutral MIME
callers use `Unknown` and account boundaries supply their own identity.

Provider decode diagnostics export structural positions and categories or fixed labels, never parser prose or SOAP/XML descriptions. Custom JMAP transports retain classification and transmission evidence without exporting their message. Known JMAP limit names are exported only through an exact allowlist.

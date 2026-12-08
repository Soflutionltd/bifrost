# Errors, quota holds and diagnostics

This page covers how Google failures become `AccountError`s: Gmail project
quota holds, the translation boundary and its mapping rules, local refusal
families, page refusals, API attribution and OAuth scopes, and what support
exports may contain. The shared contract (`AccountErrorKind`, `RecoveryClass`
and the central `derive` mapping, blame families, partial commits) is
[error-model.md](../error-model.md); this page states only Google's mapping
onto it.

## Gmail project quota holds

`GoogleAccountFactory::with_quota_project(id)` names the quota-consuming Cloud
project and rejects empty or whitespace input. Use the project number,
consistently across factories. It is a grouping identity only: no billing or
quota-project header is sent. The budget identity and net gate key are both
`gmail-project|ID`: `quota::project_budget` builds the identity for client
declarations and local-hold stamps, and `quota::project_hold_key` derives the
net `HoldKey` from it. Local-hold decoding accepts only the Gmail project
namespace, so other provider holds can't invent a Gmail project budget.

Only the Gmail surface can select the project budget:

| Gmail signal | Kind | Project hold |
|---|---|---|
| `dailyLimitExceeded` | `Server(QuotaExhausted)` | Yes: the project's daily limit |
| `rateLimitExceeded` | `Server(RateLimited)` | Yes: Google's documentation disagrees on user versus project scope, so it is treated as project-wide |
| `userRateLimitExceeded`, a concurrent-request 429 (whatever its reason) | `Server(RateLimited)` | No: account-scoped |
| Undocumented `quotaExceeded` | `Server(QuotaExhausted)` | No: account-scoped |
| Calendar or People daily or rate errors | Their quota or rate kind | No: account-scoped |

Without a configured project, throttling keeps `ThrottleScope::Account` and
there is no project gate.

### Hold deadline

The client observes each error response before net's retry decision and
resolves its deadline once. A provider `Retry-After` wins: net has already
parsed it into a `RetryHint` (see
[Retry-After hints](../net/errors.md#retry-after-hints)). The hold keeps a
delta-seconds hint as `RetryHint::Until` anchored at receipt
(`HoldDeadline::from_instant`), with wall time only as its reporting
projection; an HTTP date stays absolute. Without a hint:

- a daily limit waits until the next civil midnight in `America/Los_Angeles`,
  computed with jiff and a bundled tz database (not a fixed offset and not
  24 hours, since transition days are 23 or 25 hours)
- a project rate limit uses a one-second fallback

The error carries the hold's monotonic deadline as `ServerCause`'s
`RetryHint::Until`, so engine pacing ends when net's refusal does, whatever the
wall clock does. Net records the deadline with its shared hold's maximum
semantics. Only the injected client clock computes the midnight fallback and
the reported wall time; no Gmail path reads the real wall clock or reparses
`Retry-After`.

### The gate

Every Gmail funnel attaches the gate: typed requests, raw builders,
`users.watch` and `users.stop`. Label lifecycle polling and watch renewal make
no wire call while held, including a request already waiting for admission
when another account recorded the hold. A local refusal:

- uses the hold's winning kind, stamps the same budget and keeps prior attempt
  evidence
- reports `RetryHint::Until` at the hold's deadline and never renews it
- carries effective `InFlight` evidence and reconciles through
  `ThrottledMidFlight` when a prior non-idempotent attempt was acknowledged,
  including a mutation answered with a redirect, rather than replaying it
- keeps `AccountError::is_local_hold()` provenance through Google's
  decoration, so the engine paces without installing another shared hold

Holds are in memory, per `Net`. Dropping every account handle and reopening on
the same `Net` keeps the hold; different projects are independent. Raising the
provider quota early doesn't clear a recorded deadline. Recovery under a daily
hold can end with "recovery wait budget exhausted" before midnight; that is
intended, since the recovery lane is bounded and exhaustion doesn't authorize
another attempt through an active gate.

`GoogleAccount::throttle_keys` declares the project budget for
`CursorScope::Account`, nonempty generic `ObjectId` work, label memberships,
and push registration naming `CursorScope::Account` (the only request sending
`users.watch`). Generic object work routes only to Gmail; Calendar and People
use typed `EventId` and `ContactId` APIs. Other scopes and membership kinds
declare no project budget. The declaration and the stamped error therefore
name the same engine bucket, across accounts on one project.

## Translation boundary

`account/error.rs::into_account_error(error, ctx)` is the single conversion
from `crate::Error` (Net, ObservedNet, Response, JsonDecode, Base64, Local) to
`AccountError`, through the central builder. `GmailErrorContext` names the
operation so `bifrost_types::recovery::derive` picks the recovery class; the
crate keeps no local classification table. Send and draft-send inherit
idempotency from the shared operation table. Classifiers return one
`PrimaryCause`; typed reason overrides and the HTTP fallback both apply the
throttle scope (the context scope, else the account) and project budget once,
before construction. Response excerpts use net's shared byte cap and marker.
`Account::protocol` is `Protocol::Gmail`, including for inherited default
refusals, which go through `AccountError::unsupported`.

Net translation reads the final Google reason even when retries add attempt
history, so a quota refusal gets throttle recovery while a possible write
still requires reconciliation. The same evidence gates the Trash fallback,
label bisection and absorbing upload-cancel errors. Streaming boundaries use
`RecoveryClass::is_item_local` to decide whether an item failure terminates
the stream.

## Translation rules

The mapping, in the order the boundary applies it:

| Signal | Kind | Notes |
|---|---|---|
| Gmail reason from `GmailErrorEnvelope.primary_reason()` | Typed `WireCause::Gmail(GmailSignal::*)` and kind | `GmailSignal::from_code` also accepts the `google.rpc` status spellings; quota reasons per the [hold table](#gmail-project-quota-holds) |
| HTTP 401 or `authError` | `Authentication(ReauthorizationRequired)` | `AuthLost` |
| HTTP 403 outside the quota path | `Authorization(PermissionDenied)` | `NoPermission`, with the [scope](#oauth-scopes) needed |
| Network failure (DNS, TLS, timeout) | `Transport(_)` with its `AttemptCause` | Retry for idempotent operations, Reconcile when a non-idempotent one was in flight |
| Unknown reason or plain status | `bifrost_net::classify_status` | 408, 502, 503, 504 and `backendError` are `Server(Unavailable)`; 507 is quota exhausted with throttle scope; 409 and 412 conflict; 400 and 422 malformed; 413 `Request(PayloadTooLarge)`; other 5xx `Server(Error)` |
| Any `Error::Response` | Adds `AttemptCause(Acknowledged)` | So absence is never read as Unsent |
| Post-200 `JsonDecode` or `Base64` | Adds `AttemptCause::unreadable_success()` | A write leg it fails (post-move PATCH, contact photo) is Uncertain, not NotApplied |
| `historyNotFound`, or 400, 404 or 410, on `history.list` | `SyncState(CursorInvalid)` | `RestartScope(CursorScope::Account)`, reseeding from `getProfile` |
| `failedPrecondition` on `history.list` | `SyncState(CursorInvalid)` | |
| `failedPrecondition` elsewhere on Gmail, Calendar or People | `ConcurrencyConflict` | `Retry::AfterStateRefresh`; Drive keeps status classification, since it establishes no etag conflict |
| Deleted or expired Pub/Sub registration | `Server(Unavailable)` | Retryable, including on renewal |
| 404 on another resource | `NotFound(kind)` | See [Resource attribution](#resource-attribution) |

Only the `history.list` request has the History endpoint and the cursor
recovery target, and its overrides apply to generic net failures too. The
changes walk's `getProfile` probe and an undecodable cursor use a prelude
context, and inventory contexts carry `Cursor(Account)` for diagnostics only,
so a 400, 404 or 410 from them never restarts the cursor: users expect unrelated
resource failures to keep sync progress. `historyNotFound` elsewhere falls
through to status classification. Losing push likewise keeps the cursor;
existing gap hints drive catch-up, and only real history loss restarts the
scope. History loss has the account cursor scope in its state cause.

A Gmail `Retry-After` is the net-anchored hint, placed on the
`ServerCause::{Unavailable, RateLimited, QuotaExhausted}` and forwarded to
`RetryAdvice::retry_hint`; a project-quota refusal has its hold's hint
instead. Response headers keep `bifrost_types::RetryHint` directly, with no
other retry enum and no `retry_not_before` side channel. Unrecognized bodies
keep net's generic hint handling.

## Local refusals

Local failures (`GmailLocalError::*`) map by who is at fault, per the blame
families in [error-model.md](../error-model.md):

| Family | Kind | Attempt cause | Producers |
|---|---|---|---|
| `InvalidRequest` | `Request(Malformed)`, `ClientBug` | None | Caller input refused before the request it shapes: an event id without a calendar, a non-UTF-8 page cursor, a range bound naming no window, an unsupported book id (`caller_input_error`) |
| `Unsupported`, `BlobRangeUnsupported` | `Unsupported(op)` | None | Including RSVP with no account attendee, where the event state has no target |
| `MissingField` | `Protocol(MissingField)` | `Acknowledged` | A complete response lacking something it must have, such as a live event's start or end, or (as a warning) a created id; never a missing local value (`Internal`) or caller input |
| `ProviderResponse` | `Protocol(MissingField, ParseFailed or ContractViolation)` by `ProviderFault` | `Acknowledged` | A successful response breaking its exchange's contract, such as the Drive upload's |
| `ProviderValueUnusable` | Same `Protocol` kinds | `Unsent` | A value an earlier response supplied that is unusable for the request being built: the Drive account domain |
| `PageTokenRepeated` | `Protocol(ContractViolation)` | `Acknowledged` | See [Page refusals](#page-refusals) |
| `PageBudgetExceeded` | `Internal(LimitExceeded)` | None | Same |
| `Internal` | `Internal(InvariantViolated)` | None | A state the crate believes impossible |
| `LimitExceededAfterResponse` | `Internal(LimitExceeded)` | `Acknowledged` | The crate's own limit stopping a multi-request exchange after every request was answered |
| Cursor protocol, envelope or schema mismatch, account identity mismatch | `SyncState(SchemaIncompatible)` | | See [sync.md](sync.md#cursor-envelope) |

Both `Internal` kinds derive the terminal `InternalFailure`. A present but
unusable field is not missing: an unparseable `historyId` is
`Protocol(ParseFailed)`. A cross-calendar cursor naming a vanished calendar is
state that moved, not caller input (see
[calendar-contacts.md](calendar-contacts.md#calendar-list-and-search)).

Unsupported refusals carry an `UnsupportedReason` beside the operation and
recovery: scheduled sends, cancellation and rescheduling
`ScheduledSendUnavailable`, delegate send-as `SendAsUnavailable`, blob ranges
`RangeTransport`, photo URLs `DataRepresentation`.

## Page refusals

The four walks Google traverses internally (inventory, history, contact
groups, calendar list) use `bifrost_net::pagination::check_next` with a
10,000-page budget. Repeats are checked first, since a provider cycle is a
more specific diagnosis than a size limit an honestly huge corpus can also
reach; a walk completing on the budget boundary succeeds. The caller keeps the
seen set and page count, so suspended streams keep their state. Each walk
hands its refusal to the boundary as one `PageRefusal`:

- **`RepeatedToken`**: the provider cycling, a contract breach no paging fixes.
  `Protocol(ContractViolation)` with `AttemptCause(Acknowledged)`, terminal
  `ProviderContractViolation`.
- **`BudgetExceeded`**: neither a provider fault nor a bug, but what an
  honestly huge collection looks like. `Internal(LimitExceeded)`, terminal
  `InternalFailure`, no attempt cause.

What each walk does on refusal is beside it: [sync.md](sync.md#sync-walk-paging)
and [calendar-contacts.md](calendar-contacts.md). How many provider pages
each other surface requests per call is stated beside it.

## API attribution

Response and decode errors keep a typed Gmail, Calendar, People or Drive
service; raw builder dispatch takes that enum too. Transport errors keep the
view's surface even without a response, and response and decode translation
takes the service from the error; operation contexts supply it only for local
refusals. Gmail errors keep Gmail's provider, protocol and wire signals.
Calendar, People and Drive stamp `Provider::Google` with
`Protocol::GoogleCalendar`, `GooglePeople` or `GoogleDrive` and matching
`WireCause` variants, unknown reasons included. Native reason and status, HTTP
evidence and response diagnostics survive. The account's primary protocol
stays Gmail; this doesn't split the account into per-API handles.

### OAuth scopes

`InsufficientScope::needed` follows the API surface, so users are asked for
access to the failing service rather than unrelated mail access:

| Surface | Scope |
|---|---|
| Gmail | Per operation through `gmail_scope_for`: `gmail.send`, `compose`, `labels`, `modify`, `readonly`, `metadata`, `settings.basic` |
| Calendar list reads | `calendar.calendarlist.readonly` |
| Calendar event reads, writes | `calendar.events.readonly`, `calendar.events` |
| People reads, writes | `contacts.readonly`, `contacts` |
| Directory search | `directory.readonly` |
| Drive hosting | `drive.file` |

### Resource attribution

A 404's resource comes from an explicit context hint, else
`ErrorScope::resource()`, and its id from `ErrorScope::object_id()`; this
holds for a typed `notFound` reason and a plain 404 alike. Hints cover `Draft`, `Identity`, `Vacation` and
`PushSubscription`; a blob 404 is the parent's `NotFound(Message)`. Calendar
and contact collection scopes keep their kind without an id. The HTTP fallback
uses only the hint or typed scope: scopeless filter and directory errors don't
invent a Message subject on 403 or 404, and a 404 with neither keeps the
generic status error. Users expect permission and absence reports to name only
known resources.

## Multi-step writes

These producers attach partial-commit records, each described with its
operation:

- [Calendar move and PATCH](calendar-contacts.md#moving-an-event-between-calendars)
- [People fields and photo](calendar-contacts.md#updating-contacts)
- [Drive hosting](drive.md#partial-commits)

Chunked `batchModify` and the bulk streams report per-item success, failure
and uncertainty instead ([mail.md](mail.md#outcomes)). Single-request creates
and other event and contact writes need no multi-step record.

## Support exports

Exports keep typed reason and status codes, HTTP status, captured body byte
counts and shaped request and trace ids, using net's correlation helpers.
Provider messages and fallback bodies never enter support exports; response
`Debug` and `Display` omit body text, and envelope `Debug` omits messages.
Enterprise users expect support consent to protect credentials a provider or
proxy may echo; classification still reads the original response.

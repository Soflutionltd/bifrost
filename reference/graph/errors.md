# bifrost-graph errors and throttling

This page covers how Graph, EWS and Autodiscover failures become
`AccountError`s, the Graph signal mapping, EWS response validation, mailbox
throttle budgets and concurrency, `$batch` partitioning by mailbox, and what
error diagnostics export. The shared contract is
[error-model.md](../error-model.md); Autodiscover's own code table is on
[account.md "Autodiscover"](account.md#autodiscover).

## Translation funnel

Classifiers return `PrimaryCause` only; the kind is derived in bifrost-types,
and HTTP policy refines throttle payloads directly, so REST, SOAP and
Autodiscover carry no separate kind and cause pair. Cursor-directed causes
carry the cursor identity. `graph_error::into_account_error(error, ctx)`
converts `GraphError` through `try_build`. `GraphErrorContext { protocol,
operation, scope, idempotency_override }` gives `recovery::derive` what it
needs; there is no private recovery table. `idempotency_override`
(`.idempotent()`) marks a read-only preflight issued under a mutating
operation, so an in-flight drop retries instead of reconciling, without
renaming the operation the caller invoked. It is set on the push id
translation (see
[push.md "REST-to-EWS id translation"](push.md#rest-to-ews-id-translation)),
the REST move-destination proof, mixed-move id translation, the public
category read-back and the structured-send draft lookup.

The `GraphError::Net` arm re-decodes Graph's error envelope before
delegating. bifrost-net never returns a 4xx or 5xx as a response (its retry
loop turns one into `Status`, `RateLimited` or `RetryBudgetExhausted`, body
kept), so classifying by status alone would discard the typed `error.code`:
a live 400 `InvalidDeltaToken` would be terminal `ClientBug` instead of
`RestartScope`, and a 403 `AdminConsentRequired` plain `PermissionDenied`.
`net_to_account_error` refines when the body is an envelope or empty. A
non-empty body that is not an envelope keeps net's mapping, since Graph did
not write it, and reading an edge device's HTML 403 as a contract violation
would make it terminal. `AuthLost` is never refined: a 401 that survived a
forced refresh is stronger evidence than any envelope.

HTTP fallback uses `bifrost_net::classify_status` with a 400 cursor override
whose recovery target is set only on a delta-walk request
(`GraphErrorContext::delta`). Public-folder scans, webhook preflights and
local cursor failures carry `ErrorScope::Cursor` for diagnostics only, so
their 400 and 410 keep the status classification. The same policy reaches
non-envelope failures, so 412 refreshes state and 413 is
`Request(PayloadTooLarge)` whatever the body. Typed codes take precedence.
For a failure with attempt history, Graph classifies the final response by
its signal and net adjudicates earlier attempts; where a write may have
committed, recovery reconciles and the signal stays in the cause chain.

Control flow reads the same evidence: `webhooks::subscription_is_gone` reads
the status through `GraphError::response_status`, which sees both
`GraphError::Response` and the response evidence a `bifrost_net::Error`
kept, so an already-deleted subscription takes the recreate branch.

### Local arms

| `GraphError` | Classification | Evidence |
|---|---|---|
| `Configuration` (stale shared mailbox, before any request) | `Request(Malformed)` through the common funnel, so `ctx.scope` names the message, cursor or resource | unsent |
| `Json` (any provider body that did not parse: REST JSON, Autodiscover XML, upload-session bodies) | `Protocol(ParseFailed)`; the message names its source and format | `AttemptCause::unreadable_success()`, so a failed write leg reads as `Uncertain` |
| `ContractViolation` (a complete answer that is impossible: a repeated link, an impossible offset, a refused URL) | `Protocol(ContractViolation)` | `Acknowledged` |
| `Internal` | `Internal(InvariantViolated)` | none, `InternalFailure` |
| `LimitExceeded` (a limit this crate imposes) | `Internal(LimitExceeded)` | none |
| `RuntimeFailure` (a local facility, such as the entropy source) | `Internal(RuntimeFailure)` | none |

Cursor decode failures (`CursorProtocolMismatch`, `CursorEnvelopeUnknown`,
`SchemaIncompatible`, `CursorError::Decode`) are
`SyncState(SchemaIncompatible)`; `CursorError::Configuration` (a removed
shared mailbox) is `SyncState(ScopeRevoked)`. Decode keeps
`ProtocolMismatch`, `FutureVersion`, `RetiredVersion`, `Malformed` and
`ScopeMismatch` at the boundary: the first four share account schema
recovery, a readable scope mismatch restarts the scope.

## Graph signal mapping

Known vocabulary maps to typed `WireCause::Graph(GraphSignal::*)` variants;
`GraphSignal::Unknown { code }` is the fallback, and string-matching unknown
vocabulary is forbidden.

| Signal | Classification | Recovery |
|---|---|---|
| `Gone`, 410, `ResyncRequired`, `InvalidDeltaToken`, `SyncStateNotFound` on a delta request | `SyncState(CursorInvalid)` | `Engine(RestartScope(scope))` |
| Same typed codes on any other request | `Protocol(ContractViolation)` (a bare 410 there is a status-bearing server error) | |
| `TooManyRequests`, 429 | `Server(RateLimited)`, account scope plus the mailbox budget where attributable | hint from `Retry-After` |
| 503, 504 | `Server(Unavailable)`, no budget | `Retry::SameRequest` |
| `InvalidAuthenticationToken`, 401 | `Authentication(ReauthorizationRequired)` | `AuthLost` |
| `AdminConsentRequired` | `Authorization(AdminConsentRequired)` | `NeedsAdminConsent` |
| `ConditionalAccessBlocked`, `AccessRestricted`, `MailboxNotEnabledForRestApi` | `Authorization(ConditionalAccessBlocked \| PolicyBlocked \| MailboxNotLicensed)` | `NeedsPolicyChange` |
| `AccessDenied`, `Forbidden` | `Authorization(PermissionDenied)` | `NoPermission` |
| `MailboxStoreUnavailable` | `Authorization(MailboxUnavailable { Transient })` | `Retry::SameRequest` |
| `PreconditionFailed`, 412 | `ConcurrencyConflict` | `Retry::AfterStateRefresh` |

`Retry-After` is anchored as bifrost-net received it (`Until(_)` for
seconds, `At(_)` for an HTTP date); a `$batch` subresponse's hint is anchored
when the envelope is decoded, so an item classified after its siblings or a
move probe does not restart its wait.

A Conditional Access claims challenge (a Bearer `WWW-Authenticate` with
`error="insufficient_claims"`) is `Authentication(ReauthorizationRequired)`
-> `AuthLost` whatever the body: it asks for a new token, and a user expects
a sign-in prompt rather than "no permission"; as `PermissionDenied` it would
also be laned by the webhook arm and quarantined on a shared scope. The
decoded `claims` value is carried on the cause and on
`RemediationAction::Reauthorize { challenge }` (parsing is
`bifrost_net::claims`), since an ordinary sign-in does not satisfy a step-up.
Graph sets `StatusPolicy::claims_challenge_on_403`. A 401 challenge takes
net's one forced refresh first (see [net/auth.md "Target 401 recovery"](../net/auth.md#target-401-recovery)). A 403 or `$batch`
challenge has no refresh path, so after signing in the consumer installs the
token in the live source (`OAuthRefresher::install`), or the refused token
keeps being sent.

A non-envelope 5xx batch body keeps the status classification, 507 quota
handling included, as an empty body would: an HTML proxy error should retry
like the same failure with a JSON body. Batch readers reject numeric
statuses outside 100 to 999 as acknowledged `Protocol(ContractViolation)`
rather than substituting a retryable 500.

## EWS errors

`GraphErrorContext::ews(op)` is the EWS constructor and EWS errors stamp
`Protocol::Ews`. `ews_error_to_account_error` routes:

| `EwsError` | Classification |
|---|---|
| `Transport` | net's mapping with Graph's account throttle scope |
| `HttpStatus` | the REST response path |
| `SoapFault` Server | `Server(Unavailable)` |
| `SoapFault` Client, MustUnderstand, VersionMismatch | as a 400 |
| `SoapFault` Unknown | `Protocol(ContractViolation)` |
| `MalformedXml` | `Protocol(ParseFailed)` |
| `ErrorInternalServerTransientError` | `Server(Unavailable)`, no hint (Microsoft documents retry-later) |
| `ErrorAccessDenied` on an owned public-folder scope | `ScopeRevoked` through `ews_shared_scope_error` |

`EwsClient::execute` screens every 200 through `check_soap_fault` then
`check_response_error` before any operation parser, because EWS reports most
failures inside a 200 as `ResponseClass="Error"` with a `ResponseCode`. The
scan is per response message (a later warning or success never lends its
code to an earlier error). An error-classed message with no code, or the
self-contradictory `NoError`, is `MalformedXml`, never success: operation
parsers read a missing result set as empty, which would make folders or
items silently disappear. A classifiable error later in the same body
outranks the malformed report, since its code carries the real
classification.

Every EWS reader is strict about references and attributes, through the
shared `xml_helpers` readers: an unknown entity, an invalid character
reference or an unparseable attribute list is `MalformedXml`, never dropped.
Dropping splices the text on either side into a value the server never sent
(`Error&bogus;AccessDenied` would read as `ErrorAccessDenied`). The scans
unescape fault text, `ResponseCode`, `MessageText` and `ResponseClass`
before comparing, and the streaming parsers unescape ids rather than
returning them raw.

The single-result scan is whole-response. It and the single-result parsers
are fenced by `build_soap_envelope`'s
`debug_assert!(per_answer_request_ids(body) <= 1)`: EWS answers per entry of
an `m:` id collection, and flattening a batched answer would let one item's
`ErrorItemNotFound` discard its siblings. Subscribe's `t:FolderIds` is not a
per-answer collection. Multi-item calendar reads use their own funnel (see
[public-folders.md "Public calendars"](public-folders.md#public-calendars)).

## Throttle budgets

Microsoft documents Outlook mail, calendar and contact limits per app per
mailbox: one mailbox's throttle does not affect another. Graph therefore
never throttles tenant-wide. `throttle_scope_for` answers `Account`, the
conservative fallback, and an attributable throttle also stamps the
mailbox's `ThrottleBudget`, which the engine then records alone.
`client::mailbox_identity` is the only budget constructor; declarations,
error stamps and concurrency keys all derive from it, and nothing rebuilds a
budget string.

### Mailbox identity

`GraphClient::mailbox_budget` is the API origin plus the routed mailbox:

- **Primary (`/me`)**: `object:{id}`, the owner's directory object id from
  the profile, recorded by `observe_primary` on every unrouted open. A hold
  survives a rename and a reassigned address never holds it. Before the
  profile is read the primary uses the engine account id, which never
  shares. A token source serves one principal, so a reopen reading a
  different id (from the profile or a routed open's `/me` read in
  `page_owner`) is refused with a configuration error before the identity
  changes; that open's transport fork goes with it.
- **Shared client**: `mailbox:{key}`, its lowercased routing key, never the
  primary's identity even when the key spells the primary address, since the
  profile address can change while the route is fixed. `/me` and a route
  spelling the primary address are therefore two budgets.

The routing key is an approximation: a mailbox reached through two address
forms gets two budgets, and a key reassigned while a deadline is pending can
hold the wrong mailbox. Resolving each route's object id was declined as a
round trip per mailbox per open. The app id is behind the opaque
`TokenSource`, so two registrations reaching one mailbox from one process
share a hold. Deadlines are in memory; the cost is pacing, never a misrouted
request.

### Stamping

Call sites pass `Resource::Outlook`, `Batch` or `Unmetered`, independent of
URL spelling (continuation walks keep their mailbox even for a
`/users('id')` link):

| Resource | Requests |
|---|---|
| Outlook | mail, folders, messages (MIME drafts included), calendars, events, contacts, contact folders, mailbox settings, inference classification, profile photos, message and attachment downloads |
| Unmetered | OneDrive (all of `cloud.rs`), subscriptions, `/me` itself, directory `/users`, `/memberOf`, `/groups/{id}/transitiveMembers`, Autodiscover |

Unmetered means no Outlook claim or throttle tag; account rate limits and
any injected concurrency claim still apply. `execute_wire` and
`download_stream` wrap every Outlook failure as `GraphError::MailboxContext
{ budget, source }`; one predicate on the classified kind decides stamping,
and the budget survives only for `Server(RateLimited | QuotaExhausted)`. A
plain 503 is `Unavailable` with no budget: a server outage should retry
without pretending a quota ran out. Unmetered and outer `$batch` failures
fall back to the account key. `$batch` items take each id's budget
(`GraphAccount::budget_for_object`) in `mutation_item_outcome` and both
reconcilers.

`Account::throttle_keys` answers from the same clients: `budget_for_scope`
follows `client_for_scope` (a bare `Folder` scope is EWS and declares
nothing), `budget_for_object` follows `client_for_owner` (public items
declare nothing), and a move destination declares its owner's budget. A push
registration declares the primary's budget in EWS mode when a scope has an
EWS folder id, since `translateExchangeIds` spends it, and nothing in webhook
mode, whose create is unmetered; a sibling's hold refuses an EWS subscribe
but never a webhook one.

Not attributed: EWS `ErrorServerBusy`, Autodiscover `ServerBusy`, the
subscription service and webhook renewal keep the `Account` fallback, a
chosen approximation. Renewal and EWS reconnect pace themselves; their errors
are not engine lanes.

### Concurrency

Buffered Outlook requests claim weight 1 on a `ConcurrencyLimit` of 4,
Microsoft's documented concurrent limit per app per mailbox, shared within
one `Net` (`AccountNet::shared_concurrency_limit`). The primary key is fixed
at construction or first attachment as
`LimitKey::namespaced("graph.outlook", &[ORIGIN, "primary|ACCOUNT_ID"])`,
component lengths encoded so delimiters in an account id cannot move
boundaries. A shared client's route key resolves to the primary key when it
is in the primary's alias set (every spelling an open has observed: object
id, `mail`, UPN, lowercased), else to
`LimitKey::namespaced("graph.outlook", &[ORIGIN, "mailbox:LOWERCASED_ID"])`.
`ORIGIN` excludes the API path. One `MailboxIdentity` derives budget and key
from the canonical owner, object id, alias set and fixed account.

The alias set only grows, so a renamed `mail` keeps the old spelling on the
primary limit; replacing it would move a route off the primary semaphore
while permits were held, letting one mailbox see more than four requests. A
route key moves at most once, to the primary's limit, when an open first
sees it as a primary spelling; work admitted on its own limit can overlap
the move. A non-primary mailbox reached by SMTP address and by object id has
two keys, and an address reassigned to another mailbox still claims the
primary's limit. Both residues cost pacing, not routing.

Downloads add no Outlook claim: a streamed body holds its permit until
drained, and with no admission deadline a claim risks an indefinite local
stall where a 429 would recover. Downloads can therefore cause concurrency
429s for buffered work. Outlook downloads keep throttle attribution and honour
and publish holds (`AccountNet::download_stream_gated`); OneDrive downloads
are unmetered. EWS and Autodiscover are ungated: EWS throttles per calling
user under its own policy, and streaming has its own subscription budget.

### Batch admission

Each subrequest carries its owning client from the same routing as its URL
(`MailboxRouter::batch_owners`). `batch::submit` freezes every owner's budget
and concurrency key once against one snapshot of the primary and partitions
the chunk by owner, so every envelope addresses one mailbox
(`Resource::Batch { owner, legs }`). Legs keep their numeric ids, each
partition's answers are filtered to its own legs before merging or
publishing a hold, and partitions run concurrently, never short-circuited.
Each envelope claims `min(legs, 4)`: three primary plus two shared legs go as
two envelopes claiming 3 and 2. Legs carry no `dependsOn`, so the split
reorders nothing a caller relies on; the cost is one POST per extra mailbox.

### Batch width

Every front end takes its envelope width from `account::batch::width`: the
caller's ceiling (at most 20) for `WorkClass::Interactive`, at most
`BACKGROUND_WIDTH` (3) ids for every other class. A full-width claim of 4
from background work would take net's exclusive oversized-claim path, which
waits for an idle limit and holds all four, so a user opening a message
during backfill would wait for the whole exchange; claiming 3 while sending
more legs would overcommit, since the server runs every leg against the same
four. Hydration narrows before its REST and EWS split. `batch::submit`
debug-asserts the bound.

### Envelope failures per partition

A failed partition (`Partition::result` is `Err`) covers exactly its legs,
which are never swept as unanswered. The error is classified at envelope
scope and attributed to each leg (`batch::scope_envelope_error`), so an outer
404 is never read as the message's absence. Per front end:

| Front end | Failed partition |
|---|---|
| Mutations | each leg through `ItemOutcome::from_submission_error` |
| Reactions | proven-unsent (a hold) is a failed read; possibly sent is uncertain |
| PIM writes | the chunk's `Err` when one failure covers the chunk, else failed legs in `BatchProgress::failed` beside other partitions' commits |
| Hydration | a `LocalHold` partition's legs fail and streaming continues; any other failure is an account-wide barrier |

A hydration barrier ends the stream after the chunk's earned outcomes (EWS,
routing, answered and held partitions) are flushed in a non-final batch with
no checkpoint; the barrier's ids stay unresolved. With several barriers the
most severe `RecoveryClass` terminates (first in leg order on a tie) and the
others are filed per item. An Outlook user whose shared mailbox is throttled
still sees the rest. Per-item throttles stamp the partition's frozen budget.

### Mailbox holds

A 429 with `Retry-After` on one mailbox is that mailbox's wait for every
request to it, so Graph publishes a bifrost-net shared hold keyed by the
budget string (see [net/admission.md "Provider holds"](../net/admission.md#provider-holds)).
The header-time observer (`observe_error_status`) records it for an Outlook
request or download, a 429 net absorbs included, before the body drains;
`batch::submit` records each accepted per-item 429 on its partition's
mailbox. A hintless 429 publishes nothing, and a batch's outer 429 publishes
nothing, since Microsoft throttles at several scopes.

Every Outlook request, download and envelope gates on its mailbox's hold
with `absorb_short_holds`: a hold within `max_absorbed_wait` is slept,
holding no claim, so a user opening a message during a sibling's brief
throttle sees a delay; a longer one refuses with `LocalHold` before dispatch,
stamped with that budget. A known hold is decided before the envelope queues
for capacity. A held mailbox withholds only its own partition.

## Diagnostic exports

Response diagnostics keep status, typed provider codes, header names and
captured body sizes. Provider messages, nested messages and dates, raw bodies
and arbitrary header values are omitted, and hand-written response and
`innerError` `Debug` omit raw evidence. Header and `innerError` correlation
ids pass net's shape checks (see
[net/errors.md "Credential-safe diagnostics"](../net/errors.md#credential-safe-diagnostics)).
EWS faults export their typed category; malformed XML and JSON export fixed
labels. Autodiscover and per-id translation omit server descriptions from
every tier; native codes pass `bifrost_net::account_error::correlation_id`,
and translation keeps its typed signal only for an admitted code.
Contradictory Autodiscover answers use a fixed label. Classification still
reads the original evidence. Enterprise users need escalation ids without
exporting credentials an error response may echo. Outlook configuration
refusals keep `OperatorOverrideReason::OutlookConfiguration` with
support-only detail.

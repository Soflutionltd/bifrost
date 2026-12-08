# DAV request dispatch

This page covers `DavDispatch` in `crates/dav-core/src/dispatch.rs`: how a
DAV request gets its credential, which origins may receive one, how
redirects and principal discovery work, how replay and attempt evidence are
declared, how statuses classify, and what diagnostics may show. Outcome
rules for writes are on [writes.md](writes.md); the 207 reader is on
[multistatus.md](multistatus.md).

## The dispatcher

`DavDispatch` owns the `AccountNet` handle, the credential store, the
admitted-origin set, the credential gate (`auth_headers`, `is_trusted_url`,
`admit_discovered_urls`), `resolve_url`, the hop policy used by
`send_raw_request`, and the generic verbs `propfind_raw`, `report_raw`,
`report_raw_response`, `delete_resource` and `move_resource`. `CalDavClient`
and `CardDavClient` are newtypes over it plus their dialect bodies and
parsers. The credential gate, the HTTPS-downgrade refusal and the redirect
walk live here once because a divergence between two copies is a credential
leak; origin, redirect and hop-budget tests run in dav-core for both
protocols.

All DAV traffic rides `bifrost-net`, so DAV legs share the retry budget,
per-host rate limiting, bandwidth metering and observability with every other
HTTP crate. Scripted transcripts exercise DAV flows at the wire, below all of
it, without a listener.

### Transport boundary

`DavDispatch` keeps the wire-capable `AccountNet` private to its module and
exposes no accessor. Dialect clients keep only the dispatcher; account
priority and bandwidth controls forward through dedicated setters
(`set_priority`, `set_bandwidth_cap`). Every verb must therefore enter the
dispatcher, including custom requests through `send_raw_request`, which
applies admission, credential and redirect policy despite its name:
enterprise users expect the same credential boundary on every DAV operation.
A compile-fail doctest pins the absence of the accessor. Constructors still
accept injected transports for composition and hermetic scripts. A DAV leg
composed into an IMAP-shaped account is handed that account's `AccountNet`,
so it shares the account's priority, meter and cap.

### Request records and URLs

`DavRequest`, `DavResponse`, `DavBody` and the configured base carry
`DavHref`, which keeps the native spelling beside a parsed absolute HTTP(S)
URL. Relative XML hrefs are resolved first. Fluent construction and
configured bases keep malformed input as a deferred local error. Dispatch
hands the parsed target to net and still checks the original spelling
against credential admission, including empty userinfo. Account ids and
cursor and XML serialization stay strings, so resources keep their identity;
`DavHref::key` uses the `DavHrefKey` equivalence rule (see
[collection.md](collection.md#href-identity)) rather than changing the saved
spelling.

`DavRequest::header` is a fluent builder and cannot return a `Result`. A name
or value the HTTP grammar rejects is recorded on the request
(`invalid_header`) and raised by `dispatch_once` as a local
`Request(Malformed)` before any I/O; the copy into net's builder refuses a
non-ASCII value the same way. Dropping the header instead would put a request
on the wire without it, and a conditional PUT demoted to an unconditional one
loses its lost-update guard silently.

### How `resolve_url` turns a native id into a request URL

`DavDispatch::resolve_url` has three shapes:

- **Absolute HTTP(S)**: returned verbatim. Scheme recognition is by URL
  parsing and case-insensitive. This is what makes a recurrence-qualified
  `EventId` resolve to its master resource.
- **Root-relative** (`/cal/x`): replaces the base path, per RFC 3986, which
  is what a server naming such an href intends.
- **Relative** (`cal/x`): lands under the configured base path.

For the relative case `join_base` restores the trailing slash `around()`
trimmed before joining, because `Url::join` reads a base without one as
naming a resource, so `https://host/dav` + `cal/one.ics` would leave the
collection the account lives in. A non-HTTP(S) scheme-like id such as
`mailto:one.ics` is relative path text under the base, never another
transport. Response hrefs inside a 207 resolve differently, against the
effective request URI with RFC 3986 semantics (see
[multistatus.md](multistatus.md#href-resolution)); adding a slash to a
resource request URI would resolve a sibling href as a child.

`bifrost_dav_core::url::parent_collection_url` drops query and fragment
before removing the final path segment. `well_known_url` replaces the base
path with the origin-rooted `/.well-known/<service>` and clears query and
fragment; an unusable base returns `None`, so discovery tries the configured
base.

## Credentials

`CalDavCredentials`, `CardDavCredentials` and dispatch's `DavCredentials` are
`bifrost_net::credentials::HttpCredentials`; net owns that surface (see
[net/auth.md](../net/auth.md)). Password fields use `bifrost_sasl::Secret`
(`password.into()`, or `basic(username, password)`); `bearer(token)` wraps a
raw string and `bearer_source` takes a shared `TokenSource`. `Debug` redacts
the source.

The bearer token is read per request inside the timed dispatcher, so a
rotation mid-sync is honoured on the next request. A target 401 forces one
`refresh_if_unchanged` with the rejected token and replays the owned body; a
second 401 is `AuthLost`. Basic credentials are not refreshed.

The dispatcher admits raw bearer providers through `bifrost_net::coordinate`
and stores a `CoordinatedTokenSource`: clones share one cache, proactive
refresh, opaque-token maximum age and failure backoff, and concurrent
rejected-token refreshes reuse the replacement. Existing coordinating sources
keep their policy, and `StaticTokenSource` keeps live external rotation. This
holds for clients given an existing `AccountNet` too: that handle may belong
to another composed leg, so its bearer source is not the DAV credential
authority. Separate clients that should share refresh work pass the same
coordinated source.

A token source that cannot mint a credential is not treated as reaching the
server. `transport_error` stamps `Attempt(Unsent)` and derives
`Retry(SameRequest)`, which is right for a transient failure and wrong for a
dead credential, so `auth_headers` routes `bifrost_net::Error::AuthLost` and
`RefreshFailed` through `bifrost_net::into_account_error_with_throttle_scope`,
giving `Authentication(ReauthorizationRequired)` or
`Authentication(RefreshTransient)`. Only the remainder keeps the `Unsent`
transport classification. Without the split a revoked bearer token is an
endless retry with no reauthorization signal. These failures omit foreign
error prose.

## Credential-origin admission

`DavDispatch` stores net's `TrustedOrigins`; `is_trusted_url` asks net to
mint an admitted URL before a credential is selected, and admission precedes
token lookup. Origin identity is net's `origin_key`: scheme, normalized host
and effective port, so neither a new port nor a downgrade inherits a
credential.

The admitted set starts at the configured base origin. Only authenticated
discovery widens it, with the home origins (and, for CalDAV, the scheduling
outbox; for CardDAV, directory gateways) an authenticated principal on an admitted origin delegates. Resource
hrefs, consumer-provided native ids and a cross-origin principal href cannot
extend it. When the base URL is `https`, a discovered `http` origin is
refused, so discovery cannot become a downgrade channel; a cross-origin
`https` home is admitted, because a principal and a home on different hosts
of one service is a real deployment. Discovery stages origins without
changing trust, and they are admitted only after the whole authenticated
discovery succeeds, before the account is shared or a home request starts.
Cloned dispatchers copy admission state, so one leg cannot widen another.

## Redirects

Each logical request goes through bifrost-net's shared redirect walk with one
30-second total deadline covering credential lookup, the one-shot 401
refresh, admission, retries, redirect drains and the final body. No redirect
restarts the clock, so an enterprise user gets a bounded operation even when a
proxy keeps relocating it. Standalone `auth_headers` calls keep their own
30-second bound. DAV overrides an injected `AccountNet`'s redirect settings
with its own policy.

`DavHopPolicy` supplies the rules for every hop:

- **Admission**: credentials are minted only after the hop's complete origin
  passes the gate. The first hop is gated before sending too, because
  `DavRequest::new` and `send_raw_request` are public and a caller can pass a
  URL that never went through `auth_headers`.
- **Methods**: methods and bodies survive 301, 302, 307 and 308; 303 is
  returned as data. A GET cannot fulfil a DAV query or conditional write.
- **Destination**: every request carrying `Destination` (MOVE, COPY or
  anything else) has it checked against the admitted set by `check_target`
  before each hop including the first. A redirect of the source rebases
  `Destination` onto the same hop: made relative to the pre-hop URL and joined
  onto the post-hop one, then re-checked. A destination on a different origin
  than the source is left verbatim.
- **Guard**: the optional `DavRequestGuard` runs before each hop (below).
- **Cap**: bifrost-net's `DEFAULT_MAX_HOPS` (ten) bounds loops while allowing
  ordinary enterprise discovery and proxy chains.

Redirect failures classify by who decided:

| Failure | Kind | Attempt |
|---|---|---|
| Chain past the cap, `Location` that will not resolve or is not UTF-8 | `Protocol(ContractViolation)` | `Acknowledged` |
| Hop to an unadmitted origin, or a `Destination` that cannot be rebased onto an admitted origin | `Request(Malformed)` | `Acknowledged` |
| First-hop origin refusal, or unadmitted or non-absolute `Destination` before sending | `Request(Malformed)` | none |

The first row goes through `into_account_error_with_throttle_scope` with
DAV's account throttle policy, matching net's own redirect classification and
deriving `ProviderContractViolation`: the server answered a hop and the
failure is about what it answered. The second row is this client's own gate
decision; the stamp records that the previous hop was answered and moves no
recovery class. Malformed `Location` errors omit the raw value.

There is no DAV exchange loop, refresh loop or redirect history. Net's
`AttemptLedger` keeps every response and possible commit across hops, and
typed dialect refusals travel through `Error::HopPolicy` in the same history
envelope. A later local, credential or unsent failure after an unreplayable
possible commit becomes `Protocol(PartialResponse)` and requires
reconciliation. Earlier acknowledged responses stay diagnostic evidence,
including when a target is refused before its dispatch.

### Request guard

`DavDispatch` accepts an optional `DavRequestGuard`, installed before the
account is shared. The dispatcher calls it before each hop with the request
URL and any `Destination` after rebasing, so it covers redirected targets and
rebased destinations. CardDAV uses it for its directory guard
([carddav.md](../carddav.md#directory-guard)); CalDAV installs none. A
refused later hop keeps `Acknowledged` evidence for the answered redirect,
and the refused hop is never sent.

## Principal discovery

`DavDispatch::discover_current_user_principal` (`discovery.rs`) is the one
`current-user-principal` walk for both dialects; `DavProtocol::well_known_service`
names the suffix. Each dialect keeps only the step after the principal.

The walk tries `well_known_url(base)` first, built from the origin of the
configured base, never by appending to its path. Both legs run one private
`discover_principal(root)` that performs the PROPFIND and decodes together,
so a probe's parse failure reaches the fallback predicate as an `Err`
instead of being lifted past it. The walk falls back to the configured base
when the probe answers that it is not a discovery endpoint, or answers
successfully with no principal.

`should_fallback_discovery` (`error.rs`) is the predicate, with that walk as
its only caller. Its triggers on the probe:

- **404** (the dialect's `NotFound` resource kind)
- **405**: a static site or proxy on the origin root in front of the DAV
  path, common enough that a 404-only rule failed working deployments
- **Locally refused redirect** (`Request(Malformed)`): RFC 6764's canonical
  shape redirects the well-known to another host, which the gate cannot
  admit before anything is authenticated
- **Redirect the walk will not follow** (`Protocol(ContractViolation)`): a
  loop is a probe answer nobody can use
- **Unparseable body** (`Protocol(ParseFailed)`): the motivating case is a
  front end answering with `200 text/html`

The parse arm is deliberately not narrowed: malformed or truncated DAV XML
from a genuine discovery endpoint also falls back, because both arrive as a
parse failure with no headers in hand and cannot be told apart at this seam.
It is safe because the fallback does a fresh principal lookup against the
configured base and requires its result; nothing parsed from the probe is
reused and no origin from it is admitted. The cost is a lost diagnostic: an
operator is not told the well-known endpoint serves bad XML.

A 401 or 403 on the probe fails the open: the endpoint exists and refused
the credential, and retrying the base would bury a reauthorization signal.
The base leg never consults the predicate. On it, a body that will not parse
stays `Protocol(ParseFailed)`, and a body that parses but names no principal
is `Protocol(MissingField)` from `missing_field_error` with an acknowledged
attempt. A principal that names no home is `MissingField` too, and is not a
fallback trigger: `ParseFailed` says the XML was broken, `MissingField` says
it was well-formed and silent. Both derive `ProviderContractViolation`.

Discovery credential scenarios and wire assertions live in
`test_support::discovery`, parameterized by `DavProtocol`, and both clients
instantiate them with their real discovery and listing calls.

## Replay and attempt evidence

Every request declares its `ReplayPolicy` at the call site:

| Request | Policy | Reason |
|---|---|---|
| Reads | `Idempotent` | |
| Create PUT, MOVE | `Never` | a replay can turn its own commit into a 412 or 404 |
| CalDAV event PUT, scheduling reply | `Never` | a replay can send another scheduling message |
| CardDAV non-create PUT | `IdempotentUnlessConditional` | |
| Versioned DELETE | `Never` | |
| Unconditional DELETE | `IdempotentUnlessConditional` | gone targets are absorbed ([writes.md](writes.md#delete)) |

A conditional update must not replay into a false caller-version conflict,
self-fetched validators included, so a dropped update costs a read-back even
when the first attempt did not commit. A precondition makes a CardDAV PUT
unreplayable under `IdempotentUnlessConditional`, so a weak-tag update with
`If-Match: *` dropped mid-flight reconciles; an explicit `PutCondition::None`
write keeps its replay.

The declaration gates wire replay on transport drops and ambiguous retryable
statuses, and net narrows classification of possible-commit failures.
`dispatch_once` also stamps every wire failure of an unreplayable request,
because DAV mints some failures itself (an oversized body); the operation
table alone cannot prove MOVE or a partly completed sequence safe. A response
body over the buffered ceiling is `Protocol(PartialResponse)` with
`Attempt(Acknowledged)`, so a completed non-idempotent mutation reconciles
instead of replaying.

`status_error` and `parse_error` stamp `Attempt(Acknowledged)`: a status from
the response line or a 207 member, and a parse failure, all mean the server
answered. On the status ladder the stamp moves no recovery class; without it
telemetry would claim the request never left the process. `local_error`
carries no attempt and `transport_error` an `Unsent` one.

## Status classification

DAV status errors and generic net failures both use
`bifrost_net::classify_status` with one declared policy: a dialect resource
hint and a 423 conflict override. The mapping itself is net's (see
[net/errors.md](../net/errors.md)); an enterprise user gets the same recovery for
the same refusal whichever path preserved it. In summary: 409 and 412 are
conflicts, 423 a conflict, 400 and 422 malformed, 413
`Request(PayloadTooLarge)`, 408, 502, 503 and 504 unavailable. The policy
applies account throttle scope once for 429 and 507, as DAV's conservative
scheduling policy; dispatch does not stamp it again. Cursor-invalid 410 is
read only by the `sync-collection` caller, before this ladder.

`Retry-After` reaches classification as net anchored it at receipt
(`DavResponse::retry_after`): delta-seconds are `RetryHint::Until`, HTTP
dates stay `RetryHint::At`, elapsed dates included.

DAV selects client statuses other than 401, 408 and 429, plus 501, as data
through `RequestBuilder::statuses_as_data`. Client refusals then reach the DAV
ladder with their complete bodies (precondition elements intact), and 501
reaches MOVE and filter fallback without a status retry. Net keeps
authentication recovery, timeout and rate retries and all other 5xx retry
handling; exhausted retry and rate-limit errors keep its history.

Before consuming a non-success answer on an unreplayable request, DAV feeds
the earlier outcomes through net's `AttemptLedger`. An earlier possible
commit goes through `Response::into_status_error` and reconciliation instead
of a false conflict; the proven refusals of
`bifrost_net::is_proven_refusal` (401, 429, 405, 501) are not possible
commits. So a direct 412, including one after proven 401 or 429 refusals,
stays a conflict, and a lone 503 on an unreplayable write reconciles. For
MOVE, create PUT and conditional update PUT this includes a terminal 405 or
501 after a possibly committed hop.

Every request path classifies a non-2xx status before parsing the body, so an
error page never decodes as an authoritative empty report. The exceptions read
the raw response through `report_raw_response` because they must read a
status as data: CalDAV's `sync-collection` (cursor invalidation) and the
filtered query legs ([collection.md](collection.md#filtered-queries-and-the-degrade)).
Both classify every other non-2xx.

The multi-leg error ranking (multiget, filtered-query and directory legs)
uses `worse_recovery`, which delegates to `RecoveryClass::severity`. None of
those legs is cursor-bearing, so no scope restart or disable directive can
meet a terminal leg inside a fold; CalDAV's expired-token error comes from its
single sync REPORT and propagates directly. Adding a cursor-bearing leg would
need to preserve its scope and action explicitly.

## Diagnostics

Diagnostic text never carries credentials. The rules:

- Admission, destination, inventory-member and directory-target refusals
  describe only the parsed HTTP(S) origin, or a fixed invalid-URL marker:
  support needs the origin, while userinfo passwords and tokens in paths,
  queries or fragments must not enter text even at support-only visibility.
- `DavHref`'s `Debug` shows only `diagnostic_origin`, nested or not. Wire
  `Debug` keeps methods, statuses, header names, body byte counts and replay
  policy, and omits every header value and body. Native access and `Display`
  keep the original spelling for protocol use.
- DAV status classification keeps body byte counts, not refusal text, scoped
  missing-contact errors included: a server may echo credentials, and support
  consent does not make arbitrary response text safe. Net transport failures
  follow net's own credential-safe policy.
- Account configuration `Debug`, and factory `Debug` through it, render only
  the credential-free origin or the invalid-URL marker.

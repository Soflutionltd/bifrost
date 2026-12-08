# bifrost-net reference

HTTP wire replay is declared per request with `ReplayPolicy`; logical recovery
uses the operation table unless net narrows it after a possible commit. Provider
funnels require the caller's declaration, where the payload and leg are known.

Current architecture of the shared HTTP transport crate.

Scope: HTTP/2 connection pool, OAuth bearer-token refresh, retry
budget, per-host rate limiting, per-account bandwidth metering,
native-tls, W3C Trace Context propagation, request telemetry, URL component-encoding
helpers shared by the HTTP protocol crates. Used by `bifrost-jmap`,
`bifrost-google`, `bifrost-graph`, and - through `bifrost-dav-core` -
`bifrost-caldav` and `bifrost-carddav`.

The account plumbing every protocol shares lives one crate below, in
`bifrost-net-core` (`crates/net-core`): `Credentials` and the TLS mode
vocabulary, `TokenSource` / `OAuthRefresher`, `BandwidthBudget` /
`BandwidthRegistry` / `BandwidthMeter` / `MeterSink` / `MeteredStream`, the
hold values, the attempt ledger, the `Error` type with its status policy and
`AccountError` projection, and `Retry-After` parsing. It depends on `http`
for status and header vocabulary and on no HTTP client. This crate re-exports
those modules under their historical paths (`bifrost_net::auth`,
`bifrost_net::error`, ...), so both spellings name one definition. The split
exists because `bifrost-smtp` and `bifrost-imap` (which carry their own
TCP/TLS stacks) need that plumbing but not reqwest, hyper or h2: they depend
on net-core only, and IMAP reaches this crate only through its optional `dav`
feature for composed CardDAV/CalDAV. `scripts/check_http_free.py` enforces it.
`BandwidthRegistry::shared()` is the process-wide registry `shared_default()`
is built on, so a socket-protocol factory that defaults to it shares budgets
with the default HTTP transport without naming a `Net`.

## Two-tier handle

```rust
let net = Net::new(NetConfig::default())?;             // process-wide
let account = net.attach_account(account_id, spec);     // per-account
```

- `Net` holds the shared `reqwest::Client`, the per-host
  `RateLimitGovernor`, and the `BandwidthMeter`. Cheap-cloneable
  (one `Arc` bump); shared across every account so multi-account
  quota coordination on Gmail / Graph hosts works out of the box.
- `AccountNet` is account-scoped: token source, timeouts, User-Agent,
  buffered-body ceiling, redirect policy, default `RetryPolicy`,
  typed mutex-protected priority, and a shared `BandwidthBudget` from its Net registry.
  `Clone` is one `Arc` bump; protocol crates clone per spawned task.
- `Net::shared_default()` returns a process-wide `OnceLock<Net>`
  built from `NetConfig::default()`. The default registration target
  for protocol crates whose ergonomic constructors need a `Net`
  without forcing the caller to thread one through; multiple clients
  in the same process share the connection pool, governor, and
  bandwidth meter. Applications that need a custom `NetConfig` still
  call `Net::new` and hand the result to the protocol clients
  explicitly.

`NetConfig` contains only client-instance settings: pool sizing, keepalive,
connection setup timeout, proxy routing, TLS trust, and the optional trace
recorder. `AccountSpec` contains request behavior: response-header and body
timeouts, optional total timeout, User-Agent,
buffered-body ceiling, redirect policy, token max-age, retry policy, token source,
and rate declarations.
The caller-authored configuration records `NetConfig`, `AccountSpec`,
`RateLimit`, `RetryPolicy`, and `RedirectPolicy` are `#[non_exhaustive]`; callers
start from their constructors or defaults and then assign supported fields.
JMAP attaches each opened account to the factory's supplied `Net`, when set
with `JmapAccountFactory::with_net` or its builder, and otherwise selects the
shared transport with `Net::shared_for_tls` (see the TLS section). The two
TLS-class shared clients use the same governor, meter, bandwidth registry and
provider holds. Supplying one `Net` lets JMAP accounts join the application's
transport and registry; a `Net::new` instance otherwise has its own resources.
CalDAV and CardDAV clients ride `AccountNet` too, through
`bifrost-dav-core`'s `DavDispatch`: `AccountNet::request(Method, ..)` is what
carries their WebDAV extension verbs, and they attach with no token source
because their per-request `HopPolicy` selects credentials after origin admission.
Every DAV request opts out of the account's bearer source with
`without_bearer_auth`; the selected per-hop source still uses net's shared lookup
and 401-refresh engine.

Every `attach_account` receives a monotone registration token carried
by its `AccountNet`. `AccountNet::detach()` removes that exact
registration, decrements the meter's per-id attach count, and
decrements the governor for only the hosts that attachment
successfully registered. Release is also automatic: `AccountNetInner`
has a `Drop` that runs the same registration-keyed teardown when the
last clone of a handle goes. Google and Graph call `detach()` explicitly;
JMAP's reqwest transport relies on this automatic release when the client
and its transport are dropped. `detach()` remains the way to release early.

Keying on the exact token is what makes this safe when two live handles
share an `AccountId`: a stale Drop cannot detach the replacement.
`detach_registration` returns before touching the meter or the governor
once its token is absent, so a Drop after an explicit `detach()`, or
after a cross-id `retag()` retired the token, is a complete no-op. A
SAME-id `retag` returns the receiver itself rather than minting a
second `AccountNetInner` over one token - two owners of one
registration is ambiguous, and whichever dropped first would release
what the other still depends on. A cross-id retag that cannot find its source
token returns an inert meter and no registration ownership. Repeating a retag
on a stale source therefore cannot give an inert handle the successful
retag's live destination token. Its detach and Drop do nothing. Successful
cross-id retags also mint a fresh token, so an A-to-B-to-A cycle cannot restore a stale A
handle's teardown authority.
`Net::detach_account(id)` remains the ID-only compatibility entry point
and removes one registration. Host buckets and meter counters are
reclaimed only after their final matching detach.

`AccountNet::bind_account(id)` binds an injected seed once across its
clones. It returns the bound handle for the first engine id and refuses
subsequent requests for a different id. The bound handle also retains the
binding if passed on as an injected seed.

`AccountNet::retag(new_id)` re-mints the handle under a different
engine `AccountId`. Used by protocol-crate factories whose
`open(account_id)` needs to honor an engine-minted id when the
consumer built the `AccountNet` ahead of time via
`*Client::with_account_net` and the parent `Net` is no longer
reachable through the client. The source token is retired and its per-account
host entry moves under `new_id` with a fresh token, and the meter transfers
one attachment count from
the old id to the new one (it does not separately register the new id,
so a retag never inflates the total attach count). The new handle
inherits token
source, retry policy and priority from the old. Future admissions use the
destination id budget from the registry; outstanding source grants retain
the source budget, even after the old handle is dropped.
Governor refcounts are per-host and not touched. The old handle keeps
working for in-flight clones; its old-id teardown is a no-op because
the old token was retired.

## Request flow

```rust
let response = account.post(url)
    .header("X-Custom", "value")
    .json(&body)
    .cost(5)                       // rate-limit quota debit
    .retry(RetryPolicy::default())
    .timeout(Duration::from_secs(30))
    .send()
    .await?;
```

`RequestBuilder` consumes `self` on every setter and drives the
retry loop in `send` / `send_streaming`. Each retry attempt is a
fresh wire request: governor debit + outbound metering + body send
+ inbound metering. Buffered (`send`) and streaming
(`send_streaming`) share `send_streaming_inner`; the buffered path
drains the body through the same metering reader.

A provider can install a `RequestBuilder::dispatch_guard` on an exchange.
The guard runs after capacity and credentials are ready for each wire attempt,
including retries and redirects. A refusal ends the exchange with cancellation
and preserves prior attempt evidence.

URL text is parsed at request construction; a malformed URL is a deferred
`InvalidRequest` raised before admission or credential lookup. `AccountNet::request`
also accepts an owned `reqwest::Url`. Exchange hops, redirect steps and redirect
guards carry parsed URLs through credential admission, quota resolution and wire
request construction, without serializing and reparsing targets between hops.

`AccountNet::session_request(method, &SessionUrl)` is the shared constructor for
provider-admitted pre-authenticated session URLs. It suppresses account bearer
authentication, redacts transport-generated URL error text and disables redirects
in one operation. `SessionUrl::new` declares sensitivity, not URL admission;
providers still validate scheme, host and upload surface before constructing it.
Its `Debug` and `Display` redact the credential, and it exposes no raw URL getter.
The returned `SessionRequestBuilder` exposes body, header, retry, timeout and replay
controls plus buffered send. Conversion into `RequestBuilder` supports shared
dispatch funnels while retaining locked redirect and hop policies; automatic
account bearer injection stays disabled. Calling `hop_policy` or
`follow_redirects` after conversion records a deferred `Error::InvalidRequest`
with the setter's name as `field`, even when the requested redirect policy is
`Disabled`. The first deferred configuration error wins, and both buffered and
streaming sends return it before admission or dispatch. Session error redaction
preserves that field. A shared funnel must see that its policy was refused;
enterprise users expect the upload credential and payload to remain on the
provider-admitted destination.
Graph's anonymous auxiliary requests and both Drive session sends use this door;
Outlook audience selection and provider upload sequencing remain provider-owned.

### Exchange core and statuses as data

The public exchange surface is `RequestBuilder` with `HopPolicy`,
`RequestDeadline` and the buffered/streaming response types. Internally,
`exchange::Hop` owns the changing method, URL, payload, credential flags,
replay declaration and resolved rate key. Its follow operation applies method
and body rewriting, protocol header admission, credential stripping and quota
re-resolution together. The walker owns independent retry/auth/redirect budgets
and one attempt ledger. Every pass-through uses one response constructor;
metering, deadlines and concurrency claims remain attached until body completion
or drop.

`RequestDeadline::from_timeout(Some(duration))` starts an absolute deadline.
Pass the same value to `RequestBuilder::deadline` across several protocol legs.
`None` is unbounded. Its wait helpers distinguish pre-dispatch, in-flight and
acknowledged-body expiry. A later timeout/deadline setter replaces the earlier
choice. Session request builders expose the same deadline and status selection
without widening their locked destination policy.

`RequestBuilder::statuses_as_data(statuses)` replaces the request's selection.
A selected status returns immediately through the normal response-body path,
before diagnostic draining, error observation, 401 refresh, status retries or
redirect following. This includes explicitly selected 401 and 3xx statuses.
The one exception is a 407 from this Net's forward proxy to a plain-http
request: it is the proxy refusing its credentials, not an origin answer, and
is never data (see "Proxy routing and upgrades"). Unselected statuses keep the existing transport policy. Enterprise consumers
need complete precondition and fallback responses without pretending a response
was a transport failure. Selected bodies therefore use the buffered response
ceiling, inactivity timeout, bandwidth admission and absolute deadline, rather
than the smaller diagnostic cap. Streaming leaves body ownership with the caller.

`Response::evidence()` exposes the ordered exchange ledger and diagnostics,
including terminal status metadata. `StreamingResponse::ledger` exposes the
same wire outcomes; its body retains diagnostic history for any later failure.
Credential-URL response history is redacted before exposure. Selecting a status
does not erase an earlier possible commit.

If the provider rejects a buffered response, `Response::into_status_error()`
keeps its ledger and earlier diagnostic history and caps the terminal body.
Pass that error to `into_account_error_with_throttle_scope` with the provider's
`HttpErrorPolicy` to use the shared HTTP classification. An ambiguous 5xx on
a non-replayable write still requires reconciliation, even when no earlier
attempt exists; a direct 412 remains a state conflict. Protocol-specific status
interpretation remains the caller's decision, guided by the retained evidence.
DAV selects client refusals other than 401/408/429, plus 501, as data. Its
protocol preconditions and MOVE/filter fallback receive complete bodies while
net retains authentication recovery and transient-status retries.

### Shared provider holds and error observation

`Net::shared_hold(key)` and `AccountNet::shared_hold(key)` open a `SharedHold`
against the same `HoldKey`-keyed registry on that Net. The registry owns its
entries until their monotonic expiry; dropping every account and hold handle
cannot erase an unexpired hold. Expired entries are pruned opportunistically.
Handles look up the key again on every access, so an old handle still shares
updates with one opened after pruning. Explicitly constructed Nets have independent hold
registries; the two TLS variants of the shared Net use one process hold registry.
Google factories use the shared default Net.

`HoldDeadline` pairs a `tokio::time::Instant` for enforcement with a
`SystemTime` for reporting, resolved together at response observation.
`SharedHold::record(deadline, kind)` keeps the later deadline WITH its
`HoldKind::{RateLimited, QuotaExhausted}`. Quota wins a monotonic-deadline tie;
a shorter quota deadline cannot relabel a longer rate deadline, and a shorter
rate deadline cannot weaken a longer quota hold.

`RequestBuilder::hold_gate(key)` checks that registry three times per wire
attempt, including net-internal retries and redirect hops: at the top of each
pass, before token lookup and before any concurrency claim, so a known hold
never queues for capacity; again right after the claim is granted, before rate
admission; and immediately before dispatch, after rate admission and token
lookup. A held gate returns `Error::LocalHold { key, held, evidence }` without
dispatching or recording anything back into the hold. Already dispatched
attempts finish. The claim is released, and an armed rate debit refunded,
before the hold is decided.

The two admission waits between those checks, the claim queue and rate
admission, do not wait out a hold published meanwhile: every `record` that
leaves a live hold signals a registry-wide publication, the request (subscribed
before its first check of the pass) re-reads its own key, and a hold on it ends
the wait at once. The queue place, any permits of a multi-limit claim already
granted, and the claim held through rate admission are all released, and the
hold is decided as at the checks. An enterprise user whose mailbox the provider
just throttled expects the throttle reported (or briefly absorbed) now, not a
request sitting on the mailbox's capacity until a refill admits it or its
deadline turns the hold into a timeout. A deadline that ends either wait while
the key is held reports the hold rather than a bare timeout. A publication on
another key leaves the waiter in its queue place.

`RequestBuilder::absorb_short_holds()` applies the "Who owns a retry" split
to the gate. At any of those checks, a held key whose remaining time, added
to the hold time the request has already slept, is at most
`RetryPolicy::max_absorbed_wait` and fits the deadline is slept, holding no
claim and no rate debit, and the pass restarts; any other hold refuses with
`LocalHold` carrying the hold observed. Bounces never number an attempt. The
gate sleep allowance is separate from the status-retry one. Graph opts in;
Gmail's project hold does not, and refuses at whichever check sees the hold.
A hold that ends an admission wait is decided the same way.

`evidence.attempts()` retains the earlier diagnostics in order, including transport state and
response status, headers and capped diagnostic body. An initial refusal has no
earlier attempts and translates with `Attempt(Unsent)`. A refusal between
attempts preserves those causes and outcome diagnostics; the effective state
is `InFlight` if a non-replayable attempt may have committed, otherwise `Acknowledged` if a
response arrived, otherwise `Unsent`. The ledger verdict survives
redirect method rewrites: a committed POST answered by 303 followed by a held
GET reconciles as `ThrottledMidFlight` for a non-idempotent operation, rather
than replaying the POST. The original acknowledged response remains in the
secondary evidence. It never replaces earlier uncertainty
with a synthetic unsent replacement attempt. Generic translation produces the
hold's server kind and `RetryHint::Until(deadline.instant)`, the very
deadline net enforces, so pacing read later neither outruns the hold nor
waits past it; the protocol crate stamps its own budget identity.

Translation also stamps `AccountError::is_local_hold()` provenance. Net owns
the existing provider deadline; the engine receives operation-only pacing from
`throttle_holds()` rather than recording that refusal into its bucket again.
Budget and retry/reconcile evidence survive provider decoration. Ordinary server
throttles and non-HTTP holds retain their existing engine recording behavior.

All other error exits after earlier wire attempts carry
`Error::AttemptHistory { source, evidence }`. A single
completion boundary covers deadline checks, retry sleeps, rate admission,
token lookup and refresh, cancellation errors, redirect classification and
hop limits, and diagnostic drains. The evidence also travels with a successful
response's body: buffering, ceiling checks, range validation and streaming
failures preserve it. Earlier attempts are retained even without a hold gate.
A response whose diagnostic drain fails still contributes its status and
headers. `Error::terminal()` exposes the failing stage for diagnostics without
removing the history; classification must consume the complete error.
`Error::redact_request_text()` replaces every free-text field that can quote
the request URL (`Network`, `Tls`, `InvalidRequest` and the redirect messages,
recursively through attempt history and local holds) with fixed text and drops
boxed foreign sources, keeping variants, transmission states and response
evidence, so the error classifies unchanged. It exists for requests whose URL
is a credential, such as a pre-authenticated upload session. A caller declares
such a request with `RequestBuilder::credential_url()`, and the transport then
applies the redaction itself: to every error `send` returns, body buffering
included, and to every error `send_streaming` returns or its body stream
yields, after earlier-attempt evidence is attached. Raw server response bodies
and headers remain available for protocol interpretation,
but Debug omits their values and generic account diagnostics export only
validated correlation ids, never body text or arbitrary header values. The
flag is separate from `without_bearer_auth()` on purpose: Basic-auth requests
to ordinary URLs are bearer-less too, and keep their URL in diagnostics.

When history carries a possible commit on a non-replayable request, translation
narrows idempotency and uses
`Protocol(PartialResponse)` with an effective `Attempt(InFlight)` ahead of the
physical attempt evidence. This is the existing reconcile-required lane for
an incomplete logical exchange, including when the later failure is auth or
redirect policy. It prevents replaying a committed POST after its redirected
GET times out during token lookup, or when a quota retry wait exceeds the
total deadline. The shared refusal predicate excludes 401, 429, 405 and 501 from possible
commit evidence: authentication, quota and unsupported-method refusals prove
that attempt did no work. If token refresh then fails
before a replacement dispatch, the terminal refresh failure keeps its own
retry classification and the authentication cause remains in the chain.
Commit evidence from an earlier non-`401` response or an in-flight attempt
remains sticky across later attempts. Histories containing only unsent attempts
keep the terminal classification. Ordinary acknowledged idempotent auth and
policy failures also retain their terminal classification.
Protocol consumers that read statuses as data must inspect `terminal()` while
retaining the complete error for failure classification. DAV consumes selected
terminal responses directly (including DELETE followed by 404), preserves
response-overflow history and sends earlier possible commits through the shared
reconciliation mapping. Graph's
status reader also sees terminal evidence inside the envelope, so subscription
cleanup and throttle-budget attribution retain their existing status handling.

`RequestBuilder::redirect_guard(predicate)` optionally restricts followed
redirects using their current and resolved target URLs. It runs after net's
method/trust classification and before draining the redirect or admitting the
target. Rejection retains `Error::RedirectRejected` as the terminal error inside the
attempt-evidence envelope. It does not change
success or pass-through streaming responses. Protocol crates can keep a
request's gate, observer, cost and concurrency attribution on one API surface.

`RequestBuilder::observe_error_status(callback)` sees the same responses at
header receipt, before the diagnostic drain: status, headers and the
receipt-anchored `Retry-After`, with an empty body. A caller publishing a hold
from a 429 uses it so a sibling cannot dispatch while a slow 429 body is still
arriving. `AccountNet::download_stream_gated(url, range, DownloadGate)` is
`download_stream` with a hold gate (optionally absorbing short holds) and this
header-time observer; range validation, the zero-length short circuit and the
absence of a concurrency claim are unchanged.

`RequestBuilder::observe_errors(callback)` observes responses with status
>= 400 that remain transport errors, before authentication recovery or retry\ndecisions. Selected statuses-as-data bypass this observer. It receives a
`FinalResponse` containing the existing capped diagnostic prefix, including
any truncation or read-failure marker, rather than an unlimited body. The same
read supplies the eventual error evidence; the body is not drained twice.
A total deadline expiring during the diagnostic drain still invokes the
observer with the buffered prefix and timeout marker. A 429 remains a terminal
rate-limit error with its captured prefix and `Retry-After` hint, and the
expired request dispatches no retry. Enterprise users can treat the throttled
attempt as refused, subject to any earlier possible commit. A 5xx with a valid
`Retry-After` also keeps its received status, hint and marked body prefix when
the total deadline interrupts the drain. This lets the caller honor the
server's timing, with replay safety still determined by the attempt ledger.
A 401 or 403 also keeps its status, headers and marked prefix when the total
deadline interrupts the drain. The expired request skips token refresh, so
users still get the sign-in or permission guidance established by the response.
An unselected 409 or 412 keeps its status, headers and marked prefix when the
total deadline interrupts the drain. The expired request skips status retries
so users receive the conflict and can refresh stale state before retrying.
An inactivity timeout also marks the prefix and leaves the status and hint
available to the normal retry decision. Other drains interrupted by the
total deadline retain the acknowledged timeout as the terminal error alongside
attempt evidence. Successes and 3xx responses are never observed,
preserving redirect and pass-through streaming behavior. Headers are available
before those bodies finish; the observer does not pre-drain their prefix.
Protocol observers can record a provider hold before net attempts a retry. A response that cannot be classified from the
capped prefix supplies no protocol-specific hold.

### Shared response-body excerpt cap

`bifrost_net::error::cap_status_body(Bytes)` is public for protocol crates
that retain a response excerpt outside the normal net error path. It preserves
bodies at or below `STATUS_BODY_CAP` and appends the shared truncation marker
when the input is larger. Call it on the uncapped bytes so an earlier local
truncation does not hide that the body exceeded the limit. It does not drain a
stream or identify read failures; a streaming caller must track those while
collecting its excerpt.

### Deadlines and the buffered ceiling

`NetConfig::connect_timeout` bounds DNS, TCP, and TLS connection setup on the
shared client and defaults to 10s. Because reqwest owns this timer, an expiry is
classified `Unsent` and a POST can be replayed safely. Per account,
`AccountSpec::response_headers_timeout` is the sole response-header bound,
expressed as `ResponseHeadersTimeout::{Unbounded, Bounded(Duration)}`. The
former `AccountSpec::connect_timeout` name was dropped because it read as a
connection-setup bound beside `NetConfig::connect_timeout`; there is one field
and no precedence rule. `read_timeout`
bounds inactivity between response body chunks. The response-header and body
defaults are 10s and 30s respectively.
There are two total bounds, named apart because their clocks start at
different moments. `RequestBuilder::timeout` (or `deadline`) is an
**end-to-end** deadline running from the call: it bounds the wait for a
concurrency claim as well as everything after. `AccountSpec::execution_timeout`
is the account's **execution budget** for buffered requests (`send`): its
clock runs from the call but is paused for every concurrency-claim wait (a
request claims per wire attempt, so a retry can queue again), because
queueing behind healthy sibling requests is not a slow server, and counting it
turned a busy backfill into local `Timeout { Unsent }` errors that a mutation
campaign spent its retries on without reaching the wire. When both apply, the
earlier expiry wins. Streamed responses (`send_streaming`, `download_stream`)
never take the execution budget; `without_execution_budget()` exempts one
buffered payload door (a whole message, an attachment, an upload) while
keeping any end-to-end timeout; `without_timeout()` clears both. With neither
set, the pipeline invents no total deadline, which keeps a slow response that
continues making progress distinct from a stalled one. JMAP, DAV, Google and
Graph set an execution budget; Google and Graph exempt their payload doors
(`reference/google.md`, `reference/graph.md`).

The total deadline is computed once before the redirect walk; the execution
budget's end moves later by each claim wait (`ExecutionClock`). Every wire
attempt receives only the time remaining, and rate-limit admission, token
lookup or refresh, response-header waits, and retry sleeps are bounded by the
earlier of the two; claim waits are bounded by the total deadline alone. Redirects reset their per-hop retry and 401 budgets but never
the deadline. Retry attempts, the one-shot 401 recovery, redirect hops, and the
overall deadline are represented by separate budget types so their arithmetic
cannot be reset or borrowed from one another. `RequestDeadline` owns all of its
own arithmetic - no call site reads the underlying instant - because the
per-attempt-versus-overall conflation is exactly the bug the split was made to
prevent.

The deadline reaches every response-body path through the shared delivery
adapter. It bounds both hyper reads and bandwidth admission and is checked
again before each buffered slice is delivered, including after a suspended
consumer resumes. A streaming response therefore cannot hand up an
already-buffered slice past the absolute deadline.

Expiry before dispatch of the replacement attempt is `Timeout { Unsent }` and
replay-safe for any method; a response-header bound expiring while awaiting
headers is `Timeout { InFlight }` - bytes may have gone out, so a
non-replayable request reconciles instead of replaying even under an idempotent
operation. Body expiry after headers arrived normally yields
`Timeout { Acknowledged }`, which converts to
`Protocol(PartialResponse)` - the same class an inactivity `read_timeout`
mid-body produces. Replayable requests use the operation default; a
non-replayable possible commit narrows to `Reconcile(PartialCompletionSignal)`. The distinction is
load-bearing: a body cut short by the deadline must reach the caller as an
error, never as a clean end-of-stream, or `send()` would hand back a prefix of
the payload as though it were the whole response.

Because `read_timeout` is the only inactivity bound and it is per-account, every
body drain must apply it. Unselected error statuses go through
`read_capped_response_body(response, account, deadline)`, never
`reqwest::Response::bytes()`: a server that sends 4xx headers and then stalls
mid-body would otherwise block forever, and a payload door or an account
without an execution budget has no total deadline to rescue it. The capped reader also stops reading at
`STATUS_BODY_CAP`, where `bytes()` buffers the whole body before any cap
applies.

The capped reader uses the same delivery adapter as success bodies. It meters
each fetched hyper chunk, then admits bounded slices against the account's
shared inbound budget. Terminal statuses, failed attempts drained before retry,
rejected-token 401 bodies and followed redirects all use this path. Inactivity
is timed only while awaiting hyper, so bandwidth waiting cannot masquerade as
a stalled peer. Diagnostic evidence distinguishes the 4 KB ceiling, inactivity
or overall timeout, and connection failure with separate visible markers.

A diagnostic drain stops after the ceiling plus one byte, leaving the remainder
of its buffered hyper chunk unpaid. That chunk was still fetched and metered;
admission measures delivered plaintext, while metering measures fetched payload.
The cap does not cover buffering below the delivery adapter.

The same reasoning is why the knobs below are not exposed upward. If a
per-deployment value is genuinely needed, it belongs on the protocol
crate's own config struct - where JMAP's `timeout` /
`accept_invalid_certs` / trusted-hosts already live, and where CalDAV
and CardDAV take theirs - not on a transport config handed to
consumers. (`GraphClient::with_account_net` is `pub` and takes an
`AccountNet`, which does force a caller using it to depend on this
crate directly. That predates the rule above and is a hole in it.)

`AccountSpec::max_buffered_response` (`DEFAULT_MAX_BUFFERED_RESPONSE`,
64 MiB) caps what `send` will accumulate, failing with
`Error::ResponseTooLarge` before the allocation that would exceed it
and dropping the stream. Every JSON API call in google / graph / jmap
takes this path, so without a ceiling a provider outage page, a
mis-routed blob URL, or a hostile response OOMs the process; the error
path already had a 4 KB cap in `read_capped_response_body` and the
success path had nothing. `None` disables the check.
`send_streaming` has no buffered-size ceiling - the caller owns backpressure
there. Its payload still goes through bandwidth admission. The CalDAV and CardDAV clients take this ceiling from `send` like
everyone else; `Error::ResponseTooLarge` is what their dispatcher converts into
the `Protocol(PartialResponse)` an acknowledged-but-unreadable DAV body wants.

The loop sends through a crate-private `Dispatch` seam. Production
dispatch delegates to reqwest. Tests install a scripted dispatcher
that accepts real reqwest request builders and returns in-process
responses or typed transport errors. This covers retry,
authentication, redirect, range, metering, and cancellation behavior
without sockets or listeners.

The same seam owns the raw TCP dial beneath `AccountNet::connect_tunnel`
(`Dispatch::dial`: the upgrade origin when routed directly, the proxy when one
is selected; proxy selection, proxy TLS, CONNECT and the setup timeout stay in
`connect_tunnel`). It is a required method rather than a real-TCP default, so a
double that replaces `send` cannot inherit a path to a socket.
`ScriptedDispatch` records each dial (`dials()`) and consumes the next
in-memory stream staged with `push_upgrade_stream`. A dial with an empty
stream queue returns `ConnectionRefused` at the dispatch boundary.

### The `test-support` feature

The scripted dispatcher is published to downstream crates under the
`test-support` feature, as `bifrost_net::test_support`: `Canned`
(one scripted wire outcome: a buffered or streamed response, a body
that fails or stalls after its chunks, a transport error, or a request
that never answers), `ScriptedDispatch`
(answers a script in order, or from a responder callback, and records
every `RequestSnapshot`), the `canned` / `canned_owned` /
`canned_with_headers` constructors, and the `scripted_net`
/ `scripted_account` builders. Consumers enable it as a
dev-dependency.

The `Dispatch` trait itself stays crate-private, deliberately. Its
signature is in terms of `reqwest::RequestBuilder` and
`reqwest::Response`, and keeping reqwest out of the public API is why
the `RequestBuilder` wrapper exists at all. What is published is the
double, not the trait.

Why it exists: account crates cannot construct a `Response`
(`#[non_exhaustive]`, no public constructor), so each one grew a
private double *above* `AccountNet` - which meant each re-derived
this crate's status contract, and a mis-derivation is invisible until
it hides a live defect. Scripting at the wire boundary instead puts
the production retry budget, `Retry-After` honor, rate-limit permit,
redirect walk, and bandwidth meter between the script and the
assertion, which is exactly the layer no consumer-side seam can
reach.

Two contract facts a consumer scripting statuses must know, both
pinned in `tests/test_support_seam.rs`:

- By default the retry loop turns every 4xx and 5xx into `Err`.
  A 2xx or passed-through 3xx reaches a caller as `Ok(Response)`.
  `statuses_as_data` explicitly selects additional statuses for that
  response path; scripting an error response alone does not select it.
- An exhausted script panics rather than falling through to the
  network, so an under-scripted test fails loudly instead of dialing
  a real socket.

`ScriptedDispatch::yielding` is the same double with one yield inserted before
each answer, paired with `peak_in_flight()` for measuring a caller's fan-out
bound. The yield is what makes concurrent legs genuinely outstanding together
rather than each completing before the next is polled, and it is a separate
constructor because that interleaving change is observable - most tests want the
deterministic immediate answer. Request snapshots record the initial exact
body size hint and emitted byte count separately; the dispatcher checks their
agreement and checks explicit Content-Length against the emitted bytes. It does
not synthesize a Content-Length header. Production uses Body::wrap(UploadBody):
the exact size hint is hyper's framing input; Body::wrap_stream would lose it.
Outcomes are consumed at arrival under the snapshot lock, even when the dispatch
is later cancelled. Both DAV crates use it to pin their multiget leg
concurrency; ablating the bound reads 10 against a bound of 4.

`ScriptedDispatch::responding` is the double for a server whose answer depends
on the request - a protocol that echoes request identifiers or routes on the
body, where a fixed order would have to predict the caller's fan-out. Its
callback receives an owned `RequestSnapshot` and returns a future of a `Canned`,
so it still answers with a wire outcome and never restates the status
contract. The request is recorded at arrival exactly as an ordered script
records it; the callback runs only after the body has been read and with no
dispatcher lock held, so it may read `requests()`, and its future may wait on a
gate a test releases, holding one request outstanding while another proceeds.
`remaining()` is always 0 for it, and `extend()` on it panics rather than
queue steps it would never consume. `canned_owned` builds a response from a body
computed at run time. JMAP scripts every test through it.

`AccountNet` exposes `get`, `post`, `put`, `patch`, `delete`, plus
`request(http::Method, url)` for extension methods such as WebDAV's
`PROPFIND`, `REPORT`, and `MKCALENDAR`. All constructors route into the
same `RequestBuilder`; the generic method does not expose reqwest.
Builder setters of note beyond the example: `body(Bytes)` for raw
payloads (used when `json()` is not the right encoding),
`replay(ReplayPolicy)` (or its `idempotent(bool)` spelling) to override replay-safety
default (see "Replay safety" below), and
`without_bearer_auth()` for the pre-authenticated-URL and
Basic-auth flows (Gmail upload URLs, JMAP Basic), which still want
the shared retry / rate-limit / metering pipeline. The retry loop's
token-source short-circuit skips `Authorization: Bearer` injection
when `bearer_auth` is false; caller-provided headers go through
unchanged.

`AccountSpec::token_source` is optional. `Some` is wrapped in the
single-flight refresher at attach time. `None` represents an account
that does not use bearer authentication; its requests opt out with
`without_bearer_auth()`. Leaving bearer auth enabled without a token
source fails locally as `InvalidRequest` before dispatch.

`Response` and `StreamingResponse` are `#[non_exhaustive]` structs
with `status()` and `headers()` accessors; `StreamingResponse.body`
is the `ByteStream` returned by `wrap_metered`, so every chunk
feeds the per-account meter and the bandwidth-cap throttle.

### Retry decision (RetryPolicy)

- 2xx -> return. 3xx is classified by the in-crate redirect loop
  (reqwest itself never follows: `Policy::none()` is installed at
  client construction). A surfacing 3xx means the caller disabled
  `FollowRedirects`, the classifier passed it through (304/305/306,
  or a followed status with no `Location`), or the hop limit errored.
  Conditional-request callers rely on the headers being exposed.
- 4xx not in `policy.statuses`, not 401 -> terminal
  `Error::Status`.
- 401 -> force refresh once; second 401 -> `Error::AuthLost` with
  `transmission_state: Some(Acknowledged)` and preserved 401 response
  evidence. The 401-recovery budget is **separate** from the network
  retry budget: a 401 retry no longer burns one of the `max_attempts`
  network attempts.
  A 401 carrying a Bearer `insufficient_claims` challenge (parsed by
  `claims::claims_challenge`) still takes the one ordinary forced refresh:
  it is the only way a raw source's refused token leaves the shared cache,
  and the consumer's `refresh()` may already return a token that satisfies
  the claims. The challenge is remembered for the hop (reset with the auth
  budget on a redirect, so one resource's challenge never rides another's
  refusal). If the retry is refused again without a challenge of its own,
  or the refresh fails with `AuthLost`, the `AuthLost` carries the
  remembered challenge (the latter with the first 401 as its final
  response); a transient refresh failure stays the refresh failure it is.
  The account-error projection reads the challenge into
  `AuthCause::ReauthorizationRequired { challenge }` on every 401 for every
  provider, and on a 403 only where `StatusPolicy::claims_challenge_on_403`
  opts in (Graph): the header otherwise would promote a permission refusal
  to an account-wide sign-in on any provider.
- 5xx or in `policy.statuses` -> retry candidate, subject to resolved replay
  policy (401/429/405/501 refusals excepted). The effective wait is the
  server's `Retry-After` (delta-seconds + RFC 9110 HTTP-date via `httpdate`),
  never less than local backoff: exponential with **proportional** jitter
  (half the base plus up to one base), capped at `policy.max_backoff` (5 s by default),
  so `Retry-After: 0` or an elapsed hint does not retry hot. Jitter entropy
  comes from the workspace UUID RNG (`Uuid::new_v4`), not `SystemTime::now`,
  so a clock jump cannot influence the wait.
- **Net sleeps only short waits.** An effective wait above
  `policy.max_absorbed_wait` (5 s by default), or one that would end past the
  request's deadline, is not slept: the received failure returns at once,
  carrying the server's uncapped hint - `Error::RateLimited` for a 429,
  otherwise `Error::RetryBudgetExhausted` with
  `RetryStopReason::ServerWait`. The same holds when a timer wakes past the
  deadline. Net never clamps a long hint and retries early.
- 429 -> same retry path. If the overall deadline expires during backoff, the
  drained 429 becomes the terminal `Error::RateLimited` with its uncapped
  hint. No retry is dispatched, and earlier possible-commit evidence still
  requires reconciliation.
- Network / timeout / decode errors -> retry if
  `policy.network_errors && attempt < max_attempts` **and the failure
  is replayable**. See "Replay safety" below.
- Past `max_attempts`, or stopped by replay policy -> `Error::RetryBudgetExhausted` (or
  `Error::RateLimited` on 429). The exhausted-attempt error carries the
  final response's stored hint. `RetryBudgetExhausted` also records hints
  from the retry sequence in `retry_after_history`.

`bifrost_net::request::parse_retry_after_hint(value, received)` (and
`retry_after_hint(headers, received)`) is the shared parser, and it anchors:
delta-seconds produce `RetryHint::Until(received + delta)` against the instant
the response's headers arrived, and HTTP-dates produce `RetryHint::At`,
including elapsed deadlines, without reading the wall clock. A delta past the
clock's range (or past `u64`) saturates to the furthest representable deadline
rather than being dropped; a non-digit delta (`+5`, `1.5`) is invalid. The
retry loop parses the header once per response, before any body drain, in
`FinalResponse::received`. The error observer uses the same evidence with the
capped body attached. If the drain returns an error, attempt history keeps the
header-only evidence. `Error::Status::retry_after`, `Response::retry_after` and
`StreamingResponse::retry_after` carry the hint from receipt. Every reader - net's own translation and auth refresh, Graph,
JMAP, Google and DAV - reads that field and never reparses `Retry-After` from
headers, because a reparse anchors a delta at the reader's moment and restarts
the server's wait: a 429 whose diagnostic body stalled, or one whose backoff
the transport had already slept when the deadline ran out, would hand the
engine the whole wait again. The `retry_hint` fields on
`ServerCause::{Unavailable, RateLimited, QuotaExhausted}` and `RetryAdvice`
carry the hint. For an exhausted budget the terminal response's own hint
decides, never `retry_after_history.last()`, which skips unhinted responses.
Google's observer projects what remains of the anchored hint onto its wall
clock only for its project hold's paired deadline.

#### Who owns a retry

Each wait has one owner, decided by its length. Net owns recovery **inside
one logical request**: a transport failure that provably did not reach the
server, the one 401 refresh, and a retryable status whose effective wait is at
most `max_absorbed_wait`. Those blips stay invisible, which is what an
enterprise user opening a message expects. Every longer server wait belongs to
the caller, across time: in `bifrost-sync` the throttle bucket, the scope's own
pacing, the poll loop and the mutation campaign (`reference/sync/errors.md`); on a
direct consumer door, the consumer. Before this split net clamped a long hint
to 60 s and retried early, parked the request's concurrency permit through the
sleep, hid the throttle from engine work sharing its budget, and could hold a
foreground call for minutes before anyone learned of it.

The two layers still multiply short retries: a campaign resubmission runs
net's attempts again. That is accepted, not an accident. Every resubmission
waits the engine's advice-driven delay first, and nothing at either layer
retries before a server deadline; what multiplies is attempts at blips the
server gave no wait for.

A 429 absorbed by this retry loop is not returned as an `AccountError` to
`bifrost-sync`, so it does not populate the engine's shared throttle bucket.
`observe_errors` still sees the response before retry and can record a provider
hold in net's shared registry (Gmail per project, Graph per mailbox). Only
requests using the matching `hold_gate` encounter that hold before dispatch. Declaring the same engine throttle budget
alone does not propagate an absorbed response to work using another transport
or net gate. A terminal server throttle can reach the engine through ordinary
error translation; a net `LocalHold` instead supplies operation-only pacing,
as described above. Successful retries remain transparent to the user without
promising that every intermediate 429 pauses all work sharing an engine budget.

### Replay safety

Every provider request declares `ReplayPolicy` at its call site:

- `Idempotent`: reads, including POST reads, absolute writes by stable id whose
  replay preserves both state and answer, and protocol-defined resumable uploads.
- `IdempotentUnlessConditional`: absolute writes with optional header guards,
  and DELETEs whose call site absorbs 404/410 as the intended end state.
- `Never`: creates, sends, moves, actions, unabsorbed DELETEs, body-level guards
  (`ifInState`, People etags, Graph batch subrequest guards), calendar event
  writes and RSVPs that can emit scheduling messages, and undocumented safety.

`RequestBuilder::replay` selects the policy; `idempotent(bool)` is its retained
compatibility spelling (`true` is `Idempotent`, `false` is `Never`). Undeclared
safe methods default to `Idempotent`, PUT/DELETE to
`IdempotentUnlessConditional`, and other methods to `Never`.
`request_is_replayable` is the shared resolver used by net and DAV.

A precondition is any If-Match, If-None-Match, If-Unmodified-Since, WebDAV If,
or If-Schedule-Tag-Match header. If-Modified-Since and If-Range are excluded
because their defined methods are safe; Overwrite: F is excluded because its
MOVE/COPY methods already default to `Never`. Safe methods remain replayable
under `IdempotentUnlessConditional`. Explicit `Idempotent` wins over guards.
A method-rewriting redirect clears the declaration so the new GET receives its
method default; earlier possible-commit evidence stays sticky.

Transport retries require either `Unsent` evidence or a replayable request.
Past `Unsent` on an unreplayable request the side effect may already have
landed. A remote HTTP/2 `REFUSED_STREAM` reset guarantees the stream was not
processed (RFC 9113 section 8.7), so `send_error_to_error` classifies it as
`Network { Unsent }`; other non-connect, non-timeout reqwest failures are
`Network { InFlight }`, preserving that uncertainty. The retry loop rebuilds a
fresh upload body through admission on each attempt; reqwest cannot clone the
wrapped body for its own protocol retries.
All 5xx and configured `RetryPolicy::statuses` are retry candidates, gated by
that same resolved request policy. Only 401, 429, 405 and 501 refusals may retry an
unreplayable request. Authentication refresh keeps its separate budget; 429
must still be selected by the retry policy. A generic 5xx acknowledges a response, but
does not prove refusal (501 is an explicit unsupported-method refusal): it can follow a committed write. The response is drained
and observed before the gate, preserving diagnostics, holds and Retry-After.
An allowed status retry refunds its quota slot except on 429. A policy-stopped
attempt neither waits nor refunds for a retry that never happens.

An unreplayable terminal transport failure past Unsent, or an ambiguous
retryable status, carries `AttemptHistory` with a `MayHaveCommitted` ledger verdict,
even with no earlier attempts. A lone RateLimited or terminal Status is not
newly wrapped. Net narrows classification with `idempotency_override(false)`.
An empty transport history preserves the terminal transport kind; an ambiguous
status becomes `Protocol(PartialResponse)` with InFlight evidence. Local holds
after a possible commit also narrow. The operation table remains the default
otherwise, and widening is a producer decision on declared replayable requests.

The accepted cost is a read-back after the first ambiguous status on a Never
request, even with attempt budget left. Conditional and scheduling updates may
also require read-back after a drop before any commit. Narrowed absolute writes
receive CheckTarget-only and enter reassertable engine read-back; creates,
sends, moves and destroys keep their protected lane. A body-level conflict
cannot follow automatic replay of a Never write: [503, 200 conflict] stops at
503 and reconciles. A genuine first-response conflict remains a conflict.

Token-source failures returned from `current()` are passed through
to the caller unchanged: `Error::AuthLost` for true auth failures,
`Error::RefreshFailed { retry_after, source }` for transient
`Network`/`Timeout`/etc. failures (preserving the inner classification
for retry-vs-give-up decisions).

`policy.statuses` is the additive retry set on top of unconditional
5xx; explicitly documented to avoid double-counting.

A 429 keeps its rate-limit debit, so a throttled request cannot return
quota to sibling work. The bucket continues its normal refill schedule.
Other retried statuses still refund their debit, and a policy-stopped
status does not refund.

Each acquired slot is held by an armed guard until a response arrives. The debit
carries the bucket generation returned by `acquire_generation`; both guard-drop
and acknowledged-response refunds require that generation, so detach and reopen
cannot credit the replacement bucket.
Dropping or cancelling the request future before server
acknowledgement refunds the slot automatically. Authentication refresh and
redirect paths also have explicit refund rules.

## OAuth single-flight (`OAuthRefresher`)

State machine: `Empty` -> `Refreshing` -> `Fresh`. The first
`token()` call from `Empty` transitions to `Refreshing` and drives
the network refresh itself; concurrent callers register a
`oneshot::Sender` in `Refreshing.waiters` and await. On success the
driver transitions to `Fresh { token, refreshed_at }`. On failure
the driver fans `Arc<Error>` clones to every waiter (because
`Error` is not `Clone`).

`Error::RefreshFailed { retry_after, source: Arc<Error> }` preserves
transient-vs-permanent: `Network`/`Timeout` survive as themselves;
true auth failures (token-endpoint 401/403) map to `AuthLost`.
OAuth 429/503 `Retry-After` values are the receipt-anchored hints the token
response's evidence carries, and the auth wrapper stores that same hint.
HTTP-dates remain `At`, including elapsed dates, and delta-seconds are
`Until` deadlines from the response's arrival. Only actual transport waits
cap hints; the stored server evidence is never capped.

A waiter whose driver drops the sender without answering - task
cancelled, panicked, or the runtime shutting down - also gets
`RefreshFailed`, with `Error::Cancelled` as the preserved source. That
event says nothing about the credential, so classifying it as
`AuthLost` (which `auth_lost` maps unconditionally to
`Authentication(ReauthorizationRequired)` and thence to the terminal
`RecoveryClass::AuthLost`) told the engine a shutdown race meant the
user must re-authorize. `RefreshTransient` into
`Retry(AfterAuthRefresh)` is what a lost driver warrants.

When a proactive refresh displaces a cached token with a known expiry,
`Refreshing` retains that token as a fallback. A transient refresh
failure restores and returns it if it is still valid, and defers the
next proactive attempt for 30 seconds so an endpoint outage does not
cause one refresh call per request. Token expiry overrides that delay.
Terminal token-endpoint authentication failures never use the fallback.
A target 401 for the very token a flight would fall back to removes that
fallback for the whole flight, whether the 401 caller started the flight or
joined one already running, so a failing issuer call reports its failure
instead of handing every caller the token the origin just rejected (which the
401 request would spend on its single auth retry and report as `AuthLost`, a
reauthorization prompt for what was an issuer outage or a proxy refusal). A
bare forced refresh (no rejected token) is no evidence against the cached
token: ordinary callers of a failing flight keep the fallback, but the forcing
caller, which asked for a new token, receives the failure.

The 401 path passes the token used by that request back to the refresher. A
forced refresh starts only if that token is still cached. If another in-flight
request already replaced it, the newer token is returned without another
issuer call while it is still usable (unexpired, or younger than the max age
for an opaque token); an unusable replacement is refreshed instead. The same
holds when the replacement is the fallback of a flight in progress. The refresh driver is spawned independently of the requesting
task, so cancellation of the request that first observed 401 neither poisons
the state nor strands waiters.

`OAuthRefresher::install(token)` puts a token the consumer obtained outside
the refresh path - the result of a sign-in that satisfied a claims challenge -
into the cache ahead of everything else: waiters on an in-flight refresh get
it, any backoff clears, and an install generation fences the flight already
out, which publishes neither its token nor a backoff when it lands. A
resource can refuse a token that is still unexpired, and only a target 401
evicts one, so a 403 or `$batch` claims challenge would otherwise keep being
answered with the refused token.

A failure with no usable fallback enters an error backoff. Calls during
the quiet interval return the shared typed failure without contacting
the issuer; at the boundary one caller drives the next single-flight
attempt, and any success resets the escalation.

The interval depends on what failed. A transient failure starts at one
second and doubles per consecutive failure to a sixty-second ceiling, so
recovery from a blip costs at most one second of added latency while a
long outage settles at one issuer call per minute per account rather
than one per second. A failure the issuer answered authoritatively - a
401 or 403 from the token endpoint, or an `AuthLost` the source raised
itself - takes the sixty-second interval immediately: re-asking cannot
help, and hammering an IdP that is refusing is how an account gets
throttled or blocked there. Forced refreshes are subject to the same
error backoff (`Backoff::retry_at`); the state, not the caller, decides.
They are not subject to the proactive deferral that follows a fallback
restore (`Fresh::refresh_not_before`): a target 401 is new evidence that
the retained token is dead, so it starts one issuer call, and a failure
then enters the error backoff that paces the rest. Where that call would
cross a proxy that already refused the credential, the proxy latch fails
it locally instead (see "Proxy routing and upgrades").

Note what this does and does not promise. It bounds the issuer call
RATE, not the number of failing requests: every request during the
interval still fails, it just fails locally off the cached error.

`AccessToken` wraps `Zeroizing<String>`; `Debug` redacts the bytes
and surfaces only length + expiry. `AccessToken::from_zeroizing` moves an
existing zeroizing allocation into the wrapper without creating a plain
`String` copy, for protocol convenience constructors that already own secret
storage.

### Proactive-refresh window

- Tokens with an issuer-supplied `expires_at`: refresh 60 s before
  the deadline.
- Tokens without `expires_at` (opaque, no TTL hint): refresh when
  the cached token is older than the refresher's `max_age`. Default
  is `DEFAULT_TOKEN_MAX_AGE` (55 min, leaving a 5 min margin under
  the typical 60 min issuer TTL). Callers configure the value at
  construction via `AccountSpec::token_max_age`;
  `Net::attach_account` reads it and wires it into the per-account
  refresher with `OAuthRefresher::with_max_age`, so production
  callers do not touch the builder directly. The previous behaviour
  treated opaque tokens as fresh indefinitely and waited for a
  server 401; the max-age fallback closes that latency leak.

Every instant the refresher compares is on the **tokio clock**.
`RefreshState::Fresh::refreshed_at` and `refresh_not_before` are
`tokio::time::Instant`, matching `Backoff::retry_at`, and the
issuer-supplied expiry is lifted with `tokio::time::Instant::from_std`
at the point of comparison (`token_expiry`). `AccessToken::expires_at`
stays a published `std::time::Instant` - callers mint tokens from
whatever clock they have, and the two types share a timeline, so
production behavior is identical. The reason for the migration is
testability: with the refresher on `std::time::Instant` a paused-time
test could drive the failure backoff but not the proactive-refresh or
max-age windows, because `tokio::time::advance` moves only the tokio
clock and real time barely moves inside a test. Both windows are now
drivable exactly the way the rate governor and byte bucket already are.

`coordinate(Arc<dyn TokenSource>)` returns a `CoordinatedTokenSource`,
using the default maximum age. `CoordinatedTokenSource::with_max_age` accepts
an explicit age. `AccountNet` stores this admitted type; `AccountSpec` remains
the raw provider input boundary. `as_source()` lets other protocol legs share
that exact cache through existing trait-object APIs. DAV stores the same typed
handle behind its credential-origin gate, independently of any supplied net
handle's bearer source. DAV's hop policy selects this source for net's shared
lookup and refresh engine under the request deadline; account bearer injection
remains disabled.

`TokenSource::is_coordinating()` defaults to false and is true for
`OAuthRefresher` and `StaticTokenSource`. `Net::attach_account` retains these
sources unchanged, so multiple attachments preserve one cache and its update
semantics. For `OAuthRefresher`, its own max-age configuration takes precedence
over `AccountSpec::token_max_age`; raw provider adapters still receive an
attach-time refresher. `StaticTokenSource` is already the live cache for
out-of-band token rotation, and an extra refresher would hide later `set`
updates behind its snapshot.
Do not manually nest refreshers: the outer proactive refresh calls the inner
forced refresh and can perform an unnecessary issuer exchange.

`AccountNet::bearer()` reads this same coordinator for non-HTTP wire paths.
JMAP also retains a coordinating source before attaching, sharing that exact
handle between HTTP and WebSocket authentication; its factory retains it across
reopens. Coordinating sources supplied to Graph and Google are likewise retained
by account attachment.
WebSocket setup has the JMAP timeout, a User-Agent and one rejected-token-aware
401 refresh retry. WebSocket setup shares the owning Net's proxy snapshot and
TLS trust, uses CONNECT when a proxy applies, and refuses redirects. It emits trace context through
one `trace::ExchangeTrace` covering the handshake and its 401 retry.

`TokenSource::snapshot()` returns `Result<auth::TokenSnapshot, Error>` without
refreshing, polling async work, or waiting for a cache lock. The three snapshot
states are `Usable(AccessToken)`, `RefreshRequired`, and `Contended`. Its default
is `RefreshRequired`, preserving existing implementations without assuming that
polling their futures is safe outside a runtime. Blocking SMTP uses this method.
`OAuthRefresher` uses `try_lock` and its existing freshness, max-age and deferred
refresh policy; active backoff retains the typed source error through the same
projection as async lookup. Empty, stale and refreshing states require async
resolution and remain unchanged. `StaticTokenSource` uses `try_read`, exposes
live rotations, and requires async resolution for an expired token; contention
is distinct from expiry. Snapshot support never starts a refresh driver.

### `StaticTokenSource`

In-memory `TokenSource` for callers that hand bifrost already-minted
access tokens and rotate them out-of-band (e.g. an external auth
service pushes a fresh token periodically). Backed by
`Arc<RwLock<AccessToken>>`; `set(AccessToken)` replaces the cached
token under the write lock, `token()` snapshots the current value,
and the trait's `refresh()` is the same as `current()` because there
is no refresh material inside bifrost-net for this shape. The source
remains unwrapped because `current()` reads the live value directly;
rotation means the next call sees the swapped-in token.

## Rate-limit governor (`RateLimitGovernor`)

Buckets are keyed by `(host, QuotaScope)`. `RateLimit::new` selects
`QuotaScope::HostOnly` for host-only compatibility; provider clients use
`with_quota_scope` for
tenant or user quotas. `acquire(host, cost)` remains the empty-scope
compatibility path.

Selection carries the same two components as the key. Each request resolves a
scope before its first wire attempt and again at every redirect hop, since a hop
may land on a different host. `RequestBuilder::quota_scope(scope)` names it
explicitly and wins for every hop of that request; without it the request uses
the scope the account declared for the host. Keying registration by the pair
while selecting by host alone was a half-wired dimension: an account declaring
two scopes on one host registered two buckets, refcounted both, and could only
ever debit one - the other was live and unreachable. `attach_account` builds the
per-host default from the keys that actually REGISTERED (so a rejected
declaration cannot point requests at a bucket that does not exist), takes the
first declaration for each host, and records hosts that carry more than one.
Declaring several scopes on one host is legitimate (Google declares one per API
surface on `www.googleapis.com`), so attach does not warn: an operator would see
noise on every correctly configured attach. Instead `resolve_quota_scope`
`tracing::warn!`s per request when a request reaches such a host WITHOUT an
explicit `quota_scope`, the one case that silently debits the first-declared
bucket, naming `quota_scope` as the way to reach the rest. An account that
talks to one host under two quotas - the Gmail per-project and per-user shape -
must say which per request; the declaration order cannot know.

Scoped admission joins a ticket queue in work-class precedence order (see
"Request priority" below). Only the head may debit, and membership, head
identity, refill and debit are decided in one critical section: an
Interactive arrival can be inserted ahead of a waiting head at any moment,
and a head checked under one lock and debited under another would pop the
newcomer's ticket. Admission wakes its successor, a refund wakes the
head, and cancellation removes its ticket and hands off if necessary.
Each waiter holds its own `Notify`, so every wake is addressed rather
than broadcast.

A ticket names a bucket INSTANCE, not a host: each bucket carries a
`generation`, and `next_waiter_id` restarts at zero for a new one.
Removing the final host registration drops the bucket and wakes every
queued waiter; a waiter whose ticket generation no longer matches the
bucket sitting under its host - or whose ticket is simply no longer in
that queue - completes as unmetered. Host-name matching alone stranded
a woken waiter permanently when another account re-registered the same
host before it resumed, which is ordinary detach/open churn. The
cancellation guard is generation-scoped for the same reason: it must
never evict a recycled ticket id belonging to the replacement bucket.
The head polls refill at no more than 250 ms intervals. Refill
timestamps use `tokio::time::Instant`, so paused-time tests advance
deterministically.

`cost > burst` short-circuits to `Error::CostExceedsBurst` instead
of hanging: the bucket can never fill that high. Configuration bug,
not a runtime condition.

Unregistered hosts are unmetered (no-op `acquire`).

For a previously unregistered host, registration rejects non-finite,
zero, and negative `quota_per_second` values, plus `burst == 0` and
`burst < cost_default`, with a warning and
returns `false`. `Net` records only successful registrations in the
attachment token's host set, so a rejected account cannot later
unregister another account's valid bucket. A duplicate declaration,
even an invalid one, joins the first valid bucket, increments its
attach count, and returns `true`. Invalid quota configuration
therefore cannot panic, spin, park forever, or unbalance teardown.

### Cost defaults

Each `RateLimit::cost_default` is stored on the scoped host bucket at
registration. `RequestBuilder::send_streaming_inner` consults it via
`RateLimitGovernor::cost_default_for_scoped(host, scope)` - against the same
resolved scope the debit will use - when the builder did not call `.cost(n)`
explicitly; the precedence is
`RequestBuilder::cost` > host `cost_default` > 1.

### Duplicate registrations

The first registration of a `(host, quota_scope)` key wins. A subsequent
`register(RateLimit { ... })` for the same key with a different
`quota_per_second`, `burst`, or `cost_default` is **not** silently
dropped: the governor logs a `tracing::warn!` and keeps the
existing bucket. Per-host attach counts are incremented on every
`register` so `detach_account` can decrement symmetrically.

## Concurrency limit (`ConcurrencyLimit`)

The rate-limit governor meters request RATE; `ConcurrencyLimit` bounds admitted
request demand. Its cloneable handle chooses the scope: one account, several
accounts, or selected requests. `AccountSpec::concurrency_limit` contributes a
weight-1 claim to every request. `RequestBuilder::concurrency_limit` ADDS a
weight-1 claim, and `concurrency_claim(limit, weight)` adds weighted demand.
Claims on the same identity are summed with checked arithmetic before any
acquisition; overflow returns local `Error::InvalidRequest`. Zero demand is a
caller bug, debug-asserted and otherwise raised to one. Distinct limits are
acquired in increasing process-unique identity order to avoid lock-order cycles.
Cancellation or deadline expiry drops all claims acquired so far.

Each limit has one mutex protecting capacity, admitted demand, and a waiter
queue in work-class precedence order (see "Request priority" below). Only the
head is considered, deliberately blocking cheap followers behind expensive
heads. A head fits if its demand is within the capacity available to it; an
oversized head can instead run exclusively when admitted demand is zero. At a
limit of two or more, non-Interactive heads see one unit less (the Interactive
reserve), so a non-Interactive claim wider than `limit - 1` runs only on an
idle limit, and while that full-width grant is outstanding an Interactive
request waits for it.
Admitted demand never exceeds capacity except for one exclusive oversized claim
or while previously admitted work drains after a shrink. The exclusive claim is
recorded at its full demand, so growing cannot expose fictitious capacity.
Growing and releasing pump the queue; shrinking revokes nothing and needs no
debt. A zero capacity is raised to one with a warning.

Admission follows queue order, but granted waiters may resume in any order. A granted future
that is neither polled nor dropped reserves capacity. Cancelling a queued future
removes it; cancelling an unpolled grant releases its full demand. Transfer to
an owned guard happens synchronously under the mutex. Wakers are collected
under the mutex and woken or dropped after unlocking.

Claims are taken per wire attempt and held only while the request makes wire
progress. Each pass of the attempt loop decides a known hold and looks up its
credential first, holding nothing, then claims, then takes rate admission,
then dispatches. Every local wait releases the claim before it starts: a
transport backoff (which also refunds the unanswered attempt's rate debit at
once), an absorbed status retry sleep, the 401 refresh, a hold sleep, and the
move to a redirect hop after the 3xx body drains. The next attempt queues
again at its original precedence, behind same-rank waiters already queued.
The provider limits the claims model (JMAP `maxConcurrentRequests`, Graph's
per-mailbox four) count concurrent server work, which an answered and drained
attempt no longer is. The final attempt keeps its claims until the response
body ends. The request's total deadline bounds each admission and expires as
`Timeout { Unsent }`, carrying earlier attempts as evidence. Each re-entry
looks up the credential again: a token whose issuer expiry passed while the
attempt queued for its claim or rate slot sends the pass back once to resolve
it outside admission rather than spending the single 401 recovery; a 401
replacement token is kept until the attempt that sends it dispatches.
`send` releases on return;
`send_streaming` and `download_stream` carry the owned guard collection in the
body stream until it ends, fails or is dropped. Keeping a streamed body open
while awaiting more work on the same limit can deadlock.

## Request priority

The promise: a backfill cannot starve the message a user opens. Account
priority alone cannot keep it, since both are requests on one account, so
every request also carries a `bifrost_types::WorkClass` (`Interactive`,
`Live`, `Backfill`). Its standing is the class applied to the account priority
(`WorkClass::priority`, the same rule the sync engine's lanes use), resolved
once when the request enters admission and kept across retries and redirect
hops. The class is `RequestBuilder::work_class` if set, else the class
installed around the request's first poll, else `Interactive`. The class is
ambient: `WorkClass::scope` installs it for each poll, so it reaches every
request a provider makes inline, but not a `tokio::spawn`; provider push
maintenance tasks scope themselves `Live` at the spawn. The sync engine runs
its calls through `ClassedAccount` (`Live` unless it installs `Backfill` for a
walk admitted as backfill or `Interactive` in a passthrough door).
`AccountNet::priority` starts at `Normal`, the engine's default.

Both queues order the same way, by the rule in `bifrost-net-core`'s
`precedence` module, which `bifrost-imap`'s session pool also uses for its
returned-session queue. Interactive waiters go
ahead of every non-Interactive waiter, FIFO among themselves, and charge
nothing. Non-Interactive waiters are ordered by rank, FIFO within a rank; a
later arrival of strictly better rank passes a waiter, but each waiter can be
passed by non-Interactive arrivals at most `MAX_OVERTAKES` times, after which
it is a barrier. That bounds how long live traffic can hold backfill out of a
shared bucket and lets a weighted head keep the front. The governor has no
token reserve: an Interactive head waits for its own cost to refill.

What is guaranteed: at each limit and bucket, queued Interactive waiters take
precedence over queued non-Interactive ones; at a stable limit of two or more,
non-Interactive grants leave one unit for Interactive work, except while a
full-width non-Interactive grant is outstanding. Not covered: an earlier
weighted Interactive head can hold a later single-unit one behind it; capacity
granted before a shrink is not reclaimed; a claim holds its unit through
rate admission and its whole body; shared credential refresh is single-flight and outside the queues, so an
open can wait on a refresh a backfill request started (it needs that token
regardless, and the wait holds no claim); IMAP mail does not admit through
net at all (its session pool ranks by the same rule; see `reference/imap.md`).

`AccountNet::shared_concurrency_limit(key, limit)` accesses a registry on its
owning `Net`, shared across that Net's accounts, never process-global. Entries
are weak: the same live key returns the same handle, and after every handle and
claim drops the key gets a fresh identity. Dead entries are pruned on insert.
A live entry keeps its existing capacity when a lookup asks for another value,
with a warning naming the key and both capacities; resize only via `set_limit`.

JMAP gates its API POSTs by the session's `maxConcurrentRequests` using one
per-request weight-1 claim and no account claim, so its behavior is unchanged.
Uploads and downloads remain separately scoped per RFC 8620.

## Registry identities

`HoldKey`, `LimitKey` and `QuotaScope` distinguish hold, concurrency and rate
bucket identities. `QuotaScope::HostOnly` explicitly selects the compatibility
bucket. String inputs remain accepted at the public boundaries; an empty quota
string is normalized to `HostOnly`. `namespaced(namespace, components)` encodes
component byte lengths, preventing delimiter collisions without relying on Debug
formatting. Google and Graph mint provider-specific quota and concurrency keys.
Holds retain their provider throttle-budget identity for error attribution.

The registries have different lifetimes: registration tokens own host references
and meter attachment counts, holds survive until expiry, concurrency claims own
permits, and bandwidth grants can outlive retag. Detach does not erase the latter
three domains. Token removal or movement and meter-count changes serialize under
the registration lock, always acquired before the meter lock. A concurrent detach
cannot miss a retagged meter attachment.

## Bandwidth meter

`Net::meter()` returns a clone of its `Arc<BandwidthMeter>`. Pass this handle to
`SyncEngineBuilder::with_bandwidth_meter`, `ImapAccountFactory::with_bandwidth_meter`
and `MeterSinkHandle::from_meter` to observe HTTP and socket traffic together.
The bandwidth admission registry is still shared separately; counters and
admission grants have independent lifetimes.

`BandwidthMeter` holds one `AccountCounters` per account; each
counter wraps a `RateWindow` (10 one-second buckets, ring buffer).
`AccountMeter::observed_bps()` returns total bytes over the
trailing 10 seconds.

Outbound metering records `body.len()` when each attempt is handed to
reqwest. Headers are excluded by design. This is an attempted-payload
estimate, not an on-wire byte counter: reqwest does not expose the
point at which an in-memory body is written, so an `Unsent` DNS/connect
failure can count bytes that never reached the wire. Moving the count
after dispatch would instead miss in-flight failures and cancellation
after a partial write. Inbound metering is per-chunk on every response
body the transport reads, including buffered and streaming successes, terminal
errors, retry drains, 401 recovery, and followed redirects. The cumulative
meter remains account-scoped. Buffered `Response` also exposes request-local
`bytes_in` and `bytes_out`; `StreamingResponse` exposes the outbound total plus
a cloneable `RequestByteCounter` that advances as its body is drained. These do
not sample cumulative counters, so concurrent requests cannot contaminate one
another.

One counter is created before the retry and redirect loop, so error-body drains,
401 recovery, followed redirects, retries and the final success body all
contribute to the same figure. Note the asymmetry the two shapes carry: a
buffered `Response::bytes_in` is FINAL, because `send` drained the body before
returning it, while a `StreamingResponse`'s counter is only as complete as the
caller's draining. A caller that abandons a stream part-way holds a partial
count, and the accessor documents that rather than pretending otherwise.

`Response::bytes_in` exists only on the success path, but the bytes do not:
non-2xx bodies, exhausted retries and repeated 401s are drained, metered and
throttled before they become an `Error`. `RequestBuilder::count_bytes_into`
takes a caller-owned `RequestByteCounter` and makes it the request's counter, so
the caller can read the figure back after an `Err`. That is the counter every
protocol-crate wire funnel records from, because the funnel's callers turn a
failed request into per-item failures and still emit a batch; recording from the
`Response` would report zero for exactly the batches that hit trouble.

Above this, each protocol crate owns a batch-scoped accumulator - `ByteTally` in
bifrost-google, bifrost-graph, and bifrost-jmap, and `DavByteTally` in
bifrost-dav-core for CalDAV and CardDAV - because an engine batch
routinely covers several requests: a list page plus a hydration fan-out, a
`$batch` submission plus its etag preflight, an `Email/set` plus its state
probe and post-`stateMismatch` retry. A metered client handle shares the existing
transport and reports every buffered response into one stream's
accumulator; each emitted batch takes and clears it, so consecutive batches
partition the traffic rather than each restating a running total. Deliberately
NOT a delta across the cumulative account meter: that meter is shared by every
concurrent request on the account, so a delta would attribute another scope's
traffic to this batch.

DAV installs the tally on a cloned `DavDispatch` for each inventory or changes
stream. Every buffered net send uses `count_bytes_into` and records its counter
before DAV decodes or classifies the result. The local redirect walk and 401
refresh therefore contribute all their net sends, including error-body drains,
to the same tally. Each batch calls `take()`. This measures fetched HTTP body
octets, before DAV's lossy UTF-8 conversion and diagnostic truncation, rather
than the length of decoded XML. It excludes HTTP headers and transport framing;
it is not a TCP/TLS wire-byte total.

### Bodies abandoned before they are read are not metered

"Every body the transport reads is metered" is exact, and the word doing
the work is *reads*. Two returns deliberately drop a response body
without reading it, so those bytes appear in no counter and no bandwidth
window:

- `Error::ResponseTooLarge` (`read_capped_response_body`,
  `download_stream`) - the whole point is to stop reading rather than
  buffer gigabytes, so metering them would require doing the thing the
  cap exists to prevent.
- `Error::RangeNotHonored` - the body is usually the full resource the
  caller declined to fetch, and it is rejected before any byte is yielded
  so the caller never assembles a misaligned blob.

Both also mean the connection is likely torn down rather than returned
to the pool, unlike the error drains above, which read the body
precisely so the connection survives. This is an accepted asymmetry, not
a hole: the account meter is a payload-sizing tool, and both shapes are
terminal errors whose bytes the caller never receives. Do not re-file it
as missing coverage.

### OAuth issuer traffic is an explicit exception

Token-endpoint traffic driven by `OAuthRefresher` is not transport traffic owned
by bifrost-net. `TokenSource` is shared by HTTP, IMAP, and SMTP and deliberately
owns arbitrary provider exchange machinery. Bifrost-net therefore cannot count
or cap its wire bytes without replacing that provider abstraction with an
HTTP-specific request model. Issuer traffic is neither metered nor capped;
target API traffic remains fully metered and capped.

`AccountNet` caches its `AccountMeter` at attach or retag time, avoiding
an account-id allocation and meter-map lookup on each request attempt.
Meter registrations are counted per `AccountId`; one detach cannot
remove the live entry of a concurrent reopen. After the final detach,
an already-cached handle retains a frozen counter snapshot while new
lookups return zero.

`MeterSink` trait lets IMAP/SMTP (which bypass this crate's
transport) feed `record_bytes_in` / `record_bytes_out` into the
same meter when the engine wires them. `MeterSinkHandle` is the
account-scoped adapter raw-socket transports compose around a
`MeterSink`: it owns the `AccountId` so the connection-level call
site does not have to thread the id alongside every byte count.
`MeterSinkHandle::from_meter` wraps the process-wide
`BandwidthMeter` directly; the trait-object form
`MeterSinkHandle::new` accepts any `Arc<dyn MeterSink>` for test
doubles. Both the direct HTTP meter and `MeterSink` are lookup-only:
recording against an unknown or detached account is a no-op and never
re-registers it.

### Bandwidth cap

`BandwidthBudget` is a cloneable Arc handle holding one cap and two independent
fixed-slot GCRA schedules, inbound and outbound. `None` means unlimited;
`Some(0)` becomes `Some(1)` with a warning. Every reservation is bounded by the
requested length, one second of the cap and `MAX_OFFER` (256 KiB). Unlimited
offers are also bounded by `MAX_OFFER` and tracked until finished or dropped.

This is a PAYLOAD cap at the protocol plaintext layer: HTTP bodies and stream
bytes above TLS. TLS, HTTP headers and bytes buffered below the adapter are
outside it. It is a smoothing cap, not a wire-rate guarantee. Per direction,
for any window of length T seconds during which the cap c is constant and
finite:

```text
bytes <= c * (T + 1) + A
```

A is every unspent allowance outstanding at the window start: queued, ready or
offered reservations, including earlier-cap grants at their issued size and
outstanding unlimited offers. There is no bound across unlimited intervals.
Each sequential adapter operation holds at most one outstanding admission.
Stream adapters that reserve before a pending read pre-spend that slot: an idle
read can waste capacity but never blocks siblings. HTTP reserves only after it
has a hyper chunk to deliver.

A finite reservation advances the theoretical arrival time by its issued
bytes/cap duration, rounded up to a nanosecond. It is ready when that time is
within one second of now. An issued slot never moves. Dropping before offer, or
finishing a short successful I/O, pulls the tail back only when the reservation
id is still the tail in the current epoch. A non-tail cancellation refunds
nothing; a dropped offered I/O refunds nothing. A finite-to-finite cap change
prices only subsequent reservations; earlier slots keep their times and sizes.
Lifting to unlimited clears the schedules and advances the epoch; imposing a
cap advances it again with empty schedules. Waiters select on their ready time
and a watch of (cap, epoch), discard stale reservations and inspect the current
policy again. Installation and epoch validation use the same mutex. Setting an
unchanged cap is a no-op, including its watch notification. All admission times
use the Tokio clock.

`blocking_admit` is the same admission for blocking `std::io` adapters and
needs no Tokio runtime. The waiter parks on a condvar over the schedule mutex,
which every policy change notifies alongside the watch, until its slot is due;
on each wake it re-reads the epoch under that mutex, discards a stale
reservation and reserves again, then offers as `admit` does. A cap lift wakes
it at once rather than after its obsolete slot. It parks the calling thread, so
async code never calls it, and paused Tokio time does not drive it. Its wait
loop runs over an injected wait in tests, which pins the unlimited-then-recapped
transition the waiter never observes
(`a_blocked_waiter_readmits_after_an_unobserved_unlimited_epoch`); a real thread
pins the condvar wake (`cap_lift_wakes_a_blocked_thread_without_waiting_out_its_slot`).

`MeteredStream<S>` wraps an `AsyncRead + AsyncWrite + Unpin` stream with a
shared budget. Its read and write lanes each retain at most one admission
future or offered reservation across Pending. Inner I/O receives at most the
grant; success finishes with the actual byte count, including zero at EOF or
a zero write. Short success refunds only the current tail. Errors and dropping
an offered operation conservatively retain its charge. Flush and shutdown
pass through. Uncapped admission returns immediately through the budget's
existing fast path, without a timer wait.

The boundary is above S: wrapping TLS meters plaintext, including framing
above the wrapper. The JMAP WebSocket adapter therefore includes frame headers
and the HTTP upgrade exchange, unlike HTTP body admission. Its optional
`with_meter_sink` handle observes actual successful read and write completions;
Pending, errors, flush and shutdown add no observations. `AccountMeter::sink_handle`
adapts an attached account's counters for this path. It installs no peer timeout. Admission precedes
polling inner I/O, so a timer implemented inside S starts after admission;
a caller's timeout around the entire adapter includes admission waiting.

IMAP and SMTP/LMTP deliberately keep their private `WireMetering` adapters in
`crates/imap/src/connection/wire.rs` and
`crates/smtp/src/transport/smtp/client/metering.rs`. They already use
`BandwidthBudget` and `Reservation` for the shared scheduling, bounded offers,
epoch validation, conservative cancellation and tail-only refunds, and report
successful plaintext I/O through `MeterSinkHandle`. Sharing that contract does
not require sharing the byte-stream wrapper.

IMAP admission sits at `WireReader`, above TLS and COMPRESS decoding. At the
COMPRESS transition its read-ahead can contain a plaintext tagged OK followed
by compressed bytes. The last read's reservation completion and observation
wait until parsing identifies the suffix; only the plaintext prefix is finished
and counted, and the suffix is charged after inflation. `MeteredStream` would
finish and count the entire successful read before that parser decision, then
charge the inflated plaintext again. The hermetic
`bandwidth_compress_coalesced_suffix_is_charged_only_as_plaintext` test pins the
budget and both observations. IMAP's cloned state also keeps one cumulative
peer allowance across reader rebuilds and the STARTTLS handshake, spending time
only after admission and also on cancelled I/O. Its connection-local inbound
counter survives upgrades and supplies `DriverTask::bytes_in` for account batch
deltas independently of the optional account sink. An account-wide counter
cannot replace that observation.

SMTP/LMTP share their adapter between the published blocking and Tokio
transports. Blocking `std::io` admission delegates to
`BandwidthBudget::blocking_admit`; the adapter owns no wait loop. The Tokio stream exposes
admission separately so connection code can exclude it from cumulative reply
peer time and per-write timers while including it in absolute setup deadlines.
It retains an offered grant and the original native-tls write length across
Pending and cap retunes. These stream and deadline responsibilities stayed
with the adapter when the blocking wait moved into the budget.

Peer timing alone is composable: ManageSieve already wraps `PeerReadTimeout`
inside `MeteredStream`, excluding admission from its cumulative line or literal
peer allowance. JMAP WebSocket and ManageSieve both install the account sink
on `MeteredStream`; their successful traffic is observed as well as admitted.
Replacing the private IMAP or SMTP adapters therefore addresses no missing
metering guarantee. Such a redesign must preserve the parser, upgrade,
connection-counter, deadline, TLS retry and blocking-I/O boundaries above;
deduplicating wrapper code alone is not its correctness goal.

An engine attachment scopes its synchronous cap setters with a
`BandwidthCapOwner`. The budget orders each owned write with revocation
under the owner's lock. Detach revokes the old owner's writes before the
id can attach again, even if a provider setter has not yet reached the
budget. Direct cap writes outside an engine setter use the budget normally.

`BandwidthRegistry` is an injected Arc-shared AccountId-to-Weak map. Lookup and
insert share one lock. Final budget teardown
removes its own entry only if the pointer still matches, preserving any
replacement. `Net::with_bandwidth_registry` injects it;
`Net::bandwidth_registry` exposes it. `Net::new` creates a fresh private
registry. Both shared TLS variants use one process registry; applications using
those defaults pass `Net::shared_default().bandwidth_registry().clone()` to the
engine and stream factories. `AccountNet` gets its budget at attach, and its cap accessors use that
shared budget. Retag uses the destination id budget for future admission;
outstanding grants remain attributed to the source.

The consumer must wire ONE registry into every Net, the engine and the IMAP
factory. Matching ids in different registries do not coordinate. Stream
transport migration is separate from this HTTP implementation.

All HTTP response paths use one delivery adapter: buffered and streaming
successes, downloads, status diagnostics, redirect drains and pre-retry
discards. It holds the current hyper chunk, lazily admits bounded slices, keeps
its pending admission across polls and rechecks the request deadline before
delivery. Diagnostic drains stop admission at their prefix limit; the remainder
is unpaid. Metering still records fetched chunks before admission.

Each request attempt and body-preserving redirect gets a fresh `UploadBody`, an
`http_body::Body` whose exact remaining size hint preserves Content-Length
framing. It splits Bytes into bounded slices and reserves before yielding.
Cancellation before yield refunds only a current tail; after yield the charge
stays, because this is admission rather than transmission evidence. Retries pay
again. The response-header timer excludes request-body admission waits, while
the absolute request deadline continues to run. Response body inactivity timers
arm only while awaiting hyper, never while awaiting admission. An exhausted
response-header active-time budget expires even when the next dispatch poll
begins upload admission. Admission pauses only unspent time.

`RequestBuilder::without_timeout()` suppresses the account execution budget and
any end-to-end timeout while retaining header and body inactivity bounds. JMAP uses it for long-lived
EventSource responses; ordinary JMAP requests keep the configured timeout.

## Range fetches (`download_stream`)

When a `Range` was requested, the response **MUST** be
`206 Partial Content` with a matching `Content-Range`; `200 OK`
returns `Error::RangeNotHonored` (the server collapsed the range,
so the bytes don't match the request). Bare requests accept
`200 OK` as before.

For a closed request whose end exceeds the resource length, a legal
shortened response is accepted when its end is exactly the known
resource tail. A shorter window before the resource tail remains a
`ContentRangeMismatch`.

### Open-ended `Content-Range` validation

For an open-ended request (`bytes=N-`), the response's
`Content-Range` is validated against the tail of the resource:

- `bytes N-M/T` with known total: `M == T - 1` (the response must
  cover bytes N through the final byte of the resource).
- `bytes N-M/*` with unknown total: any `M >= N` accepted (we
  cannot verify without the total).

The previous open-ended check accepted any `M >= N` even with a
known total, which silently admitted truncated bodies.

### Zero-length and overflowing ranges

- `ByteRange { length: Some(0), .. }` short-circuits in
  `download_stream` to an empty `ByteStream` without touching the
  network or the meter. The encoder also rejects `Some(0)` as
  `Error::RangeNotHonored { kind: LocalInvalid, message:
  "zero-length range" }` so hand-rolled callers see the error path.
- `start + length` overflow is rejected up front by `encode_range`
  with `Error::RangeNotHonored { kind: LocalInvalid, message:
  "range overflow: ..." }` rather than silently emitting
  `bytes=N-u64::MAX`.

## TLS

`native-tls` only. No `rustls` dep anywhere. `NetConfig` accepts a
`Vec<native_tls::Certificate>` for additional root certs and a
`dangerous_accept_invalid_certs` flag for self-signed fixtures.
`NetConfig::with_root_cert(cert)` is a builder helper that pushes
one `native_tls::Certificate` onto `root_certs` and returns `self`
so callers can chain.

These settings belong to the shared reqwest client and therefore cannot vary
per account. They do, however, decide *which* shared client an account attaches
to. `Net::shared_for_tls(accept_invalid_certs)` returns `shared_default()` or
`shared_accepting_invalid_certs()`, each a process-wide `OnceLock`, so sharing
is preserved within each trust class and at most two clients exist - not one per
account.

JMAP's protocol-level `accept_invalid_certs` routes through that selector, so it
governs HTTP as well as the separately built WebSocket transport. The
alternative - accepting the flag and discarding it for HTTP - was tried and is
wrong: a self-signed deployment failed every HTTP request while its WebSocket
succeeded, so the option appeared to work and not, which is worse than either
honoring it or refusing it outright.

This is not new configuration exposure through the protocol-level `Account`
API. `accept_invalid_certs` was already public on the JMAP factory; what changed
is that it now does what it says.

`AccountSpec::follow_redirects` is a `FollowRedirects` enum with two
variants: `Disabled` and `Enabled(RedirectPolicy)`. The default is
`Enabled` with an empty trusted-host allowlist and a ten-hop maximum.
Regardless of the variant, `Net::new` always installs
`reqwest::redirect::Policy::none()` on the underlying HTTP client -
`bifrost-net` owns the redirect loop unconditionally so RFC 7231
section 6.4 method rewriting, the trusted-host allowlist, and
`Authorization`-stripping on cross-host hops happen exactly once
and the same way for every HTTP protocol crate.

### Redirect loop (`redirect.rs`)

Inside `send_streaming_inner` the retry loop classifies every 3xx
response through `classify_redirect`:

- 304 / 305 / 306: `PassThrough`. Status + headers surface to the
  caller; conditional-request flows (`If-None-Match` -> 304,
  Graph's 304 on `$delta`) keep working.
- 301 / 302: rewrite to GET and drop the body when the prior method
  is not safe (POST / PUT / DELETE / PATCH); preserve method + body
  for GET / HEAD / OPTIONS / TRACE, using the same `Method::is_safe()`
  predicate as replay classification (HEAD drops its body).
- 303 See Other: rewrite to GET and drop the body unconditionally.
- 307 / 308: preserve method and body.
- Any followed-redirect status whose `Location` header is **absent**:
  `PassThrough`. A redirect no one can follow is handed back as a
  terminal status the same way a 304 is. This is load-bearing for
  Google Drive resumable uploads: a `308 Resume Incomplete` carries a
  `Range` header and no `Location`, and the cloud chunk loop reads that
  status + `Range` itself. A present-but-malformed `Location` (invalid
  encoding / unresolvable) stays a hard `MalformedRedirect`; only the
  missing header passes through.

A passed-through 3xx hands its BODY up as well as its status and headers,
through the same `into_byte_stream` the redirects-disabled arm uses. The arm
used to drop the response and substitute an empty stream on the reasoning that
304/305/306 carry nothing interesting - which is true of those three and of
Drive's header-only 308, all of which simply yield an empty stream on their
own. It is not true of the fourth shape folded into this arm: a followed status
with no `Location` can carry a real explanatory document, and discarding it made
those bytes invisible to the caller AND to the request-local byte counter, which
counts only what a body reader actually reads. Whether a passed-through body is
interesting is the caller's decision, not the redirect loop's.

`same_origin` - the `keep_auth` / cross-host decision - compares all
three RFC 6454 origin components: scheme, host (case-insensitively, per
RFC 3986 section 3.2.2), and `port_or_known_default`. Scheme was previously
uncompared on the reasoning that the pipeline only issues `https`;
nothing enforced that, and an `https` -> `http` downgrade was
classified cross-origin only because the default ports happen to differ
(443 vs 80), so a downgrade spelled `http://h:443/` would have carried
the bearer onto a cleartext hop.

`RedirectPolicy::cross_origin` selects `CrossOrigin::Any`,
`CrossOrigin::AllowList(HashSet<String>)`, or `CrossOrigin::Forbidden`.
The default is `Any`. An allowlist admits only matching hosts, compared
case-insensitively per RFC 3986 section 3.2.2; an empty allowlist admits no
cross-origin target. A refused hop returns `Error::RedirectRejected`.
`Authorization` headers are stripped on every cross-host hop
regardless of allowlist membership, covering both the
token-source-derived bearer the pipeline injects in `build_reqwest`
and any caller-set `Authorization` header sitting in the request's
`HeaderMap` (JMAP Basic-auth, custom HMAC schemes, etc.). The strip
runs in the redirect loop after `classify_redirect` flags
`keep_auth: false`, so a credential never travels to a host the
original request did not target. The same strip removes every other
caller-supplied credential header the walk does not re-mint - `Cookie` and
`Proxy-Authorization` - so a cookie or proxy credential set for one origin
never follows a redirect to another. It applies with or without a
`HopPolicy`: a policy re-admits `Authorization` per origin, but nothing else.
`max_hops` (default 10) caps the
chain; the pipeline uses a widened counter so even `max_hops = 255`
terminates on hop 256 with `Error::RedirectLoop`. Each redirect hop
resets the retry counter to 0 - hops are fresh logical requests, not
retries.

The admissibility decision for one hop is `RedirectPolicy::admits_hop(prior,
next)`, the single rule `classify_redirect` applies: a same-origin hop
(RFC 6454 scheme + host + port, the `same_origin` comparison above) is
always admitted, and only a hop that leaves the origin consults the
allowlist. A departing URL that is unknown is treated conservatively as
cross-origin.

There was once a second implementation of this rule - a
`RedirectPolicy::reqwest_policy()` builder returning a
`reqwest::redirect::Policy::custom` for callers assembling their own
`reqwest::Client`. It drifted (it checked every hop's target host rather
than only cross-origin ones, so a populated allowlist that omitted the
origin's own host stopped a plain same-host redirect there while the
pipeline followed it), and a reqwest `Policy` could not rewrite methods
or strip headers anyway. It was deleted on 2026-09-04 on the repository
owner's ruling; `admits_hop` is now the only implementation.

DAV uses `RequestBuilder::hop_policy(Arc<dyn HopPolicy>)` on this same walk.
`admit(prior, next)` returns `HopCredential::{None, Header, Bearer}` or a
refusal; the first target uses `prior == None`. Admission runs before credential
lookup, and no caller or previous-hop Authorization survives policy selection.
A Bearer credential names a `CoordinatedTokenSource`; the shared one-shot 401
path refreshes with the exact rejected token and sends the returned token,
bound to that source and cleared on relocation. Admission is rechecked before
each attempt. Protocol hooks are synchronous local policy, never network work.

`MethodRewrite::Http` retains the existing HTTP behavior for all consumers that
do not supply a hop policy. `PreserveAndRefuse303` preserves method and body on
301/302/307/308 and returns 303 as data. DAV selects it because an enterprise
calendar/contact user expects the same query or write after endpoint relocation;
a GET representation cannot fulfill that request. `rewrite_headers` rebases DAV's
MOVE Destination after the new origin is admitted, and `check_target` validates
the complete request before dispatch. The ordinary redirect guard and trust
allowlist still apply. DAV's stricter complete-origin gate is an additional
requirement, never an exception to transport admission.

`origin_key` returns an `Origin`, the canonical scheme/host/effective-port identity used by net's
`same_origin` comparison and DAV's credential gate. Explicit default ports and
host case compare equal; a different port or scheme cannot inherit credentials.
The shared `DEFAULT_MAX_HOPS` is ten: sufficient for enterprise discovery and
proxy relocations while bounding loops. DAV uses one 30-second RequestDeadline
in this walk, including lookup, refresh, admission, retries, redirects and body
reads. An injected AccountNet cannot restart that clock or disable DAV policy.
Standalone DAV `auth_headers` calls remain bounded too.

`Error::HopPolicy` retains a dialect's typed local refusal in the shared attempt
envelope. Account-error conversion preserves earlier acknowledged evidence for
these refusals, and a possible non-replayable commit still requires reconciliation.
This holds for a refusal raised at the top of the next hop's loop iteration,
before its attempt begins: every exit of `send_streaming_inner`, that one
included, passes through the single `AttemptEvidence::finish` boundary, and the
answered 3xx was already recorded in the ledger and attempt list (pinned by
`a_loop_top_hop_refusal_keeps_the_answered_hops_commit_evidence`). `admit` may
run more than once per hop, so a policy must keep it a pure decision.
There is no DAV redirect walker, separate refresh-once loop or RedirectHistory.
DAV's status ladder reads the response's receipt-anchored `retry_after`,
preserving absolute HTTP dates; exhausted rate/retry failures retain the history-aware conversion,
while 501 remains data for MOVE fallback.

### A 401 on a hop the transport disarmed itself

Without a per-hop credential policy, `keep_auth` ANDs monotonically across the
chain (`auth_for_next_hop =
step.keep_auth && auth_for_next_hop`): once a hop leaves the origin the
credential is gone and is never restored, which is the correct security
posture. It also means a chain that comes back - `A -> B -> A`, the CDN
bounce - arrives at its own origin unauthenticated, and the caller-set
`Authorization` header was removed from the `HeaderMap` on the same hop.

A 401 answered on such a hop is therefore not evidence about the
credential: the credential was never presented. The pipeline tracks that
provenance (`auth_self_stripped`, set when the walker removes a
credential the request was actually carrying) and returns
`Error::UnauthenticatedRedirectHop { message, final_response }` instead
of letting the 401 fall through to the terminal-4xx branch. That branch
mints `Error::Status { code: 401 }`, which
`into_account_error_with_throttle_scope` maps to
`Authentication(ReauthorizationRequired)` and thence to terminal
`RecoveryClass::AuthLost` - telling the engine to send the user to a
re-authorization prompt for an account whose token is fine.
`UnauthenticatedRedirectHop` classifies as
`Protocol(ContractViolation)` -> `RecoveryClass::ProviderContractViolation`,
carrying the rejecting hop's status, headers and body as diagnostics. A
401 on a request that really did present its credential is untouched and
still reaches `AuthLost` through the normal one-shot-refresh path.

### A per-request cost does not cross a host boundary

`RequestBuilder::cost(n)` is denominated in the quota units of the host
the caller addressed - Graph counts requests, Gmail counts quota units,
an unregistered host counts whatever it counts. `cost_override_for_hop`
drops the override when a redirect hop changes host (case-insensitively)
so the hop re-resolves the new host's registered `cost_default`, which
is exactly what the no-override path already did per hop. A same-host
hop keeps the override: same bucket, same units. Without this, an
override larger than the new host's `burst` failed the request outright
with `Error::CostExceedsBurst` on a cost the caller never applied to
that host. `quota_scope` is unaffected - an explicit
`RequestBuilder::quota_scope` is a deliberate cross-hop instruction and
still wins for every hop.

`FollowRedirects::Disabled` skips the loop entirely; 3xx surfaces
to the caller exactly as it did before the loop landed. Redirects are
disabled in reqwest for every `Net`; bifrost-net follows them itself because
the reqwest policy cannot rewrite methods, strip headers, or carry a different
trusted-host allowlist for each account sharing the client.

`RequestBuilder::follow_redirects(FollowRedirects)` is the per-request
override of the account's policy (`#[must_use]`, additive; unset uses
`AccountSpec::follow_redirects`). `Disabled` hands every 3xx back to that
one request's caller as a terminal response, status, headers and body,
and sends nothing to the `Location`; `Enabled(policy)` substitutes `policy`
for the account's for that request's walk. The account's own policy is
untouched for every other request. It exists for URLs admitted by a rule
the shared walk cannot apply to a hop, the standing case being an
anonymous provider-minted upload session URL (the Google Drive resumable
session and the Graph OneDrive upload session answer chunk PUTs on one):
a 307 or 308 there must not be walked through the shared redirect logic,
which was never checked for where such a hop can lead or for an http
downgrade, and would replay the chunk body to it.

`Net::new` returns `Error::InvalidRequest` for bad TLS / client
configuration data: corrupt native-tls root cert DER, reqwest
rejection of the re-encoded DER, or client-builder failure. These
route to the account error model as `Request(Malformed)`, not as a
retryable transport setup failure.

`RedirectPolicy::same_origin()` selects `CrossOrigin::Forbidden`, restricting
followed hops to the departing scheme, host and effective port.
`trust_host(host)` selects an allowlist or extends the current allowlist;
calling it after `same_origin()` replaces `Forbidden`. Each builder selects
one policy rather than leaving a hidden host set behind an overriding flag.
JMAP selects `Forbidden` when its trusted-host list is empty and otherwise
builds an allowlist.

`UnexpectedResponse { response: FinalResponse }` lets protocol consumers reject
an otherwise valid passed-through response without fabricating `Status`.
The shared account mapper preserves response diagnostics and classifies it as
`Protocol(ContractViolation)` with `Attempt(Acknowledged)`. Net still returns
passed-through 3xx responses as ordinary response data; consumers opt into this
failure when their protocol requires success.

## Trace context

One `trace::ExchangeTrace` per logical exchange: every wire attempt, the 401
refresh retry and every redirect hop share it. It picks its mode once, when the
exchange starts:

- **Explicit.** The caller set a `traceparent` header. It (with exactly one
  `tracestate` beside it) leaves the ordinary header copy and is forwarded
  intact. A malformed, duplicated or non-`00` explicit value declines
  propagation for the exchange (a `bifrost.net.trace` debug event), never
  repaired or replaced.
- **Recorded.** Set `NetConfig::trace_recorder` to share a
  `trace::TraceRecorder` across accounts on that Net. Without an explicit
  parent header, the recorder receives the bounded method and the optional
  ambient parent's ids and flags. An accepting recorder owns the exchange
  trace id and sampling decision and supplies each attempt span id. A recorder
  that declines leaves the inherited or generated mode in effect.
- **Inherited.** The consumer installed a `bifrost_types::TraceContext` with
  `TraceContext::scope` (ambient per poll, like `WorkClass`). A task handoff
  carries it only if the operation owner captures and reinstalls it. See
  `reference/sync/observability.md`, Spans and metrics, for the engine's handoffs. Forwarded intact,
  `tracestate` included: bifrost exports no span, so it is a non-recording
  intermediary and the server's parent is the consumer's own span.
- **Generated.** Neither: bifrost is the root. One fresh trace id per exchange,
  a fresh span id per wire attempt, flags `00` (nothing of bifrost's is
  exported, so it does not claim sampling).

Installing a context is the consumer's authorization to send it to the
first-hop destination of every bifrost-owned exchange made under it, provider-
issued session URLs and caller URLs given to `AccountNet` included. Whatever
the mode, the pair goes only to the exchange's first-hop origin (scheme, host,
effective port), checked per attempt against the URL actually sent: a redirect
hop to another origin carries neither header, a hop back carries them again.
An orphan `tracestate` is dropped. Only version `00` is understood. The OAuth
issuer traffic of a consumer `TokenSource` is outside this guarantee; the
guarantee covers bifrost-owned wire paths.

The request span records the exchange trace id and mode. The HTTP attempt event
carries `attempt_span_id` when the wire context has a generated or recorded span
id. The `bifrost.net.trace` event for a recorded attempt carries
`recorded_trace_id`, `recorded_span_id` and `wire_context`, so support can tell
which attempt contexts were eligible for injection. The error diagnostic field
`trace_id_from_headers` comes from a provider response.

An accepted exchange and each of its attempts receive one terminal recorder
callback. An attempt starts after local admission and ends at response headers
or a dispatch failure. Redirects off the first origin still produce attempt
recordings. A context with a different trace id or sampling decision, or a span
id matching the exchange or an earlier attempt, emits a bounded debug event and
suppresses both headers for that attempt. The request proceeds with the
recorder's lifecycle intact. Attempts carry the bounded method and zero-based
redirect hop, with retries sharing a hop. Outcomes carry an HTTP status or a
bounded error kind. Dropping an exchange ends any pending attempt before
ending the exchange, both as cancelled. Body transfer after header handoff
uses its own telemetry below.

JMAP's WebSocket upgrade uses the same Net recorder. The exchange starts
with the validated session destination, spans credential lookup and any 401
retry, and ends when the connection is installed or the upgrade fails. Each
HTTP upgrade attempt starts after tunnel and TLS setup. A 401 is an answered
attempt. A 101 with the wrong subprotocol is an answered attempt followed by a
failed exchange. The outer deadline ends any pending attempt and the exchange
as `timeout`.

## Request telemetry

Every exchange runs in an `info` span `bifrost.net.request` (target
`bifrost.net.request`) with fields `method` (standard and DAV methods by name,
else `other`), `class` (work class), `host` (only a host the account declared
in a `RateLimit`: a configured literal, never one expanded from a provider
template that could carry an id), `trace_mode`, `trace_id`, `attempts` (wire
attempts dispatched), `status`, `outcome` (`response`, a typed
`Error::kind_name`, or `cancelled` when the future is dropped). Net knows no
account: the span nests under whatever is current, which in the sync engine is
the account's span. Events: `attempt answered` / `attempt failed in transport`
(debug, per attempt, with `attempt_span_id`), `retrying` (info; `reason`
transport / status / auth_refresh / redirect, `wait_ms`, `wait_source`
retry_after or backoff), `server wait returned to the caller` (info, a wait
over `max_absorbed_wait` or past the deadline), `request failed` (info) /
`request ended` (debug), and `buffered body drained` for `send`. Nothing logs a
path, query, header value, body, `tracestate` or foreign error text.

A body handed to the caller as a stream (`send_streaming`, and the blob
download behind `download_stream_gated`) ends on its own `info` span
`bifrost.net.body` (fields `method`, `trace_id`), made at the handoff as a
child of whatever is current and following from the request span. It does not
hold the request span open, so that span still closes at header handoff, and
it is released at the body's terminal outcome. One debug event `streamed body
ended` records `outcome` exactly once: `complete` on the first observed end of
stream, the error's `kind_name` on the first yielded error, `dropped` when the
caller drops it before either (never polled included). A caller that stops
after the last chunk it wanted without polling the end reads as `dropped`: an
enterprise support engineer must be able to tell a download the user saw to
its end from one abandoned, and only an observed end says the former. A range
refused before handoff and a zero-length range answered locally are not
streamed bodies.

The token refresher (`OAuthRefresher`, in net-core) runs each single-flight
issuer refresh in its own root span `bifrost.net.token_refresh` (target
`bifrost.net.auth`), never a child of the request that started it, since it
serves every waiter. Starting and joining a flight are debug events at the
caller; the flight records `outcome` once: `refreshed`, `failed_kept_token`
(fallback to a still-valid token), `failed`, `failed_terminal` (warn, typed
error kind and consecutive failures).

### Metrics

Behind the optional `metrics` features (net-core's, net's and sync's; net's and
sync's each enable net-core's, and sync's does not enable net's), through the `metrics` facade; a no-op until the
consumer installs a recorder. Labels are bounded; none names an account.

| Name | Kind | Labels | Counted |
|---|---|---|---|
| `bifrost_net_exchanges_total` | counter | method, outcome, status | once per exchange, at header handoff (a streamed body's end is `bifrost_net_streamed_bodies_total`) |
| `bifrost_net_attempts_total` | counter | method, result (status class or `transport_error`) | per wire attempt answered or failed |
| `bifrost_net_retries_total` | counter | reason | per decision to make another attempt (a wait begun, a refresh done, a redirect followed) |
| `bifrost_net_absorbed_wait_seconds` | histogram | source | elapsed time of each wait slept in full |
| `bifrost_net_returned_waits_total` | counter | status | server waits returned to the caller |
| `bifrost_net_buffered_bodies_total` | counter | outcome | `send` body drains |
| `bifrost_net_streamed_bodies_total` | counter | outcome (`complete`, error kind, `dropped`) | once per streamed body handed to the caller, at its terminal outcome |
| `bifrost_net_token_refreshes_total` | counter | outcome | once per issuer refresh flight |

## Error model

`Error` is `#[non_exhaustive]` and `thiserror`-derived. Notable
variants:

- `AttemptHistory { source, evidence }` - terminal
  stage failure together with earlier wire outcomes. The complete error feeds
  classification; `terminal()` is a diagnostic view of the failing stage.
  `evidence.attempts()` may be empty: an unreplayable request whose only attempt ended in
  a transport failure past `Unsent` or an ambiguous retryable status is
  wrapped with a `MayHaveCommitted` ledger verdict, which translation turns into an
  `idempotency_override(false)` narrowing.
- `LocalHold { key, held, evidence }` - registry gate
  refusal with the same accumulated transmission evidence.
- `Network { message, transmission_state, source }` - transport-level
  failures (DNS, TCP reset, generic transport). `transmission_state`
  is `Unsent`, `InFlight`, or `Acknowledged`; acknowledged network
  body failures convert to `Protocol(PartialResponse)`, never
  `Transport(_)`.
- `Timeout { transmission_state }` - per-request deadline, with the
  same transmission-state evidence.
- `Tls { message, transmission_state }` - TLS handshake or certificate
  validation failure. Handshake failures are `Unsent`; synthetic
  acknowledged TLS values are defensively converted as partial
  responses.
- `Status { code, body, headers }` - terminal non-retryable HTTP
  status. `body` is capped at 4 KB via `cap_status_body` with a
  truncation marker.
- `RetryBudgetExhausted { final_response, retry_after_history, stop_reason }` -
  retrying stopped because the attempt budget was spent or the request's
  replay policy forbids another attempt (the latter can happen with budget
  left). `final_response` preserves the last status, headers, and capped body
  when a response was received.
- `RateLimited { final_response }` - 429 stopped by the retry
  budget or the overall deadline. The preserved response carries the hint
  in `final_response.retry_after`.
- `AuthLost { transmission_state, final_response, claims }` - irrecoverable
  token failure. Local token-source loss has no final response;
  repeated target 401 after forced refresh preserves the 401 status,
  headers, and capped body with `transmission_state:
  Some(Acknowledged)`. `claims` is the claims challenge an earlier 401 of
  the same hop made; the projection prefers the final response's own
  challenge (see the 401 row of the request loop). Token-endpoint 401/403 during refresh also
  preserves its response evidence, but leaves `transmission_state`
  unset because it is not evidence for the target request.
- `RefreshFailed { retry_after, source: Arc<Error> }` - transient
  refresh failure preserving the original. OAuth `Retry-After`
  hints are stored losslessly on the wrapper for account-error conversion.
- `ResponseTooLarge { limit }` - a buffered body exceeded
  `AccountSpec::max_buffered_response`. Maps to
  `Protocol(ContractViolation)`, not a transport class: the server
  answered, and the same answer comes back on a retry.
- `Cancelled` - request cancelled before completion. Produced by
  `wait_for_refresh` as the preserved `RefreshFailed` source when the
  single-flight refresh driver drops its sender without answering.
- `CostExceedsBurst { cost, burst }` - rate-limit configuration
  bug.
- `EncodeBody { message, source }` - `RequestBuilder::json`
  serialization failure; surfaced lazily on the next `send`.
- `InvalidHeader { message, source }` - `RequestBuilder::header`
  rejected the header name or value; deferred to `send` the same
  way `EncodeBody` is, so the fluent setter stays chainable.
- `InvalidRequest { field, detail }` - pre-wire local request or
  client configuration failure.
- `RangeNotHonored { kind, message }` - local invalid range input or
  a response that did not honor the requested range.
- `RedirectRejected { message }` - 3xx target host fell outside
  the configured `RedirectPolicy::cross_origin` admission policy.
- `MalformedRedirect { kind, message }` - acknowledged 3xx response
  with a present-but-broken `Location` (non-UTF-8 or unresolvable). A
  *missing* `Location` is not an error: it passes through (see the
  redirect loop above).
- `RedirectLoop { hops }` - redirect chain exceeded
  `RedirectPolicy::max_hops`.

`Status`/`Response` carry `reqwest::StatusCode` and `HeaderMap`
straight through. Documented coupling cost; acceptable for v1.

`account_error.rs` exposes:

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

`operation` is required so in-flight non-idempotent failures cannot
fall through the central recovery mapper as retry-safe. The
conversion attaches `Cause::Attempt` when target-attempt evidence
exists, preserves status, header names/counts and captured body byte counts from
`Status`, `RateLimited`, and status-backed `RetryBudgetExhausted`,
and leaves provider JSON interpretation to JMAP, Gmail, and Graph. The
policy argument carries status overrides, resource hints, throttle scope and
an optional throttle budget through net's generic status, attempt-history and
local-hold mappings. `Option<ThrottleScope>` is accepted for callers needing
only the common status table. Graph, Google, JMAP and DAV funnels pass their
documented scope explicitly. `None` leaves throttle scope unset; net does not
infer policy from the provider or protocol. `parse_retry_after_hint` is the
shared parser for both transport waits and structured error evidence, applied
once at response receipt.

### Shared HTTP status classification

`http_status::classify_status(code, scope, retry_hint, &StatusPolicy)` owns the
HTTP table for net, DAV, Graph, Google and JMAP problem details. It returns a
`PrimaryCause`, whose `kind()` projection supplies the classification. Typed provider body signals take
precedence; provider fallback policies declare only exceptions and resource
hints. An enterprise user expects the same refusal to recover the same way
whether it arrives as JSON, problem details or a proxy's plain body.

The common table maps 400/422 to `Request(Malformed)` with a malformed
request cause, 413 to `Request(PayloadTooLarge)` with a payload-too-large cause,
401 to reauthorization, 403 to permission denied, 404 to
`NotFound` when context names a resource (otherwise a status-bearing server
error), 409/412 to a state conflict, and 410 to cursor invalid only when the
policy names a `cursor_recovery_target` (otherwise a status-bearing server
error). 408/502/503/504 are unavailable, 429 is rate limited, and 507 is quota
exhausted. Other statuses, including unlisted 4xx, 500 and unknown 5xx, use
`PrimaryCause::Server(ServerCause::Error { status: Some(code) })`, retaining
net's `Server(Error { status })` classification; shared recovery still retries HTTP
5xx server errors. Failed preconditions refresh state. An enterprise user with
an oversized attachment expects a terminal size refusal (`ProviderRefused`), so
413 neither reports a client bug nor throttles the account. Neither decision
depends on the body format. Provider-typed transient failures still override
the fallback.

DAV declares 423 as a conflict and supplies its dialect's resource. Graph
declares 400 as cursor invalid. Google declares history-endpoint 400/404/410 as
cursor invalid and supplies its resource hint. JMAP overrides only its typed
problem types.

Cursor invalidation reads `StatusPolicy::cursor_recovery_target`, never the
diagnostic `scope` argument. The target is the cursor the request presented,
set only by the producer that knows it: Graph on a delta-walk request, Google
on `history.list` (always `CursorScope::Account`), JMAP on a `sinceState` or
anchored request. A request filed under `ErrorScope::Cursor` only for support,
such as a profile probe or a full scan, has no target, so the `CursorInvalid`
override is inert and a 410 stays a server error: an enterprise user expects
an unrelated refusal to leave sync progress alone.

`HttpErrorPolicy::apply_throttle` refines the primary cause's typed `Throttle`
payload with provider scope and an optional budget, including classifications
refined by typed provider signals. There is no parallel throttle boolean. DAV dispatch does not restamp net errors; Graph
passes its mailbox budget into net instead of rebuilding the returned error
to add that budget. Non-throttle classifications carry neither annotation.

`account_error::into_account_error_with_terminal` accepts a provider
classification for the final failure in a logical request. Net translates
earlier failures and keeps the attempt ledger authoritative for reconciliation.

## Status-line helpers

`status_line::status_line_code(&str) -> Option<u16>` and
`status_line_is_success(&str) -> bool` parse an HTTP status line
(`HTTP-version SP status-code SP reason-phrase`, RFC 9112). They live
here rather than in a DAV crate because that grammar is HTTP's, not
WebDAV's; DAV merely carries status lines as element text.

Both DAV clients need them: RFC 4918 puts an HTTP status line inside
each `<D:propstat>`'s `<D:status>`, so a 207 Multi-Status body is only
meaningful once each is read. They were previously spelled out once per
crate, and the drift that produced is the reason for consolidating (see
dav-F5).

Two behaviours worth not regressing:

- The code is the first token in the protocol-less form (`200 OK`), or
  the token immediately after an `HTTP/` version. It must be in RFC
  9110's `100..=599` range, and the parser never scans later prose for
  a number. An invalid status position lands in the unreadable bucket
  that `status_line_is_success` fails closed on.
- A line with no parseable code is NOT success. An unreadable status is
  not evidence the property was returned, so treating it as success
  commits a value the server may have refused. This is the one place
  the two DAV crates had silently diverged: carddav failed closed here,
  caldav mapped unparseable to `None`, which its
  `propstat_success.unwrap_or(true)` then read as success. An ABSENT
  status remains success (RFC 4918 s14.22 requires one, so a server
  omitting it is describing a success) - only the present-but-unreadable
  case changed.

## URL helpers

`url::encode_path_component(value)` and
`url::encode_query_value(value)` share the RFC 3986 component escape
set: unreserved characters survive and every other ASCII character
plus all controls is escaped. The path form additionally
double-escapes a complete `.` or `..` component so the WHATWG parser
cannot resolve it as navigation while parsing the assembled URL. The
query form leaves those values literal because dots have no structural
meaning there. The HTTP protocol crates name the grammar at every call
site, preventing path hardening from corrupting search and filter
values. The double-escape is safety over addressability, not free: a
server percent-decodes once, so it receives the literal bytes `%2E` -
a provider id that is literally `.` or `..` is permanently
unaddressable through this encoder, and no correct spelling exists
under WHATWG parsing (single-escaped `%2E` still resolves as
navigation).

DAV collection ancestry and RFC 6764 discovery helpers live in
`bifrost_dav_core::url`, together with their tests.

## File map

```
crates/net/src/
  lib.rs          // re-exports, including every bifrost-net-core module;
                  // AccountFuture/AccountId/Priority/ByteRange from
                  // bifrost-types
  config.rs       // process-wide NetConfig + with_root_cert
  net.rs          // Net + AccountNet; shared_default; attach/detach;
                  // download_stream
  exchange.rs     // Hop transitions + public absolute RequestDeadline\n  request.rs      // RequestBuilder + Response/StreamingResponse;
                  // Dispatch seam, retry loop, redirect walk
  redirect.rs     // FollowRedirects + RedirectPolicy + classify_redirect
                  // (RFC 7231 section 6.4 method rewriting, trusted-host
                  //  allowlist, Authorization stripping)
  hold.rs         // retained shared hold registry (values in net-core)
  retry.rs        // RetryPolicy
  rate.rs         // RateLimitGovernor + HostBucket
  status_line.rs  // HTTP status-line parsing shared by the DAV crates
  test_support.rs // scripted wire dispatcher (feature "test-support")
  upload.rs       // exact-sized outbound Body + admission-aware header clock
  trace.rs        // per-exchange W3C trace context (ExchangeTrace)
  telemetry.rs    // bifrost.net.request span, attempt events, metrics
  url.rs          // distinct path-component and query-value encoders

crates/net-core/src/
  lib.rs          // re-exports
  account_error.rs // context-aware conversion to bifrost-types AccountError
  attempt.rs      // AttemptLedger + RequestEvidence + CommitEvidence
  auth.rs         // TokenSource + OAuthRefresher state machine +
                  // StaticTokenSource + CoordinatedTokenSource
  bandwidth.rs    // BandwidthMeter + AccountMeter + MeterSink +
                  // MeterSinkHandle
  budget.rs       // BandwidthBudget + BandwidthRegistry (+ shared()) +
                  // Reservation
  credentials.rs  // Credentials + TlsMode + TlsService
  error.rs        // Error + FinalResponse + cap_status_body
  hold.rs         // HoldDeadline + HoldKind + Held
  http_status.rs  // StatusPolicy + classify_status
  metered_stream.rs // MeteredStream byte-stream admission
  retry_after.rs  // Retry-After parsing anchored at receipt
```

## Redirect predicate contract

`RedirectPolicy::allows_host` is a cross-host filter, not a complete redirect
predicate. With `CrossOrigin::Forbidden`, it returns false for every host, including
the departing host, because a host alone cannot establish matching scheme and
effective port. Call `RedirectPolicy::admits_hop(prior, next)` for the same
origin-aware decision the request pipeline uses. A known same-origin hop is
admitted before applying the cross-host filter; an unknown departing URL is
handled conservatively as cross-origin.

## Proxy routing and upgrades

Net snapshots hyper-util's system/environment proxy matcher when constructed.
`NetConfig::proxy` optionally supplies `proxy::ProxyConfig` with HTTP and HTTPS
proxy URLs and a NO_PROXY bypass list. An empty explicit config selects direct
connections. Reqwest's implicit proxy discovery is disabled; a custom proxy
uses this same snapshot, including Basic credentials. Environment changes after
construction do not alter routing.

Start explicit routing from `ProxyConfig::new()` and assign the supported
fields:

```rust
let mut proxy = bifrost_net::proxy::ProxyConfig::new();
proxy.https = "http://proxy.example:8080".into();
proxy.no_proxy = "localhost,internal.example".into();
let mut config = bifrost_net::NetConfig::new();
config.proxy = Some(proxy);
```

`AccountNet::connect_tunnel` opens a raw stream for a WebSocket upgrade or a
caller-managed HTTP(S) session. It maps ws/wss to HTTP/HTTPS routing and either
opens TCP directly (through the Net's dispatch seam, so a scripted Net never
dials) or establishes HTTP CONNECT through the selected HTTP(S)
proxy. It does not send an origin request or perform origin TLS. Proxy TLS and
`upgrade_tls_connector` use the owning Net's roots and certificate policy.
CONNECT sends proxy credentials only, caps response headers at 16 KiB, accepts
informational responses before a successful final response, and leaves tunnel
bytes unread. TLS failures to an HTTPS proxy, HTTP 407, and other non-2xx CONNECT
responses carry a `proxy::TunnelError` source inside the returned `io::Error`;
callers can inspect it with
`error.get_ref().and_then(|source| source.downcast_ref::<proxy::TunnelError>())`,
and classify it with `TunnelError::primary_cause`, which owns the exhaustive
mapping (407 -> `Transport(ProxyAuthentication)`, proxy TLS ->
`Transport(Tls)`, other refusals -> `Server(Error { status })`).

Ordinary requests tunnel an HTTPS origin through reqwest, which uses
hyper-util's `Tunnel`. A CONNECT 407 there becomes `Error::ProxyAuthentication`:
hyper-util's tunnel error type is private, so `send_error_to_error` recognises
it by the `Display` of the direct source of hyper-util's typed connect error,
pinned by a test that drives the real `Tunnel` through a reqwest connector
layer. It is never replayed by the retry loop (a retry re-sends the rejected
proxy password), records an `Unsent` attempt, and translates to the terminal
`Transport(ProxyAuthentication)` with status 407. Other CONNECT refusals carry
no status through hyper-util and stay `Network { Unsent }`.

A 407 answering a plain-http request that this Net sent in absolute form to an
HTTP(S) forward proxy is `Error::ProxyAuthenticationResponse`. It is caught as
soon as the response arrives, before the 401, retry-status and
`statuses_as_data` handling, so neither a configured retry status nor DAV's
4xx-as-data pass-through replays or swallows it, and its body is not read. It
translates to the same terminal `Transport(ProxyAuthentication)` with status
407, but it is a response, not a refusal before dispatch: a proxy chain can
relay a 407 after forwarding, so the attempt is recorded as answered, no
`Attempt` cause is fabricated, and a non-replayable write reclassifies to a
`Protocol(PartialResponse)` with readback guidance and `CheckProxySettings`
remediation. The proxy cause participates in classification for that error.
Earlier attempt causes are retained as diagnostic history.
A 407 on a direct route, or inside an HTTPS tunnel, has no proxy behind it on
this Net and stays `Status`.

**The proxy latch.** A CONNECT 407 (reqwest's tunnel or `connect_tunnel`)
latches the refused proxy and credential on this Net's routing snapshot. No
later request or upgrade through that proxy with that credential is dialed:
each fails locally, before rate admission and token lookup and again at
dispatch, with the same `Error::ProxyAuthentication` (recorded `Unsent`). An
enterprise user whose proxy rejects their directory password expects the
proxy-settings problem surfaced once, not every automatic caller sharing the
Net - orphan teardown retries, push registration reruns, account reopen, the
OAuth refresher, several coordinators - re-sending the password into a
lockout. Bypassed routes and other proxies or credentials are unaffected.
Limits, by design:

- Only a credentialed route latches: with no proxy password there is nothing
  to lock out, and per-destination 407 policies exist. A caller's own
  `Proxy-Authorization` on a forward-proxied request replaces the Net's
  credential, so that request neither latches nor is held; on CONNECT the
  configured credential is always sent and the header changes nothing.
- A forward-proxy 407 stops the current request without latching. A downstream
  proxy can refuse one destination after the first hop accepts this Net's
  credential. Latching would also block healthy destinations that share the
  credential, so a later automatic caller can still send it.
- Requests already in flight when the first refusal arrives still complete
  against the proxy; the latch holds every later admission.
- The latch lives as long as the Net. A Net built with new proxy settings
  starts unlatched; `Net::clear_proxy_rejections` is the user-act door for a
  retry with the same settings. A refusal from a request admitted before the
  clear does not relatch; each route still refused costs one more admitted
  round before it latches again.
- It protects only callers that reuse the Net. A token source that builds a
  fresh Net per issuer call, or a reopen that builds a new Net, gets no
  protection from it.
- Parked work resumes through the engine on reattach. On the same user retry,
  clear the issuer transport's latch, then await
  `OAuthRefresher::clear_proxy_rejection` on any reused issuer refresher before
  reattaching. Enterprise users expect that retry to reach the issuer as soon
  as the proxy problem is resolved.

The OAuth refresher paces a proxy-refused refresh at the terminal interval for
both its fallback deferral and its backoff. Its reset clears either cached
proxy refusal while preserving a usable fallback token, unrelated issuer
failures, and in-flight single-flight coordination.

Connection setup uses Net's connect timeout; JMAP also bounds the complete
upgrade with its own timeout.

Only HTTP and HTTPS proxies are supported for upgrade tunnels. The system proxy
matcher can select SOCKS URLs from environment settings such as `ALL_PROXY`,
but `connect_tunnel` fails closed on SOCKS rather than connecting directly.
Origin TLS and upgrade framing remain the caller's responsibility. JMAP reaches
these APIs through its actual ReqwestTransport AccountNet, so an injected Net
determines both HTTP and WebSocket routing and TLS trust.

## Request state representations

Request timeout overrides use explicit inherit, unbounded and bounded states.
Ranged-download validation consumes the original `ByteRange`, rather than
parsing the generated request header. Account priority stores `Priority`
directly, without an integer decoding fallback.

## Logical-request attempt ledger

`AttemptLedger` records ordered `AttemptOutcome::Response(StatusCode)` and
`AttemptOutcome::Transport(TransmissionState)` observations. Its sticky verdict
is `CommitEvidence::{Unsent, Acknowledged, MayHaveCommitted}`. The send loop feeds
it with each attempt's resolved replay policy, including across method rewrites.
DAV runs on this same send loop and ledger. Its credential admission, method,
header and target policies are hooks; no second walker or ledger restates the
exchange. Earlier DAV redirect evidence survives in the shared AttemptHistory.

`is_proven_refusal` is the shared predicate: 401, 429, 405 and 501 prove refusal.
503 does not: a gateway can return it after an upstream write committed.
`Error::proves_refusal` applies it to a finished error, for a caller deciding
whether a non-replayable write may have landed: true only when the target's
answered status passes the predicate and no earlier attempt carries a
`MayHaveCommitted` verdict. A forward proxy's 407, an `AuthLost` with no
target attempt (the response came from the token issuer), and every
status-less failure are false.
An enterprise mail user must never get a duplicate write from a blind retry of
possibly committed work, and must get a retry when work provably did not happen.
Replayable attempts do not turn a later unsent failure into a partial response;
the terminal retry classification remains intact. Non-replayable uncertainty
survives later local, credential and unsent failures and requires reconciliation.
A direct terminal status remains a complete answer with its normal classification.

`AttemptHistory` and `LocalHold` carry `RequestEvidence`, whose private ledger
and diagnostic history are exposed through `ledger()`, `verdict()` and
`attempts()`. Construction flattens nested historical envelopes, and redaction
preserves the ledger. The send loop transfers its ledger without recording the
terminal response twice. Account-error translation consumes this ledger;
translated diagnostic cause chains do not decide replay safety.
`RequestEvidence::new` admits synthetic history with a typed commit verdict and
never weakens evidence discovered in that history. The internal supplied-ledger
constructor retains that same strongest-verdict invariant.

`RetryStopReason::{AttemptBudget, ReplayForbidden}` distinguishes exhausted
attempts from replay-policy refusal; replay refusal wins when both apply.
`RateLimited.final_response.retry_after`, `RetryBudgetExhausted.retry_after_history` and
`RefreshFailed.retry_after` all store `RetryHint`. The transport caps only the
wait it performs, preserving uncapped server advice for consumers. Terminal retry
advice comes only from the final response; historical hints remain diagnostics.
`HoldKind` deliberately remains a restricted rate/quota classification because
generic unavailable/server errors cannot create timed holds. Its `server_kind`
and `server_cause` projections own conversion into the shared error model.

Graph selects its separately configured Outlook token source through `HopPolicy`
for EWS and Autodiscover, retaining the account transport's accounting, request
deadline and shared 401-refresh engine. `TokenSource` represents one credential
audience; protocol admission selects the source before lookup. A multi-audience
consumer does not need to change the `TokenSource::current()` contract.

`token_source_account_error` is the one classifier for a failed local token
lookup (`TokenSource::current` or `snapshot`). IMAP, ManageSieve and SMTP all
route through it, stamping only protocol and operation: the lookup has no
provider, mailbox or transaction scope, and the caller's error context adds
those afterwards. Net's typed projection keeps a token endpoint outage on retry
and real credential loss on reauthorization.

## Shared walk and upload admission

`pagination::check_next` is the pure admission policy used by Graph's PageWalk
and Google's history, inventory, address-book and calendar-list walks. It takes
the caller's seen set, completed-page count, budget and optional continuation.
A missing continuation completes normally. A repeat wins over budget exhaustion:
a proven provider cycle is a stronger diagnosis than a local size limit, which
can also stop an honestly large collection. The caller translates the typed
refusal and retains its suspended stream state and request ordering.

`resumable::UploadDriver` centralizes bounded chunk windows, attempt admission,
Content-Range encoding and final-window detection. `ChunkWindow::resume_with`
accepts a provider decoder and error translator; `admit_resume` also supports
provider parsers that expose a separately tested offset-admission boundary.
Completion responses are refused until the submitted window reaches the total
length, so a premature success cannot silently truncate an uploaded file.
Offsets cannot regress, skip unsent bytes, stall, or acknowledge the whole file
without a completion response. No-progress classification is explicit:
`NoProgress::LocalLimit` for Drive's legal resend response and
`NoProgress::ContractViolation` for OneDrive's advancing-offset promise.
Drive supplies its expected-chunk-count plus eight attempt cap. OneDrive retains
strict progress plus its provider-owned absolute deadline, avoiding a new limit
on legitimate partial chunk acceptance. `is_redirect` distinguishes an allowed
resume status without Location from a redirect; request dispatch must still
disable redirects. Providers own I/O, shutdown, deadlines and durable effect
records. A window's final flag remains readable in the provider's effect record
when an in-flight future is dropped.

## Credential destination admission

`TrustedOrigins` stores `Origin` values, not resource URLs, and mints `AdmittedUrl`
proofs. It rejects userinfo, including empty userinfo discarded by URL parsing.
Cloning copies the set, so DAV discovery cannot widen a sibling protocol leg.
`AccountNet::admitted_request` sends the proof's canonical URL; a proof does
not grant authority over another account's configured origins.
`admit_url` accepts an already parsed target; raw input goes through `admit` so
lexical userinfo is checked before parsing erases it. `AdmittedUrl::as_url`
exposes the admitted parsed target, and `Origin` contains no path, query,
fragment or credential text.

`AccountSpec::trusted_origins` optionally restricts automatic account bearer
injection and caller-supplied Authorization headers. A configured empty set refuses all destinations. The shared request
loop checks it on every authenticated hop before token lookup, including after
retagging. Graph's attachment sets it to the Graph api origin and Google's to
the origins of its four configured bases (Gmail, People, Calendar, Drive);
Graph REST sends its proof through `admitted_request`. `None` leaves admission
to the protocol: DAV carries no account bearer at all (`DavHopPolicy` mints
every credential after its own admission), and JMAP keeps it as described
below. A handle the consumer injects keeps whatever restriction it was given.
`HopPolicy` remains the admission authority for credentials it selects, including
DAV credentials and Graph's separate Outlook audience. Its admission occurs
before lookup; account-wide restrictions do not replace that leg's policy.

Making every request constructor require a proof is not implemented, and a
bare `AdmittedUrl` would not be the right proof: anyone can build a
`TrustedOrigins`, so the proof shows membership in some policy, not authority
over this account's credential. The account set on the handle is the check
that binds. JMAP is the protocol without one, permanently: its credential destinations
are the configured discovery URL and URLs built from the session snapshot each
request holds, whose `apiUrl`, upload, download, event-source and WebSocket
URLs may sit on independent origins and are URL templates whose variables may
fall in the host. No origin set can express that, a set replaced per session
would refuse outstanding requests built on an earlier snapshot, and redirect
trust cannot supply the authority either. JMAP's provenance rule and the
refusal of every account-wide set are in `reference/jmap.md` "Which URLs may
carry the credential". Protocols opt into
account-wide restrictions when their full credential destination set is known.

`TokenSnapshot::contention_account_error(protocol, operation)` classifies only
`Contended` as transient authentication unavailability, without a transport cause
or target-attempt evidence. Other states return `None`. Blocking SMTP uses this
projection: a locally busy cache requires retry rather than reauthorization.

Account policy setters use `Option<bifrost_types::BandwidthCap>`: finite caps
are positive and `None` is unlimited. `AccountNet::set_bandwidth_cap` extracts
the numeric value into the shared budget. The lower-level `BandwidthBudget`
retains its numeric constructor/setter and zero-clamping behavior for transport
admission callers; it cannot introduce zero through the typed account setter.

Registry identities `HoldKey`, `LimitKey` and `QuotaScope` support typed ordering.
`QuotaScope` exposes string access explicitly through `as_str`, without Deref.

## Credential-safe response diagnostics

`FinalResponse` Debug prints status, header names/count and captured body size.
`Error` Debug retains locally generated Network and Tls messages and their
transmission states, but omits other free-form strings and foreign sources.
Credential-URL handling replaces those messages with fixed redaction text.
RefreshFailed Debug omits its foreign source. Status-backed variants retain
the redacted response evidence. Raw headers and capped bodies
remain available to protocol code and error observers for typed interpretation.
They are not safe to log directly.

Generic account diagnostics export no response body text at any consent tier.
Telemetry request_id uses the first valid value from `REQUEST_ID_HEADERS`
(x-request-id, request-id, x-ms-request-id, x-goog-request-id,
x-google-request-id and x-guploader-uploadid, in that order).

`account_error` owns the one id-validation channel in the workspace, and every
provider mapper (generic net, Google, Graph, JMAP) exports correlation ids only
through it: `correlation_id` is the single shape check on a value from a header
or a body field, `correlation_header` applies it to one header,
`request_id_from_headers` and `trace_id_from_headers` apply the shared header
lists, and `traceparent_trace_id` validates a W3C value. `push_header_names`
and `body_size_text` are the shared structural evidence lines that replace
header values and body text. A provider needing another id header extends the
shared list rather than keeping its own.
Telemetry trace_id uses traceparent's trace id, falling back to the portion
before the first slash in a validated x-cloud-trace-context value.
Traceparent must have exactly four lowercase hex fields of lengths 2/32/16/2,
with a version other than ff and nonzero trace and parent ids.
Other correlation values must be 1 to 256 ASCII bytes drawn from alphanumerics
and `-_./;=`, with no whitespace. Case-insensitive substrings authorization,
bearer, basic, password, secret, token, cookie, credential, api-key, api_key and
apikey are rejected. The whole header is validated before extraction; an empty
cloud trace id is rejected. Invalid values are skipped, never trimmed.
These bounded shapes preserve provider escalation ids that enterprise users
need while refusing recognizable echoed credentials. Opaque credentials that
happen to match an id shape cannot be distinguished by shape alone.
All other header values remain omitted. Support retains HTTP status, header
names/counts and captured body byte counts. Body sizes describe the captured
prefix, including any drain/truncation marker, rather than the full wire body.
Typed classification, retry hints and protocol parsing still consume the original
evidence. Arbitrary error pages and extension-header payloads cannot be scrubbed
reliably; enterprise users expect support consent to protect credentials too.
OAuth refresh diagnostics likewise retain typed causes and retry hints while
omitting foreign error prose, which may quote a rejected credential.


## Shared credential and stream TLS vocabulary

`credentials::Credentials` owns password plus username, or OAuth identity plus
live `TokenSource`. SMTP, IMAP and submission alias it.
`HttpCredentials` aliases `Credentials<()>` for HTTP Basic or identity-free
HTTP bearer input, shared by both DAV clients and the DAV dispatcher. The default
`Credentials<String>` retains a SASL identity. Debug never formats token sources.
Every password field uses `bifrost_sasl::Secret`, which zeroizes and redacts even
when a caller formats the field independently. Constructors can move existing
zeroizing allocations without extracting a plain String.

Net-core depends on SASL for secret storage; SASL has no net dependency. Token
sources live in net-core, above SASL, so this direction has a publication order
and pulls no transport machinery into SASL. HTTP bearer input intentionally has no SASL identity.
DAV still coordinates its source on attachment, while stream protocols keep
per-connect lookup and their own token error translation.

`credentials::TlsMode` owns Implicit, StartTls and None. Its `port_for(TlsService)`
is the single default-port table for IMAP, SMTP relay, submission, LMTP and
ManageSieve. Service selection preserves plaintext relay 25 versus submission
587, IMAP 993/143, LMTP 24 and ManageSieve 4190. A configured port always wins.
This vocabulary does not replace SMTP's connector parameters or opportunistic
upgrade policy.

Ordinary Error Display omits arbitrary constructor messages and foreign sources, except local Network/Tls text. Generic account translation likewise omits foreign sources and encoding, header, URL and redirect prose; typed categories and transmission evidence remain.

## Account session admission across incarnations

`BandwidthRegistry::session_budget` supplies a separate physical-session
semaphore keyed by account id. Factories sharing a Net registry share that
budget across opens. The first live owner fixes its capacity (at least one);
changing configuration requires every old owner and transport tail to exit.
Weak registry entries do not pin budgets, but owned session permits do.
Callers cancel their own waiters and must never close the shared semaphore.

The IMAP factory acquires capacity before connecting its primed session and
hands the permit to the driver at spawn, before keepalive or authentication.
Failed and cancelled opens therefore retain capacity for any surviving driver
tail. Subsequent pool dials use the same semaphore. Pool close cancels only its
own waiters; it cannot poison the next incarnation's admission. Reconnect
reserves its permit before retiring anything: a spare permit directly, else by
having a live pool retire one parked or returned member, oldest pool first,
so parked sessions in any overlapping incarnation can unblock replacement.
Only one member is claimed and retired; checked-out and push sessions remain
untouched. Admission times out without closing pools, which keep serving if
replacement fails. `reference/imap.md` describes the bounded admission path. Enterprise users expect reconnect to honor the provider's
session limit too.

`BandwidthRegistry::session_state` associates typed protocol coordination state
with the same account id and live semaphore. IMAP stores its admission mutex,
separately locked ordered weak pool list and registration notification there,
allowing distinct factories to reclaim parked sessions from the same budget.
Admission coordination ends at permit handoff, before connect and discovery.
Registration can proceed during another admission's capacity wait and wakes it
to consider the newly available pool. Dropped pool registrations are
pruned on the next open; in-flight reclaim waiters retain only pool internals,
so they cannot pin the registered pool owner. State must not own the semaphore
or an object owning it: entries retain state strongly, and are pruned after the
weak semaphore expires on a later session-budget lookup. IMAP bounds both its
coordination-lock wait and final permit wait by the command timeout, reporting
a retryable Unsent transport timeout when capacity cannot be recovered.

`session_state` returns `SessionStateError` when the supplied semaphore is not
registered for that account in this registry. Refusal leaves coordination state
unchanged; callers translate it at their protocol error boundary.

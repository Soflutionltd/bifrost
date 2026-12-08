# Transport, session and capabilities

This page covers how the crate reaches a JMAP server over HTTP: the one
transport and its doors, session discovery and the derived session state, URL
templates, capability blocks and core limits, the concurrency gates, uploads
and downloads, EventSource, redirects and which URLs may carry the credential.
The WebSocket door is on [push.md](push.md).

## One transport

There is one JMAP transport, `ReqwestTransport` over `bifrost-net`, and
`Client`, `Request`, `Account<C>` and the sync registry are concrete over it.
A consumer chooses the HTTP stack by injecting a `bifrost_net::Net`
(`JmapAccountFactory::with_net`); nothing else is pluggable. Tests script the
wire beneath it (see
[protocol.md](protocol.md#testing-over-a-scripted-wire)).

`ReqwestTransport` uses the pooled HTTP client in `bifrost-net`. Its doors are
`api_request` / `api_request_measured`, `upload`, `download` /
`download_measured`, `download_stream`, `get_session` and `open_sse`. It owns
the credential used by HTTP, SSE and WebSocket: HTTP and SSE share
authorization preparation, and WebSocket reads the transport credential and
keeps its one-shot bearer refresh retry. WebSocket uses the same transport's
credential and Net.

### Transport errors

`TransportError` is crate-owned and `#[non_exhaustive]`, and has the response
body (`Bytes`) for ProblemDetails parsing. Its `TransportCause` is one of two
values, so classification never parses a message:

- `Net`: the bifrost-net error, classified through the shared net mapping. A
  passed-through 3xx carries net `Status` evidence and is classified as a
  terminal HTTP failure.
- `Local`: a `LocalFailure`, set only by dedicated constructors and classified
  `Internal(_)`, which the central mapping never retries.
  `LocalFailure::InvariantViolated` (`TransportError::invariant`) is a state
  impossible by construction, raised before anything was sent (an unsupported
  method, an invalid default header, missing credentials).
  `LocalFailure::LimitExceeded` (`TransportError::limit_exceeded`) is a bound
  this crate imposes on a response the protocol leaves unbounded: the
  EventSource block cap or the blob download ceiling.

There is no `From<reqwest::Error>`; reqwest errors convert at the point of
use.

### Deadlines

The configured total request deadline applies to the API request and the
initial session fetch. Blob uploads and downloads call `without_timeout()`:
upload sizes and bandwidth caps can make a complete transfer take longer than
the JSON request deadline, while bifrost-net still enforces its
response-header and body-inactivity bounds. EventSource uses the same
no-total-deadline policy for its long-lived stream.

## Session discovery

`ClientBuilder::connect` probes the RFC 8620 origin-rooted
`/.well-known/jmap` URL first. If the configured base has a path, only an
origin 404 triggers a second probe below that path. Other origin errors are
kept, and a successful HTTP response is parsed as the origin session; a
malformed body does not trigger the path fallback. The URL that succeeds is
kept for session refresh. Query and fragment components take no part in
discovery.

`Client::with_transport(transport, session, session_url)` is test-only
construction over a pre-built transport and session. The session URL is
required and an empty one is `Error::InvalidUrl`, since a client built without
one could never re-fetch its session.

### Session state and templates

The session and everything derived from it (`apiUrl`, the cached core limits,
and the upload, download and EventSource templates parsed into `URLPart`s)
live together in one `Arc<SessionState>` behind a single lock. RFC 8620
section 2 lets any Session property change, so `refresh_session` republishes
the whole derived set atomically. Readers take one `session_state()` snapshot
and build a whole URL from it, so a refresh cannot splice two sessions into
one request. Concurrent `refresh_session` calls serialize their fetch and
install, so the first fetch cannot finish last and overwrite a later session.
No sync path calls `refresh_session`; a fresh client is what clears staleness
(see [account.md](account.md#session-divergence)).

Every template comes from the server, so one that does not parse (an
unbalanced or unknown template variable) is `Error::MalformedSessionUrl`
naming the session property, not the caller's `InvalidUrl`. `URLPart::parse`
returns a bare description; `SessionState::derive` attaches the property. The
upload template parses against its own variable set
(`blob::UploadParameter`), which admits only `accountId`: an upload has no
blob id, name or type yet.

A template that parses must also be an absolute `http` / `https` URL with a
host. The check runs on a probe expansion (each variable replaced by one
unreserved character), so a level-1 template whose host label is a variable is
never refused; `apiUrl` gets the same check unexpanded. The download template
and `apiUrl` are checked eagerly, because the account uses them throughout.
`uploadUrl` and `eventSourceUrl` failures are only stored: `upload_url()` and
`event_source_url()` return a `Result` and raise `MalformedSessionUrl` at use.
An enterprise Outlook user whose server mis-advertises its upload template
expects mail, contacts and calendars to keep working, so the session opens and
each upload is refused as the provider's contract violation.
`attachment_upload` is advertised only when the derived upload template is
usable. A server whose EventSource template cannot be parsed can still be
opened for sync, which never uses EventSource.

### Template value encoding

Values substituted into upload and download templates use `bifrost_net::url`
path-component or query-value encoding according to their position. Complete
`.` and `..` path values are double-escaped to survive WHATWG normalization;
query dots stay literal. Other values are percent-encoded per RFC 6570
section 3.2.2 simple string expansion: everything outside ALPHA, DIGIT, `-`,
`.`, `_` and `~`. A deny list is not enough: `+` in a query-position `{type}`
would decode server-side as a space, turning `application/ld+json` into
`application/ld json`.

## Core limits

`core/session.rs::CoreLimits` interprets all core limits once per immutable
session, including a cached validation result. `SessionState::derive`
initializes that cache before an installed session configures its transport or
becomes visible, and refresh derives a fresh cache before publishing; existing
requests keep their old snapshot and limits. The cache lives on `Session`, so
bare protocol handles, account validation, upload readers and concurrency
fan-outs share it.

Positive call-count and request-size bounds have three states:
`Unadvertised`, `Invalid` and `Advertised(NonZeroUsize)`; only the advertised
state enforces a bound. Core object limits also validate as positive values,
and `ObjectLimits` has them as `NonZeroUsize` for the account layer. Bare
protocol handles use a one-object batch for an unusable object limit. Upload
size keeps an advertised zero as an empty-only limit, and concurrency zero
selects an explicit serial lane. An omitted upload size imposes no bound on
bare protocol uploads.

The wire `CoreCapabilities` keeps `Option<usize>` to preserve missing fields,
and the cache keeps the absent / malformed / present split. Cached errors stay
data until `sync/error.rs` maps them, so deriving a snapshot cannot turn an
absent core capability into the wrong recovery class. Direct protocol
requests can still use incomplete sessions and enforce only usable
advertisements. What account open requires is in the next section.

## Absent, Malformed and Present capability blocks

`Capabilities` in `session.rs` dispatches on the URI key through
`deserialize_capabilities_map`. `try_cap!` falls back to
`Capabilities::Malformed(value)`, never to `Capabilities::Other`, so a modelled
URI whose object does not parse is never reported as unadvertised. `Other`
means a URI the crate does not model. `try_cap!` first refuses any value that
is not a JSON object: serde's derived struct deserializers also accept a
sequence in field order, so `[]` would read as a fully defaulted Present block
and `["16"]` would feed the core block a limit positionally. RFC 8620 section 2
makes every capability value an object.

`session_cap_accessor!` generates two readers per capability:
`x_capabilities() -> Option<&T>` for callers that only decline to act, and
`x_capability_state() -> CapabilityState<'_, T>` (`Absent` / `Malformed` /
`Present`) for callers that classify. `CoreCapabilityState` is the core
block's alias. `Session::capability_config::<C>()` is a convenience bridge by
serde round trip; it returns `None` for a malformed block before reparsing, so
a permissive config struct cannot turn malformed into present.

To add a capability:

1. Add its struct in `session.rs`.
2. Add a variant to `Capabilities`, with `#[cfg]` if feature-gated.
3. Add a match arm in the deserializer via `try_cap!`.
4. Add the `Capability` impl in `capability.rs` with `type Config`.
5. Add the `session_cap_accessor!` invocation.

How each state is treated depends on whether the account depends on the block:

| Block | Absent | Malformed |
|---|---|---|
| `core`, `mail` (required) | Core: `SyncState(CapabilityChanged)`, `RestartAccount` | `Protocol(ContractViolation)` at `sync::capabilities::validate_session`, refused at open before any probe, naming the URI |
| submission, sieve, quota, blob, calendars, contacts, principals, principals:owner (optional) | Not gated: `primaryAccounts` alone can still enable the family |
| websocket (optional) | Push off: push needs a Present block with `supportsPush` | Push off, with its own warning | Family off, `build` warns per URI via `Session::malformed_capabilities()` |

A malformed required block is not `CapabilityChanged`: nothing about the
session changes on a reopen, so that lane buys an endless reopen loop. Push
warns separately, because a malformed websocket block deriving
`PushCapability::None` silently would be indistinguishable from a server that
never offered push. `urn:ietf:params:jmap:vacationresponse` has no typed block
and no malformed lane: `primaryAccounts` is its whole signal. Where the
optional family is turned off is on
[account.md](account.md#optional-families-at-open).

Account open requires every RFC 8620 section 2 core member:
`maxSizeUpload`, `maxConcurrentUpload`, `maxSizeRequest`,
`maxConcurrentRequests`, `maxCallsInRequest`, `maxObjectsInGet`,
`maxObjectsInSet` and `collationAlgorithms`. A missing member, or a zero
request-size, call-count or object-count limit, is
`Protocol(ContractViolation)`. Zero `maxSizeUpload` permits empty uploads;
zero concurrency limits and an empty `collationAlgorithms` array are valid.

`Client::connect_ws` separates the states too: `Absent` stays
`Error::WebSocketNotConnected` (`Unsupported`), while `Malformed` raises
`Error::MalformedCapability`, a `Protocol(ContractViolation)` naming the URI.
A block whose `url` is not a valid URI, or not `ws` / `wss`, is
`Error::MalformedSessionUrl` naming that `url`, raised before any connection.

## Concurrency gates

`api_request_concurrency` bounds the width of one fan-out, but RFC 8620's
`maxConcurrentRequests` limits the server's view of the account's concurrent
API requests, and a sync engine running inventory, hydration and mutation at
once overlaps several call sites. The HTTP transport therefore holds one
`bifrost_net::ConcurrencyLimit` sized to the session's
`maxConcurrentRequests`: `ReqwestTransport::set_api_concurrency` is called with
every session the client installs (`connect`, `with_transport`,
`refresh_session`), and every `api_request` waits on it. Both the gate and
`api_request_concurrency` read `Session::api_request_concurrency`, which reads
an omitted or zero value as one, so a non-conformant session gets serial API
traffic. An API request is a buffered `send`, so it never holds its slot past
its own return.

Time queued for a slot counts against the request's total timeout, so against
a server advertising a small limit, a few slow calls can make queued requests
expire as `Timeout { Unsent }` without reaching the wire. `Unsent` is the
honest evidence and the recovery mapping replays them. Requests sent over the
WebSocket do not go through `bifrost-net` and are not gated.

Uploads have their own gate. `Session::upload_concurrency` reads
`maxConcurrentUpload`, one when omitted or zero; the client installs it with
each session, and `ReqwestTransport` applies it only to upload requests, shared
across tasks using the client. Downloads have no gate.

Fan-outs read `factory::api_request_concurrency`: the session's
`maxConcurrentRequests` clamped to `[1, 8]`, serial when the core capability
is unreadable. It is the crate's single answer to how wide a fan-out may go;
the open-time foreign probes and `filters_list` downloads both use it.

## Uploads

`Client::upload_to` checks the byte length against `maxSizeUpload` before it
calls the transport. An oversized upload returns `Request(PayloadTooLarge)`
with the advertised and actual sizes. An advertised zero permits only an empty
upload. Attachment uploads check each chunk before copying or growing the
buffer, stop polling at the first overflow, and bound requested buffer
capacity by the advertised maximum; caller-owned chunks and allocator overhead
are outside that bound. Uploads are not metered: the tally is inbound-only,
and an upload's inbound leg is the JSON acknowledgement the API door already
counts.

## Downloads

`download_stream` is the incremental door. `Client::download_stream(blob,
max_bytes)` yields byte chunks and records request-local inbound traffic as
they are polled. It uses net's `send_streaming` with JMAP headers and
authorization, without the total deadline. Both buffered download doors
collect this same path with a 512 MiB blob ceiling, independent of net's 64 MiB
JSON buffer ceiling. Streaming callers supply their own ceiling; the first
chunk past it fails with a local limit error and ends the stream, and earlier
chunks are incomplete data to discard.

Buffered request counts come from `api_request_measured` and
`download_measured`, which report bifrost-net's request-local counter across
retries, redirects and 401 recovery rather than the decoded body length. How
the account facades turn chunks into metered batches is on
[account.md](account.md#byte-accounting).

`BlobRangeSupport` is `No`: `open_blob_range` fails `Unsupported` even when
the handle advertises range support, because the transport has no `Range`
hook, whatever the handle's known size and the requested range.

When `send_streaming` passes through an unsuccessful response, streamed
downloads and EventSource keep its status, headers and bounded body in
`bifrost_net::Error::UnexpectedResponse`, which the shared mapper classifies as
an acknowledged contract violation. These bodies bypass Problem Details
parsing, so they cannot replace that classification. SSE redirect excerpts
probe beyond the shared cap to identify truncation; read failures keep a
separate marker, including when the prefix exactly fills the cap.

## EventSource

`open_sse` opens the RFC 8620 EventSource with `last_event_id` support.
`Client::event_source()` and everything in `event_source/` (a WHATWG-conformant
SSE parser plus stream driver) are crate-internal and built and tested even
though the `sync/` Account does not call them: `eventSourceUrl` is a mandatory
RFC 8620 session property, unlike the RFC 8887 WebSocket extension sync push
uses. Wiring EventSource in as the push fallback is tracked in
[DEFERRED.md](DEFERRED.md). The long-lived response suppresses the total
request deadline while keeping response-header and body-inactivity bounds.

Each `{types}` occurrence expands the same requested list. `None` expands to
`*`; an explicit empty list is rejected, because RFC 8620 requires `*` or a
comma-separated list. Each type name is encoded at its substitution position,
so dot-only path components cannot navigate and reserved characters cannot
add template delimiters.

The stream driver's failure policy is per case:

| Failure | Stream | Reason |
|---|---|---|
| Undecodable `State` payload | Ends | The payload was authoritative; only a reconnect from `lastEventId` replays it |
| Undecodable `calendarAlert`, unknown event name | Continues | Nothing regenerates an alert, and ending would let one payload livelock the push lane |
| Parser error (the 1 MiB `MAX_EVENT_SIZE` cap) | Ends | The discard may have destroyed accumulated `data`, so delivering the next checkpoint could skip a state change |

Every failure is yielded either way. The parser always resynchronizes: every
error site discards to the next blank line and returns to `Init`, and
`discard(..)` keeps `last_event_id`. The cap error is
`TransportError::limit_exceeded`, classified `Internal(LimitExceeded)`: the
cap is this crate's, so the server broke no rule, and a reconnect replaying
the same block trips it again.

An over-cap block is never judged content-free. The verdict is not computable
where the cap trips: an oversized comment or `event:` / `id:` line ahead of a
valid `data:` line looks content-free at the trip point, and `discard(..)`
then consumes that `data:` line too, destroying a state change while reporting
nothing lost.

Flattening is `PushObject::decompose` (`crate::PushBlock`), shared with the
WebSocket lane and described on [push.md](push.md#push-frame-flattening).

## HTTP redirects

`ReqwestTransport` delegates redirects to `bifrost-net` (the JMAP
trusted-host allowlist, five hops). Net strips `Authorization` on every
cross-host hop, injected Basic headers included. With an empty trusted host
list, JMAP selects net's same-origin policy, which rejects a change of scheme,
host or effective port. The bearer path goes through bifrost-net; only Basic
and the WebSocket handshake build a header via async `header_value()`.
The WebSocket handshake refuses redirects.

## Which URLs may carry the credential

The JMAP account handle attaches without `AccountSpec::trusted_origins`.
Credential destinations are established by provenance, not by an origin set:

- Session discovery goes to URLs derived from the consumer-configured factory
  URL (origin-rooted `/.well-known/jmap`, then the path-mounted fallback).
- Every other HTTP door (API, upload, download, EventSource) and the
  WebSocket handshake is handed a URL built from the `SessionState` snapshot
  its caller holds: `apiUrl` verbatim, the others by expanding the session's
  templates, the WebSocket URL from the session's capability. The transport is
  crate-private and no production caller passes a URL from another source.
- Admission is per request snapshot: a request keeps the `SessionState` it
  was built with through a refresh.
- Redirects are a separate authority, owned by net's redirect policy:
  same-origin hops keep the credential, cross-host hops strip
  `Authorization`, and the WebSocket handshake refuses redirects.
- Template variables are encoded with net's component set, which escapes `@`,
  `:`, `/`, `?`, `#` and `%`, so a value cannot inject userinfo, a port or a
  path. Dots are not escaped, so a host-position variable may span labels;
  that is the server's template choice, with values from the same server.

An account-wide origin set would cause one of two failures. A finite set
cannot describe a template whose variable falls in the host, so it would
refuse spec-valid deployments an enterprise user expects to work. A set
replaced on each session install would refuse an outstanding request whose
snapshot names a superseded endpoint. The WebSocket handshake bypasses net's
request pipeline anyway. Revisit this if a feature ever fetches an arbitrary
resource URL (a calendar attachment href, a link in a message) with the
account credential; push subscription URLs and `Blob/copy` are method
payload, not client HTTP destinations.

## Credentials

`JmapCredentials` is Basic or bearer: `bearer(token)` or
`bearer_source(Arc<dyn TokenSource>)`. A bearer source goes through
`account_token_source()` into bifrost-net and is read live per request. Basic
supplies its own `Authorization` header and attaches without a bearer token
source. `JmapCredentials` is `Clone` with a hand-written `Debug` and no
`PartialEq`.

The internal Basic credential is an already encoded `Authorization` value in
the zeroizing `bifrost_net::credentials::Secret`; it does not join net's
username and password container, because decoding and re-encoding a
header-bound value adds no capability and the HTTP and WebSocket consumers
need the encoded form. It is still reusable credential material despite being
base64. `JmapCredentials::Basic.password` is the zeroizing
`bifrost_sasl::Secret`, through bifrost-net's re-export. Bearer sources use
net's shared coordination.

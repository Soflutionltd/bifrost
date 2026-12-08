# Transport construction and account attachment

How a `Net` is built, which shared client an account joins, and how an
`AccountNet` registration is attached, moved and released. Also the module
map, the scripted `Dispatch` seam, and physical-session admission across
account opens. The shared two-tier model is in
[net.md "Two-tier handle"](../net.md#two-tier-handle).

## Module map

The two crates split their modules as follows:

```text
crates/net/src/
  lib.rs           re-exports, including every net-core module
  config.rs        NetConfig + with_root_cert
  net.rs           Net + AccountNet; shared clients; attach/detach;
                   download_stream; connect_tunnel
  exchange.rs      Hop transitions + RequestDeadline
  request.rs       RequestBuilder, responses, Dispatch seam, retry loop,
                   redirect walk
  redirect.rs      FollowRedirects, RedirectPolicy, classify_redirect
  proxy.rs         ProxyConfig, routing snapshot, CONNECT, proxy latch
  hold.rs          shared hold registry (values in net-core)
  concurrency.rs   ConcurrencyLimit
  rate.rs          RateLimitGovernor + HostBucket
  registry_key.rs  HoldKey, LimitKey, QuotaScope
  retry.rs         RetryPolicy
  upload.rs        exact-sized UploadBody + admission-aware header clock
  pagination.rs    check_next walk admission
  resumable.rs     UploadDriver chunk windows
  status_line.rs   HTTP status-line parsing
  url.rs           path-component and query-value encoders
  trace.rs         per-exchange W3C trace context
  telemetry.rs     request span, attempt events, metrics
  test_support.rs  scripted dispatcher (feature test-support)

crates/net-core/src/
  account_error.rs conversion to bifrost-types AccountError
  attempt.rs       AttemptLedger, RequestEvidence, CommitEvidence
  auth.rs          TokenSource, OAuthRefresher, StaticTokenSource,
                   CoordinatedTokenSource
  claims.rs        Bearer insufficient_claims challenge parsing
  bandwidth.rs     BandwidthMeter, AccountMeter, MeterSink(Handle)
  budget.rs        BandwidthBudget, BandwidthRegistry, Reservation
  credentials.rs   Credentials, TlsMode, TlsService
  error.rs         Error, FinalResponse, cap_status_body
  hold.rs          HoldDeadline, HoldKind, Held
  http_status.rs   StatusPolicy + classify_status
  metered_stream.rs MeteredStream
  precedence.rs    work-class queue ordering
  retry_after.rs   Retry-After parsing anchored at receipt
```

## Configuration ownership

`NetConfig` has only client-instance settings: pool sizing, keepalive, the
connection setup timeout, proxy routing, TLS trust and the optional trace
recorder. `AccountSpec` has request behavior:

- response-header and body inactivity timeouts, optional execution budget
- User-Agent and the buffered-body ceiling
- redirect policy, retry policy, rate declarations, concurrency limit
- token source and token max age, trusted origins

Request timeout overrides are stored as explicit inherit, unbounded and
bounded states. Account priority is stored as `Priority`, with no integer
decoding. `AccountSpec::token_source` is optional: `Some` is wrapped in the
single-flight refresher at attach time ([auth.md](auth.md#coordinated-sources));
`None` is an account without bearer authentication, whose requests opt out
with `without_bearer_auth()`. Leaving bearer auth enabled without a token
source fails locally as `InvalidRequest` before dispatch.

`Net::new` returns `Error::InvalidRequest` for bad TLS or client data:
corrupt root cert DER, reqwest rejecting the re-encoded DER, or a
client-builder failure. These map to `Request(Malformed)`, not a retryable
transport setup failure.

## Shared clients and TLS trust

TLS is `native-tls` only; no crate depends on `rustls`. `NetConfig` takes a
`Vec<native_tls::Certificate>` of extra roots (`with_root_cert` pushes one
and returns `self`) and a `dangerous_accept_invalid_certs` flag for
self-signed fixtures. These belong to the shared reqwest client, so they
cannot vary per account; they decide which shared client an account joins.

`Net::shared_default()` is a process-wide `OnceLock<Net>` from
`NetConfig::default()`, the registration target for protocol constructors
that need a `Net` without making the caller thread one through.
`Net::shared_for_tls(accept_invalid_certs)` returns it or
`shared_accepting_invalid_certs()`, so at most two shared clients exist, one
per trust class, and they share governor, meter, bandwidth registry and hold
registry. Applications that need a custom `NetConfig` call `Net::new` and
pass the result to the protocol clients.

JMAP attaches each account to the `Net` supplied through
`JmapAccountFactory::with_net`, or else to `Net::shared_for_tls`. Its
`accept_invalid_certs` therefore governs HTTP as well as its WebSocket
transport. Discarding the flag for HTTP would make a self-signed deployment
fail every HTTP request while its WebSocket succeeded. Google factories use
the shared default. CalDAV and CardDAV attach through `bifrost-dav-core`'s
`DavDispatch` with no token source, because their per-request `HopPolicy`
selects credentials after origin admission ([routing.md](routing.md#hop-policy)).

## Registration and release

Every `attach_account` mints a monotone registration token held by its
`AccountNet`. `AccountNet::detach()` removes that exact registration,
decrements the meter's per-id attach count, and decrements the governor for
only the hosts that attachment registered. `AccountNetInner` runs the same
teardown on `Drop` when the last clone goes. Google and Graph call
`detach()`; JMAP relies on `Drop` when its client and transport are dropped.

Keying on the token is what makes two live handles under one `AccountId`
safe: a stale `Drop` cannot detach the replacement. `detach_registration`
returns before touching meter or governor once its token is absent, so a
`Drop` after `detach()` or after a cross-id `retag` is a no-op.
`Net::detach_account(id)` is the id-only entry point and removes one
registration. Host buckets and meter counters are reclaimed after their
final matching detach.

`AccountNet::bind_account(id)` binds an injected seed once across its clones:
it returns the bound handle for the first engine id and `None` for a
different one. The bound handle keeps the binding if passed on as a seed.

`AccountNet::retag(new_id)` re-mints a handle under an engine-minted id, for
factories whose consumer built the `AccountNet` ahead of time through
`*Client::with_account_net`. Its rules:

- The source token is retired; the host entry moves under `new_id` with a
  fresh token, so an A-to-B-to-A cycle cannot restore a stale A handle's
  teardown authority.
- The meter moves one attach count from the old id to the new one, so a
  retag never inflates the total.
- Token source, retry policy and priority are inherited. Governor refcounts
  are per host and untouched.
- Future admissions use the destination id's bandwidth budget; outstanding
  source grants stay with the source budget, even after the old handle
  drops.
- A same-id retag returns the receiver itself. Two `AccountNetInner` owners
  of one token would let whichever dropped first release what the other
  depends on.
- A cross-id retag whose source token is gone returns an inert handle with
  no registration, so repeating a retag on a stale source cannot hand out
  the live destination token. Its detach and `Drop` do nothing.

Token removal or movement and meter-count changes serialize under the
registration lock, always taken before the meter lock, so a concurrent
detach cannot miss a retagged meter attachment. `AccountNet` caches its
`AccountMeter` at attach or retag; after the final detach a cached handle
keeps a frozen counter snapshot while new lookups return zero.

## Dispatch seam and test support

The request loop sends through a crate-private `Dispatch` trait. Production
delegates to reqwest; tests install a scripted dispatcher that takes real
reqwest request builders and returns in-process responses or typed transport
errors. That covers retry, authentication, redirect, range, metering and
cancellation without sockets. `Dispatch::dial` owns the raw TCP dial beneath
`connect_tunnel` (the origin when routed directly, the proxy otherwise). It
is a required method, so a double that replaces `send` cannot inherit a path
to a socket. `ScriptedDispatch` records each dial and consumes the next
stream staged with `push_upgrade_stream`; an empty queue returns
`ConnectionRefused`.

The `test-support` feature publishes the double as
`bifrost_net::test_support`: `Canned` (one wire outcome: a buffered or
streamed response, a body that fails or stalls, a transport error, or no
answer), `ScriptedDispatch`, the `canned`, `canned_owned` and
`canned_with_headers` constructors, and the `scripted_net` and
`scripted_account` builders. Consumers enable it as a dev-dependency. The
trait stays private because its signature is in reqwest types, and keeping
reqwest out of the public API is why `RequestBuilder` exists.

Account crates cannot construct a `Response`, so without this double each
grew its own above `AccountNet` and re-derived the status contract, where a
mis-derivation hides live defects. Scripting at the wire puts the production
retry budget, `Retry-After` handling, rate permit, redirect walk and meter
between script and assertion. Two facts a script author must know, pinned in
`tests/test_support_seam.rs`:

- By default every 4xx and 5xx becomes `Err`; a 2xx or passed-through 3xx is
  `Ok(Response)`. Only `statuses_as_data` selects more statuses for the
  response path.
- An exhausted script panics rather than falling through to the network.

`ScriptedDispatch::yielding` inserts one yield before each answer and pairs
with `peak_in_flight()` to measure a caller's fan-out bound; the yield keeps
concurrent legs outstanding together. It is a separate constructor because
that interleaving is observable. Both DAV crates pin their multiget
concurrency with it. `ScriptedDispatch::responding` answers from a callback
that receives an owned `RequestSnapshot` and returns a future of a `Canned`,
for protocols that echo request ids or route on the body. The request is
recorded at arrival; the callback runs after the body is read with no
dispatcher lock held, so it may read `requests()` and wait on a test gate.
`remaining()` is 0 for it and `extend()` panics. JMAP scripts every test
through it.

Request snapshots record the exact body size hint and the emitted byte count
separately; the dispatcher checks they agree and checks an explicit
`Content-Length` against the emitted bytes. It does not synthesize
`Content-Length`. Production uses `Body::wrap(UploadBody)` because the exact
size hint is hyper's framing input, which `Body::wrap_stream` would lose.
Outcomes are consumed at arrival under the snapshot lock, even when the
dispatch is later cancelled.

## Session admission across incarnations

`BandwidthRegistry::session_budget` supplies a physical-session semaphore
keyed by account id. Factories sharing a registry share it across opens. The
first live owner fixes its capacity (at least one); changing it requires
every old owner and transport tail to exit. Weak registry entries do not pin
budgets, but owned permits do. Callers cancel their own waiters and never
close the shared semaphore.

The IMAP factory acquires capacity before connecting its primed session and
hands the permit to the driver at spawn, so failed and cancelled opens keep
capacity for a surviving driver tail. Later pool dials use the same
semaphore, and a pool's close cancels only its own waiters, so it cannot
poison the next incarnation's admission. Reconnect reserves its permit
before retiring anything: a spare permit directly, else by having a live
pool retire one parked or returned member, oldest pool first. Checked-out
and push sessions are untouched. Admission times out without closing pools,
which keep serving if replacement fails. An enterprise user expects
reconnect to honor the provider's session limit too.

`BandwidthRegistry::session_state` associates typed protocol coordination
state with the same account id and live semaphore; IMAP keeps its admission
mutex, ordered weak pool list and registration notification there, so
distinct factories can reclaim parked sessions from one budget. State must
not own the semaphore or anything owning it: entries hold state strongly and
are pruned after the weak semaphore expires, on a later lookup.
Coordination ends at permit handoff, before connect and discovery;
registration can proceed during another admission's capacity wait and wakes
it. Dropped pool registrations are pruned on the next open, and in-flight
reclaim waiters keep only pool internals, so they cannot pin the pool owner.
IMAP bounds its coordination-lock wait and final permit wait by the command
timeout and reports a retryable `Unsent` transport timeout when capacity
cannot be recovered.
`session_state` returns `SessionStateError` when the semaphore is not
registered for that account in this registry, leaving state unchanged.

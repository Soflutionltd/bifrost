# Redirects, destinations and proxies

Where a request may go and what it may carry there: redirect classification
and admission, per-hop credential policy, session URLs, account-wide
credential destination admission, URL component encoding, proxy routing,
upgrade tunnels and the proxy latch. The request loop these hook into is in
[request.md](request.md).

## Redirect classification

`bifrost-net` owns the redirect loop for every `Net`: `Net::new` always
installs `reqwest::redirect::Policy::none()`, because a reqwest policy cannot
rewrite methods, strip headers, or apply a different allowlist to each
account sharing the client. `AccountSpec::follow_redirects` is
`FollowRedirects::{Disabled, Enabled(RedirectPolicy)}`; the default is
`Enabled` with `CrossOrigin::Any` and `DEFAULT_MAX_HOPS` (ten), enough for
enterprise discovery and proxy relocation while bounding loops. `Disabled`
skips the loop and surfaces every 3xx.

`classify_redirect` treats each 3xx as follows (RFC 9110 section 15.4):

| Status | Treatment |
|---|---|
| 304, 305, 306 | pass through |
| 301, 302 | unsafe methods rewrite to GET and drop the body; safe methods (`Method::is_safe`) keep method and body |
| 303 | rewrite to GET, drop the body |
| 307, 308 | keep method and body |
| followed status, `Location` absent | pass through |
| `Location` present but non-UTF-8 or unresolvable | `MalformedRedirect` |
| chain past `max_hops` | `RedirectLoop` |

A missing `Location` passes through because Google Drive's `308 Resume
Incomplete` has a `Range` header and no `Location`, and the chunk loop reads
it. A passed-through 3xx hands up its body as well as status and headers: a
followed status without `Location` can carry a real explanatory document,
and dropping it would hide those bytes from the caller and the request byte
counter. Each hop is a fresh logical request, so its retry counter resets.
The hop counter is widened, so `max_hops = 255` still ends on hop 256.

`RequestBuilder::follow_redirects(FollowRedirects)` overrides the account's
policy for one request. `Disabled` hands every 3xx back as a terminal
response and sends nothing to the `Location`. It exists for URLs admitted by
a rule the walk cannot apply to a hop, such as a provider-minted upload
session: a 307 there must not be walked, since the walk never checked where
such a hop leads and would replay the chunk to it.

`UnexpectedResponse { response: FinalResponse }` lets a consumer reject a
passed-through response without fabricating a `Status`; it classifies as
`Protocol(ContractViolation)` with `Attempt(Acknowledged)`.

## Redirect admission and credential stripping

`same_origin` compares the three RFC 6454 origin components: scheme, host
(case-insensitive, RFC 3986 section 3.2.2) and `port_or_known_default`.
Comparing host and port without scheme would let a downgrade spelled
`http://h:443/` keep the bearer on a cleartext hop. `origin_key` returns the
same `Origin` identity for DAV's credential gate.

`RedirectPolicy::admits_hop(prior, next)` is the single admission rule: a
same-origin hop is always admitted, and only a hop leaving the origin
consults `cross_origin`. An unknown departing URL counts as cross-origin.

- **`CrossOrigin::Any`**: every cross-origin target (the default)
- **`CrossOrigin::AllowList`**: matching hosts only, case-insensitive; an
  empty list admits no cross-origin target
- **`CrossOrigin::Forbidden`**: none; `RedirectPolicy::same_origin()`
  selects it

`trust_host(host)` selects or extends an allowlist, replacing `Forbidden`.
JMAP selects `Forbidden` when its trusted-host list is empty and an allowlist
otherwise. A refused hop is `Error::RedirectRejected`.
`RedirectPolicy::allows_host` is a cross-host filter, not a redirect
predicate: under `Forbidden` it refuses every host, the departing one
included, because a host alone cannot establish scheme and port. Use
`admits_hop` for the pipeline's decision.

Every cross-origin hop strips `Authorization` whatever the allowlist,
covering the injected bearer and a caller-set header (JMAP Basic, HMAC
schemes), plus `Cookie` and `Proxy-Authorization`, so no credential follows a
redirect to another origin. Without a hop policy, `keep_auth` ANDs across the
chain and is never restored. With one, the policy re-admits `Authorization`
per origin, but nothing else.

`RequestBuilder::redirect_guard(predicate)` further restricts followed hops
on the current and resolved target URLs. It runs after classification and
before the redirect body drains; a rejection is `RedirectRejected` inside the
attempt envelope.

## A 401 on a hop the transport disarmed

A chain that leaves the origin and returns (`A -> B -> A`, the CDN bounce)
arrives at its own origin without a credential. A 401 there says nothing
about the credential. The walker records `auth_self_stripped` when it removes
a credential the request was carrying, and such a 401 returns
`Error::UnauthenticatedRedirectHop { message, final_response }`, classified
`Protocol(ContractViolation)` with the hop's response as diagnostics. As a
plain `Status { 401 }` it would map to reauthorization and send the user to
a sign-in prompt for a working token. A 401 on a request that presented its
credential still takes the normal refresh path.

## A per-request cost does not cross hosts

`RequestBuilder::cost(n)` is in the quota units of the addressed host: Graph
counts requests, Gmail counts quota units. `cost_override_for_hop` drops the
override when a hop changes host, so the hop uses the new host's
`cost_default`; otherwise an override above the new host's burst fails as
`CostExceedsBurst` for a cost never meant for it. A same-host hop keeps it.
An explicit `quota_scope` is a deliberate cross-hop instruction and still
applies to every hop.

## Hop policy

DAV and Graph's Outlook legs use `RequestBuilder::hop_policy(Arc<dyn
HopPolicy>)` on the same walk. `admit(prior, next)` returns
`HopCredential::{None, Header, Bearer}` or a refusal; the first target has
`prior == None`. Admission runs before credential lookup and is rechecked
before each attempt; no caller or earlier-hop `Authorization` survives
policy selection. A `Bearer` names a `CoordinatedTokenSource`, refreshed by
the shared one-shot 401 path with the exact rejected token and cleared on
relocation. `admit` may run more than once per hop, so it must be a pure,
synchronous local decision.

`MethodRewrite::Http` is the standard behavior. `PreserveAndRefuse303` keeps
method and body on 301, 302, 307 and 308 and returns 303 as data: DAV selects
it because an enterprise calendar or contacts user expects the same query or
write after relocation, which a GET cannot fulfill. `rewrite_headers` rebases
DAV's MOVE `Destination` after the new origin is admitted, and `check_target`
validates the request before dispatch. The redirect guard and trust policy
still apply; DAV's complete-origin gate is an extra requirement.

DAV uses one 30-second `RequestDeadline` for the walk, covering lookup,
refresh, admission, retries, redirects and body reads; an injected
`AccountNet` cannot restart it or disable DAV policy. There is no separate
DAV walker or refresh loop. `Error::HopPolicy` keeps a dialect's typed
refusal in the attempt envelope, including one raised at the top of the next
hop before its attempt, so the answered 3xx and its commit evidence survive.

Graph selects its Outlook token source through `HopPolicy` for EWS and
Autodiscover, keeping the account's accounting, deadline and refresh engine.
A `TokenSource` is one credential audience, and admission picks the source
before lookup, so a multi-audience consumer needs no change to
`TokenSource::current()`.

## Session URLs

`AccountNet::session_request(method, &SessionUrl)` builds a request to a
provider-admitted pre-authenticated session URL. In one operation it
suppresses bearer auth, redacts URL text in transport errors and disables
redirects. `SessionUrl::new` declares sensitivity, not admission: providers
still validate scheme, host and upload surface. Its `Debug` and `Display`
redact the URL, and it has no raw getter.

`SessionRequestBuilder` exposes body, header, retry, timeout, deadline,
statuses-as-data and replay controls plus buffered send. Conversion into
`RequestBuilder` serves shared funnels while keeping redirect and hop policy
locked; calling `hop_policy` or `follow_redirects` afterwards records a
deferred `InvalidRequest` naming the setter, even for `Disabled`. A shared
funnel must see that its policy was refused, because enterprise users expect
the upload credential and payload to stay on the admitted destination.
Graph's anonymous auxiliary requests and both Drive session sends use this
door. Redaction is described in
[errors.md](errors.md#credential-safe-diagnostics).

## Credential destination admission

`TrustedOrigins` stores `Origin` values and mints `AdmittedUrl` proofs. It
rejects userinfo, including empty userinfo the URL parser discards: raw input
goes through `admit` so lexical userinfo is checked first, while `admit_url`
takes a parsed target. Cloning copies the set, so DAV discovery cannot widen
a sibling leg. `AdmittedUrl::as_url` exposes the target; `Origin` has no
path, query, fragment or credential text. `AccountNet::admitted_request`
sends the proof's canonical URL.

`AccountSpec::trusted_origins` restricts automatic bearer injection and
caller-supplied `Authorization`. An empty set refuses everything. The loop
checks it on every authenticated hop before token lookup, retags included.
Graph sets it to its API origin and Google to its four configured bases
(Gmail, People, Calendar, Drive). `None` leaves admission to the protocol:
DAV has no account bearer (its hop policy mints each credential), and JMAP
keeps its own provenance rule ([jmap/transport.md](../jmap/transport.md), "Which URLs may carry
the credential"). An injected handle keeps the restriction it was given.
`HopPolicy` stays the authority for credentials it selects.

Request constructors do not require a proof, and a bare `AdmittedUrl` would
be the wrong proof: anyone can build a `TrustedOrigins`, so it shows
membership in some policy, not authority over this account. The account's
set is the binding check. JMAP has none permanently: its destinations come
from per-snapshot session URL templates whose variables may fall in the
host, which no origin set expresses.

## URL component encoding

`url::encode_path_component` and `url::encode_query_value` share the RFC 3986
escape set: unreserved characters survive, every other ASCII character and
all controls are escaped. Call sites name the grammar so path hardening
cannot corrupt search and filter values. The path form also double-escapes a
whole `.` or `..` component so the WHATWG parser cannot treat it as
navigation; the query form leaves dots literal. The cost: a server decodes
once and receives `%2E`, so a provider id that is literally `.` or `..` is
unaddressable, and no correct spelling exists under WHATWG parsing.
DAV ancestry and RFC 6764 discovery helpers are in `bifrost_dav_core::url`.

## Proxy routing

`Net` snapshots hyper-util's system and environment proxy matcher at
construction; later environment changes do not alter routing. Reqwest's own
proxy discovery is disabled. `NetConfig::proxy` optionally supplies a
`proxy::ProxyConfig` with HTTP and HTTPS proxy URLs (Basic credentials
included) and a `NO_PROXY` list; an empty explicit config means direct:

```rust
let mut proxy = bifrost_net::proxy::ProxyConfig::new();
proxy.https = "http://proxy.example:8080".into();
proxy.no_proxy = "localhost,internal.example".into();
let mut config = bifrost_net::NetConfig::new();
config.proxy = Some(proxy);
```

`AccountNet::connect_tunnel` opens a raw stream for a WebSocket upgrade or a
caller-managed session. It maps ws and wss to HTTP and HTTPS routing, then
dials directly through the dispatch seam or sends HTTP CONNECT through the
selected proxy. It sends no origin request and does no origin TLS. Proxy TLS
and `upgrade_tls_connector` use the Net's roots and certificate policy.
CONNECT sends proxy credentials only, caps response headers at 16 KiB,
accepts informational responses before the final one, and leaves tunnel
bytes unread. Setup uses the Net's connect timeout. Only HTTP and HTTPS
proxies are supported; a SOCKS URL from `ALL_PROXY` fails closed rather than
connecting directly.

A proxy TLS failure, a 407, or another non-2xx CONNECT answer is a
`proxy::TunnelError` inside the returned `io::Error`; reach it with
`error.get_ref().and_then(|s| s.downcast_ref::<proxy::TunnelError>())` and
classify with `TunnelError::primary_cause` (407 to
`Transport(ProxyAuthentication)`, proxy TLS to `Transport(Tls)`, others to
`Server(Error { status })`). JMAP's WebSocket shares its Net's proxy
snapshot and TLS trust through its `AccountNet`, so an injected Net governs
both HTTP and WebSocket routing.

## Proxy authentication refusals

Ordinary HTTPS requests tunnel through reqwest, which uses hyper-util's
`Tunnel`. Its error type is private, so `send_error_to_error` recognizes a
CONNECT 407 by the `Display` of the direct source of hyper-util's connect
error; a test drives the real `Tunnel` through a reqwest connector layer to
pin that. The result is `Error::ProxyAuthentication`, recorded `Unsent`,
never retried (a retry resends the rejected password), and translated to
terminal `Transport(ProxyAuthentication)` with status 407. Other CONNECT
refusals have no status through hyper-util and stay `Network { Unsent }`.

A 407 answering a plain-http request sent in absolute form to this Net's
forward proxy is `Error::ProxyAuthenticationResponse`. It is caught on
arrival, before 401, retry-status and statuses-as-data handling, and its body
is not read. It translates to the same terminal class, but a proxy chain can
relay a 407 after forwarding, so the attempt is recorded as answered and a
non-replayable write becomes `Protocol(PartialResponse)` with read-back and
`CheckProxySettings` remediation. A 407 on a direct route or inside an HTTPS
tunnel has no proxy of this Net behind it and stays `Status`.

## The proxy latch

A CONNECT 407 (reqwest's tunnel or `connect_tunnel`) latches the refused
proxy and credential on the Net's routing snapshot. Every later request or
upgrade through that proxy with that credential fails locally with the same
`ProxyAuthentication`, before rate admission and token lookup and again at
dispatch. An enterprise user whose proxy rejects their directory password
expects the problem surfaced once, not every automatic caller sharing the
Net (teardown retries, push registration, reopen, the OAuth refresher)
resending the password into a lockout. Bypassed routes and other proxies or
credentials are unaffected. Its limits:

- Only a credentialed route latches; without a password there is nothing to
  lock out. A caller's own `Proxy-Authorization` on a forward-proxied
  request replaces the Net's credential, so that request neither latches nor
  is held; on CONNECT the configured credential is always sent.
- A forward-proxy 407 stops the request without latching: a downstream proxy
  can refuse one destination after the first hop accepted the credential,
  and latching would block healthy destinations.
- Requests already in flight at the first refusal complete; the latch holds
  every later admission.
- The latch lives as long as the Net. New proxy settings mean a new, clear
  Net. `Net::clear_proxy_rejections` is the user-act door for retrying the
  same settings; a refusal from a request admitted before the clear does not
  relatch.
- It protects only callers reusing the Net, not a token source that builds a
  fresh Net per issuer call.

On the user's retry, clear the issuer transport's latch, then await
`OAuthRefresher::clear_proxy_rejection` on any reused refresher
([auth.md](auth.md#backoff)), then reattach; parked work resumes through the
engine. Enterprise users expect that retry to reach the issuer as soon as the
proxy problem is fixed.

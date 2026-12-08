# bifrost-net reference

`bifrost-net` is the shared HTTP transport under `bifrost-jmap`,
`bifrost-google`, `bifrost-graph` and, through `bifrost-dav-core`,
`bifrost-caldav` and `bifrost-carddav`. It owns the HTTP/2 connection pool,
OAuth bearer refresh, the retry budget, per-host rate limits, concurrency
claims, bandwidth metering and caps, native-tls, proxy routing, W3C Trace
Context propagation and request telemetry. `bifrost-net-core` sits beneath it
with the account plumbing every protocol shares. This page lists the
subsystem pages and holds only the contracts every subsystem shares; read the
page for the subsystem you are changing.

## Pages

Each page covers one subsystem:

- [net/account.md](net/account.md): module map, `NetConfig` versus
  `AccountSpec`, the shared clients and TLS trust classes, attach, detach,
  bind and retag, the `Dispatch` test seam and `test-support`, physical
  session admission across opens.
- [net/request.md](net/request.md): the exchange, statuses as data,
  response observers, deadlines and body ceilings, the retry decision,
  replay policy, range fetches, pagination and resumable uploads.
- [net/routing.md](net/routing.md): redirect classification and admission,
  `HopPolicy`, session URLs, credential destination admission, URL
  encoding, proxy routing, upgrade tunnels and the proxy latch.
- [net/admission.md](net/admission.md): provider holds, the rate governor,
  concurrency claims, request priority, registry identities, the bandwidth
  meter and the bandwidth cap.
- [net/auth.md](net/auth.md): credentials and stream TLS vocabulary, token
  sources, the OAuth single-flight refresher and its backoff, token
  snapshots, target 401 recovery.
- [net/errors.md](net/errors.md): the `Error` type, the attempt ledger and
  refusal predicate, `Retry-After` parsing, the `AccountError` projection,
  shared status classification, status-line parsing, credential-safe
  diagnostics.
- [net/observability.md](net/observability.md): trace context, request
  telemetry, metrics.

## Two crates

`bifrost-net-core` (`crates/net-core`) holds what socket protocols need
without an HTTP client: `Credentials` and the TLS mode vocabulary,
`TokenSource` and `OAuthRefresher`, the bandwidth budget, registry, meter and
`MeteredStream`, hold values, the attempt ledger, the `Error` type with its
status policy and `AccountError` projection, and `Retry-After` parsing. It
depends on `http` for status and header vocabulary only. `bifrost-net`
re-exports those modules under the same paths (`bifrost_net::auth`,
`bifrost_net::error`), so both spellings name one definition.

The split keeps `bifrost-smtp` and `bifrost-imap`, which have their own
TCP/TLS stacks, off reqwest, hyper and h2. They depend on net-core only; IMAP
reaches `bifrost-net` only through its optional `dav` feature for composed
CardDAV and CalDAV. `scripts/check_http_free.py` enforces it.

## Two-tier handle

The transport has a process-wide handle and an account-scoped one:

```rust
let net = Net::new(NetConfig::default())?;          // process-wide
let account = net.attach_account(account_id, spec);  // per-account
```

- **`Net`**: the reqwest client, the rate governor, the bandwidth meter and
  registry, the hold registry and the proxy snapshot. Cloning it is one
  `Arc` bump. Accounts on one `Net` share host quotas, so several Gmail or
  Graph accounts coordinate.
- **`AccountNet`**: token source, timeouts, User-Agent, buffered-body
  ceiling, redirect policy, default `RetryPolicy`, priority and the
  account's `BandwidthBudget`. Cloning it is one `Arc` bump; protocol crates
  clone per spawned task.

Resources are shared by scope. A `Net::new` instance has its own governor,
meter, holds and bandwidth registry. The two shared TLS variants
(`Net::shared_default` and `Net::shared_accepting_invalid_certs`) share one
set. HTTP and socket accounts can share bandwidth budgets through one
`BandwidthRegistry` without sharing a `Net`, and they share a meter only when
you install the same one in both; see
[net/admission.md](net/admission.md#bandwidth-meter).

## Who owns a retry

HTTP wire replay is declared per request with `ReplayPolicy`
([net/request.md](net/request.md#replay-safety)); logical recovery uses the
operation table unless net narrows it after a possible commit
([net/errors.md](net/errors.md#attempt-ledger-and-refusal)). Provider funnels
declare the policy because only they know the payload and leg.

Each wait has one owner, decided by its length. Net owns recovery inside one
logical request:

- a transport failure that provably did not reach the server
- the one 401 refresh
- a retryable status whose effective wait is at most
  `RetryPolicy::max_absorbed_wait`

Those blips stay invisible, which is what an enterprise user opening a
message expects. Every longer server wait belongs to the caller: in
`bifrost-sync` the throttle bucket, scope pacing, the poll loop and the
mutation campaign ([sync/errors.md](sync/errors.md)); on a direct consumer
door, the consumer. Net clamping a long hint and retrying early would park
the request's concurrency claim through the sleep, hide the throttle from
engine work sharing its budget, and hold a foreground call for minutes.

The two layers still multiply short retries: a campaign resubmission runs
net's attempts again. That is accepted. Every resubmission waits the engine's
advice-driven delay first, and nothing at either layer retries before a
server deadline; what multiplies is attempts at blips the server gave no wait
for.

A 429 that net absorbs is not returned as an `AccountError`, so it does not
populate the engine's throttle bucket. `observe_errors` still sees the
response before the retry and can record a provider hold (Gmail per project,
Graph per mailbox), and only requests using the matching `hold_gate` see that
hold before dispatch. Declaring the same engine throttle budget alone does
not propagate an absorbed response to work on another transport or gate. A
terminal throttle reaches the engine through error translation; a net
`LocalHold` supplies operation-only pacing
([net/admission.md](net/admission.md#provider-holds)).

## Configuration surface

The caller-authored configuration records `NetConfig`, `AccountSpec`,
`RateLimit`, `RetryPolicy` and `RedirectPolicy` are `#[non_exhaustive]`:
start from their constructors or defaults and assign supported fields.
Transport knobs are not re-exposed upward. A per-deployment value belongs on
the protocol crate's own config (JMAP's timeout, `accept_invalid_certs` and
trusted hosts; the DAV clients' equivalents), not on a transport config
handed to consumers. `GraphClient::with_account_net` takes an `AccountNet`
directly, so its caller depends on this crate and the handle keeps whatever
restrictions it was built with ([graph/account.md](graph/account.md)).

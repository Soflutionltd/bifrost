# SMTP transports, configuration and pool

This page covers the public transport surface of `bifrost-smtp`: the
transport and builder types, the blocking half, ports and connection URLs,
dial policy, credentials and TLS mode, telemetry and the connection pool.
Timeouts and bandwidth admission are on [timeouts.md](timeouts.md); what
happens on a connection once it is dialed is on [protocol.md](protocol.md).

## Transport types

The crate has four transports, sync and async, SMTP and LMTP:

- `SmtpTransport` / `AsyncSmtpTransport`: submission to an MX or relay
- `LmtpTransport` / `AsyncLmtpTransport`: local delivery over LMTP

`Transport::Ok` is `Response` for SMTP and `Vec<Response>` for LMTP, one per
envelope recipient in original order.

`transport::smtp::Builder<D, R>` owns `SmtpInfo` and pool configuration once,
and `Transport<D, R>` owns the runtime's pool. The dialect markers are `Smtp`
and `Lmtp`; the runtime markers are `Blocking` and, with `tokio`, `Tokio`.
The four transport names and four builder names are type aliases of this
product. Async transports have no executor type argument, and `build()`
needs no executor selection, as this example shows:

```rust,ignore
let transport = AsyncSmtpTransport::relay("smtp.example.com")?
    .password("username", "password")
    .build();
```

Every builder setter has one implementation in `surface.rs`. Selecting `port`
or `tls` clears an earlier Unix socket route, and selecting `unix_socket`
clears TLS, identically for blocking and Tokio LMTP: an explicit TCP
configuration must not silently keep an old local-delivery destination. Only
LMTP exposes Unix socket configuration; only SMTP exposes relay and URL
constructors. The URL parser consumes the shared builder directly.

The transport method body is written once in `transport_methods!`, including
batch validation before checkout and recipient resolution afterward.
Expansion selects the dialect's connection operation and the runtime's
calling convention: blocking returns a result directly, Tokio awaits its
pooled connection. A future-only connection trait would force blocking
callers to poll a future; syntactic runtime substitution keeps both native
I/O contracts without copying their sequencing. VRFY, EXPN, NOOP, DATA,
BDAT, batch sends, shutdown, pooling and the message trait's DKIM handling
are all reachable through the aliases.

Tokio pools and clients are concrete rather than generic over the sealed
executor. `Executor` and `TokioExecutor` keep their task and timer service
surface; they do not configure a transport or own dialing.
`dial::connect_async` takes `&SmtpInfo`, applies the TLS and socket plan and
dials. Async transports, and `from_url` for TLS and plaintext, use the Tokio
backend.

`BoxedTransport<Ok, Error>` and `BoxedAsyncTransport<Ok, Error>` erase the
concrete type. `Box<T>` and `Arc<T>` get blanket `Transport` /
`AsyncTransport` forwarding. `AsyncTransport` requires `Sync` so borrowed
methods return `Send` futures, and async traits use native
`impl Future + Send` return types, not `async-trait`.

## The blocking half

**The blocking half stays.** `SmtpTransport`, `LmtpTransport`, the
`Transport` trait, the blocking pool and socket funnel,
`oauth2_token_blocking`, the blocking examples and the `tokio` cargo feature
are a capability consumers outside the workspace use: that the only
in-workspace consumer is async says nothing about who uses a library crate.
Removing this capability is the owner's call.

The two halves share session sequencing, transaction sequencing and reply
framing (see [protocol.md "Protocol core and I/O
adapters"](protocol.md#protocol-core-and-io-adapters)). Dialing, token
resolution, TLS handshakes, byte I/O, bandwidth admission and deadlines stay
adapter-owned. The halves differ deliberately in two respects, both on
[timeouts.md](timeouts.md): what the configured timeout covers during setup,
and the `abort()` teardown bound. Both halves wait for outbound bandwidth
admission before a write.

## Feature boundaries

The default `account-error` feature enables shared account-error
translation, recipient batch sends, `SubmissionStatus` /
`submission_status`, and checked conversion from shared account addresses.
Without it the crate keeps direct blocking SMTP and LMTP and, with `tokio`,
async SMTP and LMTP, including password and OAuth credentials. The local
transmission-state vocabulary stays independent of bifrost-types so direct
clients keep send evidence without account APIs. The bifrost-types
dependency itself is unconditional, so header envelope resolution has one
owner with or without `account-error`. Mixed account and wire test suites
need `account-error`; parser, encoder, framing and network suites run
without it.

The async-only OAuth resolver is compiled only with `tokio`; the blocking
snapshot resolver is in every build. `jiff` is optional and enabled by
`tokio` for HOLDUNTIL formatting.

The non-default `test-support` feature implies `tokio` and exposes
`transport::smtp::Transcript` and `ScriptedConnector`, accepted by
`scripted_connector` on both blocking and async SMTP and LMTP builders. Its
factory must create a fresh transcript for each pooled connection, because
transcript clones share consumption state. Scripted connections need
plaintext TCP configuration (`Tls::None`, no Unix socket route): both
runtimes apply the real dial plan's platform and TLS/socket validation
first, then refuse unsupported scripted configurations before invoking the
factory. A scripted connection replaces stream creation before the normal
metering installation, keeps normal greeting, hello and authentication
processing (and, on Tokio, the shared setup deadline), and opens no socket. The scripted peer
accumulates partial client writes before releasing a reply.

Examples live under `crates/smtp/examples`. Sync examples need no crate
features; Tokio examples are gated by `tokio`. Validate them with the SMTP
crate checks under both the default feature set and `tokio`.

## Port defaults and connection URLs

`default_port(Dialect, PortTls)` owns the TCP defaults used by blocking and
async builders and connection URLs. Explicit port overrides take precedence.
`default_submission_port(PortTls)` owns the client message-submission
defaults (RFC 6409) that IMAP-composed accounts use:

| Mode | SMTP relay | Submission | LMTP |
|---|---|---|---|
| Plaintext | 25 | 587 | 24 |
| STARTTLS, required or opportunistic | 587 | 587 | 24 |
| Implicit TLS | 465 | 465 | 24 |

Plaintext submission does not fall to the relay port 25: a user configuring
a mail account against an internal non-TLS relay expects the submission
service, and client networks commonly block outbound 25. LMTP's 24 is the
Postfix and Dovecot convention, not an RFC assignment.

Local configuration faults are `InvalidInput` errors, translated as
`Request(Malformed)`: malformed connection URLs, missing hosts, unsupported
schemes, usernames without URL passwords, invalid percent escapes or UTF-8
in decoded credentials or hello names, malformed certificates and
identities, and TLS connector construction failures. They need repair by
the user or administrator, and an enterprise send queue must not retry a
typo as a network outage. Runtime TLS handshakes stay transport errors.
IMAP's builder conversion to its own `InvalidInput` is intentional: those
builder calls only construct local TLS parameters and do no network I/O.

The URL `tls` query parameter follows these rules:

- `smtps` always selects implicit TLS; `required` and `opportunistic` are
  accepted and keep implicit TLS.
- An unrecognized `tls` value is `InvalidInput` on both schemes: an
  enterprise administrator expects a security setting typo to be reported.
- A repeated `tls` parameter is `InvalidInput` even when the values agree,
  because ambiguous security configuration is refused rather than resolved
  by picking one. Duplicate detection uses decoded keys, so percent-encoding
  a key does not bypass it.
- `tls` is the only parameter the parser consumes; other query parameters
  are ignored.

## Dial policy

`DialPlan` in the SMTP transport module owns the TLS and socket policy used
by both blocking connection setup and the Tokio dialer: implicit TLS
parameters, required versus advertised-only STARTTLS, and refusal of TLS on
Unix sockets. The adapters perform the I/O and keep their own timeout
semantics. Invalid local combinations are `InvalidInput`.

Unix-domain LMTP constructors are `#[cfg(unix)]` on sync and Tokio, and
Unix sockets refuse STARTTLS explicitly.

## TLS backend

The crate uses native-tls unconditionally; there is no rustls or boring-tls
backend. `CertificateStore::Default` means the native-tls platform verifier.
`TlsParameters` has the connector and SNI hostname. Its builder exposes
`dangerous_*` options for accepting invalid certificates or hostnames; these
are public configuration options, not test-only APIs.

## Credentials and TLS mode

SMTP `Credentials` and `SubmissionCredentials` alias
`bifrost_net_core::Credentials` (see [net/auth.md "Credentials and stream
TLS vocabulary"](../net/auth.md#credentials-and-stream-tls-vocabulary)):
`Password { username, password: Secret }` and
`OAuth2 { identity, token_source: Arc<dyn TokenSource> }`. Password
constructors accept strings, `Zeroizing<String>` and `Secret`, and cloning
keeps the password zeroizing. `Credentials` is `Clone` only, with no
equality or serde derives, because a live token source is neither
comparable nor serializable; the `Auth` command struct has none either.
Debug never formats password bytes or token sources.

The builder helpers are `.password(user, password)`, `.oauth2(identity,
access_token)` for a raw bearer string, and `.oauth2_source(identity,
Arc<dyn TokenSource>)` for a shared rotation source. How the token is read
at connect time is on [auth.md](auth.md#token-resolution).

`SubmissionTls` and `PortTls` alias net-core's `credentials::TlsMode`;
plaintext is `None`, and `TlsMode::port_for(TlsService)` owns the port
table above. Low-level SMTP `Tls` keeps required versus opportunistic
upgrade and connector parameters, transport capabilities beyond the shared
encryption mode.

## Wire dialect

`Dialect::{Smtp, Lmtp}` is the two-valued wire configuration type, used by
`default_port`, connection options, both connection adapters, batch
progress and `SmtpErrorContext`. Other account protocols cannot configure
an SMTP connection. Conversion to the shared error-model `Protocol` happens
when constructing shared errors or validating shared batch input.

## Connection and submission telemetry

With `tracing` enabled, blocking and Tokio SMTP and LMTP pools allocate a
process-local `connection_id` at dial. The `bifrost.smtp.connection` span
belongs to its `bifrost.smtp.pool` span, independent of the submitting
caller. Lifecycle events use the same ID through setup, establishment,
checkout reuse and retirement; a retirement with `established=false` is an
attempt that ended during setup. Support can then correlate intermittent
send failures across checkouts and tell a failed dial from disposal of an
established session.

The caller's `bifrost.smtp.submission` span records the ID after checkout.
Direct LMTP and account batch sends emit bounded recipient counts and an
outcome, including `partial` when some recipients were accepted and others
failed or are uncertain: an enterprise send queue needs to tell that from a
fully accepted send. Reply diagnostics record numeric status codes.
Lifecycle and submission fields have no server reply text, addresses,
credentials or message content.

## Pool

`PoolConfig` configures min idle, max size, idle timeout and the checkout
NOOP probe:

- **`max_size`**: bounds all live connections, checked out and idle, in
  both pools. Checkout waits for a slot instead of dialing past the bound.
  Zero is rejected at checkout.
- **`min_idle`**: defaults to 0, which starts no background worker, and
  expired connections are discarded at checkout. A positive value starts a
  worker that expires and replenishes warm connections within `max_size`.
- **Idle timeout**: zero disables expiration. A positive-`min_idle` worker
  checks for replacements once per second, so a zero timeout cannot create
  a zero-delay loop.
- **`test_on_checkout(false)`**: opts out of the default NOOP probe for
  callers willing to retry one stale idle connection. It never lets a
  `Broken` connection be reused, and buys nothing for LMTP, whose
  connections are retired at recycle.

Recycling refuses `Broken` connections and connections flagged for
retirement by an LMTP final-status drain (see [protocol.md "Connection
state and cancel-safety"](protocol.md#connection-state-and-cancel-safety)).
`test_connected()`, the pooled NOOP probe, aborts on failure so a stale
connection cannot be recycled.

### Slot accounting

Blocking setup owns a live-slot reservation guard until the connection is
parked or handed to checkout. Setup failure, unwinding and shutdown during
replenishment release that reservation exactly once; a successful handoff
leaves release to the connection's recycle or shutdown path. The guard is
created before the idle-set lock, so releasing admission cannot re-lock a
mutex the same thread holds. Replenishment that observes shutdown stops its
pass through normal cleanup, also releasing expired connections removed
earlier in that pass. A stopped transport must not keep phantom live
connections. Async setup owns a semaphore permit with the same
release-on-drop rule.

The blocking builder is infallible: an OS worker creation failure is kept by
the pool and returned as a connection error on every checkout before
dialing. An enterprise send queue needs a typed local resource failure, not
a process panic.

### Recycle and shutdown

Async `PooledConnection::drop` calls synchronous recycle. A healthy,
non-retired connection is parked under the idle-set mutex and an
availability waiter is notified. A broken or retired connection, or any
connection returned to a closed pool, moves with its admission permit into
a spawned task, which awaits bounded `abort()` teardown before releasing the
permit; a replacement therefore cannot exceed the live bound while teardown
is pending. Recycling has no await point or network I/O, and ownership moves
into the task before its first poll. Abort sends no QUIT (see
[protocol.md "Connection lifecycle"](protocol.md#connection-lifecycle)).

Async shutdown stores one shared completion, initialized by `get_or_init()`,
and runs idle-connection aborts and worker termination in an owned task.
Dropping a shutdown caller does not cancel those aborts; concurrent and
later callers await the same completion. Admission and idle checkout close
before that task starts. Checked-out connections still belong to their
callers and are aborted when returned to the closed pool; shutdown does not
wait for their sends, so an account that needs send completion serializes
its own sends with shutdown.

The admission gate takes part in shutdown, because a checkout blocked on
`max_size` is reachable only through that gate. `shutdown()` closes the
semaphore and wakes the availability waiters on the async side, and
notifies the condvar on the blocking side. Blocking releases notify the
condvar only while holding the pool mutex: the checkout's failed reserve
and its wait are atomic only against notifiers holding that mutex, so a
lock-free notify could fall between them and strand the waiter. Async
checkout re-reads the pool state after winning admission and before
dialing. Without both, a checkout could park forever or, once a connection
checked out before shutdown released its permit, dial a new connection
through a closed pool.

### Poison and ownership assertions

Pool checkout reports a poisoned mutex as an `Internal` error. Worker,
recycle, shutdown and destructor paths recover the guarded state with
`PoisonError::into_inner`; poison is not cleared, so recovered idle
connections cannot be checked out. Cleanup must stay possible during
unwinding without a second panic.

The pool's ownership assertions enforce local invariants that no server
input or cancelled caller future can violate:

- Pooled wrappers install a connection, and an async permit, that only
  `Drop` takes; safe callers cannot dereference the wrapper during or after
  that drop.
- The async pool installs `handle` and `worker_completion` once in the
  constructor when the worker is enabled.
- Shutdown asserts that its owned teardown task signals completion; if the
  task exits without signaling, awaiting completion panics.
- Test-only parking assertions require an open pool with capacity.

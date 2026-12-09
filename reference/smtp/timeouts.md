# SMTP timeouts, deadlines and bandwidth admission

This page states what the configured timeout bounds in each runtime: setup,
TLS handshakes, writes, reply reads and teardown, and how bandwidth
admission sits outside or inside those budgets. The transport types and the
blocking half's place in the crate are on [transport.md](transport.md).

## What the timeout bounds

The configured timeout is never a ceiling on producing an authenticated
connection in either runtime, and the two halves bound setup by different
units.

The async half runs DNS, connect, implicit TLS handshake, banner and initial
EHLO under one shared `AsyncDeadline`. Later STARTTLS and AUTH run outside
it with per-operation budgets; OAuth token-source resolution has no SMTP
timeout, and error teardown can add its own bounded wait.

The blocking half has no shared setup deadline. Each phase has its own
budget:

- **Address resolution**: the full value, on its own, and unbounded under
  `timeout(None)` (see "Blocking address resolution")
- **Connect**: `connect_timeout` applies the full value to each candidate
  address in turn
- **Implicit TLS and STARTTLS handshakes**: the value per socket read or
  write (see "TLS handshakes are always bounded")
- **Banner and EHLO**: bounded per reply by `SO_RCVTIMEO`

The blocking worst case is therefore the sum of the budgets, multiplied by
the candidate-address count for connect and by the round trips for the
handshake. The difference is structural: a blocking connect has no
cancellation point to hang a shared deadline on, and giving it one would
need a non-blocking socket and a poll loop, which is not what that half is
for. A blocking caller who needs a ceiling on setup supplies a send ceiling
(see "Send ceiling"), which clamps each of these budgets as it is armed.

## Async setup deadline

`AsyncDeadline` is one shared deadline across DNS, connect, TLS handshake,
banner read and initial EHLO. It lives only until `connect_impl` returns;
established connections use the per-operation timeout. `starttls(...)` on an
established connection uses the per-operation timeout because it is an
explicit command, not setup.

The deadline measures on `tokio::time::Instant`, not `std`'s. Every timeout
it hands out is a `tokio::time::timeout`, and a deadline reading a different
clock from the timers it arms disagrees wherever Tokio's clock is not the
system one: under `start_paused` test time it never expired.

Setup error handling calls `abort()`, which has its own teardown bound (see
"Teardown"), so the wall-clock bound a caller of the async connect sees is
the setup deadline plus at most that teardown cap.

## TLS handshakes are always bounded

**A TLS handshake is never unbounded, whatever the timeout.** `timeout(None)`
means "do not time out my SMTP conversation", not "let a TLS negotiation
hang", and `AsyncDeadline::new(None)` yields no slack, which alone would
park an unanswered `ClientHello` forever.

The async handshake goes through `AsyncNetworkStream::upgrade_tls_until`,
which replaces an unbounded deadline with a fresh
`DEFAULT_TLS_HANDSHAKE_TIMEOUT` (30s, `client/mod.rs`) for the handshake
alone. That covers explicit STARTTLS (through `upgrade_tls`) and the
implicit-TLS leg of `connect_until`. The default substitutes for a missing
timeout only: a configured one is used as given, shorter or longer, so the
default is neither a floor nor a second timer, and no timer is nested inside
another. `starttls` is not wrapped in a per-operation timer of its own.
Everything else under `timeout(None)` stays unbounded except teardown.

The default is 30s because it sits an order of magnitude above a healthy
handshake (two round trips plus platform certificate verification, which can
include revocation fetches) yet far below RFC 5321's five-minute command
timeouts, so it does not fail a working server on a poor link.

The blocking half applies the same rule through socket timeouts, since its
handshake blocks on the socket:

- **Explicit STARTTLS** (`SmtpConnection::upgrade_tls_bounded`): with a
  configured timeout, the armed `SO_RCVTIMEO` / `SO_SNDTIMEO` govern it; with
  none, the driver arms the default for the handshake and restores the
  unbounded setting afterwards.
- **Implicit TLS at connect** (`NetworkStream::upgrade_tls_bounded`): runs
  before `set_timeout` has armed the socket, so the dialer arms the
  configured timeout itself for the handshake, or the default when none is
  configured, restored to unbounded afterwards.

Both are per-read bounds, like every blocking timeout, not a shared
deadline. The socket-free tests read back the armed timeouts on the
transcript stream; a real stalled handshake needs a socket and stays out of
scope.

A blocking handshake that runs into the socket timeout is classified
`Timeout` (`error::tls_handshake`), matching the async half's "TLS handshake
timed out"; any other handshake failure stays `Tls`. On a blocking socket
`HandshakeError::WouldBlock` can only mean the armed timeout expired. That
arm cannot be built without a live handshake, so only the source-chain
timeout detection is tested.

## Blocking address resolution

Blocking resolution is bounded by `resolve_within`. `ToSocketAddrs` has no
timeout parameter and `getaddrinfo` cannot be cancelled, so with a
configured timeout the resolution runs on a helper thread and the caller
waits at most that long; each connect attempt then draws its own budget.
With `timeout(None)` resolution runs inline, unbounded, unless a send
ceiling is active: the time left then bounds it and it moves to the helper
thread like a configured timeout. The helper thread is
why the blocking connect path requires the address value to be
`Send + 'static`.

**A resolution that exceeds the bound leaves its helper thread running**
until the OS resolver returns or gives up, after which the thread drops its
result and exits. A stalled resolver therefore leaks one thread per
timed-out attempt for the length of the stall.

## Write timeout

The configured timeout bounds one write that makes no progress, never the
whole transfer, in both halves. The blocking half gets that from
`SO_SNDTIMEO`, which is per `write(2)`. The async half re-arms its
`tokio::time::timeout` around each write that accepted bytes. One timer
around a `write_all` of the whole body would make the bound a function of
message size and link speed rather than peer health: a 12 MB message over a
5 Mbit/s uplink needs about 19s, and the async half would time out a healthy
upload in the body write with every accepted recipient left uncertain. A
stalled peer still times out; a slow but progressing upload does not. A
`SetupDeadline` budget still shrinks across the loop.

**The configured timeout puts no total bound on a body upload, by design.**
A peer that accepts one byte per timeout period keeps a send alive
indefinitely, which is the rule above, not a hole in it. Bounding the whole
transfer would need a second, size-aware budget, and any value the transport
picked would fail exactly the healthy slow uploads the loop exists to keep.
A reply differs because it has a size cap (`MAX_RESPONSE_BYTES`), so a
per-reply deadline is expressible; a body has no ceiling. A caller who knows
what the message size makes reasonable supplies the bound itself, as a send
ceiling.

## Send ceiling

A send ceiling is a caller's overall deadline for one send. It is not a
timer around the send. Dropping a send future, or abandoning a blocking
call, discards its transmission evidence, so a caller could no longer tell
a timeout before submission from an unanswered final reply. Each wait the
send makes is instead clamped to the time left, or bounded by it where the
transport otherwise leaves it untimed, and an expiry fails as the ordinary
timeout of the phase it interrupts. It classifies exactly as a
per-operation timeout there: before the body's terminating dot nothing was
submitted, after it acceptance is uncertain and the error keeps `Reconcile`
(a batch send reports the recipients uncertain). Zero time left is a
timeout, never a zero socket timeout, which would block forever. Without a
ceiling every path in both halves behaves as before.

### Async

`Submission::submit_before` takes an optional overall deadline for one
submission. `within_send_ceiling` (`client/async_net.rs`) scopes it as a
Tokio task-local, and every wait the async half makes on the calling task
reads it:

- **Already bounded waits** (`with_timeout`, and every `AsyncDeadline`
  through `remaining`): clamped to the time left, so each gets whichever of
  its own budget and the ceiling ends first.
- **Otherwise untimed waits** (`untimed_within_send_ceiling`): outbound and
  inbound bandwidth admission under a per-operation budget, pool admission
  (`Pool::connection`), and an OAuth token refresh.

Pool checkout and dialing run on the calling task, so the ceiling reaches
them. Work the pool spawns (discard, recycle) does not see it, and needs no
bound from it.

### Blocking

`Transport::with_send_deadline` (blocking `SmtpTransport` and
`LmtpTransport`) runs a closure under an optional `std::time::Instant`
deadline. `within_blocking_send_ceiling` (`client/ceiling.rs`) scopes it as
a thread-local: a blocking send makes every wait on the calling thread, so
the thread is the same scope the task is for the async half, and no
signature between the transport and the socket has to carry the deadline.
The scope therefore bounds every blocking transport called inside the
closure, not only the receiver. A nested scope takes the tighter deadline
and restores the outer one when it ends. Each wait reads it:

- **Address resolution** (`resolve_within`): clamped, and moved to the
  helper thread even under `timeout(None)`.
- **Connect**: each candidate address re-reads the time left for its
  `connect_timeout`, so a run of dead addresses cannot spend past it. The
  Unix-socket connect is clamped the same way.
- **TLS handshakes**, implicit and STARTTLS: the handshake bound (the
  configured timeout, or the default under `timeout(None)`) is clamped when
  armed, and the configured setting restored after it.
- **Reads**: before each syscall the per-reply remaining budget is clamped,
  and an unconfigured read is armed with the time left; the reply reader
  restores the configured value, unbounded included, when the reply ends.
- **Writes**: each `write(2)` is armed with the configured `SO_SNDTIMEO`
  clamped to the time left, and the configured value is put back after it,
  so a later send without a ceiling never inherits a clamp.
- **Bandwidth admission** (`WireMetering::blocking_admit_within`): bounded.
  `BandwidthBudget` has no deadline-aware blocking admission, so under a
  ceiling the adapter drives reserve, wait and offer over the public
  reservation API, parking until the slot or the ceiling, whichever is
  first. A cap lifted mid-wait is noticed when that park ends rather than at
  once, never later than the ceiling. Without a ceiling `blocking_admit` is
  called unchanged.
- **Pool admission** (`Pool::connection`): the condvar wait becomes a
  `wait_timeout` on the time left, re-read after every wake.
- **OAuth token resolution** needs nothing: the blocking half only reads the
  token source's non-refreshing snapshot and never waits.

What the blocking ceiling cannot cut short:

- **One syscall at a time.** Each socket timeout is armed with the time left
  when the syscall starts. A call that spans several syscalls under one arm
  can overrun the ceiling by up to that much per further syscall: a TLS
  handshake (native-tls drives the socket itself, so it is armed once for
  the whole handshake) and a TLS record read beneath one `read`.
- **A timed-out resolution's helper thread** stays parked in the system
  resolver until it returns (see "Blocking address resolution"); the caller
  is released at the ceiling, the thread is not.
- **The pool's idle worker** and its replenishing dials run on their own
  thread and never see a caller's ceiling.
- **A checkout probe** (`test_on_checkout`) that runs into the ceiling
  discards the connection it probed, exactly as a per-operation timeout of
  the probe would.

## Bandwidth admission and the timeout

Re-arming covers a slow link but not a bandwidth cap: from inside the loop,
a write held back by the cap and one held back by the peer both take long.
Each write iteration therefore has two phases. Admission comes first, before
the timeout is armed: `admit_outbound_within` reserves against the outbound
schedule every connection of the transport shares and waits for its slot
(see "Bandwidth metering"). The socket write then runs under the timeout
against the allowance admission installed and never consults the schedule
again. A wait the crate imposes at the consumer's request is never charged
to the budget that judges the peer, and a peer that accepts nothing always
reaches its timeout. A short successful write finishes the grant with the
accepted count; the next iteration reserves again. A throttled upload still
takes as long as the cap says, it does not fail.

The timeout guarantee therefore reads: a write that makes no progress times
out once admitted. Admission waits for reservations already issued on the
shared schedule, which can belong to other pools or protocols, and retuning
a finite cap keeps those reservations, so the current cap and the pool's
connection count alone do not bound that wait. Under a per-operation timeout
admission is untimed: it is the cap, not the peer.

The write loop matches on which budget applies:

- **`PerOperation`**: bounds one write's dealings with the peer, so
  admission runs entirely outside it.
- **`SetupDeadline`**: an absolute ceiling shared by DNS, connect, TLS,
  banner and EHLO. Waiting outside it would wait past it, so admission is
  bounded by the slack left on the deadline, and admission that cannot come
  inside it fails as a setup timeout. An unoffered current tail can be
  refunded; offered grants stay charged. The write and flush that follow
  re-read the slack, because `with_timeout` resolves a `SetupDeadline` when
  it arms the timer, and a remaining duration computed once and reused
  across wait and write would hand back the same overrun in smaller pieces.

There is no third budget shape: `teardown_budget()` builds a `PerOperation`
value and applies it to `stream.shutdown()`, never to a write.

## Per-reply read deadline

The configured timeout bounds one reply, not each line of it. The natural
read unit on each side is smaller than a reply, so a multi-line reply armed
per line would let a peer trickling one line per period stretch one reply to
`MAX_RESPONSE_BYTES / line` times the timeout. Both drivers keep a cumulative
remaining peer-time budget for the whole reply:

- **Async**: before each buffer fill the reader admits an inbound
  reservation outside the timer, then spends only the time awaiting peer
  I/O. Individual reads never reset the remaining duration. A setup deadline
  stays absolute and includes admission.
- **Blocking**: the stream re-arms `SO_RCVTIMEO` before each syscall after
  admission and spends only syscall time, so several `fill_buf` calls cannot
  reset the reply budget. The configured socket timeout is restored when the
  reply ends. Zero remaining time fails rather than setting a zero socket
  timeout, which would block forever. A send ceiling clamps each re-arm.

## Teardown

Teardown returns in bounded time on every path, by different means in each
half. The async `abort()` is bounded by the operation timeout or the
teardown cap, whichever is smaller. `poll_shutdown` on a TLS stream sends
`close_notify` and waits for the peer's, so an unresponsive peer would
otherwise hang the caller after the timeout that already fired, and
`Pool::shutdown` waits for its concurrent closes. The cap
(`TEARDOWN_TIMEOUT`, 5s, in `async_connection.rs`) is independent of the
configured timeout because `timeout(None)` means "do not limit my protocol
operations", not "hang forever tearing down a connection I have finished
with".

The blocking `abort()` has no such bound and needs none: `Shutdown::Both` on
a blocking socket is a syscall that returns immediately.

## Bandwidth metering

All four builders expose `bandwidth_metering(sink, Option<BandwidthBudget>)`.
The optional `bifrost_net_core::MeterSinkHandle` records successful
plaintext bytes, and a missing budget creates an unlimited one. Cloned
configurations and every connection built from them share the budget,
across pools too, and callers can hand the same budget to separate
transports. `UNLIMITED_BANDWIDTH` stays exported as the legacy atomic
encoding; budgets use `None` for unlimited.

`WireMetering` holds only the optional sink and the shared budget. The
reservation, refund and retune rules, and the throughput bound they give,
belong to the budget (see [net/admission.md "Bandwidth
cap"](../net/admission.md#bandwidth-cap)). The SMTP adapter adds these
rules:

- Both directions reserve before I/O, and each stream holds at most one
  admission per direction.
- Reads wait for admission, offer the reservation and limit the read buffer
  to its grant before touching the peer, so a fresh connection's first read
  waits behind outstanding inbound reservations.
- Pending TLS writes keep the original offered length across retunes, as
  native-tls retries require, clamped only to a shorter buffer the caller
  re-polls with.
- Ready admission installs a grant, and polling the peer only borrows the
  inner stream, leaving the grant available for completion.
- Async admission uses a private exhaustive inbound/outbound selector, so
  extending the shared bandwidth vocabulary cannot add a panic fallback.
- Blocking admission delegates to `BandwidthBudget::blocking_admit`, which
  parks the thread until its slot is due and needs no Tokio runtime; under a
  send ceiling the adapter's own bounded loop replaces it (see "Send
  ceiling").

IMAP submission and IMAP connections share the account meter and one
`BandwidthBudget`, including its inbound and outbound schedules.
`set_bandwidth_cap` updates that shared budget, so traffic on either
protocol contends with the other and sees live cap changes.

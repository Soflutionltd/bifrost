# SMTP test harness

This page covers how `bifrost-smtp` tests its protocol and both I/O
adapters without sockets: the core harness, the conformance suite, the
in-process `Transcript` peer, and the pool-level tests. What the tests pin is
stated at each rule on the other pages.

## Core and conformance layers

Tests sit in two layers. The core tests in `client/core/core_tests.rs`
drive the transaction machine with a scripted list of outcomes and record
its op stream, so window reply accounting, coalesced replies,
RSET-and-keep, abort on I/O failure, LMTP per-recipient final status and
BDAT sequencing are each pinned once, where the rule lives, with no I/O.
`client/session.rs` tests TLS-effect ordering without a handshake, and
`client/reply.rs` tests chunk splits, caps, UTF-8 and EOF.

`client/conformance.rs` defines the session and send transcripts once and
runs each through both adapters when `tokio` is enabled, blocking only
otherwise. It covers both SCRAM server-final shapes, token resolution,
STARTTLS refusal and injection, capability refresh, envelope validation and
parameters, PIPELINING windows and coalesced replies, DATA and BDAT framing,
recipient lanes, EOF evidence, reset and abort decisions, and LMTP drain
retirement and stream state, including sequential and pipelined recipient
read failures and split-CRLF body chunks. The shared tests call the real
connection entry points; their adapter facade only forwards calls. The
connection files keep private I/O, certificate, timeout, cancellation and
standalone lifecycle tests.

### Aimed failures

A scripted outcome list alone cannot reach every boundary: writes and group
boundaries consume the next scripted failure, so a failure meant for a later
boundary is swallowed by the first non-reply op. The core harness also
takes an aimed failure, `Harness::aiming(Aim)`, matched against the op
stream rather than queued:

- **`Aim::Position(n)`** fails the nth op.
- **`Aim::Kind(selector, nth)`** fails the nth op matching a selector: an
  op tag (`OPEN`, `CLOSE`, `DRAIN`, `READG`, `READ`, `BODY`, `BDAT`,
  `ABORT`) or a `W:` prefix matched against the rendered write, so
  `Aim::Kind("W:RSET", 0)` names the reset write.

The replies before the aimed op are untouched, so the machine reaches the
boundary in the state production would. Aimed failures reach
`OpenReplyGroup`, `CloseReplyGroup`, `CloseLmtpDrain` and the epilogue's
`RSET` write.

### Requested versus performed ops

A requested op is not a performed op, so each adapter's conformance run
also observes the stream state after the exchange, not only its result:
`Broken` after an aborting failure, `Ok` restored at a group close,
`Broken` and retired after a clean LMTP batch drain (`restore_ok: false`),
and `Ok` plus retired after a direct LMTP drain. These bite against an
adapter dropping the op it targets.

Asserting `has_broken()` after an abort does not bite against removing
`abort()`'s own `set_state(Broken)`, because the shutdown it also performs
sets `Closed`, which fails `verify()` as well. It is sharp only against the
adapter dropping the op entirely.

## The Transcript peer

`test_support::Transcript` is the in-process scripted peer both connection
drivers test against. `test_support` binds no `TcpListener` or
`UnixListener` and spawns no threads; timed async peers use Tokio timers
under paused test time. A transcript is a greeting plus an ordered list of
`expect(client_bytes, server_bytes)` steps, with these properties:

- Each client write must match one step byte for byte, so which commands
  share a write is pinned, not just command order.
- Server bytes become readable only after their step's write.
- Reads hand out at most one reply line. Otherwise a `BufReader` prefetches
  a whole pipelined reply group and a driver that skipped replies would
  pass. Writing while replies are pending is an error, which is how window
  drain and LMTP surplus-final desyncs are detected.
- `expect_coalesced(...)` delivers one step's replies as a single segment,
  the way a peer's TCP stack coalesces adjacent replies, driving the same
  surplus-detection path production has.
- `expect_generated(...)` derives the reply from the written bytes. The
  SCRAM exchange uses it to echo the client nonce, check the once-decoded
  client-final and return a valid server signature on an enhanced `235`.
- `expect_then_close(...)` answers with the given bytes, possibly a
  truncated line, and hangs up: reads report EOF once the bytes are gone,
  and later writes fail as to a closed socket. A truncated reply must
  surface as an `incomplete SMTP response` network error, never a hang or a
  provider contract violation.
- `expect_then_stall` and `Transcript::silent()` accept and never answer;
  reads park with no waker, so only the caller's timeout or cancellation
  resumes the task, under `start_paused` time.

The line cap test scripts a well-formed but overlong greeting: a line of
garbage fails to parse whether or not the cap is enforced, so it would pin
nothing about the cap.

`test_support::StalledPeer` is the same idea one layer lower: a bare
`AsyncRead` / `AsyncWrite` that swallows every byte and parks every read,
for setup-deadline cases whose traffic is not scriptable, such as an opaque
TLS `ClientHello`.

### Channel binding without TLS

The transcript stream has no TLS, so `peer_certificate_der()` is `None`
under test. A test-only seam on `AsyncNetworkStream`
(`set_test_peer_certificate_der`, surfaced as
`AsyncSmtpConnection::from_transcript_with_peer_certificate`) injects a DER,
so the channel-binding gate is pinned in all three directions: a usable
certificate selects the PLUS mechanism, an unusable one is a hard error with
no fallback AUTH, and only an absent one falls through to a weaker
mechanism.

## Transport and pool tests

Pool-level tests park a transcript-backed connection directly
(`Pool::park_for_test`) and drive the public entry points through it, so
LMTP retirement and SMTP reuse are pinned end to end without dialing.
`hermetic_transport_tests.rs` covers blocking and Tokio message sends,
blocking raw sends, and cloned blocking transports sending from two threads
before reuse on the main thread, using a barrier and one pool slot, with no
sleeps or sockets.

The Unix-socket case pins the routing decision, builder wiring plus the
TLS-over-Unix refusal raised inside `connection()` before any dial, since
the kernel's socket is not provable in-process. The pre-AUTH refusal ladder
runs against a transcript that scripts no AUTH step, where an AUTH command
reaching the wire fails the write instead of producing the policy error.

A real TLS handshake is out of scope: the STARTTLS transcripts follow the
upgrade to the handshake boundary (command written, positive reply read)
and stop there.

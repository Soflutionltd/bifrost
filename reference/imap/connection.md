# Connection, driver and command exchange

This page covers one IMAP connection: the driver task that owns the socket,
how a command is admitted, encoded, committed, sent and answered, how a
pipelined batch is routed, when a connection retires, and where transmission
evidence comes from. Wire vocabularies, decoding and capability authority are
on [protocol.md](protocol.md); how those errors become `AccountError`s is on
[errors.md](errors.md).

## Driver-owned I/O

One tokio task owns the socket, the parser state and a watch channel that
exposes connection state. `ImapConnection` is a cheap internal handle around
the driver: its methods take `&self` and talk to the driver over channels.
The driver model is what makes cancellation safety, atomic stream upgrades
(STARTTLS, COMPRESS), typed event draining without contending with command
I/O, and streaming FETCH without raw stream access possible. There is no
boxed-transport escape hatch: the transport is `tokio::net::TcpStream` plus
an optional `tokio_native_tls::TlsStream`.

`DriverTask` keeps its join handle for close and an exit slot for retained
session leases. `DriverScope` destroys the driver future and transport before
it publishes exit or releases those leases, including on abort before first
poll, panic and runtime teardown. Driver lifetime, retained leases and their
teardown-order tests live in `connection/driver/task.rs`.

### Connection setup

`driver/setup.rs` runs the greeting, initial CAPABILITY and STARTTLS in the
driver task before the command loop starts. Readiness publishes the first
state snapshot before returning the handle. A guard aborts the task if the
readiness wait is cancelled, and setup failures join teardown before
returning, so retained pool leases cover bootstrap too.

The greeting and the initial CAPABILITY each get a fresh setup timeout and a
cumulative peer allowance. The STARTTLS command, TLS handshake and
post-upgrade CAPABILITY share a combined budget of three timeouts and one peer
allowance. A slow but progressing server keeps its time while every path,
bandwidth admission included, stays bounded. Absolute expiry uses socket
progress to tell `Unsent` from `InFlight`. Greeting ALERTs go to the driver
event sink, and only the STARTTLS stream swap publishes encryption. An
enterprise user expects interrupted account setup to release its connection
and permit a retry, with evidence of the setup commands that reached the
server.

### Connection telemetry

Each dial allocates a process-local `connection_id` before opening the
socket. The `bifrost.imap.connection` span sits under the account's
`bifrost.imap.pool` span when there is one, else at the root, and the driver
holds it through greeting, pooled use, IDLE and teardown, so support can
correlate a retired session with every operation that used it.

Command-channel trace events have that id and the issuer span, and no
command arguments:

- **`enqueued`**: admission to the channel
- **`claimed`**: transfer to the driver
- **`wire_dispatch`**: the first-write gate, after live-state checks and
  bandwidth admission; it records the commitment to dispatch, before the
  socket reports transmission. A locally refused command or a non-wire request
  can be claimed without dispatch, and a pipeline records one dispatch for its
  first write.

### The read loop

Every active exchange reads through `driver/read_loop.rs`. Its `LoopPolicy`
admits the exchange's command tags, identifies the terminal completion,
disarms the effects of a command whose literal was answered by a premature
tagged `OK`, and chooses whether untagged responses go to the consumer or are
published as events. A foreign tag retires the connection, including during
IDLE. A pipeline's sent tags stay admitted after their completion; a tag for a
command not yet sent is rejected. `ReadLoop::next` returns after every frame,
so IDLE re-enters its biased `DONE` select even when the peer keeps buffered
events coming. Shutdown LOGOUT goes through the same encoded command sender
and reads through LOGOUT's required BYE to its own tagged completion, bounded
by `LOGOUT_DRAIN_TIMEOUT`.

Before the nom parser runs, `WireReader` asks a framing pre-check whether the
buffer holds a whole response, because the parser runs in `complete` mode and
cannot tell truncated from malformed. The pre-check answers complete, need
more bytes, or unreachable. Unreachable is a literal count this process can
never be handed the octets for: above the RFC 9051 `number64` ceiling, above
`usize` on a narrow target, or a chain of counts whose running offset leaves
the addressable buffer. It is `ProviderFailure::Parse` (connection-fatal)
rather than "need more bytes", which would park the read loop until the peer
closed. The bound matches `codec::decode::literal`, so the pre-check never
accepts a count the decoder rejects or rejects one it takes.

The literal marker parser (`codec/literals.rs`, `literal_marker_at`) is shared
by that pre-check and by the encoder's walk over caller-written SEARCH, SORT
and THREAD criteria. It answers a counted marker (count `<= i64::MAX`), a
well-formed marker above the `number64` ceiling, or not a marker. The read
path treats the middle answer as fatal framing; on the criteria walk it cannot
arise, because the validator has already refused a count whose payload is not
inside the criteria. A digit run too long for `u64` is not framing and goes to
the decoder. The encoder never scans its own output (see
[One command path](#one-command-path)).

### Read buffers

FETCH body and binary fields use `bytes::Bytes`. `WireReader` handles the read
allocation by response size:

- **Under 4096 bytes**: parsed with owned literals; a consumed-prefix offset
  advances, and the unread suffix is compacted in place only once the
  consumed prefix passes half the buffer capacity, so many co-read small
  responses do not move the suffix once each.
- **Larger**: the backing transfers to the parser, copied only when capacity
  exceeds twice the frame length. Co-read suffix bytes move to a separate
  read buffer of at least 8 KiB.

Literals under 4096 bytes or under a quarter of their frame are copied into
independent storage; large proportionate literals keep slices without copying.
Each shared FETCH literal therefore pins at most eight times its payload in
backing capacity (frame at most four times its length, allocation at most
twice the frame). Standalone parser entry points that receive only `&[u8]`
copy literal data to return owned `Bytes`; callers with owned backing use
`parse_response_bytes`. Generic string fields always decode into owned
values. A response is still fully framed and parsed before it is
emitted, so a literal is never streamed incrementally (see
[protocol.md "Streaming FETCH"](protocol.md#streaming-fetch)).

## One command path

Every IMAP command, APPEND and MULTIAPPEND included, is a `types::Command`,
encoded by one encoder (`codec::encode::encode_command`) into one form
(`WireCommand`) and written by one sender
(`driver::wire_send::send_wire_command`). There is no second payload type,
encoder or send path.

`WireCommand` is a list of segments, each a list of `Bytes` chunks. Every
segment but the last ends exactly on a synchronizing literal marker (the last
holds the trailing syntax and CRLF, and a literal-free command is one
segment): the sender writes every chunk
of a segment, flushes once, and waits for `+` before the next one (RFC 3501
section 4.3). The boundaries are structural: `CommandWriter` records each one
as it emits the marker, so no code rescans encoded bytes, and marker-shaped
bytes inside a literal payload cannot be mistaken for a boundary.

`CommandWriter` is the one place literal framing is decided:

- **`string(data, utf8)`** makes the quoted-versus-literal choice. Printable
  ASCII is quoted, plus valid UTF-8 in UTF-8 mode; control characters and DEL
  are always a literal. NUL is refused when the whole command is finished, so
  mailbox and metadata identities are never rewritten.
- **`literal` / `literal_bytes`** choose the `+` modifier once, from the live
  `EncodeOptions`: LITERAL+ any size, LITERAL- and rev2 up to 4096 octets (RFC
  7888 sections 4 and 5, RFC 9051 section 4.3). A non-synchronizing literal8
  (`~{n+}`) additionally needs an advertised BINARY on a non-rev2 connection
  (RFC 7888 section 6, RFC 9051 section 9); synchronizing literal8 is
  available wherever literal8 itself is.
- **`literal_bytes`** takes a payload by reference count, which is how a
  message body reaches the socket uncopied.

Admission establishes capability prerequisites, the encoder chooses the
representation, and the writer owns markers and segment boundaries.
`WireCommand`'s `Debug` prints only its shape and `AppendMessage`'s only the
body length, so `?cmd` tracing cannot log a message or a credential literal.
Literal-free pipeline batches coalesce their chunks into one unsegmented
`WireCommand` (`WireCommand::coalesce_unsegmented`) and still pass through
`send_wire_command`: one flush, no payload copy.

### Caller-written literals in raw criteria

Raw SEARCH-family criteria are the one place literal syntax enters from
outside the encoder. `validate_search_criteria_crlf` judges the caller's
original markers first: a `{n+}` the connection cannot take is
`MissingCapability`, never silently rewritten. `write_criteria` then copies
every non-marker byte and every payload verbatim, skipping each payload by its
declared length, and re-emits only the marker through the writer (a `~{n}` as
literal8, so the literal8 rule applies). Two spellings can differ from the
caller's: a count with leading zeros is written canonically, and a `~{n+}` the
connection may not send non-synchronizing loses its `+` and becomes a segment
boundary. The account layer refuses caller literals in its provider query
before they get here ([search.md](search.md#provider-queries-and-blank-operands)).

SEARCH-family commands keep `SearchCriteria` through handle submission,
pipelines and encoding. Typed operands contribute their capability
requirements directly; only raw criteria use the literal-aware walk in
`codec/search.rs`, which skips quoted and literal operands. The handle checks
its snapshot for an early refusal; the driver checks live state before
sending, for every command of a pipeline too.

### Admission and requests

Command admission belongs to `connection/admission.rs`. The handle reports
snapshot refusals before submission (`MissingCapability`, worded
`<cmd> requires <cap>` for every capability gate; `InvalidState`;
`InvalidInput`). The driver reports changed session or capability
prerequisites as `StateChangedBeforeSend`. QRESYNC parameters and VANISHED
need a confirmed `ENABLE QRESYNC`; an advertised but not enabled mode is a
sequencing error (`InvalidState`), not an unsupported operation. The encoder
validates syntax and chooses representation without deciding availability.

The handle's admission returns a `HandleAdmitted` proof that only
`connection::admission` can mint, and both doors onto the driver queue
(`submit_driver_command` and the IDLE send) require one. A live refusal at the
head of the queue therefore always means the session moved after the handle
admitted the command, never a permanent refusal the handle skipped.

`connection/request.rs` pairs each ordinary typed request with its command and
consumer once; handle submission and pipeline construction consume the same
requests. `execute_request` builds a relative deadline; `submit_request` keeps
an existing absolute deadline across authentication or APPEND preflight.
Streaming FETCH and SASL keep their own channel and negotiation state.
Ordinary FETCH and VANISHED-aware FETCH have different output types on
purpose; the pipeline's UID FETCH uses the same VANISHED-aware request as the
handle. Pipeline accumulators name consumer values with one `Result` added by
execution, so LIST and SEARCH do not get a second `Result` and fail their
downcast.

`Consumer::on_response` returns a declined untagged response at once. Both
driver routers publish it using the read frame's `code_emitted` flag, keeping
ordinary events ahead of a later transport failure without duplicating ALERT
or NOTIFICATIONOVERFLOW. Most consumers keep only their solicited payload.
SELECT, APPENDUID, COPYUID and mutation-evidence consumers keep responses
whose disposition depends on completion; their infallible `Finalized`
envelope keeps that evidence on NO and BAD as well as OK. Known LIST
notification markers are declined at receipt, in arrival order. An
enterprise user expects unsolicited mailbox observations to survive a failed
command and arrive once.

### Session legality

`CommandKind::legal_states` is the one table of which commands each session
state permits (RFC 3501 section 6 and each extension's section):

| State | Commands |
|---|---|
| Every live state | ID, CAPABILITY, NOOP, LOGOUT |
| NotAuthenticated | LOGIN, AUTHENTICATE, STARTTLS |
| Authenticated only | ENABLE |
| Authenticated or Selected | IDLE, mailbox commands, APPEND, METADATA, NOTIFY, QUOTA, ACL, COMPRESS, UNAUTHENTICATE |
| Selected | message commands |
| Logout | none |

The table is read twice, and the two reads report different facts. The handle
reads it to refuse a command the caller should not have issued
(`require_state(kind)`, `InvalidState`; `Pipeline::execute_raw` checks every
command of a batch, `idle()` checks IDLE). The driver reads it again at the
head of its queue (`prepare_command`, and `run_pipeline` for every command of
a batch before any byte); a refusal there means the session moved while the
command waited: `StateChangedBeforeSend`, or `Closed` with `Unsent` in Logout.
The driver's internal commands (setup CAPABILITY, the STARTTLS and COMPRESS
upgrades, and the transition CAPABILITY refreshes) run on the invariant that
their admission follows from state the driver owns; the check still runs.

Session history is read beside the table at both sites. RFC 5161 section 3.1
forbids ENABLE once any mailbox has been selected in the session, even after
CLOSE or UNSELECT. `ProtocolState::mailbox_selected` records that a SELECT or
EXAMINE succeeded, the snapshot publishes it, and
`CommandKind::refused_after_selection` names the commands it gates (ENABLE
only): the handle refuses with `InvalidState`, the driver with
`StateChangedBeforeSend`. UNAUTHENTICATE starts a new session and clears it
(RFC 8437 section 2).

### Pending command effects

Pending effects live in one tag-keyed map, `ProtocolState::pending`, shared by
regular and pipeline dispatch. A `PendingEffect` is authentication (LOGIN,
AUTHENTICATE), selection (SELECT, EXAMINE, with the mailbox), close (CLOSE,
UNSELECT), logout, unauthentication, or a NOTIFY registration (NOTIFY SET or
NONE, with its flags).

`arm_effect` inserts an effect only after preparation (legality, then
encoding) has succeeded and the caller has committed. `run_one_command` is
`prepare_command` then `run_prepared_command`, which arms; `run_pipeline` arms
each command only after the whole batch is prepared, immediately before its
write. A command refused before its first byte therefore cannot leave a
pending selection for the next command's tagged OK to complete.

An effect is consumed only by the tagged completion with its own tag, on OK,
NO or BAD. OK applies it; NO on a selection deselects and BAD does not (RFC
3501 section 6.3.1); otherwise a refusal drops it. A foreign tag changes no
session state: its critical response codes are emitted as events, then the
read loop fails the exchange before applying side effects, and the connection
retires. A pending LOGOUT keeps its tag: OK moves to `Logout` and NO or
BAD clears the attempt, so a later command's OK cannot end the session.

An own tagged OK that arrives before a required literal grant means the
command never ran: `ReadLoop::next` uses `LoopPolicy::early_ok_tag` to call
`ProtocolState::disarm_effect` for that tag before applying the response, on
both paths, and earlier pipelined commands keep their effects. Without this a
LOGIN whose credential literal never reached the server would move the
session to Authenticated. NOTIFICATIONOVERFLOW, tagged or untagged, clears the
live NOTIFY flags and cancels only pending NOTIFY entries. A successful
UNAUTHENTICATE clears the map with the rest of the session.

CAPABILITY advertisements (response-code form included) and ENABLED lists are
adopted on arrival, even when the enclosing command later returns NO or BAD;
the consumer reports the refusal without rolling them back.

## Exchange retirement

Every driver command arm (single command, upgrade, pipeline, IDLE) calls
`finish_exchange` before it publishes the state snapshot or answers the
caller, so retirement is one decision. It reads the typed framing the read
loop recorded on `ProtocolState` (`Untouched`, `Synchronized` or
`Desynchronized`), never inferring framing from an error variant. The
connection retires when:

- the exchange ended `Desynchronized`, including a pipeline that ended early
  with responses unread
- the session reached Logout, which also marks cases framing cannot express:
  a tagged LOGOUT OK, a failed mandatory post-transition capability refresh,
  an upgrade that poisoned the transport after its tagged OK, and a LOGIN or
  AUTHENTICATE whose tagged OK failed verification (an incomplete SCRAM
  exchange)
- the framing is not `Untouched` and the exchange's own error is
  desynchronization-class (`Error::is_connection_fatal`: `Protocol`, `Parse`,
  `FetchLiteralLimit`, `Internal` with exchange evidence), even when the last
  frame was the tagged completion, because a consumer that could not
  interpret a well-framed answer leaves the client unsure of server state

The same rule runs at dispatch completion (`retire_if_completion_unusable`,
which also covers the driver's internal commands) and over a completed
pipeline's per-command slots. Server refusals (NO, BAD), `ProtocolMissing`
and refusals before the first byte (`Untouched`) leave the connection
reusable. An enterprise user whose connection may be silently corrupt expects
a fresh connection, never the next command run on it. The shutdown LOGOUT
drain's error is discarded.

The command channel is the liveness signal: `ImapConnection::is_alive()`
reports whether the driver still owns the receiver, separately from RFC
session state, which can still say `Selected` after a socket failure.
Driver-side I/O loss, BYE, parse failure and desynchronization are
connection-fatal: the driver closes the command receiver and moves the
session to Logout before returning the error. The pool filters dead parked
members at checkout and never parks a dead returned one.

### The message view check

Each admitted driver checks the session's message view after applying a
response's session effects. A change retires the driver before it routes
that response or decodes the next one, including during IDLE and retained
selections. The exchange fails with a provider contract violation and
`InFlight` evidence. A changed view would otherwise make mail appear deleted;
what a view is and how the account pins one is on
[sync.md "Message views"](sync.md#message-views).

## Transmission evidence

Evidence for a failed write comes from socket progress, not from which write
failed. Every transport socket is wrapped at construction in
`stream::Tracked`, which counts the octets the socket accepts. It sits below
TLS and COMPRESS, because neither layer reports its own partial progress
(OpenSSL can push part of a record before `poll_write` returns `Pending`, and
a later poll can fail without ever returning `Ok(n)`).

The sender reads the counter when a command begins (for a coalesced pipeline
batch, when the batch begins, never reset between its commands) and stamps a
write or flush failure `Unsent` exactly when the counter has not moved, else
`InFlight` (`write_failure_evidence`). A saturated counter reads as progress;
handshake and control traffic can only inflate it, the conservative
direction. The rule rests on two invariants: a failed write retires the
connection, so nothing buffered above the socket is sent later, and COMPRESS
drains its sync-flush output inside a successful write, so no command
inherits undrained output. A stale pooled connection's first-byte EPIPE stays
`Unsent` (a plain retry), while a failure after any byte of a non-idempotent
command reconciles. Writes inside an already-started exchange (IDLE's `DONE`,
an AUTHENTICATE continuation reply) stay `InFlight`. How the account
translates this evidence is on [errors.md](errors.md).

## Admission, commit and withdrawal

A timed-out or cancelled command is decided by admission. Each wire command
(`connection/reply.rs`) is queued, claimed, committed or withdrawn,
arbitrated by compare-exchange on one state word shared by the caller's
`Pending` and the driver's `Reply`:

1. The submit helpers own the deadline, because only they know the phase.
   They reserve a channel slot under the deadline, re-check it, and only then
   send, so a deadline gone at or during admission submits nothing and is
   `Timeout` with `Unsent`.
2. The driver claims at the head of its queue, before `prepare_command`; only
   the claim can take the payload, so the driver never writes or answers a
   command it did not claim.
3. The driver commits (`CommitGate::commit`) just before it offers the first
   byte to the stream, after every refusal-before-send decision and before
   arming any pending effect (`commit_before_first_write` in
   `driver/wire_send.rs`). Answering commits too, so a won withdrawal is never
   written and never answered.

The window between claim and commit is the wait for the first outbound
bandwidth grant (see [Bandwidth admission](#bandwidth-admission)); the driver
races it against withdrawal. The commit point is the first offer, not the
first socket progress: once a byte is offered, TLS or COMPRESS may hold it
while the counter has not moved, and before it nothing can be buffered
anywhere (the previous command ended with a successful flush).

A caller that leaves before the commit withdraws the command: it is never
written, the evidence is `Unsent`, and the connection is not abandoned. A
queued command's payload (an APPEND's bytes, a streaming consumer and its
item sender) is released at once; a claimed one's is dropped by the driver
when it sees the withdrawal. After the commit, the driver completes the
exchange, and a caller that leaves with no answer in hand reports `InFlight`
and marks the connection `abandoned`. An answer already buffered when the
deadline fires wins the tie. Because answering commits, a refusal answered at
the instant the caller leaves can read `InFlight`; that window is accepted as
conservative. A reply dropped by a dead driver is `Unsent` when never
committed and `InFlight` once committed, and does not mark the connection
abandoned.

Every gated path commits this way: a regular command, a pipelined batch (once,
before the first byte of its first sub-batch), IDLE, and the STARTTLS and
COMPRESS upgrades (a COMPRESS withdrawn there closes its read boundary and
leaves the connection usable). Connection setup and the transition CAPABILITY
refresh have no admission cell. A withdrawn command's shell keeps its channel
slot until the driver dequeues it, so a channel full of withdrawn commands
behind a stalled head still blocks new admissions until their deadlines.

`PooledConn::drop` parks only a member that `is_reusable()` (alive and not
abandoned); otherwise the next checkout would queue behind the still-running
command and time out in turn. `Pipeline::execute(timeout)` and
`execute_dynamic(timeout)` use one deadline for admission and execution:
expiry returns `PipelineError::Timeout`, `Unsent` before the commit (reuse
kept) and `InFlight` for an unanswered committed batch (abandoned), with no
per-command results.

IDLE follows the same arbiter. Its admission races capacity against the
cancel token and the event deadline, and every departure that would send DONE
(an event, `Cancelled`, `Timeout`) first withdraws, returning with nothing
written when IDLE was never committed. A committed IDLE must complete DONE: a
DONE handshake that times out, or an `idle()` future dropped after the
commit, leaves the connection abandoned, while token cancellation that
completes DONE leaves it reusable (push re-IDLEs on it).

An abandoned connection's last handle aborts its driver (`ImapConnection`'s
`Drop`): closing the command channel cannot reach a driver blocked in a
committed exchange, so against a stalled peer it and its socket would
otherwise outlive every handle, unreachable by `close()`. A connection that is
not abandoned keeps the graceful path. `abort` only requests cancellation;
`terminate().await` is the guarantee `Account::close()` relies on.

The terminal best-effort LOGOUT, run when the last handle drops, is bounded
by `LOGOUT_DRAIN_TIMEOUT` (5s): it runs on a detached task, and an unbounded
drain against a stalled peer would leak the task and socket. The pool keeps a
join handle for each registered driver after its connection handle is gone;
`Pool::close` waits for the LOGOUT, then aborts and joins on expiry, dropping
the transport without the graceful exchange.

From the commit onward, cancellation safety comes from socket ownership:
dropping a caller's future does not cancel the wire exchange, and the driver
completes the command and keeps framing before taking the next one.

## BYE handling

An untagged `* BYE` is fatal in every read loop except single-command
dispatch servicing LOGOUT. RFC 3501 section 6.1.3 requires that BYE before
LOGOUT's tagged OK, so dispatch passes it to `LogoutConsumer` and keeps
reading for the completion; a missing BYE on tagged OK is `ProtocolMissing`,
and a tagged NO or BAD is the server's refusal. BYE stays fatal for APPEND,
pipeline batches, IDLE's `+` wait, IDLE and its drain, literal continuation
waits, and the terminal LOGOUT drain. During LOGOUT, a BYE with a critical
response code publishes the code's event and the distinct Bye event, once
each.

Every untagged response passes one prologue, `process_untagged_prefix`, which
emits critical response-code events before applying the BYE guard, so an
`ALERT` on a fatal `* BYE` is not lost when the error unwinds.
`short_circuit_on_bye` is private to the driver module and reachable only
through that prologue. Loops with no consumer to route to (IDLE and its `+`
wait, the post-DONE drain, the LOGOUT drain, and the continuation wait when no
pipeline is in flight) share their whole untagged arm as
`process_untagged_as_event`: prologue, then forward the response as an event
unless the prologue already published its code. They stay separate machines
below that arm, since they disagree on termination, the foreign-tag rule and
whether a continuation or greeting is fatal. Loops with a consumer call the
prologue directly, because their forward depends on classification.

The guard is fed by `ProtocolState::apply_side_effects`'s `SideEffectDigest`,
which is `#[must_use]` with a private `had_bye`, so a new loop cannot ignore
it. BYE is recognized from the status alone, so `* BYE [CAPABILITY ...]`
cannot be routed away by the capability arm. The error keeps the BYE text and
structured code (`Error::bye_with_code`), which the account maps to a
specific `RecoveryClass`. The prologue stamps the BYE with the serving
command's `TransmissionState`; every read loop reads only after writing, so
each passes `InFlight`, since an unstamped BYE would read `Unsent` and let a
non-idempotent command be retried blind. Command results are published to the
state watch before the caller's oneshot is answered, so a caller that sees
the result sees the matching snapshot.

## APPEND

APPEND and MULTIAPPEND are `Command::Append { mailbox, messages, multi }`,
encoded, validated and sent by the driver from live state at the head of the
queue like every other command. The handle (`append`, `append_message`,
`multi_append`) does only the client-side APPENDLIMIT check and submits
`AppendOne` or `AppendMany` with `AppendConsumer` or `MultiAppendConsumer`;
it makes no wire decision. Building bytes handle-side would freeze the mailbox
encoding, the RFC 6855 `UTF8 (` wrapper, the `+` markers and literal8
eligibility while the command waited behind another. APPEND is not
pipelinable: a batch does not run the APPENDLIMIT preflight, and the batch
router does not hand an untagged `* OK [APPENDUID ...]` to an APPEND consumer
that a head consumer claims first.

The encoder's APPEND arm (`commands/append.rs`) validates against live
options: `MissingCapability("MULTIAPPEND")` when `multi` lacks the
capability, `InvalidInput` for an empty or misshapen message list,
`InvalidAppendDate`, and flag-keyword errors; `\Recent` and `\*` are dropped
from flags. The mailbox uses `opts.utf8_mode` like every command. The body
form is chosen wrapper first:

- Once `UTF8=ACCEPT` is enabled, every message uses the RFC 6855 section 4
  `UTF8 (~{n} ... )` wrapper (active rev2 alone does not select it). Its
  literal8 is defined by RFC 6855 independently of BINARY, so a NUL-bearing
  body inside it needs no BINARY.
- Outside the wrapper a NUL-bearing body takes `~{n}` and requires an
  advertised BINARY (RFC 3516 section 4.4); active rev2 does not stand in,
  since it folds in only BINARY's FETCH side. Otherwise `MissingCapability`.

Bodies are not copied: `AppendMessage::data` is `Bytes`, carried by
`literal_bytes`. N synchronizing literals give N+1 segments.
`ImapConnection::append` borrows `&[u8]` and copies once into `Bytes`;
`append_message` takes an owned message and copies nothing, and every account
APPEND (draft create, the Sent copies) uses it. Local refusals have no
transmission evidence of their own (a missing `Attempt` reads `Unsent`), and
`StateChangedBeforeSend` is `Unsent` by construction.

### APPENDLIMIT preflight

APPEND resolves APPENDLIMIT (RFC 7889) before writing anything. The policy is
read in one place, `ServerProfile::append_limit` (`AppendLimitPolicy`), shared
by the profile, enforcement and the STATUS `APPENDLIMIT` item gate:

- `APPENDLIMIT=<n>` is `Limit(n)`, a global limit
- a bare `APPENDLIMIT` is `PerMailbox { global_ceiling }` and sends a
  preflight `STATUS <mailbox> (APPENDLIMIT)`
- a server advertising both keeps the number as `global_ceiling`, and
  enforcement applies the minimum of the two

The preflight and the APPEND share one absolute deadline. The STATUS reply is
read from `items` and `ambiguous`, since NOTIFY STATUS makes the solicited
reply wire-identical to a notification. The preflight's failures, and a
deadline that expires before submission, are restamped `Unsent` relative to
the APPEND: leaking the helper's `InFlight` or `Acknowledged` evidence would
send `DraftCreate` recovery down the reconcile path for a message no server
saw.

### APPENDUID

`AppendConsumer` and `MultiAppendConsumer` keep an untagged
`* OK [APPENDUID ...]` whole, in arrival order, remembering its index. On
success the tagged code wins and an unused untagged OK is surrendered as an
event; otherwise the untagged OK is the answer and is not republished. On
failure everything is surrendered.

A MULTIAPPEND's uid-set is believed only when it names exactly as many UIDs
as messages were submitted (`MultiAppendConsumer::new(submitted)`), counted
before anything expands, so `[APPENDUID 7 1:4294967295]` costs a
subtraction. A range may be written in either direction and expands
ascending. A count that disagrees discards the code as if the server had no
UIDPLUS: the messages were appended, so an error would invite a duplicating
retry. A single APPEND takes the first UID of the set unchecked: refusing it
would turn a draft with an identity into an unidentified success. A zero
APPENDUID epoch identifies nothing and yields no reference; the APPEND stays
acknowledged.

## COPYUID and the MOVE fallback

`CopyConsumer` and `MoveConsumer` handle an untagged `* OK [COPYUID ...]`
separately from the tagged code, because the tagged OK can carry its own code
(under QRESYNC typically `HIGHESTMODSEQ`, RFC 7162). `CopyResult` and
`MoveResult` have two fields, filled by `resolve_copyuid` on success:

- **`code`**: the tagged code when present, else the retained untagged OK's
- **`copy_uid`**: the COPYUID from the tagged code when that is COPYUID, else
  from the retained untagged OK

The retained untagged OK is consumed exactly when it supplies `copy_uid`;
when the tagged code is itself COPYUID, the untagged one is surrendered at its
wire position. For MOVE an untagged COPYUID is the expected shape (RFC 6851
section 4.3), though some servers tag it instead. `MoveConsumer` retains only
the first such OK, with its buffer position; a second is buffered as
ordinary. On a tagged NO the retained OK returns to the buffer at its
position, and EXPUNGE and VANISHED are surrendered after it.

`CopyUid` keeps the server's positional range correspondence rather than
normalized sets. A zero UIDVALIDITY stays representable; `validity()` admits
it to message identity only when nonzero. An acknowledged copy keeps its
committed folder effect even with unusable message detail, since retrying
could duplicate mail.

On servers without MOVE, UID MOVE falls back to COPY, STORE and UID EXPUNGE.
`MoveResult::code` mirrors the native path: the final UID EXPUNGE's tagged
code (under QRESYNC the source's new `HIGHESTMODSEQ`), else the COPY's;
`copy_uid` is the COPY's. The EXPUNGE uses `ExpungeConsumer::with_tagged_code`.
Once COPY is acknowledged, a later STORE or EXPUNGE failure returns
`MoveFallbackIncomplete { copy, stored_deleted, source }`; `attempt()`,
`response_code()`, `source()`, `with_attempt()` and connection fatality
delegate to the failed source, and its `fetches` carry the STORE's FETCH rows.
How the account records that partial commit is on
[mail.md](mail.md#the-move-fallback).

## Pipelines

A pipelined batch is admitted before anything happens to it. `run_pipeline`
refuses, over the whole command vector and before grouping or any byte:

- a command whose `CommandKind::pipelinable` is false (SELECT, EXAMINE, CLOSE,
  UNSELECT, LOGIN, AUTHENTICATE, LOGOUT, UNAUTHENTICATE, STARTTLS, COMPRESS,
  IDLE, ENABLE, APPEND), as `Internal`, since the `Pipeline` builder has no
  method for them
- a command the live session does not permit (`admit_live`), reported as
  `StateChangedBeforeSend`
- a command the encoder refuses

Every command of every sub-batch is encoded before the first byte, so no
refusal can follow an earlier sub-batch. The batch is admitted against one
snapshot, which holds because no pipelinable command changes session state or
encode options.

### Routing owner sets and sub-batches

`codec/classification.rs` owns the solicited response owner sets.
Classification and pipeline routing keys consume the same sets, and both
exhaustively match response variants. Routing keys are the connected
components of those sets restricted to pipelinable commands, computed once
and cached; submission looks up the key. Two commands share a sub-batch only
when no untagged response can be solicited by both, since head routing would
hand one's answer to the other. Commands that share a key:

| Key | Commands |
|---|---|
| `QUOTA` | GETQUOTA, GETQUOTAROOT, SETQUOTA |
| `SEARCH`, `ESEARCH` | the three search forms |
| `LIST`, `STATUS` | LIST, LIST-STATUS, STATUS |
| FETCH, `VANISHED (EARLIER)` | UID FETCH, sequence FETCH, EXPUNGE |

`CommandKind::UidFetch` alone is FETCH's VANISHED owner; sequence FETCH cannot
solicit it, but both FETCH forms share a component because their FETCH
responses are wire-identical, and UID FETCH overlaps EXPUNGE through
VANISHED. A classifier test checks every pair of pipelinable kinds with
distinct keys against `classify`, so a new shared row fails until the key
groups it. MYRIGHTS is the one same-key exception, below.

### Sending and result lanes

The send phase follows the encoded segments, never the negotiated literal
mode. A batch with no segment boundary is one coalesced write, flushed once;
otherwise `run_pipeline_batch` sends command by command through
`send_wire_command`, so a synchronizing literal is always granted before its
payload.

The batch result is per command, in three lanes (`PipelineEnd`). A refusal
before the first byte is the whole batch's error (`PipelineError::Driver`) and
nothing ran. Once on the wire, a failure that ends the batch never replaces a
result the server already gave:

| Lane | Command | Evidence |
|---|---|---|
| Completed | answered | its result |
| Outstanding | may have reached the server, unanswered | the failure, `InFlight` |
| Unsent | no byte written | the failure, `Unsent` |

Which commands may have been written is judged from the socket counter: every
command of an earlier sub-batch, every command of a coalesced write that moved
the counter, and in a command-by-command send every command before the
failing one, plus that one if the counter moved since it began. The failure's
own error is stamped against the counter read before the first sub-batch. A
batch that ended early retires the connection, since commands may be left on
the wire unread. Stamps go through `Error::with_attempt`, a no-op for
`Protocol` and `Parse`, so such a slot reads `Unsent` in either lane; both
are contract violations whose recovery does not depend on it.
`PipelineError::Disconnected` has the stamped error.

### Reading during a pipeline

A batch reads in two places with the same router. When sent command by
command, earlier commands' responses arrive during a later command's
continuation wait, so the routing tables are built before the send phase and
`wait_for_continuation` takes an optional `PipelineRouting`: an earlier
command's tagged response is its completion, its solicited untagged responses
reach its consumer, and side effects apply once at read time.

The command negotiating its literal is the exclusive upper bound on untagged
ownership: the server has not received it, so neither it nor any later
command can own a solicited response. Its own tagged NO or BAD is its
ordinary per-command result, not a batch error: the sender abandons the rest
of its bytes (the server would read them as a new command) and the batch
continues. Its own tagged OK there is the non-fatal `ProtocolMissing`,
recorded in its slot; the consumer is discarded rather than finalized,
because finalizing would report success for a command that never ran, and its
own NOTIFY registration is disarmed by tag. This is safe because the send is
sequential while a literal is synchronizing: only complete earlier commands
and this command's first line are on the wire. It keeps a NO for command 1
from being reported as command 2's failure, and a `* MYRIGHTS` solicited by
command 1 from becoming an anonymous event.

Outside a pipeline, the continuation wait gets its command's own tag
(`own_tag`) and separates three cases:

| Tagged reply before `+` | Meaning |
|---|---|
| Own NO or BAD | ordinary refusal, `Acknowledged`; remainder never written |
| Own OK | `ProtocolMissing` (non-fatal); effect disarmed; remainder never written |
| Any other tag | desynchronization, `Protocol`, connection-fatal |

A NO or BAD leaves the pending effect for normal processing (SELECT deselects
on NO, not on BAD). Under a pipeline, `ReadLoop` validates tags and applies
effects before the router assigns slots, reaching the same verdicts
(`early_ok_error` is the shared definition). A tagged reply at a later literal
of a multi-literal command (a MULTIAPPEND's second message) is accepted in
both modes: the sender ends every segment on its marker before waiting, and a
conforming server answers only at a marker (RFC 3502 permits a NO there), so
the wire is in sync. Only a server replying straight after a literal body with
no marker would desync it; making that fatal would drop the connection on the
legitimate mid-MULTIAPPEND NO. IDLE uses `wait_for_idle_grant`, which applies
the same three rules to IDLE's `+` with no literal to abandon, stamping
transport failures `InFlight`.

### Correlated owners: ESEARCH and MYRIGHTS

Untagged ownership normally goes to the head consumer (the first
still-active command eligible to own the response), with exceptions taken
first. An ESEARCH with a search-correlator names its command (RFC 4466, RFC
4731 section 3.1), so `correlated_esearch_owner` routes it to that command
when the tag is in the batch and `classify` makes ESEARCH solicited for its
kind: still active and below the ownership bound, deliver; already finalized,
drop it as surplus, since `classify` makes ESEARCH `Impossible` as an
asynchronous event. Head routing alone would hand a second search's ESEARCH
to the first search's consumer, and the second would report a spurious "OK
but no ESEARCH" omission. Any other ESEARCH (tagless, foreign tag, unsent
command, non-search command) takes the head path.

A `* MYRIGHTS` is correlated by mailbox (`correlated_mailbox_owner`), because
MYRIGHTS commands with distinct targets share a sub-batch so a folder
listing's rights probes cost one exchange. Two MYRIGHTS for one exact target
still split. No other kind is exempt (STATUS shares its key with LIST and
LIST-STATUS, whose answers name no single target, and a NOTIFY STATUS looks
like the answer). The match is exact mailbox identity
(`MailboxName::matches_mailbox`), never case folding: the unique command whose
target equals the response mailbox is found over the batch, then its state
decides (finalized drops, active and received delivers, unsent or no unique
match takes the head path, where each consumer still checks the mailbox). An
answer spelled differently leaves that command's rights missing
(`ProviderFailure::Missing`), never assigns another folder's. The account
reaches this through `ImapConnection::my_rights_batch`: one runtime-sized
batch, one deadline.

### Literal budgets in a pipeline

Pipeline response reads and continuation waits enforce the strictest
remaining literal budget among eligible active consumers (commands already
sent), excluding completed and unsent ones. Single-command literal
negotiation uses its consumer's budget; IDLE has none. The budget rules
themselves are on [protocol.md "Streaming FETCH"](protocol.md#streaming-fetch).

## Configuration and connect

`ImapConfig` centralizes TLS mode (Implicit, StartTls, None), connect and
command timeouts, keepalive and an optional native-tls connector. Ports
default per mode (993, 143, 143). Public constructors are `tls`, `starttls`
and `plaintext`; builders cover port, timeouts, keepalive disablement and
custom connectors. Session caps are on [account.md](account.md#session-pool).

Internally, `connect_authenticated_metered(credentials, policy, meter,
budget)` composes connect, STARTTLS if needed and `authenticate_best` for the
factory, returning `(ImapConnection, AuthOutcome)`. Pool dials register the
connection between connect and authentication, then initialize QRESYNC.
Direct setup guards the post-spawn keepalive command as in flight;
cancellation there marks the connection abandoned, so dropping its last handle
aborts the driver.

Local driver requests that send no IMAP command are bounded like wire
commands, with one deadline for queue admission and the reply.
`set_keepalive(keepalive, timeout)` takes a caller timeout (the configured
command timeout from the pool dial and direct setup), and every failure,
expiry and a dead driver included, is `Unsent`, since a socket option
transmits nothing. Internal raw protocol operations take an explicit
`Duration` or document their timeout policy. `peer_certificate_der(deadline)` runs under the
authentication attempt's deadline and reports expiry as `Timeout` with
`Unsent`, never as an absent certificate, which would walk the SCRAM ladder
down from the `PLUS` rung.

Connect-time STARTTLS requires an unauthenticated greeting and an advertised
`STARTTLS`. A cleartext PREAUTH greeting is refused as `StartTlsUnavailable`
before any command, since RFC 9051 requires closing an already authenticated
cleartext session. It maps to `Authorization(PolicyBlocked)`, with a
diagnostic that the required upgrade is unavailable in this session, covering
both causes. `is_encrypted()` updates when the TLS stream is installed.

### Session transitions refresh capabilities

STARTTLS, a successful LOGIN or AUTHENTICATE, and a successful UNAUTHENTICATE
each owe a CAPABILITY refresh, which the driver runs inside the same claimed
command (`required_capability_refresh` in `driver/upgrade.rs`) before it
publishes the snapshot or answers. No command is encoded against the
pre-transition set. The refresh has no admission cell: it cannot be withdrawn,
dropped or refused while the transition stands committed, and a caller leaving
during it left a committed command (`InFlight`, abandoned). Its bandwidth
wait is past the commit, so it is not a withdrawal window. LOGIN, AUTHENTICATE
and UNAUTHENTICATE skip it only when their own tagged OK has
`[CAPABILITY ...]` (`ProtocolState::take_transition`); a list seen earlier
can precede the credentials and does not count. Any refresh failure retires
the connection (Logout, command channel closed before the answer) and
returns the refresh's own error, whose evidence describes the refresh; the
only recovery is a fresh connection.

## Bandwidth admission

The account budget is shared by every leg; how it is resolved is on
[account.md "Bandwidth"](account.md#bandwidth). On the wire, `WireReader`
admits above TLS and COMPRESS. Each read offers at most its grant, including
bounded inflation output; each write reserves before offering a bounded
plaintext slice. Inflation drains retained decoded output even with empty
compressed input, so a small grant cannot strand received bytes. There is at
most one outstanding reservation per direction. Short success finishes with
the actual count and refunds only a current tail; error or cancellation after
offer keeps the full charge. The shared smoothing and outstanding-allowance
rules are in [net/admission.md "Bandwidth cap"](../net/admission.md#bandwidth-cap).

A withdrawable command's first grant is taken by
`WireReader::admit_first_write`, sized for its first nonempty chunk: it waits
for the grant (racing withdrawal), offers it, commits the command, and leaves
the grant for the next write. A withdrawal that wins finishes the grant with
zero bytes. Every later slice waits past the commit, where a departing caller
reads `InFlight`. STARTTLS and COMPRESS rebuild the reader with cloned
metering state. The socket progress counter stays below both for
transmission evidence, independently of admission.

At the COMPRESS boundary, the final read reservation stays outstanding until
the tagged OK identifies the plaintext prefix. A coalesced compressed suffix
is excluded from completion and byte observation and handed to the inflater;
its plaintext pays admission when read. No second inbound reservation is
issued while the deferred one is outstanding.

An IDLE read pre-spends a slot before waiting on the peer and holds no budget
lock or exclusive turn. Setup phases have their own deadlines and cumulative peer-wait
allowances (see [Connection setup](#connection-setup)): admitted I/O spends
the allowance, admission does not, individual reads cannot reset it, and the
upgrade allowance survives the stream swap and charges cancelled pending I/O.
Time arithmetic uses the Tokio clock.

# SMTP protocol core, sessions and transactions

This page covers what happens on a dialed connection: the sans-I/O protocol
core both runtimes drive, the session (greeting, hello, STARTTLS, AUTH
sequencing), connection state, the transaction and its reset-or-keep rules,
PIPELINING, DATA and BDAT framing, envelope parameters and LMTP. The AUTH
mechanisms themselves are on [auth.md](auth.md); how outcomes become
`AccountError` lanes is on [errors.md](errors.md).

## Protocol core and I/O adapters

`client/core.rs` is the sans-I/O protocol core for every send path. It owns
command sequencing, reply-group accounting (the PIPELINING window and the
LMTP final-status drain), `SmtpCommandPhase` decoration, `SendProgress`
transitions, and the RSET-and-keep versus abort decision. It never touches a
socket, a timeout or a clock, so it can be driven to completion with no I/O.

The core is a step function because the two adapters cannot share control
flow: one blocks, one awaits. A machine is asked for its next `Op`; the
adapter performs it and feeds back an `OpOutcome` (`Done`,
`Token(Secret)`, `Reply(Response)` or `Failed(Error)`). A negative reply is
a `Reply`, never a `Failed`: telling a routine rejection from a transport
failure is the decision the core exists to make in one place.

The op vocabulary covers commands, body framing and session effects:
`Write(String)`, `WriteSecret(Secret)`, `WriteBody`, `WriteBdat`,
`OpenReplyGroup`, `ReadGrouped`, `ReadSingle`, `CloseReplyGroup`,
`CloseLmtpDrain { restore_ok }`, `UpgradeTls(TlsParameters)`,
`ResolveToken(Credentials)` and `Abort`. `WriteSecret` and token outcomes
redact Debug output and wipe storage on drop. `OpenReplyGroup` /
`CloseReplyGroup` hold the stream `Broken` until the complete expected group
drains. `ReadGrouped` defers surplus checking to the close; `ReadSingle`
checks itself. Command write failures reach the same stage as the command's
reply, so both carry the same boundary's phase.

Reply reads use `ReplyMode::{Positive, AnyStatus, Grouped}`. Grouped reads
leave state restoration and surplus detection to the group close. Positive
mode keeps authentication's positive-reply rule; transaction completion and
DATA admission keep their stricter phase rules.

The effect interface admits outcomes for every operation kind. A read
receiving a non-reply success, token resolution receiving a non-token
success, or an authentication stage holding the wrong exchange returns
`ErrorKind::Internal` instead of panicking. These invariant failures abort
the connection, including before AUTH, and keep command phase and
transmission evidence through the normal error projection, which an
enterprise send queue needs to decide whether retry is safe.

Each adapter has a `drive` loop and an effect match. What stays adapter-side
is I/O: dialing, buffer fills, byte writes, TLS handshakes, token-source
calls, read and write deadlines, bandwidth admission and shutdown.

### Transactions

One `Transaction<P>` covers the send surface. Its `Dialect` selects one SMTP
final reply or one LMTP final status per accepted recipient.
`RecipientPolicy` is explicit:

- **`FailFast`**: direct SMTP stops before the body on any recipient
  refusal. Its single `Response` cannot report a refusal alongside partial
  delivery.
- **`PerRecipient`**: refusals are kept while the body goes to the accepted
  recipients.

`DirectSmtp` and `DirectLmtp` are projection aliases, not separate machines,
and `BatchTransaction` uses the same sequencer for either dialect. Each
transaction records one `TransactionProgress`, with original recipient
indexes and a single phase (`Envelope`, `DataIssued`, `BodyStarted`,
`BodySent` or `FinalReply`). Direct `Response`, ordered LMTP responses and
account-aware `SendProgress` are terminal projections of that record; direct
progress exists with `account-error` disabled too.

The `Epilogue` type holds the two terminal sequences every machine shares,
abort and RSET-and-keep. It has the value the machine will finish with, so a
boundary cannot start an abort or reset and forget to return. RSET-and-keep
is written as ops (write `RSET`, read the reply, keep the connection on a
2yz completion and abort otherwise), so no adapter knows the rule.

The retained ownership assertions in the core enforce local invariants.
Session server info and transaction progress are installed at construction
and taken only at terminal projection, and both private drivers return
immediately on `Step::Finish`. Batch group-failure projection passes
`Ok(())`, which cannot enter its error branch.

### Reply assembly

`reply.rs` owns `ReplyAssembler`: bounded byte-chunk assembly, per-line and
total caps (`MAX_RESPONSE_LINE_BYTES`, `MAX_RESPONSE_BYTES`), UTF-8
validation, incomplete-parse handling and the shared surplus-byte refusal,
including the STARTTLS plaintext boundary. Replies are capped before
allocation, so an oversized or non-UTF-8 reply is `Parse`, not a retryable
network error.

EOF, mid-line included, is `Network` with an `UnexpectedEof` source. The
transaction stamps `Unsent` before body admission or `InFlight` after it. An
enterprise send queue must retry a disconnected, unsent message without
classifying a normal connection loss as a provider contract violation.

## Session

The session runs this sequence:

```text
greeting -> EHLO/LHLO -> [STARTTLS -> EHLO/LHLO] -> [AUTH -> EHLO/LHLO]
```

`session.rs` owns greeting, EHLO or LHLO, STARTTLS and the AUTH ladder, with
one hello continuation and one authentication walk shared by every entry
point. Greeting and STARTTLS require 220, hello requires a 2yz completion,
and authentication requires 235 to finish. The hello is re-sent after
STARTTLS and after AUTH, and the new capabilities replace the old set. Token
resolution is one adapter effect per OAuth exchange (see [auth.md "Token
resolution"](auth.md#token-resolution)). The transport's dial policy decides
whether to request STARTTLS and configure AUTH. Async session startup uses
the shared setup deadline across greeting and hello.

`ServerInfo` ignores empty EHLO or LHLO extension lines; a whitespace-only
line has no keyword and is a parse error. Malformed peer input stays on the
typed error path.

STARTTLS is fail-closed at the buffered-reader boundary. If the peer
coalesces any plaintext bytes after its positive STARTTLS reply, the
connection is marked broken and the upgrade refused, so pre-TLS bytes can
never become a post-TLS reply. TLS stream extraction failures in both
adapters return `Internal` with the stream left `Broken`.

The post-greeting authentication stage is factored into
`SmtpClient::authenticate_if_configured` and its async twin, so a transcript
with no AUTH step can drive the pre-AUTH refusal ladder.

## Connection lifecycle

`abort()` closes the connection and marks it `Broken` on both runtimes, so
an aborted connection never passes `state().verify()` again. There is no
QUIT path and no QUIT command builder. How long `abort()` may take is on
[timeouts.md "Teardown"](timeouts.md#teardown).

## Connection state and cancel-safety

Sync and async streams have an explicit state: `Ok`, `Broken` or `Closed`.
Writes, flushes, reads and TLS upgrades set `Broken` before the await, and
only success restores `Ok`. A dropped future leaves the state `Broken`, and
the pool drops the connection.

An ordinary reply must end with an empty read buffer. Surplus bytes prove
the peer spoke out of turn, so the driver marks the connection broken and
reports a parse error before another command can consume the stale reply.
PIPELINING and LMTP final-status groups defer this check until their exact
expected reply count has drained.

The LMTP final-status loop holds `Broken` until every accepted recipient's
status is read. A surplus final status already in the read buffer is a
protocol violation: the stream is marked `Broken` and the drain fails, and
the batch driver keeps the per-recipient outcomes it has, since the surplus
changes only the stream's reusability.

Surplus bytes still in the socket or a TLS record cannot be seen without a
read that would block against a well-behaved peer, and native-tls exposes no
nonblocking peek. Cleanliness is therefore never established: every LMTP
final-status drain sets `should_retire()`, and the pool discards those
connections at recycle. That costs one reconnect per LMTP transaction, which
for local delivery is cheaper than recycling a possibly desynchronized
stream. SMTP connections pool normally.

A direct LMTP send restores the stream to `Ok` after a clean drain with no
421, while an LMTP batch leaves it `Broken`; a drain containing a 421 leaves
the direct connection `Broken` too. Both are retired anyway, so this is a
bookkeeping difference, visible in one place as `Op::CloseLmtpDrain {
restore_ok }`.

## Envelope construction

Envelope commands are built, and therefore validated, before `MAIL FROM` is
written. Every send path (sync and async, DATA and BDAT, SMTP and LMTP,
pipelined or not, single-envelope and batch) builds the whole `Mail` plus
`Rcpt` set up front (`build_transaction_commands` /
`build_recipient_commands`) and only then opens the transaction. The
recipient builder requires one options vector per address; a mismatch is an
internal construction error rather than a silently shortened RCPT list.

This is a connection-state invariant: a construction failure raised inside
the transaction would unwind through the caller's `?` without the abort a
wire failure runs, so the connection would stay `Ok`, return to the pool and
hand the next send a half-open transaction. Building first keeps every
address rejection on the clean side of `MAIL FROM`, where the connection
stays reusable.

The local validation before `MAIL FROM` lives in the sans-I/O
`client/envelope.rs`. `EnvelopeBuilder` takes `ServerInfo` and the
connection's encryption state, and both adapters delegate `build_envelope`
and `build_batch` to it. Direct and batch sends share one MAIL option
builder and one RCPT option builder, and share
`Envelope::addresses_need_smtputf8` for address inspection.

MAIL parameters have an exhaustive `keyword()` projection to `MailKeyword`,
the one vocabulary for rendering, the reserved-keyword check and duplicate
detection, which reads the projection without rendering. These rules apply:

- Explicit SIZE requires server advertisement.
- The completed MAIL option list refuses duplicate keywords
  case-insensitively.
- `Other` and `OtherRaw` are for custom keywords with no typed
  `MailParameter` variant. A raw spelling of a typed keyword such as SIZE is
  refused, so it cannot bypass capability or value validation.
- RCPT options keep last-value-wins normalization and recipient-specific
  overrides.

`MAIL FROM` and `RCPT TO` refuse control characters when their values are
built. This defends the wire boundary for addresses created through the
public unchecked constructor as well as parsed ones. With `account-error`,
`Address::try_from(&bifrost_types::Address)` checks the bare addr-spec
through the same local-part and domain validation as `Address::new`, and
display names are excluded.

`Transaction` enforces "no `DATA` before `MAIL FROM`" itself. `Envelope::new`
rejects an empty recipient list, but the machine cannot see the type that
forbids the input: a pipelined branch with no recipients would find no
window to write and open the transaction with a bare `DATA`. The empty case
is routed through the sequential branch, which writes `MAIL FROM` first;
empty batch and LMTP inputs use the same branch before resetting.

## Transaction boundaries

A server's negative reply reaches the core as `OpOutcome::Reply` on every
path, pipelined or not, so a routine 4xx or 5xx is classified by the core
instead of arriving as a transport-shaped failure. This table states what
an SMTP send does with a negative reply other than 421 (see "The 421
override"); LMTP final statuses are on "LMTP":

| Boundary | Direct SMTP | SMTP batch | Connection |
|---|---|---|---|
| `MAIL FROM` | Status error | Acknowledged batch-level error | Direct: kept with no RSET once any pipelined window drains. Batch: aborted |
| `RCPT TO` | `FailFast`: status error | Lane `failed` | `FailFast`: RSET-and-keep. `PerRecipient`: send continues, RSET-and-keep only when none was accepted |
| `DATA` | Status error | Lanes `failed`, `DataCommand` | RSET-and-keep |
| End of data | Status error, `DataFinal` | Lanes `failed`, `DataFinal`, `Acknowledged` | Kept, no RSET |
| `BDAT ... LAST` | Status error, `BdatBody` | Lanes `failed`, `BdatBody` | RSET-and-keep |

RSET-and-keep goes through `Epilogue::reset`: the connection is kept only if
the peer acknowledges the reset with a completion reply, and aborted
otherwise. On the direct path a failed drain or group close also aborts;
the batch window stages return their error with no second abort (see
[errors.md "Batch lanes"](errors.md#batch-lanes)). Direct LMTP follows
the direct SMTP envelope and `DATA` rules (a refused MAIL keeps the stream,
a refused `DATA` resets it); direct LMTP uses `PerRecipient`.

**End of data.** The peer read the whole message and refused it, so the
transaction is complete (RFC 5321 section 4.1.1.4) and there is nothing to
reset. `DirectSmtp` finishes with the status error and no abort. The batch
projection records body completion at the write boundary, then the reply
through `set_final_reply` with the framing's final phase, and finishes
`Ok(progress)`. An I/O failure, parse failure or intermediate reply at that
boundary aborts. A transport failure there keeps `body_phase()` (`DataBody`
or `BdatBody`), because it is an upload failure rather than an answer.
`DirectLmtp` reads the same `body_phase()` at its own body boundary, so a
failed LMTP BDAT chunk reports `BdatBody`.

**BDAT LAST.** RFC 3030 makes no transaction-complete promise for a refused
chunk, and its own failure example sends `RSET` after the negative reply.
The crate keeps a connection only where the protocol guarantees its state,
so on SMTP a refused `BDAT ... LAST` resets (LMTP records the refusal as
that recipient's final status): keeping it would park the connection
inside a transaction a strict server still considers open, and the next
`MAIL FROM` draws `503 bad sequence`. A 421 there aborts instead (see "The
421 override"). BDAT has no distinct final phase.

**DATA command.** A refused `DATA` refuses the message, not any recipient.
The batch projection records it once, as the transaction's `DataRefused`
reply, leaving every RCPT answer as given, and each accepted recipient fails
with it classified under `DataCommand` with `Acknowledged` evidence. An
enterprise user whose message the server refused expects "message rejected"
against each recipient, not "address unknown", which a bare 550 classified
in the `RcptTo` lane would give. Only 354 admits the body: any other
positive reply to `DATA` is a protocol violation that aborts under
`DataCommand` with `Unsent` evidence, never recorded as a refusal or a
delivery for a body never offered.

**MAIL FROM.** A rejected `MAIL FROM` sends no `RSET` because it opened no
transaction. Batch reporting keeps its conservative abort while returning
the acknowledged batch-level error. After a pipelined `MAIL FROM` is
rejected, `DirectSmtp` still drains the window's RCPT replies and closes the
group (`MailRejectedDrain`, `MailRejectedClosing`). A transport failure in
either stage concerns the stream, not the transaction, whose outcome the
rejection already decided: both stages finish with the carried `MAIL FROM`
rejection under `SmtpCommandPhase::MailFrom` and abort. Reporting the drain
error instead would hand the caller a retryable `RcptTo` network error for
an envelope the server permanently refused, without the reply text saying
why.

### The 421 override

Outside the LMTP per-recipient final drain, 421 means "closing transmission
channel" (RFC 5321 section 4.2.3). `core::closing_channel` is asked ahead of
every reset-or-keep decision a negative reply reaches, at every boundary,
and a 421 goes through `Epilogue::abort` with the value the arm would
otherwise have produced. Parking a connection the peer is closing hands the
next checkout a dead socket; on the batch path that connection is pooled, so
under `test_on_checkout(false)` the next send writes `MAIL FROM` into it and
fails `Unsent`.

The batch projection records the 421 first, so its lanes resolve from it:

- **At `MAIL FROM`**: a batch-level error, as any MAIL refusal.
- **At `RCPT TO`**: the answered recipient is rejected with the 421, and
  every other unanswered or accepted recipient is `Unsent`, since `DATA` was
  never issued.
- **At `DATA`**: the accepted recipients fail with it.
- **At end of data**: lanes resolve `DataFinal` (`BdatBody` over BDAT)
  `failed` / `Acknowledged`, as any other rejection does.

A pipelined `MAIL FROM` answered 421 aborts without draining the window,
since the RCPT replies may never come; a 421 among the drained RCPT replies
of a rejected `MAIL FROM` also aborts at once and keeps the MAIL refusal.
Direct LMTP, which uses `PerRecipient`, aborts at once on an RCPT 421. In a
pipelined RCPT window direct SMTP (`FailFast`) reports only the first refusal but
asks `closing_channel` of every reply (`TransactionStage::RcptWindowReply`
has a `closing` flag beside the kept failure), so a 550 followed by a 421
reports the 550 after the group closes and aborts with no RSET; a failure of
that remaining drain or close can supersede the 550. A batch aborts at the
421 itself, keeping the 550 and the 421 on their own lanes.

## PIPELINING

When the server advertises PIPELINING, `MAIL FROM` and `RCPT TO` commands go
in bounded recipient windows, with every reply drained before the next
window. Both dialects and both DATA and BDAT use this envelope sequence.
Body admission comes only after the envelope completes; body bytes are never
pipelined. `FailFast` resets before the body on a recipient refusal;
`PerRecipient` continues for accepted recipients and resets only when none
was accepted. Original recipient indexes survive every window.

The window bracket is `Op::OpenReplyGroup` / `Op::CloseReplyGroup`, so both
drivers hold the stream `Broken` from a successful window write until the
whole reply group drains, by construction.

Every transaction error exit has a `PhasedError`, which has no phase-less
constructor. The shared `TransactionStage` handles the write and reply for
each boundary, and terminal projections stamp the phase when converting to
the wire `Error`, for direct SMTP, direct LMTP and batch alike. The phase
names the boundary the caller's outcome came from, not the last op the
machine ran. What the phases mean to classification is on [errors.md
"Command phase"](errors.md#command-phase).

## DATA and BDAT framing

The direct DATA entry points (`send`, `send_raw`, `send_raw_with_options`,
SMTP and LMTP, sync and async, and so the typed `Transport::send` /
`AsyncTransport::send`) use DATA by default. They switch to BDAT with
`BODY=BINARYMIME` when the bytes declare `Content-Transfer-Encoding: binary`
anywhere in their exposed MIME structure. A user sending a binary
attachment expects it to arrive intact and does not care which command
carried it, so the switch is silent. Without `CHUNKING` or `BINARYMIME` the
send is refused before `MAIL FROM`, never downgraded to DATA. Explicit BDAT
is `send_raw_bdat` / `send_raw_bdat_with_options` and requires `CHUNKING`.

The batch path (`send_raw_batch_with_options`, `Submission::submit`, SMTP
and LMTP, sync and async) chooses framing from the server: with `CHUNKING`
advertised it sends one `BDAT n LAST`, which has no 354 round trip, no dot
transparency, and is the only framing that carries `BODY=BINARYMIME`;
without it, DATA. `EnvelopeBuilder::build_batch` makes that choice before
`MAIL FROM` and returns a `BatchPlan` with the framing and the exact
payload, from which both SIZE and the written bytes come. A non-binary
message lacking a final CRLF gets the CRLF the DATA writer would supply; a
binary one (declared in the bytes or by an explicit `BODY=BINARYMIME`) goes
byte-exact. Interior line endings are untouched on either framing. A
binary-declaring message is refused before `MAIL FROM`, naming CHUNKING
when it is missing and BINARYMIME when only that is missing.

### Terminator and SIZE

For DATA the writer emits only `.\r\n` after an existing final CRLF. For an
empty buffer, a missing final CRLF or a buffer ending in a lone CR or LF, it
first emits CRLF and then `.\r\n`, so the leading CRLF of the RFC 5321
terminator is the message's final CRLF, not an added empty line. The
chunked writer (`message_iter` and its LMTP equivalent) tracks the last two
bytes written across chunk boundaries, so a CRLF split across two iterator
items is still recognized. `Message::formatted()` is therefore
byte-identical to the delivered data section for any message ending in CRLF,
and the DKIM signer, which hashes those bytes, agrees with delivery.

The declared SIZE for DATA is `message.len()` when the buffer ends in CRLF
and `message.len() + 2` otherwise, excluding the terminator line and
transparency dots as RFC 1870 requires. BDAT declares the raw payload
length, having no terminator or transparency.

If the server advertises SIZE, the message size is checked against any
finite limit before `MAIL FROM`. The inferred `SIZE=` is the computed
message size, not the server's limit; a caller-supplied SIZE is kept and
validated instead. These rules read the advertised limit:

- `SIZE 0` means no declared maximum (RFC 1870 section 3) and is stored as
  no limit.
- If EHLO repeats SIZE with several finite limits, the smallest applies,
  independent of hash iteration order, and an unbounded `SIZE 0` entry does
  not relax a finite one.
- An unparseable limit is a hard `Parse` error on the EHLO reply rather than
  a silently dropped ceiling.

## Requirements read off the message bytes

`EnvelopeBuilder::mail_options`, which every send path runs before
`MAIL FROM`, classifies the message through
`bifrost_mime::validate_wire_message` (see [mime.md "Wire
requirements"](../mime.md#wire-requirements) for what the scan reads; a
`multipart/digest` child without a Content-Type counts as
`message/rfc822`).
Reading the bytes rather than a flag beside them is what makes typed, raw,
direct and batch sends classify alike, and keeps `BoxedAsyncTransport`,
which forwards only `send_raw`, correct. The scan drives these decisions:

- **Raw UTF-8 in any exposed header section** (an EAI address in
  `Reply-To`, the headers of an attached 8bit `message/rfc822`) requests
  `SMTPUTF8` even with an ASCII envelope (RFC 6531 section 3.2, RFC 6532),
  and is refused with `feature_unsupported` when not advertised: an
  internationalized address or forwarded header must arrive as composed.
- **A `binary` declaration** requests `BODY=BINARYMIME` and selects binary
  transport. A matching explicit `BODY` is kept; a conflicting one is
  `invalid_input`.
- **Non-binary non-ASCII bytes** infer `BODY=8BITMIME`.
- **A structure beyond the scan's depth or entity bound** is
  `invalid_input`: the unread part could hide an all-ASCII binary
  declaration.

The same preflight validates the physical bytes. For 7BIT and 8BITMIME it
refuses NUL, bare CR or LF, and lines over 998 octets (before DATA dot
transparency). Every exposed header section must be valid UTF-8 and use
text framing, BINARYMIME included. DATA and batch text BDAT may still
supply a missing final CRLF. A malformed message is `invalid_input` before
`MAIL FROM`: a send queue user expects to repair the message rather than
retry it or have it silently changed in transit.

## SendOptions and DSN

`SendOptions` is the per-message API for advanced ESMTP parameters, reached
through `send_raw_with_options(...)` on SMTP and LMTP, sync and async:

- **MAIL FROM**: `REQUIRETLS`, `FUTURERELEASE` (`HOLDFOR` / `HOLDUNTIL`),
  `DELIVERBY`, `MT-PRIORITY` (RFC 6710), DSN `RET` and `ENVID`
- **Uniform RCPT TO**: DSN `NOTIFY`
- **Per-recipient RCPT TO**: `NOTIFY` overrides and `ORCPT` (default
  addr-type `rfc822`)

Server-advertised `DSN` is verified before DSN parameters are emitted.
Recipient-specific parameters override matching global keywords, per the
RFC 3461 section 4.1 no-duplicate-keyword rule.

Batch sends validate every recipient's RCPT parameters before `MAIL FROM`,
in both runtimes. A local parameter error is an unsent `RcptTo` failure,
never a silent downgrade to an unparameterized RCPT. Batch `MAIL FROM`
construction errors are likewise `Unsent` / `MailFrom`.

### xtext and raw values

xtext (RFC 3461 section 4.1) encodes any byte outside `%x21-%x7E`, plus `+`
and `=`, as `+HH` with uppercase hex; UTF-8 sequences are encoded byte by
byte. It is used for ENVID, the ORCPT address part and unknown ESMTP
parameter values, and is centralized in `util.rs`.

`OtherRaw` custom values and typed `HOLDUNTIL` values bypass xtext and are
validated as raw ESMTP values: printable ASCII without spaces, `=` excluded
by RFC 5321. EHLO domain values use the same check.

## VRFY and EXPN

`verify(addr, ...)` and `expand(list, ...)` are on SMTP transports. Negative
replies return as `Response`, not `Err`, because they are normal outcomes
for these privacy-sensitive commands. Inputs are checked for CRLF and
control characters before any wire write.

## LMTP

LMTP uses `LHLO` instead of EHLO. Direct LMTP returns a vector as long as
the envelope's recipient list: an RCPT-time rejection stays at its original
index, and accepted recipients get their post-DATA delivery response in
original order. `Ok` means the exchange completed and may hold only
negative statuses. A caller that needs each recipient's RCPT-versus-final
phase and recovery classification uses the batch API.

A negative final status is that recipient's result: it is recorded and the
drain continues, for DATA and BDAT LAST, direct and batch alike, and every
drain retires the connection (see "Connection state and cancel-safety").
A final 421 is definitive for its recipient but does not end the drain. RFC
2033 sections 4.2, 4.3 and 5 require processing each reply in
accepted-recipient order, for DATA and BDAT LAST alike, so the client keeps
reading the remaining finals. Only recipients whose final was not received
stay uncertain with in-flight evidence, and batch reporting keeps every
received answer even when a later read fails. A completed drain containing a
421 keeps the connection broken and retired. An enterprise queue must not
retry an already delivered recipient because an earlier one was refused.

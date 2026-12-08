# Protocol types, codec and authentication

This page covers the IMAP wire vocabulary: mailbox names and their wire
identity, capability authority, authentication, typed identifiers and sets,
the codec's strictness rules, SEARCH and SELECT response handling, typed
events, streaming FETCH, and where each type lives. How commands are sent
and answered is on [connection.md](connection.md).

## Mailbox names

`MailboxName` keeps a lenient display string and the original wire octets
plus encoding mode. Typed mailbox arguments replay those octets when the
connection uses the same mode, which preserves raw 8-bit names, noncanonical
modified UTF-7 and malformed segments. Caller-created names use canonical
encoding. A mode change re-encodes only canonical names; a noncanonical name
is refused rather than rebuilt from lossy display text. Equality and hashing
distinguish noncanonical wire identities even when their display strings
coincide, while canonical names compare equal to caller-created ones.
NUL-bearing wire strings are refused rather than stripped. Gmail FETCH labels
use the negotiated decoding mode.

`types::wire::WireMode` (`ModifiedUtf7`, `Utf8`) is the mode parameter of the
decoder, encoder and wire reader, and owns display conversion and reports
canonicality at construction. The session capability owner derives the mode,
literal mode and BINARY FETCH usability together. `MailboxName` keeps an
explicit wire state and a cached identity key, so equality, hashing and
re-encoding admission borrow it without UTF-7 conversion or allocation.
Mailbox command text stays text until encoding validates it through
`MailboxName::new`, LIST patterns and NOTIFY names included; caller text with
NUL, CR or LF is refused. Mailbox command helpers accept typed names beside
validated text, and APPEND, LIST patterns and NOTIFY filters keep typed
addresses through encoding. Hierarchy edits keep a noncanonical parent's wire
prefix for ASCII delimiters; unsupported non-ASCII delimiter combinations are
refused.

The exact name INBOX compares and hashes ASCII-case-insensitively (RFC 3501
section 5.1), and command-response correlation
(`MailboxName::matches_mailbox`) uses the same equality, so registry keys and
solicited-response matching agree. Display spelling and account ids are
unchanged. Only the exact token folds: the encoder sends the bare name as
`INBOX`, but a child (`inbox/Sub`) is sent as spelled and is distinct from
`INBOX/Sub`. Callers name folders from the server's own LIST spelling, and an
enterprise user acting on a subfolder of Inbox expects the command to reach
exactly the folder the server listed; rewriting a child prefix could address a
different folder on a server that lists children in another case.

The account-side `~imap-wire:` identity envelope and account ordering are on
[account.md "Folder identity"](account.md#folder-identity).

## Capabilities

`Capability` hashing streams its case-folded spelling through `Display`
without allocating. `SORT=DISPLAY` is the unit variant `SortDisplay`. Parsed
`AUTH=`, `THREAD=` and `QUOTA=RES-` suffixes are stored uppercase and
`RIGHTS=` lowercase; suffix and unknown payloads have private storage and are
minted only by `Capability::from_imap_str`. Equality is
ASCII-case-insensitive. The raw `Capability` enum and its `MechanismName`
payload are internal.

`types/profile.rs::SessionCapabilities` owns the advertised capabilities and
the confirmed `EnabledSet` (parsed `Capability` values, case-insensitive,
deduplicated). `ProtocolState`, `ConnectionStateSnapshot`, `EncodeOptions` and
`ServerProfile` share one `Arc`, and `ConsumerContext` borrows it. Driver
updates use `Arc::make_mut`, so published snapshots keep coherent negotiation
state without cloning both lists per command. AUTH mechanisms and THREAD
algorithms are projections, not stored lists. `Command::Enable` keeps typed
capabilities; raw ENABLED strings are parsed on adoption, and ENABLE results
concatenate every ENABLED frame in arrival order, matching live adoption, so a
caller does not mistake a later frame for a refusal. `ServerProfile` has
snapshot semantics with no auto-refresh; refetch after STARTTLS, AUTH or
ENABLE.

### The usability authority

"Is capability X usable on this connection" has one authority,
`SessionCapabilities::supports`, layered on its `imap4rev2_active` decision.
X is usable when it is advertised, or it is CONDSTORE and QRESYNC is
advertised (RFC 7162 section 3.2.3), or rev2 is active and the RFC 9051
baseline folds it in: ESEARCH, IDLE, MOVE, NAMESPACE, SASL-IR, SEARCHRES,
UIDPLUS, UNSELECT, LIST-EXTENDED, LIST-STATUS, STATUS=SIZE, STATUS=DELETED,
LITERAL-, SPECIAL-USE, ENABLE.

Deliberately outside the baseline:

- **OBJECTID and SAVEDATE**: RFC 9051 defines none of their items, keys or
  codes, so a rev2 server that does not advertise them owes none of it.
- **BINARY**: rev2 folds in only the FETCH half of RFC 3516 (RFC 9051
  appendix B), not APPEND; answering the token from rev2 would let an APPEND
  send a NUL-bearing literal8 a rev2 server may reject. The FETCH half has its
  own question, `binary_fetch_usable` (BINARY advertised or rev2 active),
  which `validate_requested_fetch_items` asks for `BINARY[...]`,
  `BINARY.PEEK[...]` and `BINARY.SIZE[...]`. EMAILID, THREADID and SAVEDATE
  FETCH items still need their own capability on rev2.
- **LITERAL+**: RFC 9051 appendix E folds in LITERAL- only, so a pure rev2
  server takes non-synchronizing literals up to 4096 octets and unbounded ones
  only with LITERAL+ advertised (RFC 7888 section 4).

That list is a private function next to `supports` (`rev2_baseline_includes`,
an exhaustive match over every `Capability`) and is the only copy. Every
consumer is a view over it: `ServerProfile::supports`,
`EncodeOptions::has_capability` and `has_condstore` (encoder admission,
including APPEND's MULTIAPPEND and BINARY checks), the handle gates through
`connection/auth.rs::snapshot_supports`, and `driver::literal_mode` (LITERAL+,
then LITERAL-, else synchronizing). New gates call one of those views, never
`capabilities.contains(..) || rev2`.

Checks that ask something else say why at the call site. The
non-synchronizing literal8 form needs an advertised BINARY and a non-rev2
connection (RFC 9051 section 9). The STATUS `DELETED` item is gated on active
rev2 or `QUOTA=RES-MESSAGE`, not on `supports(StatusDeleted)`: no RFC defines
a rev1 `STATUS=DELETED` token (RFC 9051 section 6.3.11, RFC 9208 section
4.1.4). The `profile.rs::capability_matrix` fixtures check `ServerProfile`,
`EncodeOptions` and `snapshot_supports` across every rev2-active state using
the production decision, with no second baseline table.

## Authentication

`Credentials` is `bifrost_net_core::Credentials`, shared with ManageSieve and
SMTP submission: `password(username, password)`, `oauth2(identity,
access_token)` and `oauth2_source(identity, Arc<dyn TokenSource>)`. The OAuth
variant reads `current().await` at every connect and reconnect (in
`authenticate_best` and the ManageSieve path), so a rotated token is presented
fresh. Passwords stay in `bifrost_sasl::Secret`. `Credentials` is `Clone`
only (a live token source is not `Eq`) and has no `From<(String, String)>`.
SASL intermediate strings use `Zeroizing` and redact under `Debug`.

Internal `AuthMechanism` is `bifrost_sasl::Mechanism`; its `ImapLogin` is the
legacy command, distinct from SASL `Login`, which IMAP does not auto-select.
AUTH capabilities and AUTHENTICATE commands use the shared open
`MechanismName`, keeping unknown extensions and recognizing known names
case-insensitively; the encoder validates atom syntax and malformed names are
refused before any write. Rejection diagnostics show `AUTH=LOGIN` for SASL
LOGIN and `LOGIN` for the IMAP command.

### SASL exchange

`AuthenticateSaslConsumer` frames the shared `bifrost_sasl::SaslClient` for
PLAIN, OAuth and CRAM-MD5; `AuthenticateScramConsumer` supplies SCRAM
construction and delegates to it. SASL-IR and deferred initial responses use
identical payloads. The shared client owns challenge position, the OAuth
error answer and SCRAM proof state; the consumer owns base64 and CRLF.
CRAM-MD5 takes one raw binary challenge and refuses more continuations or a
completion before its response. On tagged OK, `finish()` refuses incomplete
or unverified authentication, including success after an OAuth error
continuation, and the driver retires such a session. OAuth identity and token
fields with SOH, NUL, CR or LF are local invalid input before any write: an
enterprise user expects a refusal rather than credentials silently turned
into another identity.

When a continuation consumer returns a non-fatal error, dispatch answers the
outstanding challenge with `*` and reads through the tagged NO before
returning. For an auth error, a structured authentication code on the tagged
response takes precedence, else the continuation's error is kept. The tagged
completion closes the exchange, so the next command is not parsed as a SASL
response. Errors already connection-fatal retire the stream at once; another
continuation or a non-NO completion after cancellation is a protocol error.
The driver records the acknowledged cancellation phase without losing the auth
class, mechanism or response code, and a typed SCRAM refusal survives the
drain rather than becoming a generic NO.

`ServerStatus::Auth` carries `Option<AuthMechanism>` and an optional
`ScramServerError`; its recovery is the shared `refusal_class()` table in
[sasl.md](../sasl.md). No SCRAM token is recovered from prose and no IMAP
response code is invented for a SCRAM refusal.

### Mechanism selection

`AuthPolicy` TLS-gates every automatically selected mechanism, SCRAM included,
unless `allow_cleartext_without_tls` is set; the gate is
`bifrost_sasl::authentication_allowed` ([sasl.md](../sasl.md)). An enterprise
client should not send credentials or a SCRAM exchange over an unencrypted
channel by default, and SCRAM cannot protect the mail that follows. CRAM-MD5
(`with_cram_md5`) and IMAP LOGIN (`with_login`) are opt-in. OAuth prefers
OAUTHBEARER over XOAUTH2; an OAuth error continuation is acknowledged with the
mechanism's reply (empty for XOAUTH2, SOH for OAUTHBEARER), and a later
success is still refused.

`authenticate_best(credentials, policy)` intersects advertised,
policy-allowed and credential-supported mechanisms and runs the strongest.
SASL-IR is used when advertised or implied by rev2. `AuthOutcome` names the
mechanism. The password ladder, `password_mechanism_ladder(profile, policy,
is_encrypted)`, adapts SASL's `negotiate` and returns
`PasswordCandidate::{Attempt, Reject}` in the order SCRAM-SHA-256-PLUS,
SCRAM-SHA-1-PLUS, SCRAM-SHA-256, SCRAM-SHA-1, PLAIN, CRAM-MD5, LOGIN:

- **Downgrade protection** (RFC 5802 section 6): when the server advertises
  `SCRAM-SHA-N-PLUS`, the unbound `SCRAM-SHA-N` rung is
  `Reject(ChannelBindingUnavailable)`.
- **Binding**: for a PLUS attempt, `resolve_scram_binding(deadline)` reads the
  peer certificate DER under the attempt's own deadline and delegates through
  `scram_binding_from_der` to the shared resolver SMTP also uses. Expiry is
  `Timeout` with `Unsent`. Only an absent certificate (plaintext, dead
  driver, no DER) rejects the rung and lets the ladder continue; a present
  certificate whose binding cannot be computed is a hard
  `ProviderFailure::Protocol` that stops the ladder. The opaque
  `ChannelBindingData` feeds `scram_rung`, which supplies the exchange's
  actual GS2 input without destructuring an assumed bound variant.
- **Termination**: a server rejection of an attempted mechanism is terminal;
  only `MissingCapability` from live capability skew falls through to a
  weaker rung, since retrying after a rejection risks a downgrade and another
  credential attempt.

## Typed identifiers and sets

`Uid` and `UidValidity` are distinct public nonzero identifiers, exported
beside the polling surface; a UID cannot fill an epoch slot. `Seq` is the
internal sequence identifier. Positive `ModSeq` values are bounded to 63 bits
(`ModSeq::new` admits 1 through `ModSeq::MAX`, the RFC 7162 ceiling, also the
`number64` bound); `ModSeqValzer` additionally admits zero for UNCHANGEDSINCE.
FETCH, SEARCH, selected state, cursors, cache entries and guarded mutation
groups keep typed MODSEQs; operands keep them through encoding. FETCH
observations use the zero-admitting type so a later zero can replace earlier
state during merging; that zero supplies no guard and does not reject the
other attributes. SEARCH MODSEQ construction refuses values above the ceiling
and admits zero. Gmail X-GM-MSGID and X-GM-THRID accept the full unsigned
64-bit range.

`types::set::NumberSet<I>` owns finite set algebra, specialized as `UidSet`
and `SeqNumSet`: private sorted, disjoint, maximally merged ranges with typed
nonzero endpoints. Construction, membership, insertion, removal,
intersection, linear diff and bounded ESEARCH expansion share it, and equal
membership has one value and one cursor spelling. Account cursors use
`UidSet`; QRESYNC mutates its compact snapshot directly, VANISHED removal
emits only known membership, MODSEQ eviction checks cached keys without
expanding server spans, and range diff expands only changed UIDs.

`UidSetExpr` and `SeqSetExpr` are command operands, distinct from finite
sets: they keep a parsed `SequenceSet` expression and its spelling, including
saved-result and wildcard members. `SequenceSet<I>` keeps UID or sequence
addressing even when borrowed. `UidRange` is a canonical wire range with
private nonzero bounds and `SeqBound::{Number, Star}` views; numeric
`u32::MAX` stays distinct from `*`.

VANISHED filtering intersects finite requested sets. A request containing `*`
or `$` cannot be resolved without mailbox state, so filtering is skipped:
guessing `u32::MAX` can drop legitimate deletions, and an enterprise user
expects every reported deletion reconciled.

FETCH provider ids keep RFC 8474 `ObjectId`, `GmailMessageId` and
`GmailThreadId` through projection; observations keep the parser's tolerance
for nonconforming atoms while caller-supplied object ids are strict. Writable
custom flag observations keep a validated `ImapAtom`. ENVELOPE projection uses
the shared address conversion.

### Addressing

SEARCH, SEARCH RETURN, SEARCH SAVE, SORT and THREAD each have one command
variant with `Addressing`, choosing sequence or UID semantics and spelling.
FETCH, STORE, COPY and MOVE keep separate command forms, because their
operand types differ and only UID FETCH can carry VANISHED; a bare addressing
flag would lose that restriction.

`SearchResult<Uid>` and `SearchResult<Seq>` distinguish SEARCH and SORT
outputs, `ThreadNode<Uid>` and `ThreadNode<Seq>` THREAD outputs. A wire
THREAD tree is `ThreadNode<u32>` until its consumer supplies the addressing.
Legacy SEARCH observations are named `numbers`, not `uids`: the response has
no indicator. ESEARCH supplies `EsearchNumbers::Uids` or `Seqs` with typed
MIN and MAX. A SEARCH consumer refuses an ESEARCH whose addressing disagrees
with its command, including a UID SEARCH reply without the UID marker:
omission means sequence addressing, and tag correlation cannot prove a lenient
server meant UIDs. An enterprise user must never open or mutate a different
message because sequence numbers were taken for UIDs. The decoder records the
observed addressing and never repairs it.

Numeric projections of both stay `u32` for account identity construction.
THREAD conversion, clone, debug formatting, equality, hashing and drop use
explicit heap worklists, and the parser builds linear chains bottom-up, moving branch groups without
cloning them, so a
deep server reply cannot exhaust the stack; nested parenthesized groups still
recurse under a depth cap. Raw FETCH and EXPUNGE observations and contextual
MODIFIED ranges stay wire values; FETCH UID and EXPUNGE sequence numbers are
checked nonzero by the decoder.

## Codec strictness

A response opening with a keyword the codec claims to parse cannot degrade
to `UntaggedResponse::Unknown`: it becomes `nom::Err::Failure`, surfaced as
`ProviderFailure::Parse`, which the account maps to `Protocol(ParseFailed)`.
Direct untagged dispatch in `codec/decode/response.rs` owns keyword
recognition and parser commitment; numbered responses keep a separate FETCH
path.

Inside FETCH the gate is per attribute
(`codec/decode/envelope_fetch.rs::has_closed_grammar`):

- **Closed grammar, hard fail**: `UID`, `FLAGS`, `RFC822.*`, `INTERNALDATE`,
  `MODSEQ`, `SAVEDATE`, `PREVIEW`, `EMAILID`, `THREADID`, `X-GM-*`, and the
  sectioned `BODY[...]`, `BINARY[...]` and `BINARY.SIZE[...]` forms.
- **Fixed prefix**: `ENVELOPE`, `BODYSTRUCTURE` and bare `BODY` gate their
  fixed prefixes (ENVELOPE's ten fields; single-part and multipart prefixes,
  recursively up to the decoder's depth cap) and the balanced close of the
  outer structure. Extension tail contents stay tolerated at every level.
- **Unmodelled**: stays on the tolerant skip path, since a failure there is at
  least as likely our modelling gap and parse failure is connection-fatal.

Separators are multi-space throughout for the same reason. FETCH MODSEQ keeps
a malformed numeric value absent while keeping UID and FLAGS, so usable
observations survive optional metadata; broken MODSEQ delimiters still fail.
Numeric parsers report committed `TooLarge` failures, so list combinators
cannot hide an overflowing later member, and response-code recovery uses that
evidence to keep an opaque code.

The strict lane must never fire on a shape a real server sends. Gmail sends
system labels as bare backslash atoms (`(\Inbox \Sent Important "Muy
Importante")`), which `astring` cannot express, so the label grammar is
`"\" atom / astring`, and `X-GM-MSGID` and `X-GM-THRID` accept the quoted
decimal some proxies emit. Labels decode into `FetchResponse::gmail_labels`
(modified UTF-7 decoded for astring labels, system labels verbatim), need
`X-GM-EXT-1`, and count toward the buffered FETCH estimate. The generic
account layer gives them no folder semantics.

### Flags

`Flag` keeps lossless observations for FLAGS and PERMANENTFLAGS, including
`\Recent` and the `\*` wildcard. Unknown payloads have private storage minted
only by `Flag::from_imap_str`, so known spellings cannot hide inside
`Custom`; malformed server observations stay for inspection rather than
rejecting a whole response. `StoreFlag` is the validated output view: STORE
and APPEND get it through one conversion that excludes `\Recent` and the
wildcard and validates keyword atoms. The connection's STORE filter and the
account flag judge share `Flag::is_writable`.
`MailboxAttribute::Inbox` keeps the non-standard Inbox attribute as an
observation; it assigns no role.

### Dates and Message-IDs

SEARCH date helpers accept ASCII-case-insensitive months and validate
calendar days through the APPEND date-time validator, leap years included.
SEARCH keeps its one-or-two-digit day; APPEND keeps its fixed width. ENVELOPE
Message-ID and In-Reply-To extraction delegates to the shared MIME
`HeaderMap` parser, so quoted or commented angle brackets cannot displace a
structural identifier.

## SEARCH results

ESEARCH `ALL` sets are normalized before expansion into the flat
`SearchResult`. Parsed bounds keep `*` as `SeqBound::Star`, distinct from the
legal UID `4294967295`, and `*` is refused wherever it appears since its
value is unknowable. Overlap and repetition are merged, so the 1,000,000-UID
cap and the expanded ids count each UID once. An expansion that cannot finish
is `ResultLimit::SearchTruncated`, never a partial list, and the solicited
ESEARCH stays consumed by the command.

The search consumer refuses as a protocol error:

- an ESEARCH reporting matches (COUNT, MIN or MAX) without an ALL set, or
  whose COUNT, MIN or MAX disagrees with its ALL set
- a repeated ESEARCH result option
- two solicited SEARCH or ESEARCH answers naming different sets once expanded
  (agreeing repeats are dropped as surplus)

The SEARCH and SORT decoder fails a line with anything after its numbers
other than the `(MODSEQ n)` suffix and spaces.

### Membership and best-effort readers

The ESEARCH decoder skips result options it does not model (`PARTIAL`, which
names matches, and any unknown key) and the consumer records the skip. The
matches are private, and a reader picks one of two doors:

- **`into_membership`**: for every reader whose omission is an action. It
  refuses a flagged answer with `ProviderFailure::Missing`, even beside an
  `ALL`: every membership search is a plain `UID SEARCH` with no `RETURN`
  options, so an unrequested option means the server answered a different
  question and may hold the very matches whose omission would read as
  absence. The reply completed with sound framing, so the connection stays
  usable; no cursor advances and the failure is visible.
- **`into_best_effort_ids`**: for user and criteria searches whose results
  drive no removal, baseline or expunge. It ignores such options, as RFC 4466
  extension data is meant to be; an omission costs only a missing result.

The membership readers, each with the action an omission would cause:

| Reader | Omission would |
|---|---|
| Basic, CONDSTORE and QRESYNC `UID SEARCH ALL` diffs | publish a live message `Removed` |
| Inventory and Held-poll membership | leave a baseline missing a live message |
| `list_uids` windows | skip a listing range |
| Native thread member resolution | leave a member untouched by an action reported done |
| `UID SEARCH DELETED` before plain EXPUNGE | authorize expunging foreign mail |
| The hydration absence probe | report a live message gone |
| Attachment criteria leaves at negative parity | surface an excluded message as a hit ([search.md](search.md#attachment-search)) |

An enterprise user would rather see a folder fail against such a server than
see mail silently vanish.

## SELECT responses

`SelectConsumer` partitions SELECT and EXAMINE responses once, at the last
`* OK [CLOSED]` (RFC 7162 section 3.2.11): everything before it belongs to the
previous mailbox and becomes events, and the marker is dropped. After it, only
solicited types are consumed into `SelectedMailbox`; among coded untagged
statuses that is only an `OK` with recognized selection metadata
(UIDVALIDITY, UIDNEXT, PERMANENTFLAGS, HIGHESTMODSEQ, NOMODSEQ, UNSEEN,
MAILBOXID, UIDNOTSTICKY). The exception is `* NO [UIDNOTSTICKY]`, the form RFC
4315 section 3 and RFC 9051 section 7.1 prescribe: it is consumed as metadata
and sets `uid_not_sticky`. Any other NO or BAD, or an unrecognized code,
stays an event, so a warning that arrived while the folder opened is not
swallowed. `dispatch/select.rs::SelectedMailboxBuilder::apply` owns this
assembly; validation and construction read the same partition.

`SelectedMailbox` has `uid_validity`, `uid_next`, `modseq_support` and the
SELECT-side VANISHED list:

- **Epoch numbers**: zero UIDVALIDITY and UIDNEXT observations are ignored,
  keeping an earlier nonzero value. A selection with no nonzero UIDVALIDITY
  (tagged code first, else the last untagged) is `ProtocolMissing`, and every
  response returns as an event in order. Raw decoding keeps wire numbers; a
  sentinel is not a usable epoch, and a server with an unusable epoch should
  fail before inventory publishes identities it cannot hydrate.
- **MODSEQ support**: one `ModSeqSupport` state, `Unknown`, `NoModSeq` or
  `Highest` with a nonzero value, read through `modseq()`, which refuses
  values outside the positive range. NOMODSEQ and HIGHESTMODSEQ zero both
  deny support, and the denial wins over contradictory positive codes in
  either order, the tagged completion included: conservative concurrency
  protection beats guarded writes on contradictory metadata.

`select_for_sync()` takes the same `SelectOptions` (`types/request.rs`) as
direct SELECT and EXAMINE, with `SelectAccess` choosing EXAMINE, and returns a
`SyncSelectResult` with the QRESYNC outcome and the VANISHED ranges. What the
account does with a selection is on [sync.md](sync.md).

`QresyncParams` keeps `UidValidity` and `ModSeq` through encoding; its private
known-UID payload holds finite validated sets, and sequence-match data can
only follow known UIDs. Validation happens at construction, not by reparsing
generated operands; live ENABLE state stays an admission check. VANISHED
FETCH operands belong to the `UidFetchWithVanished` request.

## Typed command operands

`types/search.rs` owns the search builder and operand tree. Typed string
operands are never scanned for key names or literal markers; they use
`CommandWriter::string` with the live UTF-8 mode, so CR and LF are data
emitted as literals and NUL stays refused. Raw SEARCH, SORT and THREAD
operands keep CRLF and literal validation and marker re-emission
([connection.md](connection.md#caller-written-literals-in-raw-criteria));
`connection/search_validation.rs` is only a test adapter. `as_str` and
`Display` expose an explicit text view for raw syntax and diagnostics; passing
the builder to a connection keeps typed operands.

`types/command_options.rs` owns SEARCH RETURN options, LIST selection and
return options, STATUS attributes and their raw parsing. Recognized spellings
become named variants, mixed case and outer whitespace included; unknown
extension options stay available under encoder validation. LIST-STATUS return
options keep parsed STATUS attributes. SAVE admission and LIST response
selection use the typed option identities.

FETCH commands carry `FetchItems`, typed attribute vectors that reach live
and queued admission unflattened; only the raw extension path uses the FETCH
grammar scan, and encoding validates free-form BODY section syntax.

NOTIFY groups have immutable filter and event fields; their constructor owns
message-event dependencies and filter legality, and encoding reports a
retained construction refusal rather than recomputing it. `MessageEvents`
builds the MessageNew and MessageExpunge pair with optional flag and
annotation changes. Non-selected filters cannot request FETCH payloads and
selected filters cannot contain extension events (RFC 5465); those checks
stay with the group constructor. NOTIFY MessageNew FETCH attributes use the
same capability admission as FETCH, typed or raw, at snapshot and live
admission.

## Typed events

`TypedEvent` (`connection/typed_event.rs`) is the sole server-event
vocabulary: EXISTS, EXPUNGE, FETCH, FLAGS, STATUS, METADATA and NOTIFY-routed
events. `drain_events()` and `next_event()` give ordered access. Its private
`EventClass` table supplies queue priority and whether an event ends an IDLE
wait. Capability changes and plain OK keepalives are transparent, since the
driver applied their bookkeeping. Sync meaning belongs solely to
`account/push.rs` ([push.md](push.md)).

`DriverEventSink` never waits on the receiver. It buffers critical events up
to 4096 by default; requeryable and resyncable events are dropped under
backpressure. Every backpressure drop while the receiver is live, a critical
event rejected at the cap included, contributes to a `QueueOverflow` marker
that follows older pending critical events. Once a loss is pending, later
events join that loss window until the marker is delivered, so neither a
newer event nor the marker overtakes the sequence it summarizes. Queue loss
keeps `dropped_count` and `since` and never masquerades as an ALERT.

`IdleEvent` is `Event(TypedEvent)`, `Timeout`, `Cancelled` or
`ServerTerminated`, wrapping events without converting payloads. METADATA and
legacy SEARCH stay parsed extension responses, SEARCH keeping its MODSEQ and
number semantics.

### NOTIFY flags

Which ongoing NOTIFY response types a registration can produce is derived in
one place, `types::notify::NotifyFlags`, built from `NotifySetParams`; the
STATUS indicator asks only for the initial snapshot and sets no ongoing flag.
The flags a NOTIFY SET or NONE will install are armed before the command is
sent, on both paths, keyed by its tag, and only that tag's OK installs them,
so two registrations in one pipeline cannot consume each other's effect. A
NOTIFICATIONOVERFLOW clears active flags and every pending registration: an
enterprise client must fall back to polling rather than assume push survived
a server-reported loss. LIST-EXTENDED derives its marker filtering inside
`ListExtendedConsumer::new` from the selection options: with SUBSCRIBED,
`\NonExistent` and `\NoAccess` are solicited results, not NOTIFY events, so
direct and pipelined paths agree. LIST-STATUS returns
`ListStatusEntry { mailbox, status }` per mailbox.

## Streaming FETCH

Streaming never drops responses. The consumer is a bounded pipe
(`BoundedStreamingPipe`, capacity 64) that reserves an `OwnedPermit` before
each socket read, so a slow consumer applies TCP backpressure instead of
unbounded buffering or a silent discard. The unit of delivery is a complete
`FetchResponse`: `WireReader::read_one_limited` waits for
`response_frame_len_limited` to find the final CRLF before parsing, and
`dispatch_response_loop` applies side effects and routes the response. The
channel bounds response count, not one response's memory or latency.

Within one literal there is no incremental delivery. A chunk-aware contract
would have to keep UID and section identity (which may follow the literal),
side-effect ordering, tagged completion failures, and framing when a receiver
disappears mid-literal; removing the pre-check alone cannot provide it,
because the parser builds owned responses and treats truncated input as an
error. The one consumer that wants bytes early, the raw read behind
`open_raw_rfc822`, asks for less per response instead
([mail.md "Raw reads"](mail.md#raw-reads)).

Entry points:

- **`uid_fetch_streaming()` / `fetch_streaming()`**: the caller supplies an
  unbounded sender, onto which the bounded receiver drains.
- **`uid_fetch_each(...)`**: a callback wrapper over the same receiver.
- **`uid_fetch_limited(budget, ...)`**: a retained-object estimate enforced in
  the driver consumer; crossing it after parsing is `ResultLimit::Fetch`, and
  the command drains to its tagged OK.
- **`uid_fetch()`**: buffered, through the driver buffer path.
  `uid_fetch_full_messages(budget, ...)` requires a budget and uses the
  limited path.

Before each response, a limited consumer passes its remaining budget to the
reader, and the sum of declared literal lengths in that response cannot
exceed it: a larger declaration is `ResultLimit::FetchLiteral` and retires the
connection without waiting for the payload. Reads can prefetch one 8 KiB chunk
before a marker is inspected. The budget measures declared payload octets
only; charging syntax would refuse an exact-budget body over its FETCH
wrapper. There is no separate syntax or parser-allocation ceiling: long quoted
strings, repeated attributes and structured metadata can allocate outside it,
and the consumer's estimate is applied after parsing. A total-memory guarantee
would need independent framing and parser limits and accounting for retained
backing capacity.

When a callback returns an error, or the caller's sender is gone, the drain
helper drops the bounded receiver rather than closing and draining it: with an
`OwnedPermit` outstanding, `recv()` on a closed receiver stays pending
forever, so a server stalling mid-response would outlive the command timeout.
Dropping makes the driver's next `reserve_owned` fail; it marks the pipe
drained and keeps reading through the tagged completion. Buffered items are
discarded and the callback's error is returned.

Termination is decided by the future, never the channel. A caller driving a
`(fetch_rx, fetch_fut)` pair through `tokio::select!` sees the receiver close
before the future resolves (the driver drops the consumer, then answers), so
both branches are ready and the choice is random. Every such loop
(`run_inventory`, the CONDSTORE changes loop) awaits `fetch_fut` on the
`recv() -> None` arm and propagates its result; otherwise a tagged NO, read
error or timeout could break on the success path and checkpoint a truncated
mailbox as complete.

### FETCH merge keys

`FetchResponse::merge` owns observation folding and its section and origin
tests; account hydration delegates to it. Body merge keys use the
case-insensitive `SectionSpec` identity and the exact optional origin: `None`
(a whole section) and `Some(0)` (a partial from zero) stay distinct. Binary
keys include the part path and origin. A later non-NIL value fills a NIL
observation only at the same key; an existing payload is kept. Section syntax
stays lossless. An enterprise user expects fetched chunks to survive response
folding. How hydration folds FLAGS and MODSEQ is on
[mail.md](mail.md#merging-fetch-rows).

## Code ownership and tests

Where things live, for a reader changing them:

- **`types::wire`**: mailbox encoding and literal-mode vocabulary.
- **`types::datetime`**: shared SEARCH and APPEND calendar validation.
- **The codec**: literal-marker grammar, syntax-aware SEARCH capability and
  validation, pipeline routing components. Protocol types import nothing from
  codec, connection or account.
- **`connection/mod.rs`**: the handle, cancellation flag, event draining and
  liveness. `connection/config.rs` owns TLS mode and keepalive;
  `types/session.rs` owns `SessionState`; `types/search.rs` owns
  `SearchResult`. `IdleEvent` belongs to the IDLE handle; `NotifyFlags` to
  `types/notify.rs`.
- **Dispatch**: LIST notification heuristics and ESEARCH expansion live beside
  their consumers; STORE filtering delegates to `Flag::is_writable`.

`types/`, `codec/` and `connection/` enable `warn(dead_code)` below the
crate-wide allowance. Command adapters used only by transcripts, compression
support, the backing-free FETCH parser adapter and address-marker helpers
compile only for tests. The pipeline is an explicit `allow(dead_code)`
exception: discovery drives it through `my_rights_batch`, and the builder
methods without an account caller are exercised by pipeline tests. Protocol
builders for commands beyond the account strategy have local exceptions with
their reasons.

Connection transcripts live in `connection/tests/`, grouped by admission,
APPEND, authentication, SELECT, LIST, events, FETCH, IDLE and lifecycle, with
separate modules for withdrawal and `capability_refresh_tests`. Decoder tests
live in `codec/decode/tests/` by grammar family, encoder tests in
`codec/encode/tests/` by command family, strings and validation. Doctests run
for the public surface; private types use in-crate tests, including
compile-time assertions that no infallible `String` or `str` conversion into
`MailboxName` exists.

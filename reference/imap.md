# bifrost-imap reference

Factory-returned accounts have `bifrost_types::ClosingAccount` as their
outermost boundary. The shared `Account::close` contract governs admission:
calling close synchronously shuts admission, and work first polled afterward
refuses with `AccountClosed` / terminal `Cancelled`, including inherited
unsupported methods and new streams. Pure accessors and cursor classification
remain available. Admitted work retains provider shutdown behavior and
transmission evidence. Provider transport and resource guards remain in place
for work admitted before close; an enterprise user removing an account expects
new work to stop without hiding the outcome of an already admitted write.

Explicit account-shutdown guards in send, draft send, raw blob fetch and
polling EXAMINE use `AccountClosed` / terminal `Cancelled`. Ordinary connection
closure retains its transport classification and transmission evidence.

The pool's post-close `TransportFailure::Closed` remains a transport failure
for work admitted before closure or calls that bypass the wrapper. A gated
method first polled after close cannot reach pool checkout: it refuses with
`AccountClosed` instead. Folder creation pins this boundary through the real
IMAP provider and closed pool, including a future constructed before close.

Current architecture of the IMAP client crate. Daaki-derived. Tokio + native-tls only.

The public consumer surface is intentionally small after S1-W3: `ImapAccountFactory`, `ImapAccountConfig`, `ImapConfig`, `ManageSieveConfig`, `Credentials`, `AuthPolicy`. Consumers construct the factory and use it through `Arc<dyn bifrost_types::AccountFactory>`; raw IMAP, ManageSieve, parser, command, protocol-error, and sync-helper surfaces are crate-internal. CardDAV/CalDAV composition (`with_carddav`/`with_caldav`) is under "Account layer".

## Connection telemetry

Each dial allocates a process-local `connection_id` before opening the socket.
The `bifrost.imap.connection` span is under the account's
`bifrost.imap.pool` span when available and otherwise starts at the root.
The driver holds the connection lifetime through greeting, pooled use, IDLE
and teardown. A support engineer can correlate a retired session with every
operation that used it, even when many callers shared the session.

Command-channel trace events carry that ID and the issuer span. `enqueued`
records admission to the channel and `claimed` records transfer to the
driver. `wire_dispatch` is emitted at the first-write gate after live-state
checks and bandwidth admission. It records the commitment to dispatch, before
the socket reports transmission. Locally refused commands and non-wire
requests can have a claim without dispatch. A pipeline records one dispatch
for its first write. These events carry no command arguments.

## Driver-owned I/O

One tokio task owns the socket, parser state, and a watch channel exposing connection state. `DriverTask` keeps its join handle for close and an exit slot for retained session leases. `DriverScope` destroys the driver future and transport before publishing exit or releasing those leases, including abort before first poll, panic and runtime teardown. `ImapConnection` is a cheap internal handle around the driver. Connection methods take `&self` and talk to the driver over channels.

`driver/setup.rs` runs greeting, initial CAPABILITY and STARTTLS before entering
the command loop, in that same driver task. Readiness publishes the first state
snapshot before returning the handle. A guard aborts the task if the readiness
wait is cancelled; setup failures join teardown before returning. Retained pool
leases therefore cover bootstrap too. Greeting and initial CAPABILITY each receive a fresh setup timeout and
cumulative peer allowance. The atomic STARTTLS command, TLS handshake and
post-upgrade CAPABILITY receive a combined three-timeout budget and peer
allowance. This preserves time for a slow but progressing server while
bounding every path, including bandwidth admission. Absolute expiry uses
socket progress to distinguish Unsent from InFlight. Greeting ALERTs use the
driver event sink, and the STARTTLS stream swap alone publishes encryption.
An enterprise user expects interrupted account setup to release its connection
and permit a retry, with evidence of setup commands that reached the server.

The driver model is load-bearing for cancellation safety, atomic stream upgrades (STARTTLS, COMPRESS), typed event-queue draining without contending with command I/O, and streaming FETCH without raw stream access.

No boxed-transport escape hatch. Supported transport is `tokio::net::TcpStream` plus optional `tokio_native_tls::TlsStream`.

Every active exchange reads through `driver/read_loop.rs`. Its `LoopPolicy` admits the exchange's command tags, identifies which completion is terminal, disarms the effects armed for a command whose literal was answered by a premature tagged `OK`, and selects whether untagged responses route to the consumer or are published as events. A foreign tag retires the connection, including during IDLE. A pipeline's sent tags stay admitted after their completion, and a tag for a command not yet sent is rejected. `ReadLoop::next` returns after every frame, so IDLE re-enters its biased `DONE` select even when the peer keeps supplying buffered events. Shutdown LOGOUT is sent through the same encoded command sender and reads through LOGOUT's required BYE to its own tagged completion, bounded by the existing `LOGOUT_DRAIN_TIMEOUT`.

Before the nom parser runs, `WireReader` asks a framing pre-check whether the buffer can hold a whole response, because the parser is in `complete` mode and cannot distinguish "truncated" from "malformed". The pre-check has three answers, not two: complete, need more bytes, and *unreachable*. Unreachable is a literal count this process can never be handed the octets for  -  above the RFC 9051 `number64` ceiling, or above `usize` on a narrow target, or a chain of counts whose running offset leaves the addressable buffer. Those return `ProviderFailure::Parse` (connection-fatal, `ProviderContractViolation`) rather than "need more bytes", which would park the read loop until the peer closed. The bound matches `codec::decode::literal`, so the pre-check never accepts a count the decoder would reject and never rejects one the decoder would take.

The literal marker parser (`codec/literals.rs`, `literal_marker_at`) is shared by the read side's framing pre-check and the encoder's walk over caller-written SEARCH / SORT / THREAD criteria. It answers three ways: a counted marker (count guaranteed `<= i64::MAX`), a well-formed marker whose count is above the RFC 9051 `number64` ceiling, and "not a marker". Each call site decides what the middle answer means for it - fatal framing on the read path; on the criteria walk it cannot arise, because the validator has already refused a count whose payload is not inside the criteria. A digit run too long even for `u64` is not recognizable framing at all and is handed to the decoder. The encoder never scans its OWN output: see "One command path" below.

FETCH body and binary fields use `bytes::Bytes`. `WireReader` parses responses smaller than 4096 bytes with owned literals and advances a consumed-prefix offset, reusing its read allocation. It compacts the unread suffix in place only after the consumed prefix exceeds half the buffer capacity, so many co-read small responses do not move the suffix once per response. Larger responses transfer their backing to the parser, copying only when capacity exceeds twice the frame length. Co-read suffix bytes move to a separate read buffer with capacity at least 8 KiB. Literals smaller than 4096 bytes or smaller than one quarter of their frame are copied into independent storage; large proportionate literals retain slices without copying the payload. Standalone parser entry points that receive only `&[u8]` copy literal data because they have no owned backing allocation. The response still has to be fully framed and parsed before it is emitted, so this does not stream a literal incrementally. The literal ceiling still counts declarations before reading payload, and non-literal syntax and parser object overhead remain outside it.

SEARCH-family commands retain `SearchCriteria` through handle submission, pipelines and encoding. Its `SearchKey` operands retain string values, Boolean groups and raw extension criteria. Typed operands contribute their capability requirements directly; only raw criteria use the literal-aware grammar walk in `codec/search.rs`. The handle checks its snapshot for an early refusal; the driver checks live state before sending, including every command in a pipeline. The raw walk skips quoted and literal operands, with literal counts parsed by the same marker parser used for framing and criteria validation.

Mailbox decoding keeps a lenient display string and the original wire octets plus
encoding mode in `MailboxName`. Typed mailbox command arguments replay those
octets when the connection uses the same mode, preserving raw 8-bit names,
noncanonical modified UTF-7 and malformed segments. Caller-created names use
canonical encoding. A mode change re-encodes only
canonical names; a noncanonical name is refused rather than reconstructed
from lossy display text.
Equality and hashing distinguish noncanonical wire identities even when their
display strings coincide, while canonical names compare equal to caller-created
names. NUL-bearing mailbox wire strings are refused rather than silently
stripped. Gmail FETCH labels use the negotiated mailbox decoding mode.
`types::wire::WireMode` is also the decoder, encoder and wire reader's
mode parameter: `ModifiedUtf7` and `Utf8` replace Boolean mode arguments.
The session capability owner derives that mode, literal mode and BINARY FETCH
usability together. Mailbox identity adapters accept a value convertible to
`WireMode`, keeping existing account test inputs at that explicit boundary.
`WireMode` owns mailbox display conversion and reports
canonicality at construction. `MailboxName` retains an explicit wire state and
a cached identity key; equality, hashing and re-encoding admission borrow that
state without UTF-7 conversion or identity allocation. Mailbox command text
remains text until encoding validates it through `MailboxName::new`, including
LIST patterns and NOTIFY names; retained server names keep their literal-capable
wire path. Caller text containing NUL, CR or LF is refused consistently.


The exact name INBOX compares and hashes ASCII-case-insensitively (RFC 3501
Section 5.1), and command-response correlation (`MailboxName::matches_mailbox`)
uses that same equality, so registry keys and solicited-response matching agree.
Display spelling and existing account-id strings are unchanged, so persisted
folder identities survive. Only the exact token is folded: the encoder sends the
bare name as `INBOX`, but an INBOX child (`inbox/Sub`) is sent as spelled and is
a distinct identity from `INBOX/Sub`. Ruling: child names are case-sensitive,
callers name folders from the server's own LIST spelling, and an enterprise
user acting on a subfolder of Inbox expects the command to reach exactly the
folder the server listed; the old prefix rewrite only repaired spellings no
server reported, and could address a different folder on a server that lists
its children in another case.

`Capability` hashing streams its case-folded wire spelling through `Display`
without allocating. `SORT=DISPLAY` is the unit variant `SortDisplay`. Parsed
`AUTH=`, `THREAD=` and `QUOTA=RES-` suffixes are stored uppercase and `RIGHTS=`
suffixes lowercase; suffix and unknown-token payloads have private storage and are minted only by
`Capability::from_imap_str`. Callers use that parser instead of constructing
payload variants. Equality remains ASCII-case-insensitive.

The account registry keys on `MailboxName`. Folder/container ids and the
folder component of object, thread and part ids retain noncanonical wire
identity in a `~imap-wire:` base64url envelope containing the mode and octets.
Escaped ids use canonical identity octets and mode, so equal names have equal
ids regardless of the LIST connection's encoding mode. Wire-epoch object ids
are minted `imap4:<len>:<folder>:<view>:<uidvalidity>:<uid>` and snapshot
thread handles `imapthread4`, both carrying the message view they were minted
in (see "Message views" below); the earlier `imap2` / `imapthread2` (escaped
folder identities) and `imap1` / `imapthread1` (folders decoded literally)
spellings still decode, as state of unknown view that no door redeems. Part
handles use `imappart3`, with legacy `imappart2` folders decoded literally.
An outcome answers under the id as submitted: `DecodedObjectId` carries the
submitted string, and batch lane ids, not-found error scopes,
`HydratedObject.id` (and its metadata entry's id) and `message_hydrate`'s
result all echo it rather than re-encoding. Consumers correlate by exact
string, and the decoder also accepts spellings the encoder never mints
(leading-zero numerals, the historical prefixes).
Account-wide thread and message search re-LIST a stale folder registry before
taking the folder snapshot, including on a continuation. A failed refresh fails
the search with its own operation context so an enterprise user never receives
apparently complete results from a known stale folder set.
Search concatenates selectable folders in display-name order with canonical
wire octets and mode breaking ties, keeping folder order deterministic across
registry rebuilds. Search resumes by folder and UID position, not by offset;
this ordering does not promise a stable snapshot when mail or folders change.
Search cursors use an `imapsearch4:` envelope binding the structured filter,
provider query and result surface (threads versus messages), and the message
view of the whole walk, to that position. Page size can change during a walk.
The private structural binding is versioned with the envelope; representation
changes require refusal or a new version. A cursor of another view than the
account's is refused as a whole before any folder or UID floor is consulted,
since it certifies every folder before its position, even when its boundary
folder has gone. Older `imapsearch1:` to `imapsearch3:` cursors are refused with the shared `page_cursor`
invalid-argument signal so callers restart the walk. An enterprise user changing
a query expects fresh results rather than a continuation through another query.

Structured recipient search (`SearchFilter::To`) uses a disjunction of typed
`TO`, `CC` and `BCC` keys on both search surfaces. An enterprise user searching
for a recipient expects messages where that person was copied to appear too.
Cursors for filters containing this leaf, including nested filters, bind to
the three-header semantics. Cursors from the earlier single-header search get
the `page_cursor` invalid-argument signal so callers restart from page one and
include matching mail before the saved position.

Both search surfaces also include retained mail discovery gaps on every page,
including continuations: failed NAMESPACE, failed shared-prefix LIST, and shares
excluded by a reported ACL without lookup and read rights. Folder restrictions
filter known folder and namespace gaps; unknown account-wide discovery gaps
remain visible. DAV collection gaps do not affect mail search. Repeated reports
for the same scope, including a later per-folder refusal, appear once. Any gap
suppresses `estimated_total`: an enterprise user must see incomplete search
coverage rather than an apparently complete answer.

Both search surfaces record per-folder permission denial, scope revocation,
mailbox disappearance and incomplete search replies in `Page::skipped_scopes`.
A `Protocol(MissingField)` during search execution includes a FETCH that
answered a UID without its requested BODYSTRUCTURE or a negated attachment
criterion whose ESEARCH reply cannot establish membership. Healthy folders
continue. An enterprise user expects to find healthy mail and see which
folders could not be searched. Runtime skips retain the folder cursor scope
and error classification on every later page, including the final page,
deduplicated by scope with discovery gaps. Provider support diagnostics stay
on the page that observed the failure. An incomplete walk has no estimated
total. Checkout and authentication, missing selection data, transport, query,
unsupported commands, framing and cursor epoch failures still fail the call
so the user can see why the search stopped.
Canonical validated names retain their existing string ids; literal names
beginning with the reserved prefix and control-bearing names are escaped too. Scope routing, grouping, command-response correlation, push admission
and error/throttle keys use this same identity. LIST-STATUS pairs duplicate
responses in arrival order only when their retained mailbox identities match.
Display names remain readable.
Mailbox command helpers accept typed names alongside validated caller text;
APPEND, LIST patterns and NOTIFY filters retain typed addresses through encoding.
Hierarchy edits preserve a noncanonical parent's wire prefix for ASCII
hierarchy delimiters; unsupported non-ASCII delimiter combinations are refused.

### One command path

Every IMAP command - APPEND and MULTIAPPEND included - is a `types::Command`, encoded by one encoder (`codec::encode::encode_command`) into one form (`WireCommand`), and written by one sender (`driver::wire_send::send_wire_command`). There is no second payload type, no second encoder and no second send path.

`WireCommand` is a list of segments, each a list of `Bytes` chunks. A segment ends exactly on a synchronizing literal marker; the sender writes every chunk of a segment, flushes once, and waits for `+` before the next segment (RFC 3501 Section 4.3). The boundaries are STRUCTURAL: `CommandWriter` records each one as it emits the marker, so no code rescans encoded bytes to rediscover framing, and marker-shaped bytes inside a literal payload cannot be mistaken for a boundary because nothing looks. `CommandWriter` is the one place literal framing is decided: `string(data, utf8)` makes the quoted-versus-literal choice (NUL is rejected when the whole command is finished, so mailbox and metadata identities are never rewritten; printable ASCII is quoted, plus valid UTF-8 in UTF-8 mode, with control characters and DEL always a literal), and `literal` / `literal_bytes` choose the `+` modifier once, from the live `EncodeOptions` - LITERAL+ any size, LITERAL- and rev2 up to 4096 octets (RFC 7888 Sections 4-5, RFC 9051 Section 4.3) - with the literal8 form (`~{n}`) additionally needing an advertised BINARY on a non-rev2 connection (RFC 7888 Section 6, RFC 9051 Section 9). Admission establishes command capability prerequisites, including MULTIAPPEND and BINARY for NUL-bearing APPEND bodies outside the UTF8 wrapper; the encoder chooses body representation; the writer owns literal markers and segment boundaries. `literal_bytes` carries a payload by reference (a reference-count bump), which is how a message body reaches the socket uncopied. `WireCommand`'s `Debug` prints only its shape, and `AppendMessage`'s prints the body's length, so `?cmd` tracing cannot log a message or a credential literal.

Typed SEARCH string operands use `CommandWriter::string` with the live UTF-8 mode. CR and LF are retained as data and emitted in literals; NUL remains refused. The builder's explicit text view is for callers requesting raw syntax and diagnostics, and does not determine typed command framing. Account filter compilation preserves the operands and Boolean grouping through `SearchPlan`; provider queries enter as raw criteria. A nonblank `SearchRequest::provider_query`
is trimmed and structurally validated, replaces an `ALL` plan, and otherwise
is conjoined with the structured filter using IMAP implicit AND. Blank queries
are ignored. A `SearchFilter::ProviderQuery` leaf takes the same raw criteria
under the same validation, trimmed and wrapped in one explicit group so a
multi-key operand stays a single operand of the surrounding `OR` / `NOT`; a
blank leaf is `Request(Malformed)` rather than ignored. Every other blank
typed operand is refused the same way, on the tree as written before any of
it compiles (`refuse_blank_operands`): a blank `From`, `To`, `Subject`,
`Body`, `Labeled` or attachment name, because `SUBJECT ""` is a substring
search matching every message and could widen a stored rule that moves or
deletes mail. `In` is refused only when empty, literally or after decoding
an escaped id: a whitespace-only folder name is legal IMAP and the account
lists it under that id verbatim, so it is searched as that folder. This escape accepts IMAP SEARCH syntax, not Sieve syntax, and keeps arbitrary extension grammar. It does NOT accept caller-written literal syntax: the account's structural check (`validate_provider_query` in `account/search.rs`) refuses an unquoted `{n}` / `{n+}` marker (and so `~{n}`) as `Request(Malformed)`, because a literal is the one place the encoder lets a CRLF through inside criteria, and refusing it keeps every account caller's CRLF off the wire. A `{4}` inside a quoted string is data. This refusal is about raw text only: typed operands the account compiles from `SearchFilter` still reach the wire as literals when `CommandWriter::string` chooses one, so an enterprise user searching message text gets the same bytes searched regardless of connection encoding. The connection-level surface is different: raw `SearchCriteria` built through its public `From<String>` / `From<&str>` conversions keeps caller-written literals, as the next paragraph describes.

Caller-written literals in raw SEARCH-family criteria are the one place literal syntax enters from outside the encoder. `validate_search_criteria_crlf` judges the caller's ORIGINAL markers first (a `{n+}` the connection cannot take is `MissingCapability`, never silently rewritten); the walk (`write_criteria`) then copies every non-marker byte and every payload verbatim, skipping each payload by its declared length, and re-emits only the marker through the writer - a `~{n}` as literal8, so the literal8 rule applies. Two spellings can therefore differ from the caller's: a count with leading zeros is written canonically, and a `~{n+}` the connection may not send non-synchronizing loses its `+` and becomes a real segment boundary.

Command admission belongs to `connection/admission.rs`. The handle reports snapshot refusals before submission (`MissingCapability`, worded `<cmd> requires <cap>` for every capability gate; `InvalidState`; `InvalidInput`; ...). The driver reports changed session or capability prerequisites as `StateChangedBeforeSend`. QRESYNC parameters and VANISHED require confirmed `ENABLE QRESYNC`; advertised-but-disabled modes are sequencing errors (`InvalidState`), not unsupported operations. The encoder validates syntax and chooses wire representation without deciding command availability.

`connection/request.rs` pairs each ordinary typed request with its command and
consumer once. Handle submission and pipeline construction consume these same
requests. `execute_request` constructs a relative deadline; `submit_request`
preserves an existing absolute deadline across authentication or APPEND preflight.
Streaming FETCH and SASL retain their channel and negotiation state. Ordinary
FETCH and VANISHED-aware FETCH intentionally have different output types; the
pipeline's tuple-valued UID FETCH uses the same VANISHED-aware request as the
corresponding handle operation. Pipeline accumulators name consumer values,
with one Result added by execution, so LIST and SEARCH do not acquire a second
Result and fail their downcast.

`Consumer::on_response` returns a declined untagged response immediately. Both
driver routers publish it using the read frame's `code_emitted` flag, preserving
ordinary events before a later transport failure without duplicating ALERT or
NOTIFICATIONOVERFLOW. Most consumers retain only their solicited payload.
SELECT, APPENDUID, COPYUID and mutation-evidence consumers still retain responses
whose disposition depends on completion; their infallible `Finalized` envelope
keeps that evidence on NO/BAD as well as OK. Known LIST notification markers
are declined at receipt, in arrival order. Enterprise users expect unsolicited
mailbox observations to survive a failed command and arrive once.

Literal-free pipeline batches coalesce their chunk handles into one unsegmented `WireCommand` (`WireCommand::coalesce_unsegmented`) and pass through `send_wire_command`, preserving one flush without copying payload bytes.

**Session legality** is a property of the command: `CommandKind::legal_states` is the one table (RFC 3501 Section 6 and each extension's section; ID, CAPABILITY, NOOP and LOGOUT in every live state, LOGIN / AUTHENTICATE / STARTTLS in NotAuthenticated, ENABLE in Authenticated only, IDLE and the mailbox, APPEND, METADATA, NOTIFY, QUOTA, ACL, COMPRESS and UNAUTHENTICATE commands in Authenticated or Selected, message commands in Selected; no command in Logout). It is read twice, and the two reads report different facts. The handle reads it to refuse a command the caller should not have issued (`require_state(kind)`, `InvalidState`; `Pipeline::execute_raw` checks every command of a batch at execution and `idle()` checks IDLE). The driver reads it again when the command reaches the head of its queue (`prepare_command`, and `run_pipeline` for every command of a batch before any byte), and a refusal there means the session moved while the command waited: `StateChangedBeforeSend`, or `Closed` with `Unsent` in Logout. The driver's own internal commands (connection setup's CAPABILITY, the STARTTLS and COMPRESS upgrades, and the CAPABILITY refresh after STARTTLS, LOGIN / AUTHENTICATE and UNAUTHENTICATE) run under the stated invariant that their admission follows from state the driver owns; the check still runs for them. Session HISTORY is read beside the table at both sites: RFC 5161 Section 3.1 forbids ENABLE once any mailbox has been selected in the session, even after CLOSE or UNSELECT returns it to Authenticated. `ProtocolState::mailbox_selected` records that a SELECT or EXAMINE has succeeded (a refused one selects nothing), the snapshot publishes it, and `CommandKind::refused_after_selection` names the commands it gates (ENABLE only): the handle refuses with `InvalidState`, the driver with `StateChangedBeforeSend`. UNAUTHENTICATE starts a new session and clears it (RFC 8437 Section 2).

**Pending command effects** live in one tag-keyed map, `ProtocolState::pending`, shared by regular and pipeline dispatch. A `PendingEffect` is one of authentication (LOGIN / AUTHENTICATE), selection (SELECT / EXAMINE, carrying the mailbox), close (CLOSE / UNSELECT), logout, unauthentication, or a NOTIFY registration (NOTIFY SET or NOTIFY NONE, carrying the flags). `arm_effect` inserts it only after preparation (legality, then encoding) has succeeded and the caller has committed: `run_one_command` is `prepare_command` then `run_prepared_command`, which arms, and `run_pipeline` arms each command of a batch only after the whole batch has been prepared, immediately before its write (all together for a literal-free batch sent as one write, one by one when a synchronizing literal forces per-command sends). Preparation refusals therefore arm nothing and write nothing, so a command refused before its first byte cannot leave, say, a pending selection for the next command's tagged OK to complete. An effect is consumed only by the tagged completion carrying its own tag, on OK, NO or BAD alike; a foreign tag changes no command effect, although its response codes (CAPABILITY, NOTIFICATIONOVERFLOW) still apply. OK applies the effect; NO on a selection deselects and BAD does not (RFC 3501 Section 6.3.1); otherwise a refusal just drops it. An own tagged OK arriving before a required literal grant means the command never ran, and `disarm_effect` removes only that entry, because earlier pipelined commands still owe their completions. NOTIFICATIONOVERFLOW, tagged or untagged, clears the live NOTIFY flags and cancels only pending NOTIFY entries, never an unrelated session transition. A successful UNAUTHENTICATE clears the map with the rest of the session.

**Every driver command arm** (single command, upgrade, pipeline, IDLE) calls `finish_exchange` before it publishes the state snapshot or answers the caller, so retirement is one decision made in one place. It reads the typed framing the read loop recorded on `ProtocolState` (`Untouched`, `Synchronized` or `Desynchronized`), never inferring framing from an error variant: the connection retires when the exchange ended `Desynchronized` (including a pipeline that ended early with responses still unread) or when the session reached Logout. A refusal before the first byte (a preparation refusal, or a whole pipeline refused before any write) stays `Untouched`. Logout is the explicit unusable-session signal for cases framing alone cannot express, and it retires the session even after a `Synchronized` completion: a tagged LOGOUT OK, a mandatory post-transition capability refresh that failed, an upgrade that poisoned the transport after its tagged OK, and an AUTHENTICATE or LOGIN whose tagged OK failed the client's verification (an incomplete SCRAM exchange) all mark Logout, so the connection retires rather than serving later commands with stale capabilities, a poisoned stream or an unverified session. `finish_exchange` also receives the exchange's own error: once the framing is not `Untouched`, a desynchronization-class error (`Error::is_connection_fatal`: `Protocol`, `Parse`, `FetchLiteralLimit`, `Internal` with exchange evidence, ...) retires the session even when the last frame was the command's tagged completion, because a consumer that could not interpret a well-framed answer leaves the client unsure what state the server is in. The same rule runs at the dispatch completion (`retire_if_completion_unusable`, which also covers the driver's internal commands) and over a completed pipeline's per-command slots. An enterprise Outlook user whose connection may be silently corrupt expects a fresh connection, never the next command run on it. Server refusals (`NO`/`BAD`) and `ProtocolMissing` stay reusable. `a_consumer_failure_on_a_tagged_ok_retires_the_connection` pins the single-command case. Gated commands that refuse before their first byte stay `Untouched` and reusable. The shutdown LOGOUT drain's error is discarded (`let _ =` on the bounded `logout_best_effort` in `driver_task`).

**Transmission evidence for a failed write** comes from socket progress, not from which write failed. Every transport socket is wrapped at construction in `stream::Tracked`, which counts the octets the socket accepts; it sits BELOW TLS and below COMPRESS, because neither layer above reports its own partial progress (OpenSSL can push part of an encrypted record before its `poll_write` returns `Pending`, and a later poll can fail without ever having returned `Ok(n)`). The sender reads the counter when a command begins (for a coalesced pipeline batch, when the batch begins, never reset between its commands) and stamps any write or flush failure `Unsent` exactly when the counter has not moved, else `InFlight` (`write_failure_evidence`). A saturated counter reads as progress. TLS handshake and control traffic can only inflate the count, the conservative direction. The rule rests on two invariants: a failed write retires the connection, so nothing buffered above the socket is ever sent later, and COMPRESS drains its sync-flush output inside a successful write, so a new command cannot inherit undrained output. This is what lets a stale pooled connection's first-byte EPIPE stay `Unsent` (a plain retry) while a failure after any byte of a non-idempotent command reached the socket is `InFlight` (reconcile). Writes made inside an already-started exchange - IDLE's `DONE`, an AUTHENTICATE continuation reply - stay unconditionally `InFlight`, because their command is already on the wire.

ESEARCH `ALL` sets are normalized before expansion into the flat compatibility `SearchResult`. Parsed sequence bounds retain `*` as `SeqBound::Star`, distinct from the legal numeric UID `4294967295`; `*` is refused wherever it appears because its concrete value is unknowable from the response. Legal numeric maximum values can therefore be expanded normally. Legal overlap or repetition is sorted and merged, so both the 1e6 safety cap and the expanded ids count each UID once. An expansion that cannot be completed is `ResultLimit::SearchTruncated`, never a partial list presented as complete, and the solicited ESEARCH stays consumed by the command rather than being republished as an asynchronous event.

**SEARCH membership.** The ESEARCH decoder skips result options it does not model (`PARTIAL`, which names matches, and any unknown key) and the search consumer records the skip on the `SearchResult`. Its matches are private; a reader picks one of two doors. `into_membership` is for every reader whose omission is an action: the Basic, CONDSTORE and QRESYNC `UID SEARCH ALL` diffs (an omitted UID is published `Removed`), the inventory and Held-poll membership search (a baseline missing a live message), `list_uids` windows (a skipped listing range), native thread member resolution (a conversation member left untouched by an action reported done), the `UID SEARCH DELETED` check before plain `EXPUNGE` (an omitted foreign `\Deleted` UID would authorize expunging foreign mail) and the hydration absence probe. It refuses a flagged answer with `ProviderFailure::Missing`, even beside an `ALL`: every membership search is a plain `UID SEARCH` with no `RETURN` options, so an unrequested one is the server answering a different question and may carry the very matches whose omission would read as absence. The reply completed with sound framing, so the connection stays usable; a cursor does not advance and the failure is visible. An enterprise user would rather see a folder fail against a server that does this than see mail silently vanish. `into_best_effort_ids` is for user and criteria searches, whose results drive no removal, baseline or expunge, and ignores such options as RFC 4466 extension data is meant to be; an omission there costs only a missing result. The one exception is the attachment search, which evaluates `NOT` as a complement relative to its universe: there an omitted match under an odd number of local `NOT`s would surface as a hit the filter excludes, so a criteria leaf at negative parity (combined across every occurrence of the same leaf before the command is issued) is read through `into_membership` and a flagged answer leaves that folder visibly skipped. The universe and every positive leaf stay best-effort, since `AND`, `OR` and the universe restriction are monotone and an omission there can only hide a hit. An enterprise user expects incomplete coverage to be visible and results to respect the filter.

APPEND and MULTIAPPEND are `Command::Append { mailbox, messages, multi }`, encoded, validated and sent by the driver from live protocol state when the command reaches the head of the queue, exactly like every other command (see "One command path"). The handle (`ImapConnection::append` / `append_message` / `multi_append`) does only the client-side APPENDLIMIT check, then submits `AppendOne` / `AppendMany` requests with their paired `AppendConsumer` / `MultiAppendConsumer`; it makes no wire decision. That is the invariant: an earlier design built the bytes handle-side and queued them, which froze the mailbox encoding (modified UTF-7 versus UTF-8), the RFC 6855 `UTF8 (` wrapper, the RFC 7888 `+` markers and literal8 eligibility while the command sat behind another one. APPEND uses the driver's tag generator like every command. APPEND is not pipelinable (`CommandKind::pipelinable`): a batch does not run its APPENDLIMIT preflight, and the batch router does not hand an untagged `* OK [APPENDUID ...]` to an APPEND consumer that a head consumer claims first.

The APPEND arm of the encoder (`commands/append.rs`) validates against the live options: `MissingCapability("MULTIAPPEND")` when `multi` and the capability is absent, `InvalidInput` for an empty or wrongly-shaped message list, `InvalidAppendDate`, and flag-keyword errors; `\Recent` and `\*` are dropped from flags. The mailbox uses `opts.utf8_mode` (`UTF8=ACCEPT` or active rev2) like every other command. The body form is chosen WRAPPER FIRST: once `UTF8=ACCEPT` is enabled every message rides the RFC 6855 Section 4 `UTF8 (~{n}` ... `)` wrapper (active rev2 alone does not select it), and its literal8 payload is defined by RFC 6855 independently of the BINARY advertisement, so a NUL-bearing body inside the wrapper needs no BINARY. Outside the wrapper a NUL-bearing body takes `~{n}` and requires an advertised BINARY (RFC 3516 Section 4.4; active `IMAP4rev2` does not stand in, since rev2 folds in only BINARY's FETCH side), else `MissingCapability`. Every marker is the writer's choice: non-synchronizing per RFC 7888 (LITERAL+ any size, LITERAL- and rev2 up to 4096), and both literal8 forms additionally need BINARY and a non-rev2 connection.

Bodies are not copied. `AppendMessage::data` is `bytes::Bytes`, carried into the `WireCommand` by `literal_bytes` (a reference-count bump); only the small command syntax is allocated. A synchronizing literal ends its segment on the marker, so N synchronizing literals (bodies, or a non-quotable mailbox or date) give N+1 segments. `ImapConnection::append` borrows `&[u8]`, so it copies once into a `Bytes` to cross the channel; `append_message` takes an owned `AppendMessage` and copies nothing. The account layer's APPENDs (`draft_create`, and the Sent copy after `send_message`, `send_raw_message` and `draft_send`) all own their message and go through `append_message`. A failed write is stamped from socket progress like any other command's. Local refusals carry no transmission evidence of their own (a missing `Attempt` cause reads as `Unsent`), and `StateChangedBeforeSend` reports `Unsent` by construction; all are safe to re-issue because no byte has been written.

`AppendConsumer` and `MultiAppendConsumer` keep an untagged `* OK [APPENDUID ...]` whole, in arrival order in their buffer, remembering only its index. On success the tagged code wins and an unused untagged OK is surrendered as an event; otherwise the untagged OK is consumed as the answer and not republished. On failure everything, the untagged OK included, is surrendered.

A MULTIAPPEND's APPENDUID uid-set is believed only when it names exactly as many UIDs as messages were submitted (`MultiAppendConsumer::new(submitted)`), counted BEFORE anything is expanded, so `[APPENDUID 7 1:4294967295]` costs a subtraction, not four billion pairs. A range may be written in either direction (RFC 3501 Section 9) and expands ascending. A count that disagrees discards the code, as if the server had no UIDPLUS: the messages were appended, so an error would invite a retry that duplicates them. A single APPEND expands nothing and takes the first UID of the set, unchecked on purpose: refusing it would turn a draft that has an identity into `draft_create`'s unidentified success, which no later call can address.

`CopyConsumer` and `MoveConsumer` handle an untagged `* OK [COPYUID ...]` differently, because the tagged OK can carry a code of its own (under QRESYNC typically `HIGHESTMODSEQ`, RFC 7162) and a single slot let that code hide the COPYUID. `CopyResult` and `MoveResult` therefore carry two fields, filled by one shared `resolve_copyuid` on the success arm: `code` is the tagged code when it has one, else the retained untagged OK's code; `copy_uid` is the COPYUID wherever it came from (the tagged code when that is COPYUID, else the retained untagged OK), a dedicated `CopyUid` payload when present. The retained untagged OK is consumed exactly when it supplies `copy_uid`, i.e. whenever the tagged code is not itself COPYUID; when the tagged code is COPYUID the untagged one was not this command's answer and is surrendered at its wire position among the buffered responses. For MOVE an untagged COPYUID is the expected shape, not a quirk: RFC 6851 Section 4.3 asks a UIDPLUS server to send it in an untagged OK before the expunges, though some servers put it on the tagged OK instead. `MoveConsumer` retains only the first such OK, whole, with the length of its buffer at arrival; a second one is an ordinary untagged OK and is buffered. On a tagged NO the retained OK goes back into the buffer at its wire position (a COPYUID naming a move the server then failed is not this command's answer), and the EXPUNGE / VANISHED mutations are surrendered after the buffer, verbatim, as before.

On the UID MOVE fallback (COPY, STORE, UID EXPUNGE, for servers without MOVE) `MoveResult::code` mirrors the native path's tagged code: it is the final UID EXPUNGE's tagged code (under QRESYNC the source mailbox's new `HIGHESTMODSEQ`), falling back to the COPY's `code` only when the EXPUNGE carried none, and `copy_uid` is the COPY's. The EXPUNGE runs through `ExpungeConsumer::with_tagged_code` so the plain consumer's discarded tagged code is available; the plain `uid_expunge` is unchanged. Once COPY is acknowledged, a later STORE or EXPUNGE failure returns
`MoveFallbackIncomplete { copy, stored_deleted, source }`, with the CopyResult
boxed to keep the error enum compact. attempt(), response_code(), source(),
with_attempt() and connection fatality delegate to the failed source; equality
compares the progress and source. is_connection_fatal is no longer const.
The fallback no longer raises Unsent leaf evidence to InFlight. Account mapping
unwraps the source classification, and the BulkMove owner records the committed
Blocking Copied effect, incomplete source/destination folder identities and any
COPYUID destination messages. Completed STORE adds MarkedDeleted Repeatable.
The primary is the failed MarkedDeleted/Deleted leg with its own application.
An acknowledged retryable refusal or local capability/state refusal after COPY
requires protected PartialCommit reconciliation with CheckTarget and ObserveOnly,
without dedupe. This changes the fallback error shape from the former bare leaf;
no error classification or transmission evidence is invented.

APPEND resolves APPENDLIMIT (RFC 7889) before writing anything. The policy is read in one place, `ServerProfile::append_limit` (`AppendLimitPolicy`), which the profile, APPEND enforcement and the STATUS `APPENDLIMIT` item gate all share: a numeric `APPENDLIMIT=<n>` capability is `Limit(n)`, a global limit; a bare `APPENDLIMIT` is `PerMailbox { global_ceiling }` and sends a preflight `STATUS <mailbox> (APPENDLIMIT)`; a server advertising both keeps the numeric value as `global_ceiling`, and enforcement applies the minimum of that ceiling and the mailbox value, so the size check and the displayed policy agree. The STATUS preflight and the APPEND submission share one absolute deadline rather than each starting a fresh timeout. The STATUS reply is read from `items` *and* `ambiguous`, since NOTIFY STATUS makes the solicited reply wire-identical to a notification. Because that STATUS is a preflight, its failures are restamped `TransmissionState::Unsent` relative to the APPEND, as is a deadline that expires before submission: APPEND is non-idempotent, and leaking the helper's `InFlight` / `Acknowledged` evidence would send `DraftCreate` recovery down the reconcile path for a message no server ever saw.

## Connection state machine

CAPABILITY advertisements (including response-code form) and ENABLED lists are
adopted immediately on arrival, even when the enclosing command later returns
NO or BAD. Command consumers report that refusal without rolling back the
advertised capabilities or enabled wire mode. A pending LOGOUT retains its
command tag, and only that tag's completion consumes the pending effect: OK
transitions to `Logout`, NO/BAD clears the attempt, so a later command's OK
cannot end the session.
During LOGOUT, a BYE carrying a critical response code publishes both the code's
event and the distinct Bye event, once each.

The driver-owned command channel is the connection liveness signal.
`ImapConnection::is_alive()` reports whether the driver still owns the
receiver; this is separate from RFC session state, which can still say
`Selected` after a socket failure.

Driver-side I/O loss, BYE, parse failure, and protocol desynchronization
are connection-fatal. Before returning such an error, the driver closes
the command receiver and moves the session to `Logout`. The pool filters
dead parked members during checkout and never returns a dead checked-out
member to the idle list. Tagged NO/BAD responses and local validation or
capability errors leave the connection reusable.

A timed-out or cancelled command is a third case, decided by admission. Each
wire command (`connection/reply.rs`) is queued, claimed, committed, or
withdrawn, arbitrated by compare-exchange on one state word shared by the
caller's `Pending` and the driver's `Reply`. The driver claims at the head of
its queue, before `prepare_command`, and only the claim can take the payload,
so the driver never writes or answers a command it did not claim. The claim
does not end withdrawal: the driver commits (`CommitGate::commit`) just
before it offers the command's first byte to the stream, after every
refusal-before-send decision and before arming any pending state effect
(`commit_before_first_write` in `driver/wire_send.rs`), and answering commits
too, so a won withdrawal is never written and never answered. The window
between claim and commit is the wait for the command's first outbound
bandwidth grant (see "Bandwidth metering"); the driver races that wait
against the withdrawal and returns at once when the caller leaves. The commit
point is the first offer, not the first socket progress: once a byte is
offered, a TLS or COMPRESS layer may hold it while the socket counter has not
moved, so nothing past the commit is withdrawable, and nothing before it can
be buffered anywhere (the previous command ended with a successful flush).
The submit helpers own the deadline, because they are the only code that
knows the phase, and admit strictly: reserve a channel slot under the
deadline, re-check it, and only then send, so a deadline gone at or during
admission submits nothing and is `Timeout` / `Unsent`. A caller that leaves
before the driver commits its command withdraws it: it is never written, the
evidence is `Unsent`, and the connection is not abandoned. A command still
queued has its payload (an APPEND's bytes, a streaming consumer and with it
the caller's item sender) released at once; a claimed one leaves the payload
to the driver, which drops it when it sees the withdrawal. Once committed,
the driver completes the exchange (cancellation safety by socket ownership);
a caller that leaves with no answer in hand reports `InFlight` and marks the
connection `abandoned`. An answer already buffered when the deadline fires
wins the tie. Because answering commits, a refusal the driver is answering
at the instant the caller leaves can read `InFlight`; that window is
accepted as conservative. A reply dropped by a dead driver is `Unsent` when
never committed and `InFlight` once committed, and does not mark the
connection abandoned (it is already not reusable). Every gated path commits
this way: a regular command, a pipelined batch (once, before the first byte
of its first sub-batch, whichever send branch writes it), IDLE, and the
STARTTLS and COMPRESS upgrades (a COMPRESS withdrawn there closes its read
boundary and leaves the connection usable). Connection setup and the
transition CAPABILITY refresh have no admission cell and are not gated. A withdrawn command's shell keeps its channel slot until the
driver dequeues it, so a channel full of withdrawn commands behind a stalled
head still blocks new admissions until their deadlines (each then
truthfully `Unsent`), while the connection reads reusable unless something
abandoned it.

`PooledConn::drop` parks only a member that `is_reusable()` (alive AND not
abandoned). Without this, the next checkout queues behind the still running
claimed command and times out in turn, so one slow command cascades into a
run of spurious timeouts on the same connection. `Pipeline::execute(timeout)`
and `execute_dynamic(timeout)` use the shared submission helper with one
deadline covering admission and execution. Expiry returns
`PipelineError::Timeout`: withdrawal before commit is `Unsent` and preserves
reuse; an unanswered committed batch is `InFlight` and abandons the
connection. A caller timeout returns no per-command results. IDLE follows the same arbiter: its
admission races capacity against the cancel token and the event deadline,
and every departure from its wait that would send DONE (an event, `Cancelled`,
`Timeout`) first withdraws, returning the departure's value with nothing
written when the IDLE was never committed. A committed IDLE must complete DONE; a
DONE handshake that times out, or an `idle()` future dropped after the commit,
leaves the connection abandoned, while token cancellation that completes
DONE leaves it reusable (push re-IDLEs on it).

An abandoned connection's LAST handle aborts its driver (`ImapConnection`'s
`Drop`). The driver committed an exchange whose caller is gone; closing
the command channel cannot reach a driver blocked in that exchange, so
against a stalled peer it and its socket would otherwise outlive every
handle, unreachable by `close()`. A connection that is not abandoned keeps
the graceful path, the bounded best-effort LOGOUT. `abort` only requests
cancellation; `terminate().await` remains the guarantee `Account::close()`
relies on.

The driver's terminal best-effort LOGOUT (run when the last handle drops
and the command channel closes) is time-bounded (`LOGOUT_DRAIN_TIMEOUT`,
5s): it runs on a detached task, so an unbounded BYE/OK drain against a
stalled or half-open peer would leak the task and its socket for the process
lifetime, the same hazard the IDLE DONE handshake bounds. The pool retains a
join handle for each registered driver after its connection handle disappears.
`Pool::close` waits for that detached LOGOUT to finish, then aborts and joins
the driver if the bound expires. On timeout the transport is dropped without
the graceful exchange.

An untagged `* BYE` is fatal in every driver read loop except single-command
dispatch while servicing LOGOUT. RFC 3501 Section 6.1.3 requires that BYE
before LOGOUT's tagged OK, so dispatch passes it to `LogoutConsumer` and keeps
reading for the tagged completion. A missing BYE on tagged OK remains
`ProtocolMissing`; a tagged NO/BAD remains the server's refusal. BYE stays
fatal for APPEND, pipeline batches, IDLE's wait for its `+` grant, IDLE (and
its drain), literal continuation waits, and the terminal best-effort LOGOUT
drain. Regular and APPEND commands use one response loop parameterized by
continuation policy. Every untagged response still passes through one
prologue, `process_untagged_prefix`, which emits critical response-code events
before applying the BYE guard. The command kind is supplied by single-command
dispatch (including APPEND), which is the only path allowed to accept LOGOUT's
expected BYE.
That order keeps an `ALERT` carried on a fatal `* BYE` from being lost when
the error unwinds the command. `short_circuit_on_bye` is private to the driver
module and reachable only through that prologue, so no read loop can re-derive
the ordering and get it wrong. The loops that have no consumer to route to
(IDLE and its `+` grant wait, the post-DONE IDLE drain, the best-effort LOGOUT drain, and the
synchronizing-literal continuation wait *when no pipeline is in flight*) share
their entire untagged arm as `process_untagged_as_event`: prologue, then
forward the response as a typed event exactly when the prologue did not already
publish its critical code as one. They remain separate machines below that arm -
they disagree on termination, on the foreign-tag rule, and on whether a
continuation or greeting is fatal - so only the arm is shared. The loops that do
have a consumer (command dispatch, the pipeline batch, and the continuation wait
under a pipeline) call the prologue directly, because for them the forward is
conditional on classification. The guard is fed by
`ProtocolState::apply_side_effects`'s
`SideEffectDigest`. The digest is `#[must_use]` and its `had_bye` field is
private, so a new loop cannot silently ignore it. BYE is recognized from
the status tag alone, independently of the response code it carries, so
`* BYE [CAPABILITY ...]` cannot be routed away by the capability
side-effect arm. The error preserves the BYE text and structured response
code (`Error::bye_with_code`), which is what the account layer maps to a
specific `RecoveryClass`; response-code events (e.g. ALERT) are emitted
before the short-circuit fires. The prologue takes the `TransmissionState` of
the command the loop is serving and stamps it on the BYE error. Every read loop
reads only after writing, so each passes `InFlight`: a BYE does not complete the
active command, and an unstamped BYE read as `Unsent`, which let a non-idempotent
command the server may have executed be retried blind. Single-command dispatch
passes its kind to the prologue; only LOGOUT suppresses the short-circuit and
routes the BYE to its consumer. Other loops supply no such exception. The
best-effort LOGOUT drain states the phase too, though its errors are discarded
at teardown. Command results are published to the state watch channel *before*
the caller's oneshot is answered, so a caller that observes the result always
sees the matching snapshot.

A pipelined batch is admitted before anything happens to it: `run_pipeline`
refuses, over the whole original command vector and before grouping or any
byte, a batch holding a command whose `CommandKind::pipelinable` is false
(SELECT, EXAMINE, CLOSE, UNSELECT, LOGIN, AUTHENTICATE, LOGOUT, UNAUTHENTICATE,
STARTTLS, COMPRESS, IDLE, ENABLE, APPEND - an `Internal` error, since only a
crate bug can build one: the `Pipeline` builder has no method for them), a
command the live session does not permit (`admit_live`, the shared
`connection::admission` policy, as for a single command), and a command the
encoder refuses. `admit_live` reports every head-of-queue refusal as
`StateChangedBeforeSend`, and that is enforced, not conventional: the handle's
admission returns a `HandleAdmitted` proof that only `connection::admission`
can mint, and both doors onto the driver queue (`submit_driver_command` and the
IDLE send) require one. A live refusal therefore always means the session moved
after the handle admitted the command, never a permanent refusal the handle
skipped. EVERY command, of every
sub-batch, is encoded before the first byte of the first sub-batch, so no
refusal can land after an earlier sub-batch has run. The batch is encoded and
admitted against one state snapshot, which holds because no pipelinable command
changes the session state or the encode options.

Sub-batches split on `CommandKind::untagged_routing_key`, not on the kind:
two commands share a sub-batch only when no untagged response can be solicited
by both, since head routing would hand one's answer to the other. Distinct
kinds share a key where `classify` makes a response `OnlySolicited` for both:
GETQUOTA / GETQUOTAROOT / SETQUOTA (`QUOTA`), the three search forms (tagless
`SEARCH`, uncorrelated `ESEARCH`), LIST / LIST-STATUS / STATUS (`LIST`,
`STATUS`), and UID FETCH / EXPUNGE (`VANISHED (EARLIER)`). The one exception,
MYRIGHTS across distinct targets, is described with its mailbox correlator
below. A classifier test checks
every pair of pipelinable kinds with distinct keys against `classify`, so a new
shared row fails until the key groups it.

The send phase follows the encoded segments, never the negotiated literal
mode. When no command of the batch has a segment boundary, the batch is one
coalesced write, flushed once; otherwise `run_pipeline_batch` sends command by
command through `send_wire_command`, so a synchronizing literal (no literal
extension, a LITERAL- literal past 4096 octets, a literal8 the connection may
not send non-synchronizing) is always granted before its payload.

The batch's result is per command, in three lanes (`PipelineEnd`). A refusal
before the first byte is the whole batch's error (`PipelineError::Driver`) and
nothing ran. Once the batch is on the wire, a failure that ends it (a lost
connection, a BYE, a desynchronized response) never replaces a result the
server already gave: a command that was answered keeps its result (completed),
one that may have reached the server but was not answered carries the failure
stamped `InFlight` (outstanding), and one of which no byte was written carries
it stamped `Unsent` (unsent). Which commands may have been written is judged
from the socket counter: every command of an earlier sub-batch, every command
of a coalesced write that moved the counter at all, and in a command-by-command
send every command before the failing one, plus that one if the counter moved
since it began. The failure's own error is stamped against the counter read
once before the first sub-batch. A batch that ended early retires the
connection whatever the failure was, since commands may be left on the wire
whose responses nobody will read. The stamps ride `Error::with_attempt`, a
no-op for `Protocol` and `Parse`, so such a slot reads as `Unsent` in either
lane; both are provider-contract violations whose recovery does not depend on
it.

A pipelined batch reads from the socket in two places, not one, and both use
the same router. Whenever it is sent command by command, commands already on
the wire have tags still pending and their responses arrive during a later
command's continuation wait. The routing tables are therefore built before the
send phase, and `wait_for_continuation` takes an optional `PipelineRouting`:
an earlier command's tagged response is its own completion, an untagged
response solicited by an earlier command reaches that command's consumer, and
side effects are applied exactly once at read time. Two rules govern the
command currently negotiating its literal. It is the EXCLUSIVE upper bound on
untagged ownership - the server has not received it, so it cannot have executed
it, so no solicited response for it can exist and neither it nor any later
command is an eligible owner. And its own tagged `NO`/`BAD` is its ordinary
per-command result rather than a batch error: the sender abandons the rest of
that command's bytes (the server has ended its parsing state, so the remainder
would read as a new command) and the batch continues. A tagged `OK` there is
the same non-fatal `ProtocolMissing` as outside a pipeline, recorded in that
command's result slot (the consumer is discarded, never finalized, because
finalizing would report success for a command that never ran; its own NOTIFY
registration is disarmed by tag, leaving the other commands' pending
registrations in place) and the remainder abandoned like a
`NO`. It is safe because the send phase is sequential while a literal is
synchronizing: the only batch bytes on the wire are earlier commands (complete)
and this command's first line, and no later command has been written for the
server to read as the missing literal. This is what keeps a `NO` for command #1 from being
reported as a failure of command #2, and what stops a `* MYRIGHTS` solicited by
command #1 from being downgraded to an anonymous event while the batch
completes with a silently short result.

Outside a pipeline the continuation wait is told its command's own tag (`own_tag`, threaded through the sender), because exactly one command is on the wire and the wait can therefore separate three tagged cases. The command's own `NO`/`BAD` is an ordinary refusal, `Acknowledged`, and the unsent remainder is never written. Its own `OK` with no `+` first is the server completing the command without granting the literal it owed: the exchange is over and the framing intact, so it is the non-fatal `ProtocolMissing`, and the remainder is likewise never written (it would be read as a new command line). The command did not execute, so `ReadLoop::next` calls `ProtocolState::disarm_effect` for its tag before applying that `OK`; this removes the command's pending effect (such as authentication, selection or a NOTIFY registration), while its response codes still apply. Without this a LOGIN whose credential literal never reached the server moved the session to Authenticated. A `NO`/`BAD` leaves the pending effect for normal tagged-response processing to consume: SELECT deselects on `NO`, but not on `BAD`. Any other tag can belong to nothing, so it is a desynchronization, `Protocol`, connection-fatal. Under a pipeline `ReadLoop` validates tags and applies effects before the router assigns completions to result slots, reaching the same verdicts (`early_ok_error` is the one shared definition of the own-tag `OK` error). One accepted limit applies to both modes, for a tagged reply of any status at a LATER literal of a multi-literal command (a MULTIAPPEND's second message): the inter-literal text has already been written, but the sender ends every segment on its synchronizing marker before waiting, and a conforming server answers only at a marker (RFC 3502 permits a `NO` there), so it has read everything sent and the wire is in sync, as for the first literal. Only a server replying straight after a literal body with no marker would desync it; that is not made fatal, because doing so would drop the connection on the legitimate mid-MULTIAPPEND `NO`. Transcript tests pin the conforming case: `a_later_multiappend_message_refused_at_its_marker_leaves_the_wire_in_sync` for MULTIAPPEND; `a_later_literal_refused_at_its_marker_leaves_the_wire_in_sync` and `a_later_literal_over_the_literal_minus_limit_refused_at_its_marker_leaves_the_wire_in_sync` (a two-literal SETMETADATA, with no literal extension and under LITERAL- with literals above 4096 octets) for single-command dispatch; and `a_pipelined_command_refused_at_its_second_marker_is_its_own_result_without_a_literal_extension` and `..._over_the_literal_minus_limit` for the same command inside a pipelined batch, where the refused slot holds the `NO`, the neighbours complete, and none of the second body reaches the wire. IDLE does not use this wait: `wait_for_idle_grant` applies the same three rules to IDLE's `+` (own `NO`/`BAD` refuse IDLE, own `OK` without `+` is `ProtocolMissing`, a foreign tag is `Protocol`), with no literal to abandon, and stamps transport failures `InFlight` because the IDLE command is already on the wire.

Untagged ownership normally goes to the head consumer (the first still-active
command eligible to own the response), with one exception taken first. An
ESEARCH carrying a search-correlator names its command outright (RFC 4466,
RFC 4731 Section 3.1), so `correlated_esearch_owner` routes it to that command
when the tag is one of this batch's commands and `classify` makes ESEARCH
solicited for its kind, and then decides by that command's state: still active
and below the untagged-ownership bound, deliver to it; already finalized, drop
the ESEARCH as surplus solicited data for a completed command (the same answer
`SearchConsumer` gives surplus SEARCH/ESEARCH), since `classify` makes ESEARCH
`Impossible` as an asynchronous event and the correlator says outright whose it
is. Head routing alone handed a
second pipelined search's ESEARCH to the first search's consumer, which
buffers a foreign-tagged ESEARCH and surrenders it as an event, so the second
search finalized on its tagged OK with no result: a spurious "OK but no
ESEARCH" omission error for a server that merely interleaved two pipelined
searches. Anything that fails a condition (a tagless ESEARCH, a tag from
outside the batch, a tag naming a not-yet-received command, a tag naming a
non-search command) takes the ordinary head-consumer path unchanged.

A `* MYRIGHTS` is correlated the same way by its mailbox
(`correlated_mailbox_owner`), because MYRIGHTS is the one same-key exception
to sub-batch splitting: MYRIGHTS commands with distinct targets share a
sub-batch, so a folder listing's rights probes cost one exchange. Two MYRIGHTS
for one exact target still split, since the mailbox could not tell their
answers apart; no other kind is exempt (STATUS shares its key with LIST and
LIST-STATUS, whose answers name no single target, and a NOTIFY STATUS for the
target looks like the answer). The match is exact mailbox identity
(`MailboxName::matches_mailbox`), never case folding: the unique command whose
target equals the response mailbox is found over the whole batch first, then
its state decides - finalized drops the response as surplus, active and
received delivers it, unsent or no unique match takes the head path, where
each MYRIGHTS consumer still checks the mailbox itself. An answer spelled
differently from the request therefore leaves that command's rights missing
(`ProviderFailure::Missing`), never assigns another folder's. `classify` is
unchanged. The account layer reaches this through
`ImapConnection::my_rights_batch` (one runtime-sized batch, one deadline for
the whole batch).

The codec draws the line that decides which of those two buckets a bad
response lands in. A response opening with a keyword the codec claims to
parse cannot degrade to `UntaggedResponse::Unknown`: it becomes
`nom::Err::Failure`, which the connection surfaces as `ProviderFailure::Parse` and
the account boundary maps to `Protocol(ParseFailed)` /
`ProviderContractViolation`. Inside FETCH the gate is per attribute
(`codec/decode/envelope_fetch.rs::has_closed_grammar`): attributes with a
closed grammar (`UID`, `FLAGS`, `RFC822.*`, `INTERNALDATE`, `MODSEQ`,
`SAVEDATE`, `PREVIEW`, `EMAILID`, `THREADID`, `X-GM-*`, the sectioned
`BODY[...]` / `BINARY[...]` / `BINARY.SIZE[...]` forms) hard-fail.
`ENVELOPE`, `BODYSTRUCTURE`, and bare `BODY` additionally gate their safe
fixed prefixes (ENVELOPE's ten fields; single-part and multipart body
prefixes, applied recursively to every multipart child up to the typed
decoder's depth cap) *and* the balanced close of the outer structure, since
an extension tail is open in its contents but never in its framing. They
retain tolerance for the contents of those tails at every nesting level;
only fixed-arity violations hard-fail. Any entirely unmodelled attribute
also stays on the tolerant skip path: a failure there is at least as likely to
be a modelling gap of ours, and parse failure is connection-fatal. Separator
handling is uniformly multi-space for the same reason.

The strict lane must therefore never fire on a shape a real server sends.
`X-GM-LABELS` is the worked example: Gmail sends system labels as bare
backslash-prefixed atoms (`(\Inbox \Sent Important "Muy Importante")`), which
`astring` cannot express, so the label grammar is `"\" atom / astring` and
`X-GM-MSGID` / `X-GM-THRID` accept the quoted decimal some proxies emit.
Labels are decoded into `FetchResponse::gmail_labels` (modified UTF-7 decoded
for astring labels, system labels verbatim); requesting them needs
`X-GM-EXT-1`, and they count toward the buffered-FETCH byte estimate. The
generic IMAP account layer assigns them no folder semantics.

From the commit onward, cancellation safety comes from socket ownership:
dropping a caller's future does not cancel the wire exchange. The driver
completes the command and preserves framing before accepting the next
command. Before the commit nothing of the command has been offered to any
layer of the stream, so a departing caller withdraws it instead (see
"Connection state machine").

## Typed events

`TypedEvent` carries every unsolicited response (EXISTS, EXPUNGE, FETCH, FLAGS, STATUS, METADATA, NOTIFY-routed events). `drain_events()` and `next_event()` give callers ordered access.

Which ongoing NOTIFY response types a registration can produce is derived in
one place, `types::notify::NotifyFlags`, built directly from the
`NotifySetParams` (`From<&NotifySetParams>`); the STATUS indicator only asks
for the initial snapshot and sets no ongoing flag. The flags a NOTIFY SET or
NOTIFY NONE will install are armed before the command is sent, on both the
single-command and the pipeline path (`ProtocolState::arm_effect`), keyed by
that command's tag; only that tag's tagged `OK` installs them, so two
registrations in one pipeline cannot consume each other's effect. A
NOTIFICATIONOVERFLOW (untagged or as a tagged response code) clears the active
flags and every pending registration: an enterprise client must fall back to
polling rather than assume push survived a server-reported loss. A tagged `OK`
that arrives before a synchronizing literal was granted disarms only that
command's pending effect: `ReadLoop::next` uses `LoopPolicy::early_ok_tag`
to call `ProtocolState::disarm_effect` before applying the response on both
paths. Other commands' pending effects remain intact; the pipeline router
then records the premature completion as an error. LIST-EXTENDED derives its
marker-filtering policy inside its consumer from the selection options
(`ListExtendedConsumer::new`): with SUBSCRIBED, `\NonExistent` / `\NoAccess`
are legitimate solicited results and are not reclassified as NOTIFY events,
so the direct and pipelined paths cannot disagree. LIST-STATUS returns
`ListStatusEntry { mailbox, status }` per solicited mailbox.

`connection/typed_event.rs::TypedEvent` is the sole server-event vocabulary.
Its private `EventClass` table supplies queue priority and whether an event
ends an IDLE wait. Capability changes and plain OK keepalives are transparent;
the driver already applied their bookkeeping. Sync meaning belongs solely to
`account/push.rs`, not a second connection-level impact API. RECENT, EXISTS,
EXPUNGE, VANISHED and FETCH invalidate the selected folder: enterprise users
expect mail delivered through another client to appear even when RECENT is
the only hint. STATUS and LIST invalidate their named folder.

`DriverEventSink` never waits on the event receiver. It buffers critical
events up to 4096 by default; requeryable and resyncable events are dropped
under backpressure. Every backpressure drop while the receiver is live,
including a critical event rejected at the buffer cap, contributes to a
`QueueOverflow` marker. The marker follows older pending critical events. Once
a loss is pending, later events join that loss window and are counted until the
marker is delivered, so neither a newer event nor the marker can overtake the
event sequence it summarizes.

### Scope wakes from data commands

Two routes feed `Account::scope_wakes` from data commands (`account/wakes.rs`).

**Responses no command kept** (`connection/evidence.rs`). Only push sessions
read their event queue, so a pooled data session or a retained selection
publishes what reaches its event sink (a declined FETCH during a SEARCH, a
FETCH during NOOP, what a failing consumer surrenders) as evidence instead,
attributed per response at the read loop to the selection it belongs to.
`ProtocolState` computes that provenance in wire order as it applies each
untagged response; the driver publishes through an `EvidenceSink` the pool
installs on every session it registers (the primed one included), so delivery
does not depend on who holds the session or whether the command succeeds, and
queue backpressure loses nothing. A checkin discards the queue's contents as
hygiene (a data session's ALERTs had no reader before either; logging raw
server text would bypass the diagnostics consent tiers). Provenance:

- Outside a SELECT or EXAMINE, the current selection: by UID when it is
  validated, sticky and its UIDVALIDITY known, otherwise by folder alone; with
  nothing selected, nothing.
- During one, a response after `* OK [CLOSED]`, or with nothing selected
  before, is the target's, resolved at the tagged completion: by UID under the
  validated selection when the result validated, by folder alone when the
  SELECT was refused or its answer failed validation (the server may have
  selected the mailbox, so its UIDs are withheld from then on). A response
  before `[CLOSED]` is the previous selection's when the server must send the
  delimiter (QRESYNC enabled, IMAP4rev2 active, or CONDSTORE/QRESYNC
  advertised, RFC 7162 Section 3.2.11) and the target differs; it is published
  when read, since the SELECT consumer reclassifies it only at finalize
  (`Finalized::prior_selection_events`). Where the delimiter was not promised
  (or the reopen is of the same mailbox) but arrives, the responses before it
  are published under the previous selection when the `[CLOSED]` is read
  (not at the completion, which a BYE or a read failure may never reach),
  count guard included: the state holds, through that ambiguous phase, only
  a changed bit and the UIDs that carried FLAGS, and releases them as one
  change whose flag checks are all recorded before its wake. With a previous
  selection and no `[CLOSED]` at all a response may be either mailbox's and
  publishes nothing, except on a reopen of the same mailbox, where it wakes
  that folder; the account avoids that case by leaving the previous mailbox
  first where it safely can (Basic cursor below). A response read while the SELECT still waits for a
  synchronizing literal's `+` is the previous selection's for certain (the
  server does not have the command yet): it is attributed and counted as
  outside any opening, against the saved prior selection a BAD restores.
  A BAD after an observed `[CLOSED]` deselects.
- A SELECT's own FETCH rows are its result (`SelectedMailbox::changed_messages`)
  only for a caller that reads them. `SelectOptions::changes_as_events`, which
  the account sets for every purpose but a changes pass (`Read`, `Mutate`),
  reclassifies them as events, published under the opening's provenance
  above: another client's flag update the server reports while a hydration
  or a mutation opens the folder is evidence, not swallowed.
  `SelectedMailbox::changes_ambiguous` marks a result whose rows no
  `[CLOSED]` delimited from a previous selection of another mailbox (or of
  the same mailbox under another or unknown UIDVALIDITY); the changes passes
  treat those rows as hints (see the Basic cursor below).
- A FETCH row with a UID is evidence, and a flag check when it carries FLAGS;
  a sequence EXPUNGE and a live VANISHED are evidence; a UID-less FETCH and
  `VANISHED (EARLIER)` are not.
- EXISTS and RECENT pass a count guard: each is news only when it differs from
  the count the session already knows. The EXISTS baseline is the opening's
  last EXISTS adjusted in wire order by every EXPUNGE and live VANISHED,
  consumed ones included; RECENT is its own last-reported value. A server that
  repeats the same EXISTS on every command never wakes, an unknown baseline is
  never news, and our own APPEND or COPY into the selected folder wakes it once.

**What a command's own consumer claims.** When a response inside a data
command, on a session the operation itself selected on the folder, names a
message outside the command's operand, the account wakes that folder:

- a flag or destroy `UID STORE` answer with a FETCH row whose UID is outside
  the operand, read before any refusal is mapped, on tagged `OK` and guarded
  `NO`;
- a `UID MOVE` (or the fallback's `UID EXPUNGE`), or a destroy's `UID
  EXPUNGE`, whose live `VANISHED` names a UID outside the operand, or that
  reported more sequence `EXPUNGE` frames than the operand has UIDs; an
  unrelated `EXPUNGE` hidden inside the count is accepted as a miss;
- every acknowledged no-UIDPLUS plain `EXPUNGE` a destroy runs, whatever it
  reports: a message another client marked `\Deleted` between the `UID SEARCH
  DELETED` check and the `EXPUNGE` is removed with ours, and the frame count
  cannot show it (one of ours may have vanished independently), so the wake
  is what makes the next pass read that removal;
- the no-MOVE fallback's intermediate `STORE +FLAGS.SILENT` with a FETCH row
  outside the operand (`MoveResult::fetches` carries those rows out of
  `uid_move_messages`; it is empty on the native path);
- a streaming raw body read (`open_raw_rfc822` and the poller's
  `fetch_raw`) or an attachment-search `BODYSTRUCTURE` FETCH with a row for
  an unrequested UID. A buffered `UID FETCH` (hydration, the draft read)
  never hands such a row to its caller: `FetchConsumer` declines every row
  whose UID is outside a finite UID operand when it is read, slimmed to its
  sequence number, UID, FLAGS and MODSEQ, so it is published through the
  first route under the session's selection, and survives the command's
  tagged refusal, its result limit, or a literal over budget that ends it
  before finalize. The retained inventory walk does not observe such rows
  itself (it is establishing the folder), but its buffered FETCH declines
  them like any other, so they wake the folder through the first route.

"The operation selected the folder" includes a retained selection leased for
that folder: the lease is bound to the mailbox and its registry incarnation, so
its responses belong to the folder as surely as a fresh SELECT's.

A native `UID MOVE` or a `UID EXPUNGE` that ends in a tagged refusal still
delivers its evidence: its consumer surrenders what it buffered to the event
sink, which publishes it under the selection it was read in. A buffered FETCH
that fails discards only rows of its own operand (the others were declined
when read). When the
no-MOVE fallback fails after its STORE succeeded,
`Error::MoveFallbackIncomplete::fetches` carries the STORE's rows, which the
account observes like a successful move's.

A FETCH row without a UID is ambiguous (a target's answer with the UID left out
reads the same) and wakes nothing. No MODSEQ is recorded from this evidence: a
misattributed cache entry corrupts a guard. On CONDSTORE and QRESYNC folders
the brought-forward changes pass reads the change. A Basic pass reads flags
only from whatever FETCH rows its SELECT happens to carry, so a FETCH row
outside the operand that carries FLAGS, on an attributable selection, also
leaves a **pending flag check** (folder, UIDVALIDITY, UID), recorded before the
wake is sent. Both Basic runners (the Basic walk and the NOMODSEQ downgrade)
report `Updated` for each taken check whose UID is in both the baseline and
the live set, once per pass alongside SELECT's rows; any other UID (expunged
since, or an arrival the diff reports `Added`) is dropped. No `UID FETCH
FLAGS` is issued: `Updated` carries no flags and asks the consumer to
rehydrate, and membership is the pass's live set. The checks are keyed by
name and UIDVALIDITY rather than registry incarnation, since IMAP never lets
one `(mailbox, UIDVALIDITY, UID)` name two messages. Every changes pass takes
the checks of its cursor's UIDVALIDITY before its SELECT is sent, so a check
taken is one its SELECT's snapshot can describe (another UIDVALIDITY's are
left for the epoch that owns them, since a delayed pass must not erase a newer
one's; a SELECT reporting another UIDVALIDITY fails the pass); checks
recorded later stay pending; a failed or cancelled pass returns what it took.
A completed Basic pass spends what it took once its terminal checkpoint is
enqueued, which is best effort like every wake. QRESYNC and CONDSTORE passes
spend only the checks they covered (a UID they reported `Updated`, or one
their live set no longer holds) and return the rest: a replay's
HIGHESTMODSEQ does not prove it saw a change another session saw (RFC 7162
lets a FETCH MODSEQ run ahead of it), and the check is a later Basic pass's
only trace of it after a NOMODSEQ downgrade. Not-sticky folders never get
checks (a retained selection's poll fetches and compares flags itself). Beyond 4096 UIDs
per folder the UID hint is lost and only the wake remains; a 257th folder
evicts another folder's checks.
An enterprise Outlook user who marks a message read on their phone expects the
desktop to show it read, even against a server without CONDSTORE.
Data-derived wakes of one folder are spaced by `OBSERVED_WAKE_INTERVAL` (30 s),
counted from the last wake delivered to a subscriber, because the sync engine treats a hint that arrives during a pass
as a reason to skip the next wait and steady evidence would otherwise defeat
the adaptive cadence; a suppressed wake costs latency only. Retention wakes are
not gated. An enterprise Outlook user who marks a message read on their phone
while the desktop is moving mail in the same folder expects the desktop to show
it promptly, not at the folder's next backed-off poll.

IDLE returns `IdleEvent::Event(TypedEvent)`, `Timeout`, `Cancelled`, or
`ServerTerminated`. It wraps actionable events without converting their
payloads. METADATA and legacy SEARCH remain parsed extension responses,
including SEARCH's original MODSEQ and number semantics. Queue loss retains
`dropped_count` and `since` and never masquerades as a server ALERT.
Mailbox METADATA invalidates its named folder; empty-mailbox server metadata
and other extension responses conservatively invalidate the account.
The two payload-free metadata variants were removed because no producer
constructed them; the parsed METADATA response remains the authority.

NOTIFICATIONOVERFLOW invalidates account-wide coverage and ends the push
session as `Lost`. The next session reissues NOTIFY through normal setup;
enterprise users expect non-selected folder updates to resume after the server
clears registration. Local queue overflow invalidates account-wide coverage
without discarding an otherwise valid NOTIFY registration.

## Streaming FETCH

Streaming never drops responses. The driver-side consumer is a bounded pipe (`BoundedStreamingPipe`, default capacity 64) that pre-reserves an `OwnedPermit` *before* each socket read, so a slow consumer applies TCP backpressure instead of either buffering without limit or silently discarding under a failed `try_send`.

The unit of delivery and backpressure is a complete `FetchResponse`, not a
literal chunk. `WireReader::read_one_limited` waits for
`response_frame_len_limited` to find the response's final CRLF before invoking
the complete-mode parser. `dispatch_response_loop` then applies side effects
and routes that response to the consumer. A bounded channel limits response
count, not the memory or latency of one response.

The one consumer that wants body bytes before the whole message, the raw read
behind `open_raw_rfc822`, gets them by asking for less per response instead:
it reads `BODY.PEEK[]<offset.RAW_CHUNK>` ranges (4 MiB), so a compliant server
can make the reader buffer one range and the first batch arrives after the
first range (see the blob section). Every other body consumer (hydration,
drafts, the poller's `fetch_raw`) assembles or parses the whole body anyway.
Within one literal there is still no incremental delivery, and none is
planned: a chunk-aware decoding and dispatch contract would have to preserve
UID/section identity (which a server may send after the literal, since
FETCH attributes come in any order), response side-effect ordering, tagged
completion failures, and framing when a receiver disappears mid-literal.
Removing the framing pre-check alone cannot provide it: the nom
parser builds an owned response and treats truncated input as a parse error.
Likewise, standalone borrowed-input parsers must copy body octets to return
owned `Bytes`; callers with owned backing already have `parse_response_bytes`.
Generic string fields still decode into owned values.

Pipeline response reads and synchronizing-literal continuation waits enforce
the strictest remaining budget among eligible active consumers (commands
already sent), excluding completed and unsent commands. Single-command literal
negotiation uses its consumer's budget. IDLE has no consumer literal budget.

The literal budget deliberately measures declared payload octets. Charging
syntax against that same number would change its meaning, including refusing
an exact-budget body because of its FETCH wrapper. There is currently no
separate syntax or parser-allocation ceiling: long quoted strings, repeated
attributes and structured metadata can allocate outside the literal budget.
The buffered consumer's estimate is applied after parsing and is not a bound
on those allocations. A total-memory guarantee needs independent framing and
parser limits as well as accounting for retained backing capacity.

Three entry points:

- `uid_fetch_streaming()` / `fetch_streaming()` - caller supplies an unbounded sender; the bounded receiver is drained onto it internally.
- `uid_fetch_each(...)` - callback-based wrapper over the same bounded receiver.
- `uid_fetch_limited(budget, ...)` - retained-object estimate enforced inside the driver consumer; returns `ResultLimit::Fetch` when crossed after parsing and drains to tagged OK. Before each response, the consumer also passes its remaining budget to the reader: the sum of declared literal lengths in that response cannot exceed it. A larger declaration is `ResultLimit::FetchLiteral` and retires the connection without waiting for the payload. Reads can prefetch up to one 8 KiB chunk before a marker is inspected. This literal ceiling does not bound non-literal syntax or parser object overhead.

Each shared FETCH literal pins at most eight times its payload length in backing capacity: its frame is at most four times its length, and the allocation at most twice the frame length. Smaller or disproportionate sections own compact copies. Small responses reuse the read allocation while retained outputs remain alive; large shared responses transfer ownership and require a replacement read allocation. The consumer estimate still counts payload lengths and a fixed response allowance, so it is not an exact allocator-memory ceiling. The declared-literal ceiling and shared measured-inbound counter are unchanged.

**Early consumer stop.** When a callback returns an error (or the caller's own sender is gone), the shared drain helper *drops* the bounded receiver rather than closing and draining it. The distinction is load-bearing: with an `OwnedPermit` outstanding, `recv()` on a merely closed receiver stays pending forever, so a server that stalls mid-response would outlive the command timeout and hang the joined future. Dropping makes the driver's next `reserve_owned` fail; it marks the pipe drained and keeps reading through the tagged completion so IMAP framing stays synchronized. Items already buffered when the consumer stopped are discarded, and the callback's error is the returned error.

**Termination is decided by the future, never by the channel.** A caller
driving a `(fetch_rx, fetch_fut)` pair through `tokio::select!` sees the
item receiver close *before* the future resolves - the driver drops the
consumer synchronously and only then answers the oneshot - so the two
branches are both ready and the choice between them is random. Every such
loop (`run_inventory`, the CONDSTORE changes loop) therefore awaits `fetch_fut` on the
`recv() -> None` arm and propagates its result unconditionally. Reading
whatever `select!` happened to have stored would let a tagged NO, a read
error, or a timeout break on the success path and checkpoint a truncated
mailbox as complete.

Buffered `uid_fetch()` uses the driver buffer path directly, not the streaming channel. `uid_fetch_full_messages(budget, ...)` requires an explicit budget and routes through the limited path.

## Capability and ENABLE state

`ServerProfile` answers capability questions without ad-hoc CAPABILITY parsing, built from `state_rx.borrow()` at call time. **Snapshot semantics**: no auto-refresh - refetch after STARTTLS, AUTH, or ENABLE.

`types/profile.rs::SessionCapabilities` owns the advertised capabilities and
confirmed `EnabledSet`, whose entries are parsed `Capability` values with
case-insensitive identity and insertion deduplication. `ProtocolState`,
`ConnectionStateSnapshot`, `EncodeOptions` and `ServerProfile` share one `Arc`;
`ConsumerContext` borrows that same owner. Driver updates use `Arc::make_mut`,
so published snapshots retain their own coherent negotiation state without
cloning both lists on every publication or command. AUTH mechanisms and THREAD
algorithms are iterator projections from the advertised capabilities, not
additional stored lists. `Command::Enable` retains typed capabilities; raw
ENABLED response strings remain wire observations and are parsed on adoption.

"Is capability X usable on this connection?" has ONE authority,
`SessionCapabilities::supports`, layered on its `imap4rev2_active` decision. X is usable when it is advertised, or it is CONDSTORE and QRESYNC is advertised (RFC 7162 Section 3.2.3), or rev2 is active and the RFC 9051 baseline folds it in: ESEARCH, IDLE, MOVE, NAMESPACE, SASL-IR, SEARCHRES, UIDPLUS, UNSELECT, LIST-EXTENDED, LIST-STATUS, STATUS=SIZE, STATUS=DELETED, LITERAL-, SPECIAL-USE, ENABLE. OBJECTID and SAVEDATE are deliberately NOT in the baseline (RFC 9051 defines none of their FETCH items, SEARCH keys, STATUS items or response codes, so a rev2 server that does not advertise them owes none of it), and neither is the BINARY token: rev2 folds in only the FETCH half of RFC 3516 (RFC 9051 Appendix B), not its APPEND extension, so answering the token from rev2 would let an APPEND carry a NUL-bearing `literal8` body a rev2 server may reject. The FETCH half has its own question, `binary_fetch_usable` (BINARY advertised, or rev2 active), which `validate_requested_fetch_items` asks for `BINARY[...]` / `BINARY.PEEK[...]` / `BINARY.SIZE[...]`; `EMAILID` / `THREADID` and `SAVEDATE` FETCH items still require their own advertised capability on rev2. LITERAL+ is deliberately NOT in the baseline: RFC 9051 Appendix E folds in LITERAL- only, so a pure rev2 server takes non-synchronizing literals up to 4096 octets (RFC 9051 Section 4.3) and unbounded ones only when it also advertises LITERAL+ (RFC 7888 Section 4); listing it would tell every caller that such a server accepts a `{N+}` literal of any size. That baseline list is a private function next to `supports` and is the only copy; extensions outside it (CONDSTORE, QRESYNC, SORT, WITHIN, PREVIEW, NOTIFY, MULTIAPPEND, LITERAL+, ...) get no rev2 clause. Every consumer is a thin view over it: `ServerProfile::supports`, `EncodeOptions::has_capability` / `has_condstore` (encoder command admission, including APPEND's MULTIAPPEND and BINARY checks), the connection-handle gates through `connection/auth.rs::snapshot_supports`, and the driver's literal negotiation (`driver::literal_mode` asks the authority for LITERAL+ first, then LITERAL-, else synchronizing, so pure rev2 lands on the 4096-octet LITERAL- behaviour). New gates call one of those views, never `capabilities.contains(..) || rev2`. Checks that deliberately ask something else are the exception and say why at the call site: the non-synchronizing `literal8` form needs an advertised BINARY (which `supports` already answers advertised-only) and additionally a non-rev2 connection (RFC 9051 Section 9 makes rev2 `literal8` synchronizing), and the STATUS `DELETED` item is gated on active rev2 or `QUOTA=RES-MESSAGE` rather than on `supports(StatusDeleted)`. The two agree under rev2 and differ only on rev1, where the authority would also accept an advertised `STATUS=DELETED` token; no RFC defines that token (RFC 9051 Section 6.3.11 makes DELETED a base rev2 item, and the only rev1 route is RFC 9208 Section 4.1.4's `QUOTA=RES-MESSAGE`), so the gate names exactly those two sources. The production `rev2_baseline_includes` match classifies every `Capability` variant exhaustively. The `profile.rs::capability_matrix` fixtures use that decision to check `ServerProfile`, `EncodeOptions` and `snapshot_supports` across every rev2-ACTIVE state; they carry no second baseline table.

## Auth

`Credentials` aliases `bifrost_net_core::Credentials`, with `password(username, password)`,
`oauth2(identity, access_token)` (raw string), and
`oauth2_source(identity, Arc<dyn TokenSource>)` (shared rotation source)
constructors. The OAuth variant holds an `Arc<dyn TokenSource>` (bifrost-net-core's
trait), read via `current().await` at every connect/reconnect (in
`authenticate_best` and the ManageSieve auth path), so a rotated token is
presented fresh on reconnect. Password material stays in
`bifrost_sasl::Secret` (zeroizes + redacts under `Debug`). `Credentials` is
`Clone` only (no `PartialEq`/`Eq` - a live token source is not `Eq`), no
`From<(String, String)>`.

Internal `AuthMechanism` aliases `bifrost_sasl::Mechanism`; the shared owner
supplies wire names and SCRAM hash/binding projection. Its `ImapLogin` is the
legacy command, distinct from SASL `Login`, which IMAP does not auto-select.
AUTH capabilities, profile advertisements and AUTHENTICATE commands carry the
shared open `MechanismName`, preserving unknown extensions while recognizing
known names independently of ASCII case. The encoder validates atom syntax.

`AuthenticateSaslConsumer` frames the shared `bifrost_sasl::SaslClient` for
PLAIN, OAuth and CRAM-MD5. `AuthenticateScramConsumer` supplies SCRAM construction
and delegates to the same framing consumer. SASL-IR and deferred initial
responses use identical payloads. The shared client owns every mechanism's
challenge position, OAuth error answer and SCRAM proof state; the consumer owns
base64 and CRLF. CRAM-MD5 accepts one raw binary challenge and refuses
additional continuations; completion before its response is also refused. On tagged OK,
`finish()` refuses incomplete or unverified authentication, including success
after an OAuth error continuation. The driver retires such a session.
OAuth identity and token fields containing SOH, NUL, CR or LF are local invalid input before any
AUTHENTICATE write; enterprise users expect a refusal rather than credentials
silently changed into another identity or token.

If a continuation consumer returns a non-fatal error, dispatch answers the
outstanding SASL challenge with `*` and reads through the command's tagged
`NO` before returning its failure. If the continuation error is an auth
error, a structured authentication code from the tagged response takes
precedence when present; otherwise the error from the SASL continuation is
preserved. The tagged completion closes the exchange, so an authentication
refusal can keep its auth error class without leaving the next command to be
parsed as a SASL response. Errors already
classified as connection-fatal retire the stream immediately; another
continuation or a non-`NO` completion after cancellation is a protocol error.
`ServerStatus::Auth`, NO and BAD acknowledge their command by construction;
outer driver phase stamps cannot remove that evidence.
The driver records the acknowledged cancellation phase without losing the auth
class, mechanism or response code, and account translation preserves it.

`AuthPolicy` TLS-gates every automatically selected mechanism, including SCRAM
(which this crate used to allow over plaintext), unless
`allow_cleartext_without_tls` is set. The gate is
`bifrost_sasl::authentication_allowed`, documented in `reference/sasl.md`; per
the repository owner's ruling, an enterprise client should not send
credentials or a SCRAM exchange over an unencrypted channel by default, and
SCRAM cannot protect the mail traffic that follows. CRAM-MD5 remains opt-in (`with_cram_md5`) and the legacy
IMAP LOGIN command remains opt-in (`with_login`).

OAuth selection prefers OAUTHBEARER over XOAUTH2 when both are advertised.
An OAuth error continuation is acknowledged with the mechanism-specific reply
(empty for XOAUTH2, SOH for OAUTHBEARER); a later success is still refused.

`authenticate_best(credentials, policy)` intersects server-advertised, policy-allowed, and credentials-supported mechanisms, then runs the strongest. SASL-IR is used when advertised or implied by IMAP4rev2; malformed mechanism names are rejected before any wire write. `AuthOutcome` carries the selected mechanism.

The password ladder adapts SASL-owned `negotiate` through the pure helper `password_mechanism_ladder(profile, policy, is_encrypted)` returning `PasswordCandidate::{Attempt, Reject}` in the fixed order SCRAM-SHA-256-PLUS > SCRAM-SHA-1-PLUS > SCRAM-SHA-256 > SCRAM-SHA-1 > PLAIN > CRAM-MD5 > LOGIN. RFC 5802 Section 6 downgrade protection: when the server advertises `SCRAM-SHA-N-PLUS`, the matching unbound `SCRAM-SHA-N` rung becomes `Reject(ChannelBindingUnavailable)` so a MITM cannot strip the binding. For a PLUS `Attempt`, `authenticate_best` resolves the `tls-server-end-point` binding once via `resolve_scram_binding(deadline)` (peer-cert DER + `bifrost_sasl::binding_from_peer_certificate`), which delegates through the error adapter `scram_binding_from_der(Option<&[u8]>)` to the shared certificate resolver. The DER lookup is a queued driver request, so it runs under the attempt's own deadline, the same one the AUTHENTICATE exchange then spends; expiry is `Timeout` / `Unsent`, never read as a missing certificate. Only the *absence* of a peer certificate (plaintext, dead driver, no DER from native-tls) is a `ChannelBindingUnavailable` rejection that lets the ladder continue. A certificate that is present but whose binding cannot be computed (EdDSA leaf, unsupported sig-alg, malformed DER) is a hard `ProviderFailure::Protocol` that aborts the ladder. Likewise, a server rejection of an attempted mechanism is terminal; only `MissingCapability` from live capability skew falls through to a weaker rung, because retrying after an explicit rejection risks a downgrade and another credential attempt. SMTP uses that same shared resolver. The resolved opaque `ChannelBindingData` feeds `scram_rung`, which supplies the exchange's actual GS2 input without destructuring an assumed bound enum variant.

## Typed IDs and sets

`Uid` and `UidValidity` are distinct public nonzero identifiers, exported beside
the polling surface. Its constructors, observations, scans, page boundaries and
generation-change outcomes retain those types. A UID cannot fill an epoch slot.
`Seq` is the corresponding internal nonzero sequence identifier. Positive
`ModSeq` values are bounded to 63 bits; `ModSeqValzer` additionally admits zero
for UNCHANGEDSINCE. FETCH, SEARCH, selected mailbox state, cursor state,
opportunistic cache entries and guarded mutation groups retain typed MODSEQs.
Command and pipeline operands retain them through encoding; the encoder only
renders them. FETCH observations use the zero-admitting type so a later zero
can replace earlier state during response merging. That tolerated zero supplies
no concurrency guard and does not reject the other attributes.

`types::set::NumberSet<I>` owns finite set algebra, specialized as `UidSet` and
`SeqNumSet`. Its private ranges have typed nonzero endpoints, sorted, disjoint
and maximally merged. Construction, membership, insertion, removal, intersection,
linear diff and bounded ESEARCH expansion share this owner. The cursor registry
has no separate set implementation. Equal finite membership has one value and
one cursor spelling, including singleton and reversed input ranges.

`UidSetExpr` and `SeqSetExpr` are command operands, distinct from finite sets.
They retain a parsed `SequenceSet` expression and its wire spelling. Numeric
construction uses the finite-set owner; raw syntax is parsed once and retains
saved-result and wildcard members. QRESYNC knowledge stores finite typed sets,
without rendering and reparsing its inputs. `UidRange` is a canonical wire range
with private nonzero bounds and explicit `SeqBound::{Number, Star}` views; it
has no invalid default or writable numeric projection. Numeric `u32::MAX`
remains distinct from `*`.

VANISHED filtering intersects finite requested sets using the same algebra.
Requests containing `*` or `$` cannot be resolved without mailbox state, so
filtering is skipped. In particular, the actual mailbox maximum can be below a
numeric wildcard endpoint: guessing `u32::MAX` can drop legitimate deletions.
An enterprise user expects every reported deletion reconciled. ESEARCH expansion
refuses unresolved wildcard results and retains its existing distinct-UID cap.
Persisted cursor bytes retain their existing layout and singleton sentinel;
zero epochs, invalid MODSEQs and reversed persisted ranges require a rebuild.

Decoded object ids and the public polling reference share `MessageRef`, with a
mailbox name, `UidValidity` and `Uid`. Part handles reuse that identity. Thread snapshots and committed mutation
membership use the same finite UID set, and search positions retain `Uid`.
The submitted object-id string is stored separately and still echoed exactly in
outcomes and error scopes. APPEND returns named `AppendUid { validity, uid }`
values. A zero APPENDUID epoch cannot identify a message and yields no usable
reference. The connection still preserves the acknowledged APPEND; Sent-copy
receipts retain their filed-without-id outcome, and draft creation reports the
saved draft as `Created` without an id.

FETCH provider ids retain RFC 8474 `ObjectId`, `GmailMessageId` and
`GmailThreadId` values through projection. RFC 8474 observations preserve the
parser's existing tolerance for nonconforming server atoms; construction of a
caller-supplied object id remains strict. Writable custom flag observations
retain a validated `ImapAtom`; malformed observations remain lossless and are
refused before output. ENVELOPE projection uses the shared address conversion.

The account layer's string-typed object/thread ids (`imap4:` / `imapthread4:`, which additionally require a view code of 1, 2 or 3; the historical `imap2:` / `imapthread2:` with literal-folder v1 decoding; and the retained-selection `imap3:` / `imapthread3:` spellings, which additionally require a canonical 32-digit lowercase hex generation)
enforce the same `nz-number` rule at the decode boundary:
`decode_object_id` / `decode_thread_id` reject a 0 uid or uidvalidity as
`Request(Malformed)`. The crate never mints a 0, and accepting one used to
leak past `uid_set_from_u32`'s silent zero-filtering into fabricated
`Succeeded(Applied)` mutation outcomes, ids with no outcome at all, and an
empty-but-successful `open_raw_rfc822` stream.

Every locally-malformed `AccountError` the account layer mints carries the
operation of the call that produced it. `envelope::malformed` (id decode) and
`error::pim_malformed` (mailbox-name validation, operand
refusal, search-criteria assembly, page-cursor parsing) both take an
`AccountOperation`, and the private helpers between them and their public
entry points thread it down rather than guessing: `decode_object_id`,
`decode_thread_id`, `decoded_targets`, `pim_operand`,
`folder_from_container`, `search_plan` and its criteria combinators,
`SearchPager::new`, `child_name`, `renamed_sibling`,
`parse_draft_for_submission`. The recovery class is `ClientBug` on all of
them and does not depend on the operation; what the threading buys is
telemetry that attributes a client bug to the lane that hit it. It also
removes three hardcodings that were outright wrong: `merge_folder`,
`or_folder_restriction_error`, and `criteria_from_filter`'s unsupported-filter
arm stamped `SearchMessages` (or `Search`) regardless of which of the two
search surfaces was calling, and `child_name`'s missing-delimiter refusal
stamped `ContainerCreate` even when reached from `container_move`.
`envelope::schema_incompatible` keeps its fixed `EstablishCursor`: a cursor
that will not decode is a cursor-establishment fault whichever call noticed.

### One outcome per id (`account/targets.rs`)

The one-outcome-per-id contract the sync engine holds is enforced by a type,
not by convention. `TargetBatch` is the single owner of the derivation
"requested ids -> wire UID operand -> outcome attribution", and the four paths
that used to hand-roll it - flag mutation and its two-sided patch group,
destroy, move, and hydration in `get.rs` - all route through it:

- `TargetBatch::new(ids)` builds its operand directly from typed message
  identities. Every decoded target is representable; there is no numeric
  conversion that can silently exclude one.
- `subset_uid_set` is the only way to build a follow-up operand (the applied
  subset of a guarded STORE, the UIDs to EXPUNGE after a `\Deleted` mark) and
  refuses any UID the batch was not given, so a second wire command can never
  name a message the first was not accountable for.
- `settle` is the only way to mint the batch's outcomes, and exactly-once is
  a property of the types rather than of an assertion. `settle` consumes the
  batch and *drives the classification itself*: it walks its own
  targets and calls the caller once per target with a `Target`, returning the
  `Sealed` outcome that call produced.
  - `Target` is a non-`Clone` permit carrying the decoded id and the requested
    `ObjectId` used as the outcome key. It is consumed by `Target::seal(Verdict)`, which is the
    only constructor of `Sealed`.
  - So a classifier cannot answer twice for an id (the permit has moved),
    cannot skip one (it owes a `Sealed` per call and has no other way to make
    one), and cannot stamp an outcome with an id the batch did not give it
    (the batch stamps it; `Verdict` is the id-free half - `Succeeded(T)`,
    `Failed(error)`, `Uncertain(error)`).
  - There is therefore no length check, no uid-keyed token lookup that could
    fail at runtime, and nothing a release build skips. A settle that drops or
    duplicates an id does not compile, which is why no test asserts it: the
    testable residue is that the id on the outcome is the batch's own.
  - `settle_unsent` is the degenerate case: `UidSet::from_uids` returns `None`
    only for an empty input, so `uid_set()` is `None` exactly when the target
    lane is empty, and the path that sends no command needs no classifier.
  - `settle_streaming` is the hydration variant for a path that publishes down
    a channel: it hands back the target permits. Each permit still seals at most once; what this lane gives up is
    total coverage, which it must, because the caller may abandon the walk (a
    dropped channel, a failed FETCH) and leave the rest to its own unresolved
    set.
- The one property Rust cannot express is that a `TargetBatch` must be consumed
  at all - a value can always be dropped. That single residue is still a debug
  assertion in `Drop`: a batch dropped with targets remaining panics in
  debug builds, so an early return that leaves an id unaccounted for cannot
  pass unnoticed. It has its own biting test.

The classification each caller supplies is a per-UID decision against the
server's answer, which is what made the shape fit: `mutation_verdict`,
`patch_mutation_verdict`, and `mutation_error_verdict` in `mutate.rs` each map
one UID to one `Verdict`, and the folder-level side effects (MODSEQ-cache
clears) are resolved before the settle rather than inside it.

For raw-number helpers, `UidOperand` owns wire UID admission:
`UidOperand::build(uids)` keeps the UIDs a `UidSet` can carry, records the ones
it cannot in `excluded()`. Typed target batches build from their identities
directly; both paths use the same finite-set owner. It exists so the lanes that owe no per-id outcome can share one
definition of "what the operand carries" instead of re-deriving it:

- The PIM read primitives (`hydrate_decoded` and the draft
  `fetch_full_message`) answer
  `Result<(), AccountError>` for the whole request, so they have nowhere to
  report a per-id exclusion. `pim_operand` therefore refuses the command with
  `Request(Malformed)` when `excluded()` is non-empty, rather than sending a
  narrower operand and returning `Ok(())` for messages the server never saw.
  An empty group is not an exclusion and still skips its command.
- The streaming body read (`blob.rs::run_fetch`, behind `open_raw_rfc822`;
  `open_blob` itself is unsupported) refuses the same way instead of skipping the FETCH and
  ending the stream with `Done`, which presented "nothing was asked" as "the
  message has no body".

Both refusals are unreachable through the public API today, since
`decode_object_id` rejects UID 0 - which is the point: the invariant belongs to
the operand, not to the decoder, and neither boundary depends on the other.

This is the same move `StoreConsumer::new(unchanged_since)` and
`SideEffectDigest` made for their classes: the accounting hole that the
uid-0 decode bug's blast radius rode on is now unrepresentable rather than
merely absent.

Account cursors use `types::set::UidSet`. QRESYNC mutates its compact live
snapshot directly. VANISHED removal emits only known membership, MODSEQ eviction
checks cached keys without expanding server spans, and linear range diff expands
only changed UIDs. Singleton normalization belongs to the value, so construction
and mutation cannot disagree about equality or cursor bytes.

## Configuration and connect

`ImapConfig` centralizes TLS mode (Implicit / StartTls / None), connect/command timeouts, keepalive, and optional native-tls connector. Ports default per mode (993 / 143 / 143). Public constructors are `tls`, `starttls`, `plaintext`; builders cover port, timeouts, keepalive disablement, and custom TLS connectors. `ImapAccountConfig::pool_cap` caps physical IMAP sessions, clamped to at least one, from connector start through driver exit, including push, replacement dials and LOGOUT tails. `idle_connection_budget` is the non-NOTIFY push ceiling (see its field doc for the default), carved out of that cap. With `headroom = pool_cap.max(1) - 1`, push capacity is `min(idle_connection_budget.max(1), headroom)` without NOTIFY and `min(1, headroom)` with it. The last session stays available to data; `pool_cap = 1` disables push and advertises `PushCapability::None`. SMTP submission, DAV and ManageSieve have separate limits. The raw `connect` / `connect_authenticated` entry points were deleted in S1-W3.

Internally, `connect_authenticated_metered(credentials, policy, meter, budget)`
composes connect + STARTTLS-if-needed + `authenticate_best` for the factory,
returning `(ImapConnection, AuthOutcome)` crate-only. Pool dials register the
connection between connect and authentication, then initialize QRESYNC.
Direct connection setup guards the post-spawn keepalive command as in-flight;
cancellation there marks the connection abandoned so dropping its last handle
aborts the driver instead of detaching a command that may still be queued.

Local driver requests that send no IMAP command are bounded like wire
commands: one caller deadline covers both queue admission and the reply wait,
so a stalled head command cannot hold them indefinitely.
`set_keepalive(keepalive, timeout)` takes a caller-supplied timeout (the pool
dial and direct connection setup pass the configured command timeout), and
every failure it returns, including expiry and a dead driver, carries
`Unsent`, because applying a socket option transmits no IMAP command.
`peer_certificate_der(deadline)` runs under the authentication attempt's
deadline and reports expiry as `Timeout` / `Unsent`, never as an absent
certificate: reading a slow lookup as "no certificate" would walk the SCRAM
ladder down from the `PLUS` rung.

Connect-time STARTTLS requires both an unauthenticated greeting and an
advertised `STARTTLS`. A cleartext PREAUTH greeting is refused as
`StartTlsUnavailable` before sending a command, as RFC 9051 requires closing
an already authenticated cleartext session. The error maps to
`Authorization(PolicyBlocked)` because the configured TLS requirement cannot
be met either when the capability is absent or when the greeting is PREAUTH.
Its account-boundary diagnostic says the required STARTTLS upgrade is
unavailable in this session, covering both cases. At runtime, `is_encrypted()` is
updated when the TLS stream is installed.

**Session transitions own their capability refresh.** STARTTLS, a LOGIN or
AUTHENTICATE that succeeds, and an UNAUTHENTICATE that succeeds each owe a
CAPABILITY refresh, and the driver runs it inside the same claimed command
(`required_capability_refresh` in `driver/upgrade.rs`) before it publishes the
snapshot or answers. No other command is encoded against the pre-transition
capability set, and the refresh has no admission cell of its own: it cannot
be withdrawn, dropped unclaimed or refused at admission while the transition
stands committed, and a caller that leaves during it left a committed command
(`InFlight`, connection abandoned). It still waits on the bandwidth budget
like any write; that wait is past the transition's commit, so it is not a
withdrawal window. LOGIN / AUTHENTICATE / UNAUTHENTICATE skip
the refresh only when their own tagged OK carries `[CAPABILITY ...]`
(`ProtocolState::take_transition`); a capability list seen earlier in the
exchange does not count, since it can precede the credentials. Any refresh
failure retires the connection - the session is marked Logout and the command
channel closes before the answer, so the caller never holds a reusable
half-transitioned session - while the refresh's own error is returned
unchanged. Its evidence describes the refresh, not the transition; the only
recovery open is a fresh connection, which is safe whatever this one reached.

## Sync helpers

`SelectConsumer` partitions the SELECT/EXAMINE responses once, at the last `* OK [CLOSED]` marker (RFC 7162 Section 3.2.11): everything before it belongs to the previously selected mailbox and becomes events, and the marker itself is dropped. After it, only the solicited types are consumed into the `SelectedMailbox`; among coded untagged statuses that means only a successful (`OK`) status carrying recognized selection metadata (UIDVALIDITY, UIDNEXT, PERMANENTFLAGS, HIGHESTMODSEQ, NOMODSEQ, UNSEEN, MAILBOXID, UIDNOTSTICKY). The one exception is `* NO [UIDNOTSTICKY]`, the form RFC 4315 Section 3 and RFC 9051 Section 7.1 prescribe: it is selection metadata, not a warning, so it is consumed and sets `uid_not_sticky` like the tolerated OK form. Any other NO/BAD status or an unrecognized code stays an event, so a warning or extension signal that arrived while the folder was opening is not swallowed. Validation and construction read the same partition. A successful selection requires a nonzero UIDVALIDITY, read from the tagged response code when present and otherwise from the last untagged one; a missing or zero value is `ProtocolMissing`. On a validation failure every response is returned as an event in its original order.

`select_for_sync()` takes the same `SelectOptions` (`types/request.rs`) as direct SELECT/EXAMINE, with `SelectAccess` choosing EXAMINE, and returns a `SyncSelectResult` carrying the QRESYNC outcome and the VANISHED ranges parsed off the SELECT response.

### Retained selections for folders whose UIDs are not sticky (`retained.rs`)

A UIDNOTSTICKY folder (RFC 4315 Section 3) may renumber at every selection,
even under an equal UIDVALIDITY (a timestamp-epoch store reselected within one
clock second), so an id minted by one selection names nothing in the next.
Refusing such a folder would hide its mail, which removes a capability; only
the poller's UID-watermark calls refuse it. UIDs are stable within one
selection of one session, so the account keeps the folder selected on a
session of its own and serves every lane of that folder from it.

- Ownership. `RetainedSelections` (on the account) holds at most one entry per
  folder: a pool session detached from the parked list (`PooledConn::detach`;
  its permit stays with its driver, so the physical cap counts it), selected
  read-write (a `READ-ONLY` answer stays read-only; a folder that refuses
  SELECT but allows EXAMINE is retained on the EXAMINE, so its mail stays
  readable; every write on it is refused before its first command, so a move
  never lands its COPY when the source STORE cannot follow), and a client-minted
  `HeldGeneration` of 128 random bits that is never reused. Only the owner
  changes the session's selection, by UNSELECT at expiry. Lanes borrow it with
  a `HeldLease`, a read guard on the entry's gate checked against the expected
  generation, the registry incarnation, and the session being reusable and
  still Selected on the folder. The driver runs commands in submission order,
  so a command submitted under a lease runs before the owner's UNSELECT even if
  its caller is cancelled after submitting. Expiry removes the entry, then
  takes the write guard (waiting out every lease), then UNSELECTs and parks the
  session, or retires it when UNSELECT is unavailable or fails. Taking a lease
  never waits: a writer exists only once the entry is unpublished, so a lease
  of a published entry is granted at once and one that would queue behind a
  writer is refused as stale. A retained walk blocked on its consumer
  therefore delays only its own expired generation's release, never a
  hydration of an id it just emitted. Its terminal `Final` and `Done` are
  reserved first and enqueued under the lock that withdraws generations, with
  the cursor, the residency start and the folder's retained-walk record; a
  generation withdrawn meanwhile ends the walk with the stale-selection error
  and certifies nothing.
- Identity. Every id, snapshot thread handle and cursor the selection
  publishes carries the generation: `imap3:<len>:<folder>:<generation>:<uidvalidity>:<uid>`,
  `imapthread3:...`, and `FolderCursor::Held`. Their identity generation
  (`Account::identity_generation` / `cursor_identity`) is a `0xFF` marker byte
  plus the 128-bit generation, so it never equals the four-byte UIDVALIDITY
  form, and across polls of one retained selection it does not change: the
  engine's scope lineage begins once per establishment, not once per poll.
- Admission. `admits(held, selection, live, id)` replaces the bare rule: a
  retained selection admits exactly the ids it minted with the UIDVALIDITY it
  reported; an ordinary selection admits wire-epoch ids under
  `admits_earlier_handle` (equal UIDVALIDITY and no UIDNOTSTICKY) and never a
  retained selection's. Batch and single-message hydration, the raw read and
  the poller's `fetch_raw`, mutation preflight (dispatch and every follow-up
  command), `draft_send`'s fetch of the draft, thread expansion and search
  resume all check out through `ImapAccount::checkout_walk`: ids of a live
  generation run on its selection with no SELECT; ids of an expired one fall
  back to a fresh selection that admits none of them, so they fail with the
  stale-generation error (`CursorInvalid`, `RestartScope`) and no UID command
  is sent for them. An enterprise Outlook user who opens a message whose
  folder was renumbered sees it as no longer available while the folder
  refreshes, never a different message, and a queued change to it fails
  rather than being rebound by guess. Neither a cached-body fallback nor a
  guaranteed refresh exists: the refresh is the engine supervisor's
  best-effort reaction to `RestartScope` on direct calls.
- Minting lanes. Inventory (a full walk), search and native thread expansion
  mint ids the caller will hold, so they run on the folder's retained
  selection (`open_minting`). A folder first found not sticky by an ordinary
  selection gives that selection up before minting anything and is retained
  in its place. A retained walk enumerates the selection's UIDs once (UID
  SEARCH ALL; the establishing UIDNEXT has aged) and fetches them in groups of
  1,024, highest first, so a sparse UID space costs no empty commands. Each
  FETCH completes before its pages are sent, so the walk never holds a FETCH
  open on the shared session while it waits on the consumer. Only rows for
  the UIDs asked for are taken, merged per UID, since the shared session also
  carries unsolicited FETCH data. A listed UID whose row lacks FLAGS or never
  comes (an unattributable row, or an expunge between the two commands) is
  owed: it gets the inventory obligation and stays in the baseline as
  undelivered, never certified absent. Its cursor records the
  canonical flag set (sorted, without `\Recent`) of every UID it delivered.
- Changes. A `Held` cursor is polled inside its selection only: UID SEARCH ALL,
  then UID FETCH of FLAGS for the live UIDs in groups of 1,024 (one operand
  for a sparse folder could outgrow a server's line limit), diffed against
  the cursor's case-folded flag sets. A UID gone is `Removed`. Membership is
  delivered once: a new UID is `Added`, and so is an undelivered one (the walk
  could not represent it) when its FLAGS first arrive; after that a UID whose
  flags differ from the last observed, or are observed for the first time, is
  `Updated`. The search is the membership authority: a live UID the FETCH
  answers without FLAGS, or does not attribute at all, keeps its last state
  and is never read as removed. A failed command emits and installs nothing.
  An expired generation (or a selection reporting
  another UIDVALIDITY) is the stale-generation error, and the folder
  re-establishes. A wire-epoch cursor on a folder that now has a live retained
  selection, and every wire-epoch strategy whose fresh selection reports
  UIDNOTSTICKY (even at an equal UIDVALIDITY), restart the folder the same way
  instead of computing a delta that could name the wrong messages.
- Expiry causes. Disconnect or an abandoned command, the session leaving the
  selection, the folder's registry entry being replaced (LIST or NOTIFY
  reconciliation, deletion and recreation), account close, idle release, and
  a hierarchy barrier. Generations die with the process, so a persisted Held
  cursor restarts its folder once per account open. A lease dropped on a
  session left with an abandoned command ends its generation at once, so a
  stalled session does not keep its slot and permit.
- Hierarchy barriers. Container rename, move and delete install one over the
  source and destination names and their subtrees (matched on wire identity,
  so names that only display alike stay distinct) before they check out a
  session, and it is carried into the detached commit task until the write
  and its refresh end. (A delete refused as non-empty therefore still ends the
  folder's retained selection.) While it lives no covered folder is retained.
  An establishment under way below it is waited for; its SELECT straddled the
  barrier, so it publishes nothing and closes its session rather than parking
  it selected (the pool's deselection before a rename looks only at the
  edited name, not a selected descendant). The barrier is taken before the
  edit's own checkout because that establishment may be waiting for the same
  session. A covered entry nobody is using is UNSELECTed before the write goes
  out; one a lane is still using is released when that lane lets go, the rule
  the pool applies to checked-out members, since waiting for it could wait on
  a walk that is itself waiting for the edit's caller to drain its stream.
- Establishment is single-flight per folder: a minting lane, a search, or a
  barrier that finds one under way waits for it, and a lane then leases what it
  published. A walk begun on a registry incarnation since replaced never
  replaces a live entry, and the incarnation is checked under the lock that
  publishes. A read-write SELECT that fails during establishment hands the
  lane back to its ordinary path.
- Redemption and mutation. Expired retained ids fail with scoped
  `CursorInvalid` / `RestartScope` before pool checkout or SELECT. An
  enterprise user needs a folder refresh even if the old mailbox no longer
  opens. Wire ids and inventory UID windows also fail before selection while
  the folder is held and its latest selection reported UIDNOTSTICKY. If a
  newer selection found the folder sticky, wire ids and windows can use an
  ordinary selection subject to its epoch check. Batches group targets by
  generation within each folder, so a live retained id and a valid wire id
  can both use the selection that admits them. A
  destroy's deferred partial-commit record names the generation with the
  UIDVALIDITY, so an expired and a live id that share both are never both
  reported as marked deleted. Mutations on one retained selection take turns
  (a per-selection lock held across every command of one mutation): the
  session is shared, and a destroy's `UID SEARCH DELETED` and plain EXPUNGE
  must not let another lane's `\Deleted` in between. Ordinary pooled sessions
  keep that window against each other and against other clients. A mutation
  whose turn comes after another lane left a command abandoned on the shared
  session sends nothing and fails its targets unsent.
- Capacity. Slots are `pool_cap` minus the push carve-out minus one, so
  ordinary work keeps a session; zero slots disables retention. Each retained
  folder is one session fewer for ordinary work; an ordinary walk gives its
  session back whenever its consumer stalls (Session pool and priority), so a
  consumer that awaits a hydration before draining it is not stuck behind
  it. Push and retained selections also
  reserve against a shared ceiling of one less than the physical session
  cap, across overlapping account instances. A busy ordinary session still
  serves ordinary work. When a retention claim has capacity under both
  ceilings, it waits at the ordinary checkout for a session to use.
  A user expects queued folders to become readable even during other mail
  activity, with room for ordinary work while folders and push stay open.
  An entry stays counted against its local slots
  until its session is back, so a release still waiting on a lease never lets
  a new establishment take the session ordinary work needs; a removed entry
  stays findable by name until then, and a hierarchy barrier covering it
  waits for its UNSELECT unless a lane still holds it. Every lookup sweeps,
  and a background sweeper (running while anything is retained) does the same
  every 5 minutes: an entry with no lease for 60 minutes (twice the engine's
  default longest poll interval), an unusable one, and one whose folder
  incarnation the registry no longer lists are released. A not-sticky folder
  that finds no slot it may take uses a fresh selection when it has to walk.
  Each fallback walk establishes a new lineage. Its
  minting lanes (inventory, search, thread expansion) mint under a one-shot
  generation (`Opened::minting_generation`) that no selection ever owns, so
  their ids and cursors are refused everywhere as stale: wire ids would be
  admitted by a later selection of the folder that turned sticky under an
  equal UIDVALIDITY and name whatever then holds the UID. Its rows are listed
  at once nonetheless, at zero slots too: an enterprise Outlook user expects
  a folder to show its mail, and an item that opens as no longer available
  until the folder's turn beats an empty folder.
- Rotation. More not-sticky folders than slots take turns, so each becomes
  openable in bounded time instead of the first ones holding their slots for
  as long as they stay in sync. A folder that asks for a slot (an
  establishment, or a minting lane discovering UIDNOTSTICKY) and cannot take
  one joins a waiter queue in first-asked order. Every vacancy is granted to
  the oldest waiter without a grant, and no other folder may take a granted
  slot: the waiter claims it at its next establishment, normally through
  recovery from its next eligible poll, so the opportunity is never
  lost to whichever folder happens to ask first. While a waiter has no grant
  and the slots are full, the owner expires the least recently used entry
  whose turn is served: 10 minutes after the first inventory walk on its
  generation completed, or 30 minutes after establishment when no walk ever
  completed (a search-established or cancelled entry). An entry with a
  minting lane on it is never chosen, so a walk is never cut off while it
  publishes ids. The residency floor is what keeps two folders from
  invalidating each other's handles on every poll. A rotated-out folder
  queues for another turn. A
  waiter that has not asked for 60 minutes, whose registry incarnation was
  replaced, or that a barrier covers leaves the queue; one whose claim's
  SELECT fails goes to the back without its grant; one found sticky leaves
  it. A claim that cannot reserve shared headroom keeps its place and
  grant. The guarantee is conditional: a holder's minting lanes must end
  (the consumer drains them), and residency counts from the walk's
  terminal send, so a consumer lagging behind it spends part of the turn.
  IMAP publishes a best-effort `Account::scope_wakes` hint when the local
  slot is free of teardown and shared headroom is available. The channel is
  the account's, always offered, and shared with data-command evidence
  (see "Scope wakes from data commands"); retention wakes are not gated. The sync engine
  uses the hint to bring forward the waiting folder's ordinary poll. The
  next scheduled poll also rechecks headroom released by another instance.
- Viewed folders. Consumers using the sync engine call
  `SyncEngine::set_viewed_scopes` to record the view and bring forward an
  ordinary poll for a newly viewed folder with a live poll task. Assert
  the view again after account replacement against the new topology.
  `Account::set_viewed_scopes` replaces the set of folders
  the user is viewing; each is bound to the registry incarnation current at
  the call, so a folder deleted and recreated under the same name is not
  promoted, and a folder the registry does not know is ignored. The next
  vacancy goes to the oldest viewed waiter without a grant, ahead of older
  waiters without one, unless one of those older waiters was already jumped
  while it held its place: a place held continuously without a grant has at
  most one younger grant ahead of it, however often the view changes. An
  enterprise Outlook user expects the folder in front of them to become
  readable first, and every other folder still to get its turn. The jump is
  committed only when a grant is actually assigned, so a view that ends
  before a slot comes free spends nobody's place. A jumping grant moves in
  front of the waiters it jumped, so claims (and wake hints) follow grant
  order. Grants already made, a holder's residency, minting pins, pool
  readiness, first visibility and zero slots are unchanged. The setter only
  records the set; it takes effect at the next grant decision (any lookup,
  establishment or sweep). A failed claim's requeue and the end of its
  reservation happen under one lock, so no sweep sees the folder queued
  again while still counted as establishing; its new place at the back
  starts unjumped.
- Live drive deferral. Once a folder incarnation completes an inventory
  walk on a retained selection, an installed cursor waits on a capacity
  miss through `Account::defer_changes`. This preserves its last committed
  rows. An Outlook user waiting for another readable turn should keep
  seeing the folder's last listing. The check renews the folder's place
  and releases admission between attempts. A live selection can still
  drive changes, and a claimable waiter lets its expired cursor request
  normal re-establishment and lineage replacement. Readiness is advisory,
  so establishment still checks capacity at checkout and publication.
  The next scheduled poll rechecks capacity if an ordinary checkout
  returns without a hint. First visibility and zero-slot accounts keep
  the fallback. Scoped recovery uses the same capacity policy through
  `Account::defer_establishment`, so an expired-handle read can request
  recovery without discarding the last listing while the folder waits.
  A cursorless recovery scope is rechecked by the engine's timer. Deferred
  attach uses the same policy, keeping its inventory position while sibling
  scopes proceed. A scope waiting after an account-wide schema clear owes
  only establishment when capacity returns. Reattach consults the
  replacement account's capacity policy for cursorless scopes and schedules
  deferred establishment only after cutover. Eligibility belongs to the
  folder entry that completed the retained walk. A replacement entry can
  still list the folder on its first visit, and zero slots still permit
  the one-shot listing.
- Caches. A retained selection never reads or writes the MODSEQ cache
  (`FolderWalk::without_modseq_cache`): it is keyed by wire UIDVALIDITY, which
  such a folder can repeat over renumbered mail. Push keeps its own session
  and SELECT as a wake-up source and never mints identity.
- Destinations. APPENDUID or COPYUID naming a folder last selected not sticky
  mints no id (RFC 4315 has the server omit them there): draft create returns
  `Created` without an id, Sent filing reports `Filed { id: None }`, and a move
  fallback's partial-commit record names the destination folder only.

`SelectedMailbox` carries `uid_validity`, `uid_next`, `modseq_support` (a `ModSeqSupport` of `Unknown`, `NoModSeq` or `Highest`, read through `modseq()`; `NOMODSEQ` or `HIGHESTMODSEQ 0` anywhere in the SELECT wins over any nonzero `HIGHESTMODSEQ`), and the SELECT-side VANISHED list. A zero `UIDVALIDITY` or `UIDNEXT` is recorded as absent. A missing or zero `UIDVALIDITY` is a protocol error rather than a silent 0: the account layer judges it through one helper, `selected_uidvalidity`, at every site (sync lanes, PIM primitives, search, raw-body read), as `ProviderFailure::Missing` (`Protocol(MissingField)`, `ProviderContractViolation`) - the server's omission, never a caller-blaming `Request(Malformed)`. A tolerated `MODSEQ 0` in a FETCH response is ignored by the opportunistic STORE-guard cache; it does not fail the sync walk.

## Account layer

The shared `bifrost_types::Account` impl lives under `crates/imap/src/account/`. `ImapAccountFactory::open(account_id)` opens a connection pool, lists folders, builds capabilities, and threads the engine account id into plaintext bandwidth admission and optional byte accounting. `ImapAccount` backs both the sync methods and Stage 1 PIM primitives.

The public account module re-exports the factory and config types (`ImapAccountFactory`, `ImapAccountConfig`, `ManageSieveConfig`, the submission config types; preserving the conformance-test path `bifrost_imap::account::{...}`) and the UID polling surface below; the crate root re-exports both directly. `ImapAccount` itself is `pub(crate)`.

### UID polling surface (`poll.rs`)

The one published surface beside the factory, added at the owner's request for consumers that track arrivals per folder by UID instead of running change streams (a message moved in with an old INTERNALDATE has a fresh UID, so a UID watermark sees what a date search misses). It is IMAP-specific on purpose: UIDVALIDITY and UID have no meaning on the other providers, so it is not on the `Account` trait.

- `ImapMessageRef::parse(&ObjectId)` is the fallible typed view of a message id: container (the canonical `containers_list` spelling, wire identity preserved), view (`view()`, `None` for a held ref or a historical `imap1` / `imap2` id of unknown view), `UidValidity`, `Uid`. It normalises every spelling the decoder accepts (leading zeros, the historical prefixes among themselves); `object_id()` mints the canonical id, `imap4`, or `imap3` for a ref parsed from a retained selection's id, which keeps that selection's generation; a historical ref keeps the `imap2` spelling and is never promoted to a tagged id. `ImapMessageRef::new(container, view, uid_validity, uid)` takes the view the UID was observed in, as provenance, never the poller's current view attached to a saved UID; `FolderObservation::scan` builds a `UidScan` of the observation's own view and generation. Equality and hashing use mailbox identity plus view, UIDVALIDITY, UID and that generation, ignoring the cached container spelling, including exact INBOX case. INBOX children remain case-sensitive and distinct noncanonical wire identities remain distinct. The `Account` methods still answer under the exact submitted string; the ref is the place that canonicalises.
- `ImapAccountFactory::open_with_poller(account_id)` opens through the same construction path as `open` and returns the `OpenedAccount` plus an `ImapPoller` over the same instance (shared pool and registry). Closing the account closes the poller (each call checks `closed` before checkout); a later open is a new instance an old poller never follows.
- `ImapPoller::observe` reports UIDVALIDITY, UIDNEXT and EXISTS from one EXAMINE. A missing or zero UIDVALIDITY or UIDNEXT is `ProviderFailure::Missing`, never a guessed 0 (unlike `cursor_from_select`, whose Basic cursor retains absent UIDNEXT and encodes its existing zero sentinel). A `UIDNOTSTICKY` folder (RFC 4315) is `Unsupported(op)` scoped to `Cursor(Folder)`, since UID tracking would see a generation change on every selection; a folder the account holds in a retained selection gets that answer without a fresh EXAMINE.
- `ImapPoller::list_uids(container, UidScan)` enumerates one generation. A UIDVALIDITY or message view other than the scan's answers `UidListing::GenerationChanged` (its observation names the account's view) and lists nothing; the refs it returns carry the observed view. The bound is `through` clamped to UIDNEXT - 1, and `from` above it returns an empty page with `completed_through: None` without sending a SEARCH, so `*` is never sent and the `n:*` rule (a range past the highest UID still matches it) cannot surface a UID below `from`. Otherwise it searches `UID lo:hi` windows of 65,536 UIDs (so no SEARCH nears the 1,000,000-UID ESEARCH expansion cap), at most 16 per call, filtering each to its window, sorting and deduplicating. The invariant: `refs` are exactly the UIDs the server reported in `from..=completed_through`; when the limit cuts a window, `completed_through` is the last kept UID; `next_from` resumes past it while the bound is not reached. UID-position continuation is expunge-stable. With an open `through` the bound is re-derived per call, so a caller needing a finite pass freezes it.
- `ImapPoller::fetch_raw(&ImapMessageRef)` answers `RawMessage::{Message(Bytes), Absent, GenerationChanged { observed }, ViewChanged { current }}` through the same `run_fetch` core as `open_raw_rfc822` and its 256 MiB budget, refusing a wire ref of another view, or a historical one of unknown view, as `ViewChanged` before any selection, and an ordinary `UIDNOTSTICKY` selection before the generation is judged; a ref carrying a retained selection's generation is read in that selection while it lives. Every other failure is the classified `Err`.
- Errors carry `SearchMessages` (observe, list) or `OpenRawRfc822` (fetch); shared-folder permission denials map to `ScopeRevoked` as the raw read does.
- `(container, view, UIDVALIDITY, UID)` is unique only within one account; consumers key persisted state by account too. A rename is a container identity change.

Submodules:

- `factory.rs` - `ImapAccountConfig`, `AccountFactory::open(account_id)`, optional `BandwidthMeter`/`MeterSink` wiring, fail-soft CardDAV/CalDAV sub-account open (`DavAttach`), open-time construction of the `DavScopeIndex` from each attached DAV account's collection-folder cursor scopes, `ID` probe, QRESYNC negotiation, folder LIST, and A5c NAMESPACE/ACL shared-folder discovery (`discover_shared_folders`).
- `pool.rs` - per-folder data checkout under one physical session budget. Every session owns a permit from connector start through driver exit; parked members retain theirs. Checkouts adopt local parked members (affinity first) or dial. At the cap, ordinary checkout and fresh acquisition can retire an idle member parked by another incarnation sharing the budget. Returned members go directly to the best-ranked waiter (by work class, see "`set_priority`" below; FIFO within a class), parking only when nobody waits, so a re-checkout cannot barge. Fresh acquisition for push and replacement never adopts: it queues once on the session semaphore before retiring its own or a parked member (bounded LOGOUT, then terminate and join) to make room. The session semaphore is FIFO; a simultaneous member and permit grant keeps the member and releases the permit. The connector seam spawns as its final step, taking the lease handoff without an intervening await and returning immediately, so cancellation cannot leave an unregistered live driver. Every dial receives the account meter and bandwidth budget and is brought to the account's QRESYNC policy before handout; see "CONDSTORE / QRESYNC strategy". At the cap, discarded and non-reusable sessions can delay the next dial through the driver's bounded LOGOUT. Replacement on pre-UNSELECT servers can wait behind older acquisitions; it holds no session while waiting.
- `folder_registry.rs` - mailbox map plus per-folder cursor and MODSEQ caches (`record_modseq`, `modseq`, `clear_modseqs`, `clear_modseq_ranges`), keyed by `(folder, uidvalidity, uid)`, storing LIST delimiter/attributes, the A5c `shared_owner` tag, discovery's MYRIGHTS set, the SELECT observation (UID stickiness and partition ceiling) and last-seen instant, clearing on UIDVALIDITY change, delete, or rename; it also resolves account folder roles. One `Arc<FolderEntry>` is one folder incarnation: its per-concern locks stay in one entry so a delete or recreate drops every piece of state together, and a command that began on an entry records its observations on that entry (`select_walk` marks the retained entry seen, never a fresh name lookup). Folder operations resolve a `FolderWalk` once before checkout: changes, inventory, hydration, mutation, raw reads, polling, search, thread resolution, draft reads and container commands retain the entry whose owner classifies every later failure and whose SELECT observation and caches receive every effect. An entry absent at admission is never looked up again. Hydration records MODSEQs there; mutations read opportunistic UNCHANGEDSINCE guards and clear affected UIDs there, including patch and destroy partial effects. COPY/MOVE retain both endpoints before checkout and prefer a known shared source, otherwise a shared destination, when classifying permission loss. A write onto an orphaned old entry is invisible to the recreated folder, even when the server reuses UIDVALIDITY; inventory partition planning then reads only the new entry's own observations. Registry cache helpers used for test setup are test-only; unused by-name clear and seen helpers are removed. Push snapshots folder entries before reserving its dedicated session, so a target reassigned during a pending dial uses that admission snapshot too; a target absent from it stays absent for that session. Its SELECT observations, IDLE FETCH/VANISHED cache effects and SELECT/NOTIFY/IDLE failure classifications all retain that identity. Mailbox lifecycle events still update the registry itself. A decision over several listing facts reads one `listing()` snapshot.
- `envelope.rs` - `FolderCursor` (QResync/Condstore/Basic, and Held for a retained selection) plus `encode_cursor_in`/`decode_viewed_cursor` over `OpaqueChangeState` (wire cursors wrapped with their `WireView`), and the id and thread-handle codecs (`imap4`/`imap3`, `imapthread4`/`imapthread3`, and the historical `imap2`/`imapthread2` decoders).
- `retained.rs` - `RetainedSelections`: the held sessions of folders whose UIDs are not sticky, their leases, expiry, hierarchy barriers and slot accounting (see "Retained selections").
- `capabilities.rs`, `inventory.rs`, `changes.rs`, `get.rs`, `blob.rs`, `mutate.rs`, `push.rs`, `close.rs`, `scopes.rs` - one file per `Account` method group. `mod.rs` holds `route_scope`/`ScopeHandler`; DAV type and qualified collection scopes dispatch by object type, while legacy bare collection folder scopes dispatch through `DavScopeIndex`. New DAV discovery uses `FolderType` qualified by Contact or CalendarEvent, so equal mailbox and collection strings remain independent and route by object type. `DavScopeIndex` retains legacy bare-folder routing only: mailbox collisions and cross-dialect collisions remain classified open-time skips, and losing legacy scopes are filtered from discovery. Push admission consults the same index: an indexed DAV collection scope is a syntactically valid mailbox name but names no mailbox, so it is refused per-item (the DAV sub-accounts have no push lane) instead of being reported as pushed and burning a push slot on a folder no worker can SELECT. `scopes.rs` holds scope and membership fan-in, and `topology.rs` publishes namespace evidence.
- `mail_actions.rs` - direct container-membership and keyword/read/importance mutations, composed thread move/delete actions, and their partial-commit projection over the shared mutation engine. It owns the importance keyword consumed by message hydration.
- `message_targets.rs` - snapshot and native conversation target resolution, per-folder grouping and the UID operand admission shared by actions, drafts and hydration.
- `compose/` - SMTP send, raw send, draft create/send/discard and Sent-copy policy. `headers.rs` owns byte-preserving envelope parsing, Bcc stripping and draft Date finalization. Header rewriting stays local to submission rather than expanding the shared MIME surface.
- `search.rs` - typed filter compilation, provider-query validation and position-based search paging; `search/attachment.rs` evaluates filters containing `SearchFilter::Attachment`.
- `containers.rs` - container snapshots, MYRIGHTS projection and mailbox hierarchy edits. Role classification and account role selection remain owned by the folder registry; rights classification remains owned by `MailboxRights`.
- `message.rs` - typed message/thread hydration and MIME projection; `hydration.rs` owns the FETCH selector and shared preview floor used by this path and `get.rs`.
- `settings.rs` - quota, identity/vacation refusals and unsupported primitive results.
- `sieve.rs` - Stage 2 literal script filter list/create/update/delete/validate adapter for the sibling `crate::sieve` protocol client.

Tests for the split mail-action modules live in each owner's `tests.rs`;
submission header tests live in `compose/headers/tests.rs`. Cross-method account
transcripts live in `scripted/`, grouped by send, draft send, mutations, changes,
push, polling, raw reads, search, hydration, containers and selection. Shared
scripted fixtures live in `scripted/test_support.rs`. The layout split is not a new line
audit: the earlier bug hunt did not line-audit the former PIM module's long tail
beyond membership, keyword and search entry points.

Inventory retains one selection and walks descending bands of 65,536 UID
positions, freezing the ceiling at SELECT UIDNEXT minus one. When UIDNEXT is
absent (only an old or broken server omits it), `UID SEARCH RETURN (MAX) ALL`
supplies the maximum where ESEARCH is available, its answer accepted only when
UID-addressed, uncontradicted and with no skipped result option (no MAX is
then zero); otherwise the band-splitting UID SEARCH series does, each command
after the walk's yield point (`WalkSession::search_ceiling`). The ceiling only
bounds enumeration; the cursor keeps the selection's own baseline.
Inventory transcripts verify that a valid MAX bounds the FETCH range, a
UID-addressed answer without MAX completes without a FETCH, and a MAX
paired with COUNT 0 triggers the plain UID SEARCH fallback.
If a numeric ESEARCH answer exceeds the expansion cap, inventory and Held
polls retry membership in successively smaller, finite UID bands. Oversized
folders remain walkable without accepting a partial response as a complete
baseline. UIDNEXT 1 sends no FETCH. Non-final bands flush their pages even when sparse
(checkpoint-free, except the resume position under "Inventory resume"): an enterprise user expects later-assigned mail promptly. Response
order inside each band follows the first observation for each requested UID.
The walk folds split FETCH rows before publishing a band and ignores UIDs
outside it so a user sees one complete record per message. Partition walks
use the same bounded band sizes and still offer no change checkpoint. The known-UID baseline
and object obligations remain complete across the walk; only terminal completion
publishes and commits the folder cursor. A failed band cannot commit a partial
baseline. A windowless UIDNOTSTICKY inventory walks the way a retained
selection does (UID SEARCH ALL, then FETCH groups merged per UID; see
"Retained selections"), on its retained selection, or on its ordinary one
under a one-shot generation when no slot was free. Bounded requests do not
bound baseline memory.

### Consumer rebaseline

The installed change cursor identifies the repair domain as one sticky
folder under its UIDVALIDITY. A complete sweep replaces the consumer's
membership for the whole folder, including edges from older generations.
The provider delegates composed DAV scopes to their owning account.

Repair runs the descending UID inventory on one EXAMINE and checks
UIDVALIDITY before emitting entries. Sticky UIDs below the selection's
UIDNEXT can only disappear. When the distinct fetched UID count equals the
selection's EXISTS, every member at selection was fetched. A missing row
that leaves a count gap, a missing UIDNEXT on a nonempty selection, or a
session yield before enumeration finishes leaves the attempt incomplete.
An entry that cannot be represented also prevents completion. Held cursors
use selection-local identities and are refused by this wire-epoch repair.

Repair pages carry no positions. A complete Done offers a change cursor
whose known UID set contains exactly the repair sightings. QRESYNC and
CONDSTORE retain the selection's MODSEQ so later changes to the fetched
rows can replay. Basic repair uses cursor tag 6 for its UID baseline. Its
first successful live poll invalidates every surviving sighting's flags
while diffing membership, then checkpoints in the ordinary Basic shape.
This keeps the flag refresh owed through a restart on a server without
MODSEQ. An enterprise user expects a message seen only by repair and then
expunged to disappear on the next live continuation. The repair stages its
cursor for the engine splice and leaves the provider's partition-planning
baseline to the ordinary live continuation.

### Inventory resume

A full walk of a sticky folder whose selection reports a MODSEQ (a QResync or
Condstore cursor) offers a resume position on the trailing page of each band
it completes: an `envelope::InventoryProgress` (cursor tag 5) holding the
cursor the ORIGINAL selection gives, with the UIDs walked so far, and the next
UID to walk. The engine persists it once the consumer acknowledges the page,
and `inventory_resume_stream` (classification included) accepts it, I/O-free:
the walk and its task start at the first poll. A resumed walk re-SELECTs,
continues below the saved band, and ends on the original selection's cursor
with both passes' UIDs, so the first changes pass reads the skipped prefix's
flag changes and expunges from the original MODSEQ. Sticky UIDs never change
and new mail takes UIDs above the original UIDNEXT, so the skipped prefix
holds nothing the walk has not seen. A different UIDVALIDITY, a folder no
longer sticky, or a MODSEQ that went backwards restarts that folder only.

A Basic folder offers no position: with no MODSEQ, nothing would report a
flag change in the skipped prefix. Retained (UIDNOTSTICKY) and partition walks
offer none either. A band that leaves no trailing page offers none; the next
position, or the terminal cursor, covers it.

A resumable walk holds its object obligations for checkpointed pages: the
ledger is cut just before a checkpointed page is sent, so that page carries
exactly the debt of the prefix it certifies, and a checkpoint-free page carries
none. The engine records a durable debt claim only for a checkpointed page,
so debt on a checkpoint-free page would be lost by a resume that skips it.

`decode_cursor` refuses a position as `CursorInvalid` for its folder (a scoped
restart): a position handed to `changes_stream` relists the folder rather
than resetting the account. `cursor_identity` reads a position's UIDVALIDITY,
so the engine can check a resumed walk against it.

### Cold-start order and concurrency

`discover_cursor_scopes` lists the personal Inbox first, then the other
folders in the stable mailbox order (`cmp_account_order`), not the registry's
hash order: the engine starts establishment in discovery order.
`establishment_concurrency` is the data sessions push leaves
(`session_cap` minus the push carve-out) less one, at least one: a walk pins a
session for its whole length, and one session stays for the live polls of
folders already established. At the defaults (four sessions, two for push)
that is one walk at a time. It is a ceiling, not a reservation: retained
selections and other work draw on the same sessions, and composed DAV scopes
count against it too.

### Inventory partition planning and redemption

First inventory remains `EstablishViaInventory`: fusion owns the complete
bounded walk described above and publishes its change cursor only at terminal
completion. It does not publish an early `Ready` cursor. Passes that reach the
backfill orchestrator, including resumed stored-cursor scopes, can instead use
UID partitions.

`ImapAccount::select_walk` records successful SELECT/EXAMINE observations in
`FolderEntry::observe_selection` (`account/folder_registry.rs`). The hint is
local to this account incarnation: factory LIST supplies none and storage does
not restore it. On resumed attach, `inventory_partitioning` returns `Full`
until inventory, changes, a read or a mutation selects that folder through this
path. Planning adds no discovery round trips. Missing UIDNEXT or UIDNOTSTICKY
clears the hint and also plans `Full`.

The registry separately records UID stickiness as unobserved, sticky as of the
last successful selection, or not-sticky. A successful selection without
UIDNOTSTICKY records sticky even without a usable partition ceiling; it promises
no continuity of UIDVALIDITY. Attempts are numbered before awaiting selection,
and older completions cannot overwrite newer successful observations. Failed
attempts publish nothing. Observation and ceiling update together under one
lock on the entry retained across selection, so a deleted and recreated folder
starts unobserved rather than inheriting a late result for its predecessor.
An enterprise user expects concurrent reads to preserve the newest observed
folder state. Cached stickiness never replaces live partition epoch validation.

`FolderEntry::inventory_partitioning` advertises `UidRange` with the pool's
message view, the observed UIDVALIDITY and a ceiling at least SELECT UIDNEXT
minus one. A fresh selection
covers the stored baseline's previously assigned UIDs in that epoch; a cached
epoch match alone is insufficient. Because subsequent SEARCH/FETCH can discover
arrivals above SELECT's ceiling, planning also takes the maximum UID in the
registry's completed same-epoch baseline. A baseline epoch disagreement plans
`Full` until recovery replaces it. An enterprise user expects unchanged mail
from the stored baseline to remain eligible for backfill, rather than disappear
behind an underestimated ceiling.

`inventory_partition_stream` in `account/inventory.rs` redeems a half-open
`InventoryPartition::Uid` window by first refusing a window of another message
view than the pool's (scoped `CursorInvalid` / `RestartScope`, before any
command: under one UIDVALIDITY another view may hide mail the planning view
showed, RFC 6855 Section 7), then selecting once and issuing descending
`UID FETCH` bands within `from:to-1` (a zero lower endpoint becomes UID 1). Empty windows
validate the epoch and complete without FETCH; the exclusive endpoint
`u32::MAX + 1` is supported without wildcard operands. A selected epoch mismatch
or UIDNOTSTICKY terminates with scoped `CursorInvalid` / `RestartScope` before
FETCH, including for empty windows: successful coverage must never certify UIDs
that now name different messages. Responses outside the requested window are
ignored, and tagged command completion remains authoritative before `Done`.

Partition pages and completion carry the requested epoch-scoped UID coverage
and object obligations, but no change checkpoint. They neither accumulate a
partial known-UID baseline nor write a folder cursor. The engine owns backfill
progress persistence. Composed DAV scopes delegate both planning and partition
requests to their owning account. These windows preserve the orchestrator's
existing inventory-versus-live publication ordering limitation: epoch validation
does not suppress stale inventory after a live removal (see `reference/sync/backfill.md`, "Completion
integrity across consumer replacement", `LiveSupersedes`). Higher UID windows mean later-assigned mail, with server-defined
response order within each window, rather than strict message-date ordering.

Every inventory page and completion, full walk or UID window, carries
`identity` set to the generation of the walk's one selection, recorded before
the first event is sent so an empty walk names it too.
`Account::identity_generation` classifies any object id spelling the decoder
accepts into `MembershipScope::Folder` and its generation, and
`cursor_identity` does the same for a folder cursor or inventory position; ids,
cursors and stamps share one encoding (`envelope::selection_identity`), so the
same selection compares equal across all three. A wire-epoch selection's
generation is `0xFE`, the view code, then the UIDVALIDITY big-endian
(`viewed_identity_generation`); a retained selection's is `0xFF` plus its
128-bit generation; state written before views were recorded classifies to
the bare four-byte UIDVALIDITY (`identity_generation`). These feed the
consumer retirement contract in `reference/sync/stream.md` ("Identity
generations").

### Message views (`envelope::WireView`)

RFC 6855 Section 7 (kept by RFC 9755) lets a server show a session that has
not enabled `UTF8=ACCEPT` a different message set (hidden internationalized
messages, downgraded surrogates, legacy-only notifications with UIDs of their
own) and asks a client that changes view to discard its message cache even
under an unchanged UIDVALIDITY. The account pins the primed driver's
`Utf8View` before discovery and persists it as `WireView`:
`Legacy` (modified UTF-7, no `UTF8=ACCEPT`), `Rev2` (IMAP4rev2 active without
it) or `Accept` (`UTF8=ACCEPT` enabled), codes 1, 2 and 3. The three stay
distinct: the pool already refuses to mix them, and nothing guarantees a rev2
session without `UTF8=ACCEPT` sees the same messages and representations as
one with it.

Each admitted driver checks the resulting view after applying a response's
session effects. A change retires the driver before it routes that response
or decodes the next one, including during IDLE and retained selections.
The exchange fails with a provider contract violation and in-flight
transmission evidence. This keeps a changed view from making mail appear
deleted in the user's mailbox.

- Everything wire-epoch the account mints carries its view: `imap4` ids,
  `imapthread4` snapshot handles, folder cursors (`MAGIC, 7, view code`, then
  the inner tag and fields; inventory positions wrap their embedded body the
  same way), `imapsearch4` continuations, and the poller's
  `ImapMessageRef` / `FolderObservation` / `UidScan` (published as
  `ImapMessageView`, which `bifrost-types` defines and this crate re-exports
  as `WireView`), and the UID partition plan, windows, checkpoint keys and
  ledger coverage (see "Inventory partition planning and redemption" and
  `reference/sync/backfill.md`). Held (`imap3`) state carries none: its
  generation is drawn per open and already never survives one.
- The view is part of the identity generation, so a folder walked in another
  view than its stored lineage begins a new lineage, and the engine retires
  every edge of the old view: the consumer drops and re-downloads the folder,
  which is the RFC's cache discard.
- State of another view, and state written before views were recorded (whose
  view is unknown: rev2 accounts minted it in UTF-8 before the account enabled
  `UTF8=ACCEPT`, and the build that first enabled it minted it under
  `Accept`), classifies under its own generation but is redeemed nowhere. A
  changes cursor restarts its folder before any command (`CursorInvalid`,
  `RestartScope`), so the other view's absences never read as removals; an
  inventory position stays a position and its resume stream terminates with
  the same restart; both rebaseline doors refuse it; `admits` refuses its ids
  (hydration, message reads, mutations, draft send); the raw read and the
  poller's `fetch_raw` refuse it before any selection
  (`RawMessage::ViewChanged`), and `list_uids` answers a scan of another view
  with `GenerationChanged` after its EXAMINE (a selection failure can surface
  first); a
  snapshot thread handle expands to members that keep its provenance, so they
  are refused rather than handed the current view's credentials; and a search
  continuation of another view is refused whole.
- Accepted cost: every account relists every folder once after this change,
  including one that stays `Legacy`, since its stored state is of unknown
  view. A folder's cached rows retire when its fresh establishment reaches the
  consumer; an unopened or inaccessible folder retires them when it next does.
  An enterprise user whose account changes view sees each folder refresh once,
  never mail that silently vanished or a surrogate kept for good.

### CONDSTORE / QRESYNC strategy

`changes_stream()` selects the sticky-folder diff strategy from the cursor:

- `QResync { uidvalidity, modseq, known_uids, known_uids_complete }`: the QRESYNC SELECT supplies VANISHED and changed-FETCH data since the cached MODSEQ. No second `UID FETCH ... CHANGEDSINCE ... VANISHED` is issued. Because the known-UID parameter can restrict SELECT responses to the old baseline (RFC 7162 Section 3.2.5.1), a live UID count that disagrees with EXISTS triggers `UID SEARCH ALL` and a membership diff before checkpointing. A failed SEARCH cannot advance the cursor; a successful reconciliation retains SELECT's HIGHESTMODSEQ so concurrent changes remain eligible for the next poll. VANISHED ranges are subtracted from the live known set before removals are emitted, so unknown UIDs and coalesced holes produce no membership changes.
- `Condstore { uidvalidity, modseq, known_uids }`: bounded streaming flag diff via `CHANGEDSINCE`; expunge detection via UID-list diff against `known_uids`. `CHANGEDSINCE` returns arrivals as well as updates, so a UID absent from `known_uids` is not emitted as `Updated` - the baseline diff reports it as `Added`, once. The QRESYNC path guards the same hazard through `record_fetch_change` / `fetch_change_seen`. A UID is announced `Updated` once per pass, across flushed pages: an unsolicited FETCH for a UID the CHANGEDSINCE answer also names arrives as a second row in the same stream, and every row still records its MODSEQ.
- `Basic { uidvalidity, uidnext, known_uids }`: neither extension; UID-list diff for additions and expunges. When SELECT returns the cursor's unchanged nonzero UIDNEXT and EXISTS still equals the baseline count, the exact snapshot is reused and `UID SEARCH ALL` is skipped, unless a SELECT row the selection provably reported names a UID outside the baseline, which disproves the inference and runs the SEARCH. The live set decides membership: a server-authored `changed_messages` UID in both the baseline and the live set is `Updated` (once per pass, however many rows name it); any other is no change here (an arrival is the diff's `Added`, a baseline UID gone from the live set its `Removed`, and a UID in neither arrived and was expunged before the SEARCH), and none invalidates the cursor. A MODSEQ is recorded only for a live UID. Rows the selection could not delimit from a previous mailbox (`SelectedMailbox::changes_ambiguous`: a prior selection of another mailbox, or of this one under another or unknown UIDVALIDITY, and no `[CLOSED]`) are hints like a pending flag check: they count only with FLAGS, record no MODSEQ and never disprove the skip; a QRESYNC pass given such a replay does not consume it and continues as CONDSTORE on the same selection. To keep such a switch from happening, every account SELECT on a session selected on another mailbox, on a server that does not promise `[CLOSED]`, first leaves that mailbox (`ImapConnection::deselect_before_switch`): UNSELECT where advertised, else CLOSE when EXAMINE opened the selection (RFC 3501 section 6.4.2: it removes nothing there), else (a read-write selection without UNSELECT, or a refused UNSELECT) an EXAMINE of a freshly random name (`bifrost-deselect-` and 128 random bits, marked as a deselect probe on the request): RFC 3501 section 6.3.1 says a failed SELECT or EXAMINE leaves nothing selected and section 6.4.2 that its implicit close expunges nothing. The probe's tagged NO establishes the deselection, and because the name cannot exist, the driver releases what the command read before the NO as the old mailbox's evidence, as a `[CLOSED]` would. So what the server announces meanwhile is still the old mailbox's evidence and the SELECT starts from no selection. An enterprise Outlook user expects another client's flag change to show, at the price of one round trip per switch on such servers. A probe the server unexpectedly opened is an ordinary undelimited switch (its rows published nowhere) and is closed again when its answer validated. What remains a legacy switch, and loses the previous mailbox's rows (published nowhere, since they may be either mailbox's): a probe answered BAD, or a refused CLOSE after a probe that opened; both are server misbehaviour, and the session is kept rather than replaced. Without CONDSTORE, SELECT's changed-message FETCH responses are only hints; a flag change another client made is reported only when this account's sessions saw it announced (a pending flag check, see "Scope wakes from data commands"), and otherwise can go unobserved until re-inventory. `CursorDescriptor` has no flag-freshness field, so consumers cannot distinguish this limitation from a current flag view.

All three strategies emit at most `BATCH_ITEMS` changes per page. CONDSTORE
drives its bounded FETCH receiver and command future together, and treats the
receiver closing before the command result the same way as inventory:
the command future remains authoritative, so a failed or truncated
FETCH cannot checkpoint success.

A validated sticky-folder continuation ends on `CaughtUp` with its change
checkpoint, even when no batch was needed. Its lower bound is sampled before
EXAMINE. QRESYNC replays from the incoming MODSEQ, and CONDSTORE drains
CHANGEDSINCE before reconciling membership. Both retain EXAMINE's MODSEQ
for subsequent replay. Basic certifies membership from the validated EXAMINE
and unchanged UIDNEXT and EXISTS, or from the UID SEARCH diff. Flag coverage
on Basic is limited to the hints and invalidations described above.
A UID-count mismatch or an unresolved flag check on a MODSEQ strategy
keeps the ordinary `Done` checkpoint without a frontier. Retained-selection
polls also end on `Done`. Their identities are confined to the issuing
selection and cannot validate a sticky-folder repair. Enterprise users
expect a quiet folder to validate after reopening without letting an
incomplete observation certify its continuation.

The folder entry's in-memory cursor is committed after the stream channel
accepts the terminal checkpoint and any preceding change pages. The in-memory
cursor is a hint for later SELECTs. The engine-provided cursor remains the
durable synchronization checkpoint.

Negotiation in `factory.rs`:

0. Before anything else, and so before discovery lists a single folder, the factory brings the primed connection to RFC 6855 `UTF8=ACCEPT` through `pool::enable_utf8_accept` whenever `UTF8=ACCEPT` or `UTF8=ONLY` is advertised with ENABLE. It is not gated on configuration: drafts and Sent copies are filed with the bytes that were sent, those can carry UTF-8 header fields (an internationalized address, a MIME part's raw RFC 6532 Content-ID), and RFC 6855 Section 4 obliges a `UTF8=ACCEPT` server to refuse such an APPEND from a client that has not enabled it - a user would see the send succeed and the Sent copy go unfiled. Its own ENABLE, separate from QRESYNC, so a refusal of one cannot sink the other; a completed refusal on a reusable connection leaves a legacy account. After negotiation, the factory pins the committed `Utf8View` (the effective wire mode and whether `UTF8=ACCEPT` is enabled) before listing folders. `Pool::dial` sends `ENABLE UTF8=ACCEPT` only when the view has it, and after all initialization retires any member whose own view differs, with `ProviderFailure::Protocol` (a `ContractViolation`), rather than hand it out. A legacy account never enables it on a later dial even where it would succeed. The reason is RFC 6855 Section 7: a server may show a legacy session a different message set (hidden or surrogate internationalized messages), and the changes path infers removal from absence, so one member in the other view could make mail vanish from the user's mailbox. A server that grants ENABLE at open and refuses it later therefore leaves the account unable to dial new sessions until it is reopened. A reopen that lands in a different view is caught by the persisted state, which records the view it was minted in (see "Message views"): each folder restarts and relists under the new view's generation. On an enabled account the raw `provider_query` escape meets the encoder's refusal of a leading `CHARSET`, exactly as it already did on every active IMAP4rev2 connection (RFC 6855 Section 3).
1. `ID` probe runs when advertised; failures are non-fatal. iCloud is preconfigured off via exact-match `name` checks (`"icloud"` / `"icloud imap"`); substring matches do not trip the downgrade.
2. If `enable_qresync` and the server advertises QRESYNC, the factory brings the primed connection to QRESYNC through `pool::enable_qresync`, the same initialization every pool dial runs. The account policy is seeded from that member's COMMITTED profile (`ServerProfile::enabled("QRESYNC")`), never from ENABLE's return value: a server that echoes `* ENABLED QRESYNC` and then refuses the command has still told us its wire behaviour changed. When the member is not enabled the session continues CONDSTORE-only with a one-shot `OperatorAttentionNeeded` warning; a server advertising QRESYNC without ENABLE, or refusing the ENABLE, lands there too rather than failing open. That warning is emitted by the INVENTORY walk, not the changes stream - the changes path reads the non-consuming `qresync_negotiation_reason()` and never spends the one-shot, because doing so could not change a byte of what it emitted while burning the warning out from under inventory. The one-shot is also RESTORED if the inventory task ends with its output channel already closed, which is the only case where the warning provably reached nobody; with a live receiver an mpsc keeps buffered items past sender drop, so delivery is not in doubt and the no-repeat property holds.
3. The QRESYNC capability check is exact (not substring) to avoid false positives on capabilities with `QRESYNC` as a suffix.

QRESYNC is a property a connection is BORN with, never acquired later. ENABLE is legal only before any mailbox has been selected in the session (RFC 5161 Section 3.1), and inventory and the PIM primitives select with no cursor, so checkout affinity routinely hands a QResync-cursor run a member that has already selected the folder. Hence:

- The policy (`ImapAccount::qresync_enabled`, stored on the pool) is a strategy-admission flag only: it decides whether new work REQUESTS QRESYNC. Whether a connection does QRESYNC is its own committed profile, and wire interpretation reads that, or the form a response arrived in, never the policy. `disable_qresync_for_session` stops new requests and new dial-time ENABLEs; it cannot undo QRESYNC on members already enabled (RFC 7162 Section 3.2.3 gives no way back short of closing the connection), and nothing needs it to.
- `Pool::dial` registers a new member and then, while the policy is set, runs `enable_qresync` before handing it out. That helper negotiates only when the profile supports both QRESYNC and ENABLE. A completed refusal on a reusable connection admits a healthy non-QRESYNC member; an ENABLE that times out (withdrawn or abandoned) or a dead connection retires it, terminated without LOGOUT. A pool closed during the dial also terminates without LOGOUT, since LOGOUT is unbounded.
- `select_for_sync` never issues ENABLE. It sends QRESYNC parameters only when the options carry them AND the connection has QRESYNC enabled, and reports which happened as `QresyncOutcome` (`Used`, `NotRequested`, `NotEnabledOnConnection`), decided when the command was built rather than read back from the policy later.

Runtime downgrades:

- A QResync-cursor run whose SELECT did not use QRESYNC (`QresyncOutcome` other than `Used`) is validated as usual (UIDVALIDITY, NOMODSEQ, MODSEQ reset) and continues as CONDSTORE on the SAME checkout (`run_condstore_from_selected`), with one `StrategyDowngraded` warning naming the reason. The policy is not withdrawn for one member's shortfall. Every CONDSTORE run mints its next cursor through `cursor_from_select`, the policy-based rule inventory uses, so a member that could not do QRESYNC never demotes the folder for good: with the policy set and persistent MODSEQ, the checkpoint is a QResync cursor at the SELECT's HIGHESTMODSEQ over the complete UID SEARCH snapshot.
- A QRESYNC SELECT response that fails to parse calls `disable_qresync_for_session()` (one-shot), discards the suspect pooled connection, and retries on CONDSTORE.
- A legacy QRESYNC cursor lacking a complete UID baseline (`UidBaseline::Legacy`) cannot be diffed against consumer state. It terminates with `CursorInvalid`, deriving `RestartScope`, so bifrost-sync deletes the cursor and re-establishes exact membership through inventory. Current server membership is never substituted for the missing historical baseline.
- A mailbox that answers a QRESYNC or CONDSTORE SELECT with `[NOMODSEQ]` finishes as Basic on the connection it already holds. That SELECT carried changed-message FETCH data, so the Basic run consumes it under the classification above rather than discarding the flag updates it describes.
- VANISHED and FETCH may report the same UID on non-conformant servers; the change stream de-duplicates so a message never surfaces as both expunge and update.

### Mutations

Every mutation path builds its operand and mints its outcomes through
`TargetBatch` (see "One outcome per id" above); the per-path rules below
describe what each mint closure decides, not a second copy of the accounting.

`bulk_set_flags` and `bulk_destroy` partition targets by cached MODSEQ: cache hits go out under `STORE UNCHANGEDSINCE <modseq>`, misses fall back to unprotected STORE, and protected batches run first so their success updates the cache before the unprotected pass.

IMAP has no wire token for server-side request deduplication, and the bulk
operations receive no idempotency key (cohort correlation stays inside
`bifrost-sync`). Uncertain per-UID outcomes are reconciled by
the engine's read-back path.

- The MODSEQ cache is populated from inventory, get, changes, and push IDLE FETCH events; cleared by successful flag mutations, expunges, VANISHED, moves, and folder delete/rename. A tolerated server MODSEQ value of zero is ignored: it cannot guard a later STORE and the opportunistic cache must not turn it into a failed sync or mutation. A zero UIDVALIDITY is also ignored because, although the response parser tolerates it from some servers, it is not a usable cache epoch. The cache is bounded per folder (50k entries, pruned back to 40k): inventory walks every UID in a mailbox, and an opportunistic cache must not grow with mailbox size. Eviction keeps the highest UIDs - arrival order is the cheap stand-in for "most likely to be mutated" - and a miss costs exactly what a cold cache costs, an unprotected STORE.
- `bulk_destroy` partial-failure accounting separates conflicts (UNCHANGEDSINCE rejected) from expunge failures; an expunge failure applies only to that round's UIDs, not the whole batch.
- A two-sided `FlagOp::Patch` (non-empty add and remove) is two STOREs, and every id is accounted per UID across both. The guard rides the first (add) STORE; UIDs it rejects with `MODIFIED` are `Failed(ConcurrencyConflict)` and are excluded from the second STORE. Only the add-applied subset receives the unguarded remove, and only that subset may report `Succeeded(Applied)` - a second STORE that errors or comes back non-applied never reports success for those ids: transmission evidence decides the lane (`InFlight` evidence is `Uncertain`, an `Unsent` or server-acknowledged failure is `Failed`), per the mutation error-lane rule below. A wire error on the first STORE is confined to its own MODSEQ group: outcomes already established for earlier groups survive it and are never downgraded by the folder-level error path.
- Flag and destroy MODSEQ groups share one checkout. When an earlier group's command leaves it no longer reusable (abandoned by a timeout with the driver still in the exchange, or a dead driver), every later group settles at once as `Unsent` (`Closed` evidence) instead of queuing behind the stalled exchange and withdrawing at its own deadline. No replacement checkout is taken: it would wait on capacity the abandoned member holds until its driver exits, which never happens at `pool_cap = 1` while the checkout is held.
- `bulk_move` validates the destination mailbox NAME once (syntax via `MailboxName::new`), before any source folder is opened; a syntactically invalid destination fails every target `Request(Malformed)` up front. Existence and selectability are not preflighted: a well-formed but nonexistent destination flows into the per-folder path and surfaces as per-item outcomes from the server's `NO [TRYCREATE]`.

Capabilities advertise `MutationConcurrency::ExpectedVersion(VersionedDoors)` with the mail flag door when CONDSTORE is available and the composed DAV update/delete/RSVP doors when present. An empty set advertises no caller-version doors. The internal MODSEQ cache is opportunistic (cold cache = unprotected STORE); it does not itself supply a caller-version guarantee. The engine reads back uncertain writes and may reassert declared unversioned targets; this supplies no lost-update guarantee. `mutation.reassertion` declares `set_flags` and `destroy` (see "Flag observation and reassertion capability").

### PIM primitives

Generic `Projection` hydration and PIM `HydrationProjection` share
`account/hydration.rs` for FETCH attribute selection and body-byte decoding.
Their outer results intentionally differ: generic hydration can return raw MIME
and has flags-only/metadata/text-only modes, while PIM hydration always carries
message metadata and parses selected bytes through `bifrost-mime`.

`capabilities.rs` initializes `AccountCapabilities::pim_methods` and `conveniences` at open time. The live accessor adjusts `draft_create` as the registry changes. The factory sets `AccountCapabilities::discovers_foreign_namespaces_on_rediscovery` from the open-time NAMESPACE response (`namespaces_advertise_foreign`, pure, `factory.rs`): true when any `other`/`shared` descriptor carries a non-empty prefix, independent of whether any folders are currently shared; also true when NAMESPACE fails, since the foreign surface is then unknown. IMAP emits no scope-lifecycle events and enumerates foreign namespaces at open. Consumers read this flag to decide whether a periodic `SyncEngine::reattach` can discover shares granted after open. IMAP advertises real support for:

- Container membership: `add_to_container` via UID COPY, `remove_from_container` via `+FLAGS.SILENT \Deleted` plus UID EXPUNGE, or the guarded plain-EXPUNGE fallback below; it is advertised on every server. `add_to_container` and `message_hydrate` check their own `pim_methods` flag first and answer `Unsupported` when it is false, like the other primitives.

The per-folder PIM primitives stamp failures in the folder's PREPARATION (checkout, SELECT/EXAMINE, UIDVALIDITY read) `Unsent` - `hydrate_decoded` through `folder_preflight_err`, and `copy_messages`, `delete_messages` and `set_flag` through the shared mutation engine's `mutation_preflight_error` (see "Partial commitment of PIM operations") - relative to the operation: the SELECT's own evidence (a tagged NO is `Acknowledged`) is about the SELECT, not the COPY / STORE / FETCH that was never sent, and publishing it would make recovery reconcile a non-idempotent mutation that never reached the server. It speaks for the folder being prepared only; earlier folders of a multi-folder call may already have been mutated. The helpers return FolderProgress carrying those effects, and a preparation failure becomes an effectless primary.

Every path that removes messages (sync-side `bulk_destroy`, PIM `delete_messages`) goes through `expunge_uids_or_fall_back`. It issues `UID EXPUNGE` (RFC 4315 Section 2), and on `MissingCapability` - a server with neither UIDPLUS nor IMAP4rev2 - falls back to plain `EXPUNGE` only when `UID SEARCH DELETED` shows the mailbox's `\Deleted` set is a subset of the UIDs this batch just marked. Plain EXPUNGE names no messages: running it with a foreign `\Deleted` present would silently destroy another client's mail, so that case keeps the `MissingCapability` failure with the batch left flagged.

Because removal works without UID EXPUNGE, `pim_methods.remove_from_container`
and `pim_methods.draft_discard` are true on every server: a flag means the
method is handled, not that it always succeeds, and the foreign-`\Deleted`
refusal is a runtime `Unsupported` like any other. The composed `move_thread`
and `delete_thread` therefore reach the guarded removal on a bare server too,
with its partial effects (Copied, MarkedDeleted) and its race.

A reasserted destroy repeats this non-atomic plain-EXPUNGE fallback check
once per attempt; the existing limitation applies to every reassertion.

The SEARCH check is not atomic with the following `EXPUNGE`. Another client
can mark a message `\Deleted` in that interval, and IMAP has no command to
restrict plain EXPUNGE to the checked UID set. Keep best-effort permanent
delete on servers without UIDPLUS because an Outlook user who permanently
deletes a message expects it gone. A message another client marks during
the interval can be removed by that expunge. Every acknowledged plain
EXPUNGE wakes folder sync to pick up any such removal. A follow-up UID SEARCH
reports surviving targets as concurrency conflicts and leaves the outcome
uncertain if verification fails.
- Keywords: `set_keyword` via UID STORE; convenience keywords `$flagged`/`$answered`/`$seen` map to `\Flagged`/`\Answered`/`\Seen`. `$forwarded` and `$MDNSent` stay IMAP keywords; `mdn_sent_keyword` is `Some("$MDNSent")`, so `mark_mdn_sent` flips `$MDNSent`.
- Read state: `set_is_read` via `\Seen`.
- Importance: `set_importance` maps onto the `$important` keyword (no native IMAP field). Two-valued/exclusive: `High` sets it, `Normal`/`Low` clear it (one STORE); the read side maps `$important` presence to `Message.importance`.
- Attachment search: no IMAP SEARCH key sees MIME part headers or parameters,
  so `SearchFilter::Attachment` (compiled to a `Has` node) is evaluated from BODYSTRUCTURE
  (`account/search/attachment.rs`), never as a `BODY` search. A filter with a
  `Has` leaf compiles to a tree whose attachment-free subtrees are each one
  SEARCH; per folder the universe is one SEARCH of an over-approximation (every
  `Has`, and every negation over an attachment subtree, widened to `ALL`)
  conjoined once with the provider query, `Has` leaves come from a chunked
  `UID FETCH (UID BODYSTRUCTURE)` over the universe, and the tree is evaluated
  as set algebra with `Not` complementing within the universe. A criteria leaf
  under an odd number of `Not`s refuses an ESEARCH answer with unmodelled
  result options (see SEARCH membership above). FETCH
  observations are aggregated per requested UID over the whole command: a UID
  with no response was expunged and leaves the universe (so it never surfaces
  through a negation), a UID answered without BODYSTRUCTURE fails the folder
  rather than reading as "no attachment", and out-of-set or unsolicited
  responses are never results (one naming another UID only wakes the folder,
  see "Scope wakes from data commands"). Matching (`parts::attachments_match`):
  `AttachmentFilter::Any` is "has any attachment entity", `Name` is a
  case-insensitive substring of the decoded filename (an empty or
  whitespace-only name is `Request(Malformed)` at compile time), `MediaType`
  is the shared `MediaTypePattern` rule (`type/subtype` or `type/*`). IMAP is
  the only provider that evaluates `MediaType`. For `Name`, IMAP lowercases
  each character independently in both operands. Search users expect a
  substring containing uppercase sigma to match anywhere in a word.
  A continuation for a filter containing `Name` binds to this matching rule,
  including inside Boolean filters. An older cursor returns the `page_cursor`
  invalid-argument signal so the search restarts and includes earlier matches.
  An attachment entity (`parts::attachment_entities`) is any
  MIME node with `Content-Disposition: attachment`, a filename, or an embedded
  message type, including named `multipart/*` containers and a single-part
  root. Two kinds of node are excluded: the outer root `multipart/*` wrapper,
  and a body resource - a non-root direct child of a `multipart/related`
  (root by the `start` parameter, else the first child) that carries a
  Content-ID and no `attachment` disposition, such as a named HTML signature
  logo. Ruling: an enterprise Outlook user's paperclip does not count inline
  images (Graph's `hasAttachments` excludes them), while an Apple-Mail-style
  `inline` PDF under `multipart/mixed` is a file the user attached and still
  counts, so disposition alone cannot decide. BODYSTRUCTURE cannot show
  whether the HTML references the Content-ID, so the rule is a structural
  approximation that errs both ways (an unreferenced file in a related part
  is missed; a referenced image under `multipart/mixed` still counts). It
  applies to `Any`, `Name` and `MediaType` alike, and a resource's own
  children are still judged. Message search
  issues its SEARCHes as `UID SEARCH`, thread search as `UID THREAD REFERENCES
  UTF-8` flattened, so each surface keeps its charset handling. Thread search
  with `Has` threads the whole folder and keeps each thread's matching members
  (key = lowest surviving member), so grouping is by the folder's
  conversations; a Has-free thread search threads only the matching messages,
  and the two can differ only in RFC 5256 dummy-pruning and subject-grouping
  edge cases. The leaf SEARCHes are not one atomic snapshot.
- FETCH thread keys in inventory and PIM messages are redeemable,
  account-scoped `imapnative2:<kind>:<key>` handles: key kind and server key
  only, no folder and no UIDVALIDITY. OBJECTID takes precedence over Gmail's
  key. Ruling: an enterprise Outlook user sees one conversation across Inbox,
  Sent and All Mail and expects one thread id on every message of it and a
  thread action that covers all of it, so the same conversation carries the
  same id in every folder and consumers may group on it. Servers send neither
  key unrequested, so the inventory FETCH and PIM message hydration append
  THREADID when OBJECTID is usable and X-GM-THRID when X-GM-EXT-1 is
  (`hydration::push_native_thread_attrs`); without either capability the entry
  carries no native handle. Hydration is advertised with OBJECTID or
  X-GM-EXT-1 as well as THREAD=REFERENCES; native lookup does not require the
  THREAD algorithm. Members are resolved at redemption time by UID SEARCH
  (`message_targets::resolve_thread_members`) in the folders `native_thread_folders`
  picks: for X-GM-THRID the one `\All` folder when listed (labels are views of
  one store), else every selectable folder; for THREADID every selectable
  folder. Hydration and flag changes use every such folder, removal searches
  only the source folder, and a copy searches every folder but the
  destination. A move resolves its removal set before its copy set and both
  before any write, so nothing is removed from the source that was not also
  copied. An empty resolved conversation hydrates empty and mutations are
  no-ops; a conversation with no member in the removal folder is already
  satisfied. An epoch change between resolution and the write is refused by
  the shared `SyncState(CursorInvalid)` stale-epoch rule, requesting folder
  re-inventory before retrying with fresh identities. Search-generated
  snapshot handles (`imapthread4`, and the historical `imapthread1` /
  `imapthread2`) retain their explicit UID snapshot semantics and remain the
  fallback when neither key exists; their members keep the handle's view, so
  one of another or unknown view is refused member by member.
- Search messages: UID SEARCH across selectable folders, `SearchFilter::In` restricting the selected mailbox. Thread search is advertised only with `THREAD=REFERENCES`, returning synthetic thread ids containing folder, UIDVALIDITY, and member UIDs.
- Search paging (`search::SearchPager`): every page call re-runs the search, so the page cursor is a position, never an offset - an offset into a re-run result skips the boundary survivor whenever an earlier result is expunged between pages. The walk is ordered by folder (`MailboxName::cmp_account_order`) and then by key UID ascending (the message UID; for threads, the lowest member UID), and the cursor (the `imapsearch4:` envelope described above, whose position field is `imapsearch1:` plus the canonical `imap4` or `imap3` id of the last returned position) resumes strictly after it. Folders ordered before the cursor's are not searched again, and once one item past the page is known no later folder is searched. An undecodable cursor and a cursor outside the `SearchFilter::In` restriction are `Request(Malformed)` with cause `InvalidArgument { field: Some("page_cursor") }`, the shared signal (JMAP uses it too) to restart from page one. A changed UIDVALIDITY on the cursor's folder uses the shared `SyncState(CursorInvalid)` classification and `Engine(RestartScope(Folder))` recovery: re-inventory that folder and repeat the search from page one. An enterprise Outlook user expects a rebuilt folder to refresh and the action to retry against fresh identities. Stale message ids and part handles use the same recovery; an old UID must never be replayed against the new generation. A zero limit ends the walk with the empty terminal page (no items, no cursor, no `estimated_total`) after the search plan and the cursor's binding and restriction checks and before any connection is checked out; the cursor folder's UIDVALIDITY is not consulted. `estimated_total` is set only when one call enumerated the whole result from the start. Not promised: items moved, or folders created or renamed, behind the cursor are not returned, and a thread whose membership changed between pages may repeat under a new id or be passed.
- Containers: LIST-backed enumeration plus CREATE, RENAME-as-rename, RENAME-as-move, and guarded DELETE (checks `STATUS MESSAGES`, refuses non-empty mailboxes).
- Quota: `GETQUOTAROOT`, mapped from STORAGE units to bytes when QUOTA is advertised. The account probes the Inbox role when it exists; otherwise it chooses the first selectable folder by display name, wire octets, and encoding mode. Hydration: one-shot message FETCH and synthetic thread hydration.
- Draft create/discard: APPEND to Drafts with `\Draft` when a delimiter-aware Drafts role is present, with or without UIDPLUS (create returns the APPENDUID-derived id when the server sends a usable one; a tagged OK without a usable APPENDUID, as RFC 4315 requires for a `UIDNOTSTICKY` mailbox, is still a saved draft and returns `Created` with no id and a `CreatedWithoutIdentity` warning carrying no error leaf, since the protocol permits it). A present APPENDUID is withheld the same way, with its own diagnostic, on observed evidence that it may not name the draft: the Drafts name and entry are resolved together (`FolderRegistry::role_entry`), and the id is dropped when that entry was replaced in the registry during the save or the current entry was last selected `UIDNOTSTICKY`. An unchanged entry is only the last observation, not an incarnation guarantee; discard is advertised on every server and removes through the shared removal path above. Draft bodies use the shared `bifrost-mime` assembler (inline attachments supported; uploaded-attachment handles rejected as `AttachmentUpload`), preserving the `Bcc:` header in the saved draft.
- Send / draft-send: real when `ImapAccountConfig::with_submission(SmtpSubmissionConfig)` is set (see "Submission" below); `Unsupported` otherwise.

Unsupported PIM methods return `Error::Unsupported` with false flags: attachment upload, `host_attachment` (Gmail/Graph only), draft update, Gmail label membership, Graph categories/extended properties, identities + identity update, vacation get/set, `scheduled_send` (cancel/reschedule too). `scheduled_send` is statically false even with submission because FUTURERELEASE is a per-connection EHLO truth unknown at open; the send is attempted and the relay's EHLO decides. SMTP send/draft-send are unsupported only without submission config. IMAP identities and vacation responders are not in Stage 1.

### Submission (SMTP send)

`ImapAccountConfig::with_submission(SmtpSubmissionConfig)` makes the account own a `bifrost-smtp` transport (`submission.rs`, `SubmissionTransport`), built at open and stored on `ImapAccountInner.submission`. `build_capabilities(.., submission_configured)` flips `send_message` / `draft_send` true together with the impls. `attachment_upload` stays false (A6).

- `SmtpSubmissionConfig` carries host, `SubmissionTls` (Implicit 465 / StartTls 587 / None 587, the RFC 6409 submission defaults from `bifrost_smtp::transport::smtp::default_submission_port` rather than the relay port 25 a plain SMTP builder defaults to; mapped to SMTP `relay` / `starttls_relay` / `builder_dangerous`), optional port/timeout/pool, default From, `save_to_sent_default`, optional `SubmissionCredentials`. `Clone`, not `Eq`/serde.
- Credential reuse: when `credentials` is `None`, SMTP creds derive from the IMAP
  `Credentials` by cloning the shared value (zeroizing password, or OAuth identity +
  the *same* `Arc<dyn TokenSource>` cloned across the boundary); an override
  supplies explicit submission auth.
- The send path stays in `bifrost_types::Address` space; the only
  `Address -> bifrost_smtp::Address` conversion is the bare addr-spec
  reverse-path / recipient conversion in `bifrost_smtp::submission::Submission::submit`,
  using the checked SMTP address parser. An invalid reverse path refuses the
  send locally; invalid recipients are failed locally and excluded from RCPT,
  with their failures retained on a successful partial-send receipt. It
  drives `AsyncSmtpTransport::send_raw_batch_with_options` and returns
  SMTP's already-translated `AccountError` (a build failure maps to
  `InvalidInput`). `draft_send` re-stamps the operation to `DraftSend`.
- Per-recipient outcome: SMTP answers per envelope recipient in three lanes.
  When any recipient was accepted the send is `Ok`, and every failed or
  uncertain recipient rides `SendReceipt::recipients_not_accepted` (address
  carried as the lane key's payload, outcome `Failed` / `Uncertain`, its
  own error re-stamped to the call's operation), never resent. `Err` is
  returned only when no recipient acknowledged acceptance; then an uncertain
  recipient's error (InFlight evidence) outranks a failed one's, because a
  refusal's recovery could advise resending the whole call and duplicate the
  recipient that may have the message. That error carries a partial-commit
  record with one target-local leg per recipient (`ErrorScope::Recipient`),
  refusals included, and projects `Reconcile` / `AfterObservation` (see
  `reference/smtp.md`, `submission_status`); restamping to `Send` or
  `DraftSend` preserves it. The Sent APPEND and, for `draft_send`, the draft
  discard are skipped on that `Err`: the message may not have gone, and
  discarding the draft would destroy the user's only copy to resend from.
- Scheduled send is one-shot SMTP FUTURERELEASE: `SendRequest::scheduled`
  threads `hold: Option<SystemTime>` into `send_rfc5322` ->
  `SendOptions::hold_until(rfc3339(t))` (absolute-time, never races `now()`).
  Instants outside the timestamp formatter's range are refused locally before
  dialing as `Request(Malformed)`. The relay's EHLO at send time is authoritative
  for FUTURERELEASE support and limits.
  A relay without FUTURERELEASE yields a stable `Unsupported(Send)`; a HOLD over
  the advertised max arrives as `Request(Malformed)`. RFC 4865 has no recall
  verb, so `cancel_scheduled_send` / `reschedule_send` are `Unsupported`.
- `pim_methods.send_as` is false, so a `Some(send_as)` request is the
  `Unsupported(Send)` branch of the rule stated on `SendRequest::send_as`.
- MIME assembly is the shared `bifrost-mime` serializer
  (`send_request_to_rfc5322` for send, `render_rfc5322` for drafts; shared with
  Google's `MailDocument`): text/html/`multipart/alternative` bodies, a
  `multipart/mixed` wrapper for inline attachments, RFC 2047 display names, a
  controlled-domain `Message-ID` (sender domain, never `hostname::get()`), and a
  UTC `Date:` (`+0000`, whole seconds) as the first header. `send_message` stamps
  one instant into both the SMTP body and the Sent copy: the caller's
  `SendRequest::origination_date` (the moment the user pressed Send, so an
  offline outbox's message keeps it, as Outlook does) or the submission
  second; a saved draft carries
  its save time as a provisional `Date`. `send_message` and `draft_create`
  refuse a References entry that is not one structurally recoverable id
  (blank, only brackets, whitespace, a control character, a lone bracket, or
  `<>()"\` inside the id) before any I/O, as `InvalidArgument` field
  `references` (the entry rule every provider's References writer shares,
  `bifrost_types::message_id`), since the renderer joins entries and every
  reader splits on whitespace.
- Draft submission splits with `bifrost_mime::split_header_block` and reads
  its header block through `HeaderMap::parse`, with
  shared address-list parsing (quoted-pairs and RFC 2047 display names) and
  `HeaderMap::submission_message_id`. `HeaderMap::submission_envelope` validates From,
  Sender, To, Cc, and Bcc; any rejected item returns `Request(Malformed)` before
  SMTP submission. Raw and draft sends also return `Request(Malformed)` for
  invalid UTF-8 in a Message-ID field or for distinct IDs found in or across
  fields, including bare dot-atom values. Repeated structural IDs that agree
  keep their identity. An Outlook user expects the receipt, Sent copy and
  replies to refer to the same message, so a sender must correct competing
  IDs before SMTP. Repeated recipient headers retain wire order. Correlation
  uses the structural ID or a lone bare dot-atom ID, whose spelling is
  kept in raw sends. A single From wins over
  Sender so a shared mailbox receives its own bounces; without From, Sender
  wins, then the configured default. Multiple authors require a single Sender
  and use it as the reverse path. Header decoding does not rewrite the transmitted draft bytes; only
  the blind-copy fields listed under draft finalization below are stripped
  from the SMTP copy.
- Resend routing: `send_raw_message` treats any of the seven RFC 5322
  section 3.6.6 resent fields in the caller's bytes as a request to submit a
  prepared resend, resolved by `HeaderMap::resent_submission_envelope`. The
  newest resent set alone routes it (Resent-From, else the single
  Resent-Sender of several authors, as MAIL FROM; Resent-To/Cc/Bcc as RCPT
  TO); the original From/To/Cc/Bcc are history and are neither routed nor
  validated (the `Message-ID` check still applies). Two sets with no trace
  field between them, an older trace-separated set lacking its own
  `Resent-Date` or `Resent-From`, a missing `Resent-Date`, no `Resent-From`, an
  unparsable routed address, or a set naming nobody are `Request(Malformed)`,
  never a fallback to the original recipients; there is no default author.
  This runs before read-receipt recognition, and a read receipt carrying
  resent fields is refused rather than sent on either rule. A caller replaying a fetched message through raw
  send must strip its resent history first. `draft_send` stays an original
  submission and ignores resent fields for routing: a stored draft's resent
  fields cannot be told from history an edit-as-new carried over, and the
  user pressing Send expects the To/Cc/Bcc they edited. An enterprise
  Outlook user resending a message expects it to reach the people it is
  resent to, and never the original recipients again.
- A read receipt, raw (without resent fields) or saved as a draft, is
  recognised before the original-envelope resolution by `HeaderMap::read_receipt_recipients`: a top-level
  `multipart/report` whose `report-type` is `disposition-notification` or
  `global-disposition-notification`. It is submitted with the null reverse
  path (`MAIL FROM:<>`, RFC 8098 section 3), so a receipt never bounces to
  someone who did not ask for mail, and RCPT TO from its own To/Cc/Bcc, one
  per mailbox, first spelling kept; From and Sender are not consulted. More
  than one `report-type`, a `report-type` in encoded-word form, a second
  Content-Type field, a malformed header
  line, or recipients that do not parse or name nobody are
  `Request(Malformed)` before SMTP. The encoded-word check reads the
  resolved value, so a quoted-pair, RFC 2231 sections or an extended value
  cannot hide the word. JMAP's raw lane applies the same rule.
  A relay refusing the null path fails the
  send like any MAIL FROM refusal and is never retried with the account's
  address.
- Receipt id rule: the `SendReceipt::id` of `send_message`, `send_raw_message`
  and `draft_send` is `SubmissionRef::Message` of the APPENDUID-derived id from
  the Sent APPEND when UIDPLUS yields one, else `SubmissionRef::Correlation` of
  `imapmsgid1:<id>` when the submitted bytes carry that structural
  `Message-ID` or a lone bare dot-atom ID, else `imaplocal1:<fresh>`, a local
  token unique to the send
  that matches no message (a raw send without an id, which is never given
  one, or a DKIM-signed draft without one). Neither names an addressable IMAP
  object or is an `ObjectId`, and a relay may still add or replace the id. `Ok` means SMTP accepted
  the submission; nothing after it turns into `Err`. All three sends take a
  per-call `save_to_sent`; `None` falls back to the configured default.
- Sent-APPEND contract: after a committed send, a Sent APPEND failure is
  non-fatal (SMTP is never re-driven) and is reported in `SendReceipt::sent_copy`
  (`append_to_sent_or_fallback`): `Filed { id }` on a tagged OK (`id: None`
  without APPENDUID), `NotRequested` for `save_to_sent = false`,
  `NotFiled { NoSentFolder | NoConnection | AppendFailed }`, or `Uncertain` when
  the APPEND error's `Application::from_leaf` is `Uncertain` (the copy may have
  been stored, so appending again may duplicate it). The Sent-leg detail is a
  `Warning`, not an `AccountError`: an error stamped `Send` on a success value
  would advise re-sending.
- `draft_send` and `draft_discard` require the handle's folder to have the
  Drafts role, using the registry's existing SPECIAL-USE/name classification
  (including shared folders) or resolved Drafts folder. Other handles receive
  `Request(Malformed)` before body fetch, submission or deletion. The Draft flag
  alone outside a recognized Drafts folder is not sufficient. An enterprise
  Outlook user expects draft actions to address Drafts, never to send and delete
  an ordinary message accidentally passed as a draft handle.
- `draft_send` is "fetch + send + discard": a one-shot raw `BODY[]` fetch
  (bounded by `DRAFT_FETCH_BUDGET` 64 MiB, through `FetchLimit`) recovers the
  verbatim octets, the headers build the envelope, `Bcc:` is folded into RCPT but
  stripped from the body. A failed post-send discard is not fatal: it rides
  `SendReceipt::draft_discard` as the handle plus the discard's own error,
  built exactly as `draft_discard` builds it (`AccountOperation::DraftDiscard`,
  `folder_progress_error`, so a MarkedDeleted step survives a failed EXPUNGE),
  so the failure is attributed to the cleanup, not the send; its recovery class
  follows the actual error, and the follow-up is `draft_discard`, never a
  re-driven send. The draft is discarded even when the Sent copy was not filed:
  a submitted message left in Drafts invites a duplicate send from any client.
  The discard deliberately does not read `pim_methods.draft_discard` (true on
  every server anyway): on a server without UIDPLUS it runs the same guarded
  plain-EXPUNGE fallback as every removal, so it never knowingly expunges
  another `\Deleted` message, and skipping it would leave the sent message live
  in Drafts.

  Drafts discovery, selection and retrieval are submission preflight.
  Failures keep the underlying read classification and report `Unsent`
  for `DraftSend`. An enterprise Outlook user expects an interrupted draft
  read to allow a transport retry of the same send.

  A successful FETCH with no row for the requested UID returns
  `NotFound(Message)` scoped to the submitted draft ID. When a row names the
  UID but the merged response lacks the complete body, IMAP returns
  `Protocol(MissingField)`. Both errors report `DraftSend` with `Unsent`
  evidence. An enterprise Outlook user expects to distinguish a vanished
  draft from a provider response that prevented the send.
- `draft_send` finalizes `Date` and `Message-ID` (`finalize_draft`): before
  submission every `Date` field (folds included; `Resent-Date` and `X-Date`
  kept) is dropped. One field carrying the caller's origination instant or the
  submission second goes first. A draft with a structural `Message-ID` keeps
  it as written; a lone bare one that is `dot-atom-text@dot-atom-text`
  (`HeaderMap::bare_message_id`) is wrapped in angle brackets and kept, since
  a reader may have recorded it; otherwise every `Message-ID` field is
  replaced by one generated from the single From mailbox's domain, else the
  configured default, placed second. An Outlook user expects a sent message
  to have one identity, shared by the recipients' copies, the Sent copy and
  the receipt's `imapmsgid1:` token, so replies thread to it; an id left to
  the relay is one the account never learns. The SMTP body and the Sent copy
  derive from those bytes. Finalization leaves a draft carrying
  `DKIM-Signature` verbatim, keeping its own `Date` and `Message-ID` (or
  their absence, which a signature can cover), because rewriting it would
  break the signature. The SMTP copy of every draft and raw send still has
  its `Bcc` and `Resent-Bcc` stripped, even when a DKIM signature's `h=`
  covers them, which breaks that signature; every `DKIM-Signature` whose
  `z=` tag copies a `Bcc` or `Resent-Bcc` field, or a `DKIM-Signature` or
  `ARC-Message-Signature` (which can carry its own copy), is dropped from the
  SMTP copy too, since it would disclose the same addresses. An ARC chain is
  dropped whole when any `ARC-Message-Signature` copies one of those in `z=`
  or signs in `h=` a field the strip removed: a broken chain evaluates
  `cv=fail` (RFC 8617), worse than none, where a broken DKIM signature counts
  as no signature. Other signatures are kept byte for byte. An enterprise
  Outlook user expects blind recipients to stay blind on every message; a
  failing signature counts as none at verifiers, while every alternative
  (sending the field, a separate intact copy for the blind recipients, or
  refusing the send) discloses them or stops a message the user wrote over
  a signer defect they cannot see. The Sent copy keeps all of it. A
  header block that opens with a continuation line, a malformed header line
  (which the rewrite could otherwise drop as a `Date` or `Message-ID` field
  and so hide from submission's own refusal), or a `Message-ID` field holding
  invalid UTF-8, is `Request(Malformed)`. `send_raw_message`
  never restamps: caller-supplied raw bytes are sent as given, less the
  `Bcc` stripping above, and APPENDed to Sent verbatim.
- Sent-copy Bcc retention: the SMTP body strips `Bcc:` but the Sent APPEND
  retains it. `send_message` uses the assembler's `sent_copy` variant (Bcc-bearing,
  only when the request has a Bcc); `draft_send` APPENDs the saved-draft octets,
  which already carry `Bcc:`.

`bifrost-imap` depends on `bifrost-smtp` (feature `tokio`; `account-error` is a
default feature). SMTP has no path back to IMAP, so this is acyclic.

With `ImapAccountConfig::with_manage_sieve(ManageSieveConfig)`, IMAP advertises `filter_rule_shape: Scripts` and all five filter flags true; `crate::sieve` speaks ManageSieve over implicit TLS / STARTTLS / plaintext, reuses the account credentials with shared SASL SCRAM (both hashes and channel
binding), PLAIN, XOAUTH2 or OAUTHBEARER, and maps scripts to `FilterScript { language: Sieve }`. Without it, filter flags stay false and calls return `Unsupported`.
ManageSieve prefers OAUTHBEARER over XOAUTH2 when both are advertised.
It uses the same OAuth field validation and error-continuation handling as IMAP.
ManageSieve frames quoted or literal base64 challenges and quoted client replies.
SCRAM server-final can arrive as a challenge or in `OK (SASL string)` success
data (quoted or literal; a `SASL` code without exactly one string argument is
a parse error); success requires shared verification in both forms.
Every status line (`OK` / `NO` / `BYE`, in `read_response` and in the SASL
loop alike) is read as a whole record by `read_status`: any string in it -
the trailing message or a response-code argument - may be a literal (`{n}`
CRLF, n octets), and the code ends at the `)` that balances its `(`, outside
quoted strings, so nested extension data and quoted parens do not cut it
short. One 64 KiB allowance covers the whole record, lines (CRLF included)
and literals together, each charged before it is read, and an oversized or unparseable literal count is `Error::Parse`;
the per-operation client is dropped on any error, so nothing reads the
stream past a refusal. A single-line record keeps two tolerances (an
unbalanced `(` is message text, an unquoted message is trimmed raw text);
once a literal has been read, malformed structure is refused.
Data responses (`CAPABILITY`, `LISTSCRIPTS`, `GETSCRIPT`) are read the same
way: each record is framed whole - a line ending in a `{n}` marker pulls in
n octets and the next line continues the record - before anything classifies
it, so literal octets are never read as a line or a status, and a literal
script name with its ` ACTIVE` is one entry. Data records get no tolerances:
a data line ending in `}` is a literal marker (a 32-bit count without leading
zeros, preceded by SP or opening the record; `{n+}` is client-only) or a
refusal, tokens are separated by exactly one SP, quoted strings admit only the
`\"` and `\\` escapes, and string bytes are decoded as UTF-8 once. Every bound
is charged before the bytes it covers are read or allocated (a line's first
byte picks its bound: a data record opens with a string, anything else gets
the status line's bound, and a non-status line not opening with a string is
refused): 64 KiB per record
and per literal, 1 MiB and 10,000 records per response, and `GETSCRIPT`
exactly one record whose script literal may reach 16 MiB (a policy bound,
`SCRIPT_BODY_LIMIT`). A capability is a string with an optional string
value; a `LISTSCRIPTS` entry is a non-empty name with an optional `ACTIVE`,
at most one active per response; a `GETSCRIPT` answer is one string, literal
or quoted, possibly empty. Certificate binding
resolution preserves a present but unusable certificate as a hard error.


With `with_carddav(CardDavConfig)` / `with_caldav(CalDavConfig)`, IMAP opens a sibling `bifrost-carddav` / `bifrost-caldav` account at factory open and delegates the contact / calendar PIM primitives to it. Directory lookup and
its `directory_search` / `directory_enumerate` capabilities forward from the
CardDAV contact backend too; lookup is enabled only when CardDAV admitted a
directory gateway, and CardDAV does not support empty-query enumeration.
CalDAV contributes no directory capabilities. Without the config, the matching flags stay false and primitives return `Unsupported`.

Composition is first-class for sync, not just primitives (subs are full `Arc<dyn Account>`s): `build_capabilities` delegates contact/directory and calendar capability projection to `bifrost_types::account_compose::merge_capabilities`; `route_scope` maps a `CursorScope` to `ScopeHandler::{Folder, Delegate}` and the four sync entry points forward to the sub on `Delegate`; discovery fans sub scopes in (sub errors fold to `Warning`). Routing, capability projection and fan-in use the reusable `bifrost_types::account_compose` helpers. `open_carddav`/`open_caldav` are fail-soft (`DavAttach::Degraded`, classified via `RecoveryClass`): a DAV open failure degrades to IMAP-only for the cycle and the next reopen retries, so a DAV outage never takes mail offline. The two run JOINED, not in sequence - each is an independent multi-round-trip discovery against its own endpoint with its own client, so awaiting them in turn made every IMAP open pay both latencies. They may complete in either order; attach decisions are applied in a fixed order. A failed DAV open contributes one classified `SkippedScope` to `OpenedAccount::skipped_scopes` (`ContactCollection` / `CalendarCollection`); discovery does not duplicate it as a prose warning. Successful DAV opens cover every discovered collection and forward any factory-reported skips. Ownership collisions likewise contribute classified skips rather than prose warnings. Each names the LOSING sub-account's collection scope (`ContactCollection` / `CalendarCollection`), never `Cursor(Folder(_))`: when a collection href equals an IMAP mailbox name, that folder scope is the mailbox's own, which does sync, and a consumer would read the mailbox as skipped. A href claimed by both sub-accounts reports once per losing sub-account. The collection URL rides in support-only detail, and the gap classifies as a configuration conflict (`Request(Malformed)`, as Graph classifies an unconfigured shared mailbox), not `Internal`, so the user is pointed at configuration rather than asked to report a bug. A failed NAMESPACE contributes a `SkippedScope` under `ErrorScope::Account`, naming the unknown shared surface rather than the whole account. A failed LIST under one shared-namespace prefix uses `ErrorScope::Namespace { prefix }`. The personal namespace and every other prefix keep syncing, and mail stays online. The account retains open-time skips on every `containers_list` snapshot: an enterprise user must see incomplete enumeration rather than infer that missing shares or collections were deleted.

`ConvenienceShape` declares IMAP starred/replied/forwarded as keyword-shaped. `move_thread`/`delete_thread` override the trait defaults via the cloneable account handle (add-then-remove); delete moves to the Trash role unless already in Trash, where it expunges from that mailbox.

Containers use native mailbox paths as primitive/provenance ids. `containers_list` maps SPECIAL-USE attributes to `FolderRole` (`\Sent`, `\Drafts`, `\Archive`, `\Trash`, `\Junk`, custom `\Inbox`), falling back to name-based INBOX/Sent/Drafts/Archive/Trash/Spam detection on the leaf selected with the LIST hierarchy delimiter. `folder_registry::leaf_name` is the single owner of that split, shared with the `draft_create` Drafts probe so a `.`-delimited server cannot advertise a draft capability whose APPEND target `role_folder` then fails to resolve; a NIL delimiter is a flat namespace, so the whole name is the leaf. When several folders map to one role, SPECIAL-USE wins over name fallback, and display name, wire octets, and encoding mode break remaining ties deterministically.

`container_from_folder_entry` also projects the shared-namespace metadata: a folder with a `shared_owner` gets `namespace = Shared`, `owner = PrincipalId(owner)`, and `owner_local_id` = the full mailbox path (IMAP has no separate per-owner id space - the path IS the native id in every namespace, so `native_id` stays byte-identical to the `CursorScope::Folder` string discovery emits). `rights` projects the MYRIGHTS set `discover_shared_folders` captured at open (`rights_from_myrights`, RFC 4314 Section 4: `l`+`r` -> read, `i` -> add, `t` -> remove, `s` -> seen, `w` -> keywords, `k`/`c` -> create child, `x`/`d` -> rename+delete, `p` -> submit). The rights set is now RETAINED on `FolderEntry`, not just used as the discovery read-gate - without it a read-only share is indistinguishable from a writable one downstream. `None` means unreported (a personal folder we never probed, or a server without ACL), which is distinct from an explicit empty rights set. A LIST/IDLE `MailboxInfo` carries neither owner nor rights, so `apply_mailbox_event` takes the owner from the retained NAMESPACE roots (foreign root -> that owner, personal root -> none) and inherits the superseded entry's owner only when the roots say nothing; that is what brings a shared folder deleted and created again back shared rather than personal. Rights carry only from the rename source (the same mailbox under a new name); a create, or a rename whose source is unknown, starts with rights unreported, because MYRIGHTS was observed for a different mailbox.

### Shared account decisions

An operation whose folder is deleted mid-command keeps the server's outcome and
transmission evidence; local removal alone does not prove that an acknowledged
write failed or that an in-flight write committed. Enterprise users expect the
actual mutation outcome, without the recreated folder inheriting its predecessor's
concurrency guards or cache invalidations. A later permission denial retains the
original shared owner and quarantines that folder rather than disabling the
account. This is local incarnation isolation: reused UIDVALIDITY remains
indistinguishable on the wire.

Object/thread ids and part handles share the byte-counted field parser and
legacy-literal versus current wire-identity folder decoder in `envelope.rs`.
Their positive integer text fields share the nonzero decoder. Wire operand
admission, compact-set observation filtering, cache generation checks and the
poller's assertion of already-decoded values retain their distinct failure
policies. Importance reads and writes share one keyword constant in `mail_actions.rs`.
Both hydration lanes use `merge_requested_fetches` to filter and merge replies
for requested UIDs; later mutable fields win and immutable data fills gaps.
Typed `Message::memberships` carries the inventory vocabulary: the exact
`Folder` identity and, for a discovered shared folder, its `Owner` annotation.
Opening a shared message must preserve the mailbox view inventory assigned it.

### Hydration accounting (`get.rs`)

`get_stream` and the bulk mutation streams retain at most `TARGET_BUFFER_ITEMS` (256, in `account/mod.rs`) decoded target ids at once. A full window flushes immediately and a partial window flushes when input closes; 256 is two `BATCH_ITEMS` pages, small enough that a caller streaming millions of ids never materializes them all and large enough that a per-folder UID command still covers a useful range rather than degenerating into one command per id. Each window is grouped into per-folder UID commands, with folders visited by display name and wire identity within that window.

Output ordering is therefore input-window order, then folder display-name order with wire identity breaking ties within a window; FETCH response order within a folder remains server-driven. This is weaker than the previous guarantee, which drained the whole input before visiting folders lexically, so ids for one folder could previously never be split across batches. bifrost-sync tolerates the weaker contract because it keys results by `ObjectId` rather than by arrival position, and `BatchOutcome` carries its own builder push-order index (`reference/error-model.md`); nothing downstream may start depending on cross-window ordering. Every requested id is still answered exactly once. Command response bodies retain their separate byte budgets.

- Ids whose UIDVALIDITY no longer matches the selected mailbox are `Failed(SyncState(CursorInvalid))` with `Engine(RestartScope(Folder))` recovery and are published *before* the hydration FETCH is issued. They are known truth already; buffering them behind a fallible command would relabel them uncertain whenever that command fails. The per-folder error path in turn only downgrades ids that still lack a published outcome (`run_folder_get` prunes the caller's unresolved set as it publishes), so a FETCH failure after the stale batch cannot put one id in two lanes.
- Wire selection and conversion kind are chosen together by one projection
  plan. Unknown projections fail each item as Unsupported before any folder
  checkout; MIME projections whose
  replies omit the requested body fail with Protocol MissingField, rather than
  inventing an empty message. Explicit empty body bytes are valid.
- A requested UID the server never returns is `Failed(NotFound(Message))` rather than being silently dropped - when every row in the reply named a UID. A FETCH row without a UID may be another message's unsolicited flag update or a requested message's answer with its mandatory UID left out (RFC 9051 Section 6.4.9), and nothing on the wire tells the two apart, so beside one an unanswered UID is not absence on its own. `merge_requested_fetches` reports the UID-less row (`RequestedRows::unattributed`), and `get::still_present` settles the unanswered UIDs with one `UID SEARCH UID <set>` on the same selection: a UID the complete answer omits is `NotFound(Message)`, a UID it lists is `Failed(Protocol(MissingField))` ("no attributable row"), and a failed probe leaves only those targets `Uncertain` while the rows the FETCH did answer keep their verdicts. An enterprise user expects a vanished message to show as gone and a live one never to: the probe is the only evidence that serves both. The probe reads its answer through `SearchResult::into_membership`, so an answer carrying an ESEARCH result option the decoder does not model is refused (see "SEARCH membership"). The search consumer refuses an ESEARCH that reports matches (COUNT, MIN or MAX) without an ALL set, or whose COUNT, MIN or MAX disagrees with its ALL set, rather than reading it as an empty membership, along with a repeated ESEARCH result option or two solicited SEARCH/ESEARCH answers, in any format, naming different sets once expanded (agreeing repeats are still dropped as surplus); and the SEARCH/SORT decoder fails a line carrying anything after its numbers other than the `(MODSEQ n)` suffix and spaces, which it once skipped, truncating the list. A failed probe is classified with folder scope in every lane, so a refusal such as `NO [NONEXISTENT]` cannot read as the message gone.
- The valid (non-stale) ids of a folder become a `TargetBatch`, so the FETCH operand and the set the loop attributes results to are the same object. Its typed identities all reach the operand. Stale-epoch failures are published before the FETCH, preserving known per-item truth if that command fails.
- FETCH responses are merged per UID before conversion. A server may follow the solicited response with unsolicited FLAGS-only FETCHes for the same UID; the merge adopts later Gmail labels (mutable state, so the fresher report wins), folds `FLAGS` and `MODSEQ` as a pair, because the folded MODSEQ is the guard a caller passes back to `UID STORE (UNCHANGEDSINCE)` for those flags and must never be newer than them (a later pair wins unless the held pair has the higher MODSEQ; a FLAGS-only row keeps the held MODSEQ only when the held row had FLAGS, else clears it; a MODSEQ-only row never moves a guard beside held FLAGS), and fills gaps in every other item (preview, EMAILID / THREADID, the Gmail message and thread ids, body and BINARY sections, per-section `BINARY.SIZE`), but never blanks a data item or body section the earlier response carried, so a trailing partial response cannot turn a complete hydration into an empty one. `FetchResponse::merge` owns this fold; `merge_requested_fetches` delegates to it for the batch lane, `message::hydrate_decoded` and the retained inventory walk, folding the FETCH's responses into exactly one per REQUESTED UID and dropping unsolicited FETCHes for UIDs nobody asked about (whose presence it reports as `outside`, which the two hydration callers turn into a scope wake; with a finite UID operand the buffered FETCH already declined such rows to evidence when read, see "Scope wakes from data commands") and responses without a UID (whose presence it reports, above), so a split or FLAGS-only-follow-up response can no longer hydrate as a duplicate, possibly bodiless, message.
- `message::message_hydrate` picks its answer by the canonical id rather than by position, and a UID the tagged OK never answered for (its UIDVALIDITY already matched, so the UID is a live name in this epoch) is `NotFound(Message)` with `Acknowledged` evidence - the message was expunged between the caller learning the id and the FETCH - not the caller's malformed request. Beside a UID-less row the same membership probe decides first; a probed member that still exists fails the whole `hydrate_decoded` call (single-message and thread hydration alike) with `Protocol(MissingField)`, since neither result has a lane for one unhydratable member and omitting it would report a live message as expunged.
- `Projection::Preview` and `Projection::TextOnly` both ask for `BODY.PEEK[]` (whole message, not the TEXT section) - preview bounded to a prefix, text-only unbounded. `BODY[TEXT]` is never requested by either: the hydrated value is raw MIME the consumer parses, and the TEXT section of a multipart message is boundaries and base64 with no headers to decode them by. `get.rs` and `message.rs` use the same 64 KiB preview floor (`hydration::PREVIEW_FETCH_BYTES`), raised to the caller's limit when that is larger.
- A projection that asks for a body section runs through `uid_fetch_limited` under `HYDRATION_FETCH_BUDGET` (256 MiB per batch); metadata and flag projections keep the unbudgeted `uid_fetch`, being bounded by their own response shape. The budget is a guard against a corrupt or adversarial server, not a per-message limit: crossing the retained-object estimate surfaces as `ResultLimit::Fetch` after the tagged completion. A literal declaration above the remaining budget instead fails before payload accumulation with `ResultLimit::FetchLiteral` and retires the connection.
- PIM `Preview`, `Full` and `FullWithBlobs` require the requested body
  bytes after FETCH rows are merged. Omitted or NIL payloads fail the message
  or thread call with folder-scoped `Protocol(MissingField)`. A thread fails
  if any returned member lacks its requested body. An enterprise user opening
  mail expects an error when content could not be fetched, since an empty
  body and attachment list would look like the original message. Explicit
  empty payloads are accepted. PIM `Headers` requests no body, and missing
  FLAGS remain tolerated for PIM reads.
- Full and preview hydration parse the fetched RFC 5322 source through
  `bifrost-mime`. Full exposes text and HTML plus attachment metadata;
  `FullWithBlobs` carries decoded attachment bytes inline because IMAP has no
  redeemable per-part handle. Preview fetches a whole-message prefix (at least
  64 KiB, or the requested limit when larger) rather than `BODY[TEXT]`, so
  multipart framing is not shown as prose - in `message.rs` and `get.rs` alike.
  RFC 2047 and RFC 2231 decoding now
  lives in `bifrost-mime`, shared with this parser.

### Blob openers

`AccountCapabilities::blob_range` is `BlobRangeSupport::No` and `open_blob` / `open_blob_range` return `Unsupported`. IMAP can fetch a `BODY[]` section by range, but nothing in inventory or hydration mints a `BlobHandle` for a MIME part, so there is no handle a caller could hand back to an opener. `blob.rs` therefore serves only `open_raw_rfc822`, which streams the whole message as consecutive `BODY.PEEK[]<offset.RAW_CHUNK>` ranges (`RawReadMode::Chunked`; 4 MiB) on one checkout of the selected folder, each through the bounded streaming lane (`uid_fetch_stream_budgeted`). Against a compliant server each response carries at most one range, and each range is one `Bytes` batch emitted as soon as its response is parsed; the output channel holds two batches, so with one range in flight the read holds at most three ranges while its consumer lags. Rules a consumer relies on:

- A range answer must name the UID, the empty section, the exact requested origin, a non-NIL value and at most the requested octets; anything else is `ProviderFailure::Protocol`, except that an answer whose literal also crosses the command's framing allowance is refused at its marker as `ResultLimit::Fetch`. A shorter range ends the read after its tagged OK; an empty range past the first is the end, not a batch; a zero-octet first range is a delivered empty message (one empty batch).
- The offset advances only on tagged OK. A failure after a published range terminates the stream, never `Done`, so a prefix never reads as a message. A tagged OK with no response for the UID, on any range, means the message was expunged: `NotFound(Message)` keyed by the submitted id. If the command also carried a FETCH row without a UID, the hydration lanes' membership probe decides instead: listed is `ProviderFailure::Missing`, omitted is expunged, a failed probe is its own error. A user opening a message deleted elsewhere sees it gone, not a truncated download.
- A server that ignores the range answers `BODY[]` without an origin on the first command. A reply longer than the range cannot be a slice and is accepted as the message. A reply no longer than the range might be a prefix cut without saying so: it is dropped unpublished and the message is re-read with one unranged `BODY.PEEK[]` (a silently truncated download is worse than one buffered read). An originless reply after the first range, or an originless reply beside an exact-origin one, is a protocol violation.
- `RAW_FETCH_BUDGET` (256 MiB) bounds accepted octets across ranges. The first command's framing allowance is the whole budget (so the whole-body answer above can be framed, and a hostile peer gets today's single-literal bound); later commands get two ranges, capped by the body octets the read has not yet been sent (every body literal of every command, repeats and other UIDs included, is charged against the budget), so identical repeats cannot multiply the read's wire cost. At exactly the budget a one-octet probe (`<offset.1>`, allowance 1) tells an exact-size message (empty answer) from an over-budget one (`ResultLimit::Fetch`; the probe octet is never published).
- Within one command, responses for other UIDs are ignored, a body-less fragment for the UID beside the body is fine, an identical repeat at the same origin is dropped, and a conflicting repeat, a NIL body, or the UID answered with no body is `ProviderFailure::Protocol`.
- The output slot is reserved before each command is issued, so a slow consumer delays the next range rather than stalling an in-flight command under its timeout. Each command has the ordinary command timeout; the whole read has none, since a large download over a slow link should finish.

The poller's `fetch_raw` returns one assembled `Bytes`, so it reads with one unranged command (`RawReadMode::Whole`) through the same selection and identity checks. The wire parser charges all literals in each FETCH response against the command's allowance before decoding, so an over-allowance response is rejected before the literal is materialized. The command future stays authoritative for the wire outcome, as in inventory / CONDSTORE. Decoded attachment bytes nevertheless reach `FullWithBlobs` inline; that is not a resumable blob lane. Building the real capability is filed as imap-G1 and is being built in stages.

**imap-G1 stage 1 (`account/parts.rs`) - foundation, deliberately unwired.**
Two pieces exist and are exercised by tests, but nothing in the blob lane calls
them (the module's separate attachment visitor serves attachment search, see
above): no projection mints a handle, `blob_range` stays `BlobRangeSupport::No`, and the
openers stay `Unsupported`. Flipping the capability before a projection mints
handles would advertise a byte path the crate cannot serve, which is the
defect shape this crate has already paid for once.

- `walk_bodystructure` flattens a parsed `BodyStructure` into the
  individually fetchable parts, each carrying the IMAP part path, lowercased
  media type/subtype, a `PartEncoding`, the server-reported encoded octet
  size, and the identity the server gave (content-id verbatim,
  content-location, filename). Numbering follows RFC 3501 Section 6.4.5 per
  *message context*, not per node: a single-part message is part `1`; a
  `multipart/*` container has no number of its own and is not emitted, its
  path being only a prefix of its children's; and a `message/rfc822` part is
  emitted at its own path AND opens a fresh context, so its inner multipart
  numbers `P.1`/`P.2` and its inner *single* part is `P.1`. That last
  composition is the case wrong implementations miss. Tests parse real wire
  BODYSTRUCTURE bytes through the crate's own decoder (widened to
  `pub(crate)` for exactly this) and pin the exact paths for text,
  alternative, mixed-with-attachment, nested multipart, both embedded-message
  shapes, and `multipart/signed`.
- It returns a `PartWalk { parts, truncated }`, not a bare `Vec`, so
  exhaustion cannot be silent: a caller building a projection that claims to
  enumerate a message's parts can tell a depth-limited walk from a complete
  one. `MAX_PART_DEPTH` is 64 and is counted exactly as the BODYSTRUCTURE
  parser counts its own `MAX_BODY_NESTING_DEPTH` (one level per `multipart/*`
  container and per `message/rfc822`, bound applied as `depth > MAX`), so for
  anything that came off the wire the PARSER refuses over-deep input before
  the traversal ever sees it and `truncated` is unreachable in production;
  only a hand-built structure can reach the bound. The parity is pinned
  behaviourally by two tests - a 64-deep `message/rfc822` chain walks complete,
  a 65-deep one is rejected by the parser - rather than by naming the parser's
  private constant, so either side drifting fails a test.
- `PartEncoding` carries this crate's `TransferEncoding` classification AND
  the server's own token. An encoding the crate does not model (`x-uuencode`
  and the long `x-` tail) classifies as `Unknown`, and the token is the only
  remaining description of how those octets are encoded; folding it away
  would leave a later layer unable to tell a consumer either how to decode
  the bytes or what the server claimed. The token is the parser's output, so
  it is ASCII-lowercased (RFC 2045 Section 5.1 makes the token
  case-insensitive) and otherwise untouched. What a consumer-facing surface
  does with an unmodelled token - `bifrost-types`' `BlobEncoding` has no
  unknown variant - is a stage-two decision; stage one owes the information,
  not the policy.
- `encode_part_handle` / `decode_part_handle` are the durable handle format;
  the encoder emits the current version and the decoder also accepts the
  legacy versions the folder-identity encoding paragraph names:
  `imappart<version>:<folder-len>:<folder>:<uidvalidity>:<uid>:<path>:<encoding>:<token-len>:<token>`.
  The version rides in the prefix token so an unknown version is refused as a
  *version* rather than falling through to "not a handle", and it is never
  reinterpreted under this version's field rules. v1 (which lacked the token
  field) is refused outright rather than upgraded with a default: nothing has
  ever minted a v1 handle, since the module is unwired and `blob_range` still
  reports `No`, so a migration path would exist only for handles that cannot
  exist. The folder is length-prefixed rather than escaped (mailbox names may
  contain `:`), the encoding token is length-prefixed for the same reason (it
  arrives as a quoted string and can contain `:`), UIDs and path components
  are `nz-number`-checked, and the classification is a closed token set -
  `TransferEncoding::from_token`'s tolerant `Unknown` fallback is deliberately
  NOT used on decode, since it would launder a corrupted field into "hand back
  undecoded octets". Decode also cross-checks the two encoding fields, but
  only in the direction that cannot misfire: a modelled classification must
  agree with `from_token` of the original token (catching `base64` paired with
  a token of `b64`), while an `unknown` classification accepts any token, so a
  handle minted by a build that models more encodings than this one is not
  refused. Handle decoding has no live selection context. A per-part opener
  must apply `admits_earlier_handle` at redemption, as message hydration and
  raw reads do for caller-held UIDs.

Stage 2 wires it: a hydration/inventory projection that attaches handles, the
`open_blob` / `open_blob_range` implementations over `BODY.PEEK[<path>]` with
`<origin.count>` partials, and only then the capability flip.

### Bandwidth metering

Every leg of an account (bootstrap and pool sessions, ManageSieve, SMTP
submission, composed DAV) admits against ONE `BandwidthBudget` from ONE
`BandwidthRegistry` (`bifrost-net-core`), resolved before bootstrap:

- `ImapAccountFactory::with_bandwidth_registry(r)`: `r`. If DAV is configured
  and no `with_net` was given, the DAV legs ride a default-configured transport
  the factory builds once on `r` (`Net::with_bandwidth_registry`) and reuses for
  every later open, so reopens keep its HTTP pool and host governor.
- `with_net(net)` alone (`dav` feature): that Net's registry, for every leg.
- both: with DAV configured they must be the same `Arc`; a mismatch fails the
  open as an internal invariant before any session is admitted, because
  silently splitting the account budget between IMAP and DAV is the worse
  outcome. A mail-only open uses the registry.
- neither: `BandwidthRegistry::shared()`, the registry `Net::shared_default()`
  is built on, which is then also the DAV transport. Sharing therefore holds by
  default, with or without the `dav` feature.

The engine and the account's other factories must be given the same registry:
the factory can only enforce agreement between its own two inputs.
`Account::set_bandwidth_cap` retunes this budget directly; there is no cap
atomic, sentinel, connection-local token bucket or submission-only budget.
`None` is unlimited; finite account caps use positive `BandwidthCap` values.
The shared budget receives the extracted rate.

The bootstrap connection, every pool dial and redial, ManageSieve and SMTP
submission all receive clones of that handle. `WireReader` performs admission
above TLS and COMPRESS. Each read offers at most its grant, including bounded
inflation output; each write reserves before offering a bounded plaintext
slice. Inflation drains retained decoded output even when compressed input is
empty, so a small grant cannot strand already received bytes. There is at most
one outstanding reservation per direction on a connection. Short success
finishes with the actual byte count and refunds only a current tail. Error or cancellation after offer retains the full charge.
The first grant of a withdrawable command is taken by
`WireReader::admit_first_write`, sized for the command's first nonempty
chunk: it waits for the grant (racing the caller's withdrawal), offers it,
then commits the command, and leaves the offered grant for the very next
write. A withdrawal that wins the commit finishes the grant with zero bytes,
so only a current tail is refunded, as for any short write. Every later slice
waits on the budget past the commit, where a departing caller reads
`InFlight` (see "Connection state machine").
STARTTLS and COMPRESS rebuild the reader with cloned metering state, preserving
the budget and observation sink. The underlying socket progress counter remains
below TLS and COMPRESS for transmission evidence, independently of admission.

Account stream batches report inbound IMAP protocol octets measured by the
connection reader after TLS and COMPRESS decoding. Each operation snapshots the
counter after checkout and advances it when it emits a batch, so bytes read
since the preceding batch are reported once. Inventory, changes, hydration,
mutations and raw-message chunks use this delta; local validation failures
with no wire read carry zero. An operation that emits no batch has no batch
field in which to report its reads. The delta relies on exclusive data
checkouts: a `PoolMember` is removed from the idle list until its `PooledConn`
drops, and IDLE workers dial separate connections. Concurrent account streams
therefore sample different connection counters. A cancelled command the
driver had committed marks its connection abandoned, preventing reuse by
another checkout (one withdrawn before its commit, including during its first
bandwidth wait, wrote nothing). The shared
counter is not a per-command attribution API for arbitrary concurrent users of
one `ImapConnection`. Read-ahead can put several responses into one batch's byte
count, and trailing reads after the last emitted batch have no batch field;
these figures are batch observations, not complete command or TCP/TLS totals.

An IDLE read pre-spends a slot before waiting on the peer; it holds no budget
lock or exclusive turn. Bootstrap gives greeting and initial CAPABILITY separate absolute deadlines
and cumulative peer-wait allowances. STARTTLS, its TLS handshake and its
mandatory CAPABILITY refresh share a combined three-phase budget. Admitted
I/O spends the peer allowance, admission does not, and individual reads cannot
reset it. The upgrade allowance survives the stream swap and charges cancelled
pending I/O. Enterprise users expect each setup phase to have time to complete
without allowing a stalled server to hold a connection indefinitely.
ManageSieve places a cumulative peer-read allowance below `MeteredStream`,
covering one whole line or literal while excluding admission waits. Explicit
command deadlines still bound the whole operation, including admission.
Time arithmetic uses the Tokio clock. The smoothing bound and
outstanding-allowance rules are in `reference/net.md`.

At the COMPRESS boundary, the final read reservation stays outstanding until
the tagged OK identifies the plaintext prefix. A coalesced compressed suffix
is excluded from completion and byte observation, then handed to the inflater.
Its decoded plaintext pays admission when read above COMPRESS. Short completion
still follows the shared budget's tail-only refund rule; no second inbound
reservation is issued while the deferred one remains outstanding.

`ImapAccountConfig` carries an optional process `BandwidthMeter` or generic
`MeterSink`. The factory creates the account-tagged `MeterSinkHandle` for the
initial connection, pool dials, submission and ManageSieve. IMAP records successful admitted
plaintext reads and writes. ManageSieve wraps each sequential read/write
operation in `MeteredStream`, charging the account budget above TLS, including
its plaintext greeting and STARTTLS exchange. Successful completions report
actual bytes through the same account sink.

Composed CardDAV and CalDAV attach through the factory's selected Net before
discovery. Opens and reopens clone that Net; they never construct a new HTTP
transport per open. The reqwest connection pool, per-host rate-limit governor
and budget registry stay shared across accounts and incarnations.

Composition is the default `dav` feature, which alone brings `bifrost-net`,
`bifrost-caldav` and `bifrost-carddav` (and so reqwest, hyper and h2) into
the graph. Without it the config has no `carddav`/`caldav` fields, the factory
has no `with_net`, the composed sub-accounts are always absent, and the crate
compiles no HTTP stack; `scripts/check_http_free.py` enforces that and the
`no-default` sweep builds the shape. Credentials, token sources, budgets,
meters and `MeteredStream` come from `bifrost-net-core` in both builds.

Paused-clock, duplex and scripted-HTTP tests pin shared pool admission,
redial credit, a real IDLE session alongside sibling work, bounded reads, short
writes, conservative cancellation, peer timers, Sieve charging, submission/FETCH
admission, account cap wakeups, and repeated account opens sharing scripted DAV
discovery and IMAP FETCH admission through `with_net`. Separate unit tests pin
each row of the registry resolution above, including the default's identity
with `Net::shared_default()` and the reuse of the registry-bound DAV transport.

### Folder lifecycle

`FolderRegistry::apply_mailbox_event` handles delete, rename, and delete-then-recreate: delete/rename drop the in-memory entry; a recreate (fresh UIDVALIDITY at the same name) installs a fresh `FolderEntry` with empty modseq cache and cursor, so a recreated mailbox cannot reuse the prior epoch's state.

A same-name LIST/IDLE re-announcement is the existing mailbox epoch, but its
attributes are live lifecycle state. The registry refreshes them (`\Noselect`,
`\NonExistent`, SPECIAL-USE) so a folder whose access or role changed does not
keep syncing under a stale projection until reopen. The refresh happens IN
PLACE: attributes, delimiter, and the derived `selectable` flag live behind
`FolderEntry::listing` (a `RwLock<FolderListing>`, read through
`selectable()` / `delimiter()` / `attributes()`), and the map keeps the same
`Arc<FolderEntry>`. Copying the state into a replacement entry and swapping
the map would drop every write a task made through an `Arc` it cloned before
the swap - a sync run holds its entry across awaits and commits a cursor and
MODSEQs at the end, so the lost-update window is real, not theoretical.

Mailbox management on a mailbox this account has SELECTed goes through
`PooledConn::deselect_target`: an affinity-free `checkout_any` can hand back a
connection still selected on the RENAME/DELETE target, and RFC 3501 lets a
server reject either for the selected mailbox (RFC 2683 2.2.2 asks the client
to close first). `deselect_target` trusts the member's cached selected mailbox. After every
completed `select_for_sync`, successful or failed, the account refreshes that
cache from the driver's connection snapshot. The driver publishes the retained
mailbox identity directly: tagged NO deselects it, BAD preserves it, and tagged
OK selects the new mailbox even when response validation subsequently fails.
There is no inference from account-layer error variants. UNSELECT is preferred - it keeps the checkout on its
connection. A pre-UNSELECT server falls back to replacing the member, and the
old connection is LOGOUT'd BEFORE the replacement is dialed: dialing first
would temporarily add a physical connection across the handshake, which a
server enforcing a per-user connection limit rejects - precisely on the old
servers that need the fallback.

`deselect_target` also covers the rest of the parked list: every parked member
recorded as selected on the target is taken out and returned unselected (a
session no longer in `Selected` only has its stale record cleared; one still
`Selected` is sent UNSELECT first), or retired (bounded LOGOUT, then joined) when UNSELECT fails for any
reason, before the caller's own member is handled. Retirement is the only
outcome that proves a session has left the target. Members checked out by
other callers are not touched; they are in use, possibly in the target itself.

### Shared / other-user folders (A5c)

Failed NAMESPACE and per-prefix LIST commands preserve their classified discovery
errors in the open result and subsequent container snapshots. Failed NAMESPACE
uses account scope; a failed per-prefix LIST uses `ErrorScope::Namespace` with
that prefix rather than inventing a mailbox identity. A failed NAMESPACE keeps the rediscovery capability
flag true: an enterprise user expects a later reattach to recover missing shares,
and a failed probe is not evidence of a personal-only server. MYRIGHTS remains
advisory because SELECT is authoritative. A successful MYRIGHTS response lacking
lookup or read records a classified folder skip in the open result and retained
container/search snapshots, so sync consumers also receive the omission through
the existing open skip lane. The container retains its shared identity and rights;
it is excluded from cursor discovery. Discovery does not issue SELECT itself.

`factory::open` issues NAMESPACE after the personal LIST and enumerates each non-personal `other`/`shared` prefix via `LIST "" "<prefix>*"` (`discover_shared_folders`, prefix in the PATTERN - RFC 3501 6.3.8 leaves reference/pattern concatenation implementation-defined and a server that ignores the reference answers the reference form with the personal namespace), tagging each with its owning `PrincipalId`. Ownership is one rule, `NamespaceKnowledge::classify` (`folder_registry.rs`), over the NAMESPACE answer the registry retains for its whole life (`FolderRegistry::from_discovery`): exact INBOX is personal; otherwise the most specific advertised root the path lies under by TEXTUAL prefix decides, across personal and foreign roots alike (a foreign root wins a tie), and a path under no advertised root, or any path when NAMESPACE failed or is unsupported, is `Unknown` - never proof of a personal folder, since RFC 2342 lets a server advertise a subset. Membership is textual because an RFC 2342 prefix need not end on a hierarchy boundary (example 5.4: `~` with delimiter `/`, so `~alice/INBOX` belongs to `alice`). An other-user root carries one descriptor for all users, so the principal is read per folder (`mailbox_owner_from_other_user_path`: the segment after the exact prefix, e.g. `#user/alice/INBOX` -> `alice`); a shared root collapses to itself (`mailbox_owner_for`). Empty foreign prefixes (RFC 2342 example 5.2) are excluded from ownership classification and retained in topology as incomplete. Discovery classifies every listed result globally rather than by the LIST that returned it, so with overlapping roots (`Shared/` and `Shared/users/`) the most specific owns a mailbox both list; a result no foreign root claims is dropped; a mailbox listed twice registers once, and an unreported MYRIGHTS probe never hides a reported one. The same classifier gives a personal-LIST entry under a foreign root its owner at open (even when that root's own LIST failed), and gives a name new to the map its owner on `replace_personal` and `apply_mailbox_event`. Under ACL, a prefix's selectable candidates are probed with one pipelined MYRIGHTS batch (`my_rights_batch`) and each parsed set rides out on its entry; a per-folder failure (tagged NO, an uncorrelated answer) leaves that folder's rights unknown, and a batch failure (its one deadline, a disconnect) leaves the whole prefix's rights unknown. Every folder is still registered and SELECT stays authoritative: an enterprise user expects the share listed rather than missing because an advisory probe timed out. Discovery no longer DROPS an unreadable candidate: the personal `LIST "" "*"` may echo the same path (RFC 2342), so dropping it left that echo behind as a bare personal entry and a read-only share presented downstream as a writable personal folder. The read decision moves one layer down to `shared_folder_is_selectable` (pure, `folder_registry.rs`): `\Noselect`/`\NonExistent` or a reported rights set without `l`+`r` clears `FolderEntry::selectable()`, which is exactly the flag `discover_cursor_scopes` filters on, so an unreadable share keeps its owner / `Shared` namespace / rights in `containers_list` and still never becomes a cursor scope. The owner rides on `FolderEntry.shared_owner` (via `FolderRegistry::from_lists`). Shared folders are ordinary `CursorScope::Folder` scopes (no new variant, no `route_typed_scope` change); discovery and inventory also emit `MembershipScope::Owner(owner)` per shared entry - explicitly, because `CursorScope::covers` never equates an owner with a folder.

`discover_topology` binds each selectable folder to its open-time namespace.
The advertised families are `imap-personal`, `imap-other` and `imap-shared`.
Their stable keys contain the decimal delimiter code point plus one
(zero for NIL), a colon and the decoded prefix. Discovery uses the
registry's longest-prefix rule and places exact INBOX in its personal
namespace. The `imap-list` family carries the default and unresolved LIST
bindings.

A successful enumeration certifies that namespace, including an empty
LIST. Failed prefix LISTs, responses outside the requested prefix, failed
MYRIGHTS probes and explicit read denials leave the affected namespace
incomplete with their classified skips. MYRIGHTS probe failures remain
advisory for opening a folder. A server without NAMESPACE uses an
account-local binding for the default LIST. A listed mailbox can bind to
an unambiguous empty foreign prefix with the same LIST delimiter. That
namespace remains incomplete because a separate enumeration is unavailable.
A failed NAMESPACE or a mailbox outside the advertised roots yields an
incomplete fallback binding. RFC 2342 permits advertising a subset of
the namespaces, so omission of a previously recorded IMAP namespace
leaves its scopes unresolved.

Composed discovery keeps the CardDAV and CalDAV `configured` bindings and
their independent authority. A failed configured leg or a legacy ownership
collision reports incomplete evidence for its lane while mail remains
available. An enterprise user expects a confirmed removal to take effect
even when a sibling share or address book cannot be enumerated. The consumer
uses the namespace it recorded when the folder was discovered.

Two registry rules keep the shared tagging (and therefore the owner and the rights) attached to the entry:

- **Overlap precedence** (`shared_overrides_personal`, pure). RFC 2342 leaves `LIST "" "*"` free to include the non-personal namespaces and several servers do, so the same path can arrive from both the personal LIST and its own namespace LIST. `ingest_shared` lets the namespace candidate WIN that overlap when its path actually lies under its non-empty NAMESPACE prefix (discovery now hands it only classified foreign candidates, carrying the winning prefix) - the server's own declaration that the path is not personal. Skipping the overlap (the prior rule) left the folder registered bare: no owner, no `Shared` namespace, and `Container::rights == None` for a folder whose MYRIGHTS had been parsed and then discarded. A candidate NOT under its prefix is still skipped, which is what stops a reference-ignoring server from demoting a real personal INBOX.
- **Hierarchy refresh**. The personal re-LIST refreshes surviving personal entries in place, preserving their cursor and MODSEQ state. Exact-name LIST probes also refresh shared names directly affected by an edit. A shared rename or move with a known hierarchy delimiter also probes descendants below the old and new paths. Results must match the typed hierarchy, even when a mailbox name contains LIST wildcard characters. An absent old name or descendant is removed, while a returned placeholder keeps its row. Pending shared probes survive a failed refresh. Unrelated shares keep their entries and MYRIGHTS because the personal re-LIST may omit them. An enterprise user expects a renamed or deleted share to disappear under its old name as soon as the server confirms its absence.

Revocation quarantines, not escalates. Mailbox command failures in inventory,
changes, hydration, raw reads, polling, PIM primitives and conveniences, search,
container edits, bulk mutations and push use the registry's shared ownership
when classifying permission denials. This applies after SELECT too: access can
be withdrawn before FETCH, SEARCH, STORE, COPY or EXPUNGE. The account's
`folder_error` funnels these failures through `error::shared_folder_error` to
`SyncState(ScopeRevoked)` scoped to `Cursor(Folder(id))`, deriving
`Engine(DisableScope(scope))`. The original access cause, wire response code,
attempt evidence, native code and diagnostic text remain in the error; the
revocation cause is primary. An enterprise Outlook user expects a withdrawn
share to disappear without disabling their own mailbox. Mutation reports the
denied folder's submitted ids as per-item failures and continues to later
folders. Push SELECT and NOTIFY denials exclude that folder and reconfigure.
Connection establishment and connection-level BYE remain account/session
failures, since they do not establish a folder-specific denial.

COPY/MOVE permission failures prefer a known shared source, otherwise a known
shared destination. IMAP does not identify the denied endpoint; this conservative
choice preserves personal mailbox access. Once fallback COPY has committed,
a subsequent STORE/EXPUNGE failure belongs to the source. Personal-only
permission loss stays account-level terminal `NoPermission`. Guarded STORE
access refusals are classified before the completed result is flattened into
per-UID concurrency outcomes. Its result type retains status, response code and
the server's response text. ACL rights are advisory (gate
discovery only); `NO [ACL]` stays authoritative per-mutation.

Fallback MOVE's partial-commit diagnostics retain source and destination folder
targets plus at most 256 destination message targets from COPYUID, across all
ranges, including reversed ranges. The target set remains explicitly incomplete
(`StepTargets::at_least`); a broad server-supplied range cannot force numeric-span
allocation or iteration. The committed copy and replay protection remain present
when message-level diagnostic detail is truncated.

## Error model

Account translations carry one `PrimaryCause`; kind, scoped recovery and
throttle metadata derive from it. Mailbox-scoped response codes carry a typed
cursor scope. If selected state is lost without a known mailbox identity,
classification requests account rediscovery via `CapabilityChanged` instead
of fabricating a folder target. An enterprise user expects lost selected state
to recover without quarantining another folder. See `reference/error-model.md`.

`Error` is `pub(crate)` and `#[non_exhaustive]`. Its categories are `ServerStatus`,
`Transport`, `Bye`, `LocalRefusal`, `Provider`, `Internal` and `ResultLimit`, plus
OAuth, incomplete-MOVE and unsent-operation wrappers. Payload kinds own their
diagnostics and equality; I/O equality compares `io::ErrorKind`, and OAuth equality compares the
retained classified error by pointer identity. Transport evidence uses `Option<TransmissionState>` directly. The account boundary converts protocol errors into `bifrost_types::AccountError` via `error::into_account_error(error, ctx)`; consumers never see the crate-internal taxonomy.

`ImapErrorContext` carries the calling `AccountOperation` (required), optional `ErrorScope`, `Provider`, explicit `transmission_state`, and `idempotency_override`. Mail-action modules thread the calling operation through `error::op_err`, `error::folder_err` and `error::folder_preflight_err`, stamping `ImapErrorContext::operation(<op>)` at classification; multi-call helpers (`copy_messages`, `delete_messages`, `set_flag`, `hydrate_decoded`, `refresh_folders`, `folder_from_scope`) take an explicit `op: AccountOperation`. This lets recovery distinguish `Reconcile` from `Retry::SameRequest` for non-idempotent ops like `AddToContainer` and `DraftCreate`.

`Error::response_code()` returns the structured `ResponseCode` from `[CODE ...]` brackets (first only); recovery consumes those via the typed `ImapResponseCode` wire variants.

`ProviderFailure::Protocol` is for the SERVER violating the wire contract. `is_connection_fatal` treats it as fatal: continuation consumers use it to decide whether cancellation is safe, and the driver's retirement applies it to any exchange that may have touched the wire, alongside typed framing and the explicit unusable-session signals above. It maps to `Protocol(ContractViolation)`, deriving `ProviderContractViolation`. `ProviderFailure::Missing` is its narrower case where the evidence is an OMISSION: the server completed a command without a response or field the protocol makes mandatory (a tagged OK without the untagged CAPABILITY / STATUS / QUOTA / QUOTAROOT / ACL / LISTRIGHTS / MYRIGHTS / METADATA / ID / NAMESPACE / SEARCH / ESEARCH it owes, a LOGOUT that succeeded without its BYE, SELECT/EXAMINE without FLAGS, EXISTS, or the revision's LIST/RECENT, a SELECT without UIDVALIDITY, a STATUS reply without the requested APPENDLIMIT, a tagged OK where a `+` continuation was owed). It shares `Protocol`'s display text and `ProviderContractViolation` recovery and differs in the account kind, `Protocol(MissingField)`, so diagnostics can tell "the server left something out" from "the server sent something wrong". It is NOT connection-fatal and is deliberately absent from `is_connection_fatal`: every producer raises it only once the exchange has completed (from a consumer's `finalize` on the command's own tagged OK, or from the account layer after the command returned), so the framing is intact and the next byte begins a fresh response. A producer that could raise it while the exchange is still open must use `Protocol` instead. The completion-time consumer failures are still real `Error`s in `Finalized::output`, so the driver makes the fatality decision before publishing. LOGOUT reads the tagged status first: RFC 3501 Section 6.1.3 owes the BYE only ahead of a tagged OK, so a tagged NO/BAD is the server's refusal and the answer, and a missing BYE is an omission only on a LOGOUT that succeeded.

Failures on the client side of the wire map to `Internal(_)` (`reference/error-model.md` owns its recovery: terminal `InternalFailure`, except `InFlight` on a non-idempotent operation, which reconciles), never to a provider fault. `Error::Internal { kind: Invariant(_), mid_exchange: None }` is a local invariant violation raised where the command framing is intact (before the first byte, or after the tagged completion), so it is not connection-fatal; it maps to `Internal(InvariantViolated)`. `Error::Internal { kind: Invariant(message), mid_exchange: Some(state) }` is a local invariant failure raised after bytes of the same exchange are on the wire: the SCRAM server signature missing from client state, the STARTTLS and COMPRESS refusals after the server's tagged OK (the stream is already swapped out), the post-STARTTLS CAPABILITY downcast, a literal continuation refused outside a pipeline, and the BYE digest without a status response. It also maps to `Internal(InvariantViolated)`, but the driver's view of the exchange can no longer be trusted, so it is connection-fatal, and its attempt state is REQUIRED (`Error::internal_mid_exchange(message, state)`), because some of the exchange was sent by construction and a missing state would read as `Unsent`. `InternalFailure::Runtime` is a local facility failing at runtime (the system entropy source for a SCRAM nonce): neither the server's fault nor the caller's, not connection-fatal, `Internal(RuntimeFailure)`. `InternalFailure::Panicked` maps to `Internal(Panicked)`; `TransportFailure::DriverGone` stays `Transport(Network)`. The phaseless `Error::driver_gone()` constructor is test-only: a missing phase reads as `Unsent`, so production mints through `driver_gone_at` or `observe_driver_panic`.

A driver death carries the caller's phase. `ImapConnection::observe_driver_panic(phase)` turns a dead driver into `DriverPanicked` (with the panic message) or `DriverGone`, and stamps `phase` on every outcome, including when another caller already took the join handle, since the evidence cannot depend on being first. Only the caller knows the phase: `Unsent` when the driver never committed the command, `InFlight` once it had committed it. Admission failures and post-admission withdrawals are also `Unsent`. The submit helpers in `connection/auth.rs` (`submit_regular`, `submit_streaming`, `submit_with_continuations`, `submit_upgrade`), `set_keepalive`, IDLE's entry and completion waits, and `Pipeline` execution all pass it, so a non-idempotent command the driver had committed when it died reconciles rather than being declared failed, and a `DriverGone` no longer skips that reconciliation for lack of a phase. `PipelineError::Disconnected` carries the stamped error rather than being a bare variant.

IDLE is the case where the phase is easy to get wrong. `next_event` submits no command, so it stamps a driver death `Unsent`, which is not IDLE's phase. When `ImapConnection::idle` sees the event channel close (`DriverGone` / `DriverPanicked`), it first does a non-blocking `Pending::try_take` on the IDLE result channel: the driver answers the IDLE command before exiting whenever it can, so the real outcome (a BYE, an I/O failure) is usually already there and is returned as the error (or `ServerTerminated` for an `Ok`), instead of being replaced by a generic `DriverGone`. With no answer it withdraws the IDLE and restamps the death `Unsent` if never committed, or `InFlight` once committed. Inside the driver, IDLE's own reads (the `+` grant wait, the loop, the DONE write, the post-DONE drain) stamp transport failures `InFlight` for the same reason; an EOF mid-IDLE used to carry no phase and read as `Unsent`.

Local refusals made before the first byte follow the cross-crate rule in `reference/error-model.md` ("Local refusals") and each has its own variant, none of them connection-fatal: `InvalidInput` (caller input the encoder or a handle validator refuses) -> `Request(Malformed)`; `InvalidState` (a command the connection's local state does not permit - wrong session state, or UTF8=ONLY before `ENABLE UTF8=ACCEPT`) -> `Request(Malformed)`; `MissingCapability` (the server lacks an extension, or its revision removed the command, e.g. LSUB, STATUS RECENT or CHECK on rev2, or STATUS DELETED without rev2 or `QUOTA=RES-MESSAGE`) -> `Unsupported(op)`; `UnsupportedOperation` (a variant of a published `#[non_exhaustive]` request type this crate has not learned) -> `Unsupported(op)`; `StateChangedBeforeSend` (the driver's head-of-queue check found the session had moved) -> `ConcurrencyConflict` with `Unsent`. A session already in Logout is `Closed` with `Unsent` at either check, through the shared `helpers::state_refusal`. `MissingCapability` stays distinct from `UnsupportedOperation` because `should_disable_qresync` reads it as evidence about the server. These payloads are typed, with the diagnostic text kept alongside for translation and support logs: `MissingCapability` carries a `CapabilityFailure` (the capability plus a `CapabilityFailureReason`: not advertised, not ENABLEd, prohibited by the server, removed in rev2, literal too large, or a set of alternatives), and `InvalidInput` / `InvalidState` / `StateChangedBeforeSend` carry a `LocalFailure` that keeps the `ValidationError` rule or the `StateRequirement` (legal states, before first selection, an extension that must be enabled) when there is one. Consumers inspect the typed fields, never the prose: `should_disable_qresync` downgrades on a QRESYNC capability failure of any reason, a missing ENABLE, or an alternatives gate QRESYNC would satisfy.

The scope readers inside `classify_response_code` (`resource_from_scope`, `id_from_scope`, `mailbox_throttle`) must each accept BOTH mailbox scope shapes. Folder producers build `ErrorScope::Cursor(Folder(id))` via `with_folder_scope`, not `ErrorScope::Mailbox { id }` - `with_mailbox` is reached only from tests. A reader matching just the latter degrades on every real folder-scoped failure while its mailbox-scoped test keeps passing, which is exactly how `ThrottleScope::ScopedResource` became unreachable (widening per-mailbox `[LIMIT]` to account-wide pauses) and how the folder id was dropped from `RequestCause::NotFound`. Both fixed and pinned folder-side; keep new readers symmetric.

The engine records a folder-scoped `[LIMIT]` as `ThrottleKey::Folder { account, folder }` over the folder's name, and reaches the work it should hold only through `Account::throttle_keys`: `ImapAccount` declares that same key for a folder scope (`ThrottleWork::Scope`, routed through `route_scope`, so a composed DAV collection answers for its sub-account and never as a mailbox), for each object in the folder (`ThrottleWork::Objects`, the folder decoded from the versioned object id) and for a folder membership that is not DAV-owned (`ThrottleWork::Membership`, a move destination or source). Every arm builds the key from the same `MailboxName::account_id()` `with_folder_scope` scopes the error with, so the recorded hold and the held work meet; `every_work_shape_on_a_folder_declares_the_key_its_limit_records` pins it. Before this declaration existed, the engine had no scope-to-mailbox mapping and a recorded per-folder hold reached no wait site at all.

ManageSieve carries its own response-code vocabulary (RFC 5804 1.3), parsed into `SieveResponseCode` and surfaced as `sieve::Error::Sieve { code, message }` - deliberately NOT folded into the IMAP `ResponseCode`, since recording a code the server never sent would corrupt the wire evidence support exports exist to preserve. The code rides out as `native_code`. `split_response_code` lifts the parenthesized code off the status line BEFORE the human-readable string, which is the ordering RFC 5804 specifies and the step whose absence caused the original defect: the code stayed inside the message as opaque text, so every rejection reached `fallback_status` and derived terminal `ProviderRefused`.

`account::error::sieve_account_error` maps the sibling protocol error at the
account boundary. Its own error enum retains transport, token lookup, SASL and
mechanism evidence; the IMAP root error enum carries no ManageSieve status.
The shared account translation finalizer applies the same context and attempt
rules to both protocols. The filter adapter keeps all five operations;
CHECKSCRIPT diagnostics are described below.

`classify_sieve` overrides that default only where it is actively wrong: `TRYLATER` -> `Server(Unavailable)` (retryable - it explicitly asks to be retried, and was previously permanent), `QUOTA` and `QUOTA/MAXSCRIPTS` -> `Server(QuotaExhausted)` + account throttle (stored-script capacity: the same request succeeds once a script is deleted, like IMAP `OVERQUOTA`), `QUOTA/MAXSIZE` -> `Request(PayloadTooLarge)` (a fixed per-script limit the unchanged script can never pass, like `TOOBIG`; `native_code` keeps the full `QUOTA/MAXSIZE` code as the quota evidence), `NONEXISTENT` -> `NotFound(Filter)`, `ALREADYEXISTS` -> `Request(PreconditionFailed)` (a script name is the filter's identity, so this is a name collision that refreshing does not resolve: an Outlook user creating a rule with a taken name expects "choose another name", not a retry), `ACTIVE` -> `Request(PreconditionFailed)` (deactivate first; terminal, not a caller bug), `AUTH-TOO-WEAK` / `ENCRYPT-NEEDED` -> `Authorization(PolicyBlocked)`, `TRANSITION-NEEDED` / `SASL` -> `Authentication(ReauthorizationRequired)`, `REFERRAL` -> `Unsupported(op)`. An absent, advisory (`WARNINGS`, `TAG`), or unmodelled extension code keeps the terminal default - "the server refused and did not say why" - and `Other(_)` preserves the raw spelling for diagnostics.

Unrecognized hierarchical detail is read as its longest recognized ancestor (RFC 5804 1.3: `QUOTA/MAXFROB` is `QUOTA`, `QUOTA/MAXSIZE/X` is `QUOTA/MAXSIZE`), by whole slash-delimited segments of the code atom only; `native_code` still records the received spelling.

CHECKSCRIPT is the one path where a `NO` is normally not an error: it IS the validation verdict, so it becomes `FilterValidation` diagnostics. `validation_outcome` keeps that reading only for a `NO` with no code, an advisory code (`WARNINGS`, `TAG`) or an unknown one. A `NO` whose (resolved) code names an operational condition - `TRYLATER`, any `QUOTA` form (RFC 5804 2.12 forbids CHECKSCRIPT from checking quota), authentication, `REFERRAL`, `NONEXISTENT`, `ALREADYEXISTS`, `ACTIVE` - and every `BYE` is an error classified by `classify_sieve`: the server did not judge the script, and reporting it as invalid would tell the user something false and discard the classification. `SieveResponseCode::is_verdict` is an exhaustive match, so a new code must be placed. An `OK` whose code resolves to `WARNINGS` is a valid script the server still has something to say about (RFC 5804 2.12); an enterprise user checking a rule expects to see those warnings rather than a clean result, so the text becomes one `Warning`-severity diagnostic (whole, not split per line, since server text is not a structured list; a generic text when the server sent none), which keeps `is_valid()` true. Any other `OK` text is informational and dropped.

`filter_create` never replaces a script of the same name, which a plain `PUTSCRIPT` would do silently (RFC 5804 2.6). On a server advertising `VERSION` it uploads the script under a unique `bifrost-staging-<hex>` name and moves it into place with `RENAMESCRIPT`, which the server refuses atomically with `ALREADYEXISTS` when the name is taken. A refused rename deletes the staging script and returns the refusal with a partial-commit record (primary `Created`, `Blocking`; a committed `Created` staging step, `Repeatable`; a `Deleted` compensation with its outcome). An unconfirmed rename returns an uncertain primary leg and is never compensated, since the staging script may already be the named filter. An unconfirmed staging upload returns an uncertain `Created` primary leg marked `Repeatable`: the named filter was never written, so a replay cannot duplicate it. Each leg names its scripts as complete `ErrorScope::Filter` targets, since a ManageSieve script name is its filter id: the upload, committed staging step and cleanup name the staging script as `Subject`, and the rename names the staging script as `Source` and the requested name as `Destination`. Limits: a staging script left by a lost connection stays listed until deleted, and another client could activate it in the moment before the rename, so a `Created` for an inactive create cannot certify the script was inactive when installed. On a server without `VERSION` (no `RENAMESCRIPT`) the name is checked with `LISTSCRIPTS` and then written directly; a listed name is refused before any write, and a script another client creates between the two is overwritten. Then `SETACTIVE` when the script is active. Once the script is stored under its name the filter exists, so the answer is `Ok(Created)` whatever activation does: an enterprise Outlook user whose rule was saved expects "saved", never a failure that invites saving it again. A `SETACTIVE` answered `NO` (or refused locally) adds a `WarningKind::FilterActivationIncomplete` warning saying the server refused activation; a `BYE`, a lost or timed-out connection or an unreadable answer adds the same kind saying activation could not be confirmed. Neither claims the script is inactive (a replaced script may keep its earlier active status), and both attach the activation leg's classified `AccountError`, whose recovery advice concerns activation, not the save. An `OK (WARNINGS)` on `PUTSCRIPT` or `SETACTIVE` adds a `WarningKind::ServerAdvisory` warning: a user-safe local summary, with the server's text as user-safe `protocol_detail` when it sent any - the same compiler output `filter_validate` would have shown the same user about their own script. Warnings keep wire order. A refused activation's attached error carries `Acknowledged` evidence (nothing changed); an unconfirmed one carries `InFlight` (it may have happened), which is the machine-readable difference: the account layer passes `InFlight` through `ImapErrorContext::with_transmission_state`, and `sieve_account_error` lets it override the `Acknowledged` a tagged `BYE` would otherwise read as. The same evidence rides on every unconfirmed `PUTSCRIPT`, `RENAMESCRIPT` and `SETACTIVE` (`sieve::WriteOutcome`).

`filter_update` returns `Updated`. An empty patch returns before any I/O. Otherwise the target is listed first and an unlisted one is `NotFound(Filter)` with nothing written, so an update never recreates a script observed absent (ManageSieve has no conditional `PUTSCRIPT`, so one deleted between the listing and the write is still recreated). `is_active: false` is `SETACTIVE ""`, which deactivates whichever script is active, so it is sent only when a listing taken immediately before shows the target active; a different script activated by another client between that listing and the command is still turned off. Once the body is stored the answer is `Ok(Updated)` whatever activation does, with the same `FilterActivationIncomplete` and `ServerAdvisory` warnings as create; an activation-only patch whose `SETACTIVE` fails returns the error.

A `Transport(_)` kind must never carry an `Acknowledged` attempt - `try_build` rejects the pair (`TransportAcknowledged`) and this boundary `.expect`s, so producing it panics. `into_account_error` demotes it to `InFlight` rather than dropping the cause, since dropping would leave `derive` on its `Unsent` default and blind-retry a non-idempotent operation. Nothing builds the pair today, but `Error::with_attempt` permits it on the transport variants and the driver stamps `Acknowledged` after a tagged response.

`ServerStatus::No` and `ServerStatus::Bad` carry no attempt field. They prove
`Acknowledged` by construction, as does `ServerStatus::Auth`. Without this, recovery rows keyed on `Acknowledged` (e.g. `Server(Error { status: None }) + Acknowledged -> ProviderRefused`) collapse to the `Unsent` arm and misclassify provider refusals as retryable drops.

Partial writes attach typed records at their public owner rather than adding
side-effect diagnostic text. Destroy records MarkedDeleted Repeatable before
failed EXPUNGE. Two-sided patches record the add half: cache-guarded Flags are
Repeatable because the cache is cleared; caller-guarded groups are Blocking
because their unchanged-since precondition was made false. The remove primary
is Repeatable and retains its leaf. Item lanes read the recorded primary's
application, never the historical successful command's evidence.

### Request limits and target preconditions

`APPENDLIMIT`, `TOOBIG`, `MAXCONVERTMESSAGES`, `MAXCONVERTPARTS` and
`METADATA MAXSIZE` are `Request(PayloadTooLarge)`. Native response codes and
acknowledgement remain on server refusals; the preflight APPENDLIMIT guard is
unsent. These cover cardinality as well as byte size.

Non-empty mailbox deletion and ManageSieve ACTIVE are
`Request(PreconditionFailed)` with terminal `ProviderRefused` recovery.

A stale UIDVALIDITY instead uses `SyncState(CursorInvalid)` with
`ErrorScope::Cursor(Folder)` and derives `Engine(RestartScope(Folder))`.
`error::uidvalidity_changed_error` owns this choice for mutation, hydration,
PIM reads, raw reads, part handles, search continuation and sync cursors;
each retains its calling operation. An enterprise Outlook user expects the
folder to refresh and the action to retry against the new generation.
The engine's restart handler clears the folder cursor and re-establishes
inventory. It is unsafe to replay the old UID, which may name another message
in the new generation: consumers retry with refreshed identities, and search
callers restart paging. Bulk mutation campaigns forward the directive and count
the target as blocked by the engine rather than terminal. Direct engine PIM and
hydration passthroughs return the advice to their caller and queue best-effort
scope recovery against the cursor seen when the error arrived. The caller
can retry with refreshed identities. When a composed PIM call fails on a
stale leg after a sibling committed (a thread copy spanning two generations),
the operation recovery stays a reconcile with `ObserveOnly`, because the shared
partial-commit projection never lets a directive head an operation whose
committed effect would repeat on replay: an enterprise user expects no
duplicate copy. The folder restart remains visible on the stale leg's
`leg_recovery()` and in `partial_commit().plan().directives`. Stale targets remain known Failed items,
not Uncertain, and valid targets in the same window may still complete.

Local FETCH retained-result, literal and SEARCH expansion budgets use
`Internal(LimitExceeded)`. These are implementation safety limits, not malformed
input from the user. Completed FETCH and SEARCH answers retain Acknowledged;
a literal cap fires before consuming the full reply and carries InFlight.

### Push lifecycle

Push is driven by engine-owned sessions. `push_lanes()` returns no lanes at
zero capacity, one Connection lane with NOTIFY, otherwise one per carved-out
push slot. Subscribe registers scopes and bumps the assignment watch only
when it accepted at least one scope; it spawns nothing. Each `push_stream(lane, stop, gate)` claims a shared lane
lease, waits for an assignment, reserves capacity, dials, SELECTs, registers
NOTIFY and yields `Established`. Completed IDLE rounds yield `Healthy` and
mapped invalidations. Setup alone never resets the engine's backoff (5s to
300s). Every connection error ends `Failed`; EOF ends `Lost`.

SELECT excludes a folder only for terminal recovery or `DisableScope` for
that folder, reports `UnitFailed`, then ends `Reconfigure`. Exclusions are
stamped with the subscription version and expire when the subscribed set
changes or the account is replaced. Stale attempts cannot exclude a new
version's folder.

`push_withdraw_scope` (bifrost-sync quarantined the folder) removes the folder
from lane assignment and from every `NOTIFY SET` list but leaves it in its
handles, so admission keeps its IDLE slot reserved; `push_restore_scope`
returns it to push without evicting a folder admitted meanwhile, and clears
its own exclusion even when the folder was never withdrawn. An Outlook user
expects push to resume when a folder restart installs a fresh cursor before
the earlier refusal can be applied. Deferred inventory also restores push
when it installs a live cursor, before refreshing memberships. The restore
belongs to the installing account and folder lifecycle, so deletion,
quarantine and account replacement can supersede it. Each withdraw or restore bumps a
transition counter separate from the subscription version: a SELECT or NOTIFY refusal whose
attempt read the assignment before a transition neither excludes nor reports
`UnitFailed` (which would re-quarantine a freshly restored cursor), and only
re-chooses; sibling exclusions survive. Each NOTIFY round is stamped when its
list is built. A refusal naming several folders is validated once and yielded
one at a time, and the engine may act on one before pulling the next, so each
is rechecked before its yield (`still_excluded`): a folder withdrawn or
restored since is not reported, and its own next poll reports a revocation
that still holds. When the push caller supplies a scope observer, SELECT and
NOTIFY sample that identity for each target before sending the command and
attach it to the corresponding refusal. A restart after the provider yields the
event still leaves the user's restored folder online because sync evaluates the
refusal against the observed cursor. A same-connection round whose list shrank
to the selected mailbox (the last other folder withdrawn or unsubscribed)
sends `NOTIFY NONE`
before the next IDLE, so the server stops pushing for the dropped folder. Account-wide directives and repairable scope failures end
`Failed` without excluding. BYE and IDLE errors never exclude. Lanes take
their slot from the filtered lexical assignment list, so an exclusion shifts
higher slots and makes those sessions reconfigure once. All-excluded lanes
park on the assignment watch; INBOX fallback never bypasses exclusions.

NOTIFY registration follows the topology fixed at open: on an account
without NOTIFY every admitted folder has its own worker, so a session never
issues `NOTIFY SET` and does not warn about the other folders. Only a NOTIFY
account whose session lacks the capability warns and invalidates coarsely.
NOTIFY retry/reconcile failures report `UnitFailed` and retain selected-folder
coverage plus coarse invalidations. A definite tagged command refusal may
degrade with a support-only warning; authentication, authorization, BYE and
transport failures end `Failed`. A same-folder subscription change re-IDLEs
on the same connection. A different assignment invalidates broadly and ends
`Reconfigure`. Stop completes the IDLE DONE handshake and bounded LOGOUT
before `Ended(Stopped)`. Drop releases the session; physical capacity stays
held through driver exit. No provider retry loop, broadcast queue or terminal
latch remains. Connection sessions ignore the maintenance gate.

Push always dials fresh and never adopts or parks a data member. A previously selected data connection may carry unsolicited mailbox-less FETCH, VANISHED or EXISTS events; adopting it would absorb those into the wrong folder's cache. To make room, fresh acquisition can retire a parked member from its own pool or a sibling pool sharing the session budget, or wait for a checked-out member to return. That wait may be as long as a data stream; polling continues meanwhile. Capacity and worker topology are fixed at open from the admission profile, even if a later dial advertises different capabilities.

Acquisition has two phases. During the capacity wait, subscription changes re-choose the assignment while preserving the same pending reservation, or drop it if no folder remains. During dial and authentication, only shutdown and cancellation interrupt; a subscription change never wastes a dial, and the assignment is re-chosen before SELECT. A session that waited for either a push slot or shared capacity publishes a per-folder invalidation after SELECT and NOTIFY handling for its selected folder and, if registration succeeded, every other folder accepted by NOTIFY. Immediate acquisition emits no coverage invalidation. The invalidation compensates for the latency window the wait stretched (polling already covers it; bifrost-sync never suppresses polling on push coverage); same-session re-IDLE instead invalidates newly covered non-selected folders after NOTIFY SET acknowledges them. This closes the pre-registration window: an enterprise user expects changes made while adding a watched folder to appear too. A refused registration retains the coarse coverage-loss invalidation; a later successful registration invalidates all newly restored non-selected coverage. A wait, and so this invalidation, is routine in two accepted places: a reassignment redial usually waits for its own previous session's LOGOUT tail and publishes right after the account-wide `Unknown` of the interrupt (redundant, harmless), and a first push session opened while discovery and inventory hold every data session publishes right after subscribe.

Admission is per scope, under the same lock as the insert, so two concurrent subscribes cannot both take the last slot. A folder already pushed costs no new session and is always admitted; without NOTIFY, a new distinct folder is admitted in request order while `covered.len() < push_capacity`; nothing is admitted at zero push capacity. Admission accepts exactly what worker assignment can watch: a folder scope whose name fails `MailboxName::new` (NUL/CR/LF) is refused into the failed lane, because `subscribed_idle_folders` drops such names and admitting one would report it as pushed while burning a slot on a mailbox no worker can SELECT. Every admitted folder always has a worker, because without NOTIFY admission caps the admitted set at the push capacity, which is also the worker count - but the folder-to-slot *index* is recomputed lexically from the whole subscribed set on every wake, so a folder's slot number is not stable across subscription changes even though its coverage is. When push capacity is exhausted, `push_subscribe` puts excess scopes in `PushSubscription::outcomes().failed()` as `Unsupported(PushSubscribe)` carrying budget-specific diagnostic text; a subscribe that accepts nothing returns no handle. bifrost-sync registers the handle with the succeeded scopes, keeps every requested scope as push intent a reopen asks for again, and keeps the refused ones in the polling lane - it never suppresses polling on push coverage, which is what keeps a refused folder visible. Unsubscribe frees a folder slot once its last handle leaves. An empty scope list is `Err` (`Request(Malformed)`), the trait's reserved answer for a request that covers nothing. Every fallible step - closing the outcome ledger, drawing the handle, building the `PushSubscription` - runs under the admission lock BEFORE the insert, so an `Err` never leaves a watch the caller holds no handle for. A handle is `imap-idle-<32 hex>`, 128 random bits, drawn only when something was admitted (a failed entropy source is `Internal` and inserts nothing; an all-refused answer never draws one): bifrost-sync retries an orphaned handle against whichever instance of the account is current, and a per-instance counter let a replacement mint the orphan's very string, so the stale retry removed the replacement's live watch. An unknown handle unsubscribes as a no-op.

Assignment changes use a latched watch version marked seen before choosing,
so changes during setup remain visible to the first IDLE round. Capacity
waits keep one reservation across assignment changes; dial/auth is interrupted
only by stop or shutdown. A session that waited for capacity invalidates each
covered folder before establishment; an immediate acquisition does not.

Every connection minted by the pool is registered with a weak connection handle and a shared driver-task owner, including parked, checked-out, and dedicated IDLE sessions. `Pool::close` sets the closed flag, cancels its local capacity waiters, clears member waiters, drains the parked list and registry, concurrently requests LOGOUT on every live connection under one `command_timeout`, then joins each driver. Drivers whose connection handles already disappeared are already running the driver's bounded best-effort LOGOUT; close waits for it up to `LOGOUT_DRAIN_TIMEOUT` and aborts and joins on expiry.

Account close uses the shutdown token as its single admission state; the shared
completion records teardown outcome and the send gate drains admitted work.
These are distinct responsibilities, not competing open/closed flags.
Account close records admission separately from completion. The first polled
close starts one owned teardown task; concurrent and later callers await its
shared result, including any composed-account error. Dropping a caller cannot
cancel the pool registry drain. All three send entry points hold a shared gate
and refuse a closed account before rendering, fetching a draft, or submitting.
Teardown takes the exclusive gate, allowing admitted sends to finish, shuts down
the owned SMTP submission pool, then closes IMAP and the composed accounts.
Each teardown stage catches provider panics, including synchronous construction
of a composed close future, reports an Internal error tagged Close, and continues
closing the remaining legs. The shared task join also returns a classified error
instead of panicking into engine detach. Enterprise users expect one failed
provider shutdown to leave the other protocols reclaimed. Cancellation of a
caller still cannot cancel this owned work; process aborts and runtime destruction
cannot offer that completion guarantee.
An unpolled close future starts no work. Direct `Pool::close` also shares one
owned teardown task, so dropping a direct caller cannot cancel its drain.
Each dial runs in an owned task holding read admission through connect,
authentication and QRESYNC initialization. Close shuts admission and cancels
in-flight dials, waits for their cleanup through exclusive admission, then
drains registered sessions. Dials observe receiver abandonment during connect
and authentication and terminate any unclaimed driver before releasing
admission. Before spawn, a handoff clone keeps leases alive until the connector
future and transport are destroyed. At spawn they move into the driver exit
slot, so abandoned receivers, cancelled authentication and successful handout
all retain capacity until transport destruction. Push slots follow that same
exit lifetime.
Connect and authentication retain their configured timeouts; OAuth token
lookup is also bounded by the authentication command timeout.

The `registry` mutex is the linearization point that protects pool registration against a completed close. `close` stores the flag before it drains; registration re-reads the flag while holding that same lock. A dial that reaches the lock first is seen by the drain; one that finishes after the drain sees the flag, is refused registration, and tears its own connection down. Both acquisition paths re-check the flag after receiving capacity. Close cancels local capacity waits and clears the member waiter queue under the idle lock; registration of a waiter checks the same flag under that lock. Blocked acquisitions receive `TransportFailure::Closed`.

The return side takes the matching linearization under the idle lock. Returning a reusable member checks `closed` while holding that lock, before either handing to the oldest waiter or parking. A return either lands before the drain and is drained, or observes the flag and parks nothing. Cancellation removes a waiter synchronously and returns an already handed member through the same FIFO path, so dropping an acquisition cannot strand capacity.

Registration prunes completed driver tasks. A missing connection handle alone does not make a registration stale: the driver may still be completing its bounded best-effort LOGOUT, and the registry keeps its join handle until that finishes. This also bounds registry growth when a non-NOTIFY push worker reconnects across a network outage.

### Concurrency conflicts and UNCHANGEDSINCE

Mutation preparation uses a plain read-write SELECT with no QRESYNC baseline:
it needs the live UIDVALIDITY, not all changes since the last sync. It neither
replays VANISHED history nor warms the MODSEQ cache from that SELECT. Absent a caller version, existing
cached MODSEQs remain opportunistic STORE guards. They can advance through push
or reads ahead of the consumer; they are not caller-version protection. MODIFIED response sets
stay compact; per-item classification tests only the submitted UIDs for
membership, even when the server names a very broad range. Because MODIFIED
does not include the mailbox maximum or preserve endpoint order, any `*` bound
is conservatively mapped to the full possible UID space.

IMAP diverges from the `MutationSuccess::Skipped` lane other crates use for the engine's "already in this state" short-circuit: the opportunistic MODSEQ cache sends cold-cache STOREs without `UNCHANGEDSINCE`, so "already in state" cannot be observed without a full SELECT+FETCH that defeats the guard. So `STORE UNCHANGEDSINCE <modseq>` rejecting with `MODIFIED` surfaces as `ItemOutcome::Failed { kind: ConcurrencyConflict }` for the conflicting UIDs, never `Succeeded(Skipped)`.

`StoreConsumer::new` takes the command's own `unchanged_since` and has no argument-less form, so how a tagged `NO` is treated is a property of the command rather than a per-call-site choice. Under `UNCHANGEDSINCE` the consumer preserves tagged `NO` as a `StoreResult` with its status, response code and human-readable text (`StoreResult` carries all three for every tagged completion, so a conditional STORE refusal keeps the server's own words), making the legal `NO [MODIFIED ...]` CONDSTORE rejection available to the mutation layer instead of discarding its per-UID conflict evidence. Without `UNCHANGEDSINCE` a tagged `NO` is a plain refusal and stays `ServerStatus::No`. Both bulk and PIM deletion use the shared STORE classifier and EXPUNGE only the subset whose STORE applied, so a guarded refusal cannot expunge a conflicting message. Tagged `BAD` is a command error on both paths. `StoreWireOutcome::from_store_result` takes the whole result rather than a `(code, tagged_ok)` pair, so the status cannot be dropped on the way to classification. `concurrency_conflict_error` / `store_failed_error` / `uidvalidity_changed_error` each take the caller's `AccountOperation` and produce `ErrorScope::Cursor(Folder(id))`, matching the folder-producer scope contract above. A STORE refusal without a more specific response code is `Server(Error)`, not the client-bug `Request(Malformed)` classification.

Mutation error lanes follow the primary application: recorded errors read their
PrimaryLeg; plain leaves use Application::from_leaf. Explicit InFlight or leaf
Reconcile means Uncertain; otherwise the failed command is Failed. Earlier
commits do not acknowledge a later transport failure or make a refusal uncertain.
Grouped STORE, MOVE and EXPUNGE use the same rule.

### Strategy downgrade derivation

`ChangePlan::for_cursor` is shared by cursor description and initial changes
admission. An incomplete QRESYNC UID baseline is refused before checkout,
regardless of session policy; its descriptor is None/Expensive with no
freshness, rather than advertising a cheap run that cannot execute. Complete
cursors use QRESYNC while enabled, CONDSTORE for either modseq cursor when
QRESYNC is disabled, and Basic for a Basic cursor. Cursor minting still uses
the SELECT result, which is not a resumable cursor until inventory supplies
the complete UID baseline.

`EngineDirective::DowngradeStrategy` is reserved for "all strategies exhausted", which IMAP never derives at runtime: `changes.rs` handles every QRESYNC -> CONDSTORE -> Basic downgrade inline via `Warning::StrategyDowngraded` plus a direct retry on the lower strategy. The `strategy_failure` helper is funnel-wired and tested so the directive is producible, but no runtime path reaches it while Basic is the universal fallback.

### Per-folder mutation failure contract

A recoverable folder preparation failure produces one per-item outcome for
each affected target, then the worker continues to the next folder. The
preparation command's evidence is restamped Unsent relative to the mutation.
Shared-folder permission denials become scoped `ScopeRevoked` failures.
Account-wide authorization loss or a schema or capability break publishes
the affected per-item verdicts before ending with `Terminated`.

Inventory commits its in-memory cursor only after both its final batch (when
nonempty) and terminal checkpoint have entered the output channel, matching
the changes path. A failed send leaves the previous cursor hint intact.

### Mutation batch shape

The bulk worker pulls a window of at most
`ImapAccountConfig::mutation_batch_size` targets (at least one). Invalid
destinations and undecodable IDs produce local verdicts within that window.
Decodable IDs are grouped by folder and retained generation. Flags and
destroy then partition by MODSEQ guard. The stream requests work as it is
polled, and each group publishes its verdicts before the following group
can start. When a guarded STORE settles some UIDs and leaves others needing
a follow-up, the settled UIDs are published before the follow-up starts.

Each live submission registers its stop with the IMAP close gate. Input,
checkout, SELECT and the retained mutation turn can all be interrupted
before the first write. The driver admits a unit's first write after its
first bandwidth grant, ordered against stop and account close. A SELECT
grants no permission to write. After an acknowledged COPY or an effective
STORE, the owned worker completes that unit's applicable STORE, EXPUNGE
or verification legs, retaining any partial-commit evidence if the
connection closes. This lets an enterprise user detach without losing a
known verdict or leaving a compound mutation half-applied solely because
the consumer left. Handed-off targets whose writes stop before dispatch
receive `StoppedBeforeDispatch`. The worker can publish an admitted unit
and the remaining buffered window without waiting for the consumer, and
leaves input when the consumer drops or the stop trips.

Batch shape carries no meaning downstream: bifrost-sync's mutation consumer keys
per-item outcomes by `ObjectId` and reads `BatchOutcome`'s own builder push-order
index, never batch position or batch size. The invariant that holds is per-id:
every submitted id is answered exactly once, across all three lanes.

### Output-channel-dropped contract

Raw RFC822 reads, inventory, changes and hydration abort their producer task
when the returned stream is dropped, including before its first poll. Driver
command abandonment and pool return retire or reclaim the checked-out session.
Mutation and scope lifecycle producers retain their detached completion policy.

IMAP doctests are enabled for the public surface. Private protocol types use
in-crate tests: compile-time ambiguity assertions forbid infallible String and
str conversions into MailboxName, and the search chaining test checks the
internal builder's example output without an inaccessible external import.

Streaming tasks treat a failed send on a dropped output receiver as silent termination: the task returns without synthesizing any `crate::Error` or fatal `Terminated`. The error funnel is reserved for wire failures and structural invariant breaks; a consumer walking away from its stream is not an error.

### Terminated-event helper

`account/mod.rs` exposes one `terminated_event::<T, _>(cause)` helper for surfacing fatal stream causes as `SyncEvent::Terminated`. It accepts any `Into<TerminatedCause>`: a pre-built `AccountError` (UIDVALIDITY change, modseq reset, pre-classified failures - including the shared-folder `ScopeRevoked`), or an `(Error, ImapErrorContext)` pair to classify on the way out (the `fatal_event(err, ctx)` alias). Callers do not choose a lane.

`SyncEvent::Terminated` ends the stream, so it is never followed by `Done`. Statically unsupported blob streams emit that single terminal event.

## Module layout

```
crates/imap/src/
|-- codec/           - parser + encoder (nom 8)
|-- connection/      - driver, auth, lifecycle, dispatch
|   |-- auth.rs      - PLAIN/LOGIN/XOAUTH2/OAUTHBEARER/CRAM-MD5/SCRAM wire
|   |-- config.rs    - ImapConfig, internal account dial path
|   |-- dispatch.rs  - command dispatch, FETCH consumer
|   |-- driver/      - driver task; setup.rs runs greeting, CAPABILITY, STARTTLS
|   |-- ergonomics.rs - uid_fetch_each, _limited, _full_messages
|   |-- helpers.rs   - server_profile, drain_events, ...
|   |-- lifecycle.rs - connect, readiness wait and setup guard, STARTTLS entry
|   |-- pipeline/    - command pipelining
|   |-- reply.rs     - queued/claimed/committed/withdrawn admission arbiter
|   |-- seq_ops.rs   - sequence-number command surface
|   `-- uid_ops.rs   - UID command surface
|-- account/         - bifrost_types::Account implementation
|   |-- blob.rs            - open_raw_rfc822 (BODY.PEEK[]); no blob openers
|   |-- poll.rs            - public UID polling surface (ImapMessageRef, ImapPoller)
|   |-- capabilities.rs    - AccountCapabilities builder
|   |-- changes.rs         - QRESYNC / CONDSTORE / Basic diff dispatch
|   |-- close.rs           - graceful shutdown
|   |-- envelope.rs        - FolderCursor encode/decode
|   |-- factory.rs         - ImapAccountConfig, QRESYNC negotiation
|   |-- folder_registry.rs - mailbox map, cursor cache, MODSEQ cache
|   |-- get.rs             - hydration
|   |-- inventory.rs       - inventory + initial cursor establishment
|   |-- mod.rs             - ImapAccount trait impl, helpers
|   |-- mutate.rs          - bulk_set_flags, bulk_move, bulk_destroy
|   |-- parts.rs           - BODYSTRUCTURE part traversal + part-handle codec (unwired), attachment visitor for search
|   |-- compose/           - send, drafts, Sent copies; headers.rs preserves raw bytes
|   |-- containers.rs      - container snapshots and mailbox hierarchy edits
|   |-- mail_actions.rs    - direct/composed mutations and partial-commit projection
|   |-- message.rs         - typed message/thread hydration and MIME projection
|   |-- message_targets.rs - message/conversation target resolution and UID operands
|   |-- search.rs          - criteria compilation and search paging
|   |-- search/attachment.rs - BODYSTRUCTURE evaluation of attachment filters
|   |-- settings.rs        - quota and unsupported primitive results
|   |-- pool.rs            - per-folder connection checkout
|   |-- push.rs            - IDLE-driven push sessions
|   |-- sieve.rs           - account filter adapter
|   |-- scopes.rs          - folder discovery, lifecycle stream
|   `-- topology.rs        - namespace evidence and DAV lane composition
|-- sieve.rs         - ManageSieve client, framing, transport, SASL and own Error
|-- types/           - internal protocol types plus public Credentials / AuthPolicy
`-- error.rs         - internal Error categories and transmission evidence
```

## IMAP-specific code style

- Connection methods take `&self`.
- Internal raw protocol operations take an explicit `Duration` or document the timeout policy.
- Public enums/structs are limited to the factory/config surface and the UID polling surface in `poll.rs`, and are `#[non_exhaustive]` absent a strong reason (`ImapMessageRef` keeps private fields and validating constructors instead).
- Credentials and SASL intermediate strings use `Zeroizing` and redact under `Debug`; malformed SASL mechanism names are rejected before any wire write.

## Unsupported error construction

Local missing-capability refusals carry `UnsupportedReason::CapabilityUnavailable`.
Draft creation without a Drafts mailbox and trash moves without a Trash mailbox
carry `MissingMailboxRole`. Delegate send-as refusals carry `SendAsUnavailable`.
These reasons preserve the existing Unsupported operation and recovery.

Local refusal helpers use `AccountError::unsupported` through the shared error
funnel, retaining their provider, scope and diagnostic decoration.
`Account::protocol` returns `Protocol::Imap`, including for inherited
default-method refusals.

## Caller versions on contact and event updates

The shared `ContactPatch` and `EventPatch` carry optional `expected_version`.
The composed DAV legs forward these patches intact and advertise their
`ExpectedVersion` update and conditional delete capabilities when present.
`contact_delete_if_version` and `event_delete_if_version` delegate to the
composed account with the caller version unchanged.
`contact_create_preflight` forwards to the composed CardDAV account like
`contact_create`, and refuses `Unsupported(ContactCreate)` without one.

`bulk_set_flags_if_version` accepts `MailMutationTarget` with a positive
`ServerVersion::ModSeq`. `UNCHANGEDSINCE` comes directly from that target,
regardless of the MODSEQ cache. A `MODIFIED` rejection is a per-target
`ConcurrencyConflict`. Mail flag concurrency is advertised when CONDSTORE is
supported (including QRESYNC implication); a selected NOMODSEQ mailbox is
refused before STORE. Two-sided `FlagOp::Patch` is refused with a version:
its second STORE cannot reuse the caller MODSEQ after the first write, and
sending it unguarded would lose the atomic guarantee. MOVE and destroy likewise
refuse caller versions because their complete operation has no atomic MODSEQ
precondition. No-version operations retain the cached guards and existing
compound behavior.

Guarded and unguarded targets of one call share one mutation worker and its
batch window, so a window opens each folder once. Within a folder, targets
whose caller MODSEQ is equal share one `UID STORE (UNCHANGEDSINCE m)`; each
distinct value gets its own STORE, in order of first appearance, after the
cache-guarded groups. One command carries one guard value, and no value is
ever widened to cover a group: the largest would admit a member that changed
after the caller read it, the smallest would conflict members that did not.
Caller and cache guards never share a group. A guarded occurrence of a message
never shares a window with another occurrence of the same message (same
folder, UIDVALIDITY and UID, under any id spelling): it closes the window
first, so repeated writes run in submission order and are never coalesced.
Gate, version-kind and two-sided-patch refusals are per item; an invalid
`FlagOp` terminates the call before any target, as the unversioned door does.

## Flag observation and reassertion capability

The account declares flag and destroy desired-state reassertion safe on its
folder/UIDVALIDITY/UID identities. FlagsOnly and Metadata FETCH responses lacking FLAGS
fail per item with Protocol MissingField after response fragments are merged.
A FlagsOnly success carries the merged MODSEQ as `ServerVersion::ModSeq` (the
`UNCHANGEDSINCE` guard for exactly those FLAGS, since the merge folds FLAGS
and MODSEQ as a pair), or `Unavailable` on a mailbox without a MODSEQ.
Inventory entry conversion likewise requires FLAGS and a nonzero UID,
returning Protocol MissingField for omissions. In the streaming inventory walk
a response for a known UID that lacks FLAGS fails only that message: no entry
is emitted, and an `InventoryObligation::Object` (keyed by its object id,
carrying the MissingField error) degrades that page's coverage and the walk's
`Done` coverage, so the engine keeps the message's prior state and repairs it
by id instead of treating it as gone. The rest of the folder still syncs.
Responses without a nonzero UID cannot be attributed and remain ignored.
An explicit empty FLAGS list remains a valid observation. Enterprise users
expect missing server data to preserve cached flag state, not clear it.
The flag judge compares ASCII-case-insensitively, ignores server-owned
`\Recent` in observed Set equality, and returns Indeterminate for operations
explicitly naming `\Recent`.

Convenience keyword writes and bulk flag writes, including conditional STORE,
share `Flag::from_neutral_keyword`: ASCII-case-insensitive `$seen`, `$answered`,
and `$flagged` map to `\Seen`, `\Answered`, and `\Flagged`; other keywords
retain their spelling. The flag judge applies the same conversion to requested
Add, Remove, Set, and Patch flags before comparison. Observations retain wire
identity, so a literal server keyword `$seen` does not satisfy a request to set
`\Seen`. A patch whose add/remove sets overlap after conversion is
Indeterminate.

A server can re-add maintained keywords or accept but not retain a new
keyword when PERMANENTFLAGS lacks the wildcard grant. After an uncertain
write, an unsatisfiable target can spend its remaining attempt budget on
writes that cannot stick. This bounded futility is accepted.

## Partial commitment of PIM operations

PIM folder-effect partial-commit message scopes preserve the exact submitted
source id, including non-canonical spellings, for committed effects, failed
legs and marked-deleted cleanup. The marked-deleted subset the destroy engine
reports is keyed by selection and UIDVALIDITY only, so it is matched back to
ids of the account's own view (or a retained selection's) alone: an id of
another view naming the same UID was refused, never stored. An enterprise client
expects to correlate partial results with the handles it submitted. Synthesized
thread members and new destination identities retain canonical encodings.

`copy_messages`, `delete_messages` and `set_flag` call the same folder mutation
engine as bulk operations, through `mutate::result_folder_mutation`. There is no
PIM wire mutation engine: SELECT admission, opportunistic MODSEQ guards,
MODIFIED attribution, shared-folder quarantine, stale-epoch partitioning and
guarded EXPUNGE are shared. COPY uses that engine's target admission and
source/destination error mapping, and leaves the source MODSEQ cache intact.
Every error keeps the calling PIM operation for recovery classification.

The Result adapter retains committed per-window effects and the failing stage
in crate-local `FolderProgress`. Windows use `mutation_batch_size` (at least
one). A stale-epoch target receives the shared `SyncState(CursorInvalid)` answer
with `Engine(RestartScope(Folder))` recovery; valid targets in the same window
can still commit. The first failure becomes
the single Result error, with any additional failures retained as sibling legs
when a partial-commit record is needed. An Outlook user expects an applied
change to remain visible when another member conflicts: the adapter retains
all settled answers in the failing window and stops before the next window or
folder. Delete's engine supplies the exact selected epoch and marked-deleted
subset when EXPUNGE fails; attachment is deferred so composed thread operations
can include earlier copies in one record. Preparation failures are
effectless; effect-bearing failures use Application::from_leaf. Earlier copies
are Blocking, deletes and flag updates Repeatable. Delete retains the acknowledged
MarkedDeleted step if EXPUNGE fails. With nothing committed, only an uncertain
write leg gets a record; a refusal or preparation failure is the plain leaf.
Public add/remove/keyword/read/importance,
draft_discard, move_thread and delete_thread attach once. The composed thread
operations call add_to_container_inner, remove_from_container_inner and
move_thread_inner, never the attaching public forms. draft_send reports its
post-send discard failure, record attached, in its `SendReceipt` rather than as
`Err`.

Container CREATE/RENAME/move/DELETE answered with a tagged OK is a success even
when the re-LIST after it fails, so it carries no record: the folder was
created, renamed or deleted, and an error would tell an enterprise user it was
not and invite a retry that hits ALREADYEXISTS or a missing source name. See
"Hierarchy writes and the stale registry" for how the folder list catches up.
Sent APPEND and post-send draft discard failures are successes reported on the
`SendReceipt`, outside the failure-path producer set. A draft create without
APPENDUID is likewise a success (`Created` without an id), so it carries no
record.

### Hierarchy writes and the stale registry

Each container door runs its CREATE / RENAME / DELETE and the hierarchy
refresh after it on an account-owned task, the caller awaiting the outcome. Checkout,
`deselect_target` and the DELETE emptiness check stay in the caller's future,
so a caller leaving during them withdraws the edit; from the handoff onward
the write and its refresh-or-mark complete even if the caller leaves, so an
invalidation is never lost to cancellation. The handoff precedes driver
admission only by the spawn.

Hierarchy commands and their post-write refresh run inside
`FolderRegistry::personal_lane`. Lazy refreshes hold the same lane from LIST
through publication so snapshots publish in the order they were taken. A failed post-write re-LIST
is logged and bumps the registry's stale generation; a write whose own outcome
is unknown (`InFlight`) bumps it too, as a best-effort refresh trigger only,
since the returned error carries the uncertainty. Definite refusals and unsent
failures mark nothing. A re-LIST clears only the generation it sampled inside
the lane, so a mark made while it runs survives its publication.
Container listing, name-resolving hierarchy edits, scope and membership
discovery, and Sent, Drafts and Trash resolution re-LIST a stale registry
before using it. A failed refresh prevents the dependent operation. A message
already sent keeps its submission receipt with an unfiled Sent copy and an
advisory detail. The next look retries the refresh. The registry publishes
server listings because DELETE can leave a `\Noselect` parent, CREATE can
make ancestors, and an INBOX rename leaves INBOX in place.

On CREATE, a LIST with a matching OLDNAME identifies the stored name even
if the post-write refresh fails. Without that mapping, a matching refreshed
LIST identifies the folder. A rev2 create whose name cannot be confirmed
returns a successful `Created` without an id and a `CreatedWithoutIdentity`
warning. Rev1 retains the acknowledged requested name as a fallback.
An enterprise user needs the id to open the actual folder and a successful
result when the provider has acknowledged the write.

## Date and Message-ID helpers

SEARCH date helpers accept ASCII-case-insensitive months and validate calendar
days through the APPEND date-time validator, including leap-year rules. SEARCH
retains its one-or-two-digit day syntax; APPEND retains its fixed-width syntax.
Envelope Message-ID and In-Reply-To extraction delegates to the shared MIME
HeaderMap parser, so quoted or commented angle brackets cannot displace a
structural identifier.

## SELECT purpose and mail membership admission

Account SELECT callers pass `SelectPurpose`: `Sync(cursor)` for the three
changes strategies, `Read` for inventory, hydration, raw reads, polling and
PIM reads, and `Mutate` for writes. Only `Sync` may carry QRESYNC parameters.
Hydration and raw reads do not consume replay payloads or advance checkpoints,
so they must not request cached changes that would be discarded.

Bulk mail moves validate destination ownership before opening any source
folder. `DavScopeIndex::imap_mailbox` rejects DAV-owned collections and invalid
mailbox ids, and provides the canonical mailbox identity for both move
admission and membership throttle keys. Enterprise users expect a mail move
into an address book or calendar to fail locally without mail effects at that
collection's URL. Valid IMAP destinations retain their existing move behavior.

Container sharing authority is projected from the MYRIGHTS `a` (Administer)
right into `ContainerRights::may_share`.

## Account role and scheduling policy

The folder registry owns account role resolution. Only selectable personal
entries are eligible: shared and other-user folders never receive the account's
Sent copies, drafts or Trash moves. Enterprise users expect those effects in
their own mailbox. SPECIAL-USE beats name fallback; stable mailbox identity
breaks ties. INBOX is exclusively the case-insensitive top-level name, even
when another folder claims a custom `\Inbox` attribute. Containers in shared
namespaces have no account role. The live capability accessor chooses its
`draft_create` value using the current registry and the same Drafts role
resolver as APPEND. After a registry refresh adds or removes the role,
Outlook can update the draft action on the same open account. The accessor
performs no I/O. Draft creation reconciles a stale registry before resolving
its target and reports `MissingMailboxRole` when no Drafts folder resolves.

One exception to the single resolver: `delete_thread` deletes in place when the
current folder's OWN role is Trash (SPECIAL-USE or name fallback), including a
second Trash-like personal folder and a shared mailbox's own Trash. An Outlook
user emptying an item from anything shown as Deleted Items expects it gone, and
a shared mailbox's Trash must never be moved across into the user's personal
Trash. The resolver still chooses the move target for every other folder.

The open-time push capability gates the push state's capacity. Without IDLE,
capacity and lanes are zero and direct subscriptions fail admission, including
when NOTIFY is advertised. NOTIFY topology lives only on the push state.

`mutation_batch_size`, clamped to at least one, controls the bulk mutation
input window and the advertised batching maximum. Hydration retains its separate
256-item window. The published `flag_sync_interval` and
`deletion_check_interval` remain reserved hints: the account has no background
polling scheduler. Explicit changes requests always check current state; delaying
flag or deletion observations would leave stale mail visible. Polling cadence
belongs to the engine. `set_priority` is forwarded to composed DAV accounts,
whose bifrost-net admission ranks requests by work class and account priority.
IMAP mail ranks by work class, not account priority (one account's pool has
nothing else to rank against):

- A returned session goes to the best-ranked queued checkout by
  `bifrost-net-core`'s precedence rule: Interactive (a message the user opened)
  first, FIFO among itself, then Live ahead of Backfill with bounded overtaking.
  At the cap sessions circulate by return, so this decides who runs next. An
  enterprise Outlook user who clicks a message during initial sync expects it to
  open now. Fresh capacity is ranked by the same queue: the session semaphore
  grants permits FIFO, but a permit granted to an acquisition of this pool
  goes to the front of the waiter queue when that is not the acquisition
  itself (`pool.rs` `offer_permit`); the recipient dials for itself, and the
  passed-over caller keeps its queue place. A fresh reservation that retired a
  member to make room keeps the next permit it is granted. Across pools
  (sibling incarnations, push) the semaphore stays FIFO and sibling
  reclamation is class-blind; a permit handed to a waiter busy retiring a
  sibling's member waits for that retirement. Push reservations and
  overlapping-open reclamation rank `Live`.
- Provider workers (inventory, hydration, raw open, changes, containers,
  mutations, scope lifecycle) are spawned through `spawn_classed`, which carries
  the operation's class and current tracing span into the task. The class
  does not cross a spawn on its own, and an unscoped worker would read as
  Interactive. Capturing the span at handoff attributes producer work to its
  issuing call. Connection drivers and long-lived workers retain independent
  lifetimes. This leaves W3C `TraceContext` propagation explicit.
- An ordinary inventory walk hands its session to a queued Interactive checkout
  before each FETCH (a band is fetched in commands of
  `INVENTORY_UIDS_PER_FETCH` UIDs; `inventory.rs` `WalkSession`), and gives it
  back to anyone, whatever class queues or none, whenever a page meets a full
  channel, and before terminal output: a walk never holds a session while it
  waits on its consumer. A consumer that reads a page and then awaits a
  Backfill or Live hydration before polling the walk again would otherwise
  wait on the walk's own session at `pool_cap = 1`. Pages go out only after a
  band's FETCH commands finished, so this costs at most one reselection per
  band. A walk without MODSEQ yields to an open only between bands, since
  within a band the fold merges unsolicited FLAGS updates for rows not yet
  emitted. It takes a session back under its own class and
  continues on its original cursor only if the reselection shows the same
  UIDVALIDITY, still sticky and not retained, and (when it began with MODSEQ) a
  MODSEQ no lower than any selection the walk saw; otherwise a full walk asks for
  a relist and a window walk fails uncertified.
- Limits: an open waits behind at most one FETCH command of a yielding walk. A
  walk on a retained selection, or on the ordinary one-shot UIDNOTSTICKY
  fallback, does not yield (giving up the selection would invalidate the ids it
  minted). The
  one-shot walk does not wait on its consumer either: a page the channel cannot
  take at once is kept in order while the walk keeps fetching, and the session
  is dropped before what was kept is sent. An open queued behind it waits for
  its remaining FETCH commands, never for the consumer, and the buffer is
  folder-sized at worst, like the UID list and flag baseline the walk already
  holds. Ending the walk to relist after the open was rejected: its UIDs do not
  survive a reselection, so each relist would meet the same queued checkout
  and never finish. A retained walk still sends while holding its lease; it is
  a long-lived session, not one ordinary work needs, and lease admission never
  waits on it (Retained selections). The missing-UIDNEXT ceiling search yields
  before each of its commands, so an open waits behind at most the one SEARCH
  already on the wire.

No published knob is removed.

Role name fallback honors the LIST hierarchy delimiter exactly. A NIL delimiter
means a flat namespace: `Projects/Sent` is an ordinary literal name and cannot
capture account Sent copies through a guessed slash hierarchy. The quota probe
uses the personal INBOX, or the first selectable personal folder in stable
mailbox order; with no personal folder it returns no quota observation.
Enterprise users expect their own usage, rather than a colleague's shared quota.

QRESYNC account policy is one pool-owned `QresyncNegotiation` value:
`NotRequested`, `Enabled`, or `Refused(QresyncRefusal)`. Refusal reasons are
`KnownBrokenServer`, `EnableNotConfirmed`, `SessionDowngraded`, and
`SelectParseFailed`, with one reason-text mapping. A QRESYNC SELECT whose
response fails to parse records `SelectParseFailed` ("QRESYNC SELECT failed
during response parsing"), so support sees that the server answered in a form
this crate could not read; a missing QRESYNC or ENABLE capability at that point
records the generic `SessionDowngraded`. Cursor description, strategy admission and new connection
dials read this same policy. Warning delivery state is protected by the same
mutex; the inventory ticket still restores a claimed warning when its output
channel closes. It represents delivery ownership, not another negotiation state.
Each connection's committed ENABLE profile remains the wire authority.

Shared-folder PermissionDenied quarantine delegates to
`AccountError::revoke_foreign_scope`, preserving the complete original error as
its source and retaining cause and diagnostic evidence. Losing a delegated folder
must leave an enterprise Outlook user's own mailbox usable. Search page cursor
refusals use `AccountError::invalid_page_cursor`: restart only the caller's walk.

## OAuth lookup and response-code diagnostics

IMAP and ManageSieve token lookups share `account::error::oauth_token_error`,
which classifies through `bifrost_net_core::token_source_account_error` - the same
owner SMTP's token lookup uses. Each carries its own leg's protocol: IMAP
lookups `Protocol::Imap`, ManageSieve lookups `Protocol::ManageSieve`, like
every other ManageSieve translation (`ImapErrorContext::sieve`). A filter
failure is never attributed to the mail session. A filter request on an account
with no ManageSieve configured is refused as `Protocol::Imap`, because no filter
leg exists to name. The internal `Error::OAuthToken` retains net's preclassified `AccountError`;
the account boundary decorates it with the caller's operation, provider and
scope without inventing an IMAP acknowledgement. A token endpoint outage or
lost refresh driver retains retry recovery; actual credential loss retains
reauthorization recovery. An enterprise user with valid credentials expects
an outage to retry without asking for a replacement password.

`types::response` owns `From<&ResponseCode>` into `ImapResponseCode`.
The latter's public `code()` owns diagnostic wire names. Both auth and status
classification derive `native_code` from that projection, including the actual
server name of an unknown extension response code. Named codes are single
telemetry tokens, so the RFC 5464 `METADATA <sub>` codes are hyphen-joined
(`METADATA-MAXSIZE`); a limit argument rides as support-only text.

## Shared role and ACL classifiers

`types/mailbox.rs::SpecialUse` owns SPECIAL-USE attribute classification and
one name fallback table. `MailboxInfo::special_use` and the folder registry
use it; the registry alone maps supported categories to `FolderRole` and
chooses a personal account target. All, Flagged and Important have no unified
folder role, but their attributes still suppress name fallback. Sent Items,
Sent Mail, Deleted Items, Junk E-mail and Junk Mail are recognized aliases.
Only exact INBOX is Inbox; NIL hierarchy delimiters remain flat.

`types/acl.rs::MailboxRights::container_rights` owns the MYRIGHTS projection.
Removal requires both `t` and `e`, matching the account's mark-and-expunge
operation: enterprise users expect removal to complete. Virtual `c` and `d`
remain preserved as wire observations but grant no authority. RFC 4314
Section 2.1.1 explicitly requires clients to ignore these letters in MYRIGHTS,
ACL and LISTRIGHTS responses; response-side expansion would invent grants
because servers include a virtual letter when any member is present. The
wire strings are retained: SETACL's optional +/- prefix is an operation,
LISTRIGHTS groups express tied grants, and RIGHTS= advertises an alphabet,
so these are not interchangeable with a granted MYRIGHTS set. Discovery
parses MYRIGHTS once into MailboxRights; containers delegate the projection.

## Selected mailbox numeric observations

SELECT assembly ignores zero UIDVALIDITY and UIDNEXT observations, preserving
an earlier nonzero value. Completion validation uses the same rule and refuses
a selection with no nonzero UIDVALIDITY, and the
account helper also refuses zero for directly constructed selections. Raw
response decoding retains wire numbers; accepting a wire sentinel does not
make it a usable mailbox epoch. Enterprise users expect a server with an
unusable epoch to fail before inventory publishes identities it cannot hydrate.

`SelectedMailbox::modseq_support` is one `ModSeqSupport` state: Unknown,
NoModSeq, or Highest with a nonzero value. `modseq()` supplies the typed
`ModSeq` to consumers. NOMODSEQ and HIGHESTMODSEQ zero both deny support;
that denial wins over contradictory positive codes in either order, including
the tagged completion. Enterprise users expect conservative concurrency
protection rather than guarded writes based on contradictory server metadata.

Mutation errors defer failure-lane selection through `targets::Verdict::SubmissionError`
until the target permit supplies its identity, then use
`ItemOutcome::from_submission_error`. A partial record uses its primary leg: an
earlier commit does not turn a later acknowledged refusal into Uncertain.

## Flag wire admission

`Flag` retains lossless observations for both FLAGS and PERMANENTFLAGS, including
Recent and the permanent-keyword wildcard. Unknown flag payloads have private
storage and are minted only by `Flag::from_imap_str`; known spellings cannot hide
inside Custom. This shared observation type intentionally retains malformed
server observations for inspection rather than rejecting a whole response.
`StoreFlag` is the validated borrowed output view: STORE and APPEND obtain it
through one conversion which excludes Recent and Wildcard and validates keyword
atoms. The connection's preliminary STORE filter and the account flag judge use
the same `Flag::is_writable` classification. Requests explicitly naming either
server-only value are Indeterminate. Observed Set equality excludes both values.

`MailboxAttribute::Inbox` preserves the non-standard Inbox attribute as a typed
observation. It does not assign an account role: only exact INBOX names do so,
matching enterprise users' expectation that primary mail remains in INBOX.

### Persisted cursor decoding

Payload header validation uses `OpaqueChangeState::open` in bifrost-types.
`CursorDecodeFault::builder` owns recovery classification: wrong protocol,
unreadable layout or malformed bytes require `SchemaIncompatible`; a readable
payload under a different scope requires `CursorInvalid` with that scope.
Account identity mismatch requires schema clearing because no retained scope can
safely consume another account's token. An enterprise user expects durable state
to rebuild without blaming the provider or silently missing mail.
Payload versions use `PayloadVersion`; change and backfill outer versions use
`TraitEnvelopeVersion`. These are separate types with explicit numeric access
for storage; existing wire values are unchanged.

## Typed SCRAM refusal recovery

`ServerStatus::Auth` carries `Option<AuthMechanism>` and an optional typed
`ScramServerError`. The shared `refusal_class()` table in `reference/sasl.md`
owns recovery: credential rejection requests reauthorization, policy refusal
blocks, protocol refusal reports a contract violation, and unavailable server
resources or unspecified errors retry. The account boundary renders mechanism
names only for support diagnostics. No SCRAM token is recovered from prose and
no IMAP response code is fabricated for a SCRAM refusal. The cancellation drain
preserves a typed SCRAM refusal rather than replacing it with a generic tagged
NO. OAuth token lookup classification remains owned by bifrost-net-core.

## Decoder ownership and routing tables

Direct untagged response dispatch in `codec/decode/response.rs` owns both
keyword recognition and parser commitment. Numbered responses retain a separate
open FETCH path. Each FETCH attribute parser chooses its failure policy at its
own match arm; ENVELOPE and BODYSTRUCTURE retain fixed-prefix validation and
unknown attributes retain the extension skip path. FETCH MODSEQ deliberately
keeps malformed numeric values absent while preserving UID and FLAGS: an
enterprise user expects usable message observations to survive optional
concurrency metadata. Broken MODSEQ delimiters still fail the recognized parse.

Numeric parsers report committed `TooLarge` failures for overflow, so list
combinators cannot hide an overflowing later member. Response-code recovery uses
that parser evidence to retain the opaque code instead of maintaining a second
list of code names and widths. The number64 ceiling uses `ModSeq::MAX`.

`codec/classification.rs` owns solicited response owner sets. Classification
and pipeline routing keys consume the same sets; keys are connected components
restricted to pipelinable commands. STATUS still correlates mailbox identity.
Both owner selection and unsolicited classification exhaustively match response
variants. `types/profile.rs::rev2_baseline_includes` exhaustively classifies
capabilities; the capability matrix tests consume that production decision.

## Validated sync requests

`types/request.rs` owns SELECT options and QRESYNC operands, plus the sync UID
FETCH request. Account and direct selection share `SelectOptions`; `SelectAccess`
names SELECT versus EXAMINE. Account callers still choose `SelectPurpose`, so
only changes reads attach cached QRESYNC state.

`QresyncParams` retains `UidValidity` and `ModSeq` through encoding. Its private
known-UID payload contains finite validated sets; sequence-match data can only
be attached after known UIDs. Validation happens at request construction rather
than by reparsing generated command operands in admission and encoding. Live
ENABLE state remains an admission check. VANISHED fetch
operands are carried by the `UidFetchWithVanished` request.

`ModSeq::new` admits only 1 through `ModSeq::MAX` (the RFC 7162 63-bit ceiling).
`ModSeqValzer` owns the same ceiling with zero admitted for UNCHANGEDSINCE.
Selected-mailbox `modseq()` refuses observations outside that positive range.
Raw response observations and persisted cursor numeric layout are unchanged.

QRESYNC cursor baselines are `UidBaseline::Complete(set)` or `Legacy(set)`.
Legacy sets are retained for lossless cursor round-trips but refused before
checkout; only an extracted complete set enters the QRESYNC runner. The current
completeness byte and both historical cursor layouts retain their meaning.
Enterprise users need re-inventory when historical membership is unavailable,
rather than a comparison against invented history.

Raw reads name their UID policy with `blob::UidPersistence`: Session for account
reads and Sticky for polling references retained across selections.

A failed LIST under a shared namespace prefix reports `ErrorScope::Namespace`
with that prefix on both the skip and its classified error. Personal mail and
other prefixes remain available, as an enterprise user expects.

## Typed search and command operands

`types/search.rs` owns the search builder and its operand tree. Typed string
operands are never scanned for search-key names or literal markers. Raw SEARCH,
SORT and THREAD operands retain CRLF/literal validation and marker re-emission;
`connection/search_validation.rs` is now only a test adapter to the codec scanner.
`as_str` and Display expose an explicit text representation; passing the builder
itself to a connection preserves its typed operands.

`types/command_options.rs` owns SEARCH RETURN options, LIST selection and return
options, STATUS request attributes and their raw parsing boundaries. Recognized
spellings become named variants, including mixed-case and outer-whitespace input.
Unknown extension options remain available and retain encoder validation.
LIST-STATUS return options retain parsed STATUS attributes. SAVE admission and
LIST response selection use the typed option identities.

FETCH commands carry `FetchItems`: typed attribute vectors reach both live and
queued admission without being flattened. Only the raw extension path uses the
FETCH grammar scan. Encoding still validates free-form BODY section syntax.
Raw pipeline FETCH already used live capability admission before this change;
the retained raw path continues to do so.

NOTIFY groups have immutable filter and event fields. Their constructor owns
message-event dependencies and filter legality; encoding reports a retained
construction refusal rather than recomputing that policy. `MessageEvents`
constructs the MessageNew/MessageExpunge pair together with optional flag and
annotation changes. The account push registration uses this bundle, and its
legality test calls the group owner. A bundle alone cannot establish all RFC 5465
legality: non-selected filters cannot request FETCH payloads and selected filters
cannot contain extension events. Those checks remain with the group constructor.
NOTIFY FETCH operands retain typed attributes or explicit raw extension syntax.

Contact and calendar primitive forwarding preserves delegate behavior, including
contact/event autocomplete overrides, directory-group list/expand, and versioned
RSVP. The shared composition owner exhaustively assigns every PIM field to mail,
contacts/directory or calendars, so a new field requires an explicit lane choice.
Versioned RSVP forwards the caller token unchanged; CalDAV can still refuse it.
An enterprise user expects the attached backend's concurrency protection and
optional operations to survive composition.

### Account error construction ownership

`UIDNOTSTICKY` describes a mailbox selection. On a failed tagged command it
leaves recovery to the tagged status. A tagged NO with only that code is
`ProviderRefused`, so a refused command does not force folder re-inventory.

`account/error.rs` owns IMAP domain error constructors and error decoration,
including malformed object ids, cursor faults, mutation refusals, search refusal,
polling and push refusal. Its armed `dead_code` lint covers these helpers as well
as wire translation. Synthetic error fixtures are in its test-only `test_support`
module. Submission has its own translation boundary, and shared account-closed,
unsupported and caller page-cursor classifications remain in bifrost-types.

A successful FETCH with no answer for the requested UID produces
`NotFound(Message)` with `Acknowledged` attempt evidence for batch hydration,
message hydration and raw reads alike, unless the reply also carried a FETCH
row without a UID; then a `UID SEARCH` membership probe must omit the UID
first, and a UID it lists is `Protocol(MissingField)`, never absence. Each retains its own operation and the
exact submitted message id. An enterprise user expects a vanished message to be
reported as absent, with the server's completed answer preserved as evidence.

Persisted QRESYNC and CONDSTORE MODSEQs must satisfy the same positive 63-bit
`ModSeq` bound as live command operands. Invalid saved values produce scoped
`SchemaIncompatible` recovery before command construction; durable state rebuilds
instead of repeatedly attempting an impossible sync command.

COPYUID partial-copy diagnostics omit message targets with zero UIDVALIDITY or
zero UID, retaining the source and destination folder targets and the committed
copy effect as incomplete identity evidence. An enterprise user expects a
partially completed move reconciled using valid identities, without fabricated
message ids. The existing 256-entry bound still limits server-controlled detail.

SMTP submission composition delegates TLS modes, submission credentials, envelope
conversion, HOLDUNTIL and recipient receipt projection to
`bifrost_smtp::submission`. The IMAP wrapper retains every existing configuration
field, login credential inheritance, account budget/meter, default From and
save-to-Sent policy. Its scripted submission connector still reaches the same
SMTP builder. Local envelope validation errors now identify SMTP as their protocol.
Submission error restamping changes only the enclosing Send or DraftSend
operation, preserving the failing SMTP/LMTP protocol. An enterprise user expects
a relay 5xx refusal to remain ProviderRefused and stop automatic retries.

SELECT option assembly propagates cached QRESYNC operand validation failures as
internal IMAP errors to the operation's classification boundary rather than
panicking. Composed contact and event autocomplete forward to their configured
account; absent composition, refusals identify `ContactAutocomplete` and
`EventAutocomplete` respectively.

### Codec and negotiation operand boundaries

NOTIFY MessageNew FETCH attributes use the same capability admission as FETCH,
for both typed attributes and raw extension syntax, at snapshot and live driver
admission. SEARCH MODSEQ construction refuses values above the 63-bit ceiling
and continues to admit zero. Gmail X-GM-MSGID and X-GM-THRID observations accept
the full unsigned 64-bit range, including the tolerated quoted form.

Pipeline routing components are computed once from the solicited owner sets
and cached; command submission only looks up the resulting key. ENABLE results
concatenate every ENABLED frame in arrival order, matching live negotiation's
adoption of every frame. Enterprise users expect callers to recognize every
mode the server enabled, rather than mistake a later frame for a refusal.

Authentication rejection diagnostics use AUTH=LOGIN for SASL LOGIN and LOGIN
for the IMAP command, sharing the offered-authentication display owner. The raw
Capability enum and its MechanismName payload remain internal through the
private types module; neither is part of the exported account surface.

### FETCH chunk identity and routed task admission

Body FETCH merge keys use the case-insensitive borrowed `SectionSpec` identity
and the exact optional origin. `None` (a whole section) and `Some(0)` (a partial
section starting at zero) remain distinct. Binary merge keys likewise include
the numeric part path and optional origin. A later non-NIL value fills a NIL
observation only at the same key; an existing payload is retained. Section wire
syntax remains lossless rather than being rebuilt from a restricted grammar.
Enterprise users expect fetched chunks to survive response folding. Draft send
folds split responses for its requested UID and requires a whole-message body,
never a partial chunk.

The private `account::scope_router` module owns `ImapFolder` construction.
Cursor routing and membership routing through `DavScopeIndex::imap_mailbox`
both return this admitted mailbox type. Inventory and changes tasks receive
that value from the entry point and consume it rather than decoding their
scope again. The raw scope decoder and typed dispatch are private to the router;
only test adapters expose their isolated classification paths. Enterprise users
expect composed DAV collections never to become IMAP SELECT or move targets.

PIM container operands also enter through `DavScopeIndex::imap_container` in
`account::scope_router`. Copy destinations, removal sources, hierarchy operands
and nested search container restrictions reject DAV-owned legacy collection ids
before issuing IMAP commands. Malformed mailbox identities retain the caller's
operation. The existing IMAP-wins collision policy remains the ownership rule.

Hydration consumes only a matching FETCH section and origin using the same
`BodySection::same_fetch_key` identity as response merging. Whole MIME requires
an empty section with no origin; previews require an empty section with origin
zero. Header selection matches HEADER case-insensitively with no origin, while
a metadata-only projection consumes no body. Unrelated payloads remain intact.
The PIM request and response paths share `body_for_hydration`; generic MIME
hydration uses the whole-message selector. Enterprise users expect the requested
message bytes rather than an unsolicited part or a chunk from another offset.

The shared `AccountOperation::skips_absent_target` policy requires confirmed
subject absence. The mutation engine cannot infer that from tagged OK on UID
STORE, COPY or MOVE: nonexistent UIDs are ignored, and absence from MODIFIED is
not evidence of existence or absence. It retains command-level acknowledged
success rather than inventing a per-UID skip from the MODSEQ cache. Missing
folders, missing destinations and UIDVALIDITY changes retain their errors;
none establishes subject absence. An Outlook user must still see a move refused
because its destination disappeared.

## Structured degradation warnings

Composed discovery preserves a delegate's classified failure on
`WarningKind::ScopeSkipped`, including its optional error scope, and continues
with healthy surfaces. Strategy warnings carry `Warning::strategy_downgrade`
(`QResyncToCondstore`, `QResyncToBasic`, `CondstoreToBasic`), so consumers can
report the effective strategy without parsing diagnostic text. UID-count
mismatches carry expected and actual counts. A refused NOTIFY setup retains its
`AccountError` on `WarningKind::NotifyRefused` while the existing fallback runs.
NOTIFY SET attributes RFC 5465 `\NoAccess` LIST rows to matching requested
folders using their typed mailbox identities. On tagged OK, each denied folder
gets a scoped `NotifyRefused` warning and invalidation. Healthy folders keep
their NOTIFY coverage, which an enterprise user expects when another folder
loses push access. On a tagged refusal, a named shared-folder permission
denial excludes that folder from future registrations at the current
subscription version. A refusal without a matching mailbox has no folder scope. If the registration
exchange reports `NOTIFICATIONOVERFLOW`, the session invalidates coverage at
account scope and ends as Lost before publishing coverage for that exchange.
A new session can re-register after the server dropped changes.

## Connection ownership and transmission evidence

`connection/mod.rs` owns the connection handle, cancellation flag, event draining
and handle liveness. `connection/config.rs` owns TLS mode and TCP keepalive;
`types/session.rs` owns `SessionState` and `types/search.rs` owns `SearchResult`.
`IdleEvent` belongs to the IDLE handle implementation. `NotifyFlags` remains in
`types/notify.rs`. Driver lifetime, retained leases and their teardown-order tests
live in `connection/driver/task.rs`; moving them preserves the rule that the driver
future and transport are destroyed before retained session permits are released.

LIST notification heuristics and ESEARCH expansion live beside their dispatch
consumers. STORE filtering delegates to `Flag::is_writable` through dispatch.
`dispatch/select.rs::SelectedMailboxBuilder::apply` owns SELECT response-code
assembly, including nonzero UID admission and conservative MODSEQ denial.

`ServerStatus` cannot carry optional or contradictory transmission evidence:
NO, BAD and authentication refusals are acknowledged by construction. BYE is a
separate fatal session-termination category whose attempt remains relative to the
active command. A transport timeout remains nonfatal to the framing classifier;
other transport losses retire the connection. Provider omissions after completion
remain reusable, while malformed responses and mid-exchange internal failures do
not. Local refusals never retire a usable connection.

A failed prerequisite uses `Error::OperationNotSent` via `for_unsent_operation`.
It preserves the helper's wire refusal and acknowledgement on its source while
reporting Unsent relative to the enclosing APPEND, COPY or mutation. Account
translation unwraps it and applies that enclosing-operation evidence after wire
classification. An enterprise user expects a refused preparatory SELECT to fail
without reconciliation for a move that was never sent. OAuth failures continue to
retain their existing endpoint classification. No error category reparses text.

Its mirror is `Error::OperationUnverified`: the enclosing operation was
acknowledged, but a helper verifying its effect failed afterwards (the removal
probe after a no-UIDPLUS plain EXPUNGE). The helper's error stays on the source;
translation applies `InFlight`, so the operation's application reads
`Uncertain` even when the helper was a server refusal, never a refused delete.

## Protocol addressing and value ownership

`SequenceSet<I>` preserves UID or sequence addressing even when borrowed from
`UidSetExpr` or `SeqSetExpr`. Connection methods, pipelines, command operands
and finite QRESYNC knowledge retain that unit. SEARCH, SEARCH RETURN, SEARCH SAVE,
SORT and THREAD each have one command variant carrying `Addressing`, selecting
sequence or UID result semantics and wire spelling. Their consumers still retain
typed result identifiers. FETCH, STORE, COPY and MOVE keep
their separate command forms: their operand types differ, and only UID FETCH
can represent the VANISHED modifier. A bare addressing flag would lose that
restriction; an addressed target retaining it would relocate the typed-set
matches into another layer. The separate forms retain those guarantees directly.

`CommandKind::UidFetch` alone supplies FETCH's historical VANISHED owner.
Sequence FETCH cannot solicit it. Both FETCH forms still share a pipeline
routing component, transitively with EXPUNGE, because their FETCH responses
are wire-identical and UID FETCH also overlaps EXPUNGE through VANISHED.

`SearchResult<Uid>` and `SearchResult<Seq>` distinguish SEARCH/SORT outputs;
`ThreadNode<Uid>` and `ThreadNode<Seq>` distinguish THREAD outputs. Their numeric
projections remain `u32` for account identity construction. A wire THREAD tree
is `ThreadNode<u32>` until its consumer supplies the command's addressing.
Legacy SEARCH observations are named `numbers`, not `uids`: the response has no
wire indicator. Raw-to-addressed THREAD conversion uses an explicit stack, since
a linear chain can be much deeper than the parser's parenthesis nesting cap.
Clone, debug formatting, equality and hashing also use explicit heap worklists,
so inspecting or copying a deep server reply cannot exhaust the call stack.
The parser constructs linear reply chains bottom-up, moving branch groups
without cloning them; nested parenthesized groups still recurse under a depth
cap. Account thread search flattens trees with an explicit stack in preorder,
omitting dummy parents. `ThreadNode::drop` drains descendants through a heap
worklist, so teardown also avoids one call frame per reply.
ESEARCH supplies its own `EsearchNumbers::Uids` or `Seqs`, with
typed nonzero MIN/MAX identities and wire ALL ranges in that addressing. A
SEARCH consumer refuses a selected ESEARCH whose addressing disagrees with its
command. This includes UID SEARCH replies without the UID marker: omission
means sequence addressing on the wire, and tag correlation alone cannot prove
that a lenient server intended UIDs. Such replies remain protocol errors.
Enterprise users must never open or mutate a different message because sequence
numbers were mistaken for UIDs. The decoder preserves the observed addressing;
it does not infer or repair it from the command.
Raw FETCH/EXPUNGE observations and contextual MODIFIED ranges remain wire values;
FETCH assembly starts with an unaddressed default before its outer parser
supplies the sequence number, so a nonzero wrapper would require a separate
partial-response type. FETCH UID and EXPUNGE sequence numbers are checked as
nonzero by the decoder; removal folding retains the raw EXPUNGE observation
without introducing a second validation boundary. Contextual MODIFIED ranges
cannot acquire addressing that the response did not send.

`CopyUid` is the common response-code and COPY/MOVE-result payload. Its range
lists retain the server's positional correspondence rather than becoming
independently normalized finite sets. A zero UIDVALIDITY observation remains
representable; `validity()` admits it to message identity construction only when
nonzero. An acknowledged copy must keep its committed folder effect even when
the server supplies unusable message detail, since retrying could duplicate mail.

`types::wire` owns mailbox encoding and literal-mode vocabulary;
`types::datetime` owns shared SEARCH/APPEND calendar validation. The codec owns
literal-marker grammar, syntax-aware SEARCH capability/validation methods and
pipeline routing components. Protocol types have no production imports from
codec, connection or account. Connection classification consumes NOTIFY flags
from their type owner, and root errors name the type-owned session state.

`FetchResponse::merge` owns protocol observation folding and its section/origin
tests. Account hydration delegates to that method and retains its account result
checks. `account/mailbox_identity.rs` owns the `~imap-wire:` identity envelope,
its decoding and account ordering; the protocol name exposes only its cached
wire identity. Existing account ids and persisted envelopes retain their bytes.


## Protocol lints and test ownership

`types/`, `codec/` and `connection/` enable `warn(dead_code)` below the
crate-wide allowance. Connection command adapters used only by hermetic
transcripts and compression support compile only for tests. The pipeline is
an explicit `allow(dead_code)` exception: shared-folder discovery drives it
through `my_rights_batch`, and the typed builder methods without an account
caller yet are kept and exercised by the pipeline tests. Protocol builders that support commands
beyond the account strategy have local exceptions with their reasons. The
backing-free FETCH parser adapter and address-marker inspection helpers compile
only for tests. Unused backing-free untagged parser adapters, address constructors
and the redundant `MailboxInfo::special_use` wrapper are removed; the live
SPECIAL-USE classifier remains `SpecialUse::classify`, shared with the registry.
All these types remain internal; the exported account and polling surfaces are
unchanged.

Connection transcripts live in `connection/tests/`, grouped by admission,
APPEND, authentication, SELECT, LIST, events, FETCH, IDLE and lifecycle. Withdrawal
and capability-refresh transcripts have separate modules. The tests beside
admission, protocol state, wire framing, event classification and dispatch stay
with those existing owners. Upgrade tests are named `capability_refresh_tests`.
Decoder tests live in `codec/decode/tests/` by grammar family, and encoder tests
in `codec/encode/tests/` by command family, strings and validation. Shared codec
fixtures stay in each test module's root; BODYSTRUCTURE generators stay with
their grammar tests. Existing test bodies and hermetic transcripts are preserved.


## Shared credential storage and TLS defaults

IMAP, ManageSieve and SMTP submission use net's common `Credentials`. Passwords
use `bifrost_sasl::Secret`; `SubmissionCredentials` is the same type, so inherited
and overridden submission credentials clone directly without plaintext extraction.
OAuth sources retain their shared identity and live rotation behavior.
`TlsMode`, `ManageSieveTlsMode`, `SubmissionTls` and SMTP `PortTls` name one net
type. `None` denotes plaintext. The net-owned `TlsService` port table preserves
IMAP's 993/143 and ManageSieve's 4190 for every mode; submission uses 465/587.
Explicit ports and authentication policy remain protocol-specific.

Factory opens share the Net bandwidth registry's separate physical-session
budget by account id, including primed connects and driver tails from failed or
cancelled opens. Pool close cancels local waiters without closing the shared
semaphore. The shared registry serializes admission per account and reserves the
replacement's primed-session permit before retiring anything. A spare permit is
taken directly. At the cap, admission checks every live pool sharing the budget
in registration order, claiming one parked or returned member before retiring
it under bounded LOGOUT and handing its capacity to the queued open. It never
retires a checked-out or dedicated push session. Losing member waiters return
concurrent handoffs through the normal pool return path. Only one member is
retired per open, even when several pools have idle capacity. Pools stay open
so they can redial if replacement fails. If no capacity becomes available within
one `command_timeout`, admission returns an Unsent transport timeout without
closing any pool. Enterprise users expect reconnect to respect the provider
limit while ongoing work and push remain available.

Session replacement coordination lives beside the account session semaphore in
Net's bandwidth registry. An admission mutex serializes factory open capacity
decisions and permit handoff decisions. After claiming a member, admission keeps its queued
semaphore acquisition and releases coordination before bounded LOGOUT. A spare
permit likewise releases coordination immediately. No network I/O runs under
that mutex: connect, server-ID probing, IMAP discovery and DAV discovery all
run unlocked.
A separate short pool-list mutex protects ordered weak references to every
pool, including overlapping incarnations, rather than only the latest pool.
Registration takes only that pool-list mutex and wakes pending admission so a
pool completed during a capacity wait becomes a reclaim candidate. Rebuilding
candidates preserves registration order and returns losing handoffs normally.
An enterprise user expects slow discovery not to time out another open that
has available connection capacity. Dead registrations are pruned on the next open. Reclaim
waiters retain pool internals, not the registered pool owner, so dropping a pool
while reclamation waits cannot keep its registration alive; an already returned
member can still finish the in-flight handoff safely. Cancellation removes
waiters and returns any handed-off member. Waiting for the coordination lock
and capacity each has a command-timeout bound. Driver tails retain their
permits until exit, including cancelled reclamation and failed replacement.

Ordinary checkout prefers a local return or an available permit. Once queued
on the shared semaphore, it can also claim a parked member from another pool
using that budget. Registration and parking wake waiting checkouts. A return
in the other pool still goes to its oldest local waiter before it can park.
The checkout retires the claimed member with bounded LOGOUT and waits for its
turn on the semaphore to dial under its own credentials, connection settings
and QRESYNC policy. The existing driver keeps its permit through exit. This
lets an enterprise user continue work in the older account when the newer
one holds the only idle capacity, without interrupting a checked-out, push or
retained session or carrying another instance's negotiated state across.

Fresh reservations for push and selected-member replacement use the same
sibling reclamation after checking for a permit and local capacity. They
retire a parked sibling through bounded LOGOUT and driver exit, then acquire
a permit in semaphore order. This lets push resume on an older account even
when newer instances are holding the idle sessions.

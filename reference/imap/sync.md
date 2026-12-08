# Sync: identity, inventory and changes

This page covers how IMAP sync identifies messages and folders, walks a
folder's inventory, plans and redeems UID partitions, runs the QRESYNC,
CONDSTORE and Basic change strategies, ties state to the RFC 6855 message
view, and wakes folders from evidence data commands saw. Folders whose UIDs
are not sticky use retained selections instead, on
[retained.md](retained.md). The engine side (scope lineage, backfill,
retirement) is in [sync.md](../sync.md).

## Object ids

Message ids and thread handles are account-scoped strings with a
byte-counted folder field:

| Spelling | Meaning | Minted |
|---|---|---|
| `imap4:<len>:<folder>:<view>:<uidvalidity>:<uid>` | wire-epoch message, with its view code | yes |
| `imapthread4:...` | search snapshot thread handle, with its view | yes |
| `imap3:<len>:<folder>:<generation>:<uidvalidity>:<uid>`, `imapthread3:...` | retained selection ([retained.md](retained.md#identity)) | yes |
| `imap2:`, `imapthread2:` | escaped folder identity, unknown view | decoded only |
| `imap1:`, `imapthread1:` | folder decoded literally, unknown view | decoded only |
| `imappart3:...` | part handle; `imappart2` decodes its folder literally | see [mail.md](mail.md#part-handles) |
| `imapnative2:<kind>:<key>` | native conversation handle | see [search.md](search.md#native-thread-handles) |

`imap4` and `imapthread4` require a view code of 1, 2 or 3; `imap3` requires
a canonical 32-digit lowercase hex generation. Ids of unknown view still
decode, as state no door redeems (see [Message views](#message-views)).

Object ids, thread handles and part handles share the byte-counted field
parser and the legacy-literal versus wire-identity folder decoder in
`envelope.rs`, and their integer fields share the nonzero decoder:
`decode_object_id` and `decode_thread_id` reject a 0 UID or UIDVALIDITY as
`Request(Malformed)`. The crate never mints 0, and admitting one would leak
into fabricated outcomes downstream.

An outcome answers under the id as submitted. `DecodedObjectId` keeps the
submitted string, and batch lane ids, not-found error scopes,
`HydratedObject.id` (and its metadata entry) and `message_hydrate`'s result
echo it rather than re-encoding. Consumers correlate by exact string; the
decoder accepts spellings the encoder never mints (leading zeros, historical
prefixes). Decoded ids and the public polling reference share `MessageRef`
(mailbox name, `UidValidity`, `Uid`), which part handles reuse; thread
snapshots and committed mutation membership use the finite `UidSet`.

## Cursor envelope

`envelope.rs` encodes `FolderCursor` (`QResync`, `Condstore`, `Basic`, and
`Held` for a retained selection) into `OpaqueChangeState`
(`encode_cursor_in`, `decode_viewed_cursor`). Wire-epoch cursors are wrapped
with their view: `MAGIC, 7, view code`, then the inner tag and fields.
Inventory positions (tag 5) and Basic repair baselines (tag 6) are described
below. Persisted cursor bytes keep their layout and singleton sentinel.

Decoding (`OpaqueChangeState::open` for the header, then
`CursorDecodeFault::builder`) classifies:

| Fault | Recovery |
|---|---|
| wrong protocol, unreadable layout, malformed bytes | `SchemaIncompatible` |
| readable payload under a different scope | `CursorInvalid` with that scope |
| another account's token | schema clearing |
| zero epoch, MODSEQ outside 1 to `ModSeq::MAX`, reversed range | scoped `SchemaIncompatible`, before any command |

No retained scope can safely consume another account's token, and an invalid
saved MODSEQ would otherwise retry an impossible command forever; an
enterprise user expects durable state to rebuild without blaming the
provider. `envelope::schema_incompatible` keeps its fixed `EstablishCursor`
operation whichever call noticed. Payload versions use `PayloadVersion`;
change and backfill outer versions use `TraitEnvelopeVersion`.

QRESYNC baselines are `UidBaseline::Complete(set)` or `Legacy(set)`. Legacy
sets round-trip losslessly but are refused before checkout with
`CursorInvalid` (`RestartScope`), so the engine re-establishes membership
through inventory: current server membership is never substituted for missing
history.

## Message views

RFC 6855 section 7 (kept by RFC 9755) lets a server show a session that has
not enabled `UTF8=ACCEPT` a different message set (hidden internationalized
messages, downgraded surrogates, legacy-only notifications with UIDs of their
own) and asks a client that changes view to discard its cache even under an
unchanged UIDVALIDITY. The account persists its view as `WireView` (published
as `ImapMessageView` by `bifrost-types`):

| View | Code | Session |
|---|---|---|
| `Legacy` | 1 | modified UTF-7, no `UTF8=ACCEPT` |
| `Rev2` | 2 | IMAP4rev2 active without `UTF8=ACCEPT` |
| `Accept` | 3 | `UTF8=ACCEPT` enabled |

The three stay distinct: nothing guarantees a rev2 session without
`UTF8=ACCEPT` sees the same messages and representations as one with it.

### Pinning the view

Before discovery lists a folder, the factory brings the primed connection to
`UTF8=ACCEPT` through `pool::enable_utf8_accept` whenever `UTF8=ACCEPT` or
`UTF8=ONLY` is advertised with ENABLE. It is not configurable: drafts and Sent
copies are filed with the bytes that were sent, which can have UTF-8 header
fields, and RFC 6855 section 4 obliges a `UTF8=ACCEPT` server to refuse such
an APPEND from a client that has not enabled it, so the user would see the
send succeed and the Sent copy go unfiled. It is its own ENABLE, separate from
QRESYNC, so one refusal cannot sink the other. A completed refusal on a
reusable connection keeps the connection; the view pinned is whatever its
committed profile holds (an `* ENABLED` adopted before the refusal still
counts), so normally `Legacy`, or `Rev2` on an active IMAP4rev2 session.

The factory then pins the committed `Utf8View` (effective wire mode and
whether `UTF8=ACCEPT` is enabled) after QRESYNC negotiation and before
listing folders. `Pool::dial` sends `ENABLE UTF8=ACCEPT`
only when the view has it and, after all initialization, retires any member
whose view differs with `ProviderFailure::Protocol` rather than hand it out. A
legacy account never enables it later, even where it would succeed. One
member in another view could make mail vanish, because the changes path
infers removal from absence. A dial whose committed view differs from the
pinned one is retired; later dials succeed only when they reach the pinned
view, so a server that stops granting ENABLE leaves the account without new
sessions until one does or the account reopens. A driver whose view
changes mid-session retires
([connection.md](connection.md#the-message-view-check)). On an enabled
account the raw `provider_query` meets the encoder's refusal of a leading
`CHARSET`, as on every rev2 connection (RFC 6855 section 3).

### Where the view is recorded and redeemed

Everything wire-epoch the account mints carries its view: `imap4` ids,
`imapthread4` handles, folder cursors and the inventory positions they wrap,
`imapsearch4` continuations, the poller's `ImapMessageRef`,
`FolderObservation` and `UidScan`, and the UID partition plan, windows,
checkpoint keys and ledger coverage. Held (`imap3`) state has none: its
generation is drawn per open and never survives one. The view is part of the
identity generation, so a folder walked in another view begins a new
lineage, and the engine retires every edge of the old view: the consumer
drops and re-downloads the folder, which is the RFC's cache discard.

State of another view, and state written before views were recorded (unknown
view: rev2 accounts minted it in UTF-8 before enabling `UTF8=ACCEPT`, and the
first build that enabled it minted under `Accept`), classifies under its own
generation but is redeemed nowhere:

| Door | Answer to another or unknown view |
|---|---|
| changes cursor | `CursorInvalid` with `RestartScope` before any command, so the other view's absences never read as removals |
| inventory position | stays a position; its resume stream terminates with the same restart |
| UID partition window | same restart, before any command |
| consumer rebaseline | refused |
| `admits` (hydration, reads, mutations, draft send) | refused |
| raw read, poller `fetch_raw` | `RawMessage::ViewChanged`, before any selection |
| poller `list_uids` | `GenerationChanged` after its EXAMINE, so a selection failure can surface first |
| snapshot thread handle | members keep the handle's view, so they are refused member by member |
| search continuation | refused whole |

Accepted cost: every account relists every folder once when its view is
first recorded, including one that stays `Legacy`, since its stored state is
of unknown view. A folder's cached rows retire when its fresh establishment
reaches the consumer; an unopened folder retires them when it next does. An
enterprise user whose account changes view sees each folder refresh once,
never mail that silently vanished or a surrogate kept for good.

## Identity generations

Every inventory page and completion, full walk or UID window, sets `identity`
to the generation of the walk's one selection, recorded before the first
event so an empty walk names it too. `Account::identity_generation`
classifies any object id the decoder accepts into `MembershipScope::Folder`
and its generation, and `cursor_identity` does the same for a folder cursor
or inventory position. Ids, cursors and stamps share one encoding
(`envelope::selection_identity`):

| Selection | Generation bytes |
|---|---|
| wire epoch | `0xFE`, the view code, the UIDVALIDITY big-endian (`viewed_identity_generation`) |
| retained | `0xFF` plus the 128-bit generation |
| state of unknown view | the bare four-byte UIDVALIDITY (`identity_generation`) |

These feed the consumer retirement contract in
[sync/stream.md "Identity generations"](../sync/stream.md#identity-generations).

## Inventory

Inventory keeps one selection and walks descending bands of 65,536 UID
positions, freezing the ceiling at SELECT UIDNEXT minus one; UIDNEXT 1 sends
no FETCH. When UIDNEXT is absent (only an old or broken server omits it),
`UID SEARCH RETURN (MAX) ALL` supplies the maximum where ESEARCH is
available, accepted only when UID-addressed, uncontradicted and with no
skipped option (no MAX is then zero); otherwise a band-splitting UID SEARCH
series does, each command after the walk's yield point
(`WalkSession::search_ceiling`). The ceiling only bounds enumeration; the
cursor keeps the selection's own baseline. If a numeric ESEARCH answer
exceeds the expansion cap, inventory and Held polls retry membership in
smaller finite UID bands, so an oversized folder stays walkable without
accepting a partial baseline.

Non-final bands flush their pages even when sparse, checkpoint-free except
for the resume position: an enterprise user expects later-assigned mail
promptly. Response order in a band follows the first observation for each
requested UID; the walk folds split FETCH rows before publishing a band and
ignores UIDs outside it, so each message is one complete record. The
known-UID baseline and object obligations stay complete across the walk, and
only terminal completion publishes and commits the cursor, so a failed band
cannot commit a partial baseline. Bounded requests do not bound baseline
memory. A windowless UIDNOTSTICKY inventory walks the retained way
([retained.md "Minting lanes"](retained.md#minting-lanes)).

Inventory entry conversion requires FLAGS and a nonzero UID. A response for a
known UID that lacks FLAGS fails only that message: no entry is emitted, and
an `InventoryObligation::Object` keyed by its id, with the `MissingField`
error, degrades that page's and the walk's `Done` coverage, so the engine
keeps the message's prior state and repairs it by id instead of treating it
as gone. Responses without a nonzero UID are ignored. An explicit empty FLAGS
list is a valid observation. An enterprise user expects missing server data to
keep cached flag state, not clear it.

Inventory commits its in-memory cursor only after its final batch (when
nonempty) and terminal checkpoint have entered the output channel; a failed
send leaves the previous hint. The in-memory cursor is a hint for later
SELECTs; the engine's cursor is the durable checkpoint.

### Walks yield their session

An ordinary inventory walk hands its session to a queued Interactive checkout
before each FETCH (a band is fetched in commands of
`INVENTORY_UIDS_PER_FETCH` UIDs, `WalkSession`), and gives it back to anyone,
whatever class or none, whenever a page meets a full channel and before
terminal output: a walk never holds a session while it waits on its
consumer. Otherwise a consumer that reads a page and then awaits a hydration
would wait on the walk's own session at `pool_cap = 1`. Pages go out only
after a band's FETCH commands finish, so this costs at most one reselection
per band. A walk without MODSEQ yields to an open only between bands, since
within a band the fold merges unsolicited FLAGS for rows not yet emitted.

A walk takes a session back under its own class and continues on its
original cursor only if the reselection shows the same UIDVALIDITY, still
sticky and not retained, and (when it began with MODSEQ) a MODSEQ no lower
than any it saw; otherwise a full walk asks for a relist and a window walk
fails uncertified. An open waits behind at most one FETCH of a yielding walk;
the missing-UIDNEXT ceiling search yields before each command. Walks on a
retained selection or on the one-shot UIDNOTSTICKY fallback do not yield,
since giving up the selection would invalidate the ids they minted (see
[retained.md](retained.md#minting-lanes)).

### Cold-start order

`discover_cursor_scopes` lists the personal Inbox first, then the other
folders in account order, since the engine starts establishment in discovery
order. `establishment_concurrency` is the data sessions push leaves
(`session_cap` minus the push carve-out) less one, at least one: a walk pins a
session for its length, and one session stays for live polls of established
folders. At the defaults (four sessions, two for push) that is one walk at a
time. It is a ceiling, not a reservation: retained selections and other work
draw on the same sessions, and composed DAV scopes count against the ceiling
too, though they use their own HTTP transport.

### Inventory resume

A full walk of a sticky folder whose selection reports a MODSEQ offers a
resume position on the trailing page of each completed band: an
`envelope::InventoryProgress` (cursor tag 5) with the cursor the original
selection gives, the UIDs walked so far and the next UID. The engine persists
it once the consumer acknowledges the page, and `inventory_resume_stream`
accepts it I/O-free: the walk and its task start at the stream's first poll. A resumed walk re-SELECTs, continues below the saved
band, and ends on the original selection's cursor with both passes' UIDs, so
the first changes pass reads the skipped prefix's flag changes and expunges
from the original MODSEQ. Sticky UIDs never change and new mail takes UIDs
above the original UIDNEXT, so the skipped prefix holds nothing unseen. A
different UIDVALIDITY, a folder no longer sticky, or a MODSEQ that went
backwards restarts that folder only.

Basic folders offer no position, since nothing would report a flag change in
the skipped prefix; nor do retained or partition walks, or a band that leaves
no trailing page. A resumable walk cuts its obligation ledger just before a
checkpointed page is sent, so that page has exactly the debt of the prefix it
certifies and a checkpoint-free page has none: the engine records durable
debt only for a checkpointed page. `decode_cursor` refuses a position as
`CursorInvalid` for its folder, so a position handed to `changes_stream`
relists the folder rather than resetting the account. `cursor_identity` reads
a position's UIDVALIDITY.

### Consumer rebaseline

The installed change cursor identifies the repair domain as one sticky folder
under its UIDVALIDITY; a complete sweep replaces the consumer's membership for
the whole folder, edges from older generations included. Composed DAV scopes
delegate to their account. Repair runs the descending inventory on one
EXAMINE and checks UIDVALIDITY before emitting. Sticky UIDs below UIDNEXT can
only disappear, so when the distinct fetched count equals EXISTS, every
member was fetched. These leave the attempt incomplete: a missing row that
leaves a count gap, a missing UIDNEXT on a nonempty selection, a yield before
enumeration finishes, or an entry that cannot be represented. Held cursors
and other views are refused.

Repair pages have no positions. A complete `Done` offers a change cursor
whose known set is exactly the repair sightings; QRESYNC and CONDSTORE keep
the selection's MODSEQ. Basic repair uses cursor tag 6; its first successful
live poll invalidates every surviving sighting's flags while diffing
membership, then checkpoints in the Basic shape, which keeps the flag refresh
owed across a restart without MODSEQ. A message seen only by repair and then
expunged disappears on the next live continuation. Repair stages its cursor
for the engine splice and leaves partition-planning baseline to the live
continuation.

## Inventory partition planning and redemption

First inventory stays `EstablishViaInventory`: the complete bounded walk,
publishing its cursor only at terminal completion, never an early `Ready`.
Passes that reach the backfill orchestrator, resumed stored-cursor scopes
included, can use UID partitions instead.

### Planning

`ImapAccount::select_walk` records successful SELECT and EXAMINE observations
in `FolderEntry::observe_selection`. The hint is local to this account
incarnation: LIST supplies none and storage does not restore it, so on resumed
attach `inventory_partitioning` returns `Full` until some lane selects the
folder through this path. Planning adds no round trips. Missing UIDNEXT or
UIDNOTSTICKY clears the hint and plans `Full`.

The registry records UID stickiness as unobserved, sticky as of the last
successful selection, or not sticky; a selection without UIDNOTSTICKY records
sticky even without a usable ceiling, promising nothing about UIDVALIDITY.
Attempts are numbered before awaiting selection, so older completions cannot
overwrite newer ones, and failed attempts publish nothing. Observation and
ceiling update together under one lock on the entry, so a recreated folder
starts unobserved. Cached stickiness never replaces live epoch validation.

`FolderEntry::inventory_partitioning` advertises `UidRange` with the pool's
view, the observed UIDVALIDITY and a ceiling of at least SELECT UIDNEXT minus
one, raised to the maximum UID of the registry's completed same-epoch
baseline, since later SEARCH or FETCH can find arrivals above SELECT's
ceiling. A baseline epoch disagreement plans `Full` until recovery. An
enterprise user expects unchanged mail from the stored baseline to stay
eligible for backfill rather than disappear behind an underestimated ceiling.

### Redemption

`inventory_partition_stream` redeems a half-open `InventoryPartition::Uid`
window:

1. Refuse a window of another view than the pool's (scoped `CursorInvalid`,
   `RestartScope`) before any command: under one UIDVALIDITY another view may
   hide mail the planning view showed.
2. Select once. A mismatched epoch or UIDNOTSTICKY terminates with the same
   restart before FETCH, empty windows included: coverage must never certify
   UIDs that now name different messages.
3. Issue descending `UID FETCH` bands within `from:to-1` (a zero lower
   endpoint becomes UID 1; the exclusive endpoint `u32::MAX + 1` needs no
   wildcard). Empty windows validate the epoch and complete without FETCH.
   Responses outside the window are ignored, and tagged completion stays
   authoritative before `Done`.

Partition pages and completion carry epoch-scoped UID coverage, the view, and
object obligations, but no change checkpoint; they neither accumulate a
baseline nor write a cursor, and the engine owns backfill progress. Higher
windows mean later-assigned mail, with server-defined order inside a window,
not strict date order. Windows keep the orchestrator's inventory-versus-live
publication ordering limitation: epoch validation does not suppress stale
inventory after a live removal (see
[sync/backfill.md](../sync/backfill.md), "Completion integrity across consumer
replacement").

## Change strategies

`changes_stream()` picks the sticky-folder diff strategy from the cursor.
`ChangePlan::for_cursor` is shared by cursor description and changes
admission: an incomplete QRESYNC baseline is refused before checkout whatever
the session policy, and its descriptor is None/Expensive with no freshness
rather than advertising a run that cannot execute. Complete cursors use
QRESYNC while enabled, CONDSTORE for either MODSEQ cursor when QRESYNC is
disabled, and Basic for Basic.

### QRESYNC

`QResync { uidvalidity, modseq, known_uids, known_uids_complete }`: the
QRESYNC SELECT supplies VANISHED and changed-FETCH data since the MODSEQ; no
second `UID FETCH ... CHANGEDSINCE ... VANISHED` is issued. The known-UID
parameter can restrict SELECT responses to the old baseline (RFC 7162 section
3.2.5.1), so a live count that disagrees with EXISTS triggers `UID SEARCH ALL`
and a membership diff before checkpointing; a failed SEARCH cannot advance the
cursor, and a successful one keeps SELECT's HIGHESTMODSEQ so concurrent
changes stay eligible. VANISHED ranges are subtracted from the known set
before removals are emitted, so unknown UIDs and coalesced holes produce
nothing. VANISHED and FETCH may name the same UID on non-conformant servers;
the stream deduplicates so a message never surfaces as both expunge and
update (`record_fetch_change`, `fetch_change_seen`).

### CONDSTORE

`Condstore { uidvalidity, modseq, known_uids }`: a bounded streaming flag diff
via `CHANGEDSINCE`, and expunge detection by UID-list diff. `CHANGEDSINCE`
returns arrivals too, so a UID absent from `known_uids` is not `Updated`; the
baseline diff reports it `Added`, once. A UID is announced `Updated` once per
pass across flushed pages, though every row still records its MODSEQ. The
FETCH receiver and command future are driven together, and the future stays
authoritative ([protocol.md](protocol.md#streaming-fetch)).

### Basic

`Basic { uidvalidity, uidnext, known_uids }`: UID-list diff for additions and
expunges. When SELECT returns the cursor's unchanged nonzero UIDNEXT and
EXISTS equals the baseline count, the snapshot is reused and `UID SEARCH ALL`
skipped, unless a SELECT row the selection provably reported names a UID
outside the baseline. The live set decides membership: a server-authored
`changed_messages` UID in both baseline and live set is `Updated` (once per
pass); any other UID is no change here (an arrival is `Added`, a baseline UID
gone is `Removed`), and none invalidates the cursor. A MODSEQ is recorded only
for a live UID.

Rows the selection could not delimit from a previous mailbox
(`SelectedMailbox::changes_ambiguous`: a prior selection of another mailbox,
or of this one under another or unknown UIDVALIDITY, and no `[CLOSED]`) are
hints like a pending flag check: they count only with FLAGS, record no MODSEQ
and never disprove the skip. A QRESYNC pass given such a replay does not
consume it and continues as CONDSTORE on the same selection.

Without CONDSTORE, a flag change another client made is reported only when
this account's sessions saw it announced (a pending flag check, below), and
otherwise can go unobserved until re-inventory. `CursorDescriptor` has no
flag-freshness field, so consumers cannot tell this limit from a current flag
view.

### Leaving the previous mailbox

To keep undelimited switches from happening, every account SELECT on a
session selected on another mailbox, on a server that does not promise
`[CLOSED]`, first leaves it (`ImapConnection::deselect_before_switch`):

1. UNSELECT where advertised
2. else CLOSE when EXAMINE opened the selection (RFC 3501 section 6.4.2: it
   removes nothing there)
3. else (read-write without UNSELECT, or a refused UNSELECT) an EXAMINE of a
   random name (`bifrost-deselect-` plus 128 random bits, marked as a probe):
   RFC 3501 section 6.3.1 says a failed SELECT or EXAMINE leaves nothing
   selected, and its implicit close expunges nothing

The probe's tagged NO establishes the deselection, and because the name
cannot exist the driver releases what the command read before the NO as the
old mailbox's evidence, as a `[CLOSED]` would. An enterprise user expects
another client's flag change to show, at one round trip per switch on such
servers. A probe the server unexpectedly opened is an ordinary undelimited
switch and is closed again when its answer validated. A probe answered BAD,
or a refused CLOSE after a probe that opened, stays a legacy switch that loses
the previous mailbox's rows; both are server misbehaviour and the session is
kept.

### Ending a pass

All three strategies emit at most `BATCH_ITEMS` changes per page. A validated
sticky-folder continuation ends on `CaughtUp` with its checkpoint even when no
batch was needed; its lower bound is sampled before EXAMINE. QRESYNC replays
from the incoming MODSEQ and CONDSTORE drains CHANGEDSINCE before reconciling
membership; both keep EXAMINE's MODSEQ for the next replay. Basic certifies
membership from the validated EXAMINE and unchanged UIDNEXT and EXISTS, or
from the SEARCH diff. A UID-count mismatch or an unresolved flag check on a
MODSEQ strategy keeps the ordinary `Done` checkpoint without a frontier, and
retained polls end on `Done`, since their identities cannot validate a
sticky-folder repair. An enterprise user expects a quiet folder to validate
after reopening without letting an incomplete observation certify its
continuation.

The folder entry's in-memory cursor is committed after the channel accepts the
terminal checkpoint and any preceding pages.

## QRESYNC negotiation

If `enable_qresync` is set and the server advertises QRESYNC (an exact match,
not a suffix), the factory brings the primed connection to QRESYNC through
`pool::enable_qresync`, the same initialization every dial runs. The account
policy is seeded from that member's committed profile
(`ServerProfile::enabled("QRESYNC")`), never ENABLE's return value: a server
that echoes `* ENABLED QRESYNC` and then refuses has still changed its wire
behaviour. A member not enabled continues CONDSTORE-only with a one-shot
`OperatorAttentionNeeded` warning; advertising without ENABLE, or refusing
it, lands there too.

The policy is one pool-owned `QresyncNegotiation`: `NotRequested`, `Enabled`
or `Refused(QresyncRefusal)`, with reasons `KnownBrokenServer`,
`EnableNotConfirmed`, `SessionDowngraded` and `SelectParseFailed` and one
reason-text mapping. Cursor description, strategy admission and dials read
it. The one-shot warning is emitted by the inventory walk, not the changes
stream, which reads the non-consuming `qresync_negotiation_reason()`. The
warning is restored if the inventory task ends with its output channel
already closed, the only case where it provably reached nobody. Warning
delivery state shares the policy's mutex.

QRESYNC is a property a connection is born with. ENABLE is legal only before
any selection (RFC 5161 section 3.1), and inventory and PIM primitives select
without a cursor, so affinity routinely hands a QResync run a member that
already selected the folder. Hence:

- The policy (`ImapAccount::qresync_enabled`) decides only whether new work
  requests QRESYNC. Whether a connection does QRESYNC is its own committed
  profile, and wire interpretation reads that or the response form, never the
  policy. `disable_qresync_for_session` stops new requests and dial-time
  ENABLEs; it cannot undo members already enabled (RFC 7162 section 3.2.3),
  and nothing needs it to.
- `Pool::dial` registers a member and, while the policy is set, runs
  `enable_qresync` before handout, negotiating only when the profile supports
  QRESYNC and ENABLE. A completed refusal admits the member as its committed
profile stands (normally non-QRESYNC);
  an ENABLE that times out or a dead connection retires it without LOGOUT, as
  does a pool closed during the dial.
- `select_for_sync` never issues ENABLE. It sends QRESYNC parameters only when
  the options have them and the connection has QRESYNC enabled, and reports
  `QresyncOutcome` (`Used`, `NotRequested`, `NotEnabledOnConnection`) decided
  when the command was built. Cached QRESYNC operand validation failures
  propagate as internal errors to the classification boundary rather than
  panicking.

### Runtime downgrades

- A QResync run whose SELECT did not use QRESYNC is validated (UIDVALIDITY,
  NOMODSEQ, MODSEQ reset) and continues as CONDSTORE on the same checkout
  (`run_condstore_from_selected`) with one `StrategyDowngraded` warning. Every
  CONDSTORE run mints its next cursor through `cursor_from_select`, the rule
  inventory uses, so with the policy set and persistent MODSEQ the checkpoint
  is a QResync cursor at the SELECT's HIGHESTMODSEQ over the complete SEARCH
  snapshot; one member's shortfall never demotes the folder for good.
- A QRESYNC SELECT response that fails to parse records `SelectParseFailed`,
  calls `disable_qresync_for_session()` once, discards the pooled connection
  and retries on CONDSTORE. A missing QRESYNC or ENABLE at that point records
  `SessionDowngraded`.
- A mailbox answering a QRESYNC or CONDSTORE SELECT with `[NOMODSEQ]` finishes
  as Basic on the same connection, consuming that SELECT's changed-message
  FETCH data rather than discarding it.

Warnings carry `Warning::strategy_downgrade` (`QResyncToCondstore`,
`QResyncToBasic`, `CondstoreToBasic`), and UID-count mismatches carry
expected and actual counts. `EngineDirective::DowngradeStrategy` means "all
strategies exhausted", which IMAP never derives at runtime since Basic is the
universal fallback; the `strategy_failure` helper is wired and tested so the
directive is producible.

## Scope wakes from data commands

Two routes feed `Account::scope_wakes` from data commands (`account/wakes.rs`).
The channel is shared with retention wakes
([retained.md](retained.md#rotation)).

### Responses no command kept

Only push sessions read their event queue, so a pooled data session or a
retained selection publishes what reaches its event sink (a declined FETCH
during a SEARCH, a FETCH during NOOP, what a failing consumer surrenders) as
evidence (`connection/evidence.rs`), attributed per response at the read loop
to the selection it belongs to. `ProtocolState` computes that provenance in
wire order; the driver publishes through an `EvidenceSink` the pool installs
on every session it registers, so delivery does not depend on who holds the
session or whether the command succeeds, and backpressure loses nothing. A
checkin discards the event queue as hygiene; logging raw server text would
bypass the diagnostics consent tiers. Provenance:

- **Outside a SELECT or EXAMINE**: the current selection, by UID when it is
  validated, sticky and its UIDVALIDITY known, else by folder alone; with
  nothing selected, nothing.
- **During one**: a response after `* OK [CLOSED]`, or with nothing selected
  before, is the target's, resolved at the tagged completion (by UID when the
  result validated, by folder alone when the SELECT was refused or failed
  validation, since the server may have selected it). A response before
  `[CLOSED]` is the previous selection's when the server must send the
  delimiter (QRESYNC enabled, rev2 active, or CONDSTORE or QRESYNC advertised,
  RFC 7162 section 3.2.11) and the target differs; it is published when read,
  since the SELECT consumer reclassifies only at finalize. Where the delimiter
  was not promised (or the reopen is the same mailbox) but arrives, the
  earlier responses are published under the previous selection when the
  `[CLOSED]` is read, not at completion, which a BYE may never reach; through
  that phase the state holds only a changed bit and the UIDs that had FLAGS,
  released as one change whose flag checks precede its wake. With a previous
  selection and no `[CLOSED]`, a response may be either mailbox's and
  publishes nothing, except on a same-mailbox reopen, where it wakes the
  folder. A response read while the SELECT waits for a literal `+` is the
  previous selection's for certain. A BAD after an observed `[CLOSED]`
  deselects.
- **A SELECT's own FETCH rows** are its result
  (`SelectedMailbox::changed_messages`) only for a caller that reads them.
  `SelectOptions::changes_as_events`, set for every purpose but a changes
  pass, reclassifies them as events under the opening's provenance: another
  client's flag update reported while a hydration or mutation opens the
  folder is evidence, not swallowed.
- **What counts**: a FETCH row with a UID is evidence, and a flag check when
  it has FLAGS; a sequence EXPUNGE and a live VANISHED are evidence; a
  UID-less FETCH and `VANISHED (EARLIER)` are not.
- **Count guard**: EXISTS and RECENT are news only when they differ from the
  count the session knows. The EXISTS baseline is the opening's last EXISTS
  adjusted in wire order by every EXPUNGE and live VANISHED; RECENT is its own
  last value. A server repeating the same EXISTS never wakes, an unknown
  baseline is never news, and our own APPEND or COPY into the selected folder
  wakes it once.

### What a command's own consumer claims

When a response inside a data command, on a session the operation selected
on the folder (a retained selection leased for it counts), names a message
outside the command's operand, the account wakes that folder:

- a flag or destroy `UID STORE` FETCH row outside the operand, read before any
  refusal is mapped, on tagged OK and guarded NO
- a `UID MOVE` (or the fallback's `UID EXPUNGE`) or a destroy's `UID EXPUNGE`
  whose live VANISHED names a UID outside the operand, or that reported more
  sequence EXPUNGE frames than the operand has UIDs (an unrelated EXPUNGE
  hidden in the count is an accepted miss)
- every acknowledged no-UIDPLUS plain EXPUNGE a destroy runs, since a message
  another client marked between the check and the EXPUNGE is removed with
  ours and the frame count cannot show it
- the no-MOVE fallback's `STORE +FLAGS.SILENT` with a row outside the operand
  (`MoveResult::fetches`, empty on the native path;
  `MoveFallbackIncomplete::fetches` after a failure)
- a streaming raw read or an attachment-search `BODYSTRUCTURE` FETCH with a
  row for an unrequested UID

A buffered `UID FETCH` (hydration, the draft read, the retained walk) never
hands such a row to its caller: `FetchConsumer` declines every row outside a
finite UID operand at read time, slimmed to sequence number, UID, FLAGS and
MODSEQ, so it is published through the first route and survives a tagged
refusal, a result limit or an over-budget literal; a buffered FETCH that
fails discards only rows of its own operand. A native MOVE or UID
EXPUNGE ending in refusal surrenders its buffer to the sink, published under
the selection it was read in.

### Pending flag checks

A UID-less FETCH row is ambiguous and wakes nothing. No MODSEQ is recorded
from this evidence, since a misattributed cache entry corrupts a guard.
CONDSTORE and QRESYNC passes read the change themselves. A Basic pass reads
flags only from its SELECT's rows, so a FETCH row outside the operand with
FLAGS, on an attributable selection, also leaves a pending flag check
(folder, UIDVALIDITY, UID), recorded before the wake:

- Both Basic runners (the Basic walk and the NOMODSEQ downgrade) report
  `Updated` for each taken check whose UID is in both baseline and live set,
  once per pass; any other UID is dropped. No `UID FETCH FLAGS` is issued:
  `Updated` asks the consumer to rehydrate.
- Checks are keyed by name and UIDVALIDITY, not registry incarnation, since
  IMAP never lets one `(mailbox, UIDVALIDITY, UID)` name two messages.
- Every changes pass takes its cursor's UIDVALIDITY's checks before its
  SELECT is sent, so a taken check is one its snapshot can describe; another
  epoch's are left alone, later ones stay pending, and a failed or cancelled
  pass returns what it took.
- A completed Basic pass spends its checks once its terminal checkpoint is
  enqueued. QRESYNC and CONDSTORE spend only checks they covered (a UID they
  reported `Updated`, or one their live set no longer holds) and return the rest: a replay's
  HIGHESTMODSEQ does not prove it saw what another session saw (a FETCH
  MODSEQ may run ahead of it), and the check is a later Basic pass's only
  trace after a NOMODSEQ downgrade.
- Not-sticky folders never get checks. Beyond 4096 UIDs per folder the hint is
  lost and only the wake remains; a 257th folder evicts another's checks.

An enterprise user who marks a message read on their phone expects the
desktop to show it read, even against a server without CONDSTORE.

Data-derived wakes of one folder are spaced by `OBSERVED_WAKE_INTERVAL`
(30s), counted from the last wake delivered, because the engine treats a hint
during a pass as a reason to skip the next wait, and steady evidence would
defeat the adaptive cadence; a suppressed wake costs only latency. Retention
wakes are not gated.

## Dropped output streams

Raw reads, inventory, changes and hydration abort their producer task when
the returned stream is dropped, before its first poll included; driver
command abandonment and pool return reclaim the session. Mutation and scope
lifecycle producers keep their detached completion policy. A failed send on a
dropped receiver ends the task silently, with no synthesized error or
`Terminated`: a consumer walking away is not an error.

`account/mod.rs` has one `terminated_event::<T, _>(cause)` helper for fatal
stream causes, taking any `Into<TerminatedCause>`: a built `AccountError` or
an `(Error, ImapErrorContext)` pair to classify (`fatal_event`).
`SyncEvent::Terminated` ends the stream, so no `Done` follows; statically
unsupported blob streams emit that single event.

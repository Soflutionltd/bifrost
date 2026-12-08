# Mail reads and writes

This page covers message hydration, raw reads, flag and membership
mutations, destroy and move, caller versions and reassertion, PIM primitive
partial commits, and mailbox hierarchy writes. Search is on
[search.md](search.md); sending and drafts on [submission.md](submission.md).
How each failure becomes an `AccountError` is on [errors.md](errors.md).

## One outcome per id

The one-outcome-per-id contract the sync engine holds is enforced by a type.
`TargetBatch` (`account/targets.rs`) is the single owner of "requested ids to
wire UID operand to outcome attribution", and flag mutation (with its
two-sided patch group), destroy, move and hydration all route through it:

- **`TargetBatch::new(ids)`** builds its operand from typed message
  identities; every decoded target is representable.
- **`subset_uid_set`** is the only way to build a follow-up operand (the
  applied subset of a guarded STORE, the UIDs to EXPUNGE after a `\Deleted`
  mark), and refuses any UID the batch was not given, so a second command
  never names a message the first was not accountable for.
- **`settle`** is the only way to mint outcomes. It consumes the batch, walks
  its own targets and calls the caller once per target with a `Target`, a
  non-`Clone` permit with the decoded id and the requested `ObjectId` key.
  `Target::seal(Verdict)` is the only constructor of `Sealed`, so a
  classifier cannot answer twice, skip one, or stamp an id the batch did not
  give it (`Verdict` is the id-free half: `Succeeded(T)`, `Failed(error)`,
  `Uncertain(error)`, `SubmissionError`). A settle that drops or duplicates
  an id does not compile.
- **`settle_unsent`**: the path that sends no command, when the target lane
  is empty.
- **`settle_streaming`**: the hydration variant for a path that publishes down
  a channel. Each permit still seals at most once, but total coverage is given
  up, because the caller may abandon the walk (a dropped channel, a failed
  FETCH) and leave the rest to its unresolved set.

The one property Rust cannot express is that a `TargetBatch` must be consumed
at all: a batch dropped with targets remaining panics in debug builds. Each
caller's classification maps one UID to one `Verdict` (`mutation_verdict`,
`patch_mutation_verdict`, `mutation_error_verdict` in `mutate.rs`), and
folder-level side effects (MODSEQ cache clears) are resolved before the
settle. `Verdict::SubmissionError` defers lane selection until the permit
supplies its identity, then uses `ItemOutcome::from_submission_error`.

For raw-number helpers, `UidOperand::build(uids)` keeps the UIDs a `UidSet`
can carry and records the rest in `excluded()`, so lanes that owe no per-id
outcome share one definition of what the operand has. The PIM read
primitives (`hydrate_decoded`, the draft `fetch_full_message`) and the
streaming raw read answer for the whole request, so `pim_operand` refuses with
`Request(Malformed)` when anything is excluded rather than sending a narrower
operand and reporting success for messages the server never saw (or ending a
raw stream with `Done` as if the message had no body). An empty group still
skips its command. Both refusals are unreachable through the public API,
since the decoder rejects UID 0, but the invariant belongs to the operand.

## Hydration

`get_stream` keeps at most `TARGET_BUFFER_ITEMS` (256, two `BATCH_ITEMS`
pages) decoded ids at once (bulk mutations use `mutation_batch_size`, below): a full window flushes
immediately and a partial one when input closes. That is small enough that a
caller streaming millions of ids never materializes them, and large enough
that a per-folder UID command covers a useful range. Each window is grouped
into per-folder commands, folders in account order within the window.

Ids that fail locally (undecodable) are published at once. Decoded groups
publish in input-window order, then folder order within a window; FETCH
response order inside a folder is server-driven, and stale-epoch outcomes are
published before the FETCH. Ids for one folder can be split across windows.
bifrost-sync keys results by `ObjectId` and `BatchOutcome` has its own
push-order index ([error-model.md](../error-model.md)); nothing downstream may
depend on cross-window order. Every requested id is answered exactly once.

Per folder:

1. Ids whose UIDVALIDITY no longer matches are `Failed(SyncState(CursorInvalid))`
   with `RestartScope(Folder)`, published before the FETCH is issued: they are
   known truth, and buffering them behind a fallible command would relabel
   them uncertain if it failed. The folder error path downgrades only ids
   still lacking an outcome (`run_folder_get` prunes the unresolved set as it
   publishes).
2. The valid ids become a `TargetBatch`, so the FETCH operand and the
   attributed set are one object.
3. One projection plan picks the wire selection and conversion together.
   Unknown projections fail each item `Unsupported` before checkout.
4. Body projections run through `uid_fetch_limited` under
   `HYDRATION_FETCH_BUDGET` (256 MiB per batch), a guard against a corrupt or
   adversarial server, not a per-message limit; metadata and flag projections
   use the unbudgeted `uid_fetch`.

Generic `Projection` hydration and PIM `HydrationProjection` share
`account/hydration.rs` for attribute selection and body decoding. Generic
hydration can return raw MIME and has flags-only, metadata and text-only
modes; PIM hydration always has message metadata and parses selected bytes
through `bifrost-mime`. `Projection::Preview` and `TextOnly` both request
`BODY.PEEK[]` (preview bounded to a prefix of at least 64 KiB,
`hydration::PREVIEW_FETCH_BYTES`, or the caller's limit when larger), never
`BODY[TEXT]`, whose multipart content is boundaries and base64 with no headers
to decode them by. Hydration consumes only a matching section and origin
(`BodySection::same_fetch_key`): whole MIME needs an empty section with no
origin, previews an empty section at origin zero, header selection HEADER
case-insensitively with no origin; unrelated payloads stay intact
(`body_for_hydration`). An enterprise user expects the requested bytes, not
an unsolicited part or a chunk from another offset.

### Missing rows and bodies

| Reply | Outcome |
|---|---|
| a requested UID unanswered, every row named a UID | `Failed(NotFound(Message))`, `Acknowledged` |
| a UID unanswered beside a UID-less row | membership probe decides (below) |
| MIME projection without the requested body | `Protocol(MissingField)` |
| FlagsOnly or Metadata without FLAGS, after merging | `Protocol(MissingField)` per item |
| explicit empty body bytes | valid |

A FETCH row without a UID may be another message's unsolicited update or a
requested message's answer with its mandatory UID left out (RFC 9051 section
6.4.9), and nothing on the wire tells them apart. `merge_requested_fetches`
reports it (`RequestedRows::unattributed`), and `get::still_present` settles
the unanswered UIDs with one `UID SEARCH UID <set>` on the same selection,
read through `into_membership` ([protocol.md](protocol.md#membership-and-best-effort-readers)):
a UID the answer omits is `NotFound(Message)`, one it lists is
`Protocol(MissingField)` ("no attributable row"), and a failed probe leaves
only those targets `Uncertain` with folder scope, so a refusal such as
`NO [NONEXISTENT]` cannot read as the message gone. An enterprise user expects
a vanished message to show as gone and a live one never to.

`message::message_hydrate` picks its answer by canonical id. An unanswered
UID (its UIDVALIDITY already matched) is `NotFound(Message)` with
`Acknowledged` evidence, the message expunged after the caller learned the
id. Beside a UID-less row the probe decides first; a probed member that still
exists fails the whole `hydrate_decoded` call (single message and thread)
with `Protocol(MissingField)`, since neither result has a lane for one
unhydratable member.

PIM `Preview`, `Full` and `FullWithBlobs` require the requested body bytes
after rows merge: omitted or NIL payloads fail the message or thread call
with folder-scoped `Protocol(MissingField)`, and a thread fails if any member
lacks its body. An empty body and attachment list would look like the real
message, so an enterprise user expects an error instead. PIM `Headers`
requests no body, and missing FLAGS stay tolerated for PIM reads. `Full`
exposes text, HTML and attachment metadata; `FullWithBlobs` has decoded
attachment bytes inline because IMAP has no redeemable per-part handle.

### Merging FETCH rows

A server may follow the solicited response with unsolicited FLAGS-only
FETCHes for the same UID. `FetchResponse::merge` folds one response per
requested UID:

- **Gmail labels**: later wins, since they are mutable.
- **FLAGS and MODSEQ**: folded as a pair, because the MODSEQ is the guard a
  caller passes back to `UID STORE (UNCHANGEDSINCE)` for those flags and must
  never be newer than them. A later pair wins unless the held pair has the
  higher MODSEQ; a FLAGS-only row keeps the held MODSEQ only when the held row
  had FLAGS, else clears it; a MODSEQ-only row never moves a guard beside held
  FLAGS.
- **Everything else** (preview, EMAILID, THREADID, Gmail ids, body and BINARY
  sections, `BINARY.SIZE`): fill gaps, never blank an item an earlier response
  had, so a trailing partial response cannot empty a complete hydration.

`merge_requested_fetches` delegates to it for the batch lane,
`message::hydrate_decoded` and the retained walk, drops FETCHes for unrequested
UIDs (reporting them as `outside`, which the hydration callers turn into a
scope wake) and reports UID-less rows. A FlagsOnly success has the merged
MODSEQ as `ServerVersion::ModSeq`, or `Unavailable` without MODSEQ.
Typed `Message::memberships` has the exact `Folder` identity and, for a
shared folder, its `Owner`; opening a shared message keeps the view inventory
gave it.

## Raw reads

`blob.rs` serves `open_raw_rfc822`, which streams the whole message as
consecutive `BODY.PEEK[]<offset.RAW_CHUNK>` ranges (`RawReadMode::Chunked`, 4
MiB) on one checkout of the selected folder, each through the bounded
streaming lane (`uid_fetch_stream_budgeted`). Against a compliant server each
response has at most one range, emitted as one `Bytes` batch once parsed; the
output channel holds two batches, so a lagging consumer costs at most three
ranges. Rules a consumer relies on:

- A range answer must name the UID, the empty section, the exact requested
  origin, a non-NIL value and at most the requested octets; anything else is
  `ProviderFailure::Protocol`, except that a literal crossing the command's
  framing allowance is refused at its marker as `ResultLimit::Fetch`. A
  shorter range ends the read after its tagged OK; an empty range past the
  first is the end; a zero-octet first range is a delivered empty message.
- The offset advances only on tagged OK. A failure after a published range
  terminates the stream, never `Done`, so a prefix never reads as a message.
  A tagged OK with no response for the UID means the message was expunged:
  `NotFound(Message)` with `Acknowledged` evidence, keyed by the submitted id
  and the read's own operation. Beside a UID-less row the membership probe
  decides instead: listed is `ProviderFailure::Missing`, omitted is expunged,
  and a failed probe is its own error, classified with folder scope so a
  refusal such as `NO [NONEXISTENT]` cannot read as the message gone.
- A server that ignores the range answers `BODY[]` without an origin on the
  first command. A reply longer than the range cannot be a slice and is
  accepted as the message; one no longer might be a silently cut prefix, so
  it is dropped unpublished and the message is re-read with one unranged
  `BODY.PEEK[]`. An originless reply later, or beside an exact-origin one, is a
  protocol violation.
- `RAW_FETCH_BUDGET` (256 MiB) bounds accepted octets. The first command's
  framing allowance is the whole budget; later commands get two ranges, capped
  by the body octets not yet sent (every body literal, repeats and other UIDs
  included, is charged). At exactly the budget, a one-octet probe
  (`<offset.1>`, framing allowance 1) tells an exact-size message (an empty
  answer) from an over-budget one (`ResultLimit::Fetch`; the probe octet is
  never published).
- Within one command, other UIDs are ignored, a body-less fragment beside the
  body is fine, an identical repeat at the same origin is dropped, and a
  conflicting repeat, a NIL body, or the UID with no body is
  `ProviderFailure::Protocol`.
- The output slot is reserved before each command, so a slow consumer delays
  the next range rather than stalling a command under its timeout. Each
  command has the ordinary timeout; the whole read has none, since a large
  download over a slow link should finish.

The poller's `fetch_raw` returns one `Bytes` with one unranged command
(`RawReadMode::Whole`) through the same selection and identity checks. Raw
reads name their UID policy with `blob::UidPersistence`: `Session` for account
reads, `Sticky` for polling refs kept across selections.

### Part handles

`AccountCapabilities::blob_range` is `BlobRangeSupport::No` and `open_blob`
and `open_blob_range` return `Unsupported`: nothing in inventory or hydration
mints a `BlobHandle` for a MIME part, so there is no handle a caller could
hand back. Advertising the capability before a projection mints handles would
promise a byte path the crate cannot serve. `account/parts.rs` has the
codec and traversal a part opener would use, exercised by tests:

- **`walk_bodystructure`** flattens a parsed `BodyStructure` into fetchable
  parts, each with its IMAP part path, lowercased media type, a
  `PartEncoding`, the encoded size and the server's identity (content-id
  verbatim, content-location, filename). Numbering follows RFC 3501 section
  6.4.5 per message context: a single-part message is part `1`; a
  `multipart/*` has no number of its own and is not emitted; a
  `message/rfc822` part is emitted at its path and opens a fresh context, so
  its inner multipart numbers `P.1`, `P.2` and its inner single part is
  `P.1`, the case wrong implementations miss.
- It returns `PartWalk { parts, truncated }`, so a depth-limited walk is
  distinguishable. `MAX_PART_DEPTH` is 64, counted as the BODYSTRUCTURE parser
  counts `MAX_BODY_NESTING_DEPTH` (one level per multipart and
  `message/rfc822`, `depth > MAX`), so wire input over the bound is refused
  by the parser and `truncated` is reachable only by a hand-built structure.
  Two tests pin the parity behaviourally (64-deep walks, 65-deep is refused).
- **`PartEncoding`** has the crate's `TransferEncoding` classification and the
  server's own token (ASCII-lowercased, RFC 2045 section 5.1), since an
  unmodelled encoding (`x-uuencode`) is described only by its token.
  `BlobEncoding` has no unknown variant; what to do with one is the opener's
  decision.
- **`encode_part_handle` / `decode_part_handle`**:
  `imappart<version>:<folder-len>:<folder>:<uidvalidity>:<uid>:<path>:<encoding>:<token-len>:<token>`.
  The version is in the prefix, so an unknown version is refused as a version;
  v1 (no token) is refused outright since none was ever minted. The folder and
  token are length-prefixed (both can contain `:`), UIDs and path components
  are `nz-number`-checked, and the classification is a closed token set (the
  tolerant `Unknown` fallback is not used on decode, which would launder a
  corrupt field). A modelled classification must agree with `from_token` of
  the token; an `unknown` one accepts any token, so a handle from a build that
  models more encodings is not refused.

Handle decoding has no selection context, so an opener must apply
`admits_earlier_handle` at redemption, as hydration and raw reads do. An
opener would serve `BODY.PEEK[<path>]` with `<origin.count>` partials, and
only then flip the capability.

## Mutations

Every mutation builds its operand and mints its outcomes through
`TargetBatch`. IMAP has no wire token for server-side deduplication and the
bulk operations get no idempotency key, so uncertain per-UID outcomes are
reconciled by the engine's read-back.

### MODSEQ guards

`bulk_set_flags` and `bulk_destroy` partition targets by cached MODSEQ: hits
go out under `STORE UNCHANGEDSINCE <modseq>`, misses as unprotected STORE,
protected batches first so their success updates the cache. The cache is
populated by inventory, get, changes and push IDLE FETCH events, and cleared
by successful flag mutations, expunges, VANISHED, moves, and folder delete
and rename. A tolerated zero MODSEQ or zero UIDVALIDITY is ignored: neither
can guard a STORE, and the cache must not turn them into failures. It is
bounded per folder (50,000 entries, pruned to 40,000) keeping the highest
UIDs, the cheap stand-in for most likely to be mutated; a miss costs an
unprotected STORE.

The cache is opportunistic: cold means unprotected, and entries can advance
through push or reads ahead of the consumer, so it is not caller-version
protection. MODIFIED response sets stay compact; classification tests only
the submitted UIDs, and since MODIFIED neither includes the mailbox maximum
nor keeps endpoint order, a `*` bound maps to the whole UID space.

`STORE UNCHANGEDSINCE` rejecting with `MODIFIED` is
`ItemOutcome::Failed { kind: ConcurrencyConflict }`, never
`Succeeded(Skipped)`: cold-cache STOREs carry no guard, so "already in this
state" cannot be observed without a SELECT and FETCH that defeat it. The
shared `AccountOperation::skips_absent_target` needs confirmed absence, which
tagged OK on UID STORE, COPY or MOVE cannot give (nonexistent UIDs are
ignored, and absence from MODIFIED proves nothing), so IMAP keeps
command-level success rather than inventing per-UID skips. Missing folders,
missing destinations and UIDVALIDITY changes keep their errors; an Outlook
user must still see a move refused because its destination disappeared.

`StoreConsumer::new` takes the command's own `unchanged_since` and has no
argument-less form, so treatment of a tagged NO is a property of the command.
Under `UNCHANGEDSINCE` a tagged NO is a `StoreResult` with its status, code
and text, which keeps the per-UID conflict evidence of a legal
`NO [MODIFIED ...]`; without it a NO is a plain `ServerStatus::No`. Tagged BAD
is a command error on both paths. `StoreWireOutcome::from_store_result` takes
the whole result, so the status cannot be dropped. Guarded STORE access
refusals are classified before the result is flattened into per-UID
conflicts.

### Flag operations

- A two-sided `FlagOp::Patch` (non-empty add and remove) is two STOREs, with
  every id accounted per UID across both. The guard is on the add STORE; UIDs
  it rejects with MODIFIED are `Failed(ConcurrencyConflict)` and excluded from
  the remove. Only the add-applied subset gets the unguarded remove, and only
  it may report `Succeeded(Applied)`; a remove STORE that errors or comes back
  non-applied never reports success for those ids (`InFlight` is
  `Uncertain`, `Unsent` or acknowledged failure is `Failed`). A wire error on the add is confined to
  its MODSEQ group; outcomes of earlier groups survive it.
- Flag and destroy MODSEQ groups share one checkout. When a group's command
  leaves it unusable (abandoned or dead driver), every later group settles at
  once `Unsent` with `Closed` evidence. No replacement checkout is taken: it
  would wait on capacity the abandoned member holds, forever at
  `pool_cap = 1`.
- Convenience keyword writes and bulk flag writes share
  `Flag::from_neutral_keyword`: case-insensitive `$seen`, `$answered` and
  `$flagged` map to `\Seen`, `\Answered` and `\Flagged`; other keywords keep
  their spelling. `$forwarded` and `$MDNSent` stay keywords
  (`mdn_sent_keyword` is `Some("$MDNSent")`). Importance maps to `$important`
  (`High` sets, `Normal` and `Low` clear; one constant in `mail_actions.rs`),
  and its presence becomes `Message.importance`.

### Caller versions

Capabilities advertise `MutationConcurrency::ExpectedVersion(VersionedDoors)`
with the mail flag door when CONDSTORE is usable (QRESYNC implying it) and the
composed DAV doors when present; an empty set advertises none. The engine
reads back uncertain writes and may reassert unversioned targets, which is no
lost-update guarantee.

`bulk_set_flags_if_version` takes `MailMutationTarget` with a positive
`ServerVersion::ModSeq`, and `UNCHANGEDSINCE` comes from that target whatever
the cache says. A selected NOMODSEQ mailbox is refused before STORE. Refused
with a version, per item:

- **Two-sided patch**: its second STORE cannot reuse the caller MODSEQ after
  the first write, and unguarded it would lose the atomic guarantee.
- **MOVE and destroy**: their complete operation has no atomic MODSEQ
  precondition.

Guarded and unguarded targets share one worker and window, so a window opens
each folder once. Within a folder, targets with equal caller MODSEQ share one
`UID STORE (UNCHANGEDSINCE m)`; each distinct value gets its own, in order of
first appearance, after the cache-guarded groups. No value is widened to cover
a group: the largest would admit a member changed after the caller read it,
the smallest would conflict members that were not. Caller and cache guards
never share a group. A guarded occurrence of a message never shares a window
with another occurrence of it (same folder, UIDVALIDITY and UID under any
spelling), so repeated writes run in order. An invalid `FlagOp` terminates the
call before any target.

### Reassertion and the flag judge

`mutation.reassertion` declares `set_flags` and `destroy` safe on folder,
UIDVALIDITY and UID identities. The flag judge compares ASCII-case-
insensitively and applies the neutral keyword conversion to requested Add,
Remove, Set and Patch flags. Observations keep wire identity, so a literal
server keyword `$seen` does not satisfy setting `\Seen`. `\Recent` and the
wildcard are excluded from observed Set equality, and a request naming either,
or a patch whose sets overlap after conversion, is `Indeterminate`.

A server can re-add maintained keywords, or accept but not keep a new keyword
when PERMANENTFLAGS lacks the wildcard; after an uncertain write, an
unsatisfiable target can spend its attempt budget on writes that cannot
stick. That bounded futility is accepted.

### Removal and the plain EXPUNGE fallback

Every removing path (`bulk_destroy`, PIM `delete_messages`, draft discard)
goes through `expunge_uids_or_fall_back`. It issues `UID EXPUNGE` (RFC 4315
section 2); on `MissingCapability` (neither UIDPLUS nor rev2) it falls back to
plain `EXPUNGE` only when `UID SEARCH DELETED` shows the mailbox's `\Deleted`
set is a subset of the UIDs this batch marked. Plain EXPUNGE names no
messages, so with a foreign `\Deleted` present it would destroy another
client's mail; that case keeps the `MissingCapability` failure with the batch
left flagged, a runtime `Unsupported`.

The check is not atomic with the EXPUNGE: another client can mark a message
in between, and IMAP cannot restrict plain EXPUNGE to a set. Best-effort
permanent delete is kept on such servers because an Outlook user who
permanently deletes a message expects it gone. Every acknowledged plain
EXPUNGE wakes folder sync to pick up such a removal. A follow-up UID SEARCH
reports surviving targets as concurrency conflicts, and a failed verification
leaves the outcome uncertain (`Error::OperationUnverified`). A reasserted
destroy repeats the check once per attempt.

Because removal works without UID EXPUNGE, `pim_methods.remove_from_container`
and `draft_discard` are true on every server: a flag means the method is
handled, not that it always succeeds. The composed `move_thread` and
`delete_thread` reach the guarded removal on a bare server too.

`bulk_destroy` accounting separates conflicts (UNCHANGEDSINCE rejected) from
expunge failures, and an expunge failure applies only to that round's UIDs.
Both bulk and PIM deletion use the shared STORE classifier and EXPUNGE only
the subset whose STORE applied, so a guarded refusal cannot expunge a
conflicting message.

### Move

`bulk_move` validates the destination name once (`MailboxName::new`) and its
ownership before any source opens; an invalid destination fails every target
`Request(Malformed)`. Existence and selectability are not preflighted: a
nonexistent destination surfaces per item from the server's `NO [TRYCREATE]`.

### The move fallback

When the no-MOVE fallback fails after its COPY was acknowledged
([connection.md](connection.md#copyuid-and-the-move-fallback)), account
mapping unwraps the source classification, and the move records the committed
`Blocking` Copied effect, the source and destination folders, and any COPYUID
destination messages; a completed STORE adds `MarkedDeleted` `Repeatable`.
The primary is the failed MarkedDeleted or Deleted leg with its own
application. An acknowledged retryable refusal, or a local capability or state
refusal, after COPY requires protected partial-commit reconciliation with
`CheckTarget` and `ObserveOnly`, without dedupe. No classification or evidence
is invented, and the fallback does not raise `Unsent` leaf evidence to
`InFlight`.

Destination message targets come from COPYUID, at most 256 across all ranges
(reversed ranges included), as explicitly incomplete
`StepTargets::at_least`, so a broad server range cannot force span
allocation. Targets with zero UIDVALIDITY or UID are omitted, keeping the
folder targets and committed copy. An enterprise user expects a partly
completed move reconciled with valid identities, never fabricated ids.

## Bulk mutation streams

The bulk worker pulls a window of at most
`ImapAccountConfig::mutation_batch_size` targets (at least one). Invalid
destinations and undecodable ids get local verdicts in the window; decodable
ids group by folder and retained generation, and flags and destroy then
partition by MODSEQ guard. The stream requests work as it is polled, and each
group publishes its verdicts before the next starts; when a guarded STORE
settles some UIDs and leaves others needing a follow-up, the settled ones are
published first.

Each live submission registers its stop with the IMAP close gate. Input,
checkout, SELECT and the retained mutation turn can be interrupted before the
first write. The driver admits a unit's first write after its first bandwidth
grant, ordered against stop and close; a SELECT grants no permission to
write. After an acknowledged COPY or an effective STORE, the owned worker
completes that unit's STORE, EXPUNGE or verification legs, keeping
partial-commit evidence if the connection closes, so an enterprise user can
detach without losing a known verdict or leaving a compound mutation half
applied. Handed-off targets whose writes stop before dispatch get
`StoppedBeforeDispatch`. The worker can publish an admitted unit and the
buffered window without waiting for the consumer, and leaves input when the
consumer drops or stop trips.

Batch shape has no meaning downstream: the engine keys outcomes by
`ObjectId` and `BatchOutcome`'s push-order index. Every submitted id is
answered exactly once across the three lanes.

A recoverable folder preparation failure produces one per-item outcome per
affected target, restamped `Unsent` relative to the mutation, and the worker
continues to the next folder; shared-folder denials become scoped
`ScopeRevoked`. Account-wide authorization loss or a schema or capability
break publishes the affected verdicts before ending `Terminated`.

## PIM primitives

IMAP implements container membership (`add_to_container` via UID COPY,
`remove_from_container` via `+FLAGS.SILENT \Deleted` and the removal path
above), keywords, read state (`\Seen`), importance, mailbox containers,
quota, one-shot hydration and synthetic thread hydration, and draft create
and discard ([submission.md](submission.md#drafts)). `add_to_container` and
`message_hydrate` check their own `pim_methods` flag first and answer
`Unsupported` when false. `ConvenienceShape` declares starred, replied and
forwarded as keyword-shaped. `move_thread` and `delete_thread` override the
trait defaults (add then remove); delete moves to the Trash role, or expunges
in place in a Trash folder ([account.md](account.md#account-roles)).

Unsupported with false flags: attachment upload, `host_attachment`, draft
update, Gmail label membership, Graph categories and extended properties,
identities and identity update, vacation get and set, and `scheduled_send`
with cancel and reschedule. `scheduled_send` is false even with submission,
since FUTURERELEASE is a per-connection EHLO fact unknown at open; the send is
attempted and the relay decides.

### Partial commitment

`copy_messages`, `delete_messages` and `set_flag` call the bulk folder
mutation engine through `mutate::result_folder_mutation`; there is no
separate PIM wire engine. SELECT admission, opportunistic guards, MODIFIED
attribution, shared-folder quarantine, stale-epoch partitioning and guarded
EXPUNGE are shared. COPY uses that engine's target admission and
source-destination error mapping and leaves the source MODSEQ cache intact.
Every error keeps the calling PIM operation.

Preparation failures (checkout, SELECT, UIDVALIDITY read) are stamped
`Unsent` relative to the operation (`folder_preflight_err`,
`mutation_preflight_error`): the SELECT's own evidence (a tagged NO is
`Acknowledged`) is about the SELECT, and publishing it would reconcile a
mutation that never reached the server. It speaks for the folder being
prepared only; earlier folders may already be mutated.

The Result adapter keeps committed per-window effects and the failing stage
in `FolderProgress`, windows of `mutation_batch_size`. A stale-epoch target
gets the shared `CursorInvalid` answer while valid targets in its window can
commit. The first failure becomes the Result error, with more failures as
sibling legs when a record is needed; the adapter keeps every settled answer
in the failing window and stops before the next window or folder, since an
Outlook user expects an applied change to stay visible when another member
conflicts. Records follow these rules:

- Preparation failures are effectless; effect-bearing failures use
  `Application::from_leaf`. With nothing committed, only an uncertain write
  gets a record; a refusal is the plain leaf.
- Earlier copies are `Blocking`; deletes and flag updates `Repeatable`.
- Delete records `MarkedDeleted` `Repeatable` when EXPUNGE fails, with the
  exact selected epoch and marked subset; attachment is deferred so composed
  thread operations can include earlier copies in one record.
- Two-sided patches record the add half: cache-guarded flags are `Repeatable`
  because the cache is cleared; caller-guarded groups are `Blocking` because
  their precondition was made false. The remove primary is `Repeatable`.
- Item lanes read the recorded primary's application, never an earlier
  command's evidence: an earlier commit does not acknowledge a later transport
  failure or make a refusal uncertain.

Message scopes keep the exact submitted source id, non-canonical spellings
included, so a client can correlate partial results with its handles;
synthesized thread members and new destination identities are canonical. The
marked-deleted subset is keyed by selection and UIDVALIDITY, so it is matched
back only to ids of the account's own view or a retained selection; an id of
another view was refused, never stored.

Public add, remove, keyword, read, importance, `draft_discard`,
`move_thread` and `delete_thread` attach a record once; the composed thread
operations call the `_inner` forms, never the attaching ones. When a composed
call fails on a stale leg after a sibling committed (a thread copy spanning
two generations), operation recovery stays a reconcile with `ObserveOnly`,
since the shared projection never lets a directive head an operation whose
committed effect would repeat: an enterprise user expects no duplicate copy.
The folder restart stays visible on the stale leg's `leg_recovery()` and in
`partial_commit().plan().directives`.

Successes that carry no record: a container write answered with tagged OK
whose re-LIST failed, a Sent APPEND or post-send discard failure (reported on
the `SendReceipt`), and a draft create without APPENDUID.

## Containers

Containers are LIST-backed, with CREATE, RENAME as rename, RENAME as move,
and guarded DELETE (`STATUS MESSAGES` check, refusing non-empty mailboxes
with `Request(PreconditionFailed)`). Native mailbox paths are the ids.
`containers_list` maps roles ([account.md](account.md#account-roles)) and
shared metadata ([account.md](account.md#shared-folders)).

### Hierarchy writes

Each container door runs its CREATE, RENAME or DELETE and the refresh after
it on an account-owned task, the caller awaiting the outcome. Checkout,
`deselect_target` and the DELETE emptiness check stay in the caller's future,
so a caller leaving during them withdraws the edit; from the handoff on, the
write and its refresh or mark complete even if the caller leaves, so an
invalidation is never lost to cancellation. Rename, move and delete first
install a retained-selection barrier ([retained.md](retained.md#hierarchy-barriers)).

Hierarchy commands and their refresh run inside
`FolderRegistry::personal_lane`, and lazy refreshes hold the same lane from
LIST through publication, so snapshots publish in the order taken. A failed
post-write re-LIST is logged and bumps the registry's stale generation; a
write whose own outcome is unknown (`InFlight`) bumps it too, as a refresh
trigger only. Definite refusals and unsent failures mark nothing. A re-LIST
clears only the generation it sampled inside the lane, so a mark made while it
runs survives.

Container listing, name-resolving hierarchy edits, scope and membership
discovery, and Sent, Drafts and Trash resolution re-LIST a stale registry
first, and a failed refresh prevents the dependent operation (a message
already sent keeps its receipt with an unfiled Sent copy and an advisory
detail); the next lookup retries the refresh. Account-wide
thread and message search do the same, failing with their own operation
context. The registry publishes server listings because DELETE can leave a
`\Noselect` parent, CREATE can make ancestors, and an INBOX rename leaves
INBOX in place.

A write answered with tagged OK is a success even when the re-LIST fails: an
error would tell an enterprise user the folder was not created, renamed or
deleted and invite a retry that hits ALREADYEXISTS or a missing name. On
CREATE, a LIST with a matching OLDNAME identifies the stored name even if the
refresh fails; without it, a matching refreshed LIST does. A rev2 create whose
name cannot be confirmed returns `Created` without an id and a
`CreatedWithoutIdentity` warning; rev1 keeps the acknowledged requested name.

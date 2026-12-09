# bifrost-graph mail writes

This page covers every mail write: replay policy, the validator cache, the
bulk mutation pipeline and how a chunk releases outcomes, public-folder
writes over EWS, moves, PIM message writes, drafts and sending, partial
commitment, folder and rule CRUD, attachment bytes and OneDrive hosting.
Shared partial-commit vocabulary is in
[error-model.md "Partial commitment"](../error-model.md#partial-commitment).

## Replay policy

Every request declares its `ReplayPolicy` at the call site; net's mechanics
are in [net/request.md "Replay safety"](../net/request.md#replay-safety). Graph's choices:

| Request | Policy |
|---|---|
| Read batches, EWS reads | `Idempotent` |
| `$batch` write legs, unconditional PATCH and DELETE included | `Never` |
| Unabsorbed DELETEs, calendar updates | `Never` |
| Moves and permanent deletion (POST) | `Never`, uncertain outcomes reconciled |
| Absolute by-id renames, filter updates, deferred-send timestamps | `Idempotent` |
| EWS Subscribe, every EWS write | `Never` |

A batch write leg is `Never` even when its value is absolute: a repeated
PATCH may overwrite an intervening edit, a repeated property DELETE may
remove a recreated value, and a repeated resource DELETE can turn an earlier
success into a 404. The generic batch boundary has neither an owner's absence
policy nor proof that no edit intervened, and enterprise users expect an
uncertain write reconciled before another write. Guarded writes cannot replay
an already consumed validator. The outer `$batch` is `Idempotent` only when
every leg is a replayable read.

A non-replayable request stops at its first ambiguous retryable status, 401
and 429 handling kept. A missing conditional batch answer narrows to
`CheckTarget`-only reconciliation. `.idempotent()` on the error context
supplies logical replay safety for requests declared `Idempotent`; builder
overrides compose monotonically and cannot undo net's narrowing.

## Caller versions and observed guards

Caller versions and fetch-then-condition guards serve different purposes. A
caller version is enforced atomically by `If-Match`; an observed guard
protects only the interval since that observation, not the consumer's
earlier view. Contact and event updates and conditional deletes pass
caller-version admission through `MutationConcurrency::gate_version` before
any read or write, so a versioned write never silently becomes
unconditional; without a version the ordinary paths keep their cache or GET
guards.

`bulk_set_flags_if_version` sends each target's ETag in the PATCH's
`If-Match` without reading or replacing it from the cache; a 412 is a
per-target conflict while siblings succeed. Ready targets share one batch of
up to 20; a repeated id starts another envelope so distinct preconditions
cannot overwrite each other in the id-keyed guard map. JSON batching is not a
transaction ([JSON batching](https://learn.microsoft.com/en-us/graph/json-batching)).
Unsupported token kinds are refused locally.

Mail move and `permanentDelete` refuse caller versions before I/O: their
action documentation specifies no `If-Match` contract
([move](https://learn.microsoft.com/en-us/graph/api/message-move),
[permanentDelete](https://learn.microsoft.com/en-us/graph/api/message-permanentdelete)),
so `mail_move` and `mail_destroy` stay false. Their observed headers are not
advertised as caller-version enforcement.

The account declares flag and destroy reassertion safe: message ids are
never reused, and an absolute PATCH or a `permanentDelete` converges when
reapplied.

## Validator cache transitions

`EtagIndex::observe` has Read, Written and Invalidated observations: a read
observes a version, a write consumes or replaces it.

| Event | Cache |
|---|---|
| Inventory, changes, hydration body | records the validated body's etag |
| Hydration dispatch | retires prior validators first (routing and transport failures included), then records only validated bodies |
| Bulk flag write success | records the returned etag, evicts when none |
| Bulk move, destroy, tombstone, 404 skip | evicts the old id |
| Bulk 412 | evicts, so the retry refreshes |
| PIM batch write success (PATCH, move, property clear) | always evicts, even with a returned etag |
| PIM 404 or 412 | evicts |
| Direct draft update, discard, send; MIME-import send | evicts after HTTP success |
| Deferred-send stamp | evicts right after the PATCH, even if the send later fails |
| Scheduled-send cancellation | evicts |
| Refused direct write | keeps the previous observation |

Failed, missing, malformed and validator-less answers leave no stale entry:
Outlook users expect a failed refresh, especially a 404, to need a new
observation before a conditional write. Reaction reads observe no
whole-message validator. The stamping helper resolves the cache key from the
mailbox owner, so a shared draft evicts its owner-qualified key and leaves a
primary message with the same native id alone.

## Mail write planning

`account/mutate.rs` owns `MessageWrite` and `plan_message_write`, shared by
bulk mutation and typed PIM PATCH and move: owner-routed URLs, native move
destinations and observed `If-Match` headers. `same_mailbox_destination`
owns the cross-mailbox rule, `refuse_message_write` the REST-side public item
refusal, and `admit_move_destination` destination admission. Unversioned bulk
flags, destroy and moves touching a public folder select EWS before REST
preflight. `fetch_message_observation` owns routed GETs and etag admission
for both preflights; bulk writes use cache-or-GET, while typed
read-modify-write reads fresh fields, since a cached validator cannot stand
in for the category body being edited.

## Bulk mutation pipeline

`bulk_set_flags`, `bulk_move` and `bulk_destroy` share
`bulk_mutation_stream`, which chunks to `batching_policy.max_items` (20;
background work narrows further, see
[errors.md "Batch width"](errors.md#batch-width)) and then per chunk:

1. Reads the chunk's ids from the etag cache (a per-id lookup marking them
   hot) and refreshes missing `SetFlags` and `Move` etags through
   `GET /messages/{id}?$select=id`; `Destroy` needs none.
2. Builds one subrequest per id (`PATCH`, `POST .../move`,
   `POST .../permanentDelete`) with `If-Match`, mandatory for `SetFlags` and
   `Move`, opportunistic for `Destroy`.
3. Sends `/$batch`, statuses driving `mutation_item_outcome`.

Step 2 fails per id without aborting the chunk: no cached or refreshable
etag, a move destination not in the same mailbox, an unconfigured shared
owner (which only `Destroy` reaches, since the preflight files the others).
With nothing routable, no `/$batch` is sent.

`mutation_item_outcome`:

| Answer | Outcome |
|---|---|
| 2xx | `Succeeded(Applied)` |
| 404 on an absorbable message operation, classified as a message miss `permits_absence_inference` accepts | `Succeeded(Skipped)` |
| 404 that is a claims challenge, an `AccessDenied` envelope or undecodable | `Failed` |
| 412 | `Failed(ConcurrencyConflict)` |
| 429 and other | `Failed` with `Protocol::Graph`, `Acknowledged` and the wire signal |
| Unanswered | uncertain lane, `Protocol(PartialResponse)` |

A failed envelope keeps the local outcomes and answers every submitted id
through `ItemOutcome::from_submission_error`: in flight or an unreadable
success is `Uncertain`; unsent or an acknowledged rejection is `Failed`, with
each message's scope. Later chunks still run, so every target gets an
outcome. No idempotency key reaches the wire.

Destroy uses
[`permanentDelete`](https://learn.microsoft.com/en-us/graph/api/message-permanentdelete?view=graph-rest-1.0),
never plain `DELETE`, which moves mail to Deleted Items. Server retention may
still keep it in Purges. `bulk_move` requires `MembershipScope::Folder`.

### Absent subjects

`AccountOperation::skips_absent_target` owns the ruling (see
[types/mutation.md "Absent mutation subjects"](../types/mutation.md#absent-mutation-subjects)).
Bulk flags, moves and destroy and PIM PATCH and move apply it to 404s,
message-scoped `NotFound` during preflight included. After an ambiguous REST
move 404, a routed by-id source read must confirm absence before the move is
filed skipped; an explicit folder refusal, an extant source or a failed probe
keeps the move error, since a user whose mail is still present expects a
failed move. Missing destinations are errors. A skipped 404 evicts the
validator and adds no committed step; single-operation doors return `Ok`
without claiming `Applied`.

### Flag bodies

`FlagOp` becomes a PATCH of `isRead`, `flag.flagStatus` and sorted
`categories`; `Set` rewrites the categories, `Add`, `Remove` and `Patch`
touch named fields. `flag_op_is_unexpressible` tests the built body: an
incremental category op (Graph's PATCH has no member add or remove, so it
would drop the other categories) or an op naming only unmodelled flags
(`\answered`, `\draft`, keywords) produces `{}`, which Graph answers 200, so
it is refused as `Failed(Unsupported(UpdateFlags))` and never sent.

A mixed op with an expressible half is sent; `Set` always writes all three
owned fields. When the op names a token Graph does not model
(`unsupported_flag_tokens`), each acknowledged id is
`Downgraded { FlagsPartiallyApplied { unsupported } }`, never `Applied`, and
the chunk opens with one `StrategyDowngraded` warning before its first
request, claiming nothing landed. This matches Gmail's partial-flag lane.

The flag judge canonicalizes read and `\seen`, and starred, flagged and
`\flagged`, and accepts case variants of the `category:` prefix; categories
compare ASCII case-insensitively. Unmodelled tokens are indeterminate, even
beside modelled ones; completed flags read back as unflagged. Public
incremental category ops are indeterminate, since the bulk EWS writer does no
category read-modify-write.

### A chunk releases each outcome as soon as it is decided

A chunk is not one `Batch`. `chunk_events` holds no decided outcome across a
network await: pending outcomes go out before every request the chunk makes
and at its end, and a released batch reaches the consumer before the next
request, so a drop never takes a decided verdict with it. An enterprise user
whose sync is cancelled mid-chunk expects changes the server committed to be
reported committed. In order:

- mailbox-to-EWS translation failures release per owning mailbox;
- each EWS write releases alone after its acknowledgment, local refusals
  ahead of it before it starts;
- each etag preflight failure or skip releases before the next GET;
  everything pending before the `/$batch`;
- a decoded envelope releases every answer and omitted leg in one batch
  before any move-absence probe, and each probe's verdict before the next.

The cache consequence of a response is recorded before its verdict is
released, and `etag_index` is a synchronous lock (`EtagLock`), since an
awaited lock between acknowledgment and release was itself a drop point; the
guard is not `Send`. Each release takes the chunk's byte tally.

Every batch is `PageBoundary::Page`, the last included, and the stream ends
with `Done(None)`. bifrost-sync's mutation consumer treats stream end as the
terminus and never reads `page_boundary` here, and a mutation batch has no
checkpoint, so a `Final` tag would close nothing and would need buffering a
chunk to discover it is last.

Closing Graph stops registered bulk submissions synchronously. A submission
stops pulling input when its handle trips; a partial chunk released on stop
reports each pulled target `StoppedBeforeDispatch`. REST and EWS dispatch
guards check admission after capacity, credentials and holds are ready,
retries included, for destination reads, translation, preflights, EWS writes,
each REST partition and move probes; a request waiting for its first
admission wakes on stop. In-flight writes keep their verdicts. An ambiguous
move 404 that cannot be probed after stop reports the original refusal.
Users removing an account expect queued changes unsent and acknowledged ones
kept.

## Public-folder writes over EWS

Unversioned `bulk_set_flags` and `bulk_destroy` split public ids off before
the etag lookup and send them through the source folder's routing headers,
one native item per request, `ReplayPolicy::Never`; REST siblings still use
`/$batch`. Outlook users expect an ambiguous write read back before any
reassertion, and a denied edit to leave readable mail visible.

`UpdateItem` uses `SaveOnly` with read receipts suppressed and explicit
`AlwaysOverwrite`; empty category replacement clears the property.
`DeleteItem` uses `HardDelete`, only from the bulk destroy door. Both omit
the ChangeKey, and a server requiring one answers a per-item unsupported
failure with acknowledged evidence. The versioned flag door refuses public
ids before preflight until `NeverOverwrite` with the caller's ChangeKey is
shown to guard these fields, per-user read state included. Live Exchange
acceptance of these updates and of keyless `AlwaysOverwrite` is unverified;
transcripts pin request shapes only.

The verdict needs one response message for the operation, a consistent class
and code, and a matching native id when one is returned. A correlated
`ErrorItemNotFound` on update or delete is an acknowledged failure with
unknown cause, since Exchange also returns it for denied access, and users
expect readable mail to stay visible. Missing, contradictory or unreadable
verdicts carry non-replayable `PartialResponse` evidence for read-back. The
synthetic unsent `NotFound` after discovery cannot establish that an
uncertain destroy landed.

A named public category edit reads `item:Categories` and a fresh ChangeKey
through a correlated `GetItem`, edits the set and sends `UpdateItem` with
`NeverOverwrite` and that key, so other categories survive. A missing
validator or malformed observation fails before the update; a stale guard is
a conflict; an omitted categories property is an empty set, and removing the
last category clears the property; `ErrorItemNotFound` in the preflight is an acknowledged,
message-scoped protocol error. Live behaviour is unverified. Public items
refuse importance and extended-property writes.

## Moves

A REST move needs positive proof of the destination. `admit_move_destination`
GETs `mailFolders/{native}?$select=id` on the destination's mailbox, once per
bulk chunk with REST sources and once per typed call before thread expansion,
and the move names the id returned, so well-known names resolve to the folder
observed. A bare id cannot say whether it is a primary folder or a legacy
public EWS folder from a queued move, and Graph has no public-folder surface,
so a legacy id fails the lookup. Any lookup failure fails every target before
dispatch, scoped to the destination and repeatable, never `Skipped`: a user
moving to an unavailable folder expects the move to fail and the message to
stay. A cross-mailbox target is refused from its identity first, as
`Request(Malformed)`. `delete_thread` moves to the resolved Trash without the
lookup.

Unversioned moves with a tagged public folder on either side use one EWS
`MoveItem` per source item, `ReturnNewItemIds` on, replay off: public to
public, mailbox (primary or configured shared) to public, and public to
mailbox, since filing between the Inbox and a public folder is how users use
public folders. Each request goes on the content route of its public side.
A public destination needs discovery metadata naming a mail container; an
unrouted tagged destination fails locally as an unsent conflict, and known
bare public destinations keep the legacy refusal. A mailbox destination is
REST-proved, then translated `restId` to `ewsId` through its own mailbox's
`translateExchangeIds`; mailbox source messages are translated the same way,
grouped per owner, at most 20 per chunk on the typed path. A refused, omitted
or failed translation fails that item unsent (a destination failure fails
every public source of the chunk). Moves share push's per-answer rules (see
[push.md "REST-to-EWS id translation"](push.md#rest-to-ews-id-translation)),
except that any duplicate answer is a contract violation, since the item or
destination must be unambiguous. A destination route lost before a mailbox
source's `MoveItem` fails as unsent stale state scoped to the destination.
Cross-store routing, shared keys on `/users/{key}/translateExchangeIds` and
source headers across content mailboxes are unverified live.

An acknowledged move is `MutationSuccess::Moved` under the original key. The
replacement is the returned EWS id qualified with a public destination, or,
in a mailbox, converted locally to its REST id and owner-qualified. The
conversion is Office.js `convertToRestId`: the same bytes, `/` to `-` and `+`
to `_`, case, length and padding kept, applied only to strict standard
base64. A local conversion keeps a network await out from between the
acknowledgment and its release. A missing or unusable id leaves
`replacement: None`. A missing or contradictory verdict stays uncertain; a
move `ErrorItemNotFound` alone fails the item, since it does not establish
source absence. A mailbox source moved over EWS drops its REST validator.

A move with a caller version and a public folder on either side is refused
unsent: `MoveItem` has no `If-Match` equivalent, and the guard must not be
dropped silently.

## PIM message writes

Mail primitives live in `pim/messages.rs`. A thread target fans out through
`/messages?$filter=conversationId eq ...` in the owning mailbox; a thread
handle built from a public message id names a singleton for the typed read,
category and move setters.

- **`add_to_container`, `move_thread`**: Graph move or EWS `MoveItem` by
  namespace; `move_thread` forwards to `add_to_container`.
  `remove_from_container` is unsupported.
- **`set_is_read`**: patches `isRead`, or for a public item the EWS read
  field. The two public flag setters (read and starred) send absolute field
  updates without a ChangeKey and suppress read receipts, as the bulk EWS
  writer does.
- **`set_category`**: the reserved `$flagged` and starred aliases use the
  flag field.
- **`set_extended_property`**: patches `singleValueExtendedProperties` when
  `Some`, else DELETEs it unconditionally; an ordinary 404 settles as already
  clear (`AbsentMeans::AlreadyClear`) without claiming the message is gone,
  while a 404 classified as denial, a claims challenge or undecodable fails.
  Clears share the `batch::LIMIT` chunk owner and keep their parent message
  ids as targets for eviction and error correlation.
- **`set_importance`**: one `If-Match` PATCH of `importance`; reads map it
  back, absent or unrecognised as `Normal`.
- **`apply_label`, `remove_label`**: the shared convenience dispatch on the
  advertised label shape (see
  [types/account.md "Conveniences and provider hooks"](../types/account.md#conveniences-and-provider-hooks));
  Graph advertises `Category` for both kinds, so both reach `set_category`
  with the native spelling.

Graph PATCH and move use typed validators from the fetched message. Typed
PATCH and move send envelopes of at most `batch::LIMIT` (20) legs, renumber
each locally and accumulate progress over the full target list. A
subrequest failure stops later envelopes after draining its siblings; a
whole-envelope failure keeps earlier commits, including returned destination
ids. Every subresponse is drained before returning, since `$batch` order is
Graph's and stopping at the first failure left a destroyed message's etag in
the cache. The primary error is the first failure in submission order; the
rest are siblings. PIM read-modify-write resolution skips vanished subjects
without shifting a surviving message's routing id.

`delete_thread` resolves Trash in the thread's own mailbox and fails rather
than guessing (see [account.md "State the account owns"](account.md#state-the-account-owns)).
If the caller says the thread is already in Trash, only members whose
`parentFolderId` exactly matches that Trash id are permanently deleted, under
`If-Match` from that same read, so a folder change before the batch rejects
the destroy; the caller's container is not evidence for every member, and
copies elsewhere survive. Otherwise every member moves to Trash. A bare
`deletedItems` names the primary's Trash and must not send a shared thread
down the destroy branch. Thread `permanentDelete` aggregates earlier chunks:
a later chunk's whole failure, or a local refusal building it, is the primary
over that chunk with every earlier committed id as a step.

## Drafts and sending

The send lifecycle is draft-backed so the trait can return an id:
`POST /messages` creates, `POST /messages/{id}/send` sends (`202`, no body).
Inline attachments encode as `fileAttachment` JSON; standalone
`attachment_upload` is unsupported (oversize goes to `host_attachment`).
`draft_update` patches mutable fields; a non-empty `DraftEdit::remove_parts`
is `Unsupported` with `RequestShape` before any request. Draft create and
update use the selected identity's address as From when the patch omits
From; an explicit From or clear wins.

Reply threading uses the MAPI properties Exchange renders into the headers
(`String 0x1042` `PidTagInReplyToId`, `String 0x1039`
`PidTagInternetReferences`, per MS-OXCMAIL), on draft create, draft update and
`send_message`: Graph refuses standard headers in `internetMessageHeaders`,
and `createReply` needs a parent Graph id the request does not have.
In-Reply-To goes out verbatim after blank and control-character checks; each
References entry passes `bifrost_types::message_id` (else `InvalidArgument`
on `references`) and is written in one angle-bracket pair, space-joined in
caller order. A send's create carries both properties with its lookup token.
A `draft_update` clear PATCHes, then DELETEs the property; a 404 there is
already clear only once a GET shows the draft exists. The sender's own
`conversationId` for the reply is not joined to the parent by this route.

Reading threading back splits on `isDraft`. Sent and received messages read
`internetMessageHeaders`. A draft has no rendered headers, so
`message_hydrate` and `thread_hydrate` read its two properties with a by-id
GET and a single-id filtered `$expand=singleValueExtendedProperties`
(recording no etag). On an answer whose `id` is the draft's, an omitted
expansion reads as cleared; an answer for another message, a malformed one
or a failed read fails the hydration, because a reopened reply draft showing
no threading would be saved back as a clear. Inventory reads headers only.

`SendRequest::send_as` (gated by `pim_methods.send_as`) routes create, stamp
and send through the shared mailbox's client. `apply_send_as`:

| Mode | `from` | `sender` |
|---|---|---|
| `As` | mailbox | mailbox |
| `OnBehalfOf` | explicit `from`, else mailbox | the user's address, omitted when unknown |
| none (personal) | explicit `from`, else selected identity, else Graph's default | unset |

An unconfigured mailbox is `Request(Malformed)` with
`RequestCause::InvalidArgument` on `send_as.mailbox`: the capability exists,
so the mailbox is a bad argument; the rustdoc on `SendRequest::send_as`
governs that split.

### Scheduled send

Scheduled send PATCHes `PidTagDeferredSendTime` (`SystemTime 0x3FEF`, UTC)
onto the draft between create and send; the time is validated before the
draft is created. `send_message` or `draft_send` with a time returns
`SubmissionRef::Scheduled` carrying the pre-send draft id, owner-qualified
through the scheduled-send codec; the empty 202 leaves that id's later
addressability unconfirmed. Rescheduling uses the same stamp and returns the
original handle on PATCH success; Graph documents neither a queue-state
precondition nor a queue receipt for this PATCH
([message update](https://learn.microsoft.com/en-us/graph/api/message-update),
[message send](https://learn.microsoft.com/en-us/graph/api/message-send)),
so the new time is not confirmed at queue level. Cancellation DELETEs the
message in the owning mailbox and returns `WithdrawalUnconfirmed`: Graph's
[DELETE](https://learn.microsoft.com/en-us/graph/api/message-delete)
documents no equivalent of Exchange's
[queued-submission abort](https://learn.microsoft.com/en-us/openspecs/exchange_server_protocols/ms-oxomsg/03afebc1-ae0c-4975-b293-6d0e54ca0e5d),
and a preceding read would race delivery.

An immediate `send_message`, `send_raw_message` or `draft_send` returns
`SubmissionRef::Correlation` of the pre-send draft id: sending moves the
draft to Sent Items, and without immutable ids that id need not address the
Sent copy. `save_to_sent` is ignored, since Graph files the Sent copy.
`origination_date` is unsupported; Exchange owns the date. A caller-chosen
`SendRequest::message_id` is refused `Unsupported(Send)` before any request
(`pim_methods.caller_message_id` is false): Exchange stamps its own
`internetMessageId`, and a journal holding the requested one would match
nothing.

`draft_send` routes by the handle's owner; an unconfigured owner is refused
before any request. With `scheduled = Some(at)` it stamps (failures are
`DraftSend`), sends and returns a `Scheduled` handle; `None` sends as is,
leaving an existing stamp, so delivery may still be deferred.

### Partial commitment of sends

Send maps every leg, draft creation included, to `AccountOperation::Send`:

| Failure | Record |
|---|---|
| Stamp | committed `Created` draft (`Repeatable`); primary `Updated` |
| `/send` | completed stamp and `Created` as steps; primary `Submitted` (`Blocking`) |
| `/send` HTTP 5xx | uncertain `Submitted`: Exchange may have queued it |
| Create acknowledged without an id | committed `Created` step, effectless primary |
| Create lost, unreadable or 5xx | uncertain `Created` primary |

A refused send keeps its own recovery and names the created draft as subject
by its retry handle (native id, or owner-qualified for a send-as draft). The
draft is kept, not compensated: a user whose send failed expects the message
still there, once. Retry is `draft_send(handle, ...)`, never `send_message`,
so one draft remains however many attempts fail. After a failed `/send` the
stamp is committed, so the retry passes `scheduled = None`; re-stamping would
PATCH a submission that may be queued. After a failed stamp it passes the
time again. The leg says how to resume, never whether; the leaf recovery
still governs resumption. Uncertain sends require observation with
`CheckTarget`. See [Partial commitment](../error-model.md#partial-commitment)
for the evidence required to recover an uncertain submission.

Structured sends put a random token in a single-value extended property on
the create. When the create's answer has no usable id, the primary subject is
an opaque lookup handle scoped to the owning mailbox: `draft_send` queries
for the token and submits only when exactly one usable draft comes back with
no further page; a miss can be retried with the same handle, and a lookup
never creates a draft. `draft_send` failures mirror `send_message`'s without
the create.

`send_raw_message` imports the MIME as base64
([MIME create](https://learn.microsoft.com/en-us/graph/api/user-post-messages?view=graph-rest-1.0))
and names the imported draft when the import returns an id. An import
acknowledged without an id is an unidentified, blocking `Created` step; a
lost, unreadable or 5xx import is an uncertain `Created` primary with no
subject handle. No second import is issued on that evidence, and Message-ID
cannot select the draft, since it may be absent or shared. A definite
refusal returns its original error.

## Creates without an id

Every standalone create door (draft, mail folder, message rule, contact,
event) applies `account::created::created_or_unidentified`: a decoded
success whose id is absent or empty is `Created` without an id, with a
`CreatedWithoutIdentity` warning carrying the `Protocol(ContractViolation)`
leaf, `Acknowledged`, never a failure, since the object exists and a user
whose save worked expects "saved". Folder, contact and event doors decode
`account::created::CreateAnswer`, so an omitted id or an unread field cannot
fail the save. Only a non-object answer, or an id neither string nor null, is
an unreadable success (`Protocol(ParseFailed)`). The send leg's id-less draft
differs: Send fails, because that draft cannot be sent.

Every `Protocol(_)` error built from a decoded answer
(`graph_error::protocol_violation`) states its evidence for the failing
operation: `Acknowledged` when the answer is the operation's own, `Unsent`
when a preflight lookup (an etag, a thread member, the Trash id,
`translateExchangeIds`) aborts a write before it is sent.

## Folders and rules

Container CRUD maps to REST mail folders: create, rename, move and delete
call `mailFolders`, root moves target `msgfolderroot`, and tagged public
containers and parents are refused locally.

### Inbox rules

`filters.rs` lists, creates, updates and deletes Inbox `messageRules` and
validates locally (`filter_validate`). Rules are conjunction-shaped (`And` to
conditions, `Not` to exceptions); `Or`, date ranges, remove-label,
mark-unread, star, keyword and reject actions are refused by validation.
`MoveTo` accepts native primary folder ids only; public and shared
namespaces are refused locally, so a user gets the destination error before
submitting a rule to the primary Inbox.

## Attachment bytes

`open_blob` decodes `BlobHandle::id` (a JSON `GraphBlobLocator { message_id,
attachment_id, kind }`) and fetches `/messages/{mid}/attachments/{aid}/$value`,
emitting each chunk as a batch; `open_raw_rfc822` reads
`/messages/{id}/$value`. A `Reference` or item attachment yields a
`BlobNotByteStream` warning rather than a terminal error, so the engine
continues past it, as does a 405 on the stream. `open_blob_range` admits a
range only for a decoded `File` locator, independently of the handle's
capability hints; other locator kinds refuse `OpenBlobRange` before
transport. Locator kind is routing metadata, not provenance; Graph still
validates the resource. The 206 and `Content-Range` contract is net's (see
[net/request.md "Range fetches"](../net/request.md#range-fetches)).

## Hosting attachments on OneDrive

`host_attachment` (`cloud.rs`) runs a resumable upload and `createLink` in
one call. Session and link POSTs go through `GraphClient::post` (conflict
`rename`); chunk PUTs and the session cancel go through `execute_aux` with
`AuxTarget::Anonymous` (no bearer, redirects disabled), through
`AccountNet::session_request`, which also redacts URL diagnostics.
`bifrost_net::resumable::UploadDriver` owns chunk windows and
`Content-Range` (see
[net/request.md "Page walks and resumable uploads"](../net/request.md#page-walks-and-resumable-uploads)).
`ShareScope` `Anyone` maps to `anonymous`, `Organization` to
`organization`.

The session's `uploadUrl` is admitted at receipt by `Base::admit_upload`: an
absolute `https` URL on any host without userinfo, or plain `http` only on
the configured Graph origin. There is no host allowlist, since Microsoft
documents the URL as opaque and hosts vary by tenant and cloud. A refusal is
`Protocol(ContractViolation)` and never quotes the URL, which is itself the
credential. A 3xx on a chunk PUT is `Protocol(ContractViolation)` naming the
status, not the `Location`: the redirect walk cannot apply the upload rule to
a hop.

A 202 must carry a valid resume offset (`admitted_resume_offset`): an
unparseable body, a missing `nextExpectedRanges` or a non-range first entry
is `Protocol(ParseFailed)`; an empty list, an offset that does not advance,
passes the chunk end or reaches the total without the final drive item is
`Protocol(ContractViolation)`. No offset is guessed, since resuming at the
chunk end would skip bytes the server did not take; an offset short of the
chunk end is legitimate. Completion is accepted only once the chunk reaches
the full length. Empty data or a zero chunk size is an internal refusal.

The whole upload has one budget (`UPLOAD_TOTAL_TIMEOUT`) passed into each
PUT as the remainder of its end-to-end deadline, so an expiry is classified
at its stage (`Transport(Timeout)`, `Unsent` before dispatch or between
chunks, `InFlight` awaiting headers). A shutdown between chunks is `Unsent`
(no file exists before the final chunk); one cutting a PUT short is
`InFlight`, so the upload reconciles rather than making a second file.

A failed upload deletes its session on its own budget
(`SESSION_CANCEL_TIMEOUT`), since the upload may have failed by running out
of its budget: one anonymous DELETE, keeping its typed compensation outcome
without replacing the upload's error. It is skipped after shutdown, abandoned
if shutdown fires mid-cancel, and not spawned, so a dropped future gets no
cancel and the session expires on OneDrive's clock. A 404 or 410 on the
cancel is a successful compensation; a 3xx is a `Failed` compensation whose
error is `Protocol(ContractViolation)` naming the status, never the `Location`. Both
a failed chunk PUT and a failed cancel are sent `credential_url()`, so their
transport error text goes through `bifrost_net::Error::redact_request_text`
before it can reach an export.

Effect records: a committed `UploadSession` is recorded before URL
admission, and an admission refusal is effectless with no cancel. Failed
chunks distinguish session `Updated` from final `CloudFile` `Created`. The
cancel reverses only the session, never a possibly created file, and does not
suppress reconciliation. A failed `createLink` records the completed
`CloudFile`. These are `Repeatable` by-products, and no pre-authenticated URL
enters a scope.

# Gmail sync

This page covers the Gmail sync lanes: history ids, the cursor envelope,
topology and rebaseline, the inventory walk, the history change stream,
`get_stream` hydration, the label vocabulary and lifecycle stream, shutdown
behaviour, and inventory repair. Gmail has no UID model and no mailbox-scoped
server state: one `historyId` walks the account-wide change log, and labels
are membership edges rather than folders. Push is on [push.md](push.md);
mutations and message projection are on [mail.md](mail.md).

## History ids

Gmail returns history ids as decimal strings, decoded once into the internal
`HistoryId(u64)` for profiles, messages, history pages and watches:

- **Profile, history page and watch ids**: a malformed, overflowing or
  non-numeric value fails JSON decoding and maps to `Protocol(ParseFailed)`
  with acknowledged evidence. A present but unusable value is not a missing
  field.
- **Message ids**: optional version metadata. An absent, malformed,
  overflowing or non-string value yields `ServerVersion::Unavailable`, so one
  unusable version doesn't hide readable mail or its siblings.

Change requests and watch state keep the validated type; cursor payloads keep
their numeric `u64` and subscription handles keep strings.

## Cursor envelope

`GmailChangeState` has `history_id: u64`, `profile_email: String` and
`schema_version: u8`, pinned at 1. `encode_gmail_state` serializes it to JSON
inside `OpaqueChangeState { protocol: Gmail, envelope_version: 1, bytes }`.
The data-only state must serialize, so an impossible encoder failure panics
rather than minting an empty poisoned cursor. `cursor_from_state` projects to
`ChangeCursor { scope: CursorScope::Account, advanced_through: None,
envelope_version: 1, .. }`; Gmail does not page over time intervals.

Payload header validation uses `OpaqueChangeState::open`, and
`CursorDecodeFault::builder` owns the recovery classification (see
[types/sync-vocabulary.md](../types/sync-vocabulary.md#change-cursors)). For Gmail:

| Fault | Kind | Effect |
|---|---|---|
| Wrong protocol, envelope version or schema version | `SyncState(SchemaIncompatible)` | Engine clears the cursor and dependent backfill state |
| Payload that does not deserialize | `SchemaIncompatible` (`CursorDecodeFault::Malformed`) | Same |
| Readable payload under another scope | `CursorInvalid` with that scope | Scope restarts |
| Account identity mismatch | `SchemaIncompatible` | Same as the first row |

A user with an unreadable checkpoint gets a clean resync instead of repeated
resume failures. `decode_gmail_state_for_profile` adds the identity check: the
decoded `profile_email` must equal the open account's address under the
[mailbox identity](account.md#mailbox-identity) comparison. A mismatch is
`GmailLocalError::AccountIdentityMismatch` with support-only text naming both
sides; it clears schema because no retained scope can safely consume another
account's token, as after a consumer rotates accounts under one persistence
key.

## Scope, topology and rebaseline

`CursorScope::Account` is the only scope. `inventory_stream`,
`establish_initial_cursor`, `push_subscribe` and the change stream reject any
other scope with a `Terminated` error of kind `Unsupported(_)`, which the
central mapping makes terminal `Unsupported`.

Topology discovery declares the single namespace and its family complete from
the opened profile. The namespace key is the mailbox address in its
case-insensitive form, and it contains `CursorScope::Account` even for an
empty mailbox. People and Calendar operations sit outside this cursor.

Consumer rebaseline treats a validated account cursor as covering all email
objects and their authoritative label memberships, using the full inventory
walk including Spam and Trash. It checks the live profile against the
installed cursor before listing and again before the final page: users expect
credentials rotated to another mailbox to stop a sweep before it can authorize
removals. Pages and completion use the full account coverage domain and no
separate identity generation. Each complete `Done`, empty mailbox included,
has the change cursor built from the history id sampled before listing, so the
engine can install it at End and the next live poll replays deletions of mail
the sweep enumerated. Rebaseline pages have no cursor.

## Inventory, changes and hydration

The three read lanes share the label vocabulary and the shutdown rules below.

### Inventory walk

`inventory_stream` samples `users.getProfile`, then walks
`users.messages.list` in pages of 500 ids with `includeSpamTrash=true`, using
the same `mail_list_query` builder as search. It hydrates each page with
`users.messages.get` in `metadata` format, 32 at a time. Intermediate batches
are `PageBoundary::Page`; the last is `Final` and is emitted even when empty,
so an empty mailbox or a page whose messages all vanished still exposes the
boundary.

Hydration failures in the walk split three ways:

| Failure | Treatment |
|---|---|
| `NotFound(Message)` | Discharged as the list/get deletion race (see [Cursor-bridged absence](#cursor-bridged-absence)) |
| Object-attributable permanent failure | `InventoryObligation::Object` with key `gmail:message:<id>`, and the walk continues |
| Recovery class requiring stream-level action (retry, reconcile, engine recovery, auth loss, authorization repair) | Terminates the walk and discards the unfinished page |

The obligation key is stable across walks, so the same unreadable message
raises the same key, and it has no repair token, since a message is re-readable
from its id. Terminating on a permanent object failure instead would discard
every page already emitted and hit the same object on retry, forever. The walk
uses the same recovery predicate as the mutation lane, `RecoveryClass::is_item_local`.
A list-page failure terminates the walk. `InventoryEvent` has no per-item
failed lane, so unreadable objects travel only as coverage debt.

Each batch and the completion have an `InventoryCoverageReport` over
`CoverageDomain::full(scope)`: complete while no obligation exists, degraded
and naming every unresolved obligation from the first onward. A page
checkpoint claiming `Complete` after an obligation would let the cursor
advance past an object nothing recorded.

The checkpoint on the final batch and on `Done` is derived from the pre-walk
profile sample, and the engine does not read it. Gmail answers
`establish_initial_cursor` with `CursorEstablishment::Ready`, so the change
cursor is anchored at open from `seed_state` and `changes_stream` runs in
parallel with the walk; a message racing the walk is caught there. Inventory
only feeds backfill, through the default `inventory_partition_stream`, and
`BackfillRunner::run_partition` substitutes its own `Checkpoint::Backfill` on
each page and discards the terminal one. Emitting a `Checkpoint::Change` at all
deviates from the `inventory_stream` contract, which reserves it for scopes
that return `EstablishViaInventory`; revisit that if Gmail ever moves to
inventory-established cursors.

### Change stream

`changes_stream` decodes the cursor, re-verifies `profile_email`, then calls
`users.getProfile` to check that the open account still matches it. A drift is
`Terminated` with `SyncState(SchemaIncompatible)`. Both comparisons are
case-insensitive, so a `getProfile` answer in different casing can't wedge the
account in a clear-and-re-establish cycle.

The per-poll profile round trip doubles the requests and failure surface on
the 30-second poll path, and is kept deliberately. It is the only check that
catches a rotated token now pointing at a different Google account before that
account's history is mixed into the slot, and no token-source identity binding
exists upstream. It goes when such a binding exists, not before.

With identity confirmed, the stream pages `users.history.list` from
`startHistoryId`. Data batches have `checkpoint: None`. After the last page,
even on a quiet mailbox, `SyncEvent::CaughtUp` has the change checkpoint and a
frontier:

- The checkpoint is the first response's `historyId`, the history record that
  request observed. Later pages can report newer ids, but keeping the first
  replays changes made during the walk.
- The frontier is the monotonic time just before that first request,
  certified only after the walk drains.
- A response whose history id precedes `startHistoryId` terminates the walk as
  a provider contract violation.

History entries map in `changes_from_history`:

| History entry | Changes |
|---|---|
| `messagesAdded` | `ObjectChange::Created`, plus one `ScopeChange::Added` per label |
| `messagesDeleted` | `ObjectChange::Destroyed` |
| `labelsAdded`, `labelsRemoved` | `ScopeChange` rows per label |

### Hydration

`get_stream` takes a stream of `ObjectId`s in batches of 32
(`HYDRATE_BATCH_SIZE`) and emits `ItemOutcome::Succeeded` per hydrated
message or `ItemOutcome::Failed(BatchFailure)` with an object-attributable
permanent error. A recovery class requiring stream-level action terminates the
stream after the resolved siblings are emitted. Each future keeps its id with
its result, so a failure names the object.

The format follows the projection:

| Projection | Request |
|---|---|
| `FlagsOnly` | `format=minimal`, flags from the label list; version `Unavailable`, since Gmail has no caller-versioned flag door |
| `Metadata` | `format=metadata` |
| `FullWithBlobs` | `format=raw` and `format=full`, concurrently |
| `Headers`, `Preview`, `TextOnly`, `Full` | `format=raw`, `HydratedObjectKind::RawMime` |
| Any other | `format=metadata` |

`FullWithBlobs` needs both calls: `raw` is the only format with the original
MIME bytes and has no part tree, while `full` is the only one whose part tree
has `body.attachmentId`, an id that appears nowhere in the message bytes.
`full` inlines `body.data` only for parts without an attachment id, so large
attachments are not transferred twice. The second call costs a `messages.get`,
20 quota units.

The batch boundary uses only what draining the id stream revealed:

- A batch cut short because the id stream closed is `Final`.
- Every other batch is `Page`, including a last batch that fills exactly to
  32; the terminal `Done(None)` is its end marker.
- An empty input emits only `Done(None)`.

Don't add a one-item lookahead to mark the full last batch `Final`. The ids
come from a backpressured producer that may wait on hydration output before
yielding again, so polling for one more id before hydrating the batch in hand
deadlocks both sides. `bifrost-sync` reads `Final` in no hydration path, so the
boundary is advisory.

The label vocabulary is resolved once per batch, after the id drain and before
any `users.messages.get`, and projected into one `LabelNameIndex`. A refresh
failure therefore means no id was transmitted: the stream emits `Terminated`
alone, with no per-id lanes. Its scope is `ErrorScope::Account` with resource
`Label` (`GmailErrorContext::hydrate_labels()`), since the failing
`labels.list` names no message; the operation stays `HydrateMessage`.

## Label vocabulary

Inventory and hydration resolve labels through `labels_for_flags` before
canonicalizing flags, never through the cached snapshot directly.
`ScopeCacheState` holds an `RwLock<ScopeSnapshot>` and a `tokio::sync::Mutex`
that serializes refreshes and invalidations; staleness is re-checked after the
lock, so 32 concurrent hydrations issue one `labels.list`. Membership
discovery and flag translation share that single-flight reader. Container
listing always fetches, but writes the cache under the same lock.

The cache rules:

- `ScopeSnapshot.fetched_at` is an `Option<Instant>`: a never-populated cache
  is stale, and a successful fetch of no labels is fresh for five minutes.
- An initial refresh that fails with nothing cached fails the operation rather
  than canonicalizing against an empty vocabulary.
- A failed refresh arms a 30-second monotonic cooldown, rearmed by each
  failure and cleared by a success. Readers with a previously fetched snapshot
  reuse it during the cooldown; readers without one, and authoritative
  refreshes, wait under the lock before retrying. A cancelled reader admits no
  request early.
- Explicit invalidation, which every dispatched label mutation performs (see
  [mail.md](mail.md#labels-and-settings)), disables fallback until a fresh
  fetch succeeds.

Known folders stay browsable during an outage, as an Outlook user expects;
container listing and lifecycle polling still propagate errors.

## Label lifecycle stream

`scope_lifecycle_stream` keeps an account-owned baseline and pending-event
queue, separate from the vocabulary cache, so refreshes by other operations
can't consume changes. Both survive replacement streams, and a stream dropped
halfway through a diff keeps the remaining events. The first successful fetch
seeds the baseline without `Created` events; later polls diff against it.

- Renames carry the stable label id and both names. Unknown or missing native
  label types still emit renames, while exact flag replacement requires proven
  `type: user` ownership: an Outlook user should see updated display names
  without that granting permission to replace an unknown label.
- Known system labels emit no locale-driven renames. Category labels keep
  Add and Remove.
- A complete successful poll commits baseline and pending changes before
  yielding `ScopeLifecycleEvent::Polled`, which the engine uses to reset
  reconnect backoff; a partial failure yields no heartbeat.
- The first poll runs immediately and successful polls repeat every 30s.
  Any classified failure emits `Terminated` once and ends the stream; the
  engine owns backoff, retry hints and throttle holds. Waits and in-flight
  reads select on the shutdown token, and queued events are not emitted after
  it fires.

## Shutdown observation

Cancellation ends the read streams silently: no `Done`, `Final`, checkpoint or
coverage report. A dropped in-flight read loses nothing, and the unsafe case,
a partial walk published as complete, is excluded. Hydrated items collected
for an unfinished page are discarded with it. The mutation driver can't follow
this rule (see [mail.md](mail.md#stop-and-shutdown)).

Changes and hydration use separate phase enums: the change probe owns its
cursor, the walk owns a validated start history id, and hydration keeps a
deferred termination in its phase.

## Sync walk paging

The two sync walks use `bifrost_net::pagination::check_next` for
repeated-token detection and a 10,000-page budget; the classification of both
refusals is on [errors.md](errors.md#page-refusals). Neither can resume mid-walk:

- **Inventory**: a refusal or cancellation terminates without `Done`, a final
  boundary or a checkpoint, so partial enumeration never claims full or
  degraded coverage.
- **Changes** (`MAX_HISTORY_PAGES`): a refusal discards the page in hand and
  emits `Terminated`; the next walk starts from the same `startHistoryId`.

## Repairing inventory coverage debt

`repair_inventory` serves the object lane only; Gmail raises no region
obligations. It re-reads each message with `users.messages.get(format=metadata)`
and rebuilds its `InventoryEntry`. The rebuild is the point: the obligation was
raised because the object could not be represented, so existence alone proves
half of what is owed. The engine discards the entry and publishes only the id,
as a successful walk would.

| Outcome | Answer |
|---|---|
| Rebuilt entry | Repaired |
| `NotFound` | `DefinitiveIrrelevance::AbsentUnderCursorBridge` (see below) |
| Anything else | Deferred, one attempt against the lineage budget |
| A region request | Deferred: an engine bug, still answered so each request gets one terminal outcome |

The label map is fetched once per pass. If that fails, the stream terminates
and the engine converts every outstanding attempt to a local deferral, since
no conclusion was reached. The terminator uses
`GmailErrorContext::repair_labels()`: `ErrorScope::Account`, resource `Label`,
operation `SyncInventory`. The walk's own context would be wrong twice: its
`Message` resource would read a `labels.list` 404 as a missing message, and its
`Cursor(Account)` scope is what bifrost-sync routes cursor directives by.

## Cursor-bridged absence

`cursor::absence_proven_by_cursor_bridge` is the shared proof for
`NotFound(Message)` in inventory and repair. The cursor is anchored at the
history id sampled before the walk, so any later deletion is carried by the
change stream the consumer already reads, and absence is the correct inventory
state: users expect deleted messages to disappear without repair debt. Under
another cursor model the same `NotFound` would not be dischargeable, which is
why repair returns typed evidence whose support detail names the message. The
cursor ordering does not explain why the GET said not-found; treating a
`messages.get` 404 as current absence in the same mailbox is a provider
assumption.

The walk discharges such an absence with a debug trace and no obligation, and
puts no per-object evidence in `InventoryEvent`. An acknowledged complete
covering walk settles earlier debt for that id; otherwise the debt stays for
repair, which reaches the same proof. A per-object evidence lane would settle
earlier debt sooner, but enumeration doesn't need it, and its absence costs
only conservative stale accounting, never lost mail. Mutation 404 isolation
proves an operation target missing, not inventory coverage, and does not use
this proof.

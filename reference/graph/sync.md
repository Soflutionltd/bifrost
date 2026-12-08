# bifrost-graph sync: scopes, cursors, inventory and hydration

This page covers how Graph exposes mail, calendars and contacts to the sync
engine: scope admission and discovery, shared mailboxes and the durable id
codecs, the cursor envelope, the REST delta walks, rebaseline, hydration and
the message observation contract every read shares. The public-folder poll
model is on [public-folders.md](public-folders.md).

## Change-tracking model

Graph change tracking is per collection: message deltas per
`mailFolders/{id}/messages`, event deltas per `calendars/{id}` (a
calendarView window), contact deltas per `contactFolders/{id}`. Each cursor
is scoped to `CursorScope::FolderType { folder, ty }` and wraps one
`@odata.deltaLink`; `inventory_stream` and `changes_stream` walk the
`@odata.nextLink` chain to the final page. Opt-in public folders poll a
watermark cursor instead. The shared REST delta driver (`delta.rs`) runs both
lanes; public-folder EWS polling is separate.

## Sync scope admission

`account/scope.rs` owns `GraphScope`: mail with a parsed primary or shared
mailbox route, primary events, primary contacts, and a tagged public folder.
The inventory and changes doors parse each incoming `CursorScope` once;
inventory resume keeps the scope parsed during cursor classification, and
push parses once per submitted scope before either transport arm. Walks use
that interpretation for client selection, delta paths, cursor kinds, ids,
memberships, page preferences and mail etag caching.

| Scope | REST sync | Webhook push | EWS streaming |
|---|---|---|---|
| Primary mail, calendars, contact folders | yes | yes | yes |
| Primary default contact book (synthetic `contacts`) | yes | yes | refused per scope |
| Shared mail | yes | yes | refused per scope |
| Shared calendars and contacts | refused | refused | refused |
| Tagged public folder | poll only | refused per scope | refused per scope |

Shared mail keeps the configured case-insensitive lookup and the stored owner
spelling in ids. EWS streaming cannot route its translation and Subscribe to
a shared mailbox, so polling covers those scopes. Shared calendar and contact
scopes are refused at establishment, inventory, changes and push, because
their typed reads use the primary client: an Outlook user expects push to
cover a collection the account can actually read, with no reads sent to a
different mailbox. Unsupported object types are refused before either push
transport.

Public folder scopes are `CursorScope::Folder` with a tagged id.
Establishment and inventory require routing for the decoded native id. A
resumed changes cursor keeps its embedded routing, and its native folder must
match the tagged scope. Bare public cursors cannot resume under the old
scope; consumers retire persisted bare public scope keys and re-establish the
tagged scopes through discovery.

## Discovery

Scope discovery lists what the account can sync; topology discovery
reports which namespaces that listing proved complete.
`discover_cursor_scopes_inner` emits, in order:

1. Primary mail folders, then each shared mailbox's folders as
   foreign-namespaced `FolderType` scopes. A per-mailbox permission denial
   skips that mailbox with `WarningKind::ScopeSkipped`, `ErrorScope::Owner`
   and the classified error, so an Outlook user can tell a failed grant from
   an empty mailbox.
2. A `FolderType { _, CalendarEvent }` scope per primary REST calendar that
   is not `isSharedWithMe` (`calendar::primary_calendars`), and a
   `FolderType { _, Contact }` scope per primary REST book
   (`contacts::primary_address_books`: the synthetic default `contacts` book
   plus every contact folder, walked through `childFolders`). Shared-in
   calendars are skipped because `/events` notifications do not cover them,
   and their scopes would be falsely push-covered. Public calendars and books
   stay out of sync; they are typed read-only doors.
3. Opt-in public folders (see
   [public-folders.md "Discovery"](public-folders.md#discovery)).

A permission denial on the calendar or contact listing (no `Calendars.Read`
or `Contacts.Read` consent) skips that type with a warning; any other listing
failure fails discovery, so an outage never reads as every calendar removed.

The primary Inbox moves to the head of the mail scopes, since the engine
establishes in discovery order and the listing comes back by display name.
Its id comes from the `inbox` well-known name, bounded to five seconds; a
failed or slow lookup keeps the listing order. `establishment_concurrency` is
three: Outlook admits four concurrent requests per mailbox, and three walks
leave the fourth to live polls. It is one account-wide ceiling, spanning
independent mailboxes, not a per-mailbox allowance or a reservation.

`discover_memberships_inner` emits the foreign `MembershipScope::Owner(owner)`
tag with the folder membership, and `inventory_stream` stamps it on every
foreign-scope item, since the engine covering rule cannot form it.
`scope_lifecycle_stream` is empty: Graph has no folder-lifecycle
notification, so creates, renames and deletes are seen at the next discovery.

### Topology namespaces

Topology discovery (`discover_topology`), which repair reads to decide
whether an absent scope was removed, reports completeness per namespace
rather than failing whole. The primary mailbox and its REST calendar and
contact collections form one account-local namespace. Each configured or
discovered shared mailbox has its own namespace keyed by the ASCII-folded
owner used for routing; scope ids keep the stored owner spelling.

- A failed shared listing leaves that owner's namespace incomplete with the
  classified skip.
- A failed primary collection listing leaves the primary namespace
  incomplete while returning the scopes that were read.
- The shared family is authoritative only when configuration supplies the
  whole set, or when enabled delegate Autodiscover succeeds and is merged
  with configuration; failed or skipped Autodiscover leaves omitted owners
  unresolved.
- An enabled public-folder hierarchy has its own namespace and is complete
  only with explicit `FindFolder` exhaustion of each visited branch; missing
  or truncated branch evidence and unreadable folders leave it incomplete.

An Outlook user can keep syncing accessible mailboxes while projections for
inaccessible folders are kept.

### Container listing

`containers_list` returns primary mail folders with native ids
(`Provenance { Graph, Folder, native }`), refreshes the folder tree and maps
well-known roles; user folders are role-less. It then appends:

- **Shared mailboxes**: `namespace = Shared`, `owner = PrincipalId(mailbox)`,
  `native_id = encode_foreign(mailbox, folderId)` (byte-identical to the
  discovered scope, so a container joins its sync scope by id),
  `owner_local_id` the bare folder id. Roles come from that mailbox's own
  client (`well_known_folder_roles`, six `$select=id` GETs per shared mailbox
  per listing), since a shared mailbox's well-known ids are not the
  primary's and the consumer routes destructive actions by role. A listing
  failure degrades to a `SkippedScope` plus the remaining containers.
- **Public folders**: `namespace = Public`, no owner, `content_class` from
  the EWS `FolderClass`, `rights` from `EffectiveRights`. Purely local, and
  includes folders visible but not pinned, since the consumer must see a
  folder before pinning it.

Skips go out on `ContainerList::skipped_scopes` and are warn-logged, so a
consumer can tell a degraded share from a deleted one.

## Shared and delegate mailboxes

A shared mailbox surfaces as ordinary `FolderType { folder, Email }` scopes;
the owner is inside the `FolderId` through the `foreign.rs` codec.
`client_for_scope` selects the shared client when the folder parses foreign;
`GraphScope::owner()` is `None` for primary. `initial_delta_url` takes the
prefix from that client and the native id from `parse_folder`.

Message ids are minted encoded at every projection site (inventory, changes,
typed hydration), so one message has identical bytes everywhere and a shared
message never also surfaces bare through `/me`. Every per-message request
decodes the id and routes through `client_for_owner`: hydration, blobs, raw
MIME, mutations and PIM writes. A foreign id builds
`/users/{owner}/messages/{native}`.

Thread ids carry the owner the same way. `message_values_for_thread` queries
`/users/{owner}/messages?$filter=conversationId eq ...` and re-qualifies the
returned member ids, so the following `$batch` stays in that mailbox.
Conversation ids are unique per mailbox only, and Graph answers a filter for
an absent conversation with an empty 200, so an untagged thread id would
hydrate an empty thread and report thread writes as done having touched
nothing. `delete_thread` scopes the whole operation, Trash lookup included.

`message_from_value` qualifies `Message.id`, `Message.thread_id` and the
membership folder ids with the requested id's owner through
`foreign::qualify_with_owner`; Graph returns `parentFolderId` bare even from
`/users/{owner}`. Typed hydration returns the readable message without a
folder membership if the native parent is unusable.

Revocation isolation: `graph_shared_scope_error` turns
`Authorization(PermissionDenied)` on a foreign scope into
`AccountError::revoke_foreign_scope` -> `ScopeRevoked` ->
`Engine(DisableScope(scope))`, keeping the original error as source. A
primary scope stays terminal `NoPermission`. `ews_shared_scope_error` does
the same for public-folder scopes on `ErrorAccessDenied`. Losing a delegated
folder must leave the user's own mailbox usable.

Delegate enumeration: Graph REST has no "list my delegated mailboxes" call,
so with `with_delegate_discovery()` `open` asks the Autodiscover
`alternativeMailboxes` answer for the primary SMTP address
(`discover_shared_mailboxes`). `merge_shared_mailboxes` combines it with
configured mailboxes: configured first, empties dropped, ASCII-case
deduplicated keeping the first spelling. A malformed answer is
`Protocol(ParseFailed)`, never an empty list. A failed pass degrades to the
configured mailboxes and is recorded on `OpenedAccount::skipped_scopes`.

### Stale shared-mailbox owners

An id whose owner was removed from configuration is refused locally. Where
the refusal goes depends on the surface's answer shape:

| Surface | Refusal |
|---|---|
| Cursor doors, per scope | `initial_delta_url` before the first request and `changes_stream` before resuming a delta link; `SyncState(ScopeRevoked)` on `ErrorScope::Cursor`, so the engine disables that scope |
| Per-item batch surfaces (`get_stream`, `message_reactions`, `bulk_*`) | that id `Failed(Request(Malformed))` through `partition_routable`; the rest of the chunk is sent |
| Per-request surfaces (single-message writes, blobs) | the call fails, scoped to the offending id |
| Push subscription | that scope on the failed lane (see [push.md "Push outcome lanes"](push.md#push-outcome-lanes)) |

The resume check is not redundant: the delta link Graph minted keeps
succeeding for a mailbox no longer configured, leaving a live scope whose
every id fails hydration and mutation. A top-level `Err` on a batch surface
would discard valid siblings, and on `message_reactions` would claim nothing
was sent while earlier chunks had completed. `cursor_error_to_account_error`
stamps the scope on every arm: `ScopeRevoked` without a scope derives
`RestartAccount`, and rediscovery cannot restore a removed mailbox.

## Durable id codecs

`account/foreign.rs` owns `GraphId` encoding. Namespace-specific entry points
supply the outer API type, because a bare native message and a bare thread
have identical bytes. Separators:

| Separator | Joins | Example |
|---|---|---|
| US (`\u{1f}`) | owner and native id | `{mailbox}\u{1f}{native}` for folders, messages, threads, scheduled-send handles |
| RS (`\u{1e}`) | public identity components | `public-folder\u{1e}<folder>`, `<folder>\u{1e}<item>` for public mail, `public-calendar\u{1e}<folder>\u{1e}<item>`, `public-contacts\u{1e}...` |
| `::` | calendar and event | `{calendar}::{event}` |

Public container ids, parent links, memberships and scope keys use
`public-folder\u{1e}<native folder id>`; provenance, the EWS route, the poll
payload and wire requests use the native id. Public mail item ids stay
`<folder>\u{1e}<item>`, so persisted messages and attachment locators still
route over EWS, and public mail keeps its first-split precedence over owner
qualification. Empty or stale owner tags fail routing rather than becoming
primary reads. Public contact and event parsing rejects missing or extra
components; calendar-event parsing rejects an empty calendar or event.

Graph owner comparison folds ASCII case and resolves configured routes. The
`Container` ownership fields describe the namespace for consumers; the
encoded id makes later id-only operations self-routing without discovery
state.

## Cursor envelope

`OpaqueChangeState` for Graph is tagged `ProtocolKind::Graph` with
`envelope_version = GRAPH_CURSOR_ENVELOPE_VERSION` (6), matched by
`CHANGE_CURSOR_ENVELOPE_VERSION`. Payloads live in `OpaqueChangeState::bytes`;
page markers also live in `ChangeCursor::advanced_through`.
`GraphCursorPayload` is one of:

- **`Delta`**: the final delta link and an optional mid-walk marker.
- **`InventoryPage`**: a required page marker and no delta link. Its
  presence tells bifrost-sync at attach to resume `inventory_stream` at the
  saved link rather than start `changes_stream`, which rejects that state.
- **`PublicFolder`**: the poll state only, with no REST resume URL (see
  [public-folders.md "Public-folder cursor"](public-folders.md#public-folder-cursor)).

Delta and inventory keep their collection identity; the calendarView window
end is confined to event collections. The outer scope still cross-checks that
identity, including event aliases, since deriving identity from the scope
alone would relabel an opaque delta link attached to the wrong collection.

Every older envelope is refused as `SchemaIncompatible` before the payload is
read, which drops every checkpoint of the account and re-establishes each
scope through inventory. Reseeding is the only migration: ids are
server-issued and cannot be rebuilt from stored bytes, and some old cursors
cannot be read safely at all. Shared-mailbox `ThreadId`s from the first
envelope parse as primary, so resuming them would keep thread reads and
writes at `/me`. Outlook users expect a fresh inventory rather than a cursor
misread under a changed format.

The outer `advanced_through` is the only source of page progress. It
overrides the payload's copy when present (the engine may have acknowledged a
later page) and clears it when absent (a marker the engine never acknowledged
must not pick the resume URL); `encode_cursor` writes both from one value. An
`InventoryPage` with no outer marker is refused, and resume returns
`CursorError::InventoryInProgress`, which restarts that scope only.

`changes_stream` checks that the payload kind projects back to
`cursor.scope`; a readable mismatch terminates with
`SyncState(CursorInvalid)` and restarts that scope. Decode faults map through
the shared policy (see
[error-model.md "Persisted cursor decode ownership"](../error-model.md#persisted-cursor-decode-ownership));
an account identity mismatch clears schema, because no scope can safely use
another account's token.

`establish_initial_cursor` accepts delta-eligible `FolderType` scopes and a
tagged `Folder` with a routing entry; both mint the first cursor through
inventory. `describe_cursor` is cheap, `ServerCursor`, fresh for a delta
cursor and cheap, `Poll`, fresh for a public folder. Inventory cursor
classification uses the `Account` default predicate over Graph's resume
hook; stream construction does no I/O.

## Delta walks per scope type

Each scope type has its own initial request:

- **Mail**: `/{prefix}/mailFolders/{folder}/messages/delta` with
  `MESSAGE_SYNC_SELECT` and `$top=50`: id, parentFolderId, read and flag
  state, categories, changeKey, conversationId, internetMessageHeaders and
  internetMessageId. The entry has the thread, the etag, Message-ID,
  References and In-Reply-To from the headers, and a flags hash; `size` is
  `None`. Graph encodes initial query options in returned links, so a
  persisted link keeps the projection it was minted with until reseeded
  ([message delta](https://learn.microsoft.com/en-us/graph/delta-query-messages)).
- **Calendar**: calendarView delta over a [-90d, +365d] window. The cursor
  records the end and is reseeded with a new window ninety days before it,
  because Graph keeps the window inside every link and future events would
  otherwise fall off. No `$select`, which
  [event delta](https://learn.microsoft.com/en-us/graph/delta-query-events)
  does not support; every page sends
  `Prefer: odata.maxpagesize=50, outlook.timezone="UTC"`.
- **Contacts**: `/{prefix}/contactFolders/{folder}/contacts/delta` with
  `CONTACT_SYNC_SELECT` and `$top=250`, or `/{prefix}/contacts/delta` for
  the synthetic default `contacts` book. Membership is always the scope
  folder, because a folder's delta returns only its contacts and the default
  book's `parentFolderId` is its real id.
- **Public folder**: the EWS poll strategy.

Any other scope makes `initial_delta_url` fail, which `inventory_stream`
projects into `Terminated(Unsupported(_))`.

Calendar coverage depends on the door. `inventory_stream` (the fusion walk,
whose terminal cursor installs its window) proves the whole scope, so a debt
in a day that aged out of the window is discharged.
`inventory_partition_stream(Full)` (backfill, which installs no cursor)
proves only its `TimeRange`, because the installed cursor may follow an older
window. On either door an id-less value raises its barrier over the whole
scope, since Graph returns `@removed` records outside the queried window;
such a backfill barrier is settled by the next fusion walk or a waiver.

### Inventory and changes lanes

The inventory walk yields `PageBoundary::Page` batches with a
consumer-acknowledged `InventoryPage` checkpoint until a delta link, then a
`Final` batch and an ordinary `Checkpoint::Change`. A page with neither link
is a contract violation, never a cursor-less completion: in both lanes it
delivers the page's valid sightings and removals without a checkpoint, then
terminates. `@removed` entries
fill `InventoryBatch::removed` with the same scoped ids as live entries and
evict mail etags. On each page the last wire occurrence of an id decides its
one sighting or removal, so a restored item stays visible and a later removal
takes effect. Etag cache observations apply in the same wire order, so a
removal followed by a re-addition keeps the new validator. Both engine
inventory paths emit tombstones as
`ScopeChange::Removed` in the same batch as the page's checkpoint.

`changes_stream` decodes the payload, checks `scope_matches_payload`, and
walks the delta link (or `advanced_through.next_link` on resume). Each live
entry emits `ObjectChange { Updated }` and `ScopeChange { Added }`: Graph
delta has no created and updated split, and `Updated` is an upsert under the
shared contract. `@removed` emits `ScopeChange { Removed }`. Page markers use
the last identified value's projected id, tombstones included; the id is
diagnostic and resume follows only `next_link`. The final page checkpoints
the fresh delta link with `advanced_through` cleared.

Both lanes admit both links before projection or etag updates; a refused link
emits nothing from its page. Every failure ends with `Terminated` alone,
including refusals before the first fetch. A successful walk emits a final
checkpoint batch and `Done` with that checkpoint.

### An unrouteable delta value is a checkpoint barrier

A value or tombstone with no usable `id` cannot become an entry or removal.
For REST mail, the mailbox and public-folder separators invalidate native
message and parent folder IDs. Sparse rows with an absent or empty parent
still use the requested folder. An unrouteable value creates a `Region`
obligation with a scoped `Protocol(ContractViolation)`. Its `RegionRecovery` is `CheckpointBarrier`, not
`DurableReplay`: the only token at page granularity is the page URL, which
dies when the walk takes its delta link, so recording it as a repair
capability would be debt nothing could discharge. Graph publishes no durable
handle for a page of a delta enumeration, so the cursor must not cross the
page.

Inventory emits the page's valid siblings and removals with the barrier
obligation and a withheld candidate checkpoint, then terminates. One
obligation names the page regardless of how many values fail validation.
A waiver applies to that page. The engine side is
[sync/coverage.md](../sync/coverage.md). The changes lane has no obligation
vocabulary: it delivers the page's siblings on a checkpoint-less batch and
terminates with `Protocol(ContractViolation)`, as for a page with neither
link. Enterprise users expect valid siblings delivered without the cursor
advancing past an item it could not represent.

## REST rebaseline

Rebaseline enumerates the installed collection with the inventory
projection. For a calendarView cursor the v6 payload stores the original end,
and the start is exactly 455 UTC days earlier; the repair uses both bounds,
so the view keeps the window the live cursor follows. The repair reports
exhausted full-scope coverage and returns the fresh walk's terminal delta
link as its change checkpoint in `Done`. Repair pages carry sightings and
retractions without checkpoints. The next live round starts at that link and
can report deletions of items first seen by the repair. Graph collection ids
are absolute, so no separate inventory identity generation is needed.

A clean delta round started from a delta link emits checkpoint-bearing
`CaughtUp` after reaching its final link, including an empty round. Its lower
bound is sampled before the round's first request. A walk resumed from a
next link finishes the earlier round with an ordinary checkpoint, so a
resumed snapshot cannot certify a later repair
([delta queries](https://learn.microsoft.com/en-us/graph/delta-query-overview)).

## Bounded nextLink traversal

`PageWalk` (`paging.rs`, over `bifrost_net::pagination::check_next`, see
[net/request.md "Page walks and resumable uploads"](../net/request.md#page-walks-and-resumable-uploads))
guards the delta walks, the contact, directory and local event searches,
and the collection helpers (`list_mail_folders`, `childFolders`,
`list_message_rules`, `calendars_list`, `address_books_list`,
`fetch_paged_values`). `PageWalk::enter` runs before every fetch, the first
included, so a server echoing the request URI is caught. The budget is
10,000 pages, generous enough to bound a misbehaving server rather than a
large account.

| Refusal | Classification | Reason |
|---|---|---|
| Repeated link (checked first, even past the budget) | `Protocol(ContractViolation)`, `Acknowledged` | an honest server never repeats a link |
| Budget exhausted | `Internal(LimitExceeded)` | endless fresh links and a huge collection look identical |

Every walk classifies through `into_account_error`, or
`graph_shared_scope_error` on delta walks. `list_mail_folders_recursive`
also keeps an `expanded` set: server-supplied parentage can cycle, or name a
folder under two parents, with every page well-formed and no link repeated.

## Hydration

`get_stream` chunks ids into `batching_policy.max_items` blocks, sends one
`/$batch` per mailbox partition of each chunk, and returns one
`ItemOutcome<HydratedObject>` per id of a completed chunk: 2xx ->
`Succeeded`, 4xx and 5xx -> `Failed` with the classified
error, 2xx without a body -> `Failed(Protocol(MissingField))`. Locally
invalid and unroutable ids fail alone before the POST, and subrequest indexes
are assigned after that split. A public-folder item goes to EWS instead (see
[public-folders.md "Hydration"](public-folders.md#hydration)). An envelope
failure is handled per partition, and a barrier leaves its partition's ids
unresolved (see
[errors.md "Envelope failures per partition"](errors.md#envelope-failures-per-partition)).

### get_stream is the mail hydration lane

`hydrate_url_for_id` builds `{prefix}/messages/{id}` and
`select_for_projection` returns message fields for every projection, though
the account also establishes event and contact scopes through the same
pipeline. Event entries and changes use `{calendar}::{event}`, the id the
typed calendar doors accept; contact ids stay native. Only email scopes touch
the mail etag cache.

Non-mail ids do not arrive here, by contract: bifrost-sync calls
`get_stream` internally only from mutation read-back on mail ids, the
standalone CalDAV and CardDAV crates answer `get_stream` with
`unsupported_stream(Hydrate)`, and events and contacts are read through their
typed surfaces. An `ObjectId` has no type marker, so the lane could not route
by kind anyway. Foreign event and contact scopes are refused before fetching.

### Batch answer correlation

`resolve_answers`, `reconcile_hydration_responses` and
`reconcile_mutation_responses` admit only submitted numeric ids; numeric
aliases count as the same id and the first answer wins. Invalid, unsubmitted
and duplicate answers are logged and discarded, since minting an id from a
response would put an unsubmitted id on a lane while the real one stays
unanswered. Each lane then sweeps ids Graph never answered with its own
policy. A non-numeric submitted id in PIM writes is a debug assertion;
release builds report it through the missing-answer sweep. An Outlook user
expects each item accounted once, without stray answers changing outcomes or
validators.

An unanswered subrequest is `Protocol(PartialResponse)` with `Acknowledged`
evidence (`graph_error::batch_response_missing`) on all four batch paths. A
`move` or `permanentDelete` that committed and lost its subresponse looks
like one that never ran, so the error must not claim the item was left
alone. `ContractViolation` would derive a terminal class with no read-back;
`PartialResponse` retries idempotent operations and reconciles `BulkMove` and
`BulkDestroy`, and the bulk funnel files the id on the uncertain lane.

`message_reactions` (`reactions.rs`) reads the `OwnerReactionType` and
`ReactionsCount` extended properties over the same chunked `$batch`,
deduplicates ids and answers each in exactly one lane. Public-folder ids are
filed `Failed(Unsupported(MessageReactionsRead))` locally, and unroutable ids
fail per chunk, while the Graph ids still go out: past the first chunk a
top-level `Err` would also falsely claim nothing was sent. A ledger
`finalize` failure here is this module's bug, `Internal(InvariantViolated)`.

## Message observation contract

Every REST read of a message (inventory, delta, `$batch` and typed
hydration, search, write preflight) admits the answer the same way:

- **Identity**: a by-id answer must name the requested native id before the
  body is used or its validator cached; a mismatch is
  `Protocol(ContractViolation)` scoped to the requested message, so the
  displayed state and edit validator belong to the message the user opened.
  An empty id, or one holding a reserved routing separator, is the same
  violation and is checked before owner qualification. A delta page with an
  unusable id publishes valid siblings and stops at the barrier, tombstones
  included. A malformed thread member aborts the whole thread mutation
  before any write.
- **Conversation**: a valid message with an unusable conversation id stays
  visible without a thread.
- **Parent**: metadata qualifies the parent folder with the requested
  mailbox; a missing, empty or routing-tagged parent takes the unversioned
  fallback, so Outlook never shows a message in an unverified folder.
- **Typed decoding**: `account/wire_item.rs` owns the `GraphItem` view for
  delta identity, removal state, memberships, threads, etags and flag
  fingerprints. A present `@removed`, even null, means removal. Delta
  envelopes and batch bodies stay JSON until each item is correlated, since
  one walk carries sparse tombstones, contacts and events and an id-less item
  must keep its barrier and siblings. Attachments and headers stay JSON.

`FlagsOnly` hydration decodes `CompleteFlags` through serde: boolean
`isRead`, an object `flag` with a recognised `flagStatus` (any case) and a
categories array of strings. Missing fields are `Protocol(MissingField)`;
wrong types and unknown statuses are `Protocol(ParseFailed)`; invalid bodies
add no etag. A success carries the body's validator (`@odata.etag`, else the
change key), the `If-Match` a caller-versioned flag write takes.
Metadata and body-bearing projections use `metadata_or_flags`, whose lenient
fallback has version `Unavailable` because its flags were never validated.
Graph JSON is not assembled RFC 822, so body-bearing projections degrade to
`Metadata`; assembled bytes come from `open_raw_rfc822`.

### Flag vocabulary

`account/flags.rs` owns `GraphFlag` parsing and the canonical read, flagged
and category tokens. Shared flag identity folds ASCII case, the category
prefix included; category display names keep their spelling in writes. Bulk
mutation, desired-state validation, typed and batch hydration use the same
aliases. The category door also admits its `$flagged` sentinel; a category
called `read` stays a literal category. The inventory fingerprint keeps the
raw provider vocabulary: missing versus false `isRead`, and `complete`
versus `notFlagged`, stay distinguishable even when hydrated flags coincide.

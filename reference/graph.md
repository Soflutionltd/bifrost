# bifrost-graph reference

Factory-returned accounts have `bifrost_types::ClosingAccount` as their
outermost boundary. The shared `Account::close` contract governs admission:
calling close synchronously shuts admission, and work first polled afterward
refuses with `AccountClosed` / terminal `Cancelled`, including inherited
unsupported methods and new streams. Pure accessors and cursor classification
remain available. Admitted work retains provider shutdown behavior and
transmission evidence. Provider transport and resource guards remain in place
for work admitted before close; an enterprise user removing an account expects
new work to stop without hiding the outcome of an already admitted write.

Push registration refused because the account is closed uses the shared
`AccountClosed` / terminal `Cancelled` classification, with account scope.

Generic net translation receives `throttle_scope_for()` explicitly for REST and EWS.
The context-free helper supplies the Account fallback; mailbox budget attribution
remains context-dependent at the classified throttle sites.
REST and auxiliary funnels use `reqwest::Method` through net's typed request
builder. REST header options use named `RequestOptions` fields (`prefer` and
`eventual_consistency`). Auxiliary requests are intrinsically unmetered and
accept no assertion-only `Resource` argument.
Body diagnostics export captured byte counts without body text.

Every request declares its `ReplayPolicy`; the table lives at the call sites.
Unabsorbed DELETEs and calendar updates are Never; read batches are Idempotent.
Batch write legs are always Never, including unconditional PATCH and DELETE.
An absolute PATCH may overwrite an intervening edit; a property DELETE may
remove a recreated value, and a repeated resource DELETE can turn an earlier
success into a 404. Moves and permanent deletion use POST and also reconcile
uncertain outcomes. Guarded writes cannot replay an already consumed validator.
The generic batch boundary has neither an owner's absence policy nor proof that
no intervening edit occurred. Enterprise users expect uncertain writes to be
reconciled before another write, even when the desired value is absolute.
Absolute by-id renames, filter updates and deferred-send timestamps deliberately
use Idempotent despite the enclosing operation table's conservative default.
EWS reads are Idempotent; streaming reads disable net network retries so a
lost stream ends its push session and the engine's lane backoff paces the next
one. Subscribe is Never.
A non-replayable request stops at its first ambiguous retryable status, with
401/429 refusal handling preserved. [503, 200 with subrequest 412] stops at 503
and reconciles; a first-response 200/412 remains a conflict. Missing conditional
batch answers narrow to CheckTarget-only reconciliation. Context `.idempotent()`
supplies logical replay safety for requests declared Idempotent. Builder
overrides compose monotonically, so it cannot undo net's narrowing even if
the request declaration disagrees.

Current architecture of the Graph Account-layer code under
`crates/graph/src/account/`. Public surface:
`bifrost_graph::account::{GraphClient, GraphAccountFactory}` -
`GraphClient` carries credentials / endpoints into the factory, consumers
use the returned `Arc<dyn Account>`. Raw REST helpers and wire types are
crate-private.

The same `Account` impl owns Graph's Stage 1 PIM action surface plus the
Stage 3/4 contact and calendar primitives; unsupported gaps are advertised
through `pim_methods`.

Graph change-tracking is per-collection: message deltas per
`mailFolders/{id}/messages`, event deltas per `calendars/{id}`, contact
deltas per `contactFolders/{id}`. Cursors are scoped to
`CursorScope::FolderType { folder, ty }`, each wraps one `@odata.deltaLink`,
and `inventory_stream` / `changes_stream` walk the `@odata.nextLink` chain
to the final page. Public folders (opt-in) instead poll a watermark cursor
(no delta token). Mutations route through `POST /$batch` with `If-Match`.
Message, conversation, and hydrated container ids from a shared mailbox carry
its owner tag. A thread operation decodes that tag before querying its
members, routes the query through `/users/{owner}`, keeps the returned
message ids qualified for the later batch write, and resolves any folder it
needs (`delete_thread`'s Trash) in that same mailbox. The tag on thread ids
arrived with cursor envelope v2, which forces a reseed.

## Sync scope admission

`account/scope.rs` owns `GraphScope`: mail with a parsed primary/shared
mailbox route, primary events, primary contacts, and a tagged public folder.
The Account inventory and changes doors parse each incoming `CursorScope` once;
inventory resume retains the parsed scope from cursor classification, and push
parses once per submitted scope before dispatching either transport arm. Walks
retain that interpretation for client selection, delta paths, cursor kinds,
object and thread ids, memberships, page preferences and mail etag caching.
`CalendarEvent` identifies calendar collections, and the scope remains on
outcomes and checkpoints. The cursor envelope remains v6.

Primary mail, calendars and contacts support REST sync and both push arms.
Shared mail supports REST sync and webhook push, preserving the configured
case-insensitive mailbox lookup and the stored owner spelling in ids. EWS
streaming remains primary-only: its translation and Subscribe session cannot
route to a shared mailbox, so it refuses those scopes and polling remains the
coverage. Shared calendar/contact scopes are refused consistently at cursor
establishment, inventory, changes and push admission, because their typed reads
currently use the primary client. An enterprise Outlook user expects a push
notification to cover a collection the same account can actually read, with
no false coverage or reads sent to a different mailbox. Unsupported object
types are refused before either push transport, including EWS.

Public folder scopes use `CursorScope::Folder` with a tagged id.
Establishment and inventory require routing for the decoded native id.
Public folders are poll-only. A resumed changes cursor retains its embedded
routing, and its native folder must match the tagged scope. Consumers must
retire persisted bare public scope keys and re-establish the tagged scopes
through discovery. Bare public cursors cannot resume under the old scope.

## Consumer rebaseline

Topology discovery binds the primary mailbox and its REST calendar and contact
collections to a single account-local namespace. Each configured or discovered
shared mailbox has its own namespace keyed by the ASCII-folded owner used by
Graph routing. Scope IDs still use the stored owner spelling. A failed shared
listing leaves that owner's namespace incomplete with the classified skip.
A failed primary collection listing leaves the primary namespace incomplete
while returning the scopes that were read. An Outlook user can continue syncing
accessible mailboxes while keeping projections for inaccessible folders.

The shared family is authoritative when configuration supplies the whole set,
or when enabled delegate Autodiscover succeeds and its result is merged with
configuration. Failed or skipped Autodiscover leaves omitted owners unresolved.
An enabled EWS public-folder hierarchy has its own namespace and requires
explicit FindFolder exhaustion for each visited branch. Missing or truncated
branch evidence and unreadable folders leave the hierarchy incomplete.

REST rebaseline enumerates the installed collection with the same projection
as inventory. For a calendarView cursor, v6 stores the original end and the
start is exactly 455 UTC days earlier. The repair uses both original bounds,
so an Outlook user's view keeps the events in the window their live cursor
still follows. The repair reports exhausted full-scope coverage for that
installed view and returns the fresh walk's terminal deltaLink as its change
checkpoint in Done. Repair pages carry sightings and retractions without
checkpoints. The next live round starts at that deltaLink and can report
deletions of items first seen by the repair. Graph's absolute collection IDs
require no separate inventory identity generation.

A clean REST delta round started from a deltaLink emits checkpoint-bearing
`CaughtUp` after reaching its final deltaLink, including for an empty round.
The lower bound is sampled before the new round's first request and applies
to the provider state represented by the completed snapshot. A walk resumed
from nextLink finishes the earlier round with an ordinary checkpoint. This
keeps a resumed snapshot from certifying a later repair. [Microsoft Graph delta queries](https://learn.microsoft.com/en-us/graph/delta-query-overview)

EWS public-folder rebaseline repairs the tagged folder's mail edges using the
installed cursor's routing, at any folder size up to the baseline cap
(`PUBLIC_FOLDER_LIVE_IDS_CAP`; a larger folder's repair returns no cursor and
stays owed). It reads the folder with the
same walk as the live lane's full scan (`fetch_live_items`, see
"Public-folder cursor"): two keyset segments, the rows carrying a
`DateTimeReceived` ordered on it and the untimestamped rest ordered on
`DateTimeCreated`, each page a fresh ascending `>=` query from offset zero
asked for 1,000 rows (Exchange's per-response limit), the next bound one
second before the last wire row's sort time. The walk supplies both the
repair entries and the new cursor's watermark and deletion baseline. No EWS
read lists a public folder larger than one response at one state: Exchange
Online caps a FindItem response at 1,000 rows, `SyncFolderItems` excludes
public folders, and no folder-wide fence is documented for them. The repair
therefore rests on what a keyset walk proves: a row that stays in the folder
for the whole walk, its sort time unchanged, is never skipped, since every
page is a fresh query and a concurrent insert or delete can only make the
walk re-read a row, never step over one. What the walk can miss, or list
stale, its continuation replays: the repaired cursor's first live poll scans
at once, destroys every baseline id the scan does not list and a point read
proves gone, and admits every listed row the baseline lacks, below the
watermark too. The residual is a row the consumer already holds that leaves
the mail projection and returns while the walk passes it (an in-place class
change and back, or a move out and in that keeps the item id): the repair's
End removes it and the first poll gives it back. Chosen by the Outlook
yardstick: an enterprise user expects a public folder of tens of thousands of
posts to repair, and the single-response repair this replaced refused every
folder over 1,000 rows, leaving exactly those folders' repair owed for good,
to guard against a round trip a public folder practically never sees. A walk
that lists a row it cannot settle (no item class, rows of one id that
disagree on mail-ness) or a mail row without a ChangeKey produces a warning
and degraded completion without a cursor, leaving the repair demand owed, as
does a walk over the baseline cap. Known non-mail classes stay outside the
mail projection and are recorded in the rebased cursor. Repair keeps those
observations out of the inventory warning lane, where the engine treats a
warning as incomplete coverage. An Outlook user can repair the mail view of
a folder that also holds contacts or tasks. A walk that cannot reach its last page
ends as the crate's limit; a window of 1,000 or more rows of one segment
stamped within one second of each other is read on the article number
instead and ends as the limit only where that number cannot page it (see
"Public-folder cursor"). A page that does not account for its rows fails as
a malformed reply. Unverified
server assumptions this rests on, untested against live Exchange: every item
carries a `DateTimeCreated`; neither sort time of a row changes, and a row
does not gain or lose its `DateTimeReceived`, while it stays in the folder;
an ascending sort with a `>=` restriction on either field is consistent
across queries within the one-second step-back; and public-folder items
carry `PR_INTERNET_ARTICLE_NUMBER`, unique within the folder and unchanged
while the item stays, which `FindItem` projects, sorts and restricts on as
an integer, and which a row does not gain or lose in place. A server that
does not number its rows leaves a dense window at the crate's limit, as
before. [EWS public-folder access](https://learn.microsoft.com/en-us/exchange/client-developer/exchange-web-services/public-folder-access-with-ews-in-exchange)

An EWS public-folder live poll ends in `CaughtUp` only when it observed every
change kind through an instant sampled before its first request: the
incremental poll completed, the deletion scan completed (the keyset walk
above, which skips no row that stayed in the folder through it; a row that
entered after the frontier is not the certificate's to cover, and an
untracked row that left the mail projection and returned while the scan
passed it is the same accepted round trip as the repair's), every row the
scan left unresolved is a tracked id a probe judged (an unresolved untracked
row may be a live arrival the scan dropped), every listed mail row carried a ChangeKey and complete flags (a
read bit, a known flag status and readable categories, the
`ews_complete_flags` rule), and every deletion probe decided. A tracked
item the scan did not list is point-read for its class and `ParentFolderId`.
If it is mail in the same folder, a flag read-back also checks its parent
in case it moved between reads. A different parent proves departure even
if the move preserved the item id, so the old folder's entry disappears
from Outlook's view. Missing parent evidence for mail leaves the probe
undecided. Mail still in the folder counts as decided only when the flag
read-back carries a ChangeKey and complete flags, the same evidence a
listed row gives. The probe compares them against the baseline and emits
`Updated` on a difference. EWS is not proven to move the ChangeKey on
per-user read state in a public folder. A kept item without complete evidence
forces a refresh, retains its prior ChangeKey, clears its flag observation,
and stops the cycle certifying. Outlook users should see an up-to-date status
only once the poll has accounted for changes through its frontier. A property refusal of the
read-back (`ErrorInvalidPropertyRequest`, when the item changed class between
the two reads) leaves the probe undecided. It also needs a continuous cursor
(`PublicFolderCursor::continuous`).
A repair sets that flag; its walk must also carry a ChangeKey on every mail
row, or the repair is refused and the demand stays owed. Degrading over the cap clears it until the next repair, and so
does a tracked id with no recorded ChangeKey, because either baseline can
absorb a change the consumer never got. Every other cycle ends in `Done`. A
repaired folder's first poll scans at once, so it can certify the continuation
the account demand's children proof waits for (when that scan carries the
evidence above). `Account::cursor_continuity_lost`
answers `!continuous` for a public-folder cursor (same decode and scope/payload
match as `rebaseline_domain`, `false` on a decode failure), so a repaired
folder whose cursor later loses continuity is reopened by the engine and
swept again rather than held with nothing scheduled. A folder that cannot be
certified, such as a degraded folder, keeps the account demand
owed, and its scope repair stays owed and retried. A scan row whose ChangeKey went unobserved keeps the prior key in the
baseline, so the next keyed scan still reports an update made meanwhile.

The cursor stores only complete flag observations (`known_flags`); an item
whose flags were never completely observed is unknown, and its first complete
observation emits `Updated`. A listed row with incomplete flags stops the
cycle certifying. It also emits `Updated` for a tracked item on every such
scan, even with an unchanged ChangeKey and an already unknown flag state.
An Outlook user expects read changes to reach the view when FindItem keeps
omitting the read bit. The flag baseline stays unknown so the next complete
row can correct the consumer's refreshed view. Repair admits such rows with
an unknown flag baseline. A cursor written
before this rule carried hashes that could stand for a missing read bit; its
old field is not read, so its tracked items are refreshed once.

What the certificate covers is the scan-based reconciliation: every
difference between the cursor's baseline and the observations the cycle made
after its frontier is announced, and every complete observation the scan made
is delivered to the consumer as a `Change::Observed`. The baseline alone
cannot see a state the consumer fetched itself in between: a hydration that
returns an intermediate read state which reverts before the next scan, under
an unchanged ChangeKey, leaves the baseline and the listing equal. Graph sees
what it fetched, not what the consumer applied or in what order, so the
comparison that closes this is the consumer's. A complete scan hands it, for
every listed mail row with a ChangeKey and complete flags that the cycle did
not already announce (tracked or not: a degraded folder tracks nothing), and
for every kept probe's read-back, the fingerprint a `Metadata` hydration of
that item carries (`ews_fingerprint`, the one builder for both). The consumer
compares it against the hydration it applied and re-reads only what differs,
so an Outlook user sees the server's read state within one scan interval
without a full-folder rehydration. A row without a ChangeKey or with
incomplete flags gives no observation; it already withholds the certificate.
Rejected: an account-side hydration ledger (it records fetches, not
application, and a dropped stream or reordered result defeats it) and
re-announcing every row as `Updated` (a full-folder rehydration every scan
interval).

## Module layout

`crates/graph/src/account/`:

- `mod.rs` - `GraphAccount`, `GraphAccountFactory`, `PushConfig`,
  the `impl Account` surface.
- `mailbox_router.rs` - `MailboxRouter`: primary/shared client selection,
  mailbox budget declarations, metered views and the per-mailbox Trash cache.
- `public_folders.rs` - `PublicFolders`: discovery policy, routing and metadata,
  discovery completeness, missing-route classification and bounded item shapes.
  Routing and metadata publish together under one discovery write lock.
- `public_write.rs` - public mail flag updates, guarded category edits,
  permanent deletion and moves with a public folder on either side over EWS,
  with one verdict per submitted item.
- `translate.rs` - `translateExchangeIds` wire types, per-answer verdict, and the owner-scoped call
  (`/me` or `/users/{key}`) shared by EWS push and mixed public-folder moves.
- `etag_index.rs` - the bounded `EtagIndex`, its observation transitions, and
  `EtagLock`, the synchronous lock the account shares it behind.
- `capabilities.rs` - `build_capabilities` per `PushConfig`.
- `cursor.rs` - `GraphCursorKind`, `GraphCursorPayload`,
  `GraphPageMarker`, envelope encode/decode and collection kinds.
- `scope.rs` - `GraphScope`, the single scope admission and collection interpretation.
- `scopes.rs` - `discover_cursor_scope_events`,
  `discover_membership_events`, `scope_lifecycle_events`,
  `CursorIndex`, `FolderTree`.
- `foreign.rs` - foreign (shared/delegate) mailbox folder codec:
  `encode_foreign` / `parse_folder` / `ParsedFolder` / `owner_tag`.

Crate root: `paging.rs` - `PageWalk`, the shared repeated-link and page-budget
bound used by Graph collection traversals, plus the search cursor codec that
resumes within an over-delivered page (see "Bounded `nextLink` traversal").
- `delta.rs` - the shared REST delta driver: bounded page traversal, link
  admission before projection, the id-less verdict, lane projections, mail etag
  updates, cursor encoding and terminal sequencing. Public-folder EWS polling
  remains separate.
- `inventory.rs` - initial/resumed inventory admission and inventory entry
  projection from Graph JSON, adapting the shared driver's inventory lane.
- `changes.rs` - delta-cursor admission and calendar horizon checks, adapting
  the shared driver's changes lane over the cached `@odata.deltaLink`.
- `get.rs` - `$batch`-backed hydration with per-projection
  `$select` lists.
- `batch.rs` - shared envelope submission and replay-policy meet, typed
  method/header replay evidence, response header/body conversion, the 20-leg
  streaming limit, and `AbsentMeans`. All four batch front ends use it.
  Wire DTOs remain in `types.rs`; owner-aware URL construction and GraphETag
  validation precede wire encoding. Numeric statuses remain per-answer evidence
  until classification so one malformed status cannot discard valid siblings.
  Chunk progress stays with each operation owner: hiding multiple write chunks
  behind a transport Result would lose earlier commits on a later failure.
  Correlation and projection remain separate because hydration, reaction reads
  and partial-commit writes expose different outcome contracts. Absence policy
  controls 404 skips only; every successful targeted write invalidates its
  cached validator independently. Outer replay is Idempotent only when every
  leg is a replayable read, otherwise Never for every write leg.
- `batch_routing.rs` - `partition_routable`, the pure per-item split every
  `$batch` chunk builder runs before it sends: ids whose subrequest was
  built, and ids whose subrequest could not be built at all (a stale
  shared-mailbox owner). The rejected half goes to the caller's failed lane
  and the chunk proceeds; an empty routable half skips the POST. Generic
  over the per-site URL builder, so the lane rule is pinned once while each
  site keeps its own classification. `resolve_answers` also correlates responses
  for hydration, bulk mutation, PIM writes and reactions: only submitted numeric
  ids are admitted, numeric aliases count as the same id, and the first answer
  wins. Invalid, unsubmitted and duplicate answers are logged and discarded;
  each lane retains its missing-answer policy. A non-numeric submitted id in
  PIM writes is a debug assertion; release builds skip it in correlation, so
  the missing-answer sweep reports it rather than panicking. An Outlook user expects each
  submitted item accounted once, without unrelated provider answers changing
  outcomes or cached validators.
- `push/` - the push subscription surface, split by arm. `mod.rs` declares the
  modules and re-exports the `pub(crate)` doors the rest of `account/` calls
  (`push_subscribe` / `push_unsubscribe`, `retire_walk`,
  `PushEndpoint`, `WebhookRegistry`, `WebhookStore` and
  `EwsSubscriptionState` / `EwsSubscriptionScope`). Arm helpers stay inside
  `push`.
  - `push/dispatch.rs` - the two `Account` doors: the empty-scope refusal, the
    per-scope poll-only split, the `PushConfig` dispatch (`subscribe_eligible`),
    and the positional three-lane outcome ledger (`push_item_ids` /
    `finalize_push_outcomes`). The dispatcher builds the ledger; each arm
    closes it itself, before it registers anything.
  - `push/common.rs` - what both arms share: `PushEndpoint`, the two
    `Unsupported(PushSubscribe)` refusals (whole-request and scope-correlated),
    the shared `account_closed_error`, and the handle codec
    (`graph_handle` / `ews_handle` / `decode_handle`, `new_handle_token`).
  - `push/webhook.rs` - the Graph `/subscriptions` arm: resources from `GraphScope`,
    `subscribe_graph` (lease a shared row or create it, with rollback of what
    it created), the release - `unsubscribe_graph` and `close()`'s
    `retire_walk` - and the DELETE tasks the store's DELETE ledger claims.
  - `push/registry.rs` - `WebhookStore`, the factory-shared row store (rows
    keyed by resource, each with its leases, generation and terminal flag; the
    per-resource lifecycle locks every row-lifecycle effect holds; and the
    DELETE ledger, keyed by server id, through which concurrent DELETEs of one
    id share one attempt and a handle-only id's failed DELETE stays as debt),
    and `WebhookRegistry`, one opened account's view of it: its instance id,
    event queue and topology watch.
  - `push/renewal.rs` - due-row maintenance sessions, account-owned renew,
    recreate and terminal steps run under the row's lifecycle lock, and
    per-account event delivery.
  - `push/ews.rs` - the EWS streaming arm: native folder ids from `GraphScope`, the
    `restId` -> `ewsId` translation (`translation_input_chunks` /
    `reconcile_translated_ews_scopes`), and the `EwsSubscriptionState`
    registration plus topology bump the session reads. Like the webhook arm it
    refuses a closed account (`shutdown` cancelled, which only `close()` does)
    before the translation request, and re-checks under the registration write
    lock for a `close()` that began mid-translation, so a dead account gains no
    registration no session will ever stream.
  - `push/tests/` - the push suite, split along the same seams: `fixtures.rs`
    (the subscription-row, scope, translation-input and ledger builders more
    than one arm needs), `webhook.rs`, `renewal.rs`, `ews.rs`, and
    `dispatch.rs` for the mode-agnostic contract - the per-scope lane rules and
    the whole-request faults, which run in both push modes and belong to
    neither arm.
- `push_stream.rs` - lane declarations and session dispatch by push mode.
- `push_tasks.rs` - `PushTasks` admits and tracks account-owned push effects
  that survive their caller, and `close_account`, the whole `close()`: seal,
  retire, and wait for every admitted effect under one five-second budget.
- `ews_stream.rs` - EWS Streaming Notifications fallback:
  scope recovery, sessions and `EwsRegistry` (registrations, topology and the
  private release ledger) - generic over the crate-private
  `EwsExecute` transport seam (`EwsClient` in production, a scripted
  double in tests). One-shot SOAP calls use the buffered `execute` funnel;
  `GetStreamingEvents` uses its separate chunked response seam and frames
  each complete response message before parsing, so notifications arrive
  while Exchange keeps the outer SOAP response open. Framing keys on the
  element's LOCAL name, never on a serialized `m:` prefix - a namespace
  prefix is a writer-chosen alias, and matching the bytes discarded every
  otherwise-valid response without reporting a failure. A framed response
  message keeps its typed `EwsError`: a classified response error inside
  the stream (`ErrorAccessDenied` and friends) exits through
  `PushSessionEvent::Failed`; malformed or truncated frames end `Lost`. At `push_subscribe` (in `push/ews.rs`),
  Graph REST folder `restId`s are translated once through
  `/me/translateExchangeIds` - deduplicated and chunked to Graph's 1,000-id
  request cap - to `ewsId`s and retained beside their `CursorScope` in
  subscription state: the SOAP Subscribe body uses those EWS ids and
  notification routing maps the returned EWS parent id back to every original
  scope without a second request. The session deduplicates equal `ewsId`s for
  the Subscribe body while preserving every DISTINCT matching scope for
  invalidation.
- `public_folder.rs` - no-delta-token public-folder sync: the
  watermark + throttled deletion-scan poll, inventory/changes streams,
  `EwsItem` -> entry/change projectors, hierarchy discovery driver.
- `account/autodiscover.rs` - Account routing projections over the sibling
  `src/autodiscover.rs` protocol owner: `GetUserSettings`
  (public-folder routing, content-mailbox SMTP) and the POX
  `alternativeMailboxes` delegate lookup, wired into `open` via
  `with_delegate_discovery()`, over `AccountNet`. Both lookups follow in-body
  redirects under one rule set (see the Autodiscover paragraphs under "Which
  URLs may carry the bearer").

`crates/graph/src/ews/`: `client.rs`
(`EwsClient::execute(body, &EwsHeaders)`), `ops.rs` (`find_folder` /
`get_folder` / `find_items` / `get_item` + pure body builders),
`parse.rs` (quick-xml parsers returning `EwsError`, `decode_replica_list`),
`mod.rs` (`EwsError`, `SoapFaultCode`, `EwsHeaders` routing pair).
`streaming.rs` owns Subscribe, GetStreamingEvents and Unsubscribe body builders,
subscription and notification parsing, and byte framing. Its Subscribe builder
accepts EWS folder ids without account subscription records. Session lifetime,
release ownership and invalidation routing remain in `account/ews_stream.rs`.

`src/autodiscover.rs`, beside `ews/`, owns SOAP and POX encoding, decoding,
redirect walking and the Outlook-authenticated transport calls on `GraphClient`.
The account adapter retains public-folder routing projections. Redirect admission
and `AuxTarget::Bearer` continue to use the configured Outlook origin and
Outlook-audience token. All XML text runs use `ews/xml_helpers.rs::push_text`;
callers retain their own error classification wrappers.

`types.rs` names the contact projections separately: `CONTACT_SYNC_SELECT`
contains sync identity fields, while `account/contacts.rs::CONTACT_READ_SELECT`
contains typed contact detail fields. Their different values are intentional.
Rule `GraphRecipient` / `GraphEmailAddress` require an address; calendar
`CalendarRecipient` / `CalendarEmailAddress` in `types.rs` retain optional
recipient and address fields. Combining their requiredness would either reject
sparse calendar reads or weaken rule decoding. Calendar account code imports
that explicit sparse projection.
- `mutate.rs` - `bulk_set_flags` / `bulk_move` / `bulk_destroy` over
  `$batch` with `If-Match` and a `Retry-After`-aware throttle path.
- `pim/` - Stage 1 PIM primitives and Graph conveniences, split by topic.
  `mod.rs` declares the modules and re-exports the `pub(crate)` doors the
  rest of `account/` calls; everything else is `pub(super)` inside `pim`.
  - `pim/messages.rs` - per-message writes (add-to-container, category,
    extended property, read flag, importance) and the shared `$batch`
    write pipeline: `resolve_target_ids` / `resolve_target_values`,
    `message_batch_url`, `patch_messages` / `move_messages`,
    `submit_write_batch(_with_targets)`, etag caching.
  - `pim/send.rs` - `send_message` / `send_raw_message`, send-as stamping,
    the deferred-send-time property, and the scheduled-send handle codec
    with `cancel_scheduled_send` / `reschedule_send`.
  - `pim/drafts.rs` - draft create/update/discard/send plus the
    `DraftPatch` and `SendRequest` to Graph message-body projections.
  - `pim/search.rs` - `search` / `search_messages`, the KQL and OData
    filter builders, the shared-mailbox walk, and the versioned opaque
    search cursor (`SearchCursor`, `encode_/decode_search_cursor`).
  - `pim/containers.rs` - container list and CRUD across primary, shared
    and public namespaces, well-known folder roles, `container_from_folder`,
    and `trash_container_id` with its per-mailbox cache plus
    `container_is_trash`.
  - `pim/identities.rs` - identity snapshot and vacation (automatic
    replies) get/set with their Graph datetime projections.
  - `pim/threads.rs` - the thread doors `thread_hydrate` / `move_thread` /
    `delete_thread` and their owner routing.
  - `pim/hydrate.rs` - typed hydration: `message_hydrate`,
    `ews_read_folder`, the public-folder EWS read arm, and the Graph-JSON
    and EWS-item projections onto `Message`.
  - `pim/common.rs` - the few helpers two or more of the above share:
    `object_id_from_value`, `pim_protocol_error`,
    `graph_extended_property_id`, and the Graph time formats.
  - `pim/tests/` - tests grouped by production owner: common projections,
    containers, drafts, hydration, messages, search, send and threads. Replay
    policy tests keep their transport builders in `replay.rs`; helpers used by
    one topic stay in that topic.
- `filters.rs` - Stage 2 Inbox `messageRules` typed-rule
  list/create/update/delete plus local validation. Rule create, update and
  validation accept native primary-mailbox folder IDs for `MoveTo`. They
  reject public and shared folder namespaces locally so an Outlook user gets
  a destination error before submitting a rule to the primary Inbox.
- `blob.rs` - `open_blob` / `open_blob_range` over Graph
  attachments (`/messages/{id}/attachments/{aid}/$value`),
  including the reference-attachment short-circuit, plus
  `open_raw_rfc822` (whole message via `/messages/{id}/$value`).
- `cloud.rs` - `host_attachment`: OneDrive resumable upload + `createLink` in one
  call. Session/link POSTs go through `GraphClient::post` (conflict `rename`); the
  pre-authed chunk PUTs and the session cancel go through `execute_aux` with
  `AuxTarget::Anonymous` (no bearer, redirects disabled per request) and the
  upload resumes on `202 Accepted`. The session's `uploadUrl` is admitted at
  receipt, before any PUT, by the rule that lives in `origin.rs` as
  `Base::admit_upload` (reusing the shared `validate` shape rule), yielding an
  `UploadUrl` that is the only thing the anonymous send path accepts. The rule:
  an absolute `https` URL on any host without userinfo, or plain `http` only on
  the configured Graph origin (which already holds the account bearer). This
  module's `admit_upload_url` only classifies a refusal: anything else is
  `GraphError::ContractViolation` -> `Protocol(ContractViolation)`,
  and the refusal never quotes the URL, since the URL is itself the session
  credential. Same-origin admission cannot apply (session URLs live on
  SharePoint and OneDrive hosts, never the Graph host) and there is no host
  allowlist: Microsoft documents `uploadUrl` as opaque, and the hosts vary by
  tenant, product and national cloud. Redirects are disabled because the
  transport's redirect walk cannot apply the upload rule to a hop, so following
  one would send the chunk, and a URL that is itself a credential, somewhere
  never admitted; Graph's upload flow does not redirect, so a 3xx on a chunk
  PUT is `Protocol(ContractViolation)` naming the status and never the
  `Location`. A failed upload deletes its session on its own bounded budget
  (`SESSION_CANCEL_TIMEOUT`), separate from the upload budget because the upload
  may have failed exactly because that budget ran out: one anonymous `DELETE`
  on the admitted URL, retaining its typed compensation outcome without
  replacing the upload's own error (every `AuxTarget::Anonymous` request is
  sent `credential_url()`, so a failed chunk PUT and a failed cancel both come
  back through `bifrost_net::Error::redact_request_text`, since the
  transport's error text names the URL and both reach exports; an unfollowed 3xx on the
  cancel is a `Failed` compensation, `Protocol(ContractViolation)` naming the
  status and never the `Location`, not a cancelled session), skipped once the
  account has shut down and abandoned if shutdown fires mid-cancel, and not
  spawned, so a caller who drops the hosting future gets no cancel and the
  session expires on OneDrive's clock. A 202 must carry a valid resume offset
  (`admitted_resume_offset`): an unparseable body, a missing
  `nextExpectedRanges`, or a first entry that is not a byte range is
  `GraphError::Json` -> `Protocol(ParseFailed)`; an empty range list, an
  offset that does not advance, one past the end of the bytes just sent, or
  one that reaches the total (every byte acknowledged without the 200/201
  drive item) is `Protocol(ContractViolation)`. No offset is ever guessed,
  because resuming at the chunk end skips bytes the server did not accept. An
  offset short of the chunk end is legitimate on any chunk, the final one
  included. The whole upload has one budget
  (`UPLOAD_TOTAL_TIMEOUT`), carried INTO each chunk PUT as the remainder of
  its bifrost-net end-to-end deadline (`execute_aux` exempts any request that
  passes its own budget from the account execution budget below), so an expiry is classified at the stage it
  hit (`Transport(Timeout)`, `Unsent` before dispatch or between chunks,
  `InFlight` awaiting headers); a timer around the loop threw that stage away
  and reported the expiry as a provider parse failure. A shutdown between
  chunks is `Unsent` (no file exists until the final chunk is accepted), one
  that cuts a PUT short is conservatively `InFlight`, so this non-idempotent
  upload reconciles rather than replaying into a second file. `ShareScope`:
  `Anyone -> anonymous`, `Organization -> organization`.
- `error.rs` - blob-not-byte-stream warning helper. Classification
  helpers live in `graph_error.rs`.

`client/test_support.rs` owns the test-only response builders, script state,
request records and `GraphClient` scripting/recording methods. `client/tests.rs`
exercises the client itself. The support module compiles only under `cfg(test)`;
production funnels retain only their recording hooks and shared-state field.
`account/graph_error/` holds the classification, unsupported-constructor and
replay test modules beside their production owner.
`account/ews_stream/tests/` holds stream tests and a `session` submodule of
in-memory transcripts; `ews_stream/replay_tests.rs` pins transport replay policy.

`GraphClient` owns the REST test seam. Every REST helper - raw MIME import
included - funnels through one private `execute_wire`, which adapts the
production `bifrost_net::Response` into a Graph-local wire response. JSON
bodies are serialized by the funnel rather than by `RequestBuilder::json`
(identical bytes and content type, plus the same `EncodeBody` failure) so the
funnel is non-generic and the one non-JSON body can share it; `post_mime`
previously built its own request on `AccountNet` and was the one wire path the
seam could not see.

The funnel sends `Content-Type` only when a request has a body: JSON writes use
`application/json`, and raw MIME import uses `text/plain`. Bodyless GET, DELETE,
and POST requests carry no content type.

Responses are scripted at the WIRE, not at the funnel.
`script_rest` / `script_aux` install a `bifrost_net::test_support::
ScriptedDispatch` and bind an `AccountNet` to it, so a scripted status travels
the production retry loop, rate-limit permit, redirect walk, and bandwidth
meter before the funnel sees anything. Only the request RECORDING stays local
(`record_wire` / `record_aux`), because this crate's recorded shape is richer
than the transport's `RequestSnapshot`: the JSON body arrives parsed and
`If-Match` / `Prefer` are lifted out of the header bag.

This replaced a Graph-local response queue that restated bifrost-net's status
contract in an `into_net_outcome` helper. That restatement is what xc-3 was
filed against: a copy of a contract can agree with itself while disagreeing
with the transport, and this one did - it answered a 401 with `AuthLost`
directly, hiding the fact that bifrost-net forces a token refresh and reissues
the request on a budget separate from `max_attempts` first. A Graph path
meeting a transient 401 recovers without surfacing an error at all.

Consequences worth knowing when writing a test:

- REST and aux share ONE dispatcher, because in production they share one
  wire. A test scripting both lists its responses in wire order, and that
  ordering is itself an assertion (see `hosting_an_attachment_uploads_then_
  mints_a_link`, whose order is session, chunk, link).
- The default policy is `RetryPolicy::disabled()`, so one scripted response
  answers one request. `script_rest_with_retries` opts into the production
  policy for a test that wants to pin the retry loop itself;
  `wire_attempts()` reports the transport's own request count, which is where
  a retried attempt is visible - it is not a second funnel call.
- A script that runs out panics inside bifrost-net's dispatcher rather than
  reaching the network. Same guarantee as before, now enforced once for every
  crate riding the transport instead of per crate.

The script is shared with every client derived from the one a test holds
(`for_shared_mailbox`, `with_outlook_base`), the way `AccountNet` already is, so a foreign-mailbox request - issued by a client
minted inside `GraphAccount::new` - is scripted and recorded alongside the
primary's. That sharing silently weakens any test written past it: a derived
client answers from the primary's queue and records into the primary's log,
so the seam alone cannot say WHICH client issued a request. Asserting the URL
does not recover it either on the delta paths - `initial_delta_url` builds
its `/users/{mailbox}` prefix off `GraphScope::client` independently of which
client then sends it, and a `nextLink` / `deltaLink` is whatever Graph
minted - so a walk that fell back to the primary would produce byte-identical
requests. (The per-message write paths do not have that problem: there the
URL is built from the selected client's own prefix, so the URL IS the routing
evidence.) Where the distinction matters, a test roots the shared client in
its own `GraphClient` (`new_for_tests_with_shared_clients`) and arms the
primary with an EMPTY script, so a fallback hits the exhaustion panic instead
of passing quietly - the pattern the foreign delta walks, the thread-keyed
doors, and the mailbox-aware search cursor tests all use. When a test's
account-wide request legitimately goes to the primary (`delete_thread`'s
`/$batch` POST), the primary is armed with EXACTLY that one response, so a
misrouted lookup consumes it and the next primary request panics. The same
applies to every `$batch` POST: `message_reactions` and `get_stream` hydration
always post through the primary client, correctly, because `/$batch` is
account-global on Graph, while their subrequest URLs carry the `/users/{owner}`
prefixes. On those surfaces the routing evidence is subrequest-level only, so
a test asserting owner routing has to read the batch body, not the client the
POST went to.

Two smaller funnels sit beside the REST one, for the wire paths that are not
Graph REST JSON calls. Both now share the REST dispatcher:

- `GraphClient::download_stream` - blob and raw-RFC822 byte streams. Tests
  script the chunk sequence (`ScriptedDownload::Chunks`, framed individually
  by `Canned::Stream` so "the blob stream forwards every transport chunk"
  is checkable), a ranged read (`PartialChunks`, a 206 plus the
  `Content-Range` it answers with), an open failure (`FailedStatus`, which is
  how a 405 "not a byte stream" and every 4xx arrive: bifrost-net resolves the
  status before yielding a body), or a mid-body failure (`ChunksThenError`,
  the only failure the status check cannot pre-empt, surfacing as
  `Error::Network`). The recorded request carries the URL and the caller's
  `ByteRange`.

  `PartialChunks` exists because bifrost-net refuses a ranged read that does
  not return 206 with a `Content-Range` matching the requested window. The
  old Graph-local queue handed back chunks regardless of range, so a ranged
  test could record a `ByteRange` the account never actually put on the wire.
  The scripted header is now checked against the real request.
- `GraphClient::execute_aux` - the pre-authenticated OneDrive chunk PUTs and
  session cancel `DELETE`, and the Autodiscover POST. These are explicitly
  `Unmetered`; bearer handling differs from `execute_wire`. The recorded
  request keeps the header list verbatim (`Content-Range`, `SOAPAction`) plus
  whether a bearer was attached, so "the pre-authed session URL never carries
  the Graph token" is an assertion rather than a comment. Whether a bearer is
  attached is decided by the `AuxTarget` variant, not a flag: only an
  admitted URL can carry it (see "Which URLs may carry the bearer").

The REST, aux, and download surfaces no longer have the graph-T1 limitation:
because they script at the wire, retry, backoff, the rate-limit permit, the
redirect walk, and the ranged-read contract all run below the script and are
observable (`a_transient_5xx_is_retried_below_the_graph_funnel` pins one
funnel call against two wire attempts).

EWS keeps its own `EwsExecute` seam, which answers at the EWS funnel and so
still sits above the transport - the one place graph-T1's gap remains.
`EwsClient::execute` does post through `AccountNet`, so it COULD be scripted
at the wire; it is not, because the trait double replaced three failed
review-only rounds and immediately caught four defects, and the marginal gain
(observing retry on SOAP posts) does not justify rebuilding a working seam.

Calendar/contact primitives live in `calendar.rs` and `contacts.rs`. Graph
calendar `color` is a provider token (not projected); reads request `Prefer:
outlook.timezone="UTC"`. Inbound, Graph's daily/weekly/monthly/yearly
patterns map to an RRULE. A present recurrence whose pattern, or pattern kind,
is absent or unrecognised has nothing to write even a frequency from: it is
delivered with no rule and its recurrence marked `incomplete`, still a series
and not a one-off. A rule requested over such a stored series on a startless
patch sets the pattern, so it is compiled as a full replacement, its end
included; refusing it would leave the user no way to re-set the schedule
without moving the start. The EWS public-folder lane reads the same way: an
unknown or missing pattern element, an empty `Recurrence` and a
`RecurringMaster` that omits its `Recurrence` deliver the row with no rule
and `incomplete`, and a missing or unknown range element is an unknown end,
never a failed row. The REST lane reads Graph's `type` (selected beside
`recurrence`; `fetch_graph_event` takes every field) for the same reason: a
row typed `seriesMaster` whose `recurrence` is absent or null is delivered
with no rule and `incomplete` on its series clock, and a row typed
`occurrence` or `exception` with no readable `originalStart` is keyless and
`incomplete`. A recognised `type` decides the row's kind; without one (a list
link minted before `type` was selected) the recurrence object and
`originalStart` are the evidence, as before. The writer classifies the fetched
row the same way, so a startless rule on a master Graph returned without its
recurrence object is a replacement anchored on the fetched start, not the
"does not recur yet" refusal. Every field is read the way Graph holds it, by one set of readers that the
write path's admission check shares: weekday, `index` and `firstDayOfWeek`
names in any case (Graph's own examples capitalise weekdays), an absent
relative `index` as Graph's documented default `first` (`BYSETPOS=1`), an
EWS yearly pattern (which has no `Interval` element) as interval one, and an
EWS range end with a zone suffix by its leading date. A field that still
cannot be read (an unrecognised name, a missing or out-of-range day or month,
a missing interval or one outside 1 to `i32::MAX`, a count outside that
range, an unparseable or missing end date, a missing or unknown range) is
left out so the rule falls back to what RFC 5545 takes from `DTSTART`, the
rule still parses under the shared rule grammar (no `BYSETPOS` without its
`BYDAY`, no yearly `BYMONTHDAY` or relative parts without their month, no
out-of-range number), and the event's recurrence is marked `incomplete`; an
Outlook user expects a meeting Graph returned oddly still shown as recurring,
not turned into a one-off or failed. An absolute day 29 to 31 that some month of the pattern lacks is read as
`BYMONTHDAY=28,..,N;BYSETPOS=-1`, since Exchange places it on such a month's
last day where a plain RFC 5545 `BYMONTHDAY=N` would skip the month; a weekly pattern with an interval above one also carries `WKST` from
`firstDayOfWeek` (Graph's default Sunday when absent, RFC 5545's Monday
implied when it is Monday). Outbound recurrence is REFUSED, never degraded,
on both create and patch, because a dropped rule writes a one-off and a
dropped part writes a different series than the one asked for. An RRULE that
is valid RFC 5545 but that Graph's `patternedRecurrence` (or this mapping)
cannot express is `Unsupported`: sub-daily frequencies, a `BYMONTHDAY` counted
from the month end other than a lone `-1`, several ordinal `BYDAY` values, a `BYSETPOS` outside 1 to 4
or -1, a part Graph would ignore for the chosen pattern type (`BYDAY` on an
absolute pattern, `BYMONTH` on anything but yearly, `BYSETPOS` on an absolute
pattern), and the RRULE parts with no Graph field at all. A value that is not
an RRULE at all (no `FREQ`, an unknown frequency, an unknown, repeated or
`NAME=VALUE`-less part, both `COUNT` and `UNTIL`, a non-weekday `WKST`) is `Request(Malformed)` naming `recurrence.rrule`; a start
that does not begin with a date is `Request(Malformed)` naming `start`.
`RDATE` and `EXDATE` are refused `Unsupported`: Graph has no carrier for extra
occurrences, and an excluded occurrence exists only as a deletion after the
series is written, which one create or patch cannot do. An absolute series
that reaches a month lacking its day (the 31st every month from January,
February 29th every year), whether the day is explicit or taken from the
start, is `Unsupported`: RFC 5545 skips a date the month does not have, while
Graph moves the occurrence to the month's last day, so writing it would add
occurrences. Only the months the series actually visits within its `COUNT` or
`UNTIL` count, so the 31st every sixth month from July is written as is. The
month-end forms are not refused, because they mean Graph's placement: the
clamp form `BYMONTHDAY=28,..,N;BYSETPOS=-1` is written as day N, and a lone
`BYMONTHDAY=-1` (no `BYSETPOS`, no `BYDAY`) as the longest day of the month,
31 monthly and the named month's longest yearly (February 29th, which Exchange
places on the 28th in a common year); an Outlook user who picks "last day of
the month" expects it saved. Equivalent shapes are rewritten rather than
refused: `DAILY` with `BYDAY` at interval 1, and every
such weekday of each month or year, become weekly patterns; a lone ordinal
weekday (`2MO`, `-1FR`) becomes a relative pattern's index; values RFC 5545
takes from `DTSTART` (the weekday, the day of month, the month) come from the
event start; a timed `UNTIL` becomes the inclusive local end date in the
event's zone (see the cutoff rule below); and `WKST` is carried
as `firstDayOfWeek` on weekly patterns. The range `startDate` is the series'
local start date. A `RecurrenceEdit::Set` with no `start` on an event that
already recurs is one of two things, decided on the rule text. When its RRULE equals
the rule a consumer reads for the stored series (parts in any order, `BYDAY`
as a set, numbers by value, `INTERVAL=1` and `WKST=MO` as the defaults they
are, no part named twice, and a lone `BYMONTHDAY=-1` as any stored absolute
day that lands on the last day of every month it visits), it is an echo: the PATCH leaves `recurrence` out and
Graph keeps the series as it holds it, range start and interval phase included,
so an Outlook user editing a series' title never has its schedule rewritten or
refused. Graph keeps the end as a date, so the rule read back carries a DATE
`UNTIL` where the client may have written a timed one; a timed `UNTIL` matches
the stored end when the cutoff rule below, judged against the series' clock
(the fetched event start's time of day in the series zone, midnight for an
all-day series, whose date is not needed for it) and the stored pattern, lands
on exactly the stored end date, so a client re-sending the rule it wrote keeps
its series. It is not an echo where that clock cannot be read or the cutoff
is undeterminable. An echo of an inexact projection (the read projection could
not read a stored field that decides which dates occur) is still an echo, DATE
or timed: the client re-sending exactly the rule it was shown is not asking to
change the schedule, and compiling it as a replacement would overwrite the
stored series with the lossy one. The timed cutoff is placed on the stored
pattern, the series being kept, whose admission check proves only from fields
it can read, so cutting the stored series there and finding its own end means
it is unchanged. For the same reason the shown rule of an inexact projection
with only its range changed is a range edit, not a replacement: `UNTIL` moved
or added, `COUNT` changed or added, or a shown end dropped. The PATCH sends
the stored recurrence back with pattern, range start and zone as Graph holds
them and the range rewritten whole, whatever kind it had: an `endDate` range
ending on the new inclusive end (a DATE as is, a timed cutoff placed as
above), a `numbered` range of the new count, or `noEnd`, the unused terminal
fields left out. An Outlook user changing when a series ends expects its days
kept, and the request is no evidence the lossy pattern was meant. A `COUNT` is
counted by Graph from the kept range start, the origin the shown `COUNT` was
read from, so it means what the consumer read. An explicit bound replaces an
unreadable stored one (an unreadable end or count, an unknown range kind);
the shown rule, which left that bound out, is still an echo. The shared RRULE
parser validates the original text before matching, so malformed or repeated
`COUNT` or `UNTIL` parts are refused as `Request(Malformed)`. `COUNT` must be
a single unsigned integer from 1 to 2^31-1. An end is refused before the
stored range start or the event start (the first occurrence) or where the stored pattern proves the
range empty, and refused as `Unsupported` where the stored range start cannot
be read, where an end moved earlier, or added to a series with no readable
`endDate` (Graph returns a placeholder `endDate` on other range kinds), has no
datable event start to prove the first occurrence kept, or where a timed
cutoff cannot be placed (no datable start, an undeterminable cutoff), rather
than compiled into the lossy rule. A caller
that does mean to replace the pattern spells a part the shown rule left out.
An explicit `INTERVAL=1` counts as one where the stored interval could not be
read, and `WKST=MO` on a weekly series not known to run every week whose week
start is not known to be Monday (the shown rule leaves the week start out
there even when it reads Sunday), since each then supplies or changes a field
the shown rule did not carry; where the field was read as the default or
decides nothing, the default is read as the default. Over an exact projection the
same request is an ordinary replacement. Any other rule replaces the series and is anchored on the fetched
event's start, the rule's DTSTART, dated in the series zone and decoded under
the event's fetched all-day mode; never on the stored range start, which Graph
may hold earlier than the event start, where Graph would then add meetings the
rule does not have, push the first meeting out of a `COUNT`, and take pattern
defaults and the interval phase from the wrong date. A fetched start that
cannot be dated makes a replacement `Unsupported` rather than anchored on a
guess, including on a series reporting no zone at all, whose UTC-read start
has no knowable local date. A master holding no stored range (or no
recurrence object) needs none: its start is dated in `originalStartTimeZone`
and that zone is written on the new range as `recurrenceTimeZone`, there
being no reading of Graph's to keep, so Graph reads `startDate` on the clock
it was dated on. That path requires a reported mode and a resolvable
zone; an unreported `isAllDay` is `Unsupported`, and a restated start
anchors it. An all-day series (with a range or without) is never dated from
its UTC-read start, which need not show the civil date Graph holds (a UTC+12
calendar's Tuesday series reads as Monday): its first date is the civil date
of its start read again on its own clock (`read_all_day_clock`, the read
described below for mixed pairs), and its clock is midnight. That read is made
only when the plan consumes the date - a replacement, a start move judged
against the stored start, an `UNTIL` that does not move a stored end later and
does not already empty the range from its stored start - so an echo, a clear,
and an end edit keeping the stored pattern and range start (`COUNT`, `NoEnd`,
a later end) send no second read; a changed rule that compiles as a
replacement needs the date even where only its end differs
(planning stops with `PatchPlanError::NeedsCivilStart` and is run again on the
same snapshot once read). A read that cannot establish the date, an
originalStartTimeZone that does not resolve, or a range whose explicit
`recurrenceTimeZone` is not the event's own zone (the event's date need not be
the range's there) leaves no date, and the write that needs one is
`Unsupported` asking for a restated start; a read under another change key is
`ConcurrencyConflict`, and a failed read keeps its own error. When a patch
copies an all-day master's start, recurrence uses the stored civil date. A range edit still needs the stored
range start. The echo is recognised before the rule is
compiled, both before the fetch (where only a malformed rule is refused) and
after it, since Graph may hold a series in a shape this writer would refuse to
produce (a relative yearly pattern with an `index` the projection cannot read
reads back as every Monday of a month). On an event that does not recur yet a
startless rule is `Unsupported`, since its UTC-normalised start can sit on a
different day than the local one Graph wants and an empty `startDate` is never
sent. A patch that moves `start` on a recurring event without restating the
recurrence re-sends the event's own recurrence with the range start moved along;
the moved start is read by the same rule as an anchor, so one that does not
begin with a date is `Request(Malformed)` naming `start`. A patch `start` equal
to the start the read projection shows for the fetched row (`EventTime`
equality: value, zone and attached instant, so a start restated in another
zone is a move even at the same instant), sent in the stored all-day mode, is a
copied read and moves nothing: the range is not re-dated, a restated rule is
matched as a startless one is (so a full read copy is an echo), and a
replacement anchors on the stored start, the copied start anchoring only where
a startless patch would be refused for want of one. An Outlook user editing a
series' title from a full copy expects its schedule kept, and re-dating would
discard a range Graph holds earlier than the first meeting, shifting the
interval phase or a `COUNT` origin. On an event that
already recurs, a patch `start` (with or without a restated rule) is dated in
the series zone - the range's `recurrenceTimeZone`, else the event's
`originalStartTimeZone` - not in its own: a start read back under the UTC
`Prefer` is spelled in UTC, and Monday 00:30 in Oslo is a Sunday in UTC, which
would move both `startDate` and a weekday or month day the rule takes from it.
The start is read as emitted, after the all-day conversion: an all-day start
keeps its own civil date, a timed one is turned into its instant and dated in
the series zone, which also reads a UTC `UNTIL`. That zone is written on the
range as `recurrenceTimeZone` (an explicit one sent back as Graph spelled it;
one inferred from `originalStartTimeZone` only when it resolves, so a
`tzone://Microsoft/Custom` marker there is never turned into a range zone), so
the range is not re-read in the zone the start is sent in; a rule restated
without a `start` sends back only a range zone Graph already holds. A series
reporting neither zone is anchored on the start's own date with no range zone,
whatever the start's zone, as Graph then reads the range in the event's zone.
Otherwise, where the date cannot be determined
the patch is `Unsupported` rather than written on a guessed weekday: a series
zone that cannot be resolved (unless the start is a wall clock in that same
zone), a start zone that cannot be resolved, or a wall clock a DST fold or gap
places on two different dates in the series zone. A create, and a patch on an
event that does not recur yet, anchor on the start's own date and send no range
zone, so Graph takes the event's.
A range is never written ending before it starts, and is never repaired by
moving a bound, since either repair writes a series nobody asked for and an
Outlook user moving a series past its "end by" date is asked to change the
end. Graph's `endDate` admits its whole day, so a timed `UNTIL` (UTC, or
floating and read as a wall clock in the series zone) ends the range on its
date in the series zone when the occurrence on that date starts at or before
the cutoff, and on the day before when it starts after: a daily 10:00 meeting
cut at 09:00 does not gain its last day. The series' time of day is the
start's clock in the series zone (midnight for an all-day series); a rule
restated without a `start` reads it from the fetched event's start. A UTC
cutoff is compared as an instant against every DST reading of that
occurrence. Where the answer is not determinable the write is `Unsupported`,
not guessed: a start clock that cannot be read, a DST fold putting the
occurrence on both sides of the cutoff, a DST gap skipping its clock on that
date, a UTC cutoff in a series zone that cannot be resolved, and a UTC cutoff
a DST rollback across midnight leaves inside a repeated day. A cutoff date the
pattern cannot select needs no clock and stands. A DATE `UNTIL` admits its
whole day. A create or restated rule whose end, projected this way, falls
before the range start is `Request(Malformed)` naming `recurrence.rrule`,
which includes a cutoff before the first occurrence's time of day on the start
date. A written rule whose event start falls on a date the pattern cannot select
(`FREQ=WEEKLY;BYDAY=MO` from a Tuesday) is `Request(Malformed)` naming
`recurrence.rrule`, the caller's contradiction as on every provider (JMAP,
Google and CalDAV judge it with `RecurrenceRule::admits_start`): Graph's first
occurrence is the first pattern date on or after `startDate`, so the meeting on
the start would be silently dropped, RFC 5545 leaves an unsynchronized start
undefined, and moving the start onto the pattern writes a start nobody asked
for. The check ignores the interval and `firstDayOfWeek`, which only remove
dates. The event start is the create's or patch's own `start`, or for a
startless replacement the fetched start it is anchored on (a stored Monday
series restated to Wednesdays is refused). An echo is not checked, so a rule
sent back over a start its stored pattern already skips stands as Graph holds
it. A start-only move keeps Graph's pattern as held, and one onto a date that
pattern cannot select (a Monday series moved to a Tuesday) is
`Request(Malformed)` naming `start`: an Outlook user moving a series onto
another weekday restates the pattern. It is judged against the stored event
start (the series' first meeting, not `range.startDate`, which may lie before
it; on an all-day series its civil date) and refused only where that start was
itself on the pattern, so a series Graph already holds off its pattern is not
refused for it. Where the stored start cannot be dated, whether the
disagreement is the caller's is unknown, and the move is `Unsupported` (restate
the recurrence with it) rather than `Request(Malformed)`. An end
before the start is still refused first as `Request(Malformed)`. An ordered
range in which no date can carry an occurrence of the pattern (a Monday-only
series from a Tuesday start to the Wednesday after) is
refused too, since Outlook refuses a recurrence with no occurrence in its
range: a new rule is `Unsupported` (RFC 5545 counts its start as an instance,
which Graph cannot hold), and a start-only move that empties a stored
`endDate` range is `Request(Malformed)` naming `start`. Emptiness is judged
with the interval and `firstDayOfWeek` ignored, which only add candidate
dates, so a range empty only because the interval skips its one candidate
(whose phase Graph's documentation leaves open for an off-pattern range start) is
written. A start-only move past an `endDate` range's stored end date
is `Request(Malformed)` naming `start`; the caller restates the recurrence
with a later end. An end on the start date is valid when that date can carry
an occurrence, and a stored end or pattern this crate cannot read is sent back
unchecked.
An explicit `RecurrenceEdit::Rule` compiles the authored rule and its end
through the replacement path, even when the rule matches the stored projection.
It uses the same start anchoring as a replacement `Set`. Graph has no
RDATE or EXDATE fields to rewrite. `RecurrenceEdit::End` requires a stored
pattern and range and refuses any supplied `start` or `is_all_day`, even a
copy of the stored value. It writes the stored pattern and range start and
zone with only the range kind and terminal fields replaced. A timed cutoff
uses the stored pattern and clock under the same cutoff rule as a legacy
range edit. An Outlook user changing when a series stops expects its dates
and count origin kept, including when the stored pattern has no exact RRULE
projection. Both variants use the schedule update's If-Match guard and refuse
on occurrences and exceptions.
`RecurrenceEdit::Clear` clears the series (`"recurrence": null`); a
`RecurrenceEdit::Set` carrying no rule and no dates, as a series whose pattern
could not be read is delivered, is a copied read and leaves the series alone
(`reference/types.md`, "Recurrence patches"), so a title edit never turns
such a meeting into a one-off. A rule or a `Clear` on a row the fetch
classifies as an occurrence or exception (`type`, else `originalStart`) is
`Unsupported` before the write: the schedule belongs to the master, and an
Outlook user editing one meeting expects only that meeting touched. A `Set`
marked `incomplete` (an inexact pattern read) is honoured as the echo or range
edit it is against the stored series; one that would replace the series is
`Unsupported`, since it would write the lossy shown rule over whatever series
the patch lands on, and a caller replacing the pattern sends a recurrence it
built. A create has no stored series to echo, so `create` refuses a
recurrence marked `incomplete` `Unsupported` before any request, even one
with no rule (an unreadable pattern would otherwise be created as a
one-off; `reference/types.md`, "Recurrence on create"). An empty attendee list in a patch is sent as `[]` and
clears the attendees, where omitting it had left them in place. Outbound times map a conservative IANA
-> Windows table, refused pre-payload by what the refusal is about: a
slash-shaped (IANA) id missing from the table may be a real zone this crate
has no Windows name for, so it is `Unsupported`; a slash-free multi-word
value passes through as a Windows id, and anything else that is neither
(`"foo"`, `""`) is `Request(Malformed)` naming its field (`start.timezone` /
`end.timezone`). The read projection
yields an EMPTY `start` for "Graph did not say" (a delta tombstone with no
`start`, or a null `dateTime`), and a read-modify-write consumer echoes
it back; unguarded it reached the wire as `dateTime: ""` under a defaulted UTC
zone. A missing or valueless `end` projects as `CalendarEvent.end` `None`,
which echoes into a patch as no end change, but a caller may still pass an
empty end explicitly. `reject_unusable_write_times` runs first in `create` and `update` (before
the timezone checks, the fetch and the calendar-move refusal): an empty or
whitespace `start` is `Request(Malformed)` naming `start` on both, and an empty
`end` on a create is `Unsupported` (no end is invented). An empty `end` on a
patch is not refused: `graph_event_from_patch` drops it, before it can feed the
all-day inference or `isAllDay`, so an echoed event leaves the stored end
alone. Shared `EventTime` values own parsed dates, local times and instants;
the create payload and returned event derive `is_all_day()` from their starts.
Malformed touched bounds and incompatible or reversed bound pairs are refused
through shared validation before I/O, each bound first resolved in its zone
(a floating one in UTC, the zone written beside it) so the pair orders by
instant. A timed zoned bound carrying an instant its wall clock does not
resolve to in the zone it goes out in (the Windows name `graph_time_zone` maps
it to, read through that name's canonical IANA row), such as the second pass of
a fall-back hour, is refused `Unsupported`: a Graph `dateTime` names that wall
clock's earlier hour. On a create the refusal runs before I/O; on an update it
runs after the fetch, because a bound that copies the read (equal to the read
projection's value for it, instant included, in the stored mode) is left off
the wire instead (`drop_unwritable_echoes`): Graph already holds it, and an
Outlook user renaming a series that starts in that hour expects the rename to
land, not a refusal over a time they never touched. An edited bound there is
still refused. Under that same `If-Match`, every copied timed bound is left
off, not only one in a fall-back hour: a one-off is shown on the UTC clock the
read's `Prefer` spells it in, and writing a full read copy back sent
`timeZone: UTC` beside the same instants, rezoning the event, where an Outlook
user renaming a meeting expects its time zone kept. An edited bound beside a
copy goes alone (ordered against the stored other bound, below). The dropped
start still informs the recurrence write: an echoed rule stays an echo, a
master replacement with no stored anchor dates from it, and a one-off gaining
a rule from it is dated in the event's own zone (`originalStartTimeZone`,
written as the range's `recurrenceTimeZone`; `Unsupported` when that zone does
not resolve), so a 09:00 New York meeting made weekly stays at 09:00 New York
across clock changes. Pair ordering on an update runs after the fetch, on the
bounds as they will be written. A range is read on the viewer's clock (`EventRange::window`,
`reference/types.md`, planned in `graph_range_window`): a floating or date
bound is the viewer's wall clock or start of day, a zoned bound resolves in
its zone (Windows names included), and one nothing resolves is refused
`Request(InvalidArgument)` before any request rather than read as UTC. The
REST `calendarView` receives the window's instants in UTC, since Graph reads
a zoneless bound as UTC; the public-folder CalendarView reads the same
instants. The REST page cursor (`paging::encode_bound_link_cursor`) carries the
`nextLink` beside the walk it continues: the calendar id and the two UTC bounds
as sent. The link holds the first request's calendar and interval, so a cursor
reused under another week, viewer zone or calendar used to keep fetching the
old walk; it is now refused with `invalid_page_cursor`, the restart-paging
signal an Outlook user flipping weeks expects. The viewer zone acts only
through those bounds (responses are pinned to UTC), and the page size is not
bound: the original `$top` rides the link. Accepted limit: only the timed window is sent and no local guard
runs on these lanes, so an all-day row on a calendar kept in a zone far from
the viewer's can fall outside a query for its own date. Graph's all-day
selection basis is not established here, and the REST projection takes an
all-day row's dates from the UTC clock it requests, so those labels cannot
yet back the covering query and label pruning bifrost-google uses; the
viewer's own zone, the common case, selects exactly. A patch's requested mode is its explicit `is_all_day`, else the kind
of its supplied start, else of its supplied non-empty end. A patch carrying
both bounds sends that mode as `isAllDay` beside them. A patch carrying fewer
is `Unsupported` when its requested mode differs from the fetched item's own
`isAllDay` (absent read as timed, as the read projection shows it), as on
Google: Graph needs an all-day event's two bounds at midnight in one zone and a
timed one's clocks stated, and filling the missing bound from the fetched
event would choose a zone, span and series anchor nobody chose, from a
UTC-projected read that does not establish a stored all-day bound's civil
date. An Outlook editor holds both bounds while "All day" is toggled and can
restate them. A partial patch in the stored mode sends no `isAllDay`, so a
conversion made between the fetch and the write is not undone by a flag
alone; a startless recurrence replacement is therefore always in the stored
mode, and its timed `UNTIL` is judged against the stored clock. A patch
carrying exactly one all-day bound in the stored mode, under an `If-Match`
naming the fetch and with no recurrence change, is completed into a pair with
the other bound as the read shows it (`complete_one_all_day_bound`) and then
takes the copy rules below: a lone bound that copies the read is no edit, and
an edited one is written beside the kept bound's civil date, so an Outlook user
dragging only the last day of a multi-day event keeps its first. A lone bound
named on a zone other than the event's own keeps the refusal (`Unsupported`,
send both bounds), as does any one-bound all-day patch outside those
conditions, since the untouched bound's zone and civil date are then unknown.
When every supplied all-day bound copies the read and the mode stays the
same, the bounds stay off the wire. Adding a rule to a one-off from its read
copy anchors on its stored civil start, so making it repeat keeps the first
day an Outlook user sees. A pair mixing a copied all-day bound with an edit
reads the event again under `Prefer: outlook.timezone` naming its
`originalStartTimeZone` (`read_all_day_clock`). The pair uses the copied
bound's civil date at midnight in that zone. An all-day edit uses the date
the caller named at midnight in the same zone. A timed edit retains its
authored time and zone, with the edited bound determining the mode when the
caller omits `is_all_day`. Ordering and recurrence planning use the restored
bounds. A mixed pair can change the rule on a series master or add one to a
one-off, sharing the guarded civil read with recurrence planning. This keeps
the day the user left alone and the time they entered. Exchange is assumed to
keep all-day dates in the creation zone. No usable zone, a zone that cannot
be written under its own name, a second read identifying a different event
or mode, mismatched start/end zones, or a copied bound without a proven
civil midnight produce `Unsupported` before PATCH. A different change key
produces `ConcurrencyConflict` and a missing usable key produces
`Protocol(MissingField)`. A timed
patch carrying one bound is ordered against the other bound as fetched, by the
instant the sent value names on the wire (after mode conversion and Windows
zone mapping, a Windows id read through its canonical IANA row), and an
inversion is `Request(Malformed)` like an inverted pair. The check, like
leaving a copied bound off the wire, runs only when the outgoing `If-Match`
names that fetch (no caller version and a usable fetched change key, or a
caller version equal to the fetched change key's etag), so a stale caller version
reaches `If-Match` and is reported as a conflict; and only when both instants
are established, so an unmapped zone or a wall clock in a daylight-saving
fold or gap is left to Graph.
Graph and public-folder EWS reads retain provider timezone names, while range
and recurrence writers consume the shared parsed clock rather than re-parsing
its spelling. An `EventId` without
the calendar separator was never minted here, so `split_event_id` refuses it
as `Request(Malformed)` with field `event`. A server-derived organizer, a
non-`Confirmed` status, and an RSVP value Graph has no action for stay
`Unsupported`. `responseStatus` maps to
`self_response`; RSVP uses native `accept`/`decline`/`tentativelyAccept`.
Contact and calendar patches accept `expected_version: Option<ServerVersion>`.
A read-minted Graph ETag of the matching object type is sent verbatim as
`If-Match`; a 412 is `ConcurrencyConflict`. Wrong-protocol and wrong-type
versions are refused locally as Unsupported before I/O.
Contact writes are validated whole before any I/O by one mapper shared by
create and update (`map_graph_fields` in `account/contacts.rs`). Graph's
contact holds `businessPhones` and `homePhones` lists, ONE `mobilePhone`, one
each of `homeAddress` / `businessAddress` / `otherAddress`, one
`companyName` + `jobTitle`, and no carrier for an `is_primary` preference or
an address's free `formatted` text. Phone kinds map only to slots meaning the
same thing (unlabelled or `work`/`business` to business, `home`, `mobile`);
address kinds `home`, `work`/`business`, and unlabelled or `other` to
`otherAddress`. Anything else - a second mobile or second address for a slot,
a second organization, a `fax`/`pager`/custom label, a primary flag, a
`formatted` address - is refused `Unsupported` with
`UnsupportedReason::DataRepresentation` and `AccountError::field_violations`
naming every offending position at once (only values accepted for a slot
count toward its capacity). Before this, the extra values were dropped and the
create acknowledged; an Outlook user whose second mobile number vanished on
save is worse off than one told Exchange holds one. A card read from Graph
writes back cleanly: the reader emits only accepted labels, one value per slot
and no primary flag (it used to mark a lone mobile primary; a card cached from
then is refused on write until re-read). Emails keep the accepted `kind` <->
`name` conflation documented at `contact_from_graph`.
A Graph contact with a job title and no company projects one organization
with an empty name. Writing it back leaves the company unset and preserves
the title. Outlook users expect an unrelated card edit to preserve their
job title.

Contact reads never project a `photo_url`. The REST `contact_get` alone
projects the photo: after the card it reads `GET .../contacts/{id}/photo/$value`.
A 404 there (the endpoint returned no image, Graph's answer for a contact
without a photo, or a contact deleted between the two GETs) projects
`ContactPhotoState::Absent`. A 200 with a non-empty body and, when a media
type is declared, an `image/` one projects `Present`; the bytes are not
decoded. Any other failure, or a success that is not a whole image (not 200,
empty, or a declared non-image type), still opens the card with its photo
`Unavailable`: an Outlook user expects the card to open during a photo
outage, and `Absent` would tell an upload verifier the photo is gone when it
is unknown. Graph logs the photo failure's error kind, message key and
retryability so support can distinguish a permission refusal from a retryable
outage. The warning omits contact identifiers, URLs and provider response text.
List, search and public-folder cards report `NotRead`. Etag reads ahead of an
update or a delete skip the photo GET.

`contact_create_preflight` runs the create's own pre-I/O preparation
(`prepare_create`: the public-folder refusal, then `map_graph_fields`) and
sends nothing, so a copy flow sees the same refusal and violations the create
would raise.
`photo_url` has no Graph carrier, so a create or update carrying it, set or
clear, is refused with a `PhotoUrl` / `Unwritable` violation. A raw
`ContactPatch::photo` upload is a `PUT .../contacts/{id}/photo/$value` of the
bytes as `image/jpeg`, the only type Graph documents: non-JPEG bytes (checked
by the start-of-image signature), more than 4 MB, a removal (Graph documents
photo deletion for users and groups, not contacts), or a photo alongside
`expected_version` (the PUT has no documented `If-Match`) are refused before
any I/O as `Photo` violations. The photo leg runs last, on the final id: move,
then fields, then photo. A photo-only edit is the PUT alone, with no read. A
move followed only by a photo needs the answered id but not its etag. A
same-folder request with a photo holds the folder check and field edit under
the read's etag, while the unguarded PUT targets that contact identity: two
separate guarantees. A failed upload carries a partial-commit record of every
committed leg: `Moved` (`Blocking`), the field write (`Blocking` after a move,
`Repeatable` without one), with the photo leg itself `Repeatable`.
A public-folder book refuses creates and updates with
`UnsupportedReason::ContainerKind` and no field violations: no payload edit
makes the book writable.
A versioned contact update no longer fetches a validator, except to move: a
patch with `address_book_id` moves the contact (`move_contact` in
`account/contacts.rs`). Graph has no contact `move` action, so the move is a
PATCH of `parentFolderId` alone. The source is read first (failures attributed
to `ContactUpdate`), and its parent decides a same-folder request: no move is
sent, and any field edits go under the caller's version or that read's etag
(with neither, the edit is refused unsent rather than sent unguarded).
With nothing to write and no caller version it is done; with a caller version,
the same-folder PATCH is still sent under it, so the version reaches a native
precondition. Server-answered etags pass the caller-version validation before
use, so a wildcard or tag list never becomes `If-Match`. The synthetic `contacts` destination
resolves to the real default-folder id through a top-level folder's
`parentFolderId`, else a default-collection contact's; with neither, the move
is `Unsupported` before any write. The move PATCH is sent under the caller's
version or the read's etag with `ReplayPolicy::Never`, since a move can change
the contact id. Its answer must name the destination as parent: the source
parent back, for the same id, is `Protocol(ContractViolation)` (the contact
did not move), and any other answer is `Protocol(PartialResponse)` with
unreadable-success evidence. That error, and any move failure whose evidence
says the write may have landed, carries an uncertain `Moved` primary leg
(`Blocking`). An Outlook user must never see a false "moved". Field edits
follow as a second PATCH on the answered id under the answered etag; a failure there, or an answer without a usable id or etag for that leg,
carries a partial-commit record of the committed `Moved` step (`Blocking`),
and the edit leg is itself `Blocking`, since it may have consumed its etag.
`contact_update` returns the contact's id afterwards in `ContactUpdated`: the
answered id after a move, the input id for a field-only or same-folder edit.
A move-only answer that verifies the destination but carries no usable id is
an unidentified success (a `WarningKind::UpdatedWithoutIdentity` warning with
the `Protocol(MissingField)` leaf as evidence): the move landed and must not
be repeated, and after a real move the old id is not reported as the new one.
Only a guarded same-folder PATCH, which the source read showed moves nothing,
falls back to the input id. Calendar update still reads series content for
recurrence serialization, but never substitutes that read's change key for the
caller token. Its preflight read failure is attributed to `EventUpdate`, since
the read is part of the update operation. An absent version retains the existing
immediate-read guard: the fetched change key, when usable (non-empty, only
bytes an HTTP entity tag admits: no quote, space or control character), goes out as `W/"<changeKey>"`. It guards only the
interval between that read and the PATCH; a copy taken before a delegate's
earlier change still overwrites it. Without a usable change key, a patch that
touches the schedule (a start, a non-empty end or a recurrence write) is
refused `Protocol(MissingField)`, `Unsent`, before the PATCH: its body is
decided by the fetch (a copied bound recognised, the stored recurrence sent
back by a range edit or a moved start, a replacement anchored on the stored
start, a restated rule matched as unchanged), and unguarded a delegate's change
in between would be silently overwritten or taken as already done. Graph
returns a change key on every event, so only a broken read is refused; a
metadata-only patch reads nothing off the fetch and still goes out
unconditionally. Under a version naming the fetch, a body left empty (every
field a copy Graph holds, or a restated rule matching the stored one) sends no
PATCH. Graph accepts HTTP entity-tag syntax and forwards the
accepted token verbatim. Shared validation recognizes the weak-tag prefix as
`W/` or `w/` (see `reference/types.md`), so a lowercase `w/` tag is admitted
and forwarded with its original spelling.
`contact_delete_if_version` and `event_delete_if_version` accept the same optional
caller ETag and send it without fetching a replacement. The ordinary delete
doors and conditional doors with no version retain their immediate-read guards.
The versionless event delete deletes by identity, the read only lending it a
guard: a read with no change key (absent or empty) sends a plain DELETE,
because an Outlook user deleting a meeting expects it gone and a refusal over
a validator the server never sent would leave no way to delete it; a change
key that came back but is not a usable entity tag is a broken answer and is
refused `Protocol(MissingField)`, `Unsent`, before the DELETE. The versionless
contact delete treats its read's `@odata.etag` the same way: absent or empty
sends a plain DELETE, a value that is not a valid HTTP entity tag is refused
`Protocol(MissingField)`, `Unsent`, scoped to the contact, and a usable one
goes back as `If-Match` as sent. An event delete whose subject is already gone
fails as `NotFound(Event)` scoped to the event, at the change-key read and the
DELETE alike, for the reason the contact delete below does: an Outlook user
deleting a meeting removed elsewhere expects it gone from view.
A contact delete whose subject is already gone fails as `NotFound(Contact)`
scoped to that contact, whether the etag read or the DELETE meets the 404, so
a contact vanishing between the legs answers like one gone before the call.
This follows the shared absent-subject policy (non-mail edits keep NotFound,
and every provider answers a contact delete alike): an Outlook user deleting a
card removed elsewhere expects it gone from view, which the consumer does when
the error's `permits_absence_inference(Contact)` holds, while `Ok(())` would
claim this call deleted it. Mailbox-level 404s Graph identifies keep their own
classification; an unrecognized 404 on either leg takes the contact fallback,
as the single-card read already did.
Other token kinds are refused as `Unsupported` before I/O.
Updates send sparse PATCH (scalar clears as null;
contacts emit `null`/`[]` for emptied buckets). Event organizer/status are
server-derived. Event search uses the Graph Search API for
unscoped non-empty default-mailbox searches, else local; composite `EventId`s
embed the calendar (`{calendar}::{event}`), Search hits use the `$mailbox`
sentinel routed through `/me/events/{id}`. `EventSearchRequest::include_cancelled`
(default `false`) is honoured client-side on both lanes off the selected
`isCancelled`; the Search API cursor advances by the RAW hit count (wire
hits, including any without a resource) so dropped hits are not re-read, and
`estimated_total` is `None` on both lanes so the filter cannot over-count.
Both lanes' cursors are bound to the search that minted them: the calendar id
(or its absence), the query text verbatim and `include_cancelled`. A
continuation under other criteria, a malformed cursor or another account's is
refused with `invalid_page_cursor` before I/O, never reread as the other
lane's position, and a Search API position is served only where a first page
would take the Search API (unscoped, non-blank, default mailbox). An Outlook
user who edits the search box or switches calendar expects the list to reload
from the top, not to skip the new query's first hits or show another
calendar's events. The page size is not bound. A Search API page with no raw
hits that still reports `moreResultsAvailable` cannot advance (re-sending the
offset loops, guessing a larger one skips), so it fails the call as
`Protocol(ContractViolation)` rather than ending the walk as exhausted: an
Outlook user should see that the search could not finish, not an ordinary
end of results, and pages already returned stay valid. A zero `limit` on
every Graph search surface (mail, contacts, directory, events, public
folders) is the empty terminal page after the local checks and before any
request (`reference/types.md`, "Paginated results"). Contact search uses exact email
`$filter` for email-shaped queries, else local. `ContactEmail.kind` maps
to and from Graph `emailAddress.name`, which is a DISPLAY NAME, not a type
label - Graph's contact schema has no per-address type. The round trip is
lossless and consistent, but a consumer must not read a Graph contact's
`kind` as "work"/"home", and a `kind` it writes appears as the address
display name in Outlook.

### Public calendars (EWS)

`calendar_public.rs` mirrors the public contact routing pattern. After the
REST walk, `calendars_list` appends discovery-seeded readable public folders
with `IPF.Appointment` or a dot-separated subclass. Pins and background sync
selection do not restrict listing. Public calendars have every event write
flag false. `foreign.rs` tags collections as `public-calendar\u{1e}<folder>`
and events as `public-calendar\u{1e}<folder>\u{1e}<item>`; native ids and
provenance retain the bare EWS ids. Every typed calendar door dispatches
before REST id/cursor decoding. Missing public routing refuses locally as
`ConcurrencyConflict` with `Unsent` evidence until a complete discovery pass.
After that pass, a missing route is `NotFound(Calendar)` with the tagged calendar
scope, never a REST fallback.

`events_in_range` uses `FindItem` with `CalendarView`, never an indexed item
view. Exchange expands occurrences and exceptions and hides recurring masters;
a master in the response is a contract violation. Each returned instance
retains its own native ItemId, which `event_get` sends directly to `GetItem`.
The identifier includes occurrence data, rather than being the master's id:
see Microsoft's [identifier format](https://learn.microsoft.com/en-us/openspecs/exchange_server_protocols/ms-oxcext/087b58b5-6e78-45ec-acd3-7dbac7346aed)
and [recurrence expansion](https://learn.microsoft.com/en-us/exchange/client-developer/exchange-web-services/recurrence-patterns-and-ews).
Hermetic SOAP tests pin distinct occurrence and exception ids through both
doors; they do not claim a live-server round trip.

CalendarView has no offset. A non-final response or one reaching the requested
250-row cap is discarded and its time window bisected, left child first.
Both children share the split boundary. The versioned JSON cursor binds the
native folder, original start/end strings and zones, the bounds' ticks (the
two passes of a fall-back hour share a string and zone; the ticks are also what
binds the viewer zone, since a floating or date bound planned on another
viewer's clock lands on other ticks; they are required, and a cursor without
them is refused), pending windows, accepted
instance ids awaiting delivery, seen ids and cumulative request count. Stable
native instance ids deduplicate events spanning multiple windows. Accepted
ids drain in caller-sized pages without repeating FindItem, and are hydrated
through GetItem for full body and attendee data. Hydration batches 20 ids per
request and runs at most four chunks concurrently, retaining submitted order.
This is a local fan-out bound, not a claim that EWS shares Graph's per-mailbox
REST throttle policy. `EwsClient::get_calendar_items` uses a separate typed
multi-item funnel: HTTP/transport errors, SOAP Faults, malformed documents and
response-count mismatches abort the request. A sole error response to a
multi-id request is a general batch failure and keeps its EWS classification. Application ResponseMessage
errors and per-item kind, identity or projection failures instead name that
item's native id in `Page::failed_ids`; those rows are consumed and the cursor
advances. A deletion from a saved ready list cannot pin that continuation.
Each successful response still verifies its identity and CalendarItem kind. An empty accepted child may
return an empty page with a continuation; only absence of both pending windows
and pending ids means exhaustion. No truncated view is reported as exhausted.

Boundaries use integer 100ns ticks, preserving Exchange date-time precision;
inputs finer than that are refused as malformed. Offset timestamps and local
date-times with a resolvable IANA or Windows zone are accepted through the
same `resolve_time_zone` helper used by the all-day projection. A still-capped indivisible
window fails as `Internal(LimitExceeded)`. The same classification bounds the
whole continuation to 10,000 FindItem requests and 100,000 seen instance ids.
Those are explicit client limits, never a successful truncated result. The
FindItem count bounds a runaway walk, not its cost: hydration GetItems are
not counted, because they are linear in what is walked (each seen id is
hydrated once, with at most one master lookup), and counting them would end a
healthy small-page walk of a large calendar part way. Like other provider
pages, this is a live view, not a snapshot across mutations; in particular an
instance and its master are two reads, so a series edited between them can
key one returned instance on a clock the series no longer has. That is
accepted: the next read derives the key again, and the only detection on
offer (an occurrence's `ChangeKey` matching its master's, documented by
Microsoft for plain occurrences but not exceptions) is unverified live.

`ews/calendar.rs` requests calendar properties valid for CalendarItem; no
message-specific fields are sent. GetItem verifies the native identity,
CalendarItem wire kind and `IPM.Appointment` class/subclass. A non-calendar
result is `Unsupported(EventGet)`. Its errors carry `ErrorScope::Event` and
the tagged event id, so `ErrorItemNotFound` becomes `NotFound(Event)` with that
id. Event scope/resource are also preserved by shared transport error mapping
and the sync ledger's version-5 error digest (versions 3 and 4 remain readable).

Projection includes subject, start/end and original timezone ids, exclusive
local all-day dates, location, organizer, required/optional/resource attendees
and response status, text body with preview fallback, UID/change key,
cancellation, sensitivity and free/busy status. Occurrence and exception
`OriginalStart` becomes `EventRecurrence::recurrence_id` as the shared key on
the SERIES clock, never the row's own `StartTimeZone`: an exception moved to
another zone carries that zone instead of the series'. Hydration therefore
reads each instance's recurring master through `RecurringMasterItemId`
(`EwsClient::get_recurring_masters`, IdOnly plus kind, `StartTimeZone` and
`IsAllDayEvent`), one extra GetItem per hydration chunk holding instances, run
inside the same chunk future so it shares the four-chunk bound; a single
instance `get` does the same. The key is the original instant's wall clock on
the master's `StartTimeZone`, or the date there when the master is all-day
(the master's mode decides the key type, whatever the instance's own). A timed
master's start and end are projected as the wall clock on their own zones,
named by IANA id with the instant attached, so the `DTSTART` a consumer expands
and the instance keys are on one clock. A master lookup that fails as a
request, or answers a leg with any error other than `ErrorItemNotFound` or
`ErrorAccessDenied` (a throttle, an unavailable mailbox), fails the read and
leaves a saved cursor replayable, so a transient refusal never costs an
instance its key. A master gone or denied, or one naming no resolvable zone or
no readable all-day mode, delivers the instance keyless with
`recurrence.incomplete` set: an Outlook user expects the meeting on the
calendar even when its series link is lost, and nothing is guessed. An
instance whose `OriginalStart` is missing or unreadable is delivered the same
way, keyless and `incomplete`, and its master is not read. Nor is the master
of a row whose identity or kind check fails: that row fails on its own, and a
lookup it cannot use never fails the read.
Expanded instances do not carry a master RRULE. All-day UTC boundaries are
converted into the supplied item zone before taking their dates; an unresolved
all-day zone is refused rather than shifted silently.

REST occurrences and exceptions use `seriesMasterId` as their `uid`.
Masters and standalone events use their own Graph id. The row's own id still
routes reads and writes, and `recurrence_id` identifies the original slot.
An Outlook user expects a moved meeting to replace the original slot, so
consumers can match the series by UID and the slot by occurrence key. When
Graph omits the master id, the instance stays visible with no UID and with
`recurrence.incomplete` set. Older page links that omitted the field need a
fresh walk to pick up the new selection.

On the REST lanes an occurrence's `originalStart` (an instant) becomes
`recurrence_id` as the shared key (`reference/types.md`, "Recurrence date
keys") on the series clock. A timed series master is projected in its series
zone, not on the UTC clock the read's `Prefer` spells it in: its `start` and
`end` become wall clocks in the range's `recurrenceTimeZone`, else
`originalStartTimeZone`, the first that resolves, named by IANA id and carrying
the instant. On the UTC clock the rule would expand an hour off every slot
across DST (a Monday 09:00 Oslo weekly at 08:00Z all year) and on the wrong
weekday near midnight, so an exception would neither replace nor cancel its
slot. An unresolvable range zone falls through to the creation zone rather
than UTC, because occurrences key on that zone. A master whose zones all fail
to resolve stays as read. Occurrence and single rows keep their bounds as
read; only the key moves. A timed occurrence keys on `originalStartTimeZone`
(the series zone an instance inherits, now in the `$select`), else on its
start's clock (UTC under the `Prefer`, the zone Graph sent on the Search path,
which sends none). An all-day occurrence is the date its original start falls
on in `originalStartTimeZone`, since read in UTC a midnight east of UTC names
the day before; the start's clock stands in when that zone does not resolve.
An instant with no key leaves `recurrence_id` absent with a warning.

Accepted limit: a master whose `recurrenceTimeZone` resolves and differs from
its `originalStartTimeZone` expands on the range zone while its occurrences,
which carry no range, key on the creation zone. Reading the master per
occurrence would make the two agree, but which clock Exchange expands such a
series on is unverified, so the lookup would buy agreement with a guess.

Create, update, delete and RSVP refuse `Unsupported(operation)` before any
request for a tagged public id, including a REST event patch targeting a
public calendar.

Public scoped event search uses indexed EWS FindItem with an escaped OR
Restriction of substring/ignore-case Contains clauses over subject, location
and body. An empty query enumerates the folder. `EventSearchRequest` has no
range; as on the scoped REST `/events` path, search returns stored single
items and recurring masters, without occurrence expansion. Masters project
their EWS recurrence pattern/range through the existing Graph-to-RRULE mapping;
occurrences and exceptions remain available through the range door. The
GetItem shape requests recurrence alongside body and attendee properties.

Search hydrates through the same batched per-item funnel, applies the existing
local text matcher to complete bodies and honors `include_cancelled`.
Only matched, admitted events count toward the result limit. The opaque
cursor binds folder, exact query and cancellation policy, and retains pending
ids, next indexed offset and a cumulative 10,000-FindItem budget. It consumes
failed and filtered rows while progressing to a strictly advancing server
offset. Search reads no recurring master (indexed FindItem lists singles and
masters; an instance row that appears anyway is delivered keyless and
`incomplete`), so each hydration chunk is one GetItem. Candidates are hydrated
in whole 20-id chunks sized to the result slots still open, so a small limit
does not cost one GetItem per candidate; matches past the limit go back to
the front of the cursor's pending ids, in order, and are read again by the
next call. One call issues at most 16 logical EWS requests (FindItem pages and
GetItems, transport retries aside); once spent it returns what it has with a
continuation, possibly an empty non-final page, and a fresh call always
consumes at least one page or pending id. Masters' absolute day 29 to 31 is
read through the shared Graph mapping as `BYMONTHDAY=28,..,N;BYSETPOS=-1`
where a month may lack it, since Exchange moves such an occurrence to the
month's last day; outbound accepts that form back as day N. A missing/stalled offset is `Protocol(ContractViolation)`, never
exhaustion. REST and unscoped search behavior is unchanged.

### Public contact books (EWS)

`contacts/public.rs` implements the read-only public contact leg. After its
REST contact-folder walk (recursive through `childFolders`, so nested books
are listed), `address_books_list` appends discovery-seeded,
readable public folders whose `FolderClass` is `IPF.Contact` or a
dot-separated subclass. `HierarchyOnly` and pins govern background sync,
not this discoverability. Every public book has all three write flags false;
account-wide contact write capabilities still describe the writable REST books.

`foreign.rs` tags public contact collection ids as
`public-contacts\u{1e}<folder>` and item ids as
`public-contacts\u{1e}<folder>\u{1e}<item>`. The RS delimiter cannot occur in
native EWS ids. Dispatch uses the tag before REST cursor decoding or route
construction, independently of routing-map membership. Native ids and
`ContactProvenance` remain bare EWS ids. A recognized public read with no
routing entry refuses locally as `ConcurrencyConflict` with `Unsent`
evidence (refresh local state), including after reopen before discovery.
No public contact id falls back to REST. Public contact and event reads require
nonempty folder and item components with exactly one separator between them;
truncated or malformed tagged ids are refused locally as `Request(Malformed)`.

`contacts_list` requests contact properties over EWS `FindItem`, using the
folder's content-mailbox headers. The provider-owned JSON cursor contains a
versioned public-contact discriminator, native folder id and indexed offset.
It is bound to that folder and, for search, the exact query. Search cursors
also retain the consumed wire-row count when the caller's limit stops inside
a page; resuming re-reads that page before advancing the server offset. A
non-final response must supply a strictly advancing `IndexedPagingOffset`, including an empty projected page; missing
or stalled offsets are `Protocol(ContractViolation)`, never exhaustion.
The offset counts wire rows, including skipped distribution lists. Estimated
totals are omitted because EWS counts those rows too.

`ews/contacts.rs` supplies the Contact shape and XML field parser. Cards
project display name, email and phone dictionaries (preserving native keys
as labels), company/job title and physical addresses. Email dictionary entries
retain `RoutingType`: only SMTP (case-insensitive) is emitted. When the
attribute is absent, a bare address must parse with `email_address` (the same
parser used by the SMTP crate), with display-name syntax disabled. Explicit
EX, X400, unknown or empty routing types are omitted even when their values
look like SMTP addresses. Omissions emit a counted `skipped_email_addresses`
warning per card; logs contain no address values. Given name plus surname
is the display-name fallback: `ContactCard` has no structured name fields.
`FindItem` does not request Body; notes are projected if supplied, while
`contact_get` explicitly requests the text Body through EWS `GetItem`.
Photos are not projected. `GetItem` verifies the returned native identity,
Contact wire kind, and `IPM.Contact` class or dot-separated subclass before
projecting. Non-contact results, including distribution lists, refuse as
`Unsupported(ContactGet)`. All EWS GetItem failures carry
`ErrorScope::Contact` with the tagged contact id. EWS `ErrorItemNotFound`
uses the scope's resource kind and id, yielding `NotFound(Contact)` here;
existing message hydration/blob calls retain `NotFound(Message)`, as do
unscoped streaming and cursor-scoped folder walks through their historical
Message fallback.

`ContactCard` has no group representation. Distribution lists are skipped
by listing with a counted `skipped_dist_lists` tracing warning per page;
no individual-person card is invented for a group. Public scoped
`contact_search` uses the same EWS FindItem projection, routing, read-only
policy and indexed paging as listing. A non-empty query adds an OR
Restriction of `Contains` clauses with `Substring` / `IgnoreCase` over
display name, given name, surname and indexed email addresses 1-3. The XML
constant is escaped; an empty query enumerates the book without a
Restriction. Result limits count projected contacts, not skipped groups.
Unscoped and REST-scoped searches retain their existing behavior. Create,
update and delete refuse `Unsupported(operation)` before any request for public ids,
including an update targeting a public address book through its patch.
The account-wide write capability flags remain available for personal books.

## `GraphAccount` / `GraphAccountFactory` shape and lifecycle

The `account` module path is public (consumers construct the factory
through it); helper modules and `GraphAccount` stay crate-private.
`GraphClient` is public only as factory input. `new` / `with_api_base` take a
raw token; `with_source` / `with_account_net` take a shared
`Arc<dyn TokenSource>` that `attach_account` hands to bifrost-net. There is
one api-base: the client speaks `v1.0` only, and a beta endpoint is not
configurable because no call site reads one.

The factory's client is a template that no opened account sends on. Every
`open` first calls `open_transport`, which forks the template into a client of
its own (same mailbox route, primary identity, sources and cloud, its own
transport slot) and attaches only the fork. When the template owns a parent
`Net`, the fork gets a fresh `AccountNet` registration and the template slot
is never written, so each opened account owns its transport: the last clone
of that handle releases its exact registration (bifrost-net's drop of the
handle inner), and nothing detaches it explicitly, since `close` does not
bound when admitted work and push cleanup stop using it. A reopen that
fails after the attach (a profile 500, a `page_owner` read, the
owner-mismatch refusal, folder discovery), is dropped mid-open, or whose
replacement the engine discards at cutover therefore leaves the running
account on the transport, priority and registration it had - an Outlook user
whose reconnect fails expects the session they have to keep working as it
was, not to lose its place in the queue. Old and new registrations coexist
during a cutover; the bandwidth budget is keyed by id, so both draw on one.
The template's token source is coordinated once at construction, so the
overlapping registrations share one token cache and one refresh flight.

`attach_account` on a client that already holds a handle still installs the
replacement and then `detach()`es the displaced one: `Net::attach_account`
issues a distinct token per call and never unregisters an earlier one, and
detaching after the install keeps the shared counts from reaching zero.

When the client was built with `with_account_net` there is no parent `Net`
to mint from. Every Graph client built from clones of the same seed binds
to the first engine id presented to open. The first open retags the transport once if necessary,
and subsequent opens under that id share it. The binding survives a failed
open so the original account can retry on the same registration. A different
id receives a configuration error before any provider request. Opening a
second account must leave the first account's registration and meters intact.

`GraphAccountFactory` carries a `GraphClient`, a `PushConfig`,
a `shared_mailboxes: Vec<String>`, and
`public_folders: Option<PublicFolderScope>`.
`with_push_endpoint_client_state(url, secret)` is the ONLY webhook-mode
constructor: it selects `Webhook(PushEndpoint)` and sends the caller-owned
account-wide secret on every resource so the out-of-process receiver can
validate Graph notifications. `PushEndpoint::client_state` is a `String`, not
an `Option`. The removed `with_push_endpoint(url)` let `create_subscription`
mint a random per-resource value and drop it on the floor, producing
subscriptions no receiver could authenticate; nothing in the crate generates a
`clientState` any more. `with_ews_streaming()` selects `EwsStreaming`
and replaces the webhook configuration. The default is `PushConfig::None`:
no push capability, no lane, and `Unsupported(PushSubscribe)` on subscription.
An Outlook user without a configured receiver expects polling to continue,
so the account must not advertise a push surface it cannot deliver.
Capability, lane and subscribe dispatch all read the same configuration.
`with_shared_mailbox(id)` registers a delegate/shared mailbox by its
`/users/{id}` routing key.
Configuration and delegate discovery deduplicate ASCII case variants, keeping
the FIRST configured spelling as the mailbox's canonical spelling. That
spelling keys the shared-client map in `MailboxRouter` and is the owner written into every item,
folder, thread and owner-tag id; ids are never re-spelled, because they are
durable identities a consumer has stored and re-spelling would make every
shared-mailbox object look new. Only routing and throttle budgets compare
case-insensitively: the shared client routes `/users/{id}` and budgets in ASCII
lowercase, and owner lookups (`shared_client`), send-as, scheduled-send lookup
and same-mailbox move checks (`same_owner`) match any case variant. An Outlook
user expects a shared mailbox configured and discovered with different address
case to appear once, with one scope set, one mailbox budget and stable ids. Non-ASCII bytes are
preserved rather than inventing Unicode equivalences for provider identifiers.
`with_public_folders(scope)` opts in to
public-folder discovery (default off) and says which folders may SYNC:
`PublicFolderScope::hierarchy_only()` projects the hierarchy and syncs
nothing, `PublicFolderScope::pinned(ids)` syncs exactly those folders. Pins accept
tagged public folder IDs and legacy native EWS IDs. The
argument is required, not defaulted - an org can carry thousands of public
folders holding millions of items, so "sync everything discovered" is a
defect, not a convenience.

`account::MicrosoftCloud` owns the validated Graph REST base and Outlook
Autodiscover/EWS base together. Its constructors are `global()`, `us_gov()`
(GCC High/L4), `us_gov_dod()` (L5), `china()` and `custom(graph, outlook)`.
`GraphClient::with_cloud(cloud, source)` and
`with_cloud_account_net(net, cloud, source)` configure both surfaces at once.
GCC uses the global cloud. The paired bases are:

| Cloud | Graph REST | Outlook |
|---|---|---|
| Global | `https://graph.microsoft.com/v1.0` | `https://outlook.office365.com` |
| US Government L4 | `https://graph.microsoft.us/v1.0` | `https://outlook.office365.us` |
| US Government L5 | `https://dod-graph.microsoft.us/v1.0` | `https://outlook-dod.office365.us` |
| China | `https://microsoftgraph.chinacloudapi.cn/v1.0` | `https://partner.outlook.cn` |

Microsoft documents the [Graph service roots](https://learn.microsoft.com/en-us/graph/deployments)
and [Exchange cloud bases](https://learn.microsoft.com/en-us/exchange/reference/admin-api-get-started).
The [China Exchange configuration](https://learn.microsoft.com/zh-cn/power-platform/admin/connect-exchange-online)
also specifies its EWS endpoint.

The single-base constructors infer these pairs for known Microsoft hosts.
Unknown hosts retain the historical same-origin harness behavior;
`with_outlook_base(base)` remains an independent override. An unusable Graph
base infers an unusable Outlook base, with no production fallback. Shared
clients retain the same cloud. An enterprise Outlook user expects Exchange
reads to stay in the configured cloud.

`GraphClient::with_outlook_source(source)` or
`GraphAccountFactory::with_outlook_source(source)` configures a separate OAuth
source for the selected cloud's Outlook audience before opening accounts.
The factory retains the configured client and source across open and reopen;
a source on the input client also suffices. EWS buffered and streaming requests
and bearer Autodiscover requests select that source through net's `HopPolicy`,
after exact Outlook-origin admission on every hop.
The Graph source remains exclusive to REST. When the two configured bases share
an origin, the Graph source remains the default for that single service origin;
otherwise a missing Outlook source fails locally before dispatch as
`SyncState(OperatorOverrideNeeded)`, asking the administrator to configure the
service source. It is neither malformed caller input nor loss of Graph
credentials. The account error boundary stamps the refused operation and scope
onto the typed hop-policy error. An unusable configured Outlook origin at
hop admission uses the same operator-override classification: an enterprise
Outlook user needs administrator configuration, not corrected caller input.
Refused targets on a usable origin retain their request refusal classification.
Anonymous upload requests select neither source.
Derived clients retain the Outlook source and its coordinated refresh cache. Selecting a cloud configures endpoints; it
does not acquire or exchange tokens. Enterprise Outlook users expect Exchange
features to use Exchange credentials without disclosing a Graph token there.

### Which URLs may carry the bearer (`origin.rs`)

Graph supplies each credential leg's base to net's `TrustedOrigins`, which
mints the `AdmittedUrl` proof wrapped by `origin.rs`. The account attachment
also sets `AccountSpec::trusted_origins` to the api-base origin, and REST sends
the proof through `AccountNet::admitted_request`, so the transport refuses the
account bearer anywhere else. That does not replace the per-target gate:
Outlook credentials are selected by a `HopPolicy`, which the account set does
not cover, and a handle injected through `with_account_net` keeps whatever
restriction its owner gave it.
Each configured base (the api-base, the Outlook origin) is parsed into
a `Base` at construction: http or https, a host, and no userinfo, or it is
stored as unusable and every request on that surface fails closed before any
byte (`Request(Malformed)` at the base admission boundary; Outlook hop
admission instead reports `SyncState(OperatorOverrideNeeded)` for the unusable
configuration, as above; the published constructors stay infallible). A target is resolved against a base - a path
starting with `/` is concatenated (an RFC 3986 join would drop `/v1.0`), any
other text that parses as an absolute URL is taken as is, anything else is
concatenated with a slash - and the decision is made on the FINAL parsed URL:
exact origin equality with the base, no userinfo in the parsed fields or in
the authority as written. The result is an `AdmittedUrl`, sent as its own
serialization so the admitted URL is the sent one.

Every send path takes its transport from one accessor, `attached_net`, and an
EWS lane from `public_folder::ews_client`. A client with no attached
`AccountNet` is unreachable - the factory attaches its per-open fork before
any `GraphAccount` exists, `with_account_net` fills the slot at construction,
clients derived from an opened account copy its filled slot, and nothing
empties it - so an empty or poisoned slot
is `GraphError::Internal` /
`EwsError::Internal` -> `Internal(InvariantViolated)`. It used to be minted as
`Network(Unsent)`, which the engine retried forever although a retry of the
same request never attaches anything. The EWS streaming session reports it as
`PushSessionEvent::Failed` rather than exiting silently; best-effort
public-folder discovery reports it as an operator warning, like the rest of
that leg.

The bearer-carrying send paths accept nothing else: `execute_wire`,
`download_stream`, `EwsClient` (which holds its admitted endpoint or the
reason there is none), and `execute_aux`, whose `AuxTarget::Bearer` takes an
`AdmittedUrl` while `AuxTarget::Anonymous` (the pre-authenticated OneDrive
chunk PUTs and session cancel) takes an `UploadUrl` and never carries the
bearer. Only `Base::admit_upload` builds an `UploadUrl`, so no string reaches
the anonymous path unadmitted; its `Debug` names the origin and path only,
since the query holds the session's pre-authentication (see `cloud.rs` above
for the rule). Server links
deserialize as `ProviderLink`, which has no accessor yielding a requestable
string, so a link cannot be followed, minted into a caller cursor, or
persisted into a checkpoint without admission. Each provenance is admitted
where it is known, and classified there:

- A server `@odata.nextLink` / `@odata.deltaLink` is admitted at RECEIPT,
  before it is followed or minted; a refusal is `GraphError::ProviderLinkRefused`
  -> `Protocol(ContractViolation)` with `Acknowledged` evidence.
- A caller page cursor is admitted at decode (`paging::decode_paged_cursor`,
  `decode_link_cursor`, the search cursor's link against the owning mailbox's
  client); a refusal is `Request(Malformed)`. Bare link cursors must be
  absolute URLs; paged JSON cursors may also be a `/` path (older cursors
  named their first page that way). Invalid UTF-8 is malformed too, where two
  list surfaces used to answer `Unsupported`.
- A persisted delta link or page marker is re-admitted at resume
  (`cursor::admit_resume_url`); anything that is not an admitted absolute
  link is `CursorError::Decode` -> `SyncState(SchemaIncompatible)`, which
  reseeds the scope. Payload and marker constructors take an `AdmittedUrl`.

Graph documents its links as complete URLs on the service root that issued
them, and a national cloud is a separately configured base, so exact origin
equality breaks no documented flow. A reverse proxy that rewrites the base
but not the links Graph returns is the setup it does refuse.

Autodiscover `GetUserSettings` redirects are read from the protocol's own
`ErrorCode`, user level before response level (Exchange reports a per-user
redirect or refusal under a response-level `NoError`, and reading only the
first `ErrorCode` in the document once hid every per-user answer):
`RedirectAddress` names a mailbox, `RedirectUrl` an endpoint that must admit
onto the Outlook origin. A cross-origin `RedirectUrl` is
`Unsupported(Discover)`: the bearer was issued for the configured resource,
and a hybrid endpoint on another origin needs trust this client does not
establish. A self-contradicting answer (a code without a target, a target
without a redirect code, a URL named as a mailbox, an endpoint that is not an
http URL, or in POX an `Action` the protocol does not define) is the
provider's contract violation, `Protocol(ContractViolation)`: the document
parsed in full, so it is not a parse failure. A document that is malformed,
truncated or not an Autodiscover answer stays `Protocol(ParseFailed)`.

The POX (`autodiscover.xml`) delegate lookup follows the same rules as the SOAP
one. `<Action>redirectAddr</Action>` (a new mailbox against the same endpoint)
and `redirectUrl` (the same mailbox at an endpoint that must admit onto the
Outlook origin) are followed rather than read as "no delegates", which is what
a hybrid tenant needs to find its delegates at all. A `RedirectWalk` records
every (mailbox, endpoint) pair a lookup has asked, shared by the SOAP and POX
paths, so a redirect back to a pair already asked is caught before the repeat is
sent and is the provider's loop: `Protocol(ContractViolation)`. A chain of
DISTINCT hops longer than `MAX_REDIRECTS` is this crate's own safety cap,
`Internal(LimitExceeded)`, not the caller's input (it used to be
`Request(Malformed)`) and not proof of a provider fault, since a long chain may
be a legitimate deployment.

Failures Autodiscover reports inside an HTTP 200 are classified by what the code
says, never as the caller's input, since the lookup's only inputs are the
account's own address and the settings this crate names
(`graph_error::autodiscover_error_code_to_account_error`). `ServerBusy` is
`Server(RateLimited)` at account throttle scope; `InternalServerError` is
`Server(Unavailable)`; `InvalidUser` is `NotFound(Mailbox)`; `InvalidRequest` /
`InvalidSetting` are `Request(Malformed)`, the answer an HTTP 400 would get; and
`SettingIsNotAvailable`, `InvalidDomain`, `NotFederated` and any code this build
does not know are the provider declining to answer, `Server(Error)` with no
status, so `ProviderRefused`. All carry `Acknowledged` evidence and the verbatim
code as the native code. A setting that is simply absent with no per-setting
error to explain it is `Protocol(MissingField)`. POX numeric codes
(`autodiscover_pox_error_to_account_error`) map only the two whose meaning is
well established, `500` as `InvalidUser` and `600` as `InvalidRequest`; every
other code, and an `<Error>` with no code, is `ProviderRefused`, because
guessing a transient meaning for an unpinned numeric code would retry something
that may be permanent. A POX `<Error>` fails the delegate lookup with that
classification. Text runs that do not unescape are a malformed answer rather
than silently dropped, since dropping one would splice its neighbours into a
different address.

`AccountFactory::open(account_id)` attaches a per-open fork of the `GraphClient` to `bifrost-net`
under the engine `AccountId`, validates the token with a `users/me` profile
fetch (`get_profile`, whose `mail`/`userPrincipalName` seeds the public-folder
Autodiscover lookups), constructs a `GraphAccount`, and runs
`list_mail_folders_recursive` to seed the `FolderTree`. That listing is then
handed forward in `open_folder_seed`, a one-shot slot the first
`discover_cursor_scopes` consumes instead of walking the hierarchy again: the
engine calls discovery moments after open, and the second walk answered
identically and re-seeded the same tree - one full recursive listing of pure
duplicate traffic per attach, unbounded in request count for a deep mailbox.
The slot is one-shot on purpose, so a discovery RE-RUN lists for real; noticing
folders created since open is exactly what a second discovery is for. Pinned by
`discovery_reuses_the_listing_open_seeded_and_lists_again_on_re_run`. Cursors
mint lazily from
`establish_initial_cursor` plus the first `inventory_stream` page. Returns
`OpenedAccount`; the only skip Graph records on its lane is a failed
opt-in delegate-Autodiscover pass (account-scoped, since discovery is
what failed and no narrower scope is knowable) - config-supplied shared
mailboxes always install.

`GraphAccount` composes state owners. Production code cannot take the webhook
registration locks, EWS registration/release locks or public-folder write locks
outside their owners. Existing lock-blocking tests use explicit test-only accessors.
An enterprise Outlook user expects closing or unsubscribing to retain failed
cleanup obligations and prevent renewal from resurrecting retired coverage;
those transitions therefore live on the registry holding the relevant lock.

- `MailboxRouter` holds the primary `GraphClient` and an immutable shared-client
  map, one `for_shared_mailbox(id)` client per foreign mailbox.
  Every foreign operation, including initial inventory and delta-link resume,
  selects that owner client before it builds or follows a URL; continuations
  retain the selected client even though Graph's `nextLink` and `deltaLink`
  are absolute. Foreign folder and object ids are routed only through an owner
  present in that map, and an EMPTY routing key never enters it (`with_shared_mailbox("")`
  is constructible and used to install a client whose prefix was the
  malformed `/users/`, turning a local configuration error into an opaque
  remote 400; `merge_shared_mailboxes` already applied the same rule on the
  Autodiscover leg). A persisted id whose owner was removed from
  configuration is rejected locally rather than stripped and sent to `/me`,
  which would address a different mailbox namespace. Where that rejection
  lands depends on the surface's answer shape:
  - **Both cursor doors**, per scope: `initial_delta_url` refuses before the
    first delta request and `changes_stream` refuses before resuming a
    persisted `@odata.deltaLink`. The second is not redundant - the delta
    link Graph minted is namespace-correct, so that walk keeps SUCCEEDING
    for a mailbox this account no longer configures, leaving a live scope
    whose every object id fails hydration and mutation. Both classify
    `SyncState(ScopeRevoked)` carrying `ErrorScope::Cursor`, so the engine
    disables exactly that scope.
  - **Per-item batch surfaces** (`get_stream` hydration, `message_reactions`,
    the `bulk_*` mutation funnel), per id: the id is filed
    `Failed(Request(Malformed))` on its own lane through
    `batch_routing::partition_routable` and the rest of the chunk goes to
    the wire. A top-level `Err` there would discard valid siblings, and on
    `message_reactions` would additionally claim nothing was transmitted
    while earlier chunks had already completed.
  - **Per-request surfaces** (single-message `pim` writes and blobs), per
    call: the call fails, carrying the scope of the offending id.
  - **Push subscription**, per scope in BOTH push modes:
    `PushSubscription::outcomes()` uses the shared three-lane batch contract, and
    its optional handle covers only the succeeded scopes. Every per-scope
    refusal routes through that lane - a poll-only public folder, a scope with
    no Graph subscription resource, a foreign-mailbox or non-`FolderType` EWS
    scope, and a refused or omitted id translation alike - so one bad scope
    never disables push for its valid siblings. A request whose EVERY scope
    is refused for a standing reason of its own (poll-only shapes, no
    resource, a create refused on permission, `translateExchangeIds` refusing
    the id with a code or message) is `Ok` with no handle and every scope on
    the failed lane, whether the refusals came from the pre-dispatch filter
    or from inside an arm: an enterprise user expects those folders shown as
    polled, and the engine keeps the request as push intent and does not
    abort a reopen over them. `Err(_)` is reserved for whole-request faults:
    an empty scope list, push not configured (`PushConfig::None`, answered
    before any scope is judged so the answer does not depend on the shapes
    asked for), a closed account, a transient create failure (which rolls
    back what it created), and an OPERATIONAL fault on any scope. The last
    is decided where the failure is filed, never read back off a
    `RecoveryClass`: the EWS translation reports the positions it filed for
    a failed chunk POST or for an answer Graph owed and did not give
    (omitted, malformed, contradictory, or refused with a transient code;
    see the per-id rules under REST-to-EWS id translation), and
    when any such fault exists the arm answers `Err` built by
    `push/common.rs operational_push_fault` and registers nothing, even if
    other scopes translated. Each chunk keeps only the answers for ids its
    own POST carried, so an unsolicited answer cannot cover another chunk's
    failure. `operational_push_fault` PROMOTES one operational failure
    verbatim and appends every other entry's causes as secondary chain
    evidence. The pick (`promotion_rank`, lowest submission position among
    equals): a failure the user must act on (`AuthLost` severity and above)
    first, then one carrying a throttle hold, the longest wait first
    (`RetryHint::remaining` against one sample of both clocks; each hint was
    anchored when its own chunk's response arrived, so the chunks that ran
    after a throttled one shorten its wait rather than extending it),
    because the engine paces only
    from the promoted error's own hold and must not retry before Graph's
    `Retry-After`, then plain `RecoveryClass::severity`. Every other
    operational failure's throttle holds ride on the promoted error too
    (`AccountErrorBuilder::displaced_throttle`, read back by
    `throttle_holds`), so a 429 outranked by lost authorization, a
    rejected proxy or a cancellation still paces the next attempt; a
    standing refusal displaces nothing. An outage answered
    with `Ok` - even beside translated siblings - would let a reopen's
    recreate ask, which reads only the handle, commit with push silently
    degraded and no reauthorization prompt or pacing, where a user who lost
    the network or their sign-in expects a retry. The accepted cost: a chunk
    Graph persistently fails denies push to its translated siblings, and a
    reopen recreating them fails each attempt until it clears. The engine,
    not Graph, bounds that: a restart's final attempt commits with push
    polled, warns `PushDegraded`, and owes the coverage to the next reopen
    (`reference/sync/push.md`, reopen asks), so the fault alone does not spend
    the restart budget into a pause.
- The built `AccountCapabilities`, `PushConfig`, shared lane lease and shutdown
  token, plus `PushTasks` for effects that survive a dropped session.
- An `Arc<RwLock<CursorIndex>>` (scope list) and `Arc<RwLock<FolderTree>>`
  (parent map).
- `WebhookRegistry` is this account's view of the factory's `WebhookStore`
  (webhook rows and their leases, shared by every account the factory opens),
  with its own event queue and topology. `EwsRegistry` holds EWS registrations,
  topology and server subscription release obligations. A webhook lease is
  committed only after the shutdown check that follows the exchange, with no
  await between. Release claims and task publication retain the
  ledger-before-task-registry lock order.
- A bounded LRU `etag_index` of mail HTTP entity-tags (powering `If-Match`; mutation
  preflight reads refresh recency, `MESSAGE_SELECT` explicitly requests
  `changeKey`; the shared JSON projection prefers `@odata.etag` and otherwise
  wraps the raw change key as `W/"<changeKey>"`. Bulk flag writes record a
  returned etag or evict when Graph returns none; successful PIM batch writes
  always evict the target's cached validator, including PATCHes, moves and
  extended-property clears. Successful direct draft writes, deferred-send
  stamps and scheduled-send cancellation also evict. Bulk 412 responses evict
  before retry, and moves, tombstones, 404 message skips, and confirmed destroys
  evict their old-id keys). It is
  a `HashMap<Arc<str>, _>` paired with a `BTreeMap<u64, Arc<str>>` of recency
  tickets, so insert / hit / evict are each one hash lookup plus a couple of
  tree nodes and never a scan: the lock is taken once per hydrated page
  and once per mutation preflight, where a scanning policy would cost
  `messages * capacity` comparisons serialized behind it. Alongside it,
  `MailboxRouter`'s per-mailbox Trash cache resolves `deletedItems` once per
  opened account (primary key empty, shared key its routing key); a reopen
  creates a fresh cache. This avoids re-listing all well-known folders for
  every `delete_thread` while retaining owner-correct routing. ONLY a
  resolved, nonempty folder id is cached. Missing and empty ids are lookup
  contract violations with the move still unsent. A failed lookup propagates instead of
  degrading to the well-known name `deletedItems`: that literal is a valid
  move destination but not the id `container_is_trash` compares against, so
  answering with it turns "destroy a thread already in Trash" into a
  no-op move that reports success - and caching it made one transient
  failure do that for the rest of the account's life.
- `PublicFolders` owns the configured policy, routing and metadata snapshot,
  discovery-completeness flag and bounded item-class cache. The discovered
  `user_email` remains account configuration.
- `set_priority` / `set_bandwidth_cap` delegate to `AccountNet`.
  Open attaches its own fork before account construction, so a setting
  reaches only that account's handle; same-id reattachment preserves
  the bandwidth budget, while cross-id retagging selects the destination budget.

`crates/graph/src/etag.rs` defines the crate-private `GraphETag` validator.
`from_odata_annotation` preserves an observed entity-tag; `from_change_key`
wraps an opaque change key as `W/"<changeKey>"`. There is no implicit conversion
from a string. `graph_etag` returns this type, preferring the OData annotation.
The mail cache, hydration observations, mutation preflight maps and
`MessagePatch::etag` carry typed validators. Direct conditional client helpers
accept `&GraphETag` through the wire funnel; batch builders convert validators
to strings only when constructing serialized headers. Shared account values
such as `ContactCard::version`, `CalendarEvent::version` and fingerprint versions
carry `ServerVersion::ETag` with protocol and object type around an
`EntityTag`. EWS read versions retain Protocol::Ews and cannot enter Graph REST
conditional writes. Callers pass read versions back unchanged. `GraphETag` wraps that shared type while
retaining its explicit OData/change-key constructors. Weak Graph validators
retain their exact wire spelling and remain supported on conditional writes.

### Per-batch byte accounting

`GraphClient` carries an optional `ByteTally`, and `GraphAccount::metered()`
hands back an account view whose primary client AND every shared-mailbox client
report into one fresh accumulator - a foreign-mailbox request belongs to the
batch that made it. The record sits at both wire funnels (`execute_wire` and
`execute_aux`), so the pre-authenticated chunk PUTs, the session cancel and the
Autodiscover POST are counted too. Each engine stream takes one accumulator and each emitted batch
`take`s it.

`metered()` clones the account and replaces its `MailboxRouter` with a metered
view of every client, preserving the shared Trash cache. It produces
a SECOND `GraphAccount` value over the same account. Every field that must be
one thing per account has to be `Arc`-shared for that to hold - which is why
the maps, lane lease, EWS ledger, pending gaps and effect-task registry all are.
Topology watch senders are also clone-shared handles.
A plain (non-`Arc`) field carrying account state silently FORKS across the
metered view: the metered half would mutate its own copy, and the two halves
would then disagree about, say, whether push is currently down - a divergence
nothing in the type system flags. The byte tally itself is the one field that
is deliberately per-view.

Both funnels record from the request-local `RequestByteCounter` they hand to
`RequestBuilder::count_bytes_into`, not from the `Response`, so a FAILED request
contributes its drained bytes as well. That is load-bearing rather than tidy:
the hydration and mutation lanes convert a request error into per-item failures
and still emit a batch, so a success-path-only record would report zero for
exactly those batches. `RestResponse` consequently carries no byte count of its
own.

One batch is many requests here: a mutation chunk is the `$batch` submission
plus one etag GET per id the preflight had to re-read, and a delta walk pages.
The declaration also carries a `graph.quota` namespaced `QuotaScope` with the
engine `AccountId` as its component, so the
Graph per-tenant bucket is per account rather than pooled process-wide.

`EwsClient` composes `AccountNet` directly rather than routing through a Graph
REST funnel. Its buffered `execute` funnel therefore accepts the metered
account view's existing `ByteTally` and records each request's drained bytes
there, on the success and error paths alike. Public-folder inventory, changes,
and hydration consequently share the same batch accumulator as any REST half of
the operation. The long-lived
`GetStreamingEvents` funnel deliberately does not feed a batch tally: its
streaming counter is complete only when fully drained, and push traffic is not
an engine batch.

Reopen is engine-delegated. A replacement has fresh caches, lane lease,
EWS ledger, pending gaps and shutdown token. The engine drains the retiring
session set before starting the replacement's lanes. Health lives in the engine;
there is no provider terminal latch or event broadcast adapter.

#### `close()` certifies push cleanup

`close()` retires SERVER-side state first, because neither kind of
subscription dies because this process did. It is `push_tasks::close_account`,
and everything before its final wait runs without an await, so a close future
dropped at any point after its first poll has already published the whole
retirement (one dropped unpolled has started nothing; `ClosingAccount` has
still refused new work):

1. Cancel the shutdown token (`close()`'s only cancel; webhook subscribes
   check it under their resource locks and again right before their commit).
2. Seal the account's push registry (`PushTasks`) and, in the same critical
   section, spawn and track a retirement root. Every
   close publishes one, so a repeated close retries webhook rows and EWS ids
   an earlier attempt failed to delete; the walk and the EWS retirement are
   idempotent, and each close waits on every root still running.
3. The root marks the EWS release ledger retired and claims a release for
   every `Live` and `Orphaned` streaming subscription (Exchange caps streaming
   subscriptions per mailbox, so a reopen that skipped this burned one until
   it timed out). It then starts the webhook walk at once, without waiting
   for the account's subscribe transactions or withdrawal passes: in ONE
   store-state step (`WebhookStore::retire_instance`) it retires the account's
   instance, takes its handles (leases and intents), revokes their intents on
   every account and enumerates the rows to visit. Every lease install of the
   account (a subscribe's `commit_leases`, a withdrawal pass's
   `set_live_scopes`) checks the retirement under that same lock and refuses
   once it is set, so a lease either precedes the enumeration and is released
   by the walk, or is never installed; the refused producer disposes of any
   row it introduced itself (below). The token alone could not fence this: a
   check-then-commit on another worker thread can straddle the enumeration.
   A producer stalled on a slow create, PATCH or DELETE therefore holds only
   its own resources' locks, which the walk meets row by row, and the walk
   reaches every other row at once. The walk visits the webhook leases, each resource under its own
   lifecycle lock and all resources concurrently, so a row busy with another
   account's slow request holds up only itself (and, through any holder of a
   lock set - a multi-resource subscriber or a handle release - that waits
   on it for its next lock, the rows that holder already holds): it plans the release of
   every lease this account holds, live or condemned, condemns
   every row nobody holds live (a failed rollback's debt, or leases of an
   account dropped unclosed, which no handle will ever release; another
   account's subscribe still deciding a provisional row is waited out by the
   lock and the row re-decided), and claims (or joins) the DELETE of every
   handle-only id the DELETE ledger keeps as debt. One attempt per server id
   per walk; each row's DELETE starts as soon as that row is planned (a row
   ready early does not wait for a row still waiting for its lock), none under a
   lock. A row another account of the factory still holds live - the
   replacement of a reopen - is not deleted; only this account's lease goes.
   Without the walk, each reopen stranded one live webhook subscription per
   resource still POSTing to the consumer's receiver. Other accounts' debt is
   retried as visible when the walk enumerates it; debt they publish later is
   theirs, or a later close's.
4. Wait, under one five-second budget, until no tracked task is unfinished,
   rescanning after every pass.

The registry has two doors. PRODUCERS - work that may touch the server on its
own initiative: a webhook subscribe transaction, `push_unsubscribe`'s release,
a renewal step, a withdrawal pass, an EWS
Subscribe, and an EWS session's own
fresh release - go through admission, which refuses once sealed, atomically
with the seal; a refused `push_unsubscribe` answers `AccountClosed` (the walk
owns every lease), a refused renewal or withdrawal pass does nothing, and a
refused EWS session release leaves the id to retirement. CHILDREN - cleanup
owed by work already counted: an EWS release claimed by the retirement root or
by a Subscribe task for its own ids, a webhook DELETE claimed by a release,
walk, withdrawal pass, subscribe or renewal recreate's undo - go through `track`, which always
succeeds; each is published before its parent can finish, so the rescan
cannot miss one.

What `Ok` certifies: every push effect this account admitted has SETTLED (run
to completion). It does not certify server-side success: a DELETE or
Unsubscribe failure is logged, webhook rows stay condemned debt and handle-only
ids stay bare debt in the DELETE ledger, either of which the debt sweeper of
any still-open account of the factory and the next close of any of them
retry, and a failed EWS Unsubscribe leaves its id
`Orphaned`, which the next close of this account (it re-runs retirement)
retries, because the engine has no recovery for "the server kept a
subscription". An Outlook user removing an
account expects its teardown to be over when the client says so, not still
running; a server that refused a delete is not something they can act on.
`Err(Internal(LimitExceeded))` at `AccountOperation::Close` says the budget ran
out with cleanup still running: the tasks are never aborted, they run to
completion and stay registered, so a later close waits for them again. `Err(Internal(RuntimeFailure))` says a
cleanup task panicked; the failure is latched before its entry is pruned, so
every later close reports it too.

Every exit of an EWS session that has taken its subscription id - stop,
topology change, transport loss, classified failure - awaits the release of
that subscription before yielding its terminal item. (A session stopped while
its Subscribe is still outstanding returns at once; the owned Subscribe task
below disposes of the answer, and `close()` waits for that task.) Leaking on a terminal exit would be worse than leaking on a
reconnect: no later session of a parked lane comes back for it. A session
dropped after it took its id leaves the entry `Orphaned` for the next
Subscribe or `close()`. A session stream is nobody's counted child, so its
own release is a producer: once the account is sealed it only joins a release
already in flight and otherwise leaves the id to retirement, and the session
no longer releases orphans at its start (a poll after close would have started
an Unsubscribe close could not see).

The session runs under its lane lease through `bifrost_types::leased_push_session`, which drops
the session body and then the lease BEFORE yielding the terminal item (renewal
sessions too): a consumer may keep an ended stream while it opens the
replacement session, and a lease held across the terminal yield made that
replacement fail "already driven".

The Subscribe itself runs in an admitted task (`subscribe_task`), not in the
session body: a Subscribe cannot be abandoned mid-flight, since an unread
answer is a subscription nobody can name, so it must be owned by something
`close()` waits for. The task takes the account's one subscribe turn (held from
the request through its disposition, so a session dropped mid-Subscribe and its
replacement cannot stack requests against the mailbox cap), awaits the release
of every id no session holds (orphans, and releases still in flight, joined
through their shared claim; this is where an open account retries orphans, and
it stops once close has begun), re-reads the registered folders, re-checks
shutdown, stop and the session's presence with no await before the request
(the start boundary), then sends, records the id, and hands it over with a
two-phase ack. A record before the ledger is retired is in retirement's claim; a record
after sees `retired` and the task awaits the release itself. An answer the
session never took is released at once. A response naming anything but
exactly one subscription id is refused: the request is one
`StreamingSubscriptionRequest`, so more than one is ambiguous coverage (the
others may cover some of the folders), and an Outlook user is better served by
a failed session the engine retries, with polling meanwhile, than by folders
that silently never notify. Every id it named is recorded and released, all
claimed before any is awaited, with the turn held until they settle; the
session then fails `Protocol(ParseFailed)`, or with the provider's own
classified error when the answer also carried an error result. Subscribe and Unsubscribe
answers bypass the executor's general fault and response-class scans and are
read by `ews::single_result`, which walks the full local-name path
`Envelope/Body/<Op>Response/ResponseMessages/<Op>ResponseMessage`: an id
counts only as a text-only `SubscriptionId` directly under a result message,
and every such id closed before the document stops being readable is
returned with the verdict, so a mixed answer (an error result beside the
success naming the subscription), a malformed suffix or a body that is not
valid UTF-8 after the id still hands the id over for release. Success is
exactly one result message, classed `Success` with no code or `NoError`, one
id occurrence, in a complete document with one Envelope, Body, payload and
`ResponseMessages`. An answer naming an id the ledger already holds did not
acquire it (Exchange mints one per subscription): a success naming one is
refused, and a refused answer's known ids are neither recorded nor released,
so a session's live subscription is never torn down on a stranger's behalf.
An answer the transport turns into an error (an HTTP error status, a lost
connection) still names nothing. A failure is handed over with the same two-phase ack:
the session acks it in the step that takes it, and the task logs any failure
no ack confirms (the session was dropped with it queued, or stop or close won),
after freeing the turn. The session itself returns `Stopped`
on stop or shutdown without waiting for the answer. EWS `ErrorSubscriptionAccessDenied` is a typed
ownership refusal. Account error translation yields terminal
`Authorization(PermissionDenied)` with `NoPermission` for
`PushSubscription`. Restoring push requires a subscription under the
correct account.

## Capabilities

`build_capabilities(push_config, has_shared_mailboxes)` in `capabilities.rs`:

- `cursor_freshness: ServerIssued`. Graph mints `@odata.deltaLink`; the engine
  persists and resumes it.
- `blob_range: Conditional` (per-handle: fileAttachments support `Range` against
  `/$value`, item/referenceAttachments do not, carried by
  `BlobHandle::capabilities::supports_range`); `blob_digest_pre_download: false`.
- `push` depends on `PushConfig`: `None` -> `None`, `Webhook(endpoint)` -> `Webhook`
  (out-of-process: subscription CRUD on the Account, HTTPS receiver wired by the
  consumer into the engine `InvalidationSink`; `push_in_process()` false);
  `EwsStreaming` -> `InProcess` (the EWS `Connection` lane's sessions yield
  `Invalidated` from `push_stream`; `push_in_process()` true).
- `mutation.concurrency: ExpectedVersion` enables mail flags and contact/event
  update and delete, with mail move/destroy disabled.
  `bulk_set_flags_if_version` sends the target's ETag in the message PATCH's
  `If-Match`, without reading or replacing it from the shared cache. A 412 is
  a per-target conflict. Unsupported token kinds are refused locally. The
  move and permanentDelete action POSTs have no established caller-precondition
  guarantee and refuse supplied versions. Ordinary bulk mail
  retains provider-observed guards: every non-`Destroy` mutation sends
  `If-Match: <entity-tag>`; the cached etag comes from inventory/changes/get,
  refreshed from `messages/{id}?$select=id` on a cold cache.
- `mutation.replay_safety: None`. No client-mintable replay token; read-back
  observes the current target state and makes no lost-update claim.
- `mutation.reassertion: { set_flags: true, destroy: true }`. Message ids are
  never reused and a `PATCH` of absolute fields or a `permanentDelete`
  converges when reapplied; see "Flag observation and reassertion capability".
- `batching_policy: { max_items: 20, max_wait: 100ms, flush_on_input_close: true }`
  (the 20 ceiling matches Graph's `/$batch` limit).
- `rate_limit_class: Tiered` (per-mailbox concurrency + per-app throttle budget);
  `quota_signal: RetryAfter` (`Retry-After` becomes `Retry`'s `not_before`).
- `requires_uidvalidity_recheck: false`; `historyid_expires_after: None`;
  `delta_token_expires_after: None` (expiry is reactive: 410 Gone / 400
  InvalidDeltaToken).
- `pim_methods`: true for the container/category/extended-property/
  importance/is-read writes, send/draft lifecycle, `scheduled_send`,
  search, mail folder CRUD, `identities_list`, vacation, typed hydration,
  contact/calendar primitives, `directory_search` (org directory via
  `/users`), and `host_attachment`. False for
  `remove_from_container`, `set_keyword`, `set_label_membership`,
  standalone `attachment_upload`, `identity_update`, `quota_get`.
  `send_as` is the one flag derived per account rather than fixed: true
  only while the `MailboxRouter` shared-client map is non-empty, refreshed once if delegate
  Autodiscover widens that map during `open`.
- `filter_rule_shape: Rules`; all 5 filter flags true (Graph Inbox
  `messageRules` CRUD + local `filter_validate`).
- `conveniences`: `starred = Category` (reserved `$flagged` ->
  `flag.flagStatus`); replied/forwarded dispatch to `set_extended_property`
  with `PidTagLastVerbExecuted` 102/104; `label` and `folder` are both
  `Category`; `mdn_sent_keyword = None`
  (Graph `isReadReceiptRequested` read-only -> `Unsupported(MarkMdnSent)`).

## Cursor envelope

`OpaqueChangeState` for Graph is tagged `ProtocolKind::Graph` with
`envelope_version = GRAPH_CURSOR_ENVELOPE_VERSION` (currently `6`);
`CHANGE_CURSOR_ENVELOPE_VERSION` is the matching
`ChangeCursor.envelope_version`. v2 is an OBJECT-ID encoding change, not a
payload-shape change: v1 minted bare `ThreadId`s for shared mailboxes, and
those still parse - as PRIMARY - so no additive `serde(default)` field can
detect them. A v1 account would resume its delta link, never re-run
inventory, and keep routing thread hydration and thread-targeted writes at
`/me`. `decode_cursor` therefore refuses a v1 cursor as
`SchemaIncompatible`, which derives `Engine(SchemaIncompatible)`: the engine
drops every durable checkpoint row of the account, including untracked scopes
and backfill completion markers, and re-establishes each scope through a full
`inventory_stream` pass, which re-mints the ids. The ids are server-issued
and not reconstructable from the stored bytes, so reseeding is the migration.
v3 added the calendarView window end to the payload. Graph retains that window
inside every delta link it mints, so a cursor reseeds ninety days before its
one-year end horizon rather than silently losing future events. The bound
cannot be reconstructed from a v2 link safely, so v3 is also a reseed boundary.
v4 adds the `inventory_in_progress` payload state: a page checkpoint has no
delta link yet, so bifrost-sync recognizes it at attach and resumes
`inventory_stream` at its saved next link rather than starting `changes_stream`.
v6 replaces the sentinel-field product with `GraphCursorPayload::Delta`,
`InventoryPage`, and `PublicFolder`. Delta carries its final link and optional
mid-walk marker; inventory carries a required page marker without a delta link;
public folders carry only their poll state and expose no REST resume URL. Delta and inventory retain their
collection identity, with the optional horizon confined to event collections.
The outer scope still cross-checks that identity, including event aliases;
deriving identity solely from the scope would relabel an opaque delta link
if a persisted row were attached to the wrong collection. All older inner envelopes,
including v5, are refused as `SchemaIncompatible` before payload decoding and
use the existing account-wide reseed boundary. Outlook users expect a complete
fresh inventory rather than a cursor misread under the changed persisted format.
Payloads live in `OpaqueChangeState::bytes`; page markers also live in
`ChangeCursor::advanced_through`.

`decode_cursor` rejects wrong protocol, incompatible envelopes, and malformed
JSON. The OUTER `ChangeCursor::advanced_through` is the single source of truth
for page progress in both directions: it overrides the payload's copy when
present (the engine persists it separately and may have acked a later page than
the bytes recorded) and CLEARS it when absent (it may equally have acked no page
at all, and a marker the engine never acknowledged must not pick the resume
URL). Overriding on presence but deferring on absence gave one field two
sources with a silent precedence; `encode_cursor` writes both from the same
value, so honoring the outer unconditionally loses nothing.
When an in-progress inventory payload has no outer marker, decode refuses
it and inventory recognition preserves the scoped restart; resume returns `CursorError::InventoryInProgress`, which derives a restart of that
scope. The engine acknowledged no page position, so this does not clear every
scope as a schema reset would.
`changes_stream` cross-checks that payload kind projects back to
`cursor.scope`; readable scope mismatches terminate with `SyncState(CursorInvalid)`
and restart only that scope through the shared `CursorDecodeFault` policy.
`establish_initial_cursor` accepts delta-eligible `FolderType` scopes (email,
event/calendar event, contact) plus a tagged `CursorScope::Folder` with an entry in the
public-folder routing map; both mint the first cursor through inventory. A delta
`describe_cursor` is cheap/`ServerCursor`/fresh; a public-folder cursor is
cheap/`Poll`/fresh; invalid cursors reseed through inventory.

### Public-folder reply threading

EWS public-folder `FindItem` and full-shape `GetItem` read
`PidTagInternetMessageId`, `PidTagInReplyToId` and
`PidTagInternetReferences` as extended string properties. They are
class-neutral paths, so a mixed folder or a cold item-class cache needs no
extra request. Outlook users expect to see replies linked to their parent
posts in both the folder view and the opened message. Inventory and metadata
hydration carry the Message-ID and reply headers, and typed message hydration
carries the reply headers. Missing or ambiguous evidence leaves the
corresponding field empty. References retain their wire order.
[FindItem](https://learn.microsoft.com/en-us/exchange/client-developer/web-service-reference/finditem-operation)
can truncate streamable properties, so a listing can carry less threading
evidence than a detail read.

### Public-folder cursor (no delta token)

Graph cursor envelope v5 invalidates the former public-folder baselines,
which included non-mail items. The decoder maps payload decode failures to
account-wide `SchemaIncompatible` recovery, so a payload-specific version
would not isolate recovery. The shared version deliberately reseeds all
Graph scopes. The payload IS the sync state:
`folder_id`, `PublicFolderRouting` (the cold-resumable `X-AnchorMailbox` /
`X-PublicFolderMailbox` pair), a `DateTimeReceived` `watermark`, the
`last_full_scan_at` throttle clock, a `live_ids` deletion baseline, a
`live_versions` change-key baseline and a `live_flags` observation baseline.
Older cursors seed the flag baseline on their next complete scan without
emitting an update solely because the previous observation was missing.
`public_folder_changes_stream`: incremental `find_items` since the
watermark (emit `Updated` plus a `Folder` `Added` scope change), then a deletion
reconcile throttled to `FULL_SCAN_INTERVAL_SECS` (3600). Every complete full scan reconciles the admitted mail projection: a retained
id with a changed key or flag observation emits `Updated`; a previously admitted item now absent
or non-mail emits `Destroyed`; a newly admitted mail item emits the object
and its folder membership even below the watermark. An excluded item disappearing
emits nothing. Incomplete walks cannot advance or reconcile this baseline.
Rows carrying a `DateTimeReceived` are read by keyset (`fetch_live_items`):
oldest first, every page a fresh `Exists` plus `>=` query from offset zero,
the next bound one second before the last wire row's received time (any
class), so a deletion between pages cannot shift an unread row past the
reader and let the watermark advance over it - before this, a degraded folder
lost such an arrival for good. The one-second step-back absorbs rendering and
comparison precision up to that margin; incremental admission is judged
against the persisted watermark (after it, or at it off the boundary), so the
re-read overlap is not re-emitted, and a standing watermark keeps its boundary
ids. Every page asks for 1,000 rows, Exchange's per-response limit. A full
page packed inside one step-back window (a response's worth of rows within
a second, as a bulk import or migration stamps them) cannot move the bound.
Paging on by offset inside that window would reopen the tear the keyset
closes (a balanced insert and delete between two requests shifts a row past
the reader, and a degraded folder's watermark then passes it for good), so
the window is read on a second keyset instead (`window_walk`): the rows of
the segment from the page's bound up to one second past both its last row
and the bound, each page a fresh offset-zero query sorted on the item's
internet article number (`PR_INTERNET_ARTICLE_NUMBER`, `0x0E23`, unique
within a folder and fixed while the item stays) and restricted to numbers
at or after the last one read, so a tie at the cut is re-read rather than
stepped over. Every row of such a page must carry one number, in ascending
order, at or after the bound, and each non-last page must end on a number
past the previous one; the window's rows with no number are then read as
their own partition, which must come back whole in one response. The
window's two ends are the exact `>=` restriction the outer walk then resumes
on (the upper one negated), so the window and the rest of the segment
partition the rows at whatever precision the server compares. Chosen by the
Outlook yardstick: an enterprise user expects a bulk-imported public folder
of tens of thousands of posts to sync and repair completely, not to stop at
the crate's limit on every poll. What stays the crate's limit: a window the
article number cannot page (a server that does not number rows, with more
unnumbered rows in the window than one response; a response's worth of rows
sharing one number; a row without a number on a numbered page), a row
without a readable sort time, and the page cap (1,000 pages across both
segments, window pages included). Every page must
account for the rows it carries (one response, one root, every supported
row parsed with an id, no id twice), and a last page must hold every row its
`TotalItemsInView` counts; otherwise the reply fails as malformed. Untimestamped rows (`Not Exists`) are
keyset-walked the same way on `DateTimeCreated`, so neither segment skips a
row that stays in the folder. An incomplete full scan applies nothing and
stays due, but does not hold back a complete incremental poll (it warns the
operator). A walk can still miss a live row (one that left the mail
projection and came back while the walk passed it, or one that entered
during the walk) or repeat one; it never invents a row. So a
listed row is evidence (repeats collapse to the first row; rows of one id that
disagree on mail-ness, or a row without a class, settle nothing), while an
absence is only a candidate. Every tracked id (the prior baseline plus this
cycle's incremental admissions) the scan did not settle is point-read with an
IdOnly `GetItem` (`EwsClient::item_presence`) before the reducer runs: a
correlated `ErrorItemNotFound` or a non-mail answer is `Destroyed`, and that
verdict withdraws the id's same-cycle `Updated` and `Added`, so the consumer is
never sent to hydrate a deleted item first; a mail answer, a classless answer
or a malformed or uncorrelated reply keeps the id tracked with the observations
it had (an admission seeded from its poll row), to be asked again next scan.
Any other probe failure terminates the poll through the usual EWS mapping and
nothing from the cycle applies. Reading not-found as deleted rests on public
folders granting read per folder, never per item, in a cycle whose `FindItem`
on that folder just succeeded under the same routing. Chosen by the Outlook
yardstick: a torn listing must never make a live post vanish, and a post
deleted elsewhere must still leave view at the next scan. Accepted costs: every
candidate is probed every scan (a mass purge costs one point read per removed
item, replayed whole if the poll fails late), and a folder already at
`PUBLIC_FOLDER_LIVE_IDS_CAP` that keeps an unsettled id degrades like any
over-cap folder.
`FindItem` requests flag status and categories and observes read state when
the default shape supplies it; a folder whose listing lacks it never
certifies a frontier (see the certification text above). EWS inventory and
polling use the same provider-state hash as REST inventory. Incremental
admissions join all three capped baselines before checkpointing, so a later
scan does not re-emit them. Only emitted arrivals replace those observations during an incremental
poll, preserving pending in-place changes for the next complete scan.
Public-folder change memberships name only the polled folder, covered by its
`CursorScope::Folder`. Inventory and membership discovery retain the content
mailbox's `Owner` annotation; it describes ownership rather than a container.
Only an Account cursor covers Owner, and Graph exposes collection cursors.
The engine forwards change batches without filtering uncovered memberships,
but an uncovered membership has no entry in its cursor routing index; a
membership-specific invalidation would select no cursor. An enterprise Outlook
user expects a public-folder change to refresh the folder that owns it, so
Owner annotations are not emitted as independent scope changes.
`live_ids` is hard-capped at `PUBLIC_FOLDER_LIVE_IDS_CAP` (100_000); above
it the snapshot empties and the folder degrades to additions-only with one
scoped `Warning`. The cap is sized by the Outlook yardstick for public
folders of tens of thousands of posts. The baseline rides in the cursor the
consumer re-persists every checkpoint, so it is written as one
deflate-compressed record per id (id, ChangeKey when known, complete flag
observation when known), stored as one `z1:`-tagged string in the
`live_ids` field, not as JSON vectors; a folder's EWS ids and keys share
long prefixes. Writing a string where an older build expects a list makes a
rolled-back build refuse the cursor rather than read an empty baseline. A
cursor written with the older `live_ids` / `live_versions` / `known_flags`
vectors still reads; one carrying the compressed baseline beside a non-empty
legacy vector, or whose baseline does not decode (unknown tag, bad base64,
inflating past its bound, data past the end of its stream, ending inside a
record, a repeated id, more ids than the cap), fails as `Decode` and recovers
like any undecodable cursor rather than reading back an empty or partial
baseline. A degraded folder admits timestamped rows only through the
incremental poll, so a row moved in below the watermark waits for recovery:
the scan that takes the folder back under the cap emits every row it lists
(it cannot tell which ones the consumer missed), keeps that cycle's poll
admissions tracked with their poll observations, and leaves the next poll due
to scan. `DateTimeReceived` is not a modification signal, so an
in-place edit that does not move an item's received time is invisible to the
incremental poll: it surfaces only on the next complete scan, up to
`FULL_SCAN_INTERVAL_SECS` late, and not at all while the folder is in the
over-cap degraded mode (which empties both observation baselines along with `live_ids`).
That is a limit of the poll model - closing it needs a different watermark
field (`LastModifiedTime`) or a different model - not a regression. Dispatch uses the tagged scope at establishment and inventory and checks
payload agreement for changes. A `Folder` scope is refused
per scope as `Unsupported(PushSubscribe)` in `push_subscribe`'s failed lane
(poll-only v1); its subscribable siblings still get a handle. Lost rights
surface as EWS `ErrorAccessDenied` and quarantine just that scope via
`ews_shared_scope_error` -> `ScopeRevoked` -> `DisableScope`.

## Per-scope inventory, changes, hydration

Supported scopes:

- `FolderType { folder, Email }` -> initial URL
  `/{prefix}/mailFolders/{folder}/messages/delta?$select=...&$top=50`
  (`MESSAGE_SYNC_SELECT` for a fresh inventory). It selects only id,
  parentFolderId, read/flag state, categories, changeKey, conversationId,
  internetMessageHeaders and internetMessageId. The broader `MESSAGE_SELECT`
  remains for typed message hydration. Microsoft documents `$select` for
  message delta and says initial query options are encoded in returned links,
  so an already persisted delta link keeps the projection it was minted with
  until that cursor is reseeded ([message delta documentation](https://learn.microsoft.com/en-us/graph/delta-query-messages)).
  `inventory_entry_from_value`
  pulls id, conversationId
  (thread), change-key (etag), Message-ID / References / In-Reply-To from
  `internetMessageHeaders`, and a flags hash from `isRead` / `flag.flagStatus`
  / `categories`. `size` is `None` on this projection.
- `FolderType { folder, CalendarEvent }` -> calendarView delta over
  a [-90d, +365d] window; its cursor records the end and is reseeded with a
  new sliding window ninety days before that end; thread/message-id fields
  empty. The initial URL has no `$select`, because Microsoft's
  [calendar event delta documentation](https://learn.microsoft.com/en-us/graph/delta-query-events)
  says that parameter is unsupported and documents the `odata.maxpagesize`
  preference. Inventory and changes requests send
  `Prefer: odata.maxpagesize=50, outlook.timezone="UTC"` on every page; the
  [event GET documentation](https://learn.microsoft.com/en-us/graph/api/event-get?view=graph-rest-1.0)
  defines the UTC timezone preference.
  Coverage depends on the door. `inventory_stream` (the fusion walk, whose
  terminal cursor becomes the change cursor and so installs its window as
  the scope's view) proves the whole scope, so a debt in a day that has aged
  out of the window is discharged rather than left open for ever.
  `inventory_partition_stream(Full)` (the backfill door, which installs no
  cursor) proves only the `TimeRange` window it queried, because the
  installed change cursor may still follow an older window the backfill never
  read. On either door a page carrying an id-less value raises its barrier
  over the whole scope: Graph returns `@removed` records outside the queried
  window, so the value cannot be placed inside it. Such a barrier from a
  backfill is settled by the next fusion walk (the horizon reseed at the
  latest) or a waiver, not by a later, forward-shifted backfill.
- `FolderType { folder, Contact }` -> initial URL
  `/{prefix}/contactFolders/{folder}/contacts/delta?$select=...&$top=250`,
  or `/{prefix}/contacts/delta?...` for the default book's synthetic
  `contacts` id. A contact's membership is always its scope folder, since a
  folder's delta returns only that folder's contacts and the default book's
  `parentFolderId` is its real id, never the synthetic one
  (`CONTACT_SYNC_SELECT`, the identity projection; typed contact reads use
  their own detail projection in `account/contacts.rs`).
- A tagged `Folder(folder)` with discovered routing uses the
  `public_folder.rs` poll strategy (see "Public-folder cursor").
- Any other scope / type makes `initial_delta_url` return an error that
  `inventory_stream` projects into `Terminated(Unsupported(_))`;
  `establish_initial_cursor` gates scopes before that point.

The inventory walk reads pages via `get_json` / `get_absolute` (the
`@odata.nextLink` chain), yielding `PageBoundary::Page` Batches with a
consumer-acknowledged `inventory_in_progress` checkpoint until a `delta_link`,
then a `Final` Batch + ordinary `Checkpoint::Change`. The payload stores the
next link without inventing a delta link, and `changes_stream` rejects that
state defensively. A page with neither link is a contract violation, never a
successful cursor-less completion.
`@removed` entries populate `InventoryBatch::removed` using the same scoped
object ids as live entries, and mail removals evict their cached change key.
On each inventory or rebaseline page, the last wire occurrence of a scoped
object id determines its sole sighting or removal. Outlook users expect a
restored item to stay visible and a later removal to take effect.
Harvested etags fold into the bounded LRU `account.etag_index` for the next
`If-Match`. Both engine inventory paths emit these tombstones as
`ScopeChange::Removed` in the same batch as the page's accepted checkpoint.
The consumer persists the removals and checkpoint atomically before acking,
exactly as for a removal on the live change stream.

`changes_stream(cursor)` decodes the payload, asserts `scope_matches_payload`,
and walks `delta_link` (or `advanced_through.next_link` on resume). Each
non-removed entry emits `ObjectChange { Updated }` + `ScopeChange { Added }`
(Graph delta has no created/updated split, and the account keeps no complete
per-scope id set to diff against); `@removed` emits one `ScopeChange
{ Removed }`. The live engine driver forwards object kinds unchanged. Under the shared
sync contract, `Updated` is an upsert: an unknown id is a create and
`Created` is only an optional precision hint. Its page marker's `last_seen_id` uses the same
projected id form as inventory markers, including calendar composites and
foreign mailbox tags; the id is diagnostic, and resume follows only
`next_link`. Page batches
checkpoint `advanced_through` at the next link; the final page checkpoints the
fresh `delta_link`, `advanced_through` cleared.

`get_stream` chunks ids into `batching_policy.max_items` blocks, fires one
`/$batch` per chunk, and returns exactly one per-id `ItemOutcome<HydratedObject>`:
2xx ->
`Succeeded`, 4xx/5xx -> `Failed` with a structured `AccountError` (via
`response_to_account_error_pub`), 2xx-no-body -> `Failed(Protocol(MissingField))`.
Locally-invalid items `Failed` without poisoning the batch; a whole-request
transport drop terminates. "Locally-invalid" includes an id that cannot be
ROUTED (`batch_routing::partition_routable` over `hydrate_url_for_id`): the
split runs before the POST, so a stale shared-mailbox id costs itself an
outcome and neither its valid REST siblings nor the EWS outcomes already
fetched for the same chunk. The subrequest index is assigned AFTER that
split, so it always indexes the ids actually sent.

`reconcile_hydration_responses` is the pure projector that enforces the
one-outcome-per-id contract, and `reconcile_mutation_responses` is its
mutation twin. Both discard a response id that does not parse as a submitted
index, parses out of range, or repeats an already-answered one - minting an
`ObjectId` from the response id would put an id the caller never submitted on
a lane while the real one stays unanswered. Both then sweep the ids Graph
never answered.

A successful REST hydration leg must return the requested native message ID
in its body for every projection. A missing or mismatched ID fails that leg
with `Protocol(ContractViolation)` before projection or validator caching.
An Outlook user expects the displayed state and any edit validator to belong
to the message they requested.

An unanswered subrequest classifies `Protocol(PartialResponse)` with
`TransmissionState::Acknowledged` (`graph_error::batch_response_missing`), on
all four `$batch` paths - hydration, the bulk mutation funnel,
`pim::messages::submit_write_batch_with_targets`, and the reaction read's
`classify_chunk` (whose unanswered ids ride the `BatchOutcome` uncertain
lane). The outer envelope decoding is
evidence about the envelope only: a `move` or `permanentDelete` that committed
and lost its subresponse is indistinguishable from one that never ran, so the
error must not assert the item was left alone. `ContractViolation` would
derive `ProviderContractViolation`, which is terminal, and the engine would
file the mutation `failed_terminal` with no read-back. `PartialResponse`
instead retries the idempotent operations (hydration, `UpdateFlags`) and
routes the non-idempotent ones (`BulkMove`, `BulkDestroy`) to
`Reconcile(PartialCompletionSignal)`. In the bulk funnel the ambiguous id
also rides the **uncertain** lane rather than `failed`, so the engine's
read-back guard resolves it.

`pim::messages::submit_write_batch_with_targets` is the one `$batch` path
that answers per REQUEST - its callers are single-`Result` trait methods -
but it still
DRAINS every subresponse before returning. `$batch` response order is
Graph's, not the caller's, so returning on the first bad item left the etag
of a message that demonstrably was destroyed in the LRU whenever its
subresponse sorted after a failing sibling's, and a later conditioned write
on that id then sent an `If-Match` for a message that no longer exists. The
primary error is the first failure in submission order, and every other failed
or missing sub-request rides the partial-commit record as a sibling.

`message_reactions` (`reactions.rs`) reads the two Outlook
`singleValueExtendedProperties` (`OwnerReactionType`, `ReactionsCount`) over
the same chunked `$batch`, dedupes its ids, and answers every submitted id in
exactly one lane. Public-folder ids name EWS items this Graph-only
extended-property surface cannot address, so `partition_supported_ids` splits
them off and files each one `Failed(Unsupported(MessageReactionsRead))`
locally while the Graph ids of the same batch still go to `$batch` - a
top-level rejection would be a per-request answer on a per-item surface and
would discard the outcomes of every ordinary message beside the public id.
An unroutable id (stale shared mailbox) files the same way, through
`batch_routing::partition_routable` per chunk. Here the boundary contract
adds a second reason: past the 20-id chunk limit earlier chunks have already
been transmitted, so a top-level `Err` - which means "nothing was
transmitted" - would be false as well as lossy.

Nothing Graph sends can make the ledger's `finalize` fail here (every lane id
is a deduplicated caller id, and `classify_chunk` bounds-checks and
deduplicates response positions before pushing), so a `finalize` failure is
this module's bug: `GraphError::Internal` -> `Internal(InvariantViolated)`,
not a provider contract violation. The push door's ledger
(`push/dispatch.rs finalize_push_outcomes`) classifies the same way for the
same reason: every arm files each positional id exactly once from its own
scope list, and server answers are looked up by key, never iterated into the
ledger. Each push arm calls `finalize_push_outcomes` itself, before it inserts a
handle or wakes a session (see the push section), so a `finalize` failure is
raised while nothing is live.

The `hydrated_from_value` projector maps `FlagsOnly`
-> canonical flag `HashSet` plus the body's validator (`@odata.etag`, else the
change key, minted as the Metadata fingerprint mints it), the `If-Match` a
caller-versioned flag write takes; `Metadata`/body-bearing ->
`metadata_or_flags`, whose lenient `FlagsOnly` fallback carries version
`Unavailable` because its flags were never validated complete.
Metadata qualifies the parent folder with the requested message's mailbox.
A missing, empty or routing-tagged native parent uses the same unversioned
fallback, so Outlook never displays the message or conversation in an
unverified mailbox or folder.
Graph JSON is not assembled RFC822, so body-bearing projections degrade to
`Metadata` (assembled bytes come from `open_raw_rfc822`).

### `get_stream` is the mail hydration lane

`hydrate_url_for_id` builds `{prefix}/messages/{id}` for every id, and
`select_for_projection` returns message-shaped `$select` lists for every
projection - deliberately, even though this account also establishes
`ObjectType::CalendarEvent` and `ObjectType::Contact` cursor scopes and mints their
inventory entries and change ids through the same generic pipeline. Event
inventory entries and changes (including removals) use `{calendar}::{event}`,
the same identity accepted by the typed calendar doors. Contact ids remain
native Graph contact ids. Only email scopes populate or evict the mail etag
cache. Foreign event/contact scopes are refused before fetching: the typed
non-mail doors currently read the primary mailbox and cannot consume a shared
mailbox identity safely.

The determination, from the engine: `bifrost-sync` never routes event or
contact scope ids into `get_stream`. Its only internal callers are the
mutation read-back paths (`mutation/readback.rs`), which hydrate at
`FlagsOnly` / `Metadata` the ids a caller just put through the mail mutation
API. `SyncEngine::get_stream` is otherwise a consumer-facing passthrough.
The workspace-wide contract agrees: the standalone calendar and contact
account crates (`bifrost-caldav`, `bifrost-carddav`), which produce event and
contact ids and nothing else, answer `get_stream` with
`unsupported_stream(AccountOperation::Hydrate)`. Calendar events and contacts
are read through their own typed surfaces instead - `calendar::get` by
`EventId`, the contacts API by contact id - which address `/events/{id}` and
`/contacts/{id}` themselves.

Note also that an `ObjectId` carries no object-type marker, so this lane
could not route by scope kind even if it wanted to; "non-mail ids do not
arrive here" is the contract, not an inference. Pinned by
`every_hydration_projection_selects_message_fields_on_a_messages_url`, which
fails if a non-mail `$select` field or a non-`/messages/` URL appears.

`scope_lifecycle_stream` is empty: Graph exposes no folder-lifecycle
notification surface; discovery re-runs on account reopen.

## Foreign (shared/delegate) mailboxes

A configured shared mailbox surfaces as ordinary
`CursorScope::FolderType { folder, Email }` scopes; the owning mailbox
identity rides inside the `FolderId` string via the `account/foreign.rs`
codec (`encode_foreign(mailbox, folder)` joins on `\u{1f}`,
`parse_folder` splits it back into `ParsedFolder::{Primary, Foreign}`).
No new `CursorScope` variant. `client_for_scope(scope)` selects the
`MailboxRouter` shared-client entry when the folder parses foreign, else the primary
client; `GraphScope::owner()` retains the owner for a foreign
scope, `None` for primary. `discover_cursor_scopes_inner` lists the primary
then each shared mailbox's folders, emitting foreign-namespaced `FolderType`
scopes; a per-mailbox permission denial skips with a `Warning`. It then
emits a `FolderType { _, CalendarEvent }` scope per primary REST calendar
that is not `isSharedWithMe` (`calendar::primary_calendars`) and a `FolderType { _, Contact }` scope per
primary REST book (`contacts::primary_address_books`: the synthetic default
`contacts` book plus every contact folder, walked recursively through
`childFolders`), because an Outlook user expects calendars and contacts to
sync like mail. The REST-only listers keep public calendars and books, which
are typed read-only doors, out of sync. A permission denial on either
listing (no Calendars.Read or Contacts.Read consent) skips that type with a
`Warning`; any other listing failure fails discovery, so an outage never
reads as every calendar removed. The default book is refused on the EWS
push arm, since its synthetic id cannot be translated, and is polled.
`discover_memberships_inner` emits the foreign `MembershipScope::Owner(owner)`
tag with the folder membership, and `inventory_stream` stamps it onto every
foreign-scope item (the engine covering rule cannot form it).
`containers_list` resolves each shared mailbox's well-known folder roles on
that mailbox's own client (`well_known_folder_roles`, six `$select=id` GETs per
shared mailbox at listing time, not per operation), so a shared Inbox / Sent /
Drafts / Trash / Spam / Archive carries its `FolderRole` whatever its display
name. Before nc-4 (ruled 2026-09-07) the shared leg passed an empty role map
and fell back to matching the well-known NAME against the folder id, which
never fires for a real id, so shared mailboxes carried no roles and the
consumer's destructive-action routing (which folder is Trash, where the sent
copy files) had nothing to go on. Pinned by
`shared_mailbox_roles_are_resolved_on_the_shared_client`.
`initial_delta_url` reads the prefix from `client_for_scope` and the native id
from `parse_folder`, so the mailbox rides in `/users/{id}`, the id in
`/mailFolders/{id}`.

Per-message routing rides the same codec applied to the *message* id.
`foreign.rs::encode_message_id(scope, native)` foreign-encodes the message id
(`{mailbox}\u{1f}{native}`) when the scope parses foreign, and leaves a primary
message bare; `parse_message_id` -> `ParsedMessageId::{Primary, Foreign}` with
`.native_id()` / `.owner()`. The id is minted encoded at every projection site
(`inventory_entry_from_value`, and the `changes` Added/Updated/Removed ids) so
one logical message carries identical bytes everywhere - the consumer uses it
as a stable primary key, and a shared-mailbox message never also surfaces bare
via `/me`. Every per-message request decodes it and routes via
`client_for_owner(parsed.owner())` using `parsed.native_id()`: hydration
(`get.rs hydrate_url_for_id`), blob + raw (`blob.rs`), mutations (`mutate.rs`
flag/move/destroy and the `pim/messages.rs` writes), and the typed `message_hydrate`. A
foreign id builds `/users/{owner}/messages/{native}`, a primary id
`/me/messages/{id}`.

The THREAD-keyed doors carry the owner the same way. A `ThreadId` is
`encode_thread_id(scope, conversationId)` - `{mailbox}\u{1f}{conversationId}`
for a foreign scope, bare for the primary - minted at the same projection
site as the message id, and `parse_thread_id` -> `ParsedThreadId::{Primary,
Foreign}` decodes it. `message_values_for_thread` selects
`client_for_owner(parsed.owner())` and filters on `parsed.native_id()`, so
`thread_hydrate` and every `MutationTarget::Thread` fan-out
(`resolve_target_ids` / `resolve_target_values`) query
`/users/{owner}/messages?$filter=conversationId eq ...`, and the member ids
they hand back are re-qualified with that owner so the following `$batch`
subrequest stays in the same mailbox. `delete_thread` scopes the WHOLE
operation, not just the lookup: Trash is resolved and cached through the
owner's own `deletedItems` endpoint (a shared mailbox's id is not the
primary's) and returned owner-qualified, and the already-in-Trash
short-circuit compares in that namespace - a bare `deletedItems` is the
PRIMARY mailbox's Trash and must not send a shared thread down the destroy
branch. Conversation ids are unique per mailbox only, and Graph answers a
filter for an absent conversation with an empty 200, so the untagged form
was silent: hydration returned an empty thread and a thread-targeted write
reported success having touched nothing.

The owner also rides back out of the typed projection. `message_from_value`
takes the owner decoded from the requested id and qualifies all three ids it
mints - `Message.id`, `Message.thread_id`, and the folder ids in
`Message.memberships` (Graph returns `parentFolderId` bare even from
`/users/{owner}`) - through the
single `foreign::qualify_with_owner`. Without the container leg a shared
hydrated message could not join the `Shared`-namespace containers
`containers_list` emits (that path uses `encode_foreign`) and its parent id
was indistinguishable from a primary folder's.

`bulk_move` also decodes the destination
`FolderId` (the `destinationId` body must be the native id) and rejects a
cross-mailbox move - destination owner != source owner - as `Request(Malformed)`,
since one endpoint can't express it. PIM moves between Graph mailboxes
apply the same rule from the ids before the etag GET. Moves with a public
folder on either side follow EWS admission. The etag cache stays keyed by the encoded
id; only the URL uses the native id. `push/webhook.rs resource_for_scope` routes a
foreign subscription via `client_for_scope` + the native folder id, never
percent-encoding a raw `\u{1f}` id into the URL.

Revocation isolation: `graph_shared_scope_error(error, scope, owner, ctx)`
quarantines just the foreign scope when the failure is
`Authorization(PermissionDenied)` and `owner.is_some()` ->
`AccountError::revoke_foreign_scope` -> `ScopeRevoked` -> `Engine(DisableScope(scope))`. A
primary scope (`owner == None`) stays terminal `NoPermission`. Wired at the
`inventory_stream`/`changes_stream` per-scope fetch-failure boundary.

Foreign-mailbox enumeration is config-supplied (`with_shared_mailbox`) or,
opt-in, Autodiscover-enumerated: Graph REST has no "list my delegated
mailboxes" call, so `open` falls back to the EWS-era Autodiscover
`alternativeMailboxes` response when `with_delegate_discovery()` is set
(default off). `discover_shared_mailboxes` (`autodiscover.rs`) queries it for
the primary user's SMTP; `merge_shared_mailboxes` combines the result with
any `with_shared_mailbox` entries additively, empty-dropping and
exact-string-deduping across the whole merged set (config first, discovered
appended). An HTTP 200 whose body is malformed or truncated XML, or not an
`Autodiscover` document at all, is the provider's parse failure
(`GraphError::Json` -> `Protocol(ParseFailed)`), never an empty or partial
mailbox list; both Autodiscover parsers (`parse_alternative_mailboxes`,
`parse_user_settings_response`) require one complete document with the
expected root. The same holds for an in-body POX `<Error>`: it fails
`discover_shared_mailboxes`, classified by its code, instead of reading as a
user with no delegates, and POX `redirectAddr` / `redirectUrl` answers are
followed under the same loop detection and hop cap as the SOAP lookups (see the
Autodiscover paragraphs under "Which URLs may carry the bearer"). Discovery at
`open` stays best-effort and non-fatal: that failure, or a request failure,
degrades to the config-supplied mailboxes
rather than failing `open`, and the skipped pass is recorded on
`OpenedAccount::skipped_scopes` with its classified error so the
degradation is reportable, not just logged. The EWS twin `ews_shared_scope_error` applies the same
`ScopeRevoked` -> `DisableScope` isolation to public-folder scopes.

## Public-folder discovery (Autodiscover)

Opt-in via `with_public_folders(scope)`. After the primary/shared mailboxes,
`discover_cursor_scopes_inner` calls
`public_folder::discover_public_folder_scopes`: resolve hierarchy routing via
`GetUserSettings`, browse recursively from `find_folder("publicfoldersroot")`
with hierarchy headers (`child_folder_count > 0` re-enters the worklist; a
`visited` dedup set plus a browse-step cap bound the walk), read-gate via
`effective_rights.read`, and per folder resolve the content mailbox
(`get_folder` PR_REPLICA_LIST GUID -> `construct_replica_smtp` ->
`discover_content_mailbox`).

Neither Autodiscover leg may drop a folder. Both degrade instead, because
both depend on optional Exchange machinery that a tenant (or a harness) may
simply not serve, and dropping meant an EMPTY `routing_map`: zero public
containers, zero pinned scopes, and nothing but a support-only warning:

- No `PublicFolderInformation` (the setting is absent, or the lookup failed,
  a malformed answer included): `hierarchy_routing_fallback` anchors the
  browse on the account's own mailbox (a real identity - the anchor becomes
  the owner `PrincipalId` on every emitted item, so it must never be empty).
- No content-mailbox routing for a folder: `content_routing_or_hierarchy`
  seeds it with the hierarchy routing the browse already succeeded with.

Both helpers are pure and unit-pinned. A `find_folder` failure at the root is
still fatal to the leg (there is no hierarchy at all); a sub-folder browse
failure still skips that subtree.

`seed_and_scope` then splits discovery from sync. It ALWAYS seeds two maps -
the routing map (the content-mailbox routing the cursor payload carries) and
metadata (display name, `FolderClass`, parent, effective rights,
for the `containers_list` projection) - under one `PublicFolders` discovery
lock, and emits a `CursorScope::Folder`
only when the configured `PublicFolderScope` names a mail folder
(`IPF.Note` or a dot-separated subclass). Non-mail folders remain in
hierarchy metadata with their `ContainerContentClass`.
`HierarchyOnly` emits none. Both maps are filled synchronously inside
`SyncEngine::attach`'s discovery call, which is what makes them populated by
the time `containers_list` runs; neither seeding may be deferred to a lazier
point. Rights stay advisory at discovery (the authoritative gate is the live
`ErrorAccessDenied`), but they are now also PROJECTED onto
`Container::rights` so a read-only public folder is distinguishable
downstream.

## Public-folder hydration (EWS `GetItem` / `GetAttachment`)

A public-folder item is a raw EWS `ItemId`; Graph REST has no route that can
address it. `public_folder.rs` therefore mints folder-qualified object ids
(`foreign::encode_public_item_id`, an RS-separated `"<folderId>\u{1e}<itemId>"`
distinct from the US-separated shared-mailbox form) in both the inventory
projection and the poll's `Added`/`Destroyed` emissions.

`get_stream` splits each chunk with `partition_ews_ids`: an encoded public
item goes to `fetch_ews_outcomes` (one `GetItem` per item,
because per-folder routing headers differ), everything else to the Graph
`/$batch`. Missing public-folder routing fails that item locally with
`ConcurrencyConflict` / `Retry(AfterStateRefresh)`, matching typed message
hydration. The encoded identity survives reopening even before discovery
restores routing. An Outlook user expects that temporary routing gap to leave
an item visible, rather than a REST 404 falsely declaring it deleted. The gap
is temporary only until discovery has had its chance: ruling (wave 2), once a
complete discovery pass (`GraphAccount::public_folder_discovery_complete`: the
whole hierarchy browsed, with no early exit, skipped subtree or step-cap
truncation) has run without restoring the folder, both message hydration
doors (`fetch_ews_outcomes` and `pim::hydrate`) report the item
`NotFound(Message)` with `Unsent` evidence
(`graph_error::unroutable_public_resource_error`, via
`GraphAccount::missing_public_route_error`), so it stops retrying and drops
out of view as an `ErrorItemNotFound` would. The flag starts false on every
open and is reset at the start of each pass. Public contact, calendar and
attachment reads, plus public-folder inventory, use the same completion gate.
Collection refusals keep their collection scope, and the kind agrees with
`ErrorScope::resource()`. Contacts use `NotFound(Contact)` with
`ContactCollection`, so a consumer routing on either the kind or the scope
reaches its contacts handling for a vanished address book. Inventory uses
`NotFound(Mailbox)` for the EWS folder under its cursor scope (the resource
vocabulary has no separate folder kind). Calendars use `NotFound(Calendar)`, and attachments retain their
parent's `NotFound(Message)`. Before completion they remain retryable conflicts.
An Outlook user expects a vanished collection to stop retrying after rediscovery,
just as a vanished message does. A resumed changes poll instead retains usable
routing in its saved cursor; it does not consult the discovery map and lets live
EWS errors decide whether the folder is gone. Both
arms land in one `Batch`, so the consumer still sees exactly one outcome per pulled id of a completed chunk; a chunk interrupted by a stream-ending envelope failure flushes its earned outcomes and leaves the rest unresolved (see "Envelope failures per partition"). `hydrated_from_ews_item` projects into the SAME
`HydratedObject` shape the REST arm returns: `Metadata` (the identical
inventory-entry projection) for the body-bearing projections, `FlagsOnly` for
`FlagsOnly` (version `Unavailable`: the caller-versioned flag door refuses
public items, so no token would be enforced), plus one blob handle per
attachment descriptor. Body-bearing
projections degrade to `Metadata` for the same reason the REST arm does -
`RawMime` means assembled RFC822, and `GetItem` returns a parsed HTML body.

An EWS `FlagsOnly` success is the item's whole modeled flag state, in the
vocabulary the REST mapper writes: `\seen` from `IsRead`, `\flagged` only for
`FlagStatus` `Flagged` (`Complete` is not flagged), one `category:` token per
category. `GetItem` asks every shape for `item:Flag` and `item:Categories`,
and explicitly asks for `message:IsRead` in the `FlagsOnly` shape, including
posts and cache misses. That shape uses `IdOnly` with mail flag properties and
`ItemClass`, independent of the recipient properties in the body shape.
The parsers record each flag
property as evidence (`ews::Observed`: absent, one valid value, or malformed -
unparseable text, a `Flag` without exactly one non-empty `FlagStatus`, or any
repeated occurrence) and never fail a response over it, because the
`FindItem` parser also serves the public contact and calendar pages and the
`GetItem` parser also serves body reads. Strictness lives at the projection
(`get::ews_complete_flags`), the EWS twin of the REST `FlagsOnly` rule: an
absent read bit is `Protocol(MissingField)` and an unusable one, an unknown
status or malformed categories `Protocol(ParseFailed)`, never "unread". The
EWS wire omits a property that has no value, so an absent `Flag` means not
flagged and absent `Categories` means none. The typed `Message` projection
shares the token projection (`get::ews_flag_tokens`) but stays lenient,
reading an unknown read bit as unread as the REST typed path does. The
inventory fingerprint hashes the raw evidence instead (`Complete` and
`NotFlagged` stay distinct statuses there), with unusable evidence hashed as
unknown. `GetItem` must answer exactly one completed item, a direct child of
the response's `Items`, with one direct `ItemId` equal to the requested
native id, or the read is malformed: both doors wrap the answer in the id the
caller asked for, so a read-back comparing ids could not catch a different
item otherwise, and omitted properties mean "unset" only on an item that
closed. The public flag judge covers read, flagged and category
replacement. Incremental categories and requests containing unmodeled
tokens are indeterminate, since bulk read-back cannot establish the entire
requested effect.

Every public-folder path, reads included, needs an EWS-enabled deployment.
Microsoft is retiring EWS in Exchange Online and has announced no Graph
replacement for generic public-folder item access; on-premises Exchange keeps
EWS.

Attachment bytes route through `open_blob`: the blob locator carries the
folder-qualified message id, so `GraphBlobKind::Ews` fetches via SOAP
`GetAttachment` (base64-inline, hence no range support) and
`GraphBlobKind::EwsItem` surfaces the `BlobNotByteStream` warning.

## Push: webhooks plus EWS streaming fallback

Push has two modes, selected on the factory and reflected in the
capability surface.

### Webhook mode (`PushConfig::Webhook`)

`push_subscribe(scopes)` rejects an EMPTY scope list as `Request(Malformed)`
before mode dispatch, so in both modes (a subscription covering nothing
registered a group teardown could never retire and kept the renewal lane
believing it had a registration; the engine already skips empty lists at its own reattach
boundary). It then groups by Graph
subscription resource, files any scope with no subscribable resource into the
failed lane, leases one server subscription (a ROW) per resource, and
best-effort deletes any rows it introduced if a later step fails, the outcome
ledger cannot be closed or the commit is refused (`dispose_introduced`).

Rows are owned by the factory, not by handles. Graph refuses a second
subscription with the same `resource` and `changeType` with 409 ("Subscription
Id <> already exists for the requested combination",
[Create subscription, duplicate subscription behavior](https://learn.microsoft.com/en-us/graph/api/subscription-post-subscriptions)),
and every create here uses the same `changeType`, so a resource can have one
row and every consumer must share it. Two consumers meet routinely: the engine's
reopen subscribes on the replacement account BEFORE it tears the old account's
handles down (so an aborted swap leaves the old account installed and
retryable), and two subscribes whose scopes share a resource meet on one
account (every calendar scope is `/events`). When rows belonged to handles,
both 409ed and a Graph account with live push could not reopen. Now
`GraphAccountFactory` holds one `WebhookStore` that every account it opens
shares (one factory per account is the contract: two factories for the same
credentials do not share rows). A row is `{server_id, generation, expiry,
terminated, leases}`; a handle holds a LEASE per row, `{account instance,
covered scopes, condemned}`. The rules:

- Subscribe, per resource: a healthy row with a live lease is ATTACHED to, no
  request sent. A terminated row is recovered first (PATCH; on 404/410 a fresh
  create replaces it), because a lease must not be handed coverage nobody
  renews. A row with no live lease (only condemned leases, or a failed
  rollback's debt) may or may not still exist on Graph, so it is DELETEd
  before a fresh create; creating beside it would 409. Every lease on it is
  condemned first, as a release does, so a withdrawn lease is never restored
  onto a row whose DELETE may have taken effect with its answer lost. That
  DELETE goes through the DELETE ledger (below): one already in flight is joined, and
  only if that joined attempt failed does the subscribe make one of its own;
  a failure of its own attempt fails the request as a prerequisite. No row:
  create. A multi-resource subscribe plans first: under its whole lock set it
  classifies every row in one store step, and if any must be DELETEd first
  (no live lease, or a DELETE already in flight on its id) it claims or joins
  those DELETEs, DROPS the set, awaits them, retakes the set and plans again,
  so an old inbox row's slow DELETE never holds its calendar row's lock.
  Nothing provisional exists yet, so dropping the set exposes nothing.
  Attempt ownership is carried by server id: an own failure ends the request,
  a joined failure earns one pass that claims its own, a second joined
  failure on the same id ends the request. After four passes whatever debt
  remains is deleted under the set (only under sustained churn by peers).
  The plan is then executed as pinned: a row planned attachable is attached
  even if its last holder withdraws meanwhile, since nothing can condemn it
  or start its DELETE while the set is held. A withdrawal pass re-acquiring a
  row likewise deletes debt with its one resource's lock dropped and then
  re-decides the resource, so a multi-resource subscribe waiting for that
  lock never waits out the DELETE with its earlier resources held. Every
  fresh server write of a subscribe or withdrawal pass (each create or
  PATCH, and a recovery's replacement create) is skipped when the token is
  already cancelled as the step starts; a write already started runs to its
  answer, and what it introduced is disposed of when the install is refused.
- Release (`push_unsubscribe`, `close()`, a withdrawal pass): a row another
  live lease holds only loses this lease. A row left with no other live holder
  has EVERY lease on it condemned under the row's lifecycle lock (one
  store-state lock decides and condemns, and scope-mask changes take the same
  lock, so a restoration lands wholly before or after it), and its DELETE is
  claimed in the DELETE ledger and run in its own task WITHOUT any lock
  (404/410 count as gone). A `push_unsubscribe` locks every resource the
  handle holds a lease on AND every resource any account keeps an intent for
  under it, re-checks that set in the same state-lock step that revokes the
  intent and plans, and retries if it grew, so a withdrawal pass re-acquiring
  a row for that handle cannot install a lease after the release. A withdrawal pass re-checks its handle's wanted scopes and
  revision under the same store lock, so a restoration that landed since its
  read keeps the row; its re-acquiring install (`set_live_scopes`) likewise
  re-checks the account's retirement, its revision and the handle's wanted
  scopes under the store lock and is refused if any moved. Every row is attempted and the first failure returned. The release is the
  effect the engine most often stops waiting for (a reattach's bounded
  teardown of the old handle); held across its DELETE, a lock would stall the
  replacement's RECREATE ask until Graph answered.
- The DELETE ledger, keyed by server id, is the one place a release-shaped
  DELETE is claimed: by a release, a withdrawal pass, close's walk, a
  subscribe's prerequisite DELETE, or a handle-only id. A caller meeting an id
  whose DELETE is in flight JOINS that attempt and gets its real verdict, so
  concurrent releases of one row send one DELETE, a close walk spends no
  budget on a redundant one, and nobody reports success for a DELETE that
  might still fail (a plain skip was refused for exactly that). The attempt
  settles its claim exactly once, also if its task panicked or was dropped
  before its first poll (as a failure). A success forgets the row only if it
  still names the deleted id (a replacement installed meanwhile stays). A
  failure clears the claim and leaves the debt where it lives: a row's
  condemned leases, or, for a handle-only id no row holds, a bare entry that
  any later release of that id or any close of the factory's accounts
  retries. A subscribe or withdrawal pass that leaves without committing
  disposes of every server id it introduced (a create, or a recovery's
  replacement create) through the ledger too: re-decided under the row's
  lock, the row stays if a live lease holds it (a recovered row's other
  holders), otherwise it is condemned and its DELETE claimed, all tickets
  planned before any is awaited and the locks dropped first. A renewal
  recreate whose holders all left while its create was in flight goes
  through the ledger the same way (`WebhookStore::commit_recreate`): in one
  store step under the row's lock it records the replacement id on the row,
  condemns every lease and claims the DELETE, and the step starts the
  attempt after dropping the lock. A scope restoration (which needs no
  lifecycle lock) therefore lands either before the decision, and gets the
  replacement with its gap, or after it, and reacquires coverage as after
  any ledger DELETE; it never revives a lease onto an id whose DELETE is on
  the wire. A failed attempt leaves an all-condemned row, so the debt
  sweeper below takes it.
- An open account sweeps cleanup debt on its own timer
  (`webhook::ensure_debt_sweeper`), so a failed rollback, disposal or release
  DELETE does not wait for the next subscribe of that resource or the next
  close: an enterprise user who turns push off for a folder expects the
  server side to stop while the client stays open, and Graph otherwise keeps
  POSTing that subscription to the receiver until its own expiry. Every push
  entry point (subscribe, withdrawal pass, release, a renewal recreate's
  undo) starts the account's one
  sweeper, while the account is open, before it can leave debt; it scans before it first waits, so debt
  left earlier or by a sibling account is seen. It wakes on the store's debt
  signal, which `settle_delete` publishes whenever an owned claim settles as a
  failure, so no producer can leave debt unannounced. It sweeps only pure
  debt: a row whose leases are all condemned or that has none, with no DELETE
  in flight (re-decided under the row's lock, which a provisional row's
  creator holds until it installs or disposes), and unclaimed bare ids. A
  non-condemned lease, live or withdrawn, is its holder's pass's to settle,
  and one of a dropped, unclosed account is left to close's walk. Passes are
  paced factory-wide, one interval (`RENEWAL_CHECK_INTERVAL`) after the debt
  is first waited on and one in flight at a time, so sibling accounts do not
  each retry the same id. The sweeper holds no strong reference to the
  account: it ends on the shutdown token, which close cancels before its
  join, or when the account is dropped.
- A lease is live only while it is not condemned AND its account is still
  alive (the store holds accounts weakly), and while it covers at least one
  scope that the account has not withdrawn. The last live holder's release
  deletes the row.
- Withdrawal masks the scope immediately for this incarnation. An account-owned
  pass, one resource lock at a time, removes it from the live lease and deletes the current server
  subscription if no other live lease covers the row. A failed DELETE remains
  condemned cleanup debt and retries outside the renewal pass. A restoring
  pass whose install is refused (superseded or retired) disposes of the row
  it created; a failed DELETE there is debt the account's sweeper retries
  (above), since the pass's own retry walks intents that no longer name the
  row. Restoration
  reuses the original handle's accepted intent, attaches to a live row or
  acquires a new one, and queues a gap when it reinstates the lease coverage.
  Unsubscribe
  clears that intent. Outlook users expect a disabled folder to stop burdening
  push for their other folders.
- Every row-lifecycle network effect - a subscribe's whole multi-resource
  transaction, a release, a renewal step, a recreate - runs in a task the
  account owns. All but the release hold the lifecycle locks of the resources
  they touch through their local commit; the release condemns under them and
  DELETEs outside them, and a subscribe's or withdrawal pass's prerequisite
  DELETE and a disposal's DELETEs likewise run with the locks dropped, the
  step re-planned after (above). Locks are per resource, taken as a whole set
  in sorted order, and nothing holding a set acquires another, so a slow
  create, PATCH or recreate for one resource no longer stalls row work on a
  resource outside its own transaction's set (a multi-resource subscribe
  still holds all of its resources while one of its creates or PATCHes is
  slow, but never across a prerequisite DELETE short of the four-pass
  fallback; the one factory-wide exchange this replaced stalled every
  resource). A dropped caller cannot leave a server effect unrecorded, and two
  effects on one live row never interleave.
- Generations come from one store-wide counter that never resets, so an event
  queued against `(resource, generation)` can never match a later incarnation.

The one exception to whole-request failure is a create refused as
`Authorization(PermissionDenied)` (a token that lists calendars with
Calendars.ReadBasic but lacks the Calendars.Read an `/events` subscription
needs): that group's scopes go to the failed lane, scope-correlated, and the
other groups' subscriptions stand, because an Outlook user missing calendar
consent still expects live mail. Only a permission refusal is laned: it stays
true until consent changes, while a transient failure filed per lane would
drop those scopes from the engine's accepted push set with nothing to retry
them. Only the POST's refusal is laned: a failed prerequisite (the DELETE of an
unowned row, the recovery PATCH of a terminated one) is always whole-request,
since it does not show a standing refusal to subscribe. A 409 is not laned
either: rows are shared, so a 409 now means a row this store does not know
(left by a previous process, or by a second factory), and whole-request
failure keeps the caller's earlier coverage installed. When every group is
refused, the arm returns no handle and the request is the handle-less `Ok`
with every scope on the failed lane. Closing the ledger (`finalize_push_outcomes`) is the
webhook arm's own step, taken after the last row step and BEFORE any lease is
committed or visible to a renewal session. It used to run in the dispatcher
after the arm returned, so a `finalize` failure returned `Err` - no handle -
over subscriptions the renewer kept renewing and no caller could name to
unsubscribe. Now that failure path has leased nothing and only rolls back
the rows it created; a DELETE that fails there leaves the row in the store
with no lease, as cleanup debt the account's debt sweeper retries on its
timer and the next subscribe for that resource retries before creating. The EWS arm closes its ledger
the same way before it installs scopes or bumps the topology; it creates
nothing server-side beforehand, so there is nothing to undo.
Each arm also BUILDS its `PushSubscription` answer before it commits or
registers (the webhook arm rolls back its creates if that fails), and the
dispatcher returns it unchanged; a handle-less answer is the per-scope
refusal it is. The handle's random token is
minted BEFORE the first create: `new_handle_token` is fallible (a failed host
entropy source is `Internal(RuntimeFailure)`, never retried), and a failure
there has written nothing. Minted afterwards, the same failure would return an
error over live server-side subscriptions with no handle any teardown could
name them by, orphaning them until they expire. The handle itself is assembled
after the row steps because it embeds the rows' ids (next paragraph); an
attached row contributes its existing id. The commit records one lease per row
and bumps the account's topology. A condemned lease (its release failed) is
never renewed for, never attributed and never keeps a row alive; once an
account holds no healthy row its renewal session parks on its topology instead
of running passes.

Handles are self-describing so a teardown retried on a newer account instance
still works. The engine keeps a handle whose teardown failed and retries
`push_unsubscribe` on whatever instance is current. Within one factory the
shared store still knows the handle's leases, wherever they were taken; a
handle from a previous process is unknown to it. A webhook handle is the
opaque string `graph2:<hex token>:<hex account>:<id>,<id>,...` carrying the
Graph subscription ids (server-global per tenant; the account's credentials can
delete them) and the hex-encoded engine `AccountId` that minted it. An orphan
whose account does not match this instance's is left alone, so a handle from
another account in the same tenant cannot delete that account's subscriptions;
the engine reopens an account under the same `AccountId`, so a genuine orphan
always matches. The unbound `graph1:<hex token>:<id>,...` shape, minted before
the binding (or when no `AccountNet` is attached), still decodes and tears
down, carrying no binding to check. An EWS handle is `ews1:<hex token>` and
carries nothing: the
streaming subscription belongs to a push session and the account's release
ledger, not to the handle, so an unknown EWS handle is correctly a no-op. `push_unsubscribe` routes by the
decoded handle, not the instance's push mode (a reopen may switch modes), and
falls back to the mode for a handle of neither shape. A handle that holds a
lease in the store takes the release path above, which reaches the row's
CURRENT id, including one a renewal recreated after the handle was minted. A
handle holding no lease (from a previous process, or already released) DELETEs
the ids decoded from it, skipping any id a row in the store still holds, so a
repeated release, or a stale or forged handle, cannot tear down a row another
lease renews (404/410 count as gone); it attempts every id even after a failure
and returns the first failure so the engine keeps the orphan.

A terminal renewal failure (auth lost, permission revoked and the like) does
not remove the row: it sets the row's `terminated` flag and bumps its
generation. A renewal pass skips a flagged row and an account holding only
flagged rows leaves its renewal session parked, but `push_unsubscribe` and
`close()` still DELETE it. Removing the row instead took the last subscription
out of `close()`'s reach and Graph kept delivering until expiry (ruled
2026-10-04). Decoding is all-or-nothing with an id allowlist (alphanumerics,
`-`, `_`), so a malformed handle deletes nothing and cannot inject path or
query text into the DELETE URL. Known limits: the store is process-local, like
the engine's own subscription registry, so a handle that outlives the process
reaches only the ids it was minted with, and a recreated subscription it does
not name lives until Graph expires it - and, since a row this store does not
know still occupies its resource, a subscribe for that resource answers 409
until then; and an unbound `graph1:` handle keeps the old reach, deleting its
ids on any account it is handed to.

The webhook receiver is not in this crate: consumers mount an HTTPS
endpoint at `PushEndpoint::webhook_url` and feed invalidations into the
engine `InvalidationSink`; `push_stream` maintains registrations and reports session progress and failures.

`GraphScope::subscription_resource` builds a mail scope's resource as
`{prefix}/mailFolders/{native}/messages`, but every calendar scope maps to
`{prefix}/events` and every contact scope to `{prefix}/contacts`. Graph's
[change-notification resource list](https://learn.microsoft.com/en-us/graph/api/resources/change-notifications-api-overview)
documents only those mailbox-wide resources for events (all calendars) and
personal contacts, and a create rejected for anything but permission rolls
back the whole subscribe group, mail included, so an undocumented
per-calendar path would risk mail push. Calendars another user shared into
the mailbox (`isSharedWithMe`) are not discovered at all: `/events` does not
notify for shared folders, so their scopes would be falsely push-covered. Because rows are keyed on the resource string, all calendar
scopes share one subscription, as do all contact scopes, across every
subscribe of the factory's accounts, and a recreate owes a gap to every
lease's scopes. A
notification on `/events` or `/contacts` is therefore evidence for every
calendar or contact scope that subscription covers: the consumer's receiver
should invalidate each of them (or send an unscoped hint), not try to map
the notification's resource text to one calendar. Over-coverage costs extra
changes polls; it never leaves a scope believed push-covered with nothing
arriving.

Subscription expiry is parsed with `jiff` and `parse_iso8601_to_unix` is
FALLIBLE. It drives the renewal tick, so an infallible parser that coerced an
unreadable value to the epoch reported it as long-expired and PATCHed it on
every tick indefinitely. `is_expiring_soon` still answers "renew" on a parse
failure - that is the safe direction, and one successful renewal replaces the
stored string with the expiry Graph actually granted in the PATCH response -
but it logs the bad value. There
is no hand-rolled civil-date arithmetic in the crate; `jiff` does it in both
`webhooks.rs` and `inventory.rs`.

`clientState` validation is available through
`GraphAccountFactory::with_push_endpoint_client_state(url, secret)`, which
sends the caller-owned account-wide secret on every resource's subscription
so the out-of-process receiver can compare it. There is no other webhook
constructor and no locally generated fallback: a `clientState` this crate mints
and discards is a secret nobody holds, which left the receiver with nothing to
check while the field made the subscription look validated.

#### Renewal sessions

Webhook mode exposes one Registration lane when an endpoint is configured.
Subscribe leases rows and bumps the account's topology; it spawns no
worker. Sessions claim the lane lease, mark topology seen before reading
events and rows, deliver queued events, and park while the account holds no
healthy row. They scan due rows immediately, then every ten minutes after
fully successful passes, and also wake on a topology change. A session renews
only rows its own account holds a live lease on, inside thirty minutes of
expiry, after `PushGate::clear`.

During a reopen the old and the new account may both hold a row, so each
renewal step runs in an account-owned task under the row's lifecycle lock: it
re-reads the row (same id and generation, still held live by this account,
still due) and only then PATCHes, committing before it lets go. The second
account's step finds the fresh expiry and sends nothing, so no row is renewed
twice and no stale answer is applied. A session dropped mid-step only drops
the reply.

A non-terminal failure is reported as `UnitFailed`, attributed to the scope
when this account's live leases on the row cover exactly one. A terminal
failure flags the row, bumps its generation and queues the verdict to EVERY
account holding the row live; each session delivers it as `UnitFailed`
attributed to its own CURRENT live scopes, and drops it if the row has since
moved on (recovered or released). A session that delivers a queued verdict
ends `Incomplete` right after it, as if its own pass had found it, even when
that row was its account's only one. Terminal rows remain for release and close
but are never renewed again. Any non-terminal failure or still-terminated row
ends the pass `Incomplete`; only a fully healthy pass yields `Healthy`.
The engine owns recovery, ten-minute failure pacing and retained lane health.
A registration established at session start never clears a prior Down state.

Gone rows (404/410) are recreated inside the same step. Admission is "the row
still has a live lease", of any account, never the initiating account's
shutdown: a recreate begun by the old account of a reopen that then closes
still installs for the replacement, and one whose holders all left records
what it created as condemned debt and deletes it through the DELETE ledger,
with the row's lock dropped. An install, like a subscribe's recovery of a terminated row,
queues a gap for every live lease's scopes to that lease's account, because
Graph does not replay the missing window. Sessions pop and yield one event at a
time, before scans and after each pass, so a dropped session loses no
obligation. Scope attribution and classification use the failure that actually
blocked renewal or recreation. Create and renew default to the request cap in
`webhooks.rs`, which follows the [Microsoft Graph lifetime limit for basic Outlook
notifications](https://learn.microsoft.com/en-us/graph/api/resources/subscription?view=graph-rest-1.0#subscription-lifetime).
The provider response supplies the actual subscription expiry.
Renewal and deletion encode opaque subscription ids as single URL path components.

#### Cancellation safety of the webhook `push_subscribe`

`subscribe_graph` does its synchronous work inline (endpoint check, resource
grouping, handle mint, the closed-account refusal) and then hands the row
steps, the rollback, the ledger close and the lease commit to a task spawned on
the runtime (`run_subscribe` / `create_and_register`); the caller's future only
awaits it. The task holds the lifecycle locks of every resource it names from
its plan through its commit (dropping them only around phase A's
prerequisite DELETEs and before awaiting a disposal's DELETEs) and releases
them BEFORE waiting for the caller's ack,
so an abandoned caller cannot hold up other row work on those resources. Dropping the caller therefore cannot skip
a rollback DELETE, unwind the loop over live creates, or die between the lease
commit and the return. Nothing is spawned or written before the first poll, so
a future dropped before it has nothing to leak; the "guard" is the spawn, not an
object built inside the async body.

The result hand-off is two-phase: a successful `oneshot::send` is not receipt
(the value dies with a receiver that is dropped unpolled), so the waiter acks in
the same synchronous step that takes the result, and the task treats a failed
send or a missing ack as "no caller holds this handle" and releases it through
`unsubscribe_graph`. If a DELETE fails there the lease is condemned, so
`close()` retries it. On the normal path the ack disarms the cleanup. The ack
wait yields to the shutdown token: a committed lease preceded the walk's
enumeration (a later commit is refused), so
the close walk owns it, and a waiter alive but never polled again must not
hold `close()`. The waiter in turn reads the token in the step that takes a
successful result with a handle: taken after the cancel, it is refused as
`AccountClosed` and not acked, since the walk releases those leases and the
handle would name rows that are gone. That read is the handoff's
linearization point; a result taken before the cancel is an ordinary success
that close then retires, like any handle outstanding at close. Errors and
handle-less results pass through.

`close()` interaction: `close_account` cancels the account shutdown token
before the retirement walk. A subscribe checks the token after taking its
locks and again before its commit, and refuses early; the authoritative fence
is the commit itself, which `commit_leases` refuses once the walk has retired
the instance, under the store lock the walk enumerates under. A subscribe
that commits first is released by the walk; one that commits after is
refused, disposes of the rows it introduced and returns an error. Release,
disposal and the renewal session's recreate never consult the token (a
subscribe's or withdrawal pass's own replacement create does, like every
fresh write of theirs). A
subscribe on an already closed account is refused before its first request,
and its task is admitted through the push registry, which refuses it once
close has sealed it.

Not made safe: a create whose response never arrived (timeout, reset) may have
succeeded on Graph, but the subscription id exists only in the unread response,
so there is nothing to DELETE by and it lives until Graph's own expiry.
Recovering it would mean listing `/subscriptions` and deleting by resource and
notification URL, which can also delete another process's identical
subscription. A process exit or runtime shutdown kills the task like any other.
The same holds for the renewal recreate below.

#### Cancellation safety of renewal effects

Every renewal step (renew, recreate install-or-undo, terminal flag) runs in an
account-owned task tracked in `push_tasks`, holding the row's lifecycle lock
through its commit; an undo's ledger DELETE is started, as its own tracked
task, after the lock is dropped and before the step answers. A dropped session cannot cancel the task or erase a committed gap or
verdict. Close awaits tracked tasks under one bounded join and, if the bound
expires, stops waiting without aborting the effects. The registry holds
shared wrappers over the handles and a join clones them rather than taking
them, so concurrent closes wait on the same tasks (each under its own bound)
and dropping one close future detaches nothing another is waiting on. A join
rescans until nothing tracked is unfinished, so a child tracked while it
waits (the release of a late EWS Subscribe answer) is waited for too; see
"`close()` certifies push cleanup" below.

### EWS streaming mode (`PushConfig::EwsStreaming`)

EWS mode exposes one Connection lane with 5s to 320s engine backoff and
quarter jitter. Subscribe translates REST IDs, commits scopes and bumps
`ews_topology` with no await after the commit. It creates no EWS subscription
and starts no worker. A session claims the lane lease and parks without scopes.
It subscribes to the deduplicated folder union, yields `Established`, and
long-polls GetStreamingEvents. Completed polls yield `Healthy`; notifications
map to the registered cursor scopes. Errors end `Failed` with their original
classification, parse/truncation losses end `Lost`, topology ends `Reconfigure`,
and stop ends `Stopped`. Every terminal item follows release of the known ID.
The engine handles handoff reconciliation at the next establishment.
Connection sessions do not consult the maintenance gate after setup.
Withdraw and restore synchronously update the incarnation's scope mask and
bump topology. The next session subscribes to the filtered folder union, and
notification routing uses the same filter while the current session winds down.
Original translated ids remain with their handles for restoration.

Each known subscription ID lives in `EwsLedger` with the transport that created
it. Release atomically claims Live or Orphaned into Releasing with one shared
completion and a claim identity, so only that attempt settles the entry. A
claim whose task panicked or was dropped unpolled fires its completion
without touching the ledger (the spawn that drops it runs under the ledger
lock), and the next release treats that stale `Releasing` entry as
`Orphaned`. Concurrent
close/session release waits on that same completion;
Success, an explicit subscription ownership denial
(`ErrorSubscriptionAccessDenied`), or Exchange saying the subscription is gone
(`ErrorSubscriptionNotFound`, `ErrorSubscriptionUnsubscribed`, parsed to their
own `SoapFaultCode::ErrorSubscriptionNotFound`) retires the ID; either code
counts only as the Unsubscribe answer's one sound outcome (a single result
or a single Body fault in a complete document), never read out of a mixed or
truncated answer. Retiring on not-found is a client policy: Microsoft
documents a wrong-backend not-found for streaming requests sent without
affinity, which this client keeps none of (affinity would mean replaying the
backend cookie Exchange returns; `X-AnchorMailbox` alone is not it).
Misjudged, a subscription lives to its own idle timeout; retried forever, a
gone id costs the mailbox's EWS budget on every later Subscribe and close.
`ErrorInvalidSubscription` is not retired (Exchange also answers it across a
server restart). Any other failure keeps the ID `Orphaned`, retired ledger or
not: the mailbox slot is still held, and an Outlook user expects the next
close to try again rather than the id to be forgotten while Exchange keeps it.
Nothing bounds the retries of an id that keeps failing some other way.
Failures log at warn.
Dropping a live session leaves its ID orphaned for the next Subscribe or close.
Subscribe is not raced against stop, so a response received after stop/close is
recorded and released. A response that never arrives can leave an unknowable
server ID, which lapses server-side. Streaming Subscribe carries no watermark.

Close retires webhook rows, marks the EWS ledger retired, claims all known
releases and joins account-owned effects under one timeout. Timed-out task
handles are detached rather than aborted. No worker slot, broadcast channel,
terminal latch or provider reconnect loop remains.

`push_subscribe` refuses any `Folder` (public-folder) scope as
`Unsupported(PushSubscribe)` in both modes, per scope rather than per request:
one stale public folder in a mixed list used to disable push for every valid
sibling. The EWS arm narrows further via `ews_subscribable_folder_id`: only a
PRIMARY-mailbox `FolderType` scope is accepted, and a scope failing that
predicate likewise enters the failed lane alone. A non-folder scope contributes nothing to the Subscribe body's
`FolderIds` (an empty element EWS rejects outright), and a foreign folder is
addressable only with its mailbox's routing headers while Subscribe sends
`EwsHeaders::default()`, so its native id would resolve against the primary
namespace. Both are refused locally rather than turned into a remote failure
that reads as a provider fault. The predicate returns the scope's native
`restId` instead of a bool, so the check and the extraction are one step and
no later phase can re-derive the id differently. Session notifications route
through the retained translated registrations.

#### REST-to-EWS id translation

A Graph folder scope carries a `restId`; EWS speaks `ewsId`, and the two are
distinct opaque formats whose only supported conversion is
`translateExchangeIds`. `subscribe_ews` therefore translates once, at the
subscription boundary, and retains the pair: `EwsSubscriptionScope { scope,
ews_folder_id }` is what `EwsSubscriptionState` stores, what
`build_subscribe_request` puts in `<t:FolderId>`, and what `scopes_for_folder`
matches a notification's parent id against to route back to the original
`CursorScope`s without a second request. Nothing downstream re-derives an id.
The mapping is many-to-one in both directions, so two pure rules sit under
it. `dedupe_by_ews_folder` collapses the union onto one entry per
`ews_folder_id` before the Subscribe body is built: overlapping
`push_subscribe` calls, or two `FolderType` scopes over one container
(translation already returns them one `ewsId`), would otherwise repeat a
`<t:FolderId>`, and whether EWS accepts, ignores, or rejects that is not
determinable here. `unique_scopes_for_folder` routes a notification to EVERY
distinct scope registered against the folder, not one arbitrary match: each
scope owns its own delta cursor, so invalidating one of a pair leaves the
other stale. Equal scopes collapse, because every repeat costs the
reconciler another full `changes_stream` run over a cursor it is already
reconciling.
Before this, Subscribe shipped `restId`s EWS cannot parse, so the whole
opt-in `with_ews_streaming()` path terminated on an opaque
`SoapFaultCode::Unknown` rather than establishing.

Three rules govern the translation call, all pinned as pure functions
because the request itself has no in-process seam:

- **Deduplicate, then chunk** (`translation_input_chunks`). A `restId` is per
  folder, not per scope, so scopes sharing a folder ask once; Graph caps
  `inputIds` at 1,000 strings and rejects the whole request above it, so a
  large mailbox fans out over several POSTs instead of failing before EWS
  setup is attempted. First-seen order is preserved, so chunk boundaries are
  deterministic. A chunk boundary is an artifact of the request size, not a
  property of the folders, so one chunk's transport failure attributes to
  THAT chunk's scopes on the failed lane (`chunk_failures`, checked in
  `reconcile_translated_ews_scopes` before the omitted-answer arm, so a failed
  POST is never reported as a contract violation), and each POST's answers
  are kept only for the ids it carried. Those scopes are reported as
  operational faults, so the arm answers `Err` (the operational-fault rule
  above) rather than registering the other chunks' translations: an outage
  is not a refusal, and a partial `Ok` hid it from the reopen.
- **Per-id answers, per-id errors** (`reconcile_translated_ews_scopes`).
  Graph's `convertIdResult` reports failure PER id inside an otherwise
  successful 200: a converted id carries `targetId`, a refused one carries
  `errorDetails` and no target. `targetId` is therefore optional on the wire
  type - requiring it made one bad id fail deserialization of the whole
  response and surface as a terminal `Protocol(ParseFailed)` naming nothing.
  A refusal classifies `Request(Malformed)` -> `ClientBug` via
  `graph_error::id_translation_refused`, carrying `ErrorScope::Cursor(scope)`
  and Graph's verbatim code as a typed `WireCause::Graph`. It does not route
  through `response_to_account_error`: that needs a status, and a
  synthesized 400 on a cursor scope would classify `SyncState(CursorInvalid)`
  and send the engine to `RestartScope`, which cannot fix an id the server
  declines to convert. An omitted answer, or one with neither a target nor
  error details (an `errorDetails` whose code and message are absent or
  blank counts as none: it is no evidence of a refusal), is `Protocol(ContractViolation)` with
  the same scope, and an operational fault rather than a refusal. So is
  a contradictory answer: a target beside any `errorDetails` object, a
  target EWS cannot carry (empty, or holding whitespace or a control
  character; it is never trimmed), or several answers for one id that
  disagree. Agreeing duplicates (one target, or refusals with one code,
  else one message) count as one answer, since failing on harmless
  redundancy would cost what an omission costs. A blank `targetId` reads
  as absent. The push preflight recognizes Exchange's transient refusal codes
  through `SoapFaultCode`, including `ErrorInternalServerTransientError`.
  Graph's per-id codes are bare identifiers, and the preflight also recognizes
  `TooManyRequests`, `MailboxStoreUnavailable` and `ErrorTimeoutExpired`.
  A recognized transient refusal indicates an outage rather
  than a verdict: an operational fault classified as a retryable server
  failure, and for `ErrorServerBusy` / `TooManyRequests` a hintless
  throttle stamped with the mailbox budget that chunk's POST was metered
  against. The list is closed on purpose: a code read as transient fails
  the whole request and aborts a reopen's recreate ask each time it
  recurs (a restart's final attempt commits without that coverage
  instead, polled and owed to the next reopen), while a transient code read as a refusal only leaves that
  folder polling until the next push ask asks for it again. No
  arm degrades to sending the untranslated `restId`.
- **Idempotent despite the operation** (`GraphErrorContext::idempotent`). The
  call keeps `operation: PushSubscribe` - that is what the caller asked for -
  but overrides the derived idempotency. `PushSubscribe` is non-idempotent,
  so an in-flight transport drop would derive
  `Reconcile(TransportDropAfterSend)`; this read-only POST runs before any
  handle, local state, or EWS subscription exists, so there is no target to
  probe and a plain `Retry(SameRequest)` is correct. The override rides on
  `GraphErrorContext` and is applied in `finish` for builder-constructed
  errors; the `bifrost-net` transport arm re-applies it through
  `AccountError::into_builder`, since `NetErrorContext` has no override
  channel and the builder-only override does not survive that round trip.

Notification routing is an exact `ews_folder_id` byte match against the ids
this crate itself received from Graph, so a miss no longer means "the
formats may disagree". A miss still degrades to `HintPayload::Unknown`
(account-wide re-check) rather than dropping the notification.

## Mutation pipeline

`bulk_set_flags`, `bulk_move`, `bulk_destroy` share
`bulk_mutation_stream`: chunk to `batching_policy.max_items` (20), then
`submit_batch` (1) reads the batch's own ids out of the etag cache (a
per-id lookup that marks them hot, not a clone of the whole map) and
refreshes missing `SetFlags`/`Move` etags via
`GET /messages/{id}?$select=id` (`Destroy` needs none), (2) builds one `BatchRequestItem` per id - `PATCH` /
`POST .../move` / `POST .../permanentDelete` - attaching `If-Match: <entity-tag>` (mandatory
for `SetFlags`/`Move`, opportunistic for `Destroy`), (3) sends `/$batch`,
status driving `mutation_item_outcome`.

Step (2) can fail per id, and every such failure joins the chunk's outcome
list instead of aborting it: an id with no cached or refreshable etag, a
`Move` that does not resolve to a same-mailbox folder destination, and an id
whose shared mailbox is no longer configured. The last one only reaches
`request_for_mutation` on the `Destroy` path - `SetFlags` / `Move` are
filtered out one step earlier by the etag preflight, which already files
them per item - which is precisely why propagating it there was invisible
until a bulk destroy hit it. If step (2) leaves nothing routable, no
`/$batch` is sent and the chunk is answered entirely from those local
outcomes.

A failed `/$batch` envelope preserves those local outcomes and answers every
submitted id: an in-flight transport failure or an unreadable successful
response yields `Uncertain`; an unsent request or an acknowledged envelope
rejection yields `Failed`. The original classification and cause chain are
preserved with each message scope. Later chunks are still consumed, including
when the error is account-wide, so every target receives an outcome.

Destroy uses Graph's
[`permanentDelete` action](https://learn.microsoft.com/en-us/graph/api/message-permanentdelete?view=graph-rest-1.0),
never plain message `DELETE`, which moves mail to Deleted Items or recoverable storage. The permanent action
removes it from normal mailbox inventory but can retain it in Purges under
server retention policy. `delete_thread` uses the same action in its
already-in-Trash branch. That branch selects conversation members by their
`parentFolderId` and `changeKey` together, permanently deleting only those
whose folder exactly matches the resolved Trash id. It sends `If-Match` with
the etag from that same read, so a folder change before the batch rejects the
destroy. The caller's `current` container identifies the branch but is not
evidence that every conversation member is in Trash. Copies in Sent, Inbox, or
another folder survive. Threads deleted elsewhere still move to the owning
mailbox's Trash.

`bulk_set_flags` translates `FlagOp` to a PATCH body (`isRead`,
`flag.flagStatus`, sorted `categories`); `Set`
rewrites the `categories` array, `Add`/`Remove`/`Patch` touch named fields.

An op Graph cannot express is refused before the wire as
`Failed(Unsupported(UpdateFlags))`, never sent. `flag_op_is_unexpressible`
tests the BUILT BODY, not the token namespace: an incremental category op
(Graph's PATCH surface has no add/remove member operation for `categories`,
so the partial patch would drop the other tokens) and an op naming only flags
Graph does not model at all (`\answered`, `\draft`, arbitrary keywords) both
produce `{}`. Graph answers 200 to an empty PATCH, so filing it would tell the
caller a flag change landed that never reached the wire.

A mixed op keeping an expressible half is sent, and `Set` is full-replace so
it always writes all three owned fields, even when it names only unmodeled
tokens. The PATCH carries only the projection, so when the op names any
token Graph does not model (no `graph_flag_field` alias, no category token;
`unsupported_flag_tokens`), each acknowledged id is
reported `Downgraded { FlagsPartiallyApplied { unsupported } }` with those
tokens sorted, never `Applied`, and the chunk's events open with one
`StrategyDowngraded` warning, emitted before the chunk's first request. 412, failed and uncertain outcomes are
unchanged, and the etag cache still consumes the acknowledged response. This
matches Gmail's partial-flag lane.

Unversioned `bulk_set_flags` and `bulk_destroy` partition public ids
before Graph's etag lookup and submit them through the source folder's EWS
routing headers. REST siblings still use `/$batch`. Each EWS request
addresses one native item id and uses `ReplayPolicy::Never`. Outlook users
expect an ambiguous write to be read back before any reassertion and expect
a denied edit to leave readable public mail visible.

The flag writer shares REST's projection of read, flagged and absolute
categories. `UpdateItem` uses `SaveOnly` with read receipts suppressed.
Empty category replacement clears the property, mixed supported and
unmodeled flags report `FlagsPartiallyApplied`, and incremental categories
are refused before I/O. `DeleteItem` uses `HardDelete` only from the bulk
destroy door. Both requests omit the ChangeKey. `UpdateItem` explicitly
selects `AlwaysOverwrite`. A server that requires a key returns a per-item
unsupported failure with acknowledged evidence. The versioned flag door
refuses public ids before preflight, and stays closed until it is shown that
`NeverOverwrite` with the caller's `ChangeKey` enforces the guard for these
fields, per-user read state included. Live Exchange acceptance of the
public-folder field updates, of the keyless `AlwaysOverwrite` request, and of
the complete-scan flag observations is unverified; the hermetic transport
transcripts pin the request shape and the explicit key-required refusal only.

The EWS flag and destroy verdict requires one response message for the
submitted operation, a consistent class and response code, and a matching
native id when the server returns one. A correlated `ErrorItemNotFound` on
an update or delete is an acknowledged failure with unknown cause. Exchange
can return it for denied access as well as a missing item. Outlook users
expect still-readable mail to stay visible when they cannot edit or delete
it. An explicit refusal fails the item and leaves folder routing intact. Missing,
contradictory or unreadable verdicts carry non-replayable `PartialResponse`
evidence for target read-back. Missing source routing fails locally. In
particular the synthetic, unsent message `NotFound` after discovery cannot
establish that an uncertain destroy landed.

Unversioned bulk moves with a tagged public mail folder on either side use one
EWS `MoveItem` per source item with `ReturnNewItemIds` enabled and replay
disabled. This covers public to public, Graph mailbox (primary or a configured
shared mailbox) to public, and public to Graph mailbox, because filing mail
between the Inbox and a public folder is how Outlook users use public folders,
and Exchange documents MoveItem in both directions. Every request rides the
content route of its public side, the pair Microsoft requires for public
content operations: the source folder's for a public source, the destination
folder's for a mailbox source. A public destination needs discovery metadata
identifying a mail container. A mailbox destination first passes the REST
folder proof below, then its concrete id is translated restId to ewsId through
its own mailbox's `translateExchangeIds`; a mailbox source message is
translated the same way, grouped per owner. A translation that is refused,
omitted or fails fails that item unsent (a destination failure fails every
public source of the chunk, destination-scoped) and nothing is moved for it.
Each translated id needs exactly one answer that converts or refuses. Moves
and push share the per-answer rules: a blank target counts as absent, a
nonblank target is kept verbatim and must contain no whitespace or control
characters, and a refusal needs a nonblank error code or message. Any
duplicate answer for a move is a contract violation, since the item or
destination must be unambiguous. A repeated input is converted once. A destination route lost between admission and a
mailbox source's MoveItem fails that item as unsent stale state scoped to the
destination, never as a missing source message.
Cross-store routing has no live verification on Exchange, and neither does
whether a shared-mailbox key accepted for REST mail is also accepted by
`/users/{key}/translateExchangeIds` (a refusal there is an unsent item
failure). Whether source routing headers suffice across public content
mailboxes is likewise unverified.

An acknowledged move reports `MutationSuccess::Moved` under the original
batch key. A replacement is the returned EWS id qualified with a public
destination, or in a mailbox destination converted to its REST id locally and
owner-qualified. The conversion is Microsoft's client-side one (Office.js
`convertToRestId`): the same bytes in the base64url-like alphabet, `/` to `-`
and `+` to `_`, case, length and `=` padding kept; Graph's default `restId`
format is that format. It is applied only to strict standard base64 (canonical
padding, zero unused bits). It replaces a post-move `translateExchangeIds`
call, which put a network await between the acknowledgment and the outcome's
release. A missing or unusable returned id leaves `replacement: None`: the
acknowledgment never depends on the optional correlation. A missing or contradictory verdict remains uncertain
because the source id cannot identify the resulting item. Move
`ErrorItemNotFound` alone fails the item because it does not independently
establish source absence. Outlook users expect an unavailable destination to
leave the source in view. A mailbox source moved over EWS drops its cached
REST validator.

A move with a caller version that has a public folder on either side is
refused unsent: EWS `MoveItem` has no equivalent of the REST `If-Match`
precondition, and the caller's guard must not be silently dropped.
Typed PIM moves use the same EWS planner and carry no caller version.
Tagged public destinations take the EWS admission path before REST. An unrouted tagged destination fails locally with
an unsent conflict. Known bare public destinations retain the legacy refusal.
A REST move requires positive proof of the destination folder.
`admit_move_destination` GETs `mailFolders/{native}?$select=id` on the
destination's owning mailbox, once per bulk chunk with REST sources and once
per typed call (before thread expansion), and the
move names the concrete id that lookup returned, so well-known names resolve
to the folder observed. A bare id cannot say whether it is a primary folder or
a legacy pre-tagging public EWS folder held by a queued move, and discovery
cannot prove it is not public; Graph has no public-folder surface, so a
legacy public id fails this lookup. That failure (or any other) fails every
target before the move is dispatched, with the destination as error scope and
the lookup marked repeatable, never `Skipped`: an Outlook user moving to an
unavailable folder expects the move to fail and the message to stay put, not
to see it reported vanished because the move's item-not-found was read as
subject absence. A cross-mailbox message target is still refused from its
identity before the lookup. `delete_thread` moves to the server-resolved
Trash and skips the lookup.
Public `ContainerRights` continue to project EWS `EffectiveRights`.
`bulk_move` requires `MembershipScope::Folder` (else fatal pre-request).
No idempotency key reaches the account or the wire (`MutationReplaySafety::None`).

### The mutation lane's terminus is the end of the stream

Every mutation batch is tagged `PageBoundary::Page`, the last one included,
and the stream closes with `Done(None)`. This is deliberate and NOT the same
gap the hydration lane had, where a stream that fired chunks tagged only
`Page` never told the engine where it terminated. `bifrost-sync`'s mutation
consumer loops on `stream.next()` and matches only `Batch` and `Terminated`;
it never reads `page_boundary` on this lane, and treats the stream ending as
the terminus. A mutation batch also carries `checkpoint: None` by
construction and advances no cursor, so there is nothing for a `Final` tag to
close - and producing one would mean buffering a chunk just to discover it is
last, buying the consumer nothing. Pinned by
`mutation_batches_are_paged_and_the_stream_end_is_the_terminus`.

### A chunk releases each outcome as soon as it is decided

A chunk is not one `Batch`. `chunk_events` holds no decided outcome across a
network await: the pending outcomes go out as a `Batch` before every request
the chunk makes and at its end. A released batch has reached the consumer
before the next request starts, so a drop - whether mid-request or right after
taking a batch - never takes a decided verdict with it. An enterprise user whose sync is cancelled
mid-chunk expects the changes the server already committed to be reported
committed, not unconfirmed. Concretely:

- failures from mailbox-to-EWS id translation are released per owning
  mailbox before another mailbox's translation starts;
- each EWS write (public flags, destroy, every public-side move) is released
  alone right after its acknowledgment, and local refusals ahead of it go out
  before it starts;
- each etag preflight `GET`'s failure or `Skipped` goes out before the next
  `GET`, and everything pending goes out before the `/$batch`;
- a decoded `/$batch` envelope releases every final answer and every omitted
  leg (`Uncertain`) in one batch before any source-absence probe of an
  ambiguous move `404`, and each probe's verdict goes out before the next
  probe. Two releases with nothing between them would still be two drop
  points, so the envelope is not split further.

The etag cache's consequence of a response is recorded before its verdict is
released, and taking the cache never suspends: `etag_index` is a synchronous
lock (`EtagLock`), because an awaited lock between an acknowledgment and its
release was itself a drop point. No guard is held across an await; the guard
is not `Send`, so a `Send` future cannot hold one.

The `StrategyDowngraded` warning of a partially expressible flag op opens the
chunk, before any request, and its text claims nothing landed; the
`FlagsPartiallyApplied` rewrite is applied to each released batch. Each
release takes the chunk's byte tally, so the batches sum to the chunk's
traffic.

Closing Graph stops its registered bulk submissions synchronously. Each
submission stops pulling input when its handle trips. A partial chunk
released by `ready_chunks` on stop reports each pulled target as
`StoppedBeforeDispatch`. The REST and EWS dispatch guards check admission
after transport capacity, credentials and holds are ready, including on
retries. Destination reads, ID translation, ETag preflights, individual EWS
writes, each REST partition and move source-absence probes all use this
fence. A request still waiting for its first admission wakes on stop. Each
in-flight write retains its verdict or transmission evidence. If an ambiguous
move 404 cannot be probed after stop, Graph reports the original refusal.
An Outlook user removing an account expects queued changes to remain unsent
and already acknowledged changes to retain their outcomes.

An EWS move landing in a Graph mailbox keeps its acknowledgment and
destination correlation together. Graph converts the returned EWS id to the
REST id locally before publishing the verdict.

## PIM primitives

Mail mutation primitives live in `pim/messages.rs`. Graph conversations
fan out via `/messages?$filter=conversationId eq ...`. A thread handle built
from a qualified public message id names a singleton for the typed read,
category and move setters.

`add_to_container` and `move_thread` use Graph's message move or EWS
`MoveItem`, according to the source and destination namespaces.
`remove_from_container` is unsupported. `set_is_read` patches `isRead` in
Graph or uses the EWS read field. The reserved `$flagged` and starred aliases
use the provider's flag field. The two public flag setters send absolute
field updates without a ChangeKey and suppress read receipts.

A named public category edit gets `item:Categories` and a fresh ChangeKey
from the correlated EWS `GetItem` result, edits the set, and submits
`UpdateItem` with `NeverOverwrite` and that key. An Outlook user expects
other categories to survive the edit, so missing validators and malformed
observations fail before the update, and stale guards return a conflict.
Exchange can use `ErrorItemNotFound` to mask denied reads. This response
fails the preflight with an acknowledged, message-scoped protocol error.
Outlook users need a visible failure when their categories could not be edited.
An omitted categories property represents an empty set. The final removal
clears the property. Ambiguous write verdicts require reconciliation.
The guarded category request and conflict handling are verified by
transcripts. Live Exchange behavior is unverified.

`set_extended_property` patches
`singleValueExtendedProperties` when `Some`, else `DELETE`s it (404-tolerant).
Graph PATCH and move requests use typed `If-Match` validators from the fetched
message. Public items refuse importance and extended-property writes. The property-clear DELETE is unconditional and settles an ordinary 404 as already clear (`AbsentMeans::AlreadyClear`), without claiming the message is gone; a 404 that classifies as denial, a claims challenge or an undecodable body fails.
Successful PIM batch writes evict the message's cached validator even when a
response contains an etag, so a subsequent bulk write refreshes its observation.
Property clears retain their parent message targets for this eviction and for
error correlation; a tolerated 404 also evicts conservatively.

`set_importance` patches the single-valued `importance` field in one
`If-Match`-conditioned PATCH (never clear-then-set); the read side maps it back
onto `Message.importance` (absent/unrecognized -> `Normal`).

Send / draft lifecycle is draft-backed so the trait returns an id: `POST
/messages` create, `POST /messages/{id}/send` send (`202` no-body; the Sent
Items id is rediscovered via sync/search), returning the draft id.
Inline attachments encode into `fileAttachment` JSON; standalone
`attachment_upload` is unsupported (over-limit -> `host_attachment` ->
OneDrive); `draft_update` patches mutable fields (no attachment replace, and a
non-empty `DraftEdit::remove_parts` is refused as `Unsupported` with
`RequestShape` before any request).
Graph identity ids are email addresses. Draft create and update use the selected
identity's address as From when the patch omits From. An explicit From or
explicit clear takes precedence. An Outlook user expects a sender selection to
persist when saving a draft.
Reply threading rides the same JSON doors: draft create, draft update and
`send_message` write In-Reply-To and References as the MAPI properties Exchange
renders into those headers (`String 0x1042` PidTagInReplyToId, `String 0x1039`
PidTagInternetReferences, per MS-OXCMAIL), because Graph refuses standard
headers in `internetMessageHeaders` and `createReply` needs a parent Graph id
the request does not carry. In-Reply-To goes out verbatim after rejecting blank
values and control characters. Graph validates each References entry with
`bifrost_types::message_id` before writing. An invalid entry returns
`InvalidArgument` for the `references` field. Each accepted id is written in
exactly one angle-bracket pair, joined by single spaces in caller order, so
bare ids survive header read-back and replies retain their threading.
A send's create carries both properties in the same POST as its lookup token, so a
resumed draft is already threaded. A `draft_update` clear PATCHes first, then
DELETEs the property; a 404 there is already clear only once a GET shows the
draft still exists. A DELETE failing after the PATCH carries a partial-commit
record listing each committed leg. An Outlook user replying
expects the answer to join the conversation for its recipients. The sender's
own Exchange `conversationId` for the reply is not joined to the parent by this
route.
Reading threading back splits on `isDraft`, which the hydration select carries.
A sent or received message reads In-Reply-To and References from
`internetMessageHeaders`, as it went over the wire. A draft has no rendered
headers, so `message_hydrate` and `thread_hydrate` read its two properties
instead, each by its own by-id GET with a single-id filtered
`$expand=singleValueExtendedProperties` (no etag is recorded from these reads).
On an answer whose `id` is the draft's, an omitted expansion reads as absence
(cleared, even if a header names a value); an answer for another message, a
malformed or ambiguous one, or a failed read fails
the hydration, because a reopened draft reporting no threading would be saved
back as a clear. An Outlook user reopening a reply draft expects it still to be
a reply. The inventory lane (delta and `$batch` metadata reads,
`inventory_entry_from_value`) still reads headers only.
Scheduled send PATCHes `PidTagDeferredSendTime` (`SystemTime 0x3FEF`, ISO-8601
UTC) onto the draft between create and send; the draft id is the
cancel/reschedule handle. Direct draft update, discard and send evict the
cached validator only after HTTP success; successful sends of newly created or
MIME-imported drafts do the same. Deferred-send stamping evicts immediately
after its successful PATCH, even if the later send fails. Rescheduling uses
that same stamping helper and returns the original handle on PATCH success.
Graph's PATCH response acknowledges a message property update. The original
send returns an empty 202, and the handle contains the pre-submit draft id.
Graph documents neither a queue-state precondition nor a queue update receipt
for this PATCH. An Outlook user needs queue-level confirmation before the new
time can be treated as confirmed. A successful cancellation DELETE evicts the
cached validator and returns `WithdrawalUnconfirmed`. The user sees the
acknowledged message operation without a claim that Exchange aborted delivery.

[Graph message update]: https://learn.microsoft.com/en-us/graph/api/message-update
[Graph message send]: https://learn.microsoft.com/en-us/graph/api/message-send

See [Graph message update] and [Graph message send] for the wire contracts.

The stamping helper resolves both the wire client and the cache key from the
mailbox owner: a shared draft evicts its owner-qualified message key, leaving a
primary message with the same native id untouched. Refused direct writes do
not evict the previous observation.

`SendRequest::send_as` (gated by `pim_methods.send_as`, which Graph advertises
only while the `MailboxRouter` shared-client map is non-empty, so an account with no shared mailbox
configured does not promise a path on which every request would fail; see
`reference/jmap.md` for the JMAP foreign-submission leg)
routes create/deferred-stamp/send through the shared mailbox's `MailboxRouter` shared clients
entry (keyed by `PrincipalId`); create and send take an explicit
`&GraphClient`, while deferred stamping takes the account and owner so it can
route the write and invalidate the matching cache entry together.
`apply_send_as` stamps `from`/`sender`: `As` forces both to
the mailbox; `OnBehalfOf` keeps `from` = mailbox (honoring an explicit
`from`), `sender` = `user_email` (omitted when `None`). An unconfigured
mailbox is `Request(Malformed)` carrying `RequestCause::InvalidArgument`
with `field: Some("send_as.mailbox")` - the capability is present, so the
mailbox is a bad argument rather than a missing feature. The rustdoc on
`SendRequest::send_as` is the governing statement of that split.

Search uses `/messages`, or a folder's `/mailFolders/{id}/messages` (see
below), with `$filter`/`$search`/`$top`. It walks the primary
mailbox first, then configured shared mailboxes in sorted routing-key
order. Its opaque cursor (`SearchCursor`, inside the versioned,
surface-tagged Graph page-cursor envelope) carries the current mailbox owner,
that mailbox's Graph `@odata.nextLink`, and the sorted shared-mailbox set the
cursor was minted against. The set is load-bearing, not decoration: the cursor is a position
in a WALK, so resuming it against a different set silently skips a mailbox
that now sorts before the position, or ends the walk early. A version
mismatch, a decode failure, or a set mismatch is therefore REJECTED as
`Request(Malformed)` (`ClientBug` -> `FixClientRequest`) and the caller
re-searches from page one; a search cursor holds no durable state, so a
reject costs one round trip and nothing else. There is deliberately no
compatibility arm for a bare Graph nextLink - unrecognized cursor bytes are
never re-issued as a URL. Cursor bytes are request input, so none of these
rejections is a `Protocol(...)` classification.
A shared mailbox the account has lost delegate access to must not end the
walk: the dead mailbox stays configured, so propagating its 403 as the
call's `Err` (terminal `NoPermission`) killed every retry and every
restarted search at the same position, account-wide, over one revoked
share - the exact escalation every other shared-mailbox door quarantines.
The walk instead skips that mailbox, continues into the next one in the
same call, and reports the skip as a `Page::skipped_scopes` entry
(`bifrost-types` vocabulary added for this: scope `Mailbox { id }` plus the
classified `AccountError`), so "no matches there" stays distinguishable
from "never searched there". The quarantine is exactly as narrow as
`graph_shared_scope_error`'s: only `Authorization(PermissionDenied)` on a
FOREIGN mailbox skips. A transient failure there still fails the call
(retrying the same cursor can succeed; a skip could not), and a
primary-mailbox 403 still fails terminal. The skip is a page report rather
than a `ScopeRevoked` -> `DisableScope` directive because a search walk has
no cursor scope for the engine to disable.
Message and thread ids from shared mailboxes are owner-qualified, while
primary ids remain bare; thread search dedups `conversationId` within each
page. A thread-search hit without a usable `conversationId` (null, which
Graph's CSDL permits though Exchange is not known to send it, a non-string,
an empty string, or a string with a reserved routing separator) appears in
`ThreadSearchPage::unplaced` once per page under the message ID.
The report contains a `Protocol(ContractViolation)` scoped to that message.
The page keeps its other threads, its continuation, `truncated` and its
skipped scopes. `failed_ids` cannot carry it (it is in the thread
namespace, which is exactly what is unknown), dropping it makes a match
read as no match, its message id is not a conversation, so every thread
door would address a conversation that does not exist, and failing the
page would let a server that keeps returning the hit block the rest of the
walk; an Outlook user expects the match visible as a lone message. A
message a page also placed through another row is not reported unplaced.
Typed message hydration uses the same conversation ID check, so opening a
lone match keeps it outside any conversation.

Both search methods, typed message hydration and thread member expansion
reject an empty native message ID or either reserved routing separator
with `Protocol(ContractViolation)`. Validation precedes owner qualification
so an Outlook user opens and edits mail in the mailbox that returned it.
A malformed member aborts the whole thread mutation before any write.

REST mail inventory, delta and metadata hydration apply the same native ID
check. A delta page with an unusable message ID publishes valid siblings.
Inventory and changes stop at the checkpoint barrier, including for malformed
tombstones. Metadata uses its unversioned flags fallback when it cannot
project the message ID. A valid message with an unusable conversation ID
stays visible without a thread.

A REST by-ID message observation must return the exact requested native ID
before Graph returns the body or caches its validator. A mismatch is
`Protocol(ContractViolation)` scoped to the requested message. This protects
the message an Outlook user opens and the version used to guard an edit.

Graph forbids `$search`+`$filter` together and
rejects `$filter` `contains()` on sender/recipient (400), so a request sends
one or the other, never both: any KQL-only leaf (`filter_requires_search`:
`From`, `To`, `Attachment(Name)`, `ProviderQuery`, at any depth including
under `Not`) routes the whole filter onto `$search`/KQL (`kql_filter`); other
searches keep the `$filter` path. A nonblank request-level `provider_query`
is the same raw KQL as a `ProviderQuery` leaf and is folded into the planned
filter as an AND-ed leaf (after folder planning), so it forces KQL exactly as
the leaf does and is `Request(Malformed)` when it fails the leaf's screen; a
blank one is no query, as on the other providers. Unlike Gmail's lone query it
cannot be sent as typed: the whole KQL always sits inside the quoted `$search`
value. A `Subject` or `Body` beside it therefore matches as KQL does, not as
OData `contains()`. Every operand is validated on the request as written
(`validate_search_request`), before folder planning or constant folding could
drop it or lift it into the URL: a blank `From`, `To`, `Subject`, `Body`,
`Attachment(Name)`, `Labeled` or `In` (judged on its native folder id, so an
owner-qualified id with a blank folder part counts) is `Request(Malformed)`,
since KQL `subject:""` and OData `contains(subject,'')` disagree and a sibling
leaf that moves the request onto KQL would change what it matches.
Folder restrictions are planned per mailbox (`plan_for_owner`) before either
path compiles. Folder identity is (owner, native id): against each walked
mailbox an `In` naming another mailbox's folder reduces to false and one
naming this mailbox's folder to its native id, then the tree is
boolean-simplified; a mailbox the reduction rules out entirely is never
requested, so a search scoped to a shared folder visits only that mailbox.
The first positive top-level `In` (after flattening nested `And`) becomes the
endpoint, `/mailFolders/{id}/messages`, on both paths, and exact repeats of it
are dropped; KQL has no folder property, but Graph searches a folder's own
message collection. Any other `In` stays in the filter: `parentFolderId eq`
the native id on the `$filter` path, `Request(Malformed)` on the KQL path. Two
different folder strings are not read as an empty intersection, because a
well-known name (`inbox`) and the native id of that folder name one folder.
The cursor also pins the search it answers (`query`: a private structural
rendering of the filter and the trimmed `provider_query`, not `limit`),
checked against the request before the walk moves: a `nextLink` carries its
endpoint and query, and a next-mailbox position builds its first page from
the resuming request, so a cursor resumed under another filter, folder or raw
query would answer the old search, or half of each, as the new one. A
mismatch is `invalid_page_cursor`; an enterprise user who changes a query
expects fresh results. The lifted folder is a function of the filter and the
owner, so this one check covers folder scope. The field is required, so a
cursor minted before it existed is refused.
Graph answers one `$search` with at most 1,000 results across its pages
(the documented ceiling), then stops offering a `nextLink`. The cursor counts
raw rows returned from the current mailbox (`returned`, reset per mailbox,
saturating; required, so a cursor minted before it existed is rejected rather
than resumed at zero). A `$search` mailbox that runs out of pages at the
ceiling marks that page `truncated: true`, even when `next_cursor` continues
into the next shared mailbox, since the cut part has no continuation: a
consumer ORs `truncated` across a walk's pages. Exactly 1,000 genuine matches
are indistinguishable and read as possibly incomplete, as Outlook's "there
may be more results" does. `$filter` searches have no such ceiling and
never set it. A `DateRange` is send time on both
paths (`sentDateTime` in OData, `sent` in KQL); KQL takes whole dates, so its
bounds round by Boolean polarity: outward where the range is asserted (after
floors, before ceils), inward beneath an odd number of `Not`s, so date
rounding never excludes an exact match. An unbounded range (no bound on
either side) is constant true and, like an empty `And` (true) or empty `Or`
(false), is folded with the folder constants before either compiler runs: a
true disjunct makes its `Or` true, a negated one rules the mailbox out. A
compiler never renders a fragment as nothing (one would vanish from an `Or`,
narrowing it, or become `NOT ()`), and refuses such a constant if one reaches
it. A bound outside the representable instant range is `Request(Malformed)`,
never clamped; the same holds for a deferred-send time (checked before the
draft is created) and vacation start/end. `Labeled` is
`categories/any(c:c eq ...)` on `$filter` and `category:"..."` on KQL; whether
the KQL form is exact membership is unverified (Graph's `$search` property
list does not name it) and awaits a live probe. `Attachment(Any)` is
`hasAttachments eq true` / KQL `hasattachment:true` (Graph's flag, which
excludes inline attachments); `Attachment(Name)` is KQL `attachment:`
(Exchange word matching; blank is `Request(Malformed)`);
`Attachment(MediaType)` is `Unsupported` (no property carries the type). A
`ProviderQuery` leaf is raw KQL, its double quotes escaped for the `$search`
wrapper, grouped, and `Request(Malformed)` when blank or when it fails the
shared `embeddable_raw_query` screen under `()`: parentheses nest outside
double quotes, quotes close, and no backslash appears, since the wrapper's
escaping is not modelled and a trailing backslash would swallow its closing
quote (a UNC path cannot be searched raw). Generated phrases (`kql_quoted`)
double a backslash and then escape a double quote; both rest on the same
backslash-escape assumption, which no live probe has confirmed. The cursor
binding carries a KQL rendering tag, bumped whenever an accepted request
renders differently, so a cursor minted under the old encoding is refused
rather than mixing two renderings across mailboxes.

Both `pim_methods.directory_search` (non-empty lookup) and
`pim_methods.directory_enumerate` (empty-query enumeration) are true.
Directory pages default to `truncated: false`; continuation remains in
`next_cursor`.

`directory_search` (organization directory / GAL, distinct from the personal
`/contacts` corpus `contact_search` scans) queries `/users` with a
`displayName,mail,otherMails,proxyAddresses,businessPhones,companyName,jobTitle,department`
`$select`,
`$top`, and (non-empty query) tenant-root `/users` `$search`, independent
of the client's `/me` or `/users/{mailbox}` routing prefix. The expression
ORs individually quoted `displayName:q`, `givenName:q`, `surname:q`,
`mail:q` and `userPrincipalName:q` clauses with uppercase `OR` outside
the quotes. Terms escape backslash before double quote; the entire expression
is percent-encoded, with ampersands double-encoded as `%2526` for the
[documented directory-search issue](https://learn.microsoft.com/en-us/graph/known-issues#search-for-directory-objects-fails-for-encoded-ampersand--character).
Matching is tokenized word-prefix matching on displayName in any token order,
and startswith semantics on the other fields: neither substring nor domain
search. See Microsoft's
[directory search contract](https://learn.microsoft.com/en-us/graph/search-query-parameter).
Search requests carry `ConsistencyLevel: eventual`, including nextLink and
resumed pages. Empty or whitespace-only queries enumerate without `$search`
or that header. Rows without `mail` are dropped.

Only the initial, non-resumed search request can fall back: HTTP 400 with
Graph error code `Request_UnsupportedQuery` retries once using the escaped
`startswith(displayName,'q') or startswith(mail,'q')` filter. The fallback
logs status and provider code, resets the walk, results and row offset, and
mints filter-mode cursors. Other 400s, local malformed requests, and failures
on search continuations propagate without restarting. Paged directory cursors
store explicit search/filter mode alongside page URL and consumed server-row
count; the mode is never inferred from query text or URL. Older cursors without
mode retain their original filter behavior.

`additional_emails` carries `otherMails` in server order, then the SMTP half
of `proxyAddresses` in server order. A Graph proxy address is `TYPE:value`
and the type prefix is load-bearing: `SMTP:` marks the mailbox's PRIMARY
address, `smtp:` a secondary alias, and every other type (`X500:`, `SIP:`,
`EUM:`, `SPO:`) is a directory or routing identifier that is NOT an email
address and never enters the field. Both SMTP casings are kept as addresses,
and the parse PRESERVES which one it saw (only an exactly upper-case `SMTP`
counts as primary), because the de-duplication below needs that distinction
and nothing downstream can recover it. An entry with no `:` carries no type,
so its kind is unknowable and it is dropped silently, as is an empty value
after the prefix.

De-duplication runs two comparisons, because the two source lists carry
different guarantees.

- UNIVERSAL, across `mail`, `otherMails` and `proxyAddresses` alike: the
  DOMAIN half is ASCII-lowercased and the local part is compared as spelled.
  RFC 5321 s2.4 requires local-part case to be preserved and leaves its
  interpretation to the destination host, and `otherMails` is a free-form
  list that can name an external system where the local part really is
  case-sensitive.
- PROXY-ONLY, between `proxyAddresses` entries: whole-address ASCII
  case-insensitive. Exchange refuses two proxy entries differing only by
  case, so a fold there can only collapse what the provider already calls
  one address. That guarantee is about Exchange's own proxy table and does
  not extend to `otherMails`. A proxy entry that is SUPPRESSED still enters
  this set, or "de-duplicate within proxies" silently becomes "de-duplicate
  within emitted proxies" and a case variant of an entry already covered by
  `otherMails` survives.

The tie-breaker behind the split: the two error directions are not
symmetric. Folding too aggressively DROPS an address this layer cannot
reconstruct, and the consumer never learns it existed; folding too little
emits a near-duplicate, which is visible and which a consumer can collapse
using knowledge this layer does not have. Where case-sensitivity is
genuinely uncertain, both are kept.

`mail` versus the PRIMARY (`SMTP:`) proxy entry gets its own explicit ASCII
case-insensitive comparison, since the universal rule alone would leave
`mail = Ada@example.test` and `SMTP:ada@example.test` standing as two
entries for one mailbox. Only an entry that actually matches under that
comparison is suppressed: Graph documents guest accounts whose `SMTP:` entry
is not `mail`, so dropping every primary on the assumption would lose a real
address. The exception is scoped to the proxy list and does not reach back
into `otherMails` - given `mail = Ada@example.test`,
`otherMails = [ada@example.test]` and `proxyAddresses = [SMTP:ada@example.test]`,
the `otherMails` entry is kept and the proxy entry suppressed.

Folding is ASCII-only, and Unicode/IDNA equivalence is explicitly outside
the promise: ASCII folding is correct for ASCII spellings (punycode A-labels
included), general Unicode case folding is not a substitute for IDNA
processing, and half-done normalisation would turn into address loss.
Unexpected non-ASCII spellings are preserved rather than folded.

The FIRST RETAINED spelling wins, after surrounding whitespace is trimmed -
the stored value is the trimmed one, not the byte-for-byte server spelling,
and only the comparison folds. **The literal `mail` string can never appear
in `additional_emails`**; a local-part case VARIANT of it, coming from
`otherMails`, legitimately can, because under the universal rule it may be a
different mailbox.

Consent caveat, unresolved: `otherMails`, `proxyAddresses`, `businessPhones`,
`companyName`, `jobTitle` and `department` sit outside the
fixed property set `User.ReadBasic.All` grants, so a tenant consented only to
ReadBasic may answer the whole `/users` query with a 403
(`Authorization_RequestDenied`) now that they are selected, where before it
succeeded. That maps to `NoPermission` on the existing path, which is honest
but is a REGRESSION in reach for those tenants: the fix, if it bites, is a
select-narrowing retry after the first 403 rather than dropping the fields.
Not built, because it needs a live tenant to confirm the 403 actually fires
for a `$select` overreach as opposed to being tolerated with the fields
omitted. Search cursors retain
the current page URL and consumed server-row count, so an over-delivered page
resumes within that page rather than dropping matches. A tenant lacking
`User.ReadBasic.All` / `User.Read.All` 403s -> `NoPermission` (an unauthorized
directory is an error, not an empty result).

Directory groups (`account/groups.rs`, Graph-only in the workspace):
`directory_groups_list` walks `{prefix}/memberOf/microsoft.graph.group`
filtered to `mailEnabled eq true`, classifying rows into
`DirectoryGroupKind` (`Unified` in `groupTypes` -> `Unified`, else
`securityEnabled` -> `MailEnabledSecurity`, else `DistributionList`);
mail-disabled groups are dropped. `directory_group_expand` walks
`/groups/{id}/transitiveMembers/microsoft.graph.user` (nested groups
flattened and cycle-checked server-side), projecting
`DirectoryGroupMember { email, display_name }` with `mail` preferred over
`userPrincipalName`, lowercased, memberless-of-both rows dropped. Membership remains mailbox-scoped;
group expansion is tenant-root regardless of mailbox routing. Both page via bare `@odata.nextLink` bytes and need
`GroupMember.Read.All`-class consent - a harder grant than the mail
scopes; an ungranted tenant 403s -> `NoPermission` at call time (the
capability flags state protocol support, not tenant consent).

Container CRUD maps to mail folders only. `containers_list` returns
native folder ids (`Provenance { Graph, Folder, native }`), refreshes the
folder tree, and maps well-known folders; user folders stay role-less. It then
appends two namespaced legs:

- Each `MailboxRouter` shared-client entry's folders, `namespace = Shared`,
  `owner = PrincipalId(mailbox)`, `native_id = encode_foreign(mailbox, folderId)`
  (byte-identical to the `CursorScope::FolderType` string discovery emits, so
  a container joins its sync scope by id), `owner_local_id` = the bare Graph
  folder id. The primary role map is deliberately NOT applied here - a shared
  mailbox's well-known folder ids are not the primary's. A per-mailbox listing
  failure degrades to a `SkippedScope` (naming the mailbox, carrying the
  classified error) plus the remaining containers.
- Each `routing_map` public folder, `namespace = Public`, no owner,
  `content_class` from the EWS `FolderClass`, `rights` from the EWS
  `EffectiveRights`. Purely local (reads the discovery-seeded maps, no EWS
  round-trip) and includes folders that are visible but NOT pinned for sync -
  the consumer has to see a folder before it can pin it.

The skips ride out on `ContainerList::skipped_scopes` (and are also
warn-logged), so a consumer can tell a degraded share from a deleted one.

Create/rename/move/delete call `mailFolders` for REST folders. Root moves
target `msgfolderroot`. Tagged public containers and parents are refused
locally by these operations.

Settings are narrow: `identities_list` returns the primary `me` profile as
the default identity (`identity_update` unsupported); vacation get/set maps
to `mailboxSettings.automaticRepliesSetting`; `quota_get` unsupported.

Typed hydration is separate from `get_stream`: `message_hydrate` fetches one
message at the requested projection into `Message`; `thread_hydrate` queries
the conversation, sorted by date.

`message_hydrate` makes the SAME transport decision the batch door makes
(`pim::hydrate::ews_read_folder`, the pure discriminator `partition_ews_ids` also uses):
a public-folder id reads over EWS `GetItem` via `public_message_hydrate` +
`message_from_ews_item`, everything else over Graph REST. Without that split
the single-id door - the one a consumer reaches through the engine's hydration
passthrough - stripped the id down to its native EWS `ItemId` and asked
`/me/messages/{itemId}`, which 404s `ErrorItemNotFound` naming the bare item
id. The EWS projection keeps the folder-qualified id, maps `BodyPreview` /
HTML body onto `body_text` / `body_html`, tags the containing folder as the
only `MembershipScope::Folder`, and carries `Importance::Normal` and no
`thread_id` (EWS's message shape reports neither). EWS mail hydration maps
`ErrorItemNotFound` to message not-found only for a structurally correlated
`GetItem` response. Correlation identifies the request. The same response can
represent denied access, so it leaves actual absence ambiguous: the
`RequestCause::NotFound` carries `AbsenceEvidence::Ambiguous`, for every
resource kind the EWS mapper serves (mail, public contacts and events). The
kind stays `NotFound`, so hydration reports the item not found as before, but
`AccountError::permits_absence_inference` refuses it, and with it the sync
destroy read-back. (Graph's own absent-subject skip asks the same predicate,
but its observations are REST `/messages/{id}` reads.) An enterprise user whose
delete went unanswered sees it unconfirmed rather than falsely landed while
the message may still exist. The unroutable-public-resource refusal is
`AbsenceEvidence::Local`. An endpoint HTTP 404 is account-scoped.

The EWS domain kind (`EwsItemKind`) is separate from request shape
(`EwsItemShape`). Class matching requires the exact class or a dot-separated
subclass. `IPM.Note`, `IPM.Post` and `IPM.Schedule.Meeting` subclasses are Mail;
`IPM.Appointment` is Calendar; `IPM.Contact` and `IPM.DistList` are Contact.
All other classes, including unknown `IPM.*`, are Other.
Missing classes are never invented as `IPM.Note`.

The parser records the returned wire kind, including MeetingRequest,
MeetingResponse, MeetingCancellation and PostItem. Mail admission requires
both a Mail class and a message, meeting or PostItem wire kind. Posts are
the native messages of public folders. Their GetItem shape explicitly requests
`message:IsRead` and leaves out message recipient fields. Rejected parsed
classes join the operator warning, deduplicated per walk and suppressed by the cursor
after the first warning. Inventory and poll
watermarks, boundaries, live ids and version baselines use only admitted
items from the response. Enumeration uses the class-specific default shape
plus common `item:` properties, never unconditional `message:` properties.

Both hydration doors check the returned item before projection, including
`FlagsOnly` and cache hits. Non-mail is a scoped per-id
`Unsupported(Hydrate)` or `Unsupported(HydrateMessage)` refusal. No empty
Message is minted and no id silently disappears. The bounded class cache is
only a request-shape hint, refreshed by walks and pruned on emitted destroys.
Unknown items use a class-neutral GetItem request; the folder class never
substitutes for the item's domain. Public-folder hydration uses per-id GetItem
requests because routing headers can differ by folder. If a neutral Metadata
response identifies mail and omits `IsRead`, hydration retries once with the
returned class's mail shape. The second response supplies the entire
projection so the read bit and ChangeKey come from the same response. Outlook
users expect unchanged scans to agree with their hydrated flags without a
periodic reread.

`move_thread` goes through `add_to_container` (the destination is the
container id the consumer already holds, which is owner-qualified for a
shared folder) and so through destination admission.
`delete_thread` resolves and caches Trash via `deletedItems` IN THE THREAD'S
OWN MAILBOX, and fails rather than guessing when that lookup does not resolve.
If the caller says the thread is already in Trash, only members whose
`parentFolderId` exactly matches that resolved Trash id are permanently
deleted; otherwise every member is moved to Trash. See the foreign-mailbox
section for why both halves of that operation are owner-scoped.
`apply_label`/`remove_label` inherit the trait default (Graph provenance ->
`set_category`, `(Folder, non-Graph)` ->
`add_to_container`/`remove_from_container`, else `Unsupported`).

## Blobs

`open_blob` decodes `BlobHandle::id` (a JSON
`GraphBlobLocator { message_id, attachment_id, kind }`), short-circuits
with a `BlobNotByteStream` warning for `Reference` kinds, fetches
`/messages/{mid}/attachments/{aid}/$value`, and emits each `bytes_stream`
chunk as a Batch. `open_blob_range` adds a `Range` header; a 200 (not 206)
to a Range request is fatal, a 405 surfaces `BlobNotByteStream` for
fallback. `blob_handle_from_graph_attachment` sets `supports_range` only
for `fileAttachment` (item/reference false); no pre-download digest.

## Error translation

Classifiers return `PrimaryCause` only. Its kind is derived in bifrost-types;
HTTP policy refines throttle payloads directly, so REST, SOAP and Autodiscover
carry no separate kind/cause pair or throttle flag. Cursor-directed causes
carry the cursor identity. See `reference/error-model.md`.

`graph_error::into_account_error(error, ctx)` converts the crate-internal
`GraphError` into an `AccountError` via `try_build`.

The `GraphError::Net` arm re-decodes Graph's error envelope before
delegating. `bifrost-net` never hands a 4xx or 5xx back as a response - its
retry loop converts one into `Status` / `RateLimited` /
`RetryBudgetExhausted`, body preserved - so classifying those through
`bifrost_net::into_account_error_with_throttle_scope` with Graph's explicit
account throttle scope alone reads the HTTP status and throws the typed
`error.code` away. The whole `GraphSignal` table below then applied to
`$batch` subresponses and to nothing else: a live 400 `InvalidDeltaToken`,
the documented delta-expiry signal, classified `Request(Malformed)` ->
terminal `ClientBug` instead of `SyncState(CursorInvalid)` ->
`RestartScope`, and a 403 `AdminConsentRequired` classified
`PermissionDenied` instead of `NeedsAdminConsent`. `net_to_account_error`
refines when the body is Graph's - an envelope decoded, or there was no body
at all and the status table is the whole answer). A NON-EMPTY body that is not an envelope stays on bifrost-net's
mapping on purpose: Graph did not write it, so reading it as
`Protocol(ContractViolation)` would turn an edge device's HTML 403 on the
Autodiscover leg into a terminal provider fault. `AuthLost` is never
refined - it means a 401 survived a forced refresh, stronger evidence than
the envelope, and Graph's own 401 arm derives the same recovery class.

HTTP fallback uses `bifrost_net::classify_status` with an explicit 400
cursor override whose recovery target is set only on a delta-walk request
(`GraphErrorContext::delta`). Public-folder scans, webhook preflights and local
cursor failures carry `ErrorScope::Cursor` for diagnostics only, so their 400
and 410 keep the status classification. The same policy reaches non-envelope transport
failures, so 412 consistently refreshes state and 413 is
`Request(PayloadTooLarge)` regardless of body format. Typed Graph codes still take precedence. The policy carries
account throttle scope and the optional mailbox budget into net; the response,
SOAP and Autodiscover paths apply the same throttle decoration at construction.
No returned net error is rebuilt merely to stamp its budget.

The same transport fact governs control flow, not just classification:
`webhooks::subscription_is_gone` reads the status through
`GraphError::response_status`, which sees both the `Response` shape (`$batch`
subresponse, EWS HTTP failure, OneDrive chunk PUT) and the response evidence
a `bifrost_net::Error` preserved. Matching only `GraphError::Response` made it
permanently false on the live path, so `delete_subscription` failed on an
already-vanished row and the renewer never took its recreate branch.

`GraphErrorContext
{ protocol, operation, scope, idempotency_override }` threads the operation so
`recovery::derive` computes `RecoveryClass` (no private recovery table).
`idempotency_override` is `None` everywhere except the one call site that
needs it (the EWS id-translation POST, via `.idempotent()`): it corrects the
retry-vs-reconcile derivation for a read-only preflight issued under a
mutating operation, without renaming the operation the caller invoked.
`GraphError::Configuration` - the locally-detected stale-shared-mailbox
rejection, raised before any request - classifies `Request(Malformed)`
through the same `base_builder` / `finish` funnel as every other arm rather
than through `invalid_account_error`, which takes an operation and nothing
else: the rejection is always raised about a specific message, cursor scope,
or subscription resource, and dropping `ctx.scope` left an operator a bare
`request.malformed` with nothing to act on.
A provider body that does not parse is `GraphError::Json` ->
`Protocol(ParseFailed)`. The variant is not JSON-only: Graph REST JSON, the
Autodiscover XML answers and the OneDrive upload-session 202 and drive-item
bodies all raise it, so its diagnostic label says only "provider response did
not parse" and each producer's message names its own source and format (the
REST funnel prefixes "Graph REST JSON body"). Every producer raises it on a
success status, so it carries `AttemptCause::unreadable_success()`: a write leg
it fails (a `$batch` call, an upload-session create or chunk) reads as
`Uncertain` in a partial-commit record. A complete answer that parsed but is semantically
impossible (a repeated page link, an impossible upload offset, a refused
upload URL) is `GraphError::ContractViolation` ->
`Protocol(ContractViolation)`, both with `Acknowledged` evidence. The
client-side arms map onto the `Internal` kind and, recording no
transmission, derive `InternalFailure` (never retried): `GraphError::Internal` -> `Internal(InvariantViolated)`,
`GraphError::LimitExceeded` (a limit this crate imposes on itself, the page
budget) -> `Internal(LimitExceeded)`, `GraphError::RuntimeFailure` (a local
facility failed, the entropy source behind `new_handle`) ->
`Internal(RuntimeFailure)`.
`GraphErrorContext::ews(op)`
is the EWS constructor; `ews_error_to_account_error` routes
`EwsError::Transport` through `bifrost_net::into_account_error_with_throttle_scope`
with Graph's explicit account throttle scope, `HttpStatus`
through the REST `response_to_account_error` path, `SoapFault` onto
`SoapFaultCode` (Server -> Unavailable, Client/MustUnderstand/VersionMismatch
-> 400, Unknown -> ContractViolation), and `MalformedXml` to
`Protocol(ParseFailed)`. EWS errors stamp `Protocol::Ews`.
`ErrorInternalServerTransientError` parses to its own variant, not the
streaming-subscription bucket, because every operation the shared scans cover
can return it; it maps to `Server(Unavailable)` with no retry hint, since
Microsoft documents it as retry-later and an Outlook user expects a retry, and
diagnostics then name the real code rather than a streaming failure.

`EwsClient::execute` screens every 200-OK body through `check_soap_fault` then
`check_response_error` before any operation parser sees it, because EWS reports
most operation failures inside a 200 as `ResponseClass="Error"` +
`<m:ResponseCode>`. That scan is per-response-message (a later warning or
success never donates its code to an earlier error), and an error-classed
message that cannot be classified is `MalformedXml`, never success - the
operation parsers read a missing result set as an empty successful one, so
passing it through made public folders or items silently disappear.
Unclassifiable means either NO `ResponseCode` or the self-contradictory
`NoError` on a `ResponseClass="Error"` message; the two share one path. A
CLASSIFIABLE error later in the same body outranks the malformed report,
since its code carries the real classification (`ErrorAccessDenied`
quarantines just that scope).

Every EWS reader is STRICT about references and attributes. Text runs, entity
and character references, and attribute values all go through the shared
`xml_helpers` functions (`try_push_general_ref`, the strict text and attribute
readers), and one that does not resolve - an unknown entity such as `&bogus;`,
an invalid character reference, an attribute list that does not parse - is
`MalformedXml` (`Protocol(ParseFailed)`), never dropped. Dropping spliced the
text on either side into a value the server never sent: a `ResponseCode` of
`Error&bogus;AccessDenied` read as `ErrorAccessDenied` and quarantined a scope
on a code that was never sent, and a success body carrying a bad reference
passed the scan. The two whole-response scans apply it to fault text,
`ResponseCode` and `MessageText`, and unescape `ResponseClass` before comparing
it, so `&#69;rror` still reads as an error class. The per-operation parsers and
the streaming parsers in `ews/streaming.rs` (subscribe and notification, whose
item, folder and subscription ids are unescaped rather than returned raw) do
the same, and there is no lenient variant left: `ews/streaming.rs` uses the shared
`xml_escape` rather than a private copy.

The single-result `EwsClient::execute` scan is whole-response. It and the
single-result operation parsers are fenced by `build_soap_envelope`'s
`debug_assert!(per_answer_request_ids(body) <= 1)`: EWS answers per entry of
an `m:`-namespaced id collection, and flattening a batched response would let
one item's `ErrorItemNotFound` discard its siblings. The Subscribe folder set
is not a per-answer collection: it rides in `t:FolderIds` and receives one
subscription response for the whole set.

The typed calendar batch funnel, `EwsClient::get_calendar_items`, shares the
same HTTP/tally/SOAP-Fault path but frames and interprets each
`GetItemResponseMessage` independently in `ews/calendar.rs`. It validates the
entire document and response count before admitting outcomes. Responses are
correlated in [EWS request order](https://github.com/OfficeDev/ews-managed-api/blob/master/Core/Requests/GetItemRequest.cs), including errors without an ItemId; every
success also checks its returned native identity against the submitted id.
The single-result guard remains in place for existing callers. Public mail
hydration retains its existing single-id requests and per-folder routing.

Known Graph vocabulary lands on typed `WireCause::Graph(GraphSignal::*)` variants
(auth/access/throttle/cursor codes; see `classify`). `GraphSignal::Unknown
{ code }` is the forward-compat fallback; string-matching unknown vocabulary is
forbidden (gate-5 invariant). `ews_shared_scope_error` is the EWS twin of
`graph_shared_scope_error`: an `ErrorAccessDenied` on an owned (public-folder)
scope quarantines via `ScopeRevoked` rather than escalating account-wide.

Mapping highlights:

- `Gone` / 410 / `ResyncRequired` / `InvalidDeltaToken` / `SyncStateNotFound`
  on a delta request -> `SyncState(CursorInvalid)` ->
  `Engine(RestartScope(scope))`. The typed codes on any other request
  contradict it and map to `Protocol(ContractViolation)`; a bare 410 there is
  a status-bearing server error.
- `TooManyRequests` / 429 -> `Server(RateLimited)`, `throttle_scope: Account`,
  `retry_hint` from `Retry-After` as bifrost-net anchored it at receipt
  (`Until(_)` for seconds, `At(_)` for an HTTP-date; `GraphResponseError`
  carries it, and a `$batch` subresponse's hint is anchored when the envelope
  is decoded, so an item classified after its siblings or after a
  move-absence probe does not restart its wait), plus the
  Outlook mailbox
  `ThrottleBudget` wherever the request can be attributed (see "Throttle
  budgets" below); 503 / 504 -> `Server(Unavailable)` ->
  `Retry::SameRequest`.

### Throttle budgets

Microsoft documents the Outlook mail, calendar and contacts limits per app
per MAILBOX: one mailbox's throttle does not affect another. Graph therefore
never throttles tenant-wide (that paused mailboxes the provider never
throttled); `throttle_scope_for` answers `Account`, the conservative fallback,
and an attributable throttle also stamps the mailbox's `ThrottleBudget`, which
the engine then records ALONE.

- **Identity.** `GraphClient::mailbox_budget` is the API origin plus the mailbox
  the client routes to. The primary (`/me`) is `object:{id}`, its owner's
  directory object id from the profile (recorded by `observe_primary` on every
  primary/default-mailbox `open`), so a hold survives a rename of the primary
  address and a reassigned address never holds it: a user whose address changes
  expects their own mailbox's throttle to keep pacing them. A token source
  serves one principal for its lifetime, so every reopen reads the same id.
  Once an unrouted open has recorded the id, a reopen that reads a different
  one (the unrouted profile, or a routed open's
  `/me` bearer read in `page_owner`) is refused with a configuration error
  before the primary identity changes, since the family's open handles were
  prepared for the old owner. The refused open's transport is its own fork's
  and goes with it; the running account keeps its own. A user who signs in as someone else gets a new account
  on a source bound to them.
  Before the profile is read the primary uses the engine account id, which
  never shares. A shared-mailbox client is `mailbox:{key}`, its lowercased
  `/users/{key}` routing key, and never the primary's identity, even when the
  key spells the primary address: the profile address can change on a reopen
  while the route is fixed, and a route's budget must not move under a hold it
  published. So `/me` and a route spelling the primary address are two budgets
  (and two `$batch` envelopes), although they claim one concurrency limit.
  Opening a derived mailbox client records nothing about the primary. The
  routing key is an approximation, stated at the method: a mailbox reached
  through two address forms gets two budgets, and a key reassigned while a
  deadline is pending can hold the wrong mailbox; resolving each route's object
  id was declined as a round trip per mailbox per open. The app id is left out:
  it is behind the opaque `TokenSource`, Microsoft's access tokens are opaque
  by contract, and one process serves one consuming app, so two registrations
  reaching one mailbox from one process share a hold too widely. Each deadline
  is in memory and expires on its own; the cost is pacing, never a misrouted
  request.
- **Stamp, REST funnel.** Call sites pass `Resource::Outlook`, `Batch` or
  `Unmetered` through every wrapper. Ownership is independent of URL spelling:
  continuation walks keep their starting mailbox even when Graph returns a
  quote-style `/users('id')` link. Outlook includes mail, mail folders,
  messages (including MIME drafts), calendars and events, contacts and contact
  folders, mailbox settings, inference classification, profile photos, and
  message or attachment value downloads. OneDrive (all of `cloud.rs`, including
  upload sessions, sharing links and chunk PUTs), subscriptions, profile user
  lookup (`/me` itself), directory `/users`, `/memberOf` and `/groups/{id}/transitiveMembers`
  queries and Autodiscover are
  `Unmetered`. This means no Outlook claim or mailbox throttle tag; account
  rate limits and any injected account concurrency claim still apply.
  `execute_wire` and `download_stream` carry every Outlook failure's routing
  context as `GraphError::MailboxContext { budget, source }`. The funnel does
  not decide whether a failure is throttling; one predicate on the classified
  kind decides scope and budget stamping, including EWS and Autodiscover.
  The budget survives classification only for
  `Server(RateLimited | QuotaExhausted)`; a plain 503 remains `Unavailable`.
  Unmetered failures and outer `$batch` failures stay untagged and fall back
  to the account key. Per-item batch stamps remain independent of the outer
  POST. `response_status` sees through the wrapper; `into_account_error`
  unwraps it into `GraphErrorContext::budget`. An unavailable server should
  retry without pretending a mailbox quota is exhausted, as an Outlook user
  expects; a bare 503 therefore receives no throttle budget.
- **Concurrency.** Buffered Outlook requests add a weight-1 claim on a
  `ConcurrencyLimit` of 4, Microsoft's documented concurrent-request limit
  per app per mailbox. `AccountNet::shared_concurrency_limit` shares the
  registry within one `Net`. The primary key is fixed at construction with
  an injected account or first attachment:
  `LimitKey::namespaced("graph.outlook", &[ORIGIN, "primary|ACCOUNT_ID"])`.
  Component lengths are encoded, so delimiter characters in an account id
  cannot change the key boundaries. Learning the primary's identity
  never changes it. Shared clients read the primary's alias set, every
  spelling an open has observed for the owner (object id, `mail` and UPN,
  lowercased): a route key in the set resolves to the primary key, otherwise
  the key is
  `LimitKey::namespaced("graph.outlook", &[ORIGIN, "mailbox:LOWERCASED_ID"])`.
  The set only grows, so a reopen that reads a renamed `mail` keeps the old
  spelling on the primary limit: replacing it would move a route off the
  primary semaphore while permits were held there, letting one mailbox see
  more than four requests. A route key moves at most once, from its own limit
  to the primary's, when an open first observes it as a primary spelling;
  work already admitted on its own limit can overlap that move. An address
  later reassigned to another mailbox still claims the primary's limit, so
  that mailbox can be paced on two semaphores. Both residues cost pacing, not
  routing, and closing them needs each route resolved to an object id, which
  was declined. ORIGIN excludes the API path,
  so v1.0 and beta share a budget. These concurrency keys are separate from
  throttle budget strings. One `MailboxIdentity` derives both views from the
  canonical owner, primary object id, primary alias set and fixed account. Both use the first attached account identity for
  the primary fallback, including injected `AccountNet` clients after retagging;
  retagging changes transport accounting without splitting mailbox identity.
- **Batch admission.** Each subrequest carries its owning client, resolved
  from the same object routing as its URL (`MailboxRouter::batch_owners`).
  `batch::submit` freezes every owner's identity once against one snapshot of
  the primary (`GraphClient::batch_owners`: throttle budget and concurrency
  key) and partitions the chunk by that whole owner, so every
  `$batch` envelope addresses one mailbox (`Resource::Batch { owner, legs }`;
  a mixed envelope is unrepresentable). Legs keep their submitted numeric ids,
  so correlation is unchanged; each partition's answers are filtered to its
  own legs (first answer wins) before they are merged or publish a hold.
  Each envelope claims `min(legs, MAILBOX_CONCURRENCY)` (4) on its mailbox.
  Three primary plus two shared subrequests go out as two envelopes claiming
  3 and 2; six for one mailbox claim 4. Legs routed by one key share an
  envelope; `/me` and a route spelling a primary alias are two budgets and so
  two envelopes, both claiming on the primary's limit. Partitions run concurrently and are yielded as each
  completes, never short-circuited (`submit`); the mutation stream releases
  each partition's verdicts before awaiting the next, the other front ends
  collect them (`submit_all`). Legs carry no `dependsOn`, so the split
  reorders nothing a caller relies on; the cost is one POST per extra mailbox
  in a mixed chunk.
- **Envelope failures per partition.** A partition whose envelope fails
  (`Partition::result` is `Err`) covers exactly its legs, which are never
  swept as unanswered. The error is classified at envelope scope and then
  attributed to each leg (`batch::scope_envelope_error`), so an outer 404 is
  never read as the message's absence. Mutations file each leg with
  `ItemOutcome::from_submission_error`. Reactions do the same: a proven-unsent
  refusal (a mailbox hold) is a failed read, an envelope that may have
  reached the server leaves the observation uncertain. PIM writes return the
  chunk's `Err` when one failure covers the whole chunk (the shape a
  single-mailbox chunk always had), and otherwise file the failed
  partitions' legs in `BatchProgress::failed` beside the other partitions'
  commits. Hydration files a `LocalHold` partition's legs in the failed lane
  and keeps streaming, so an Outlook user whose shared mailbox is throttled
  still sees the rest; any other envelope failure is an account-wide barrier
  that ends the stream, after the chunk's earned outcomes (EWS, routing,
  answered and held partitions) are flushed in a non-final `Batch` with no
  checkpoint. The barrier partition's ids stay unresolved; with several
  barriers the most severe `RecoveryClass` terminates (first in leg order on
  a tie) and the others are filed per item. Per-item throttle errors stamp
  the partition's frozen budget, the one its hold used.
- **Batch width.** Every front end that chunks a `$batch` takes its envelope
  width from `account::batch::width`: the caller's ceiling (at most 20) for
  `WorkClass::Interactive` work, and at most `BACKGROUND_WIDTH` (3) ids for
  every other class. A full-width claim of 4 from non-Interactive work would
  take net's exclusive oversized-claim path (it runs only on an idle limit and
  holds all four units), so an Outlook user opening a message while backfill
  runs would wait for the whole background exchange. Claiming 3 while issuing
  more legs would overcommit the mailbox, since the server runs every leg
  against the same four, so the envelope narrows rather than the claim.
  Three ids are at most three per owner whatever the owner mix. The cost is
  more POSTs for background work. Hydration narrows before its REST/EWS split,
  so public-folder (EWS) groups in a background chunk narrow too.
  `batch::submit` debug-asserts the per-owner bound for non-Interactive work.
- **Mailbox holds.** A 429 with a `Retry-After` on one mailbox is that
  mailbox's wait for every request to it, so Graph publishes it as a
  bifrost-net shared hold keyed by the mailbox's throttle budget string,
  whoever retries: the header-time error observer (`observe_error_status`)
  records it for an Outlook request or download (including a 429 net then
  absorbs) before net drains the diagnostic body, so no sibling dispatches
  while a slow 429 body arrives, and `batch::submit` records each accepted
  per-item 429 on its partition's frozen mailbox. A hintless 429 publishes
  nothing. Every Outlook request, Outlook download and batch envelope gates
  on its mailbox's hold
  with `absorb_short_holds`: a hold within `max_absorbed_wait` is slept, so a
  user opening a message during a sibling's brief throttle sees a delay rather
  than an error, and a longer one refuses with `LocalHold` before dispatch,
  stamped with that mailbox's budget (operation-only engine pacing, see
  `reference/net.md`). A known hold is decided before the envelope queues for
  mailbox capacity, and a short hold, including one recorded while it queued
  or waited in rate admission, is slept holding no claim. A chunk mixing
  mailboxes is partitioned (Batch admission above), so a held mailbox
  withholds only its own legs and the healthy mailboxes' legs are sent. A
  batch's outer 429 publishes nothing: Microsoft throttles at several scopes,
  so it does not prove the partition's mailbox was the one refused.
- **Ungated streams and Exchange surfaces.** Downloads add no Outlook claim:
  a streamed body holds its permit until drained or dropped, and Graph has
  no admission deadline, so a claim risks an indefinite local stall where a
  429 would be recoverable. The hold gate above takes no permit, so Outlook
  downloads honour and publish holds (`AccountNet::download_stream_gated`). Outlook downloads retain mailbox throttle
  attribution; OneDrive downloads are Unmetered. Downloads can therefore
  cause concurrency 429s on buffered work even when its local claims fit.
  EWS and Autodiscover are ungated. EWS throttling is per calling user under
  its own policy, and streaming notifications have a separate subscription
  budget; the REST per-mailbox 4 does not apply.
- **Concurrency residuals.** For a mailbox other than the primary, SMTP
  address and directory object id spellings give two keys; the primary's
  observed spellings all resolve to its one key. A route created before its
  key is known as a primary alias keeps its mailbox key for requests already
  admitted; later requests resolve to the primary key. The app id is behind an
  opaque `TokenSource`, so primary identity is per Net and engine account,
  not per app. No attempt is made to infer these identities from the token.
- **Stamp, `$batch` items.** `mutation_item_outcome`,
  `reconcile_mutation_responses` and `reconcile_hydration_responses` take each
  id's budget (`GraphAccount::budget_for_object`) and stamp it on a throttled
  item.
- **Declaration.** `Account::throttle_keys` answers from the same clients:
  `budget_for_scope` follows `client_for_scope` (a bare `CursorScope::Folder` is
  a public folder read over EWS and declares nothing), `budget_for_object`
  follows `client_for_owner` (public-folder items declare nothing), and a move
  destination declares its folder owner's budget.
  `a_mailbox_declares_the_budget_its_throttles_stamp` pins that the declared and
  stamped budgets agree and that two mailboxes never share one. A push
  registration (`ThrottleWork::PushRegistration`) declares the primary
  mailbox's budget in EWS mode when some scope has an EWS folder id, because
  the `translateExchangeIds` POST spends it, and nothing in webhook mode,
  whose create is unmetered; so a sibling's mailbox hold refuses an EWS
  subscribe but never a webhook one. Pinned by
  `push_registration_declares_the_translation_budget_only_in_ews_mode`.
- **Not attributed.** EWS (`ErrorServerBusy`), Autodiscover `ServerBusy`, the
  subscription service and webhook renewal keep the `Account` fallback, a chosen
  approximation rather than a claim about how those services meter. Renewal and
  EWS reconnect pace themselves inside this crate; their retryable errors are
  not engine lanes, so no engine hold paces them either.
- `InvalidAuthenticationToken` / 401 ->
  `Authentication(ReauthorizationRequired)` -> `AuthLost`;
  `AdminConsentRequired` -> `Authorization(AdminConsentRequired)` ->
  `NeedsAdminConsent`.
- A Conditional Access claims challenge - a Bearer `WWW-Authenticate`
  challenge with `error="insufficient_claims"` ->
  `Authentication(ReauthorizationRequired)` -> `AuthLost`, whatever the
  envelope code and whether or not the body is an envelope. It asks for a new
  token, not for consent, and an Outlook user expects a sign-in prompt rather
  than "no permission"; as `PermissionDenied` it would also be laned by the
  webhook arm and quarantined on a shared scope. An ordinary sign-in does not
  satisfy an authentication-context step-up, so the decoded `claims` value
  rides on the cause and on `RemediationAction::Reauthorize { challenge }`
  (parsing is `bifrost_net::claims`, shared with the status table). Graph sets
  `StatusPolicy::claims_challenge_on_403`, so a 403 challenge is read inside
  bifrost-net's own status projection too, including when it ends an
  attempt history. A 401 challenge still takes bifrost-net's one forced
  refresh first (the only way a raw source's refused token leaves the shared
  cache) and carries the challenge into `AuthLost` (see `reference/net.md`).
  After signing in with the claims, the consumer installs the token in the
  live source (`OAuthRefresher::install`, or its own coordinating source):
  a 403 or `$batch` subresponse challenge has no refresh path, so otherwise
  the refused, still-unexpired token keeps being sent.
- `ConditionalAccessBlocked` / `AccessRestricted` /
  `MailboxNotEnabledForRestApi` -> `Authorization(ConditionalAccessBlocked
  | PolicyBlocked | MailboxNotLicensed)` -> `NeedsPolicyChange`.
- `AccessDenied` / `Forbidden` -> `Authorization(PermissionDenied)` ->
  `NoPermission`; `MailboxStoreUnavailable` ->
  `Authorization(MailboxUnavailable { Transient })` -> `Retry::SameRequest`;
  `PreconditionFailed` / 412 -> `ConcurrencyConflict` ->
  `Retry::AfterStateRefresh`.

For REST failures with attempt history, Graph classifies the final response
using its provider signal. The shared transport still adjudicates the earlier
attempts. Outlook users see the specific refusal when replay was safe. If a
write may have committed, recovery requires reconciliation and the Graph
signal remains in the cause chain.

A non-envelope 5xx batch body retains the status-based server classification,
including 507 quota handling, just like an empty body. An Outlook user expects
an HTML proxy error to retry like the same temporary failure with a JSON body;
captured body sizes remain available without making that failure terminal.

Batch readers reject numeric statuses outside 100..=999 as acknowledged
`Protocol(ContractViolation)` errors rather than substituting a retryable 500.

`mutation_item_outcome` projects per-id `$batch` responses onto `ItemOutcome`:
2xx -> `Succeeded(Applied)`, 404-on-absorbable-message-operation -> `Succeeded(Skipped)`
only once the subresponse has been classified and the error is a message miss
`permits_absence_inference` accepts (a claims challenge, an `AccessDenied` envelope
or an undecodable 404 body stays `Failed`), 412 ->
`Failed(ConcurrencyConflict)`, 429/other -> `Failed` carrying `Protocol::Graph`
+ `AttemptCause(Acknowledged)` + wire signal. Before projection, bulk mutation
responses update the etag cache: flag writes record the returned etag or evict
when absent, moves and destroys evict the old id, and 412 evicts so retry must
refresh. PIM batch writes instead evict every successful target, including
property clears, through `pim::messages::submit_write_batch_resource`; the next
bulk write cannot reuse a validator observed before that write. PIM writes also
evict on 404 and 412, matching bulk writes: absence has no validator and a
conflict disproves the cached observation. Hydration retires prior validators before dispatch, including routing and
transport failures, then invalidates submitted ids again before recording only
validated bodies' etags. Failed, missing, malformed and validator-less answers
therefore leave no stale cache entry. Outlook users expect a failed refresh,
especially a 404, to require a new observation before a conditional write;
reactions do not observe a whole-message validator.
`EtagIndex::observe` represents Read, Written and Invalidated observations, with
deliberately different observations rather than one status-only cache rule:
a read observes a version while a write consumes or replaces it. The outcome
projector is shared by bulk and PIM writes.

Cursor-decode failures (`CursorProtocolMismatch`, `CursorEnvelopeUnknown`,
`SchemaIncompatible`, and `CursorError::Decode` for cursor or page-marker bytes
that do not deserialize) build an AccountError with
`SyncState(SchemaIncompatible)`, routed to `Engine(SchemaIncompatible)`; a
scope whose shared mailbox left the configuration
(`cursor::routing_error` -> `CursorError::Configuration`) builds
`SyncState(ScopeRevoked)`. `cursor_error_to_account_error` terminates EVERY
arm through `finish`, so `ctx.scope` is stamped on all of them. That is not
just telemetry for the revoked arm: `ScopeRevoked` derives
`DisableScope(scope)` with a scope and `RestartAccount` without one, and
account-wide rediscovery cannot restore a mailbox that left the
configuration - the scope-less form put the engine into a rediscovery loop
on every pass instead of quarantining one folder.

Non-byte-stream attachments emit a `BlobNotByteStream` `Warning` rather than a
terminal error, so the engine continues past a referenceAttachment in a batch.

## An id-less delta value is a checkpoint barrier

A live value or tombstone in a delta page with no usable `id` cannot become
an entry or removal - there is nothing to key it by. Missing, null, non-string
and empty-string ids all have the same absent identity in `GraphItem`; neither
lane can mint an empty object id. It becomes a `Region`
obligation rather than an `Object` one, because an absent id may mean one
malformed value, a schema mismatch affecting many, a truncated page, or a
response that cannot be correlated with pagination at all, and calling it a
single-object loss would claim knowledge the walk does not have.

The region obligation carries a scoped `Protocol(ContractViolation)` error,
matching the changes lane's verdict on the same malformed provider value.
Its `RegionRecovery` is `CheckpointBarrier`, not `DurableReplay`. The only token
available at page granularity is the current page URL, which is a continuation of
THIS delta session: once the walk takes its `deltaLink` and the cursor advances,
that skip token is dead. Recording it as a repair capability would create durable
debt nothing could ever discharge, which is silent permanent loss wearing a
declared-debt costume. Graph publishes no durable snapshot handle for a page of a
delta enumeration, so the honest answer is that the cursor must not cross the
page at all.

The engine consequence, per `reference/sync/coverage.md`: the batch's items are still
delivered, its checkpoint travels as `PageCheckpoint::Withheld` and is not taken,
the walk stops, and a `BarrierIncident` is persisted. Earlier checkpoints from the same walk stand, because each certifies a
prefix ending before the failing page begins - the previous page's checkpoint
holds the `nextLink` that BECAME this page's URL, so accepting it does not cross
the malformed value. The scope then cannot advance until an operator waives that
specific occurrence. The obligation key names the page, not the failure class, so
a waiver cannot silently accept every future id-less value in the scope.

An earlier revision recorded the page URL as a replay token and let the delta link
advance regardless, with a test pinning that as correct.

The shared REST driver enforces this verdict once for both lanes. Inventory
emits the page's valid siblings and removals with a checkpoint-barrier region
obligation and a withheld candidate checkpoint, then terminates. The candidate
retains the existing explicit operator-waiver capability; it is never accepted
without that waiver. The walk emits no later page or completion. One region
obligation identifies the page even if multiple values lack ids. An enterprise Outlook user expects the valid siblings to be
available without silently losing an unidentifiable item on a cursor advance.

The changes lane (`changes_stream`) expresses the same rule with the tools it
has: `SyncEvent<Change>` carries no obligation vocabulary, so an id-less
value (removed or not) in a live delta page delivers the page's decoded
siblings on a checkpoint-less batch and then terminates the stream as a
`Protocol(ContractViolation)` - the same shape as the neither-link arm -
instead of emitting the page's checkpoint. Both lanes end every failure with
`Terminated` alone, including scope and cursor refusals before the first fetch;
there is no `Done(None)` trailer. A successful walk emits a final checkpoint
batch followed by `Done` carrying that checkpoint. Both links are admitted
before projection or etag updates; a refused link emits no items from that page.
A page with neither link delivers valid siblings without a checkpoint, then
terminates in both lanes. Page markers use the last identified value's projected
id, including a tombstone; the marker id remains diagnostic only.
Crossing an id-less page would advance the cursor past a value the stream could not represent, which is silent
permanent loss. Pinned by
`an_idless_delta_value_terminates_without_crossing_the_page`.

## Bounded `nextLink` traversal

Every Graph collection walk follows server-supplied `@odata.nextLink` values
until the server stops sending them, which is an unbounded loop against a
remote: a server that keeps emitting a link spins the walk forever while the
accumulating `Vec` grows without limit. `PageWalk` guards the delta inventory
and changes walks, the contact, directory, and local event searches, and the
collection helpers including `list_mail_folders`, the `childFolders` descent,
`list_message_rules`, `calendars_list`, `address_books_list`, and
`fetch_paged_values`.

`crates/graph/src/paging.rs` adapts the shared
`bifrost_net::pagination::check_next` admission policy. `PageWalk::enter` is called
with each URL BEFORE fetching it, including the first, so a server echoing the
request URI back as its own `nextLink` is caught rather than walked. It enforces
two things, and both are load-bearing: a repeated-link check alone does not stop
a server handing out a FRESH link every page, and a page budget alone lets a
tight two-link cycle burn the whole budget on requests. `bifrost-google`'s
`calendars_list` learned the same lesson independently and carries the same
pair. The budget (10,000 pages, so 1,000,000+ objects at Graph's typical `$top`)
is deliberately generous: it bounds a misbehaving server, not a large account.

The two refusals blame different parties, and neither is a parse failure
(every page parsed). A repeated link is the provider's breach: an honest
server never hands back a link it already served, so it is
`GraphError::ContractViolation` -> `Protocol(ContractViolation)` with
`Acknowledged` evidence. An exhausted budget is not evidence against the
provider - an endless series of fresh links and an honestly enormous
collection look identical from here - so it is `GraphError::LimitExceeded` ->
`Internal(LimitExceeded)`, this crate's own limit, the same split
`bifrost-google`'s walks make. Repeats are checked first, even past the budget:
a proven provider cycle is a more specific diagnosis than a local size limit. Every walk, the local event
search included, classifies the `PageWalk` error through
`into_account_error` (or `graph_shared_scope_error` on the delta walks) rather
than remapping it.

`list_mail_folders_recursive` needs a SECOND, different guard, and no amount of
page-link checking substitutes for it. Folder parentage is server-supplied, so a
cycle (A claims B as a child, B claims A) or a folder reported under two parents
re-enqueues ids forever while every individual page is well-formed and no link
repeats. The descent keeps its own `expanded` set and skips an id it has already
walked. Both guards are pinned by tests that ablate to "scripted dispatch
exhausted" without them.

## Known limitations

- Discovery covers primary and shared mail, primary calendars and primary
  contact books (nested books included), plus opt-in public folders.
  Calendars and contact books of configured shared mailboxes are not
  discovered, because their typed reads use the primary client, and neither
  are calendars shared into the primary mailbox, which `/events`
  notifications do not cover.
- `scope_lifecycle_stream` is empty; folder creates/renames/deletes are
  observed only at reopen. Shared-mailbox routing is otherwise complete:
  send-as (C-3), read paths and message mutations (flag/move/destroy,
  drafts) all route to the owning mailbox via the encoded message id, and
  the thread-keyed doors (`thread_hydrate`, `move_thread`, `delete_thread`,
  every `MutationTarget::Thread`) do the same via the encoded thread id.
- Public folders are poll-only (no push) and mail-only for sync.
  Non-mail folders remain visible in hierarchy metadata. The admitted-mail
  baseline is capped at 100_000 items; above it the folder is additions-only.
  With no baseline it cannot promise deletions, mail-to-non-mail retirement,
  sub-watermark non-mail-to-mail admission, in-place edits, or deduplication
  of scan additions (including timestamped additions during recovery). A scan below the cap restores tracking.
  Public contacts are available through the typed read-only contact doors;
  public calendars are available through the typed read-only calendar doors.
- EWS streaming requires EWS reachable with an accepted token; webhook mode
  needs a public HTTPS endpoint (else `Unsupported(PushSubscribe)`). EWS
  streaming currently supports primary-mailbox folders only: shared-mailbox
  scopes need mailbox-specific EWS routing headers and are not yet grouped by
  owner. Folder ids ARE translated (`restId` -> `ewsId` once at
  `push_subscribe`, retained beside the scope), so Subscribe and notification
  routing both speak the format EWS expects. Webhook mode never needed it (it
  addresses folders over Graph REST).
- Blob range per-handle (fileAttachment only); delta-token expiry reactive (410
  / 400 InvalidDeltaToken -> `RestartScope`); `MutationReplaySafety::None`.
- Unsupported: `remove_from_container`, keyword/label writes,
  standalone `attachment_upload`, `identity_update`, `quota_get`.
- Inbox rules are conjunction-shaped (`And` -> conditions, `Not` -> exceptions);
  `Or`, date ranges, remove-label, mark-unread, star, keyword, reject actions
  are rejected by local validation.

### Push failure routing

Sessions report every classified failure to the engine. Reconcile re-runs the
session after engine pacing: unknown Subscribe IDs lapse, known IDs are
released through the ledger, and webhook effects are installed or undone by
account-owned tasks. Providers never perform failure backoff or route directives.

## Unsupported error construction

Push registration refused for missing push configuration or webhook endpoint
carries `UnsupportedReason::ConfigurationUnavailable`. Unmappable push scopes
carry `CursorScope`, including when a failed scope is promoted to the whole-call
error. Existing scope correlation and recovery remain unchanged.

Local refusal helpers use `AccountError::unsupported` through the shared error
funnel, retaining their provider, scope and diagnostic decoration.
`Account::protocol` returns `Protocol::Graph`, including for inherited
default-method refusals.

Caller versions and ordinary fetch-then-condition guards serve different
purposes. The ordinary contact/event and bulk-mail paths retain their current
cache or GET-derived conditions when no version is supplied. They guard only
changes since that observation, not the consumer's earlier view. Removing them
would widen the existing race window and change absent-version behavior.

Graph mail move and permanentDelete caller versions remain refused before I/O.
Their action documentation specifies no If-Match precondition contract:
https://learn.microsoft.com/en-us/graph/api/message-move and
https://learn.microsoft.com/en-us/graph/api/message-permanentdelete.
Legacy observed headers remain unchanged, but are not advertised as atomic
caller-version enforcement; `mail_move` and `mail_destroy` stay false.

Versioned bulk flag writes combine ready targets into one JSON batch (up to
20 subrequests), preserving each target's own If-Match. Caller versions bypass
cache and refresh; absent versions retain cache-or-GET guards. A 412 remains
an individual conflict while successful siblings remain successful. Repeated
IDs start another envelope so distinct caller preconditions cannot overwrite
each other in the ID-keyed guard map. JSON batching is not a transaction:
https://learn.microsoft.com/en-us/graph/json-batching.

## Flag observation and reassertion capability

The account declares flag and destroy desired-state reassertion safe on its
non-reused message ids. REST FlagsOnly hydration requires boolean isRead,
an object flag with recognized string flagStatus (notFlagged, flagged, or
complete), and a categories array containing only strings. Missing fields
fail with Protocol MissingField; malformed fields with ParseFailed. Invalid
bodies contribute no etag to the mutation cache.

The flag judge canonicalizes read/\seen and starred/flagged/\flagged aliases,
and accepts case variants of the write's `category:` prefix. Category names
compare ASCII-case-insensitively while writes retain their display spelling.
This matches shared `Flag` identity: an enterprise Outlook user expects
equivalent flag spellings to edit the same state regardless of insertion order. Unmodeled tokens
are Indeterminate, even beside modeled tokens. Completed flags observe as
unflagged. The public EWS bulk writer and FlagsOnly observation share this
projection for read, flagged and absolute category replacement. Public EWS
incremental category operations are Indeterminate because the bulk writer
does not perform category read-modify-write.

## Partial commitment of direct writes

Send maps every leg, including draft creation, with AccountOperation::Send.
A stamp failure records the Repeatable created draft. A send failure adds any
completed stamp and a Blocking Submitted primary. Uncertain sends gate observation with CheckTarget and
DedupeByClientId, without ObserveOnly unless a separate barrier forbids replay.
A refused send preserves its own recovery and names the draft it created as the
subject target, by its retry handle: the native id for a primary-mailbox draft,
owner-qualified (the scheduled-send handle codec) for a send-as draft in a shared
mailbox. The draft is kept, not compensated: an Outlook user whose send failed
expects the message to still be there, once. A retry of that send is
`draft_send(handle, save_to_sent, scheduled, origination_date)`, never `send_message` again, so
however many attempts fail exactly one draft remains. How to resume follows the
failed leg. After a failed `/send` (primary `Submitted`) any requested stamp is
already committed, so the retry passes `scheduled = None` and issues only
`/send`; re-stamping would be a PATCH of the same property `reschedule_send`
writes, on a submission that may have been queued. After a failed stamp
(primary `Updated`, `/send` never attempted in that call) it passes the time
again. The leg choice says how to resume, never whether: the leaf recovery
still gates that, and a later refusal does not clear an earlier uncertain
submission.

Structured sends attach a random token in a single-value extended property in
the create request. An acknowledged create without a usable id records a
committed Created step with an effectless primary. A lost or unreadable answer,
or an HTTP 5xx, records an uncertain Created primary. In either case the primary
subject carries an opaque lookup handle scoped to the owning mailbox.
Resume through `draft_send` with the original scheduled time, if any.
It queries that mailbox for the token and submits only when the response
contains exactly one usable draft and no additional page. A missing match
can be retried with the same handle. A lookup never creates a draft. Once the
draft is resolved, later write errors and scheduled receipts use its native
owner-qualified id. Outlook users expect to resume the draft already created,
without making another copy.

For a personal structured send, an explicit `from` wins over the selected
identity address. With neither, Graph supplies the default. `SendAs::As`
sets both author and sender to the shared mailbox. `SendAs::OnBehalfOf`
preserves an explicit `from` and otherwise uses the shared mailbox as author,
with the authenticated user as sender when their address is configured.
Outlook users expect choosing a personal identity to set From on a personal
send and choosing a shared mailbox to set the default author on a shared send.

`send_raw_message` names its imported draft when the import returns an id.
The [MIME create request][mime-create] carries the original bytes as base64.
An acknowledged import without a usable id records an unidentified, blocking
Created step. A lost or unreadable answer or HTTP 5xx records an uncertain
Created primary without a subject handle. Preserve the caller's MIME, including
signed content, and do not issue another import on that evidence. Message-ID
can be absent or shared by multiple imports, so it cannot safely select the
draft. A definite import refusal still returns its original error.

[mime-create]: https://learn.microsoft.com/en-us/graph/api/user-post-messages?view=graph-rest-1.0

`draft_send` routes by the handle's owner, as `draft_update` and `draft_discard`
do; an owner no longer configured is refused before any request. With
`scheduled = Some(at)` it validates the instant, stamps
`PidTagDeferredSendTime` (stamp failures are `DraftSend`), sends, and returns a
`SubmissionRef::Scheduled` handle (`pim_methods.scheduled_draft_send`).
`None` sends the draft as it stands: an existing stamp is not cleared, so
delivery may still be deferred, and the `Correlation` receipt carries no cancel
handle. Its failure records mirror `send_message`'s without the create: a
definite failure with nothing committed in the call is the bare leaf, since the
draft is untouched and the same call is the retry; a stamp committed before a
failed `/send` is a committed `Updated` step; an uncertain leg is an uncertain
primary.
An HTTP 5xx from `/send` records an uncertain `Submitted` primary because
Exchange may already have queued the message. The caller observes the draft
or Sent state before retrying. Graph's `origination_date` capability is false.
Exchange owns the date for structured sends and draft submissions.

The batch write transport drains every response and the missing-id sweep into
BatchProgress. Public write owners choose Updated Repeatable, Deleted Repeatable
or Moved Blocking. The primary is the first failure in submission order;
additional failures retain their own errors as siblings. Every success remains
committed. Moves preserve source and owner-qualified destination identities; a
success without a usable new id has incomplete targets and gates observation.
Thread permanentDelete aggregates earlier chunks before attaching once; a later
chunk's whole `$batch` failure, or a local refusal while building it, is the
primary over that chunk's ids with every earlier committed id as a step. Later
unattempted chunks are absent. move_thread forwards add_to_container unchanged.
The extended-property clear passes its parent message ids as per-request
targets. A successful DELETE or tolerated 404 evicts the parent's cached etag,
and its partial-commit record names those same messages. Every successful PIM
batch target is evicted independently of sibling failures.

OneDrive records a committed UploadSession before URL admission. Admission
refusal is effectless and sends no cancel. Failed chunks distinguish session
Updated from final CloudFile Created, while accepted earlier chunks remain
historical. Existing session cancellation reverses only the session, never a
possibly created file; its own outcome and error are retained. A cancel's
404 or 410 records a successful compensation: an Outlook user expects cleanup
to succeed once the session is absent, including expiry or completion elsewhere.
This does not prove a possibly created file absent or suppress reconciliation.
A failed createLink records the completed CloudFile. These effects are Repeatable
by-products relative to hosting, and no pre-authenticated URL enters a scope.

Bulk mutation streams already preserve per-item lanes and do not carry sibling
records. Reaction reads and single-request event/contact writes have no
multi-step producer to adopt. Every standalone create door (draft, mail
folder, message rule, contact, event) applies one rule
(`account::created::created_or_unidentified`): a decoded create-success answer
whose id is absent or empty is an acknowledged success, `Created` without an
id, whose `CreatedWithoutIdentity` warning carries the
`Protocol(ContractViolation)` leaf with `Acknowledged` evidence - never a
failure, since the object exists and an enterprise user whose save worked
expects "saved". The send leg's id-less draft is different: Send fails because
that draft cannot be sent, so it keeps its Repeatable orphan record above (its
leaf is `Acknowledged` too; the primary stays effectless). The folder, contact
and event doors decode their answer into `account::created::CreateAnswer`, not
the full resource type, so an omitted id or a field the door never reads
cannot turn the save into a failure; the message-rule door's id is already
optional and the draft door reads its answer as JSON. Only an answer that is
not a JSON object, or whose id is present but neither a string nor `null`,
stays an unreadable success (`Err`, `Protocol(ParseFailed)` with
`AttemptCause::unreadable_success()`), not this case.

Every `Protocol(_)` error built from a decoded answer
(`graph_error::protocol_violation`) states its transmission evidence
explicitly, for the failing operation rather than for the request whose answer
broke the contract: `Acknowledged` where that answer is the operation's own (a
read, a create answer), `Unsent` where a preflight lookup (an etag, a thread
member id, the Deleted Items folder id, `translateExchangeIds`) aborts a write
or subscription before it is sent. None of these kinds derives differently by
transmission state; the evidence is what a support export and partial-commit
application read.

## Subscription expiry representation

Subscription expiry remains server text in `SubscriptionResponse` and
`GraphSubscriptionState`. The renewal pass parses it and treats malformed text
as due, warning once per row. Rejecting a create response merely because its
expiry is malformed would discard its decoded server id before registration,
losing the existing rollback, unsubscribe and close ownership. Missing, null,
or non-string `expirationDateTime` decodes to empty invalid text, independently
of the required subscription id. Both initial create and recreate therefore
retain cleanup ownership; renewal classifies the invalid text as due and warns
once through the existing maintenance path. Renewal responses use the same
representation. Outlook users
expect recoverable push coverage and reachable cleanup. A future typed-expiry
conversion must retain that id through the failure lane and preserve those
account-owned effects; parsing into a bare fallible timestamp is insufficient.

## Graph flag vocabulary

`account/flags.rs` owns `GraphFlag` parsing and canonical read, flagged and
category tokens. Shared flag identity folds ASCII case, including the category
prefix; category display names retain their spelling in provider writes. Bulk mutation and desired-state validation
consume the same aliases as typed and batch hydration produce. The category
door shares the flagged aliases, with its existing `$flagged` sentinel admitted
only there. A category called `read` remains a literal category; `$flagged` does
not become a new bulk flag alias. The inventory fingerprint deliberately keeps
its raw provider-state vocabulary: missing versus false `isRead`, and complete
versus notFlagged, must remain distinguishable even when hydrated flags coincide.

REST and EWS shared-scope PermissionDenied quarantine both use
`AccountError::revoke_foreign_scope`, retaining the original error as its source
and preserving cause and diagnostic evidence, including the EWS protocol stamp.
Losing a delegated folder must leave an enterprise Outlook user's own mailbox
usable. Primary scopes and other errors keep their original classification.

## Projection-aware item decoding

`account/wire_item.rs` owns the typed `GraphItem` view used for delta identity,
removal state, memberships, thread ids, etags and flag fingerprints, and for
hydration flag projection. Sparse optional fields retain the existing tolerant
semantics. Provider flag text remains distinct from canonical writable tokens.
A present `@removed` marker, including null, retains removal semantics.
The identity observation rejects an empty id consistently in delta and metadata
projections; optional flags and other sparse fields retain their tolerance.

Delta envelopes and batch bodies retain JSON until individual items can be
correlated and classified. They cannot deserialize as one mandatory message
schema: the same delta walk carries sparse tombstones, contacts and events,
and an id-less item must retain its checkpoint barrier and decoded siblings.
An enterprise Outlook user expects valid siblings delivered without advancing
past an unrepresentable item. Attachment and internet-header payloads remain
JSON projections; the typed view does not claim those shapes are validated.

FlagsOnly hydration instead decodes `CompleteFlags` / `CompleteFlag` /
`FlagStatus` through serde. It requires object-shaped resources, boolean
`isRead`, recognized case-insensitive flag status and string categories.
Missing required fields remain MissingField; wrong types and unknown statuses
remain ParseFailed. Decode happens per correlated answer before etag admission.
Metadata and partial projections retain their tolerant flag observations.

## Durable Graph id codecs

`account/foreign.rs` owns `GraphId` encoding for native and owner-qualified
identities, calendar-qualified events, public collections, public mail items
and typed public contacts/events. Namespace-specific entry points supply the
outer API type: a bare native message and thread have identical bytes, so one
context-free parser cannot distinguish them. Scheduled-send handles use the
same owner encoder/decoder as folders, messages and threads, and resolve their
client through `GraphAccount::client_for_owner`. Their existing send-as refusal
classification remains at the send API boundary.

An explicitly scheduled `send_message` or `draft_send` returns
`SubmissionRef::Scheduled` carrying the pre-send draft id. The empty
`202 Accepted` from `/send` leaves that id's post-submit addressability
unconfirmed. Cancellation currently issues a message DELETE in the owning
mailbox. Its acknowledgment confirms deletion of the addressed resource.
Exchange's [queued-submission abort operation][abort-submit] explicitly checks
the queue, and Graph's [message DELETE][message-delete] documents no equivalent
precondition. A preceding read would leave a race with delivery.

An immediate `send_message`, `send_raw_message` and `draft_send`
return `SubmissionRef::Correlation` of the pre-send draft id: sending moves
the draft to Sent Items, and without immutable ids (this crate requests none)
that id is not guaranteed to address the Sent copy, so it is never offered as
a message id. `draft_send`'s per-call `save_to_sent` is ignored like
`SendRequest::save_to_sent`, since Graph files the Sent copy server-side.

[abort-submit]: https://learn.microsoft.com/en-us/openspecs/exchange_server_protocols/ms-oxomsg/03afebc1-ae0c-4975-b293-6d0e54ca0e5d
[message-delete]: https://learn.microsoft.com/en-us/graph/api/message-delete

Owner encoding, decoding and comparison are already centralized here; no
shared `Qualified<T>` is needed to synchronize Graph entry points. Graph owner
comparison folds ASCII case and resolves configured `/users/{id}` routes. JMAP
compares account ids exactly and strips qualification only on a matching shared
route, leaving primary-qualified or departed-share ids literal. Sharing their
separator would not unify those policies. Public-folder ids carry an EWS
collection routing key, rather than a mailbox owner. `Container` ownership
fields describe the discovered namespace for consumers; its encoded identity
still makes later id-only operations self-routing without discovery state.

US separates an owner from a native id, RS separates public identity
components, and `::` separates a calendar from an event. Public container IDs,
parent links, folder memberships and scope keys use
`public-folder\u{1e}<native EWS folder id>`. The container provenance and
the EWS route, poll payload and wire requests carry the native folder id.
Public mail item IDs retain `<native EWS folder id>\u{1e}<item id>`, so
persisted messages and attachment locators still route over EWS. Owner spelling and first-split decoding remain stable;
empty/stale owner tags must fail routing rather than become primary reads.
Public contact/event parsing already rejects missing or extra components;
calendar-event parsing now rejects an empty calendar or event. Public mail
retains its existing first-split precedence over owner qualification. Previously stored objects and scheduled sends retain their existing spellings. Sync event ids already use the calendar encoder, and
Trash recognition already parses the native folder and compares its owner.

Inventory cursor classification uses the Account default predicate, which
asks Graph's resume hook and drops the unpolled stream. Graph deliberately
owns only the resume acceptance rule, covering scope/payload agreement and
inventory state, rather than a separately maintained predicate. Stream
construction performs no I/O or observable work.

Cold-start order: `discover_cursor_scopes` moves the primary Inbox to the head
of the mail scopes, since the engine starts establishment in discovery order
and the folder listing comes back by display name. Its id is resolved through
the `inbox` well-known name, bounded to five seconds; a failed or slow lookup
keeps the listing order rather than holding discovery up, and the answer only
reorders ids already listed. `establishment_concurrency` is three: Outlook
admits four concurrent requests per mailbox, and three walks leave the fourth
to live polls as far as those walks are concerned (a ceiling, not a
reservation; other work can take it, and the cap spans independent mailboxes).

## Shared upload sequencing

`bifrost_net::resumable::UploadDriver` owns chunk windows, Content-Range encoding
and final-window detection. Resume offsets use its shared admission with
`NoProgress::ContractViolation`: OneDrive must advance rather than stall a
consumer's upload. Drive explicitly retains its different local-limit policy.
OneDrive retains strict progress and the absolute upload deadline rather than
adding Drive's expected-chunk-count attempt cap, so valid partial acceptance
does not gain a new size-dependent refusal. Provider decoding, cancellation,
acknowledged-chunk counts and partial-commit records stay in `account/cloud.rs`.
Empty data or a zero chunk size reaching that driver is an internal refusal
before a chunk request. Redirect classification is shared; transport redirect
following remains disabled at the existing anonymous request boundary.

## Session credential transport

Pre-authenticated upload session sends use
`AccountNet::session_request(method, &SessionUrl)`, which jointly suppresses the
account bearer, redacts transport URL diagnostics and disables redirects.
Provider URL admission remains local; the shared credential wrapper does not
admit an origin. Users expect upload credentials and payloads to stay on the
admitted destination. The shared resumable driver still owns chunk sequencing.

Whole-batch mutation errors use `ItemOutcome::from_submission_error` after
Graph translation and per-message scope decoration. Unreadable success evidence
comes from the translator, without a separate JSON-error verdict.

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

## Execution budget

Every buffered Graph request carries a two-minute execution budget
(`GRAPH_EXECUTION_TIMEOUT`, `AccountSpec::execution_timeout`). Its clock starts
once the request holds its mailbox concurrency slots, so a backfill queue on
the four-slot mailbox limit never spends it; it then covers the attempts, net's
short retry waits and the body drain. Without it a slowly answering server
could hold a request in the transport for minutes before the engine learned
anything. Streamed downloads and EWS streaming never take it, and an
`execute_aux` caller that passes its own budget (the upload session) is exempt
in favour of that budget. Long server waits are not slept inside it at all:
net returns them at once with the hint (`reference/net.md`, "Who owns a
retry").

## Mailbox budget ownership

`client::mailbox_identity` remains the sole mailbox budget constructor.
`mailbox_budget` supplies both account throttle declarations and response error
stamps from that identity. Registry keys and budget keys are constructed at
that same identity boundary; neither error translation nor account declaration
reconstructs a mailbox budget string.

## Mail write planning

`account/mutate.rs` owns `MessageWrite` and `plan_message_write`, shared by
bulk mutation and typed PIM PATCH/move writes. It constructs owner-routed
message URLs, native move destinations and observed If-Match headers.
`same_mailbox_destination` owns the cross-mailbox rule; `refuse_message_write`
owns the REST-side public item refusal, and `admit_move_destination` owns
REST destination admission: the public refusal, then the REST folder proof.
Unversioned bulk flags, destroy, and moves touching a public folder select EWS
before REST write preflight; a mailbox destination of a public-source move is
still REST-proved first. Typed destination admission remains before thread expansion
and at the direct move door. The EWS planner shares destination admission,
owner-scoped translation and the per-item verdict with bulk moves.

`fetch_message_observation` owns routed message GETs and owner-qualified etag
cache admission for both preflights. Bulk writes retain cache-or-GET behavior
and caller-version precedence. Typed read-modify-write retains fresh selected
fields; a cached validator cannot substitute for the category body being edited.
These observation policies remain separate to preserve consumer behavior.

Typed PATCH and move operations submit envelopes of at most `batch::LIMIT`
(20) legs, renumber each envelope locally and accumulate progress against the
full target list. A subrequest failure stops later envelopes after draining its
siblings. A whole-envelope failure retains earlier commits, including the
owner-qualified destination ids returned by moves. Moves without returned ids
retain incomplete target evidence. An enterprise Outlook user expects earlier
successful edits to remain visible when a later part of a large action fails.
The shared batch transport still owns replay policy and absence semantics;
chunking and partial-commit reporting remain with the write operation.
Typed EWS moves translate at most 20 targets per chunk, then retain each
member's verdict independently. They complete the current chunk before
stopping on failure. The partial commit records acknowledged source and
replacement identities, incomplete targets when no replacement is available,
and the application state of refused or uncertain siblings.

## Calendar wire ownership

`calendar/wire.rs` owns the calendar JSON DTOs, `calendar/time_zone.rs` owns
the Windows/IANA table and zone lookup, and `calendar/recurrence.rs` owns the
patternedRecurrence projection. The Account calendar module owns operations,
shared-event projection and classified account errors. Recipient DTOs stay in
`types.rs`. The recurrence codec consumes `bifrost_types::RecurrenceRule` for
validity and typed BYDAY/UNTIL; it decides only Graph expressibility and
DTSTART anchoring. A trailing empty RRULE part is malformed, consistently with
the shared grammar. Leap-second UNTIL is valid shared syntax but Unsupported
by the Graph date-time projection.

## Bounded Graph auxiliary decoding and writes

EWS streaming frames have a local 1 MiB byte limit. The decoder copies transport
chunks in bounded pieces and refuses oversized complete or partial frames through
its existing malformed-stream failure path. An Outlook user expects a broken
push response to lose its session rather than exhaust the mail client's memory.

Extended-property clears use the same batch::LIMIT chunk owner as typed message
PATCH/move writes, with absence accepted per leg. Local numbering, parent etag
eviction and earlier committed effects survive later-envelope failure. Delta
etag observations apply in wire order, so removal followed by re-addition retains
the new validator. Public-folder inventory termination returns immediately;
only the successful path emits Done.

Shared-mailbox merge compares addresses ASCII-case-insensitively and retains the
first spelling, with configured addresses first. Calendar recurrence weekday
projections share Sunday-first Graph and RRULE name tables. WKST is already
validated by the shared grammar; its text-only accessor still needs a fallible
Graph-name projection. Public-calendar EWS GetItem hydration has its own named
20-item local bound, independent of the Graph JSON batch limit; fixtures consume
that same bound.

Resumable upload completion is accepted only after the submitted chunk reaches
the full payload length. A premature success is a provider contract violation,
because users expect a successful attachment upload to contain every byte.

Public-folder change polls emit exactly one terminal event: failure emits
`Terminated` and returns; successful completion emits `Done` with its
checkpoint, or `CaughtUp` with it when the cycle certifies (see "EWS
public-folder rebaseline").
Cursor decoding retains `ProtocolMismatch`, `FutureVersion`, `RetiredVersion`,
`Malformed` and `ScopeMismatch` at the account error boundary. The first
four currently share account schema recovery; readable scope mismatches retain
the scope restart policy.

### Blob range admission and absent message subjects

`account/blob.rs` admits ranges only for a decoded File locator, independently
of caller-supplied `BlobHandle::capabilities`. Item, Reference, Ews, EwsItem and
Unknown locators refuse OpenBlobRange before transport or non-byte-stream warnings.
File locator ranges remain usable with stale false capability hints. Locator kind
is provider routing metadata, not authentication or cryptographic provenance;
Graph still validates the requested resource. Gmail's JSON/base64 attachment API
and JMAP's current transport hook refuse ranges independently of handle hints.

`AccountOperation::skips_absent_target` owns the absent-subject ruling described
in `reference/types.md`. Bulk flags/moves/destroy and PIM message PATCH/move apply
it to 404 answers, including message-scoped NotFound during validator preflight.
After an ambiguous REST move 404, the routed by-id source read must confirm
message absence before the move is filed as skipped. An explicit folder
refusal, an extant source or a failed probe preserves the original move error.
An Outlook user expects to see a failed move when their mail is still present.
Unsupported public-folder routes are refused before those observations.
Public EWS move refusals use the separate EWS verdict rules above. Missing
destinations are errors. PIM read-modify-write resolution skips vanished subjects
without shifting a surviving message's routing id. A 404 invalidates its cached
validator and contributes no committed partial-effect step. Property-clear absence
continues to be accepted as an already cleared property, also without a committed
write. Single-operation Result doors return Ok for skips without claiming Applied.

## Caller-owned page cursors

Every paginated Account surface accepts and returns the shared `PageCursor`.
`paging.rs` owns one versioned `GraphPageCursor` envelope with disjoint surface
variants for contacts list/search, directory search/groups/expansion, event
range/search, and mail thread/message search. Provider positions retain their
walk-specific data inside that envelope: admitted links, skip counts, directory
mode, event-search criteria with their Search API offset or local link,
public-folder positions and mailbox-aware mail state.
Directory mode belongs to the contact/directory walker. There is no bare-link
fallback or acceptance of untagged legacy payloads. Every decode checks the
version and surface before interpreting its position, and URL positions still
pass origin admission before bearer use. Refusals use
`AccountError::invalid_page_cursor` with Protocol::Graph. An enterprise Outlook
user expects an unrelated or stale saved page to reload only that walk, without
searching another collection or resetting durable sync state.

The envelope (version 2) is also bound to the ACCOUNT that minted it: an
`owner` field the decode compares before interpreting the position, so a
cursor from another account is refused before any URL is admitted. A `/me`
nextLink continued under another account's bearer would otherwise walk that
account's mailbox from a foreign position. `GraphAccount::page_owner` is read
once at open (`GraphClient::page_owner`): the Graph API base, the bearer's
user object id, the factory client's mailbox route key (`me` or the shared
mailbox id) and the object id that route resolved to. For a factory built on
a shared-mailbox client the profile path is `/users/{mailbox}`, which names
the mailbox and not who authenticates, so the bearer subject is read through
an explicit `/me?$select=id`. The engine `AccountId` is deliberately not the
identity: what a position means is decided by who the server authenticates,
so a label reused for another login refuses while two labels on one login
share. The open-time read rests on the `TokenSource` contract that a source
serves one principal for its lifetime.

Exchange public-folder positions (public calendars and contacts over EWS)
bind `public_page_owner` instead: `page_owner` plus a random per-handle
nonce. EWS can authenticate with an independent Outlook token source and a
separately configured endpoint, neither of which has an identity readable
here, so those positions continue only on the handle that minted them and
restart paging after a reopen.

Known limit: a configured shared mailbox is identified by its routing key
(usually its address), as it is for every other operation on the handle. If
that address is reassigned to another mailbox between pages, a cursor
(including a mail search cursor whose pinned mailbox set still matches) can
continue across the reassignment; a fresh walk would start on the new
mailbox. Resolving every configured mailbox's object id at open was declined
as N extra round trips for a case the rest of the handle does not detect
either.

## Discovery degradation evidence

A shared mailbox denied during cursor-scope discovery is reported through
`WarningKind::ScopeSkipped` with `ErrorScope::Owner` and the originating
classified error. Primary and accessible shared mail continue. An Outlook user
can inspect the failed grant without mistaking the missing share for an empty
mailbox. Outlook service configuration refusals retain
`OperatorOverrideReason::OutlookConfiguration` and support-only detail.

Contact and event updates and conditional deletes pass caller-version admission
through `MutationConcurrency::gate_version` before reads or writes. The advertised
atomic door and the native If-Match guard must both hold; users expect a
versioned write never to silently become an unconditional write.
Update admission precedes contact validator reads and event recurrence-content
reads. A declaration omitting the specific update door refuses a caller
version before I/O. Unversioned updates
retain their existing immediate-read guards.

## Credential-safe provider error exports

Graph response diagnostics retain status, typed provider codes, header names
and captured body sizes. Provider messages, nested messages/dates, raw bodies and
arbitrary header values are omitted. Header and innerError correlation ids use
bifrost-net's shared shape checks before export. Hand-written response and
innerError Debug omit raw evidence. Enterprise users need escalation ids without
exposing credentials that an error response may echo. Classification still uses
the original status and typed signals.

EWS SOAP faults export their typed fault category, and malformed XML and provider JSON decoding export fixed labels. Raw fault details and parser prose remain available internally without entering account diagnostics.

Autodiscover and per-id Exchange id translation omit server descriptions from
all diagnostic tiers, including primary-cause detail. Native codes pass through
`bifrost_net::account_error::correlation_id` before export; translation retains
its typed Graph signal only for an admitted code. Autodiscover contradictory
answers use a fixed label rather than interpolating server fields. Classification
still reads the original wire evidence. Enterprise users expect support consent
to protect credentials echoed by the provider.

# bifrost-graph public folders

This page covers opt-in Exchange public folders, which Graph REST cannot
address: discovery over Autodiscover and EWS, the watermark and keyset poll
model with its deletion baseline, repair and the `CaughtUp` certificate,
hydration and item kinds, and the read-only public calendar and contact
doors. Writes that touch a public folder are on
[mail-writes.md](mail-writes.md).

Every public-folder path, reads included, needs an EWS-enabled deployment.
Microsoft is retiring EWS in Exchange Online and has announced no Graph
replacement for generic public-folder item access; on-premises Exchange keeps
EWS. Public folders are poll-only and mail-only for sync; non-mail folders
stay visible in hierarchy metadata.

## Discovery

With `with_public_folders(scope)`, `discover_cursor_scopes_inner` calls
`public_folder::discover_public_folder_scopes` after the mailboxes:

1. Resolve hierarchy routing through `GetUserSettings`.
2. Browse from `find_folder("publicfoldersroot")` with hierarchy headers;
   `child_folder_count > 0` re-enters the worklist, bounded by a `visited`
   set and a browse-step cap.
3. Gate on `effective_rights.read`.
4. Per folder, resolve the content mailbox: `get_folder`
   `PR_REPLICA_LIST` GUID -> `construct_replica_smtp` ->
   `discover_content_mailbox`.

Neither Autodiscover leg may drop a folder, because both depend on optional
Exchange machinery, and dropping meant zero public containers:

- No `PublicFolderInformation` (absent, failed or malformed):
  `hierarchy_routing_fallback` anchors the browse on the account's own
  mailbox, a real identity that becomes the owner `PrincipalId` on every
  item, so it is never empty.
- No content routing for a folder: `content_routing_or_hierarchy` uses the
  hierarchy routing the browse succeeded with.

A root `find_folder` failure is fatal to the leg; a sub-folder failure skips
that subtree.

`seed_and_scope` always seeds the routing map (the content routing the
cursor payload stores) and the metadata map (display name, `FolderClass`,
parent, effective rights) under one `PublicFolders` lock, and emits a
`CursorScope::Folder` only for a pinned mail folder (`IPF.Note` or a
dot-separated subclass). Non-mail folders keep their
`ContainerContentClass`; `HierarchyOnly` emits no scope. Both maps are
filled synchronously inside `SyncEngine::attach`'s discovery call, so they
are populated before `containers_list` runs; neither may be deferred. Rights
are advisory at discovery (the live `ErrorAccessDenied` is authoritative)
and are projected onto `Container::rights`.

`GraphAccount::public_folder_discovery_complete` is true only after a pass
browsed the whole hierarchy with no early exit, skipped subtree or step-cap
truncation. It starts false on every open and resets at the start of each
pass.

### Missing routes

A tagged public id with no routing entry is refused locally, and never falls
back to REST. Before a complete discovery pass the refusal is
`ConcurrencyConflict` with `Unsent` evidence (refresh state), so an encoded
identity survives a reopen and stays visible rather than being declared
deleted by a REST 404. After a complete pass the route is gone, and the doors
answer not-found with `Unsent` evidence
(`graph_error::unroutable_public_resource_error`), so a vanished item or
collection stops retrying:

| Door | After complete discovery |
|---|---|
| Message hydration (`fetch_ews_outcomes`, `pim::hydrate`), attachments | `NotFound(Message)` |
| Public contacts | `NotFound(Contact)` on `ContactCollection` |
| Public calendars | `NotFound(Calendar)` on the tagged calendar |
| Public-folder inventory | `NotFound(Mailbox)` under the cursor scope |

Collection refusals keep their collection scope and the kind agrees with
`ErrorScope::resource()`. The unroutable refusal carries
`AbsenceEvidence::Local`. A resumed changes poll keeps the routing in its
cursor and does not consult the discovery map; live EWS errors decide whether
the folder is gone, and lost rights surface as `ErrorAccessDenied`, which
quarantines that scope through `ews_shared_scope_error`.

## Public-folder cursor

The payload is the whole sync state: `folder_id`, `PublicFolderRouting` (the
cold-resumable `X-AnchorMailbox` / `X-PublicFolderMailbox` pair), a
`DateTimeReceived` watermark, the `last_full_scan_at` throttle clock, and the
admitted-mail baselines: `live_ids`, `live_versions` (ChangeKeys) and
`live_flags` (complete flag observations).

`public_folder_changes_stream` runs an incremental `find_items` since the
watermark (emitting `Updated` plus a folder `Added` membership), then a
deletion scan throttled to `FULL_SCAN_INTERVAL_SECS` (3600). Every complete
scan reconciles the admitted mail projection:

| Observation | Emits |
|---|---|
| Retained id, changed ChangeKey or flag observation | `Updated` |
| Admitted item now absent (proved by probe) or non-mail | `Destroyed` |
| Newly admitted mail item, even below the watermark | the object and its membership |
| Excluded item disappearing | nothing |

Incremental admissions join all three baselines before checkpointing, so a
later scan does not re-emit them, and only emitted arrivals replace
observations during an incremental poll, keeping pending in-place changes for
the next complete scan. An incomplete scan applies nothing and stays due, but
does not hold back a complete incremental poll; it warns the operator.

Change memberships name only the polled folder. Inventory and membership
discovery keep the content mailbox's `Owner` annotation beside the folder
membership, but it is not emitted as an independent scope
change: only an Account cursor covers `Owner`, Graph exposes collection
cursors, and an uncovered membership would select no cursor for
invalidation. An enterprise user expects a public-folder change to refresh
the folder that owns it.

### Keyset walk

`fetch_live_items` reads the folder in two keyset segments: rows carrying a
`DateTimeReceived`, ordered on it, and the rest (`Not Exists`) ordered on
`DateTimeCreated`. Every page is a fresh ascending `>=` query from offset
zero asking for 1,000 rows (Exchange's per-response limit), the next bound
one second before the last wire row's sort time. Offset paging would let an
insert and delete between requests shift an unread row behind the reader,
and a degraded folder's watermark would then pass it for good. The step-back
absorbs comparison precision; incremental admission is judged against the
persisted watermark: a row after it, or at it with an id not already among
the boundary ids, is admitted, a row below it never (that is the full scan's), and a
standing watermark keeps its boundary ids. With no watermark yet the poll is
unrestricted, so ids already in `live_ids` are skipped. A strictly exclusive watermark would lose same-timestamp arrivals; an
inclusive one without the ids would replay them.

A full page packed inside one step-back window (a bulk import stamping 1,000
rows within a second) cannot move the bound, and falling back to offsets
inside it would reopen the same tear. `window_walk` reads that window on a
second keyset: the internet article number (`PR_INTERNET_ARTICLE_NUMBER`,
`0x0E23`), each page a fresh offset-zero query restricted to numbers at or
after the last read, so a tie at the cut is re-read. Every row of such a page
must carry one number, ascending, at or after the bound, and each non-last
page must end past the previous one; the window's unnumbered rows are read as
their own partition, which must fit one response. The window's two ends are
the exact `>=` restrictions the outer walk resumes on, so window and segment
partition the rows at whatever precision the server compares. An enterprise
user expects a bulk-imported folder of tens of thousands of posts to sync and
repair, not to stop at the crate's limit on every poll.

The walk ends as the crate's limit (`Internal(LimitExceeded)`) on a window
the article number cannot page (unnumbered rows over one response, a
response's worth of rows sharing one number, an unnumbered row on a numbered
page), a row without a readable sort time, or 1,000 pages across both
segments. Every page must account for its rows (one response, one root,
every supported row parsed with an id, no id twice), and a last page must
hold every row `TotalItemsInView` counts; otherwise the reply is malformed.

The walk never skips a row that stays in the folder with an unchanged sort
time, since every page is a fresh query. It can miss a row that left the mail
projection and returned while the walk passed it, or one that entered
during the walk, and it can repeat a row; it never invents one. Unverified
against live Exchange: every item has a `DateTimeCreated`; sort times do not
change, and `DateTimeReceived` is not gained or lost, while a row stays; an
ascending `>=` sort on either field is consistent across queries within the
step-back; and the article number is unique, fixed while the item stays,
projected, sortable and restrictable as an integer.

### Deletion probes

A listed row is evidence; an absence is only a candidate. Repeats collapse
to the first row, and rows of one id that disagree on mail-ness, or a row
without a class, settle nothing. Every tracked id (the prior baseline plus
this cycle's admissions) the scan did not settle is point-read with an IdOnly
`GetItem` (`EwsClient::item_presence`) before the reducer runs:

- A correlated `ErrorItemNotFound` or a non-mail answer is `Destroyed`, and
  withdraws the id's same-cycle `Updated` and `Added`, so the consumer is
  never sent to hydrate a deleted item.
- A mail answer, a classless answer, or a malformed or uncorrelated reply
  keeps the id tracked with the observations it had.
- Any other probe failure terminates the poll and nothing from the cycle
  applies.

Reading not-found as deleted rests on public folders granting read per
folder, never per item, in a cycle whose `FindItem` on that folder just
succeeded under the same routing. A torn listing must never make a live post
vanish, and a post deleted elsewhere must leave view at the next scan. Every
candidate is probed every scan, so a mass purge costs one point read per
removed item.

For a tracked item not listed, the probe also reads its class and
`ParentFolderId`. A different parent proves departure even if the move kept
the item id. Missing parent evidence for mail leaves the probe undecided.
Mail still in the folder gets a flag read-back, which checks its parent again
in case it moved between the two reads, and is decided only when that
read-back carries a ChangeKey and complete flags; the probe compares them
against the baseline
and emits `Updated` on a difference. A kept item without complete evidence
is refreshed, keeps its prior ChangeKey and clears its flag observation. An
`ErrorInvalidPropertyRequest` on the read-back (the item changed class
between reads) leaves the probe undecided.

### Flag observations

The cursor stores only complete flag observations: a read bit, a known flag
status and readable categories (`get::ews_complete_flags`). An item whose
flags were never completely observed is unknown, and its first complete
observation emits `Updated`. A listed tracked row with incomplete flags emits
`Updated` on every such scan, even with an unchanged ChangeKey, and its
baseline stays unknown so the next complete row can correct the refreshed
view: an Outlook user expects read changes to show when `FindItem` keeps
omitting the read bit. EWS is not proven to move the ChangeKey on per-user
read state in a public folder. A scan row whose ChangeKey went unobserved
keeps the prior key, so the next keyed scan still reports an update made
meanwhile. Cursors whose flag hashes were stored under the obsolete
`live_flags` field name have that field ignored, so their tracked items
refresh once; those hashes could stand for a missing read bit.

`FindItem` requests flag status and categories and observes read state when
the default shape supplies it. EWS inventory and polling use the same
provider-state hash as REST inventory.

### Baseline cap and encoding

`live_ids` is capped at `PUBLIC_FOLDER_LIVE_IDS_CAP` (100,000), sized for
public folders of tens of thousands of posts. Above it the baselines empty
and the folder degrades to additions-only with one scoped `Warning` (see
[sync/errors.md](../sync/errors.md)). A degraded folder cannot promise
deletions, mail-to-non-mail retirement, sub-watermark admission, in-place
edits or deduplication of scan additions. The scan that takes it back under
the cap emits every row it lists (it cannot tell which ones the consumer
missed), keeps that cycle's poll admissions tracked, and leaves the next poll
due to scan. A folder at the cap that keeps an unsettled id degrades like any
over-cap folder.

`DateTimeReceived` is not a modification signal, so an in-place edit that
keeps the received time is invisible to the incremental poll; it surfaces at
the next complete scan, up to `FULL_SCAN_INTERVAL_SECS` late, and not at all
while degraded. Closing that needs a different watermark field
(`LastModifiedTime`) or a different model.

The consumer re-persists the cursor at every checkpoint, so the baseline is
one deflate-compressed record per id (id, ChangeKey when known, complete
flags when known), stored as one `z1:`-tagged string in `live_ids`. Writing a
string where an older build expects a list makes a rolled-back build refuse
the cursor rather than read an empty baseline. Cursors with the older
`live_ids` / `live_versions` / `known_flags` vectors still read. A compressed
baseline beside a non-empty legacy vector, or one that does not decode
(unknown tag, bad base64, inflating past its bound, trailing data, a
truncated record, a repeated id, more ids than the cap), fails as `Decode`
and recovers like any undecodable cursor.

## Repair and the CaughtUp certificate

EWS public-folder rebaseline repairs the tagged folder's mail edges with the
installed cursor's routing, at any size up to the baseline cap. It reads the
folder with the same keyset walk as the live full scan, which supplies the
repair entries, the new watermark and the deletion baseline. No EWS read
lists a larger public folder at one state: `FindItem` caps a response at
1,000 rows, `SyncFolderItems` excludes public folders, and no folder-wide
fence is documented. An enterprise user expects a folder of tens of
thousands of posts to repair; a single-response repair would leave every
folder over 1,000 rows owed for good.

The repaired cursor's first live poll scans at once. It destroys every
baseline id the scan omits and a probe proves gone, and admits every listed
row the baseline lacks, below the watermark too. The residual is a row the
consumer holds that leaves the mail projection and returns while the walk
passes it: the repair's `End` removes it and the first poll gives it back.

The repair returns no cursor, warns and completes degraded, leaving the
demand owed, when the walk:

- lists a row it cannot settle (no item class, rows of one id disagreeing on
  mail-ness);
- lists a mail row without a ChangeKey;
- exceeds the baseline cap.

Known non-mail classes stay outside the mail projection and are recorded in
the rebased cursor, but are kept out of the inventory warning lane, where
the engine reads a warning as incomplete coverage; a folder that also holds
contacts or tasks can still repair. Repair admits rows with incomplete flags
with an unknown flag baseline.

A live poll ends in `CaughtUp` only when it observed every change kind
through an instant sampled before its first request:

1. The incremental poll completed.
2. The deletion scan completed.
3. Every row the scan left unresolved is a tracked id a probe decided (an
   unresolved untracked row may be a live arrival the scan dropped).
4. Every listed mail row carried a ChangeKey and complete flags.
5. Every deletion probe decided.
6. The cursor is continuous (`PublicFolderCursor::continuous`).

A repair sets `continuous`; degrading over the cap clears it until the next
repair, as does a tracked id with no recorded ChangeKey, because either
baseline can absorb a change the consumer never got. Every other cycle ends
in `Done`. Outlook users should see an up-to-date status only once the poll
accounted for changes through its frontier. `Account::cursor_continuity_lost`
answers `!continuous` (same decode and scope match as `rebaseline_domain`,
`false` on decode failure), so a repaired folder whose cursor later loses
continuity is reopened and swept again. A folder that cannot be certified
keeps the account demand owed and its scope repair retried. Every poll emits
exactly one terminal: `Terminated` on failure, else `Done` or `CaughtUp` with
its checkpoint.

### Observations handed to the consumer

The certificate covers scan-based reconciliation: every difference between
the baseline and what the cycle observed after its frontier is announced.
The baseline alone cannot see a state the consumer fetched in between: a
hydration that returned an intermediate read state which reverted before the
next scan, under an unchanged ChangeKey, leaves baseline and listing equal.
Graph sees what it fetched, not what the consumer applied or in what order,
so the comparison belongs to the consumer.

A complete scan therefore hands over, as `Change::Observed`, the fingerprint
a `Metadata` hydration of the item carries (`ews_fingerprint`, one builder
for both), for every listed mail row with a ChangeKey and complete flags that
the cycle did not already announce, tracked or not, and for every kept
probe's read-back. The consumer compares it against what it applied and
re-reads only what differs, so an Outlook user sees the server's read state
within one scan interval without rehydrating the folder. An account-side
hydration ledger would record fetches, not application, and a dropped stream
or reordered result would defeat it; re-announcing every row would rehydrate
the folder every interval.

## Hydration

A public item is a raw EWS `ItemId`, so `public_folder.rs` mints
folder-qualified ids (`foreign::encode_public_item_id`) in inventory and in
the poll's emissions. `get_stream` splits each chunk with
`partition_ews_ids`: a public item goes to `fetch_ews_outcomes` (one
`GetItem` per item, since routing headers differ per folder), the rest to
the Graph `/$batch`. Both arms land in one `Batch`, so the consumer sees one
outcome per id of a completed chunk. `message_hydrate` makes the same split
through `pim::hydrate::ews_read_folder`.

`hydrated_from_ews_item` projects into the REST arm's shapes: `Metadata`
(the inventory-entry projection) for body-bearing projections, since
`GetItem` returns a parsed HTML body and not RFC 822; `FlagsOnly` with
version `Unavailable`, because the caller-versioned flag door refuses public
items; and one blob handle per attachment. The typed `Message` projection
keeps the folder-qualified id, maps `BodyPreview` and the HTML body, tags the
folder as the only membership, and has `Importance::Normal` and no
`thread_id`, which EWS's message shape does not report.

### Flags over EWS

An EWS `FlagsOnly` success is the whole modelled flag state in the REST
vocabulary: `\seen` from `IsRead`, `\flagged` only for `FlagStatus`
`Flagged` (`Complete` is not flagged), one `category:` token per category.
Every `GetItem` shape asks for `item:Flag` and `item:Categories`; the
`FlagsOnly` shape (IdOnly with mail flag properties and `ItemClass`)
explicitly asks for `message:IsRead`. The parsers record each property as
evidence (`ews::Observed`: absent, one valid value, or malformed) and never
fail a response over it, because the same parsers serve contact, calendar and
body reads. Strictness lives at the projection (`get::ews_complete_flags`):
an absent read bit is `Protocol(MissingField)`; an unusable read bit, an
unknown status or malformed categories are `Protocol(ParseFailed)`. EWS omits
a property with no value, so absent `Flag` means not flagged and absent
`Categories` means none. The typed projection reads an unknown read bit as
unread, as REST does; the inventory fingerprint hashes the raw evidence.

`GetItem` must answer exactly one completed item, a direct child of `Items`,
with one direct `ItemId` equal to the requested id, or the read is
malformed: both doors wrap the answer in the requested id, so a read-back
could not catch a different item otherwise.

### Item kinds

`EwsItemKind` (domain) is separate from `EwsItemShape` (request). Classes
match exactly or by dot-separated subclass:

| Class | Kind |
|---|---|
| `IPM.Note`, `IPM.Post`, `IPM.Schedule.Meeting` | Mail |
| `IPM.Appointment` | Calendar |
| `IPM.Contact`, `IPM.DistList` | Contact |
| anything else, unknown `IPM.*` included | Other |

A missing class is never invented as `IPM.Note`. Mail admission requires a
Mail class and a message, meeting or `PostItem` wire kind; posts are the
native messages of public folders, and their shape asks for `IsRead` and
leaves out recipient fields. Rejected classes join the operator warning,
deduplicated per walk and suppressed by the cursor after the first. Poll
watermarks, boundaries and baselines use only admitted items. Enumeration
uses the class-specific default shape plus common `item:` properties, never
unconditional `message:` properties.

Both hydration doors check the returned item before projection, `FlagsOnly`
and cache hits included: non-mail is a per-id `Unsupported(Hydrate)` or
`Unsupported(HydrateMessage)`; no empty `Message` is minted. The bounded
class cache is a request-shape hint only, refreshed by walks and pruned on
destroys. An unknown item gets a class-neutral `GetItem`. If a neutral
`Metadata` answer identifies mail and omits `IsRead`, hydration retries once
with the mail shape, and that second answer supplies the whole projection so
the read bit and ChangeKey match.

EWS `ErrorItemNotFound` on a correlated `GetItem` is not-found with
`AbsenceEvidence::Ambiguous` for every kind the mapper serves, since the same
answer can mean denied access. Hydration reports the item not found, but
`permits_absence_inference` refuses it, and with it the sync destroy
read-back, so a delete that went unanswered stays unconfirmed. An endpoint
HTTP 404 is account-scoped.

### Reply threading

`FindItem` and full-shape `GetItem` read `PidTagInternetMessageId`,
`PidTagInReplyToId` and `PidTagInternetReferences` as class-neutral extended
string properties, so mixed folders and a cold class cache need no extra
request. Inventory and metadata hydration carry the Message-ID and reply
headers; typed hydration carries the reply headers. Missing or ambiguous
evidence leaves the field empty; References keep wire order.
[FindItem](https://learn.microsoft.com/en-us/exchange/client-developer/web-service-reference/finditem-operation)
can truncate streamable properties, so a listing can carry less threading
evidence than a detail read. Outlook users expect replies linked to their
parent posts.

### Attachments

Public attachments route through `open_blob`: the locator holds the
folder-qualified message id, `GraphBlobKind::Ews` fetches through SOAP
`GetAttachment` (base64 inline, so no range support) and
`GraphBlobKind::EwsItem` yields the `BlobNotByteStream` warning.

## Public calendars

`calendar_public.rs` follows the public contact routing pattern. After the
REST walk, `calendars_list` appends discovered readable public folders of
class `IPF.Appointment` or a subclass; pins do not restrict listing. Public
calendars have every write flag false, and create, update, delete and RSVP
refuse `Unsupported(operation)` before any request, a REST patch targeting a
public calendar included. Every typed calendar door dispatches on the tag
before REST id decoding.

`events_in_range` uses `FindItem` with `CalendarView`. Exchange expands
occurrences and exceptions and hides masters; a master in the response is a
contract violation. Each instance keeps its own native `ItemId`, which
`event_get` sends to `GetItem`; the id includes occurrence data
([identifier format](https://learn.microsoft.com/en-us/openspecs/exchange_server_protocols/ms-oxcext/087b58b5-6e78-45ec-acd3-7dbac7346aed),
[recurrence expansion](https://learn.microsoft.com/en-us/exchange/client-developer/exchange-web-services/recurrence-patterns-and-ews)).
Hermetic tests pin distinct occurrence and exception ids; no live round trip
is claimed.

`CalendarView` has no offset. A non-final response, or one reaching the
250-row cap, is discarded and its window bisected, left child first, both
children sharing the boundary. The versioned JSON cursor binds the native
folder, the original bound strings and zones, and the bounds' 100 ns ticks
(required: two passes of a fall-back hour share a string and zone, and the
ticks also bind the viewer zone through planned floating bounds), plus
pending windows, accepted ids awaiting delivery, seen ids and the request
count. Stable instance ids deduplicate events spanning windows. Accepted ids
drain in caller-sized pages and are hydrated through `GetItem` in chunks of
20, at most four concurrent, in submitted order; that is a local bound, not a
claim about EWS throttling. Only the absence of both pending windows and
pending ids means exhaustion; an empty page may carry a continuation.

Bounds are integer ticks; finer input is malformed. Offset timestamps and
local times with a resolvable IANA or Windows zone are accepted through
`resolve_time_zone`. A still-capped indivisible window fails as
`Internal(LimitExceeded)`, as does a walk past 10,000 `FindItem` requests or
100,000 seen ids. Hydration `GetItem`s are not counted, since they are linear
in what is walked. Pages are a live view: an instance and its master are two
reads, so a series edited between them can key an instance on a clock the
series no longer has; the next read derives it again.

`EwsClient::get_calendar_items` is a typed multi-item funnel: transport
errors, SOAP faults, malformed documents and response-count mismatches abort
the request, and a sole error response to a multi-id request is a general
failure. Per-item application errors and kind, identity or projection
failures name that item in `Page::failed_ids` and the cursor advances past
it. Responses correlate in
[EWS request order](https://github.com/OfficeDev/ews-managed-api/blob/master/Core/Requests/GetItemRequest.cs),
and every success checks its native identity and `CalendarItem` kind and
`IPM.Appointment` class. A non-calendar result is `Unsupported(EventGet)`.
Errors carry `ErrorScope::Event` with the tagged id, so `ErrorItemNotFound`
is `NotFound(Event)`.

### Projection and occurrence keys

The projection has subject, start and end with original zone ids, exclusive
local all-day dates, location, organizer, attendees and response status,
text body with preview fallback, UID and change key, cancellation,
sensitivity and free/busy. An occurrence's `OriginalStart` becomes
`recurrence_id` on the series clock, never the row's own `StartTimeZone`.
Hydration therefore reads each instance's master through
`RecurringMasterItemId` (IdOnly plus kind, `StartTimeZone`,
`IsAllDayEvent`), one extra `GetItem` per chunk holding instances, inside the
same chunk future. The key is the original instant's wall clock in the
master's zone, or its date when the master is all-day. A timed master's
bounds are projected as wall clocks in their own zones with the instant
attached.

Organizer and attendee mailboxes with SMTP or omitted routing types
project as email addresses. For other routing types, the projection keeps
existing scheduling URIs verbatim. When EWS supplies an opaque address,
the projection percent-encodes it and uses the lowercase routing type
as the URI scheme, with `x500` for `EX`. Rows need a usable address.
Outlook users expect to see who organized the meeting and who was invited,
including people with Exchange-only addresses.

A master lookup that fails as a request, or answers with an error other than
`ErrorItemNotFound` or `ErrorAccessDenied`, fails the read and leaves the
cursor replayable. A master gone or denied, or naming no resolvable zone or
all-day mode, delivers the instance keyless with `recurrence.incomplete`: an
Outlook user expects the meeting shown even when its series link is lost. An
instance with an unreadable `OriginalStart` is delivered the same way
without reading the master. Expanded instances carry no RRULE. All-day UTC
boundaries are converted to the item zone before taking dates; an unresolved
zone is refused.

### Public event search

Scoped search uses indexed `FindItem` with an escaped OR `Restriction` of
substring, ignore-case `Contains` over subject, location and body; an empty
query enumerates. It returns singles and masters without expansion, and
masters project their recurrence through the Graph RRULE mapping. Results go
through the batched `GetItem` funnel and the local text matcher, honouring
`include_cancelled`; only matched events count toward the limit. Search reads
no master (an instance row is delivered keyless and `incomplete`).

The cursor binds folder, exact query and cancellation policy, and keeps
pending ids, the next offset and a cumulative 10,000-request budget.
Candidates are hydrated in whole 20-id chunks sized to the open result slots;
matches past the limit go back to the front of the pending ids. One call
issues at most 16 logical EWS requests and then returns what it has with a
continuation; a fresh call consumes at least one page or id. A missing or
stalled offset is `Protocol(ContractViolation)`, never exhaustion.

## Public contact books

`contacts/public.rs` is the read-only public contact leg. After the REST
folder walk (recursive through `childFolders`), `address_books_list` appends
discovered readable folders of class `IPF.Contact` or a subclass;
`HierarchyOnly` and pins govern sync, not listing. Every public book has all
write flags false, and create, update and delete refuse
`Unsupported(operation)` before any request, a REST patch targeting a public
book included; a create or update names `UnsupportedReason::ContainerKind`
with no field violations, since no payload edit makes the book writable.

Dispatch uses the tag before REST decoding, independently of routing-map
membership. Native ids and `ContactProvenance` stay bare. Public contact and
event ids need nonempty folder and item components with exactly one
separator; anything else is `Request(Malformed)`.

`contacts_list` requests contact properties over `FindItem` with the
content-mailbox headers. The JSON cursor binds the folder and, for search,
the exact query; it keeps the indexed offset, and search cursors keep the
consumed wire-row count when the limit stops inside a page. A non-final
response must supply a strictly advancing `IndexedPagingOffset`, an empty
projected page included. The offset counts wire rows, skipped distribution
lists included, so no estimated total is reported.

`ews/contacts.rs` projects display name, emails, phones (native keys as
labels), company and job title, and addresses. Email entries keep
`RoutingType`: only SMTP (any case) is emitted; with no attribute the value
must parse with `email_address` (the SMTP crate's parser, no display-name
syntax). EX, X400, unknown or empty routing types are omitted, with a counted
`skipped_email_addresses` warning and no addresses logged. Given name plus
surname is the display-name fallback. `contact_get` asks for the text body
through `GetItem`; photos are not projected. `GetItem` checks identity,
`Contact` wire kind and `IPM.Contact` class; anything else, distribution
lists included, is `Unsupported(ContactGet)`. Errors carry
`ErrorScope::Contact`, so `ErrorItemNotFound` is `NotFound(Contact)`.

`ContactCard` has no group shape, so distribution lists are skipped with a
counted `skipped_dist_lists` warning; no person card is invented. Scoped
`contact_search` uses the same projection and paging with an OR
`Restriction` of substring, ignore-case `Contains` over display name, given
name, surname and email addresses 1 to 3; an empty query enumerates. Limits
count projected contacts.

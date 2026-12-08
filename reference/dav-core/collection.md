# DAV collection kernel

This page covers the collection machinery both DAV `Account` impls call:
the `Dialect` binding, resource paging with watermark cursors, filtered
queries and their degrade, multiget fan-out and failure settlement, sync
scopes and snapshot cursors, observation decisions, establishment seeds and
lifecycle. Each dialect's hooks and query inputs are on its own page
([caldav/account.md](../caldav/account.md), [carddav.md](../carddav.md)).

## Dialect and kernel

`bifrost_dav_core::collection::Dialect` carries the multiget element and
namespace, data property, content type, file extension, cursor magic and
payload version, object type, protocol identity, item and skipped-scope
constructors, href resolution, parsers and PUT replay policy. Each protocol
binds one marker in `dialect.rs`. `DavProtocol` stays the dispatch and status
policy value; the trait adds collection syntax and account identity without a
second status ladder.

`DavCollectionClient<D>` borrows the `DavDispatch`, with its credential gate,
meter and any request guard. It owns the 50-resource multiget chunks, the
ordered four-leg buffer, raw filtered-query classification, whole-query
filter degrade, result settlement and conditional CRUD. `ResourceListing`,
`FetchedResource`, `MultigetReport` and `MultigetFetch` are the shared result
types; the dialect parsers keep semantic local aliases. `QUERY_HREF_PROPS`
and the 250-resource default page size have one definition.

`DavCollectionAccount<D>` is a stateless kernel. It owns discovered-scope
construction, routing and coverage, cursor encoding and validation,
listing-to-snapshot construction, establishment, inventory and change-stream
envelopes, resource paging, failure-lane settlement and relocation
([writes.md](writes.md#relocation)). Protocol hooks supply snapshots and
changes.

## Href identity

`DavHrefKey` (`dav_href_key`, `same_dav_url`) is the equivalence two hrefs
are compared by: host case, a redundant default port, query identity,
trailing-slash handling, and path segments compared as percent-decoded bytes.
Encoded valid UTF-8 matches its literal spelling, and distinct invalid UTF-8
octets stay distinct. Keys index comparisons only; cursors, hydration and
inventory keep the native spelling. Within one identity bucket, exact
spelling matches pair first, so previously published aliases keep their own
ETags; the raw-string comparison is only that tie-break.

## Paging

Range, search and list lanes page hrefs before hydrating. Candidates are
sorted and deduplicated by `DavHrefKey` (`sorted_candidate_hrefs`), because
the cursor is local, every page re-runs the remote request, and DAV
guarantees no multistatus order: slicing raw order let an unchanged result
set come back permuted, skipping some resources and serving others twice. One
deterministic original href is kept for hydration and the cursor, and an
enterprise user sees one row per resource.

`next_cursor` is a watermark: the href of the last resource served, compared
by key, so a spelling change between requests cannot repeat or skip a
resource. A resource filed before the watermark between pages cannot displace
the unserved remainder; one filed after it is served later. An absent cursor
is the start; an empty payload is corrupt and refused, not read as a restart.
`slice_after_watermark` holds the two edge rules: a zero page size is an
exhausted page with no continuation (never one naming its own watermark,
which loops a cursor-following consumer), and a watermark past every key is
an empty final page that spends no multiget. An explicit limit is honoured
however large; an omitted one is the 250-resource default. The page counts
resources, so a CalDAV page can carry more items than resources. A short or
empty page that still carries a cursor is normal.

The cursor is bound to its walk. `encode_watermark_cursor` writes a versioned
payload (`dav-page-2:`) with a `walk_criteria` digest (SHA-256 over the owning
account, the operation and the walk's inputs) beside the href. A continuation
under other criteria, an unversioned or retired `dav-page-1:` cursor, or
bytes that fail the UTF-8, prefix, digest, separator or nonempty-watermark
checks is refused (the watermark itself is not authenticated) with `AccountError::invalid_page_cursor`, the
restart-paging signal. The lane and page size are not bound, so a mid-walk
degrade keeps the cursor. Without the binding a cursor reused under other
inputs continued a different walk from a foreign href.

The owning account is the absolute `current-user-principal` URL discovery
resolved at open (`page_owner`), hashed first. Two principals can share a
collection URL and see different members, and a user whose saved page belongs
to another login expects the list to reload. The principal rather than the
engine `AccountId` is the identity: a label reused for another login refuses,
two labels on one login share, and a principal that changes across reopen
restarts paging. This holds because one `DavDispatch` and one credential serve
both discovery and collections, and a credential serves one principal for its
lifetime (the `TokenSource` contract). Each dialect lists its criteria
inputs on its page.

## Filtered queries and the degrade

Filtered lanes ask the server for `QUERY_HREF_PROPS` (`getetag` and
`resourcetype`, so collection responses are excluded) and never the data
property, which made every page cost the whole matching result set. The answer is a
`FilteredHrefs` (matched, or the server will not run this filter) and then an
`HrefQuery` (candidate hrefs, the 207's refused hrefs and the worst degraded
leg). Dialects supply only the query body and the parser turning their 207
into hrefs. The server filter is a prefilter that may be generous; the local
match over the hydrated page is the authority, because narrowing locally only
loses false positives while the reverse direction drops matches silently.

`filter_unsupported` decides when to degrade to an unfiltered depth-1 listing
instead of failing:

- **400, 501**: degrade.
- **405**: the server refuses the REPORT method itself; failing would refuse
  a sync the unfiltered PROPFIND would serve.
- **403 naming** `supported-filter`, `supported-collation`, `valid-filter` or
  `supported-report`: degrade.
- **Bare 403**: not degraded, being far more often a permission refusal whose
  `NoPermission` must survive.
- **401**: never degraded; a stale credential must reach the consumer as a
  reauthorize signal.

A leg reporting the filter unsupported degrades the whole query, not one
property: answering from the properties a server happened to accept would
narrow a search with no signal. The degrade lane, the filtered lane and an
empty search produce the same `HrefQuery`, which is what keeps one cursor
valid across a mid-walk degrade.

The candidate leg's 207 classifies through `classify_207`
([multistatus.md](multistatus.md#whole-body-classification)): a wholly
refused query is an `Err` with that status's recovery, and a partly refused
one serves the page with the refused hrefs on `failed_ids`.

## Multiget and settlement

Multiget is chunked and text search runs one REPORT per property, each leg
classified on its own. Legs run concurrently, bounded to
`MULTIGET_LEG_CONCURRENCY` per call and dispatched in order, so the merged
report and the surviving error do not depend on completion order. That bound
is a per-call policy for one input-sized fan-out; no account-wide DAV bound
exists because no server advertises one (bifrost-net's `ConcurrencyLimit` is
there if needed).

`DavCollectionClient<D>::fetch` folds transport, HTTP, parse and complete-207
failures into one `degraded` lane. Parsing is inside each leg's result, so a
malformed later body cannot discard earlier observations, and a wholly failed
later leg keeps earlier items. The worst recovery class (`worse_recovery`)
travels on `MultigetFetch::degraded` into `Page::skipped_scopes` as a
collection-scoped entry: `failed_ids` has no classification, so folding a 401
into it would keep the data and lose the reauthorize signal. A refusal with
nothing usable anywhere is still an `Err`.

The hydration path merges listing, transport and projection failures onto
`Page::failed_ids`, so a consumer can tell a transient failure from a remote
deletion. Ids appear in exactly one lane: `one_outcome_per_id` drops from the
failure lane anything that materialized in some leg, since per-property legs
can disagree about one resource. `failed_ids` is per page, re-observed on
every page, not a running tally. Dialect projections supply the native ids
or expanded event ids for final item order.

## Sync scopes and cursors

Discovery returns one `CursorScope::FolderType` per discovered collection,
qualified by the dialect's object type so collections stay distinct from IMAP
mailboxes and the other dialect when strings match. An empty home returns no
scope: a fabricated home scope would point every cursor at a 404. Scope
discovery uses cached URLs and sends nothing. Each collection has independent
cursors, inventory and change stream. Legacy bare folder and type scopes stay
accepted; a legacy type scope targets the default collection and reports only
a provider region rather than whole-type coverage. A failed standalone home
request fails the open, while a 207 home listing opens its healthy
collections and carries in `OpenedAccount::skipped_scopes` the refused
collections, unusable collection hrefs and advertised homes not equivalent to
the selected one: a user still sees accessible collections without losing
synced data from the ones the server refused. Topology for both dialects
declares the dialect family authoritative, with one `configured` namespace
whose disposition is complete or incomplete; an enumerated empty home is complete,
and partial discovery leaves it incomplete while still listing known scopes
under their absolute hrefs.

The cursor envelope is the dialect's magic (`CALDAVET1`, `CDAVCTAG1`) plus
payload version 2. The magic names the dialect; its suffix is not the schema
version. Version 2 records the request-relative native-id namespace, and a
version 1 cursor is refused as `SyncState(SchemaIncompatible)`, deriving
`Engine(SchemaIncompatible)` rather than a scope restart: only that directive
also deletes the backfill checkpoint, and without the re-walk backfilled
objects would keep their old id spelling. Payload headers open through
`OpaqueChangeState::open`, and `CursorDecodeFault::builder` classifies faults
(see [types/sync-vocabulary.md "Change cursors"](../types/sync-vocabulary.md#change-cursors)
for `PayloadVersion` and the decode fault rules). Entry counts are bounded by the remaining payload before allocation,
and trailing bytes are refused; `SnapshotDecodeError.kind` names the
structural fault.

The payload carries the collection URL. A folder-scoped cursor whose payload
names a non-equivalent URL is refused before polling as scoped
`SyncState(CursorInvalid)`, restarting that collection without clearing
unrelated state. The optional token is opaque storage; only the dialect hooks
read it, as a `sync-token` (CalDAV) or ctag (CardDAV), and one dialect's token
never stands in for the other's. The account kernel rebinds cursor
invalidation to the exact active cursor key, so legacy scopes and equivalent
spellings restart the scope the engine holds.

`bytes_in` on inventory and change batches comes from a stream-local
`DavByteTally` on the client's cloned dispatcher: each net send records a
`RequestByteCounter` before DAV decodes it, and each batch takes and clears
the tally. It counts fetched HTTP body octets, including token reads,
retries, redirect and 401 bodies, not decoded XML or an account meter delta.

## Observation decisions

`bifrost_dav_core::snapshot` holds `SnapshotEntry`, the codec,
`diff_snapshots`, `preserve_unobserved_entries`, `inventory_entry` and
`object_change`. The shared snapshot helper returns an `Observation`, and
only a complete observation advances the token:

- **Empty against populated**: an empty listing against a populated snapshot
  is no observation. Entries and the prior token are kept, protecting the
  user from losing a collection after a transient empty answer. A genuine
  delete-all is therefore never reported on this polling lane: it is
  indistinguishable on the wire.
- **Refused members**: a failed href is preserved, never destroyed. An
  initial snapshot with refused members carries no token, so the next poll
  repeats the listing.
- **Unreadable refusals**: reported per resource as not fetched, never as an
  empty success, with the local copy kept.
- **Spelling changes**: the diff and failed-href guard index `DavHrefKey`, so
  a listing that only respells an href keeps the existing native id.
- **Wholly unobserved**: keeps its historical entries until a real listing
  can reconcile them; the token does not advance. Observed preservation
  dedupes by `DavHrefKey`, keeping the first native spelling in sorted order.

Inventory entries carry ETag fingerprints (a protocol- and object-scoped
`ServerVersion`, or `Unavailable` with no tag), and inventory reports full
coverage of one collection. A listing with refused
members fails the inventory before any entry, coverage or checkpoint, through
the member status classification.

A live poll may certify a checkpoint-bearing `CaughtUp`; the conditions are
per dialect. A consumer rebaseline enumerates the installed cursor's
collection URL, legacy type scopes included: one complete listing supplies the
full-scope inventory and the baseline for the replacement change cursor. The
inventory page carries no checkpoint, and only a complete `Done` hands back
the replacement cursor, so the next poll can report deleting an href first
seen during repair. A member refusal terminates the repair.

A directory guard refusal at establishment, inventory or changes is
translated by the kernel into retirement of the original scope; the rules are
on [carddav.md](../carddav.md#directory-guard).

## Establishment seeds

`bifrost_dav_core::establish_seeds` overlaps cold establishments. The engine
establishes scopes one at a time, in attach and under the reopen lock, so an
account with many collections paid one snapshot after another. Once a second
distinct collection asks for an establishment within 60s of open (once per
opened account), the account starts the next collections' snapshots in
discovery order, at most four unclaimed at once, each claim starting one more.

A seed is the same snapshot the direct path builds, with the same
partial-member and token-withholding rules, taken once and only while its read
started at most 60s ago; a failed or expired seed falls back to a direct
fetch. A collection whose change stream has started polling on this account,
under any equivalent spelling of its URL, is never served a seed, so a
restart after token expiry always establishes fresh. `close` stops all seed
work, and a claim that loses to it sends nothing. A single scope's restart or
a retry of the same collection never speculates.

The trade: when two collections establish fresh beside many with stored
cursors, up to four of those are listed for nothing. The enterprise yardstick
settled it: reconnecting an account with dozens of shared collections should
not take one round trip per collection, and a routine token expiry must not
list the whole account.

## Lifecycle and unsupported methods

`push_lanes` is empty, and every lane passed to `push_stream` fails with
`Internal(AccountContract)`. `scope_lifecycle_stream` emits nothing and stays
pending until `close()`; `IdleLifecycle` releases its close mutex before
waking subscribers, so close is reentrant and repeated calls succeed. New
subscriptions through the closed gate terminate with `AccountClosed`.

Common mail, compose and settings refusals come from
`dav_unsupported_account_methods!`, stamped with the dialect's protocol;
domain-specific unsupported methods sit beside their supported counterparts.
Capabilities set `MutationReassertion::NONE`, as neither account has mail
bulk doors.

Shared assertions for multiget concurrency, partial HTTP and parse failure and
wholly malformed legs live in `test_support::collection`, instantiated by
both dialect suites with their real dialects and parsers.

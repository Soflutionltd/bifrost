# bifrost-carddav reference

`bifrost-carddav` is the standalone CardDAV contact account: a factory that
discovers a principal's address books and directory gateways, and an
`Account` impl exposing the shared contact primitives, bounded directory
search, and cursor-based sync of each address book. It sits on
`bifrost-dav-core`, which owns the dispatcher, credentials, the 207 reader,
write outcomes and the collection kernel; read [dav-core.md](dav-core.md) for
those. This page covers what is CardDAV's own.

## Public surface

The published items:

- `CardDavCredentials`: `bifrost_net`'s `HttpCredentials`; see
  [dav-core/dispatch.md](dav-core/dispatch.md#credentials).
- `CardDavConfig`: base URL plus credentials (`Debug` and `Clone`, no
  equality). `Debug` renders only the origin.
- `CardDavAccountFactory`: implements `AccountFactory`.

The raw DAV client and parsers are crate-private. The IMAP account composes a
CardDAV leg with `ImapAccountConfig::with_carddav(CardDavConfig)`, handing it
its own `AccountNet`. JMAP, Google People and Graph expose their own contact
primitives; calendars are `bifrost-caldav`.

## Module layout

The crate's modules:

- `lib.rs`: config, credentials, factory.
- `account.rs`: the contact-only `Account` impl.
- `client.rs`: `CardDavClient`, a newtype over `DavDispatch` with CardDAV
  bodies, and the directory guard it installs.
- `parse.rs`: the `PropSet`s `AddressBookProps` (`<addressbook/>`,
  `<directory/>`, privilege markers, `displayname`, `getctag`) and
  `ContactProps` (`<collection/>`, `getetag`, `getcontenttype`,
  `address-data`). `CardDavFailedResource` and `MultigetOutcome` alias the
  shared types. An `<addressbook/>` counts only inside `<resourcetype>`, as
  CalDAV's `<calendar/>` does, so one named inside `<D:owner>` or an extension
  cannot mint a phantom book.
- `vcard.rs`: vCard projection and writers.
- `dialect.rs`: the `Dialect` binding (`CDAVCTAG1` cursor magic).
- `capabilities.rs`: contact-only `AccountCapabilities`.

## Opening an account

`CardDavAccountFactory::open(account_id)` runs the shared principal walk
([dav-core/dispatch.md](dav-core/dispatch.md#principal-discovery)), then
`discover_addressbook_home` reads `addressbook-home-set` and
`directory-gateway` from the principal. A principal naming no home is
`Protocol(MissingField)`. `OpenedAccount::skipped_scopes` follows the shared
rules ([dav-core/collection.md](dav-core/collection.md#sync-scopes-and-cursors))
and also names a selected home that is an admitted directory, whose personal
enumeration is skipped. `open` delegates to `open_with_client`, so
the whole path runs against a scripted transport.

### Address books

`address_books_list` is a depth-1 PROPFIND on the home, keeping
`resourcetype` entries containing `addressbook`. The PROPFIND asks for
`current-user-privilege-set`, and `can_create_contacts`, `can_update_contacts`
and `can_delete_contacts` derive from it: an answered set naming no write
privilege is read-only, and an unanswered one is assumed writable, so a
consumer's capability gate does not pass a PUT the server will refuse. A home
with no address book collections yields an empty list, never a placeholder: a
home that is itself a book is already in the depth-1 answer, so empty means an
empty backend, which a consumer can reap rather than chase a phantom whose
writes 404.

The default address book is `Option<String>`, `None` for an empty home, for
the reasons [caldav/account.md](caldav/account.md#calendars) gives: a call
naming no book then fails locally with `Request(Malformed)`. Only
`contacts_list`, `contact_create` and `contact_search` reach the default;
`contact_get` and `contact_update` derive the collection from the resource
URL. Books and cards carry `ContactCorpus::Main`; CardDAV has no
auto-collected corpus.

## Directory guard

Directory gateways come from draft-daboo-carddav-directory-gateway-02, not
RFC 6352: `CARDDAV:directory-gateway` on the principal and the
`CARDDAV:directory` resourcetype marker. The plural href extractor reads every
successful gateway value against the effective response URL, with no
context-root fallback. Discovery returns home plus gateway URLs without
changing trust; admission happens after authenticated discovery
([dav-core/dispatch.md](dav-core/dispatch.md#credential-origin-admission)),
and HTTPS accounts refuse HTTP gateways. Only the principal's home-set and
gateway properties extend the origin set: a directory marker in a home listing
is searchable only when its origin is already trusted. Refused gateways do not
enable `directory_search`. Admitted URLs are sorted and deduplicated by DAV
URL identity.

Gateways are read-only lookup scopes, never personal books, defaults or sync
scopes. The refusal set is monotone: every advertised gateway and marked
directory at open (remembered even when admission refused it), plus every
directory marker a later home listing shows. Markers add exclusions and never
remove one until reopen, even if a later listing omits them. Tightening
personal access is safe live; widening credential trust or the searchable
surface needs authenticated rediscovery on reopen. Origin trust, search
gateways, capabilities, defaults and candidate sync scopes are open-time
snapshots, and scope discovery omits candidates that later join the set.
Principal-advertised exclusions are seeded before the first home listing, so
an admitted home inside a directory is not enumerated: it gives no personal
book or default, while directory lookup stays available.

Membership compares resolved URL ancestors by DAV identity (same origin,
whole path segments), ignoring queries, so a similarly prefixed sibling stays
writable. Two layers enforce it:

- **Preflight**: create destinations, update sources (before the GET),
  relocation destinations, delete targets, and personal `contacts_list`,
  `contact_get` and `contact_search` inside a directory return classified
  `Unsupported` before any request, cached and default ids included.
- **Per-hop guard**: the `DavRequestGuard` CardDAV installs at construction
  refuses every method and operation targeting a known directory, request URL
  or rebased `Destination`, redirected hops included. The one exemption is a
  `DirectorySearch` REPORT (typed method) whose target is exactly a gateway
  admitted at open; a GET, a gateway descendant or a later-observed directory
  is not exempt. New operations are protected without a list entry. Cloned
  clients share the live set, so a marker seen in one stream tightens every
  view.

A refusal has an `Unsupported` cause with `ErrorScope::DirectoryGateway { url }`.
A refused later hop is never sent and keeps `Acknowledged` evidence for the
answered redirect. If the write is unreplayable and an earlier redirect may
have followed a committed request, the error is `Protocol(PartialResponse)`
requiring reconciliation, with the refusal in its cause chain; replayable
requests keep `Unsupported`.

At establishment, inventory and changes, the kernel translates a directory
refusal into `SyncState(ScopeRevoked)` with the original cursor scope and
operation, deriving `Engine(DisableScope(scope))`: retrying or a different
strategy cannot make directory enumeration personal sync, and quarantining the
scope stops the walk without restarting the account. Inventory emits only
`Terminated`; changes emit no changes or checkpoint. Redirect evidence
survives, and a redirected directory URL never replaces the retired scope.
The snapshot preflights its collection before any request, and the per-hop
guard catches a directory learned from that very response before member
enumeration. A seeded snapshot rechecks the guard before answering `Ready`,
because the seed was read earlier and a marker seen since must still refuse
the book.

## Directory search

`directory_search` is enabled only with an admitted gateway; a false
capability returns `Unsupported` before cursor validation or I/O.
`directory_enumerate` is false, so an empty or whitespace query is
`Unsupported`. A supplied cursor is a local `Request(Malformed)`: the endpoint
has no paging. An omitted limit is 250; zero returns an empty complete page
locally. A capability with no admitted gateway returns
`Internal(InvariantViolated)`; opened accounts never build that state.

A query issues one depth-1 `addressbook-query` REPORT per gateway (RFC 6352
for the query, text-match and truncation): it asks for `address-data`, an
`anyof` filter over FN, EMAIL, N and NICKNAME with `i;unicode-casemap` and
`contains`, and `C:limit/C:nresults` set to the caller's limit. Filter
refusals (400, 405, 501, or 403 naming a filter precondition) return
`Unsupported`; other refusals classify normally. There is no
enumerate-and-match fallback and no local match.

A response-level 507 for the request URI inside the 207 is consumed before
per-resource classification, with or without
`DAV:number-of-matches-within-limits`: rows survive and `Page::truncated` is
true, never `QuotaExhausted`. A resource-level 507 classifies normally. Local
overflow past the global limit also sets `truncated`. Every result has
`next_cursor: None` and `estimated_total: None`; terminal does not imply
exhaustive. Unparseable cards, missing data and refused resources go to
`failed_ids`; email-less cards are skipped.

Results project to `DirectoryCard` with provider CardDav:

- **Email**: the preferred non-empty email is the key (lowest valid v4 PREF,
  or the v3 preferred flag, provider order breaking ties); other emails and
  phones stay in provider order.
- **Title**: the first non-empty TITLE in wire order.
- **Company and department**: the first structured ORG component, and the
  later non-empty components joined with `; `. Escaped semicolons stay inside
  their component.

Gateways fan out with at most four REPORTs in flight. Merge order is lexical
gateway URL, then response order, first wins; dedupe uses only the primary
email, trimmed and Unicode-lowercased. The limit is global. A failed gateway
is a `SkippedScope` naming `ErrorScope::DirectoryGateway { url }` while the
others stay usable (an empty success counts); if all fail, the worst recovery
error is returned.

## Contact doors

- **`contacts_list`**: a depth-1 PROPFIND of the book, paged by the shared
  watermark ([dav-core/collection.md](dav-core/collection.md#paging)), then
  `addressbook-multiget` (`Depth: 0`) of the page, re-sorted by `native_id`
  since a multiget answers in any order. `Account::contacts_list` takes no
  limit, so `CONTACT_PAGE_SIZE` (250) is fixed here; a caller-chosen size would
  be a signature change in `bifrost-types`. A card that will not parse goes to
  `failed_ids` (`partition_hydrated_vcards`).
- **`contact_get`**: a plain GET of the contact URL, the validator read from
  the `ETag` header and normalized as a multiget `getetag` would be. A
  multiget against a derived parent breaks on nested collections and split
  principal namespaces, and some servers reject absolute-URI hrefs in a
  multiget body. A missing resource is `NotFound(Contact)` built by
  `not_found_error`, which decorates the classified 404 with the contact
  scope, so its byte-count evidence and acknowledged attempt survive. An
  unparseable card is `parse_error` (`Protocol(ParseFailed)`, acknowledged),
  the server's fault. `contact_update` reads through the same path.
- **`contact_create`**: a vCard 4.0 PUT with `If-None-Match` to a UUID-backed
  `.vcf` path. The UID is the bare UUID; existing UIDs, including ones ending
  in `.vcf`, are kept verbatim on updates and moves so other clients keep the
  contact's identity, and no UID migration runs.
- **`contact_create_preflight`**: the create's pre-I/O preparation
  (`prepare_create`: book resolution, the directory refusal, field
  violations, then the encoder) with no request; it mints a UUID and discards
  it, so the later create uses its own identity. Dispatcher admission runs
  only when a request is sent, so a passing preview can still be refused.
- **`contact_update`**: fetches, applies `ContactPatch` and PUTs under the
  shared precondition rules
  ([dav-core/writes.md](dav-core/writes.md#validators-and-preconditions)).
  Capabilities advertise `MutationConcurrency::ExpectedVersion` for it and
  `contact_delete_if_version`. Another address book relocates through
  [dav-core/writes.md "Relocation"](dav-core/writes.md#relocation); since the
  contact id is the resource URL, a move gives a new id, returned in
  `ContactUpdated`. An in-place update returns the id passed; a later sync may
  spell the href differently.
- **`contact_delete`**: the shared DELETE rule
  ([dav-core/writes.md](dav-core/writes.md#delete)), with no validator.

### Contact search

Non-empty `contact_search` and `contact_autocomplete` run `addressbook-query`
text-match REPORTs over eight vCard fields, ADR included, asking for
`QUERY_HREF_PROPS` (no `address-data`), under the shared filtered-query rules
([dav-core/collection.md](dav-core/collection.md#filtered-queries-and-the-degrade)).
The query uses `Depth: 1`. `contact_matches` over the hydrated page is the
authority, through `hydrated_contacts_page`: it reads projected fields and
folds case with Unicode lowercasing, where `i;unicode-casemap` sees raw vCard
properties. `estimated_total` is the candidate count. The degrade lane, and an empty query, is the
depth-1 listing `contacts_list` takes. The href is also the `native_id`, so a
mid-walk degrade neither re-serves nor skips. The walk criteria are the
operation and book for `contacts_list`, and the book and query as sent for
search. A zero limit is answered after the cursor checks and before any
request, with no `estimated_total` and no discovery failures. This searches
the personal corpus only; directories are searched only by
`directory_search`.

### Unsupported doors

Mail, filter, blob, push subscription, calendar and settings methods return
`Unsupported` stamped `Protocol::CardDav`. A versioned relocation carries
`UnsupportedReason::ConditionalRelocation` within `Unsupported(ContactUpdate)`.

## vCard projection

Parsing uses caldata's `LineReader` for RFC 6350 unfolding (exactly one
leading WSP), then `split_content_line`, which handles quoted parameter values
with `:`, `;` and `,` and keeps every TYPE value (caldata's `get_param` keeps
only the first). vCard 3.0 bare-parameter shorthand (`EMAIL;WORK:`) reads as a
TYPE value. A malformed body (unterminated quote, missing value, invalid
UTF-8 in a folded run) is a `VCardParseError`: on `failed_ids` in bulk lanes,
`parse_error` on single reads. A present-but-empty value is indistinguishable
from absent.

The writer splices: preserved lines are re-emitted byte for byte on their
physical line groups, and only new lines are folded (the 75-octet budget
reserves the continuation space). The VERSION line picks the emitted forms:

| Field | vCard 4.0 | vCard 3.0 |
|---|---|---|
| Preferred | `PREF=1` | `TYPE=PREF` |
| Inline photo | `PHOTO:data:image/<t>;base64,...` | `PHOTO;ENCODING=b;TYPE=...` |

Field rules:

- **Groups**: `item1.EMAIL` and `item1.X-ABLabel` prefixes are carried onto
  rewritten EMAIL, TEL and ADR lines, so an Apple Contacts label stays bound.
- **Preference**: the lowest valid v4 ordinal within each EMAIL, TEL or ADR
  group is the shared primary flag; ordinary labels use TYPE.
- **ADR**: maps to `ContactAddress`; po-box and extended components lead the
  ordered `street` vector rather than being zeroed. Separately supplied
  formatted postal text has no mapping and is refused before I/O with indexed
  `FormattedUnsupported` violations. A label made only of empty TYPE values,
  or containing the reserved `PREF`, is refused with `LabelUnsupported`. Both
  are `UnsupportedReason::DataRepresentation`, so a user can correct the
  fields without losing address text or changing the preferred entry.
- **ORG and TITLE**: the first non-empty TITLE in the same group as the
  current ORG (ungrouped lines share a default group) fills that
  organization's title. Other titles become organizations with empty names,
  so each job title survives an edit; the writer emits them as TITLE lines,
  adding a group when one follows a named organization with no title. ORG's `;` structure
  is preserved, but `ContactOrganization.name` joins components, so the writer
  cannot tell a literal semicolon from a separator.
- **N**: the create path emits a minimal `N` (mandatory in 3.0).
- **PHOTO**: both inline forms are read; the last decodable value wins and
  malformed ones are ignored. A `photo` patch replaces or clears the inline
  form, a `photo_url` patch the URI form; untouched PHOTO lines keep their
  parameters and folding. Reads report `ContactPhotoState`: `Absent` when no
  PHOTO holds inline data (a URI-only PHOTO is `photo_url`), `Present` for the
  last decodable one, `Unavailable` when a PHOTO was neither a URL nor
  decodable and none was.

Value encoding follows the shared content-line rules
([dav-core/multistatus.md](dav-core/multistatus.md#content-lines)): TEXT (FN,
N, UID, EMAIL, TEL, ORG, TITLE, ADR components, NOTE) through `text_value`,
TYPE parameters and the 3.0 PHOTO TYPE hint through `param_value`. URI values
have no escape form: the PHOTO URI goes out verbatim through `uri_value` (a
comma or semicolon stays bare, as RFC 6350 requires), and the 4.0 inline
media type sits unescaped in the `data:` URI; both refuse every ASCII control,
line breaks included. The reader still unescapes a PHOTO URI, which is
lossless because a valid URI has a backslash only percent-encoded.
`vcard_from_create` and `vcard_from_patch` return a `VCardWriteError` naming
the field, which `write_error` maps to a local `Request(Malformed)`.

## Address book sync

Each discovered book is one `CursorScope::FolderType` with `ObjectType::Contact`
([dav-core/collection.md](dav-core/collection.md#sync-scopes-and-cursors)).
`discover_topology` reports one namespace in the `carddav` family, key
`configured`, under the shared completeness rules
([dav-core/collection.md](dav-core/collection.md#sync-scopes-and-cursors));
an advertised directory used as the home is also incomplete, because personal
enumeration is skipped.

`establish_initial_cursor` builds a hybrid cursor from the book URL, the
collection `getctag` when present, and a sorted href and etag snapshot.
`contact_snapshot` takes a `CtagSource`: `Collection` reads the selected
collection at depth 0, asking for `getctag` and `resourcetype` so a directory
marker reaches the guard before the listing is sent, and `Known` spends no
request. Establishment and inventory use `Collection`, so the request scales
with one book, not the home. Overlapping establishments use the shared seeds.

`changes_stream` first runs a ctag short-circuit: a depth-0 `getctag`
PROPFIND (`collection_ctag`), issued whether or not the prior cursor had a
ctag. A match emits an empty batch and carries the cursor; otherwise the
known ctag goes to the snapshot as `CtagSource::Known` (the poll resolves the
ctag at most once, so a changed-ctag poll costs two round trips), and the poll
diffs hrefs and etags under the shared observation decisions. A server that
omits the tag leaves `None` and falls through to the listing. An initial
snapshot with refused members has no ctag, so polls repeat the listing rather
than short-circuiting; an incomplete poll keeps its prior ctag and retries
while the remote ctag differs. CardDAV has no `sync-collection` lane.

A live poll certifies a checkpoint-bearing `CaughtUp` after a fresh matching
ctag or a complete listing and diff; refusals and empty listings the diff
treats as unobserved yield no frontier. A rebaseline's replacement cursor
starts without a ctag, so its first poll compares hrefs even if the tag
matches the one sampled before the repair listing.

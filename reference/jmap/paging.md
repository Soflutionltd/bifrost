# Caller-owned page cursors

This page covers the page cursors the crate hands to callers of mail search,
contact listing and search, and calendar range and search: their formats, how
each binds its account and criteria, how a continuation is checked, when a
walk ends, and what a refused cursor means. Engine change cursors are on
[sync.md](sync.md#cursor-envelope).

## Refused cursors restart paging

Malformed, retired and out-of-range page cursors are caller state errors:
`Request(Malformed)` with `RequestCause::InvalidArgument`, field
`page_cursor`, built by `AccountError::invalid_page_cursor`. The recovery
class is `ClientBug`, so the engine takes no action and derives no
schema-clear or scope restart. The `page_cursor` field is the consumer
contract: a consumer seeing it restarts that walk from page one without
surfacing an error, as an Outlook user whose saved search page went stale
after an upgrade expects the results to reload, with durable mail and sync
checkpoints intact. A moved result set is `ConcurrencyConflict` instead.

The crate has one persisted payload codec in `sync/page_cursor.rs`, with a
positional variant for mail search and an anchored variant for the contact
and calendar walks. Each entry point refuses the other variant, contact and
calendar refuse each other's query method, and older formats (bare integer
positions, the shared `2:` tag, `pim-3:` and `search-3:` payloads without a
criteria binding) are refused: an Outlook user expects a wrong-collection
cursor to restart paging rather than skip objects.

## Criteria binding

`page_cursor::walk_criteria` binds a walk's selection inside one account:
SHA-256, hex, over the JSON of the query as sent minus its paging fields, plus
any client-side selection applied after hydration (event search's
`include_cancelled`); page size is not part of it. Two address books, two
calendars, two ranges or two searches can share an anchor id and a state
string, and a server may number query states from one counter, so without it
a cursor from one walk resumes another. A cursor minted under other criteria
is refused. Hashing keeps literal search text out of the persisted bytes, but
an unkeyed digest of a low-entropy query is guessable, so it is no
confidentiality guarantee.

## Mail search cursors

Mail search (`pim/search.rs`) is positional:
`search-4:<criteria>:<position>:<queryState>`, qualified with the searched
account, the primary's included; an unbound cursor is refused. The criteria
cover the filter after dialect translation, the fixed sort and
`collapseThreads`, so a cursor replayed with another filter, or across thread
and message search, is refused. The decode settles format, owner and tag
before the filter is built, so a retired cursor is refused even where its
filter no longer translates; the digest is compared after the build, before
any request.

Both the account and the `queryState` are needed because a bare position
means nothing without them: the order is account-scoped, and `Email/query`
recomputes the order per call, so page 2 under a moved state slides the
window, duplicating one hit while dropping another. A moved state is
`ConcurrencyConflict`, `Retry(AfterStateRefresh)` ("repeat the search"),
never silence: it is neither the caller's bug (one delivered message moves
the state) nor terminal. `SyncState(CursorInvalid)` is unavailable here,
since it requires an `ErrorScope::Cursor` and a search page cursor is not an
engine cursor scope. A negative position is refused like a malformed cursor.

### Verified search cursors

Client-verified attachment-name search (see
[search.md](search.md#client-verified-attachment-name-search)) uses a
`verify-1:` cursor: JSON of the criteria, the universe position, the universe
`queryState` and the emitted thread ids. Its criteria bind the universe
query, the original filter, the provider query, the surface and the matcher
rule.

## Contact and calendar cursors

The contact and calendar walks (`ContactCard/query` behind `contacts_list`
and `contact_search`, `CalendarEvent/query` behind `events_in_range` and
`event_search`) share one implementation in `sync/page_cursor.rs` and differ
only in id type, query builder and diagnostic wording, supplied through the
`PageKind` trait. They use an anchored, state-pinned cursor because their sort
properties can change.

The payload is `pim-4:ContactCard/query:` or `pim-4:CalendarEvent/query:`
followed by a JSON array, `[anchor, queryState, criteria]`. JSON, because a
JMAP id and a `queryState` are both opaque and may contain any delimiter
character. The persisted cursor wraps the payload in the walked account's
native accountId with the owner codec (`bind_account` / `unbind_account`),
for the user's own account as for a colleague's, since the same anchor and
state strings can occur in two accounts. A cursor bound to another account,
or unbound, is refused before I/O.

- A first page sends `position: 0` and captures the response's
  `queryState`. A continuation sends `anchor` with `anchorOffset: 1` (RFC 8620
  section 5.5) and no position, so churn behind the cursor cannot shift the
  window.
- The anchor alone is not enough: an item that moves from ahead of the anchor
  to behind it is returned twice, and one that moves the other way is never
  returned, while the anchor stays where the server says. So the state is
  pinned too.
- `verify_query_state` compares the served state with the pin before the
  total, before minting a successor and before hydration, unconditionally,
  including on an empty or apparently final page. A mismatch is
  `ConcurrencyConflict`, `Retry(AfterStateRefresh)`, and the call returns
  `Err` with no items, no successor and no hydration `/get`.
- The successor anchors on the last query-result id, never a post-hydration
  survivor, so a page whose every hit was dropped (by the cancelled filter,
  the scoped membership recheck, the range overlap predicate or hydration)
  still names where the server continues.
- An anchor with no pinned state, or an empty anchor id, is refused like a
  malformed cursor: honouring one is the unchecked paging the pin exists to
  end.
- `anchorNotFound` on an anchored page is `ConcurrencyConflict`, since an
  item deleted while a consumer pages is ordinary activity. On a first page,
  which sent no anchor, it stays `Protocol(ContractViolation)`.

The refusal prevents silent acceptance of an inconsistent continuation; it
does not recover the lost results, and it does not guarantee termination: a
busy query can move the state on every attempt, as for mail search. A restart
re-reads earlier pages, so the consumer replaces its prior result set or
deduplicates ids. A stable `queryState` pins the ordered id list only; the
hydrated properties can change underneath it, and an unrelated property edit
need not move the state, though RFC 8620 section 5.5 lets a server invalidate
conservatively.

The Email inventory walk differs on purpose: it tolerates query-state churn
(see [sync.md](sync.md#email-inventory)), because `receivedAt` is immutable
and the change cursor seeded before inventory covers what moves behind the
anchor. Contact and calendar lists sort on mutable properties and have no
change replay.

## Ending a walk

Every walk sets `calculateTotal: true`. When the server answers with a
`total`, `position + served == total` ends the walk. When it omits `total`,
which `calculateTotal` permits, each walk continues until an empty page: every
nonempty page mints a successor whatever its length.

Two other termination tests are unsound:

- Ending the walk on an absent `total` would truncate at page one against
  such a server and report the truncation as completion.
- Page fullness is not a completion test. RFC 8620 section 5.5 does not
  permit an arbitrary short non-final page (a server that clamps the limit
  must return the limit it used), but an absent `total` is no evidence of
  completion while a conforming empty page is conclusive, and fullness would
  also have to trust a `limit` echo a server may omit.

Continue-until-empty is sound for the anchored walks because the cursor names
the last id of a nonempty page, and for the positional search because the
successor position is the server's `position` echo plus what it served. It
costs one extra round trip when a `total`-less server's last page ends exactly
at the end.

### Envelope validation

All three walks validate the envelope before any termination test and refuse
`Protocol(ContractViolation)`, `ProviderContractViolation`, on:

- a negative echoed `position`, since the response field is an UnsignedInt
- a nonempty page with `position + served > total`: `position` indexes the
  first id and `total` is the list length, so the last id is at
  `position + served - 1`, and reading `>` as completion would lose results
  silently
- in the anchored walks, an empty id where a continuation anchor would go
- in mail search, a positive continuation whose response does not begin at
  the position sent, or a successor position that fails to advance
- in the anchored walks, a continuation page that contains its own anchor:
  `anchorOffset: 1` means strictly after, and under a pinned, unmoved state
  re-serving the anchor is re-serving the window

`ProviderContractViolation` is chosen over `ConcurrencyConflict` and
`Request(Malformed)` because both of those invite a restart, which re-issues
the identical request to the identical broken server and spins. An empty page
is exempt from the content rules: with no first id there is nothing for
`position` to index, so a position past the end of an empty page ends the walk
normally. Comparisons are in `u64`, so an out-of-range `total` is compared
rather than read as absent, and an overflowing position is caught rather than
saturating into a false completion.

The pinned state makes a server that omits `total` and ignores `position` or
`anchor` detectable: it has asserted one stable finite list, so a walk that
does not advance under an unmoved state is a contract violation. What stays
undetectable is a server that advances positions and anchors correctly while
inventing an unbounded stream of new ids, the same exposure any consumer of an
unbounded query has.

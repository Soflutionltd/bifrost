# Search

This page covers IMAP message and thread search: filter compilation and the
raw provider query, page cursors and resume, discovery gaps and per-folder
skips, attachment search, and native and snapshot thread handles. The SEARCH
result readers are on [protocol.md](protocol.md#search-results).

## Surfaces

Message search runs `UID SEARCH` across selectable folders, with
`SearchFilter::In` restricting the folders. Thread search is advertised only
with `THREAD=REFERENCES` and runs `UID THREAD REFERENCES UTF-8`, flattened
in preorder with an explicit stack (dummy parents omitted, so a deep reply
cannot exhaust the call stack), returning snapshot thread ids with folder, UIDVALIDITY and member UIDs; each
surface keeps its own charset handling. `search.rs` owns filter compilation,
provider-query validation and paging; `search/attachment.rs` evaluates
filters with an attachment leaf.

Account-wide search re-LISTs a stale folder registry before taking its folder
snapshot, continuations included. A failed refresh fails the search with its
own operation context, so an enterprise user never receives apparently
complete results from a known stale folder set.

## Compiling a filter

Account filter compilation keeps typed operands and Boolean grouping through
`SearchPlan`; typed string operands reach the wire through
`CommandWriter::string`, so an enterprise user searching message text gets the
same bytes searched whatever the connection encoding.

Structured recipient search (`SearchFilter::To`) is a disjunction of typed
`TO`, `CC` and `BCC` keys on both surfaces: an enterprise user searching for a
recipient expects messages where that person was copied to appear too.

### Provider queries and blank operands

A nonblank `SearchRequest::provider_query` is trimmed and structurally
validated, replaces an `ALL` plan, and is otherwise conjoined with the
structured filter by IMAP implicit AND; a blank one is ignored. A
`SearchFilter::ProviderQuery` leaf takes the same raw criteria under the same
validation, trimmed and wrapped in one group so a multi-key operand stays one
operand of the surrounding `OR` or `NOT`; a blank leaf is `Request(Malformed)`.
The escape accepts IMAP SEARCH syntax, not Sieve, and keeps arbitrary
extension grammar.

`validate_provider_query` refuses an unquoted `{n}` or `{n+}` marker (and so
`~{n}`) as `Request(Malformed)`: a literal is the one place the encoder lets a
CRLF through inside criteria, and refusing it keeps every account caller's
CRLF off the wire. A `{4}` inside a quoted string is data. The connection
surface differs: raw `SearchCriteria` from `From<String>` or `From<&str>`
keeps caller literals
([connection.md](connection.md#caller-written-literals-in-raw-criteria)).

Every other blank typed operand is refused on the tree as written, before any
of it compiles (`refuse_blank_operands`): a blank `From`, `To`, `Subject`,
`Body`, `Labeled` or attachment name, because `SUBJECT ""` is a substring
search matching every message and could widen a stored rule that moves or
deletes mail. `In` is refused only when empty, literally or after decoding: a
whitespace-only folder name is legal IMAP and is searched as that folder.

## Paging and cursors

Every page call re-runs the search (`search::SearchPager`), so the cursor is
a position, never an offset: an offset into a re-run result skips the
boundary survivor whenever an earlier result is expunged between pages. The
walk is ordered by folder (`MailboxName::cmp_account_order`, display name
with canonical wire octets and mode breaking ties) and then by key UID
ascending (the message UID; for threads, the lowest member UID), and a
continuation resumes strictly after the cursor's position. Folders
before the cursor's are not searched again, and once one item past the page is
known no later folder is searched. Page size can change during a walk.

The cursor is an `imapsearch4:` envelope binding the structured filter, the
provider query, the result surface (threads or messages) and the message view
of the whole walk to the position, whose field is `imapsearch1:` plus the
canonical `imap4` or `imap3` id of the last position. The structural binding
is versioned with the envelope; representation changes need refusal or a new
version. Cursors for filters with a recipient leaf bind to the three-header
semantics, and filters with an attachment `Name` bind to its matching rule,
nested filters included.

| Cursor | Answer |
|---|---|
| undecodable, or outside the `SearchFilter::In` restriction | `Request(Malformed)` with `InvalidArgument { field: Some("page_cursor") }` |
| `imapsearch1:` to `imapsearch3:`, or an older binding | the same `page_cursor` signal |
| another view than the account's | the same, as a whole, before any folder or UID floor is consulted |
| changed UIDVALIDITY on its folder | `SyncState(CursorInvalid)` with `RestartScope(Folder)` |

The `page_cursor` signal (`AccountError::invalid_page_cursor`, shared with
JMAP) restarts only the caller's walk from page one. A view check comes first
because the cursor certifies every folder before its position, even when the
boundary folder is gone. An enterprise user changing a query expects fresh
results rather than a continuation through another query, and one whose
folder was rebuilt expects it refreshed and the search repeated against fresh
identities; an old UID is never replayed against a new generation.

A zero limit ends the walk with the empty terminal page (no items, no cursor,
no `estimated_total`) after the plan and the cursor's binding and restriction
checks, before any checkout; the cursor folder's UIDVALIDITY is not
consulted. `estimated_total` is set only when one call enumerated the whole
result from the start, and any gap or skip suppresses it. Not promised: items
moved, or folders created or renamed, behind the cursor are not returned, a
thread whose membership changed between pages may repeat under a new id or
be passed, and the folder order is not a stable snapshot when mail or folders
change.

## Gaps and skips

Both surfaces include the retained mail discovery gaps on every page,
continuations included: failed NAMESPACE, failed shared-prefix LIST, and
shares excluded by a reported ACL without lookup and read rights. Folder
restrictions filter known folder and namespace gaps; unknown account-wide
gaps stay visible. DAV collection gaps do not affect mail search.

Both surfaces record in `Page::skipped_scopes`, per folder:

- permission denial and scope revocation
- mailbox disappearance
- an incomplete search reply: a `Protocol(MissingField)` during execution,
  including a FETCH that answered a UID without its requested BODYSTRUCTURE,
  or a negated attachment criterion whose ESEARCH answer cannot establish
  membership

Healthy folders continue: an enterprise user expects to find healthy mail
and see which folders could not be searched. Runtime skips keep the folder
cursor scope and classification on every later page, the final page
included, deduplicated by scope with discovery gaps (a later per-folder
refusal of the same scope appears once). Provider support diagnostics stay on
the page that observed the failure. Checkout and authentication, missing
selection data, transport, query, unsupported commands, framing and cursor
epoch failures still fail the call, so the user can see why the search
stopped.

## Attachment search

No IMAP SEARCH key sees MIME part headers or parameters, so
`SearchFilter::Attachment` (compiled to a `Has` node) is evaluated from
BODYSTRUCTURE, never as a `BODY` search:

1. A filter with a `Has` leaf compiles to a tree whose attachment-free
   subtrees are each one SEARCH.
2. Per folder, the universe is one SEARCH of an over-approximation (every
   `Has`, and every negation over an attachment subtree, widened to `ALL`),
   conjoined once with the provider query.
3. `Has` leaves come from a chunked `UID FETCH (UID BODYSTRUCTURE)` over the
   universe.
4. The tree is evaluated as set algebra, `Not` complementing within the
   universe.

Because `NOT` complements, an omitted match under an odd number of local
`NOT`s would surface as a hit the filter excludes. A criteria leaf at
negative parity, combined across every occurrence of the same leaf before the
command is issued, is read through `into_membership`, and a flagged answer
leaves that folder visibly skipped. The universe and positive leaves stay
best-effort, since `AND`, `OR` and the universe restriction are monotone and
an omission there can only hide a hit.

FETCH observations aggregate per requested UID over the whole command. A UID
with no response was expunged and leaves the universe, so it never surfaces
through a negation; a UID answered without BODYSTRUCTURE fails the folder
rather than reading as "no attachment"; out-of-set or unsolicited responses
are never results (one naming another UID only wakes the folder). The leaf
SEARCHes are not one atomic snapshot.

### Matching

Matching is `parts::attachments_match`:

- **`Any`**: the message has any attachment entity.
- **`Name`**: a case-insensitive substring of the decoded filename; empty or
  whitespace-only is `Request(Malformed)` at compile time. Each character is
  lowercased independently in both operands, so a substring with uppercase
  sigma matches anywhere in a word.
- **`MediaType`**: the shared `MediaTypePattern` rule (`type/subtype` or
  `type/*`). IMAP is the only provider that evaluates it.

An attachment entity (`parts::attachment_entities`) is any MIME node with
`Content-Disposition: attachment`, a filename, or an embedded message type,
including named `multipart/*` containers and a single-part root. Two kinds of
node are excluded: the outer root `multipart/*`, and a body resource, a
non-root direct child of a `multipart/related` (root by `start`, else the
first child) with a Content-ID and no `attachment` disposition, such as a
named signature logo. An enterprise user's paperclip does not count inline
images (Graph's `hasAttachments` excludes them), while an `inline` PDF under
`multipart/mixed` is a file the user attached, so disposition alone cannot
decide. BODYSTRUCTURE cannot show whether the HTML references the Content-ID,
so the rule errs both ways (an unreferenced file in a related part is missed;
a referenced image under `multipart/mixed` counts). It applies to all three
matchers, and a resource's own children are still judged.

Thread search with `Has` threads the whole folder and keeps each thread's
matching members (key: the lowest surviving member), so grouping is by the
folder's conversations; a `Has`-free thread search threads only the matching
messages. The two differ only in RFC 5256 dummy-pruning and subject-grouping
edge cases.

## Native thread handles

FETCH thread keys in inventory and PIM messages are redeemable,
account-scoped `imapnative2:<kind>:<key>` handles with no folder and no
UIDVALIDITY; OBJECTID takes precedence over Gmail's key. An enterprise user
sees one conversation across Inbox, Sent and All Mail and expects one thread
id on every message of it and a thread action that covers all of it, so the
same conversation has the same id in every folder and consumers may group on
it. Servers send neither key unrequested, so the inventory FETCH and PIM
hydration append THREADID when OBJECTID is usable and X-GM-THRID when
X-GM-EXT-1 is (`hydration::push_native_thread_attrs`); without either the
entry has no handle. Thread hydration is advertised with OBJECTID or
X-GM-EXT-1 as well as `THREAD=REFERENCES`.

Members are resolved at redemption by UID SEARCH
(`message_targets::resolve_thread_members`, a membership reader) in the
folders `native_thread_folders` picks: for X-GM-THRID the `\All` folder when
listed (labels are views of one store), else every selectable folder; for
THREADID every selectable folder.

| Action | Folders searched |
|---|---|
| hydration, flag changes | every such folder |
| removal | the source folder |
| copy | every folder but the destination |

A move resolves its removal set before its copy set, both before any write,
so nothing is removed that was not also copied. An empty conversation
hydrates empty and mutates nothing; a conversation with no member in the
removal folder is already satisfied. An epoch change between resolution and
the write is the shared stale-epoch refusal.

Search snapshot handles (`imapthread4`, and the historical `imapthread1`
and `imapthread2`) keep their explicit UID snapshot and are the fallback when
neither key exists. Their members keep the handle's view, so one of another
or unknown view is refused member by member.

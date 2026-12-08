# bifrost-graph search and directory

This page covers mail and thread search across the primary and shared
mailboxes, the KQL and OData query planning behind it, the organization
directory search with its address de-duplication, and directory groups.
Contact and event search are on
[calendar-contacts.md](calendar-contacts.md); the shared page-cursor envelope
is on [account.md "Caller-owned page cursors"](account.md#caller-owned-page-cursors).

A zero `limit` on every Graph search surface (mail, contacts, directory,
events, public folders) returns the empty terminal page after the local
checks and before any request (see
[types/mail.md "Zero-limit search"](../types/mail.md#zero-limit-search)).

## Mail search walk

Search uses `/messages`, or a folder's `/mailFolders/{id}/messages`, with
`$filter` or `$search` and `$top`. It walks the primary mailbox, then the
configured shared mailboxes in sorted routing-key order. The cursor
(`SearchCursor` in the page-cursor envelope) holds the current owner, that
mailbox's admitted next link, and the sorted mailbox set it was minted
against. The cursor is a position in a walk, so resuming against a
different set would skip a mailbox that now sorts before the position or end
early. A version mismatch, decode failure or set mismatch is
`Request(Malformed)` (`ClientBug`), and the caller re-searches from page one;
a search cursor holds no durable state. Unrecognised bytes are never reissued
as a URL.

The cursor also pins the search it answers (`query`: a private structural
rendering of the filter and the trimmed `provider_query`, not `limit`),
checked before the walk moves, since a next link carries its endpoint and
query and a next-mailbox position builds its first page from the resuming
request. A mismatch is `invalid_page_cursor`: a user who changes a query
expects fresh results. The lifted folder is a function of filter and owner,
so this one check covers folder scope. The binding has a KQL rendering tag,
bumped whenever an accepted request renders differently, so a cursor never
mixes two renderings across mailboxes. `query` and `returned` are required
fields, so older cursors are refused.

A shared mailbox that answers `Authorization(PermissionDenied)` is skipped:
the walk continues into the next mailbox in the same call and reports a
`Page::skipped_scopes` entry (scope `Mailbox { id }` plus the classified
error), so "no matches there" stays distinct from "never searched there".
Propagating the 403 would end every retry at the same position over one
revoked share. A transient failure there still fails the call (retrying the
cursor can succeed), and a primary 403 is terminal. The skip is a page report
rather than `ScopeRevoked`, because a search has no cursor scope to disable.

Shared message and thread ids are owner-qualified; primary ids are bare.
Thread search deduplicates `conversationId` per page. A hit without a usable
`conversationId` (null, which the CSDL permits, a non-string, empty, or
holding a routing separator) appears once per page in
`ThreadSearchPage::unplaced` under its message id, with a
`Protocol(ContractViolation)` scoped to that message; the page keeps its
other threads, continuation, `truncated` and skips. It cannot go in
`failed_ids` (the thread namespace is exactly what is unknown), its message
id is not a conversation, and failing the page would let a server that keeps
returning it block the walk; a user expects the match shown as a lone
message. A message the page also placed through another row is not reported.
Typed hydration applies the same check, so opening the match keeps it
outside any conversation.

Graph answers one `$search` with at most 1,000 results, then stops offering
a link. The cursor counts raw rows from the current mailbox (`returned`,
reset per mailbox). A `$search` mailbox that runs out at the ceiling marks
that page `truncated: true`, even when the cursor continues into the next
mailbox, since the cut part has no continuation; a consumer ORs `truncated`
across pages. Exactly 1,000 genuine matches read as possibly incomplete, as
Outlook's "there may be more results" does. `$filter` searches never set it.

## Query planning

Graph forbids `$search` with `$filter` and rejects `$filter` `contains()` on
sender and recipient (400), so a request sends one or the other. Any KQL-only
leaf at any depth (`filter_requires_search`: `From`, `To`,
`Attachment(Name)`, `ProviderQuery`) moves the whole filter to `$search`
(`kql_filter`); otherwise it stays `$filter`. A nonblank request-level
`provider_query` is folded in as an AND-ed `ProviderQuery` leaf after folder
planning, so it forces KQL and is screened as the leaf is; a blank one is no
query. The whole KQL always sits inside the quoted `$search` value, so a
`Subject` or `Body` beside it matches as KQL does.

Every operand is validated on the request as written
(`validate_search_request`), before planning could drop or lift it: a blank
`From`, `To`, `Subject`, `Body`, `Attachment(Name)`, `Labeled` or `In` (on
its native folder part) is `Request(Malformed)`, since KQL `subject:""` and
OData `contains(subject,'')` disagree and a sibling leaf can switch the
language.

Folder restrictions are planned per mailbox (`plan_for_owner`). Folder
identity is (owner, native id): against each walked mailbox an `In` naming
another mailbox's folder reduces to false and one naming this mailbox's
folder to its native id, then the tree is simplified; a mailbox ruled out
entirely is never requested. The first positive top-level `In` (after
flattening `And`) becomes the endpoint on both paths and exact repeats are
dropped; KQL has no folder property, but Graph searches a folder's own
collection. Any other `In` is `parentFolderId eq` on `$filter` and
`Request(Malformed)` on KQL. Two different folder strings are not an empty
intersection, because a well-known name and a native id can name one folder.

Constants fold before either compiler: an unbounded date range is true, an
empty `And` true, an empty `Or` false; a true disjunct makes its `Or` true
and a negated one rules the mailbox out. A compiler never renders a fragment
as nothing (it would vanish from an `Or` or become `NOT ()`) and refuses such
a constant if one reaches it.

| Leaf | `$filter` | KQL |
|---|---|---|
| `DateRange` | `sentDateTime` | `sent`, whole dates rounded outward where asserted and inward under an odd number of `Not`s, so rounding never excludes an exact match |
| `Labeled` | `categories/any(c:c eq ...)` | `category:"..."` (exact membership unverified) |
| `Attachment(Any)` | `hasAttachments eq true` | `hasattachment:true` (excludes inline attachments) |
| `Attachment(Name)` | not used | `attachment:` (Exchange word matching) |
| `Attachment(MediaType)` | `Unsupported` | `Unsupported` |
| `ProviderQuery` | not used | raw, grouped, double quotes escaped |

A date bound outside the representable range is `Request(Malformed)`, never
clamped. A `ProviderQuery` is `Request(Malformed)` when blank or when it
fails the shared `embeddable_raw_query` screen under `()`: parentheses nest
outside quotes, quotes close, and no backslash appears, since the wrapper's
escaping is not modelled and a trailing backslash would swallow the closing
quote. Generated phrases (`kql_quoted`) double a backslash, then escape a
double quote; both rest on a backslash-escape assumption no live probe has
confirmed.

## Directory search

`directory_search` queries the organization directory (`/users`), distinct
from the personal `/contacts` that `contact_search` scans. It selects
`displayName,mail,otherMails,proxyAddresses,businessPhones,companyName,jobTitle,department`
with `$top`, at tenant root regardless of the client's mailbox prefix. A
non-empty query uses `$search` ORing quoted `displayName:q`, `givenName:q`,
`surname:q`, `mail:q` and `userPrincipalName:q` with uppercase `OR`; terms
escape backslash before double quote, and the expression is percent-encoded
with ampersands double-encoded as `%2526`
([known issue](https://learn.microsoft.com/en-us/graph/known-issues#search-for-directory-objects-fails-for-encoded-ampersand--character)).
Matching is word-prefix on `displayName` in any order and starts-with on the
other fields, neither substring nor domain search
([directory search](https://learn.microsoft.com/en-us/graph/search-query-parameter)).
Search requests, continuations included, carry `ConsistencyLevel: eventual`.
An empty or whitespace query enumerates without `$search` or that header
(`directory_enumerate`). Rows without `mail` are dropped. Pages default to
`truncated: false`.

Only the first, non-resumed request can fall back: a 400 with
`Request_UnsupportedQuery` retries once with an escaped
`startswith(displayName,'q') or startswith(mail,'q')` filter, logging status
and code and resetting the walk. Other failures propagate. Cursors store the
mode, page URL and consumed row count explicitly; the mode is never inferred,
and an older cursor without one keeps filter behaviour. A resumed cursor
continues within an over-delivered page rather than dropping matches.

A tenant lacking `User.ReadBasic.All` or `User.Read.All` answers 403, which
is `NoPermission`: an unauthorized directory is an error, not an empty
result. `otherMails`, `proxyAddresses`, `businessPhones`, `companyName`,
`jobTitle` and `department` are outside the `User.ReadBasic.All` property
set, so a tenant consented only to that may refuse the whole query with 403
(`Authorization_RequestDenied`); this is unverified against a live tenant.

### Additional addresses

`additional_emails` holds `otherMails` in server order, then the SMTP half of
`proxyAddresses` in server order. A proxy address is `TYPE:value`: `SMTP:`
marks the primary address, `smtp:` an alias, and other types (`X500:`,
`SIP:`, `EUM:`, `SPO:`) are not email addresses and never enter the field.
The parse keeps which SMTP casing it saw (only exact upper-case is primary).
An entry without `:` or with an empty value is dropped.

De-duplication runs two comparisons, because the lists carry different
guarantees:

- **Universal** (across `mail`, `otherMails`, `proxyAddresses`): the domain is
  ASCII-lowercased and the local part compared as spelled, since RFC 5321
  section 2.4 leaves local-part case to the destination and `otherMails` can
  name an external system that honours it.
- **Proxy-only** (between proxy entries): whole-address ASCII
  case-insensitive, since Exchange refuses two proxy entries differing only
  by case. A suppressed proxy entry still enters this set, so a case variant
  of an entry already covered by `otherMails` does not survive.

The directions are not symmetric: folding too much drops an address the
consumer never learns existed, while folding too little emits a visible
near-duplicate the consumer can collapse. Where case sensitivity is uncertain,
both are kept.

`mail` versus the primary `SMTP:` entry is compared ASCII case-insensitively,
and only a match is suppressed, since Graph documents guest accounts whose
`SMTP:` entry is not `mail`. The exception does not reach `otherMails`: with
`mail = Ada@example.test`, `otherMails = [ada@example.test]` and
`proxyAddresses = [SMTP:ada@example.test]`, the `otherMails` entry stays and
the proxy entry goes. Folding is ASCII-only; non-ASCII spellings are kept,
since Unicode case folding is no substitute for IDNA. The first retained
spelling wins, trimmed of surrounding whitespace. The literal `mail` string
never appears in `additional_emails`; a local-part case variant from
`otherMails` can.

## Directory groups

`account/groups.rs`: `directory_groups_list` walks
`{prefix}/memberOf/microsoft.graph.group` filtered to `mailEnabled eq true`
and classifies `DirectoryGroupKind`: `Unified` in `groupTypes` -> `Unified`,
else `securityEnabled` -> `MailEnabledSecurity`, else `DistributionList`.
`directory_group_expand` walks `/groups/{id}/transitiveMembers/microsoft.graph.user`
(nested groups flattened server-side) into `DirectoryGroupMember { email,
display_name }`, `mail` preferred over `userPrincipalName`, lowercased, rows
with neither dropped. Membership is mailbox-scoped; expansion is tenant-root.
Both need `GroupMember.Read.All`-class consent; an ungranted tenant's 403 is
`NoPermission` at call time, since capability flags state protocol support,
not tenant consent.

# Mail search

This page covers how the shared `SearchRequest` becomes an `Email/query`:
account routing, filter translation, the two search doors and their thread
projection, and client-verified attachment-name search. The page cursor both
doors use is on [paging.md](paging.md#mail-search-cursors).

## Routing a search

`route_search` picks the account before the query is built, from the owners
of the filter's `In` containers (`search_owner` walks And, Or and Not):

| `In` containers | Searched account |
|---|---|
| None, or only primary containers | The primary |
| One owner | That owner, for the query and the follow-up get; result ids qualified with it |
| Two owners | `Request(Malformed)`: one `Email/query` has one `accountId` |
| An unreachable account, or no account | Local `NotFound(Mailbox)` naming it |

There is no implicit union over shares: a search covers a share only when the
caller names one of its containers. An unreachable `In` is refused rather than
sent elsewhere, because another account would answer an operand it does not
hold with an empty page that conceals the routing failure. The `In` arm sends
the native mailbox id, which is a mailbox in exactly the account the query
addresses. The page cursor has the searched account, so a resume cannot cross
accounts.

## Filter translation

Before routing or projection, `validate_search_filter` walks the filter as
written: a blank `From`, `To`, `Subject`, `Body`, attachment name,
`ProviderQuery`, `In` (its native part included) or `Labeled` operand is
`Request(Malformed)` wherever it sits, as on Gmail and Graph, because an empty
JMAP condition's meaning is server-defined. A whitespace-only request-level
`provider_query` is no query; a nonblank one goes verbatim as a `text`
condition. Local refusals keep the `Search` or `SearchMessages` operation
through the filter tree and cursor conversion.

Every known `SearchFilter` variant is translated recursively:

| Variant | Wire |
|---|---|
| Query text, `ProviderQuery` | `text` condition |
| `Attachment(Any)` | `hasAttachment: true` |
| `Attachment(MediaType)` | `Unsupported`: RFC 8621 has no attachment-type condition |
| `Attachment(Name)` with `https://cyrusimap.org/ns/jmap/mail` | Bare `attachmentName` condition, URI added to `using` through `QueryObject::condition_capability` |
| `Attachment(Name)` without it | [Verified on the client](#client-verified-attachment-name-search) |
| `DateRange` with `urn:stalwart:jmap` | `sentAfter` / `sentBefore` |
| `DateRange` without it | `Unsupported` |
| `before`, `after` | `receivedAt` comparisons |
| Unknown future variant | `Unsupported` for the caller's operation |

`attachmentName` is never wrapped as `hasAttachment AND` it, which would drop
hits and change `Not`. On other servers `text` is no substitute, since it
searches other fields: an Outlook user asking for attachments named "invoice"
must not get every attachment-bearing message mentioning the word, and an
unadvertised extension is never sent on the chance a server errors rather than
ignoring it. A full-text search among attachment-bearing messages stays
composable as `And(Attachment(Any), ProviderQuery(text))`. The catch-all
refusal keeps a new shared variant from silently becoming an empty JMAP `AND`
that matches everything.

Both Stalwart date comparisons are strict and compare whole-second sent
times, so the lower bound moves to the preceding second to keep the caller's
edge inclusive, and the upper bound rounds up a fractional second. An Outlook
user searching by send date expects the original send time for delayed
deliveries and imported mail.

The query pins `receivedAt` descending: RFC 8621 gives an unsorted
`Email/query` a server-defined order with no cross-call stability, and paging
an unstable order by position duplicates and skips results.

## The two doors

`search_messages` returns email ids qualified with the searched account.
`search` sends `collapseThreads = true`, hydrates the emails' `threadId` and
returns thread ids. Its projection accounts for every submitted email id
(`reconcile_search_threads`, driven by the requested ids through
`read_answers`):

| Answer for an email id | Outcome |
|---|---|
| `notFound` and no row | Dropped: deleted between query and get, and an Outlook user expects it gone |
| Row with a nonempty `threadId` | Its thread, deduplicated, since `collapseThreads` is not a guarantee |
| Row without a nonempty `threadId` | `ThreadSearchPage::unplaced`, owner-qualified, once per page, with a `Protocol(ContractViolation)` scoped to the message |
| In neither lane | The page fails (`IdUnanswered`) |
| Two rows, or a row and `notFound` | The page fails (`IdContradicted`) |
| Row or `notFound` for an id not asked for | Ignored |

An unplaced hit cannot use `failed_ids`, which is in the thread namespace, and
failing the page would let a server that keeps returning it block the walk; an
Outlook user expects the match visible as a lone message. A page whose every
hit is unplaced is a success with empty `items`. A contradicting answer fails
on the first failure in query order, and search makes no retry of its own;
the error's recovery class decides. A thread search never fills `failed_ids`.
Its `estimated_total` is the server's `collapseThreads` count, never adjusted
for unplaced hits.

## Client-verified attachment-name search

`sync/pim/search_verify.rs` serves `Attachment(Name)` on a session without
the Cyrus extension, on both doors.

1. **Universe.** The filter with every `Name` leaf widened (`TRUE` at even
   `Not` parity, `FALSE` at odd, constants folded) plus the request-level
   provider query, walked `receivedAt` descending without `collapseThreads`
   under its own `queryState` pin. Every non-`Name` leaf is projected before
   the walk, so an unanswerable one is refused up front.
2. **Candidates.** Each candidate's `bodyStructure` names (requested with
   `name`, `type`, `subParts`) are substituted into the original filter, and a
   constant decides it.
3. **Residuals.** A remaining residual is asked of the server whole, as one
   `And(universe, residual, receivedAt window)` read to completion and
   intersected with the candidates sharing it. Residual subtrees are never
   queried separately: answers read at different moments can both hold for a
   message that never satisfied their conjunction. The window's lower edge is
   one second early because released Stalwart reads `after` as strict.

`Name` matches a case-insensitive substring of any part name, inline parts
included; an embedded message counts by its own name, since the user sees the
forwarded message as the attachment. A part without `type`, a `multipart/*`
part without `subParts`, or a missing `receivedAt` or `bodyStructure` fails
the page, since under `Not(Name)` missing evidence would show excluded mail.
An omitted `name` is null. A missing or empty `threadId` decides nothing: on
the message door the candidate is a hit, and on the thread door a match
whose position the page consumed is unplaced, as above.

One call consumes at most 500 universe positions and stops at `limit`
matches, so pages can be short or empty while their cursor continues, and
`estimated_total` is `None`. A thread search emits a thread at its first
matching member, and the cursor suppresses it later (see
[paging.md](paging.md#verified-search-cursors)). Residual query work is not
bounded when many messages share one `receivedAt` second: it stays exact and
runs long.

# Gmail search and filters

This page covers how the shared `SearchRequest` tree and stored filter rules
become Gmail query strings, how search pages and their cursors work, and how
Gmail filters map to typed rules. Search and stored filters share one encoder,
`account/query.rs`; the public predicate types stay separate, and search
predicates adapt to filter conditions before encoding.

## Search requests

Thread-shaped search uses `users.threads.list` and message-shaped search uses
`users.messages.list`. Both send `includeSpamTrash=true`, so search sees the
same Spam and Trash containers that history changes name; the inventory walk
uses the same `mail_list_query` builder. Each call requests one provider page
and returns its `nextPageToken`, so it resumes at a page boundary.

`provider_query` passes Gmail operators such as `larger:5M` through. Alone it
is the whole `q`, trimmed and otherwise sent as typed (whitespace-only is
absent). Beside a structured filter it becomes a `SearchFilter::ProviderQuery`
leaf, parenthesised inside the tree.

## Raw expression screen

A `ProviderQuery` leaf is `Request(Malformed)` when blank or when it fails the
shared `embeddable_raw_query` screen in bifrost-types under Gmail's delimiter
pairs: `()` and `{}` nest on one stack outside double quotes, quotes close, and
no backslash appears, since no escape grammar is modelled. The screen keeps the
text from closing a group or quote it didn't open; it doesn't prove the text a
well-formed Gmail expression.

## Operand rules

The encoder renders each predicate as follows:

| Predicate | Gmail query |
|---|---|
| Blank `From`, `To`, `Subject`, `Body`, `In` or `Labeled` | `Request(Malformed)`, judged on the tree as written, before folding |
| A value that would lex as syntax (colon, leading `-` or `+`, bare `OR` or `AND`) | Quoted, in every field, so `Body("in:trash")` is a phrase |
| `Labeled`, or `In` with a non-system id | `label:<id>` |
| `Attachment(Any)` | `has:attachment` |
| `Attachment(Name)` | `filename:` (name or extension, word matching); blank is `Request(Malformed)` |
| `Attachment(MediaType)` | `Unsupported`: `filename:application/pdf` would be a filename search |

A blank operand would render as a valueless operator such as `subject:`, which
Gmail gives no meaning, and folding it to "every message" could widen a rule
that moves or deletes mail. A rule listed from Gmail with a blank criterion is
read back unchanged, so recreating it is refused. Gmail documents `label:` as
taking the display name; the id form is unverified against live Gmail.

### Body matching

The shared contract lets a provider widen `Body` to message text. Gmail has no
body-only operator, so search and stored rules send `Body` as a free-text term,
which also matches headers such as the subject. A subject-only hit can appear
in results or trigger a rule, and `Not(Body(...))` excludes it. This follows
Gmail's own message-text search and keeps body search available on Gmail.

## Date bounds

Date bounds use Unix seconds, keeping time of day without timezone-dependent
date reading. Fractional bounds round by Boolean polarity: outward (`after`
floors, `before` ceils) when asserted, inward beneath an odd number of `Not`s,
so rounding never drops a real match of the whole query. Only bounds Gmail
can't represent (pre-epoch, or past signed Unix seconds) are
`Request(Malformed)`. Stored negations compile into `query` with their
polarity rather than putting a positive child in `negatedQuery`.

## Constants and grouping

An unbounded `DateRange` and an empty `And` are true; an empty `Or` is false.
Constants fold through the tree before rendering. A fully constant query uses
`has:attachment` paired with its complement (OR for true, AND for false), so it
composes with provider terms without changing the mailbox scope. An unfolded
constant or empty fragment is refused as `Request(Malformed)` rather than
emitting empty groups or operands.

Gmail binds OR tighter than juxtaposition (`a b OR c` is `a AND (b OR c)`), so
every `Or` operand is parenthesised, `((x) OR (y))`; a two-sided date range, the
Archive container and an `And` are several terms.

## Stored filters

Gmail filters map to typed rules, with list, create and delete plus local
validation. Direct criteria (`from`, `to`, `subject`, attachment, size) and
native query strings surface as `FilterCondition::ProviderExpression`. Writes
refuse names, disabled rules, stop-processing and unstorable actions. Move and
delete actions use the [relocation rule](mail.md#relocation-rule). Stored
filters keep their native criteria fields, routing query fallbacks through the
same encoder.

`To`, `Cc` and `Recipient` all collapse into `criteria.to` on write, since
Gmail's `to` matches every recipient field, and `criteria.to` reads back as
`Recipient`. A created `To` filter therefore lists as `Recipient`, which a
create-then-compare consumer must expect.

A raw `ProviderExpression` that fills its whole native field (the only `query`
fragment, or the only negated raw expression, which becomes `negatedQuery`) is
sent as written, so a filter listed from Gmail recreates as read, even one
whose escaped quotes the screen refuses. Composed with another fragment or
nested in a group, it passes the [screen](#raw-expression-screen) and is
parenthesised: criteria join fragments with spaces, so `"invoice` and
`urgent"` would merge into one phrase. Expressions the encoder builds itself
(`filename:`, `label:`) are not screened, since its own escaped quote would
fail.

## Search cursors

Thread and message search bind the exact `q` the token was issued for, empty
when no query was sent, inside the [page cursor
envelope](account.md#caller-owned-page-cursors). `search` compiles `q` once,
checks a resumed cursor against it, sends it and binds the next cursor to it.
A mismatch is `invalid_page_cursor`: Gmail doesn't define a `pageToken` sent
with another `q`, and a user who changes a query expects fresh results. Two
requests compiling to the same `q` continue each other, and `limit` is not
bound. Any change to the encoder's output therefore invalidates cursors minted
for the old string, and the caller restarts.

Message-list search reads the typed wire response.

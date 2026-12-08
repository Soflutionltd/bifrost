# bifrost-graph reference

`bifrost-graph` implements the `Account` trait over Microsoft Graph, with
Exchange Web Services (EWS) and Autodiscover for what Graph REST cannot
reach: public folders, streaming push and delegate discovery. One account
covers mail, calendars, contacts, Inbox rules, directory search and OneDrive
attachment hosting. This page lists the subsystem pages and holds only the
contracts every subsystem shares; read the page for the subsystem you are
changing.

## Pages

Each page covers one subsystem:

- [graph/layout.md](graph/layout.md): module map and the `GraphClient`
  wire-level test seam.
- [graph/account.md](graph/account.md): factory, per-open transport, clouds
  and Outlook credentials, bearer URL admission, Autodiscover, open, account
  state, validators, byte accounting, execution budget, capabilities,
  settings, caller-owned page cursors.
- [graph/sync.md](graph/sync.md): scope admission and discovery, shared
  mailboxes, durable id codecs, cursor envelope, delta walks, rebaseline,
  hydration and the message observation contract.
- [graph/public-folders.md](graph/public-folders.md): public-folder
  discovery, the poll and keyset scan, repair and `CaughtUp`, EWS hydration,
  public calendars and contact books.
- [graph/push.md](graph/push.md): push outcome lanes, webhook rows and
  renewal, EWS streaming and id translation, `close()` push cleanup.
- [graph/mail-writes.md](graph/mail-writes.md): replay policy, validator
  cache, bulk mutations, public-folder writes, moves, PIM writes, drafts and
  sending, folders and rules, blobs, OneDrive hosting.
- [graph/search.md](graph/search.md): mail search and query planning,
  directory search, groups.
- [graph/calendar-contacts.md](graph/calendar-contacts.md): event reads,
  recurrence and time rules on write, event versions and deletes, contacts.
- [graph/errors.md](graph/errors.md): error translation, Graph and EWS
  signal mapping, mailbox throttle budgets and concurrency, diagnostic
  exports.

## Closing an account

Factory-returned accounts have `bifrost_types::ClosingAccount` as their
outermost boundary, under the shared `Account::close` contract (see
[types/account.md "Closed-account stream policy"](types/account.md#closed-account-stream-policy)).
Calling close shuts admission synchronously: work first polled afterward
refuses with `AccountClosed`, terminal `Cancelled`, including inherited
unsupported methods, new streams and push registration (with account scope).
Pure accessors and cursor classification stay available. Work admitted before
close keeps its transport, resource guards, shutdown behaviour and
transmission evidence: an enterprise user removing an account expects new work
to stop without hiding the outcome of an already admitted write. What
`close()` certifies about server-side push state is on
[graph/push.md](graph/push.md#close-certifies-push-cleanup).

## Request conventions

Every request declares its `ReplayPolicy` at the call site; Graph's choices
are on [graph/mail-writes.md](graph/mail-writes.md#replay-policy) and, for
EWS streaming, [graph/push.md](graph/push.md#ews-streaming-mode). REST and
auxiliary funnels take `reqwest::Method` through net's typed request
builder, and REST header options are named `RequestOptions` fields (`prefer`,
`eventual_consistency`). Auxiliary requests are intrinsically unmetered and
take no `Resource` argument. Generic net translation receives
`throttle_scope_for()` explicitly for REST and EWS; mailbox budget
attribution is decided at the classified throttle sites (see
[graph/errors.md](graph/errors.md#throttle-budgets)).

## Behaviour decisions

Where a behaviour has no technical answer, the pages state the choice and
the enterprise Outlook expectation that settled it, beside the rule. Limits
not verified against live Exchange or Graph are marked as such at the rule
they qualify.

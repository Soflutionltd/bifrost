# Account, transport and capabilities

This page covers how a `GoogleAccount` is built and what it shares across its
four Google APIs: the factory and API bases, request admission (surfaces, rate
buckets, concurrency, execution budget, bearer origins), byte accounting,
open, close and the shutdown adapter, capabilities, mailbox identity, and the
caller-owned page cursor envelope. Project quota holds are on
[errors.md](errors.md#gmail-project-quota-holds).

## Factory and API bases

Construct `GoogleAccountFactory` with `from_access_token(token)` or
`from_token_source(Arc<dyn TokenSource>)`, which reads the source live per
request. `from_token_source_with_net(source, net)` uses an application-owned
`Net`, with its transport, shared governor and registries. Attach push with
`with_pubsub_config` or `with_pubsub_topic`, and a quota project with
`with_quota_project` (see [errors.md](errors.md#gmail-project-quota-holds)).
The factory is the only public entry point; `GmailClient`, the wire DTOs and
the crate-local `Error` are `pub(crate)`.

The crate talks to four Google surfaces. Each base is configured separately
because none can be derived from another:

| Surface | Production base | Override |
|---|---|---|
| Gmail mail | `www.googleapis.com/gmail/v1/users/me` | `from_access_token_with_api_base`, `from_token_source_with_api_base` |
| People (contacts, directory) | `people.googleapis.com/v1` | `with_people_api_base` |
| Calendar | `www.googleapis.com/calendar/v3` | `with_calendar_api_base` |
| Drive origin | `www.googleapis.com` | `with_drive_api_base` |

Calendar shares a host with Gmail but not a path root; People differs in
both. The overrides compose and are per factory, so a harness can redirect any
subset, and accounts in one process can use different endpoints.

## Request surfaces and rate buckets

Typed API handles (`GmailApi`, `CalendarApi`, `PeopleApi`, `DriveApi`) select
the request's surface explicitly; URL spelling never selects quota, concurrency
or error attribution. After the Gmail view is selected,
`gmail::endpoint::GmailEndpoint` resolves the path once and owns its quota
cost, its data-concurrency admission and its payload-door classification. The
shared request funnel takes `reqwest::Method`.

Rate limits are registered against hosts derived from the configured bases.
Each bucket is scoped by engine account identity and API surface, and the send
funnel selects that scope for every buffered request, raw Drive builders
included. Production APIs sharing `www.googleapis.com` therefore don't debit
Gmail quota units or wait behind mail hydration: users expect calendar reads
to stay independent of mail traffic. A malformed base override falls back to
the production host for registration.

The Gmail bucket is 100 units per second with a 100-unit burst, below Gmail's
published per-user 250 units per second, so a backfill leaves headroom for
interactive traffic on the same per-user budget. Every Gmail request debits
its method's published cost from `GmailEndpoint::quota_cost`, whose doc
comment records the table's provenance and the date it was checked. A method
absent from the table costs 20 units, like `messages.get`, so an unchecked
method can't under-charge. Calendar, People and Drive cost one unit per
request.

Redirect admission uses the most specific configured base path root, including
when bases share an origin or nest under the Gmail base. A redirect to another
surface is a terminal net `Error::RedirectRejected` before the target is
dispatched; a same-surface redirect follows net's normal policy. A
request-level net redirect guard keeps the initial gate, observer, quota cost
and concurrency attribution for the whole walk, for typed and raw builders
alike. Calendar or People therefore can't redirect into a held Gmail API.

A URL under no configured base classifies as Drive. The production case is a
Drive resumable-upload session URL, which the Drive bucket meters. Such a
request goes unmetered client-side only when its host has no registration,
which happens only with redirected test bases, since a session URL off the
configured Drive upload surface is refused (see
[drive.md](drive.md#session-url-admission)).

The account bearer is restricted in the transport: `for_account` sets
`AccountSpec::trusted_origins` to the origins of the four configured bases, so
an account-bearer request to any other origin is refused before sending. Base
overrides are applied before `for_account`, which keeps the set complete; a
test client built over an injected `AccountNet` keeps that handle's own
restriction.

## Gmail data concurrency

`GMAIL_DATA_CONCURRENCY` is a local policy of 32, equal to the hydration
fan-out, not a discovered Gmail ceiling. Gmail enforces an unpublished
per-user concurrent-request limit shared across all of the user's clients, so
no local bound can guarantee staying under it. The bound keeps concurrent
walks and scopes from multiplying the per-walk width: `FullWithBlobs` issues
two requests per hydration future.

Each Gmail data request adds a weight-1 `RequestBuilder::concurrency_limit`
claim. `AccountNet::shared_concurrency_limit` supplies the handle from its
per-Net registry, keyed by `LimitKey::namespaced("google.gmail", ...)` with
the engine account id and the Gmail base origin (scheme, host, effective port)
as separate components, so overlapping clients for that key share it.
`users.watch` and `users.stop` bypass the queue, query parameters or not;
rate admission, token refresh and retries still apply. Calendar, People and
Drive are ungated: they have narrow fan-outs and advertise no concurrency
limit. There is no account-wide concurrency claim.

## Execution budget

Every buffered Google request has a two-minute execution budget
(`GOOGLE_EXECUTION_TIMEOUT`, set as `AccountSpec::execution_timeout`). Without
it a slowly answering server could hold a request for minutes before the
engine learned anything. How the clock runs, including that concurrency-slot
waits don't spend it, is specified in
[Timeouts and deadlines](../net/request.md#timeouts-and-deadlines).

Payload doors are exempt, because a healthy 25 MB message over a slow link
outlasts any fixed budget and net's inactivity timeouts still catch a stall:

- Gmail endpoints where `GmailEndpoint::carries_payload` is true: message,
  thread and draft fetches, attachments, sends, draft writes, and any unlisted
  endpoint
- every Drive request built through `execute_builder`, which are upload
  sessions and their chunks

The Drive cancel has its own end-to-end timeout (see
[drive.md](drive.md#session-cleanup)).

## Per-batch byte accounting

`GmailClient` has an optional `ByteTally`. `metered()` returns a handle over
the same client that reports each request's request-local `bytes_in` into a
fresh accumulator. Each engine stream takes one at construction and each
emitted batch `take`s it, so consecutive batches partition the traffic.

The record is made in `send_recorded`, the single point every buffered request
leaves through, so `delete`, `post_no_content` and `execute_builder` requests
are counted. It reads the request-local counter, not the `Response`, so a
failed request counts too: a refused `batchModify` still emits a batch of
per-item failures, and the refused `batchDelete` before the Trash fallback is
pure error-path traffic. One batch is routinely many requests, such as a list
page plus up to 32 hydration futures, or a mutation verdict that includes a
label refresh and 404 bisection.

The exceptions are fixed:

| Lane | `bytes_in` |
|---|---|
| `discover_cursor_scopes` | Zero: it returns a constant |
| `discover_memberships` cache hit | Zero: no request is made |
| Blob batch | The exact buffered JSON response body, not the decoded attachment |
| `open_raw_rfc822` | The JSON envelope bytes, read before the base64url field is decoded |
| Drive resumable upload | No field: it builds its own requests off `account_net()`, so no lane reports a number it did not measure |

## Opening an account

Clients keep their parent `Net` without attaching a placeholder account.
`open(account_id)` mints the `AccountNet` under the engine id, makes one
`users.getProfile` call, decodes its `historyId` (see
[sync.md](sync.md#history-ids)) and stores the resulting `GmailChangeState`
as `seed_state`, so `establish_initial_cursor` needs no second call. A failed
open detaches the registration before returning the error. `open` returns
`OpenedAccount` with an always-empty skip lane: the account has one namespace
and open probes only the principal's own profile.

The opened `GoogleAccount` holds:

- **`client`**: the account-scoped `GmailClient`
- **`capabilities`**: snapshotted at open
- **`profile`**: the `GmailProfile`, whose email address is the account's
  [mailbox identity](#mailbox-identity)
- **`seed_state`**: the change state the initial cursor is minted from
- **`pubsub`**: the `PubSubControl` watch actor handle (see
  [push.md](push.md))
- **`scope_cache`** and **`lifecycle_baseline`**: the label vocabulary and
  lifecycle state (see [sync.md](sync.md#label-vocabulary))
- **`shutdown`**: the `CancellationToken` for streams, wrapped futures and
  Drive cleanup

`set_priority` and `set_bandwidth_cap` delegate to the `AccountNet`. The
engine reopens by dropping the previous `Arc` and calling the factory again
with the same `AccountId`; the replacement has fresh shutdown, push and scope
state and reads the current profile. The engine subscribes on the replacement
before it tears down the old handle, so two instances briefly share one
mailbox and one remote watch (see [push.md](push.md#mailbox-watch-registry)).

## Closing an account

The shared close contract is on [the index](../google.md#closing-an-account).
`close()` is idempotent and cancellation-safe. It marks `closed` and cancels
`shutdown` synchronously, before the returned future exists, so the watch
actor and the push and lifecycle streams retire whatever the caller does with
the future. The future then makes the best-effort `users.stop` described in
[push.md](push.md#close-and-the-remote-watch) and clears the watch state.

The `bifrost-net` detach runs from a drop guard constructed before the future
is boxed and moved into it. It therefore runs on completion, on mid-poll
cancellation, and when the future is dropped unpolled. A guard built inside
the async block would never exist for a future dropped before its first poll,
and with `closed` already set `Drop` would skip the detach too, leaking the
registration. Every later `close()` waits on a completion flag the guard
publishes, so a concurrent close returns only after the first close's teardown
finished or was dropped. `Drop` cancels and detaches when a consumer omits
`close()`.

## Shutdown adapter

The shutdown token is threaded through inventory, changes, hydration and the
mutation driver, which select on it around every provider call and input wait.
Without it a stream outliving `close()` would keep calling Gmail through a
deregistered `AccountNet`, unmetered, and report a transport fault rather than
a closed account. What each stream emits on cancellation is on
[sync.md](sync.md#shutdown-observation) and
[mail.md](mail.md#stop-and-shutdown).

The adapter wraps `repair_inventory`, membership discovery and blob reads with
its stream wrapper, which ends silently on close. It wraps the network-backed
PIM, People and Calendar futures with its future wrapper:

- A wrapped future called after close is refused before its inner operation
  is polled.
- Cancellation after the first poll returns `Transport(Network)` with
  `AttemptCause(InFlight)`, because the adapter can't inspect the request's
  progress. The error names the operation but no resource-specific scope: after
  an event move the original scope may be wrong.
- `EventUpdate` and `ContactUpdate` declare their shutdown replay policy beside
  their implementation, and the adapter applies it. Both override idempotency to
  false and require reconciliation (`TransportDropAfterSend`, `CheckTarget`),
  because a move or the contact fields may already have committed. The adapter
  error has no destination continuation, so callers inspect provider state,
  including the requested destination calendar, before continuing.

Drive hosting handles the token itself, so shutdown of an active upload awaits
session cleanup (see [drive.md](drive.md#session-cleanup)).

## Capabilities

`gmail_capabilities()` in `capabilities.rs` advertises:

| Field | Value | Reason |
|---|---|---|
| `cursor_freshness` | `ServerIssued` | `historyId` is server-issued and monotone per account |
| `blob_range` | `No` | Attachments arrive base64url inside JSON with no Range surface |
| `blob_digest_pre_download` | `false` | Attachment metadata has no separate digest |
| `push` | `OutOfProcessPubsub` | See [push.md](push.md) |
| `mutation.concurrency` | `ExpectedVersion` for contact update and event update, delete and RSVP | Gmail `batchModify` has no conditional primitive (see [mail.md](mail.md#caller-versions-on-mail)) |
| `mutation.replay_safety` | `None` | No client-mintable dedup token; the engine's cohort key never reaches the account |
| `mutation.reassertion` | `set_flags` and `destroy` | See [mail.md](mail.md#flag-observation-and-reassertion) |
| `batching_policy` | 1000 items, 75 ms, flush on input close | 1000 is the `batchModify` cap |
| `rate_limit_class` | `Tiered` | Per-user quota units, not a uniform rps cap |
| `quota_signal` | `QuotaUnits` | Per-method costs, see [above](#request-surfaces-and-rate-buckets) |
| `requires_uidvalidity_recheck` | `false` | Gmail has no UIDVALIDITY model |
| `historyid_expires_after`, `delta_token_expires_after` | `None` | No documented retention window; expiry is detected reactively (see [errors.md](errors.md#translation-rules)) |
| `filter_rule_shape` | `Rules` | List, create and delete; no update endpoint |
| `conveniences.starred` | `LabelMembership("STARRED")` | Labels dispatch by `LabelMembership`, folders by `ContainerMembership` |

`describe_cursor` reports `CostClass::Expensive` only when the cursor envelope
no longer decodes against the open account's address, which flips the strategy
and freshness so the engine re-establishes.

The `pim_methods` that are supported:

- **Mail**: `add_to_container`, `remove_from_container`,
  `set_label_membership`, `set_is_read`, `send_message`, `draft_create`,
  `draft_update`, `draft_discard`, `draft_send`, `search`, `search_messages`,
  `containers_list`, `container_create`, `container_rename`,
  `container_delete`, `identities_list`, `identity_update`, `vacation_get`,
  `vacation_set`, `thread_hydrate`, `message_hydrate`
- **People**: `address_books_list`, `contacts_list`, `contact_get`,
  `contact_create`, `contact_update`, `contact_delete`, `contact_search`,
  `contact_autocomplete`, `directory_search`, `directory_enumerate`
- **Calendar**: `calendars_list`, `events_in_range`, `event_get`,
  `event_create`, `event_update`, `event_delete`, `event_rsvp`,
  `event_search`, `event_autocomplete`
- **Drive**: `host_attachment`

Unsupported, each refused before any request:

| Method | Reason |
|---|---|
| `set_keyword`, `set_category`, `set_extended_property` | No Gmail equivalent |
| `set_importance` | Gmail has no message-importance field; hydrated importance is always `Normal` |
| `attachment_upload` | No separate attachment upload; over-limit files use `host_attachment` |
| `container_move` | Gmail labels are flat |
| `scheduled_send`, `cancel_scheduled_send`, `reschedule_send` | The REST API has no scheduled send (web UI only) |
| `send_as` | A `Some(send_as)` request is the `Unsupported(Send)` branch of the rule on `SendRequest::send_as` |
| `quota_get` | The profile exposes message counts, not storage bytes |
| `filter_update` | No update or replace endpoint |
| `mark_mdn_sent` | `mdn_sent_keyword` is `None`: Gmail's read-receipt model is read-only |

Replied and forwarded convenience shapes are `None` because Gmail derives that
state from messages rather than exposing a writable flag.

## Mailbox identity

`account/mailbox.rs::MailboxAddress` is the mailbox key: the profile address
compared ASCII-case-insensitively. It is used by cursor checks, live profile
checks, watch coordination, the page-cursor owner and Drive sharing. No alias,
dot, plus-address or gmail/googlemail rewriting is guessed: enterprise users
expect unrelated mailboxes to stay separate unless the provider gives them the
same profile identity. Production keys come from `getProfile`, but the type
also accepts persisted cursor copies, so it does not prove `getProfile`
provenance.

Send-as identities are separate: Gmail identity ids are `sendAsEmail` values,
and a delegated sender the user selects stays on the message.

## Caller-owned page cursors

All paginated surfaces use the shared opaque `PageCursor`.
`account/page_cursor.rs` owns the one envelope, with lengths in bytes:

```text
google-page-3:{tag}:{owner_len}:{owner}{criteria_len}:{criteria}{token}
```

The tag is the stable `AccountOperation` ledger tag, the owner is the minting
account, the criteria are the walk's binding (defined beside each walk), and
the token is Google's. Thread and message search, contact list and search,
directory search, and calendar range and search each reject the others'
cursors. The `google-page-1` and `google-page-2` layouts, untagged bytes,
foreign tags and malformed UTF-8 are `AccountError::invalid_page_cursor` with
the receiving operation and its protocol (`Gmail`, `GooglePeople` or
`GoogleCalendar`). Every surface validates version, tag, owner and criteria
before any I/O, including before the People warmups and before cross-calendar
search lists calendars. An enterprise user expects stale results to reload the
caller's walk without resetting account sync state.

A changed criterion is `invalid_page_cursor` before any request: a user who
edits a search, switches folder or flips a filter expects fresh results from
the first row, not the tail of the previous walk. Where the criteria live:

- Gmail search: [search.md](search.md#search-cursors)
- contacts and directory: [calendar-contacts.md](calendar-contacts.md#contact-and-directory-cursors)
- calendar range and search:
  [calendar-contacts.md](calendar-contacts.md#range-reads) and
  [calendar-contacts.md](calendar-contacts.md#calendar-list-and-search)

### Page owner

`PageOwner`, fixed in `GoogleAccount::open`, is the case-folded profile
address plus the configured Gmail, People and Calendar bases. One owner covers
all three surfaces because one `GoogleAccount` serves them under one token
source, on the assumption that a token source serves one user for life. A
cursor from another account, or from the same login behind another base, is
refused before its position is sent under this account's bearer.

The owner is stable across reopens rather than a per-handle nonce, because a
user expects a saved search to keep scrolling after the app restarts; Google's
stable subject id would need an OpenID scope the token is not required to
have. Known limit: a Workspace address reassigned to another person, with the
same bases, accepts a cursor its previous holder persisted. The walk then runs
under the new person's token against their own data, so nothing is disclosed,
but rows may be skipped or repeated. A rename restarts the walk once a later
open observes the new address; an open handle keeps the owner it read, and a
case-only change keeps the same key.

### Zero limit

A zero limit on any search surface (Gmail threads and messages, contact
search, directory search, event search in both modes) answers the empty
terminal page, with no items and no cursor, after the cursor checks and before
any request. Each of these endpoints reads a zero page size as its default, so
sending it would return rows the caller declined. The directory and range
exceptions are beside those walks.

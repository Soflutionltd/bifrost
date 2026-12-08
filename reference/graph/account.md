# bifrost-graph account shape and lifecycle

This page covers how a Graph account is configured, opened and composed:
the factory, the per-open transport, cloud endpoints and credentials, which
URLs may carry a bearer, Autodiscover, the state the account owns, byte
accounting, capabilities, settings and caller-owned page cursors. Push
teardown on `close()` is on [push.md](push.md).

## Public surface

The `account` module path is public so consumers can construct the factory;
helper modules and `GraphAccount` stay crate-private. Consumers use
`bifrost_graph::account::{GraphClient, GraphAccountFactory}` and receive an
`Arc<dyn Account>`. Raw REST helpers and wire types are crate-private.

`GraphClient` is public only as factory input. `new` and `with_api_base` take
a raw token; `with_source` and `with_account_net` take a shared
`Arc<dyn TokenSource>` that `attach_account` hands to bifrost-net. The client
speaks `v1.0` only; no beta endpoint is configurable.

## Per-open transport

The factory's client is a template that no opened account sends on. Every
`open` first calls `open_transport`, which forks the template into a client
of its own (same mailbox route, identity, sources and cloud, its own
transport slot) and attaches only the fork. With a parent `Net`, the fork
gets a fresh `AccountNet` registration and the template slot is never
written. The last clone of that handle releases its registration; `close`
does not detach it, since admitted work and push cleanup may still use it.

A reopen that fails after attach (a profile 500, a `page_owner` read, the
owner-mismatch refusal, folder discovery), is dropped mid-open, or is
discarded by the engine at cutover leaves the running account on the
transport, priority and registration it had. An Outlook user whose reconnect
fails expects the working session to keep its place in the queue. Old and
new registrations coexist during a cutover and draw on one bandwidth budget,
keyed by account id. The template's token source is coordinated once at
construction, so overlapping registrations share one token cache and one
refresh flight.

`attach_account` on a client that already holds a handle installs the
replacement and then `detach()`es the displaced one: `Net::attach_account`
issues a distinct token per call and never unregisters an earlier one, and
detaching after the install keeps shared counts from reaching zero.

A client built with `with_account_net` has no parent `Net` to mint from.
Every client built from clones of the same seed binds to the first engine
account id presented to `open`; the first open retags the transport if
necessary, and later opens under that id share it. The binding survives a
failed open so the original account can retry on the same registration. A
different id gets a configuration error before any provider request, so
opening a second account leaves the first one's registration and meters
intact.

## Factory configuration

`GraphAccountFactory` holds a `GraphClient`, a `PushConfig`, the configured
shared mailboxes and an optional `PublicFolderScope`:

- **Push**: `with_push_endpoint_client_state(url, secret)` is the only
  webhook constructor. It selects `Webhook(PushEndpoint)` and sends the
  caller-owned account-wide secret on every subscription so the
  out-of-process receiver can validate notifications; `client_state` is a
  `String`, and the crate never mints one, since a secret nobody holds
  validates nothing. `with_ews_streaming()` selects `EwsStreaming`. The
  default `PushConfig::None` advertises no push capability and no lane, and
  answers `Unsupported(PushSubscribe)`: an Outlook user without a receiver
  expects polling, not a push surface that cannot deliver. Capability, lane
  and subscribe dispatch read the same configuration.
- **Shared mailboxes**: `with_shared_mailbox(id)` registers a mailbox by its
  `/users/{id}` routing key. An empty key never enters the router.
  Configuration and delegate discovery deduplicate ASCII case variants and
  keep the first configured spelling. That spelling keys the shared client
  and is the owner written into every item, folder, thread and owner-tag id;
  ids are never re-spelled, because they are durable identities a consumer
  stored. Only routing, throttle budgets, send-as, scheduled-send lookup and
  same-mailbox checks compare case-insensitively. Non-ASCII bytes are
  preserved rather than given Unicode equivalences. An Outlook user expects a
  mailbox configured and discovered with different case to appear once, with
  one scope set, one budget and stable ids.
- **Delegate discovery**: `with_delegate_discovery()` (default off) adds
  Autodiscover-enumerated mailboxes (see
  [sync.md "Shared and delegate mailboxes"](sync.md#shared-and-delegate-mailboxes)).
- **Public folders**: `with_public_folders(scope)` opts in to discovery
  (default off) and says which folders may sync:
  `PublicFolderScope::hierarchy_only()` syncs nothing and
  `PublicFolderScope::pinned(ids)` syncs exactly those folders (tagged ids or
  legacy native EWS ids). The argument is required because an organization
  can hold thousands of public folders and millions of items.

## Clouds and Outlook credentials

`account::MicrosoftCloud` owns the validated Graph REST base and the Outlook
Autodiscover and EWS base together. Constructors are `global()`, `us_gov()`
(GCC High, L4), `us_gov_dod()` (L5), `china()` and `custom(graph, outlook)`.
`GraphClient::with_cloud` and `with_cloud_account_net` configure both. GCC
uses the global cloud:

| Cloud | Graph REST | Outlook |
|---|---|---|
| Global | `https://graph.microsoft.com/v1.0` | `https://outlook.office365.com` |
| US Government L4 | `https://graph.microsoft.us/v1.0` | `https://outlook.office365.us` |
| US Government L5 | `https://dod-graph.microsoft.us/v1.0` | `https://outlook-dod.office365.us` |
| China | `https://microsoftgraph.chinacloudapi.cn/v1.0` | `https://partner.outlook.cn` |

Microsoft documents the [Graph service roots](https://learn.microsoft.com/en-us/graph/deployments),
the [Exchange cloud bases](https://learn.microsoft.com/en-us/exchange/reference/admin-api-get-started)
and the [China EWS endpoint](https://learn.microsoft.com/zh-cn/power-platform/admin/connect-exchange-online).

The single-base constructors infer the pair for known Microsoft hosts. An
unknown host uses the same origin for both; `with_outlook_base(base)`
overrides independently. An unusable Graph base infers an unusable Outlook
base, with no production fallback. Shared clients keep the same cloud, since
an enterprise user expects Exchange reads to stay in the configured cloud.

`with_outlook_source(source)` on the client or the factory configures a
separate OAuth source for the Outlook audience. EWS buffered and streaming
requests and bearer Autodiscover select it through net's `HopPolicy`, after
exact Outlook-origin admission on every hop. The Graph source stays exclusive
to REST, except that it serves both when the two bases share an origin.
Otherwise a missing Outlook source fails locally before dispatch as
`SyncState(OperatorOverrideNeeded)`, as does an unusable Outlook origin at hop
admission: the administrator must configure the service, and it is neither
malformed input nor lost Graph credentials. Refused targets on a usable
origin keep their request refusal. Anonymous upload requests select neither
source. Selecting a cloud configures endpoints only; it acquires no token.
Enterprise users expect Exchange features to use Exchange credentials
without disclosing a Graph token there.

## Which URLs may carry the bearer

Graph supplies each credential leg's base to net's `TrustedOrigins`, which
mints the `AdmittedUrl` proof wrapped by `origin.rs`. The account also sets
`AccountSpec::trusted_origins` to the api-base origin and sends REST through
`AccountNet::admitted_request`, so the transport refuses the bearer anywhere
else (see [net/routing.md "Credential destination admission"](../net/routing.md#credential-destination-admission)).
That does not replace the per-target gate: Outlook credentials are selected
by a `HopPolicy`, and a handle injected through `with_account_net` keeps the
restriction its owner gave it.

Each configured base is parsed into a `Base` at construction (http or https,
a host, no userinfo) or stored as unusable, and every request on that surface
then fails closed before any byte (`Request(Malformed)`, or the
operator-override classification at Outlook hop admission). A target is
resolved against a base: a path starting with `/` is concatenated (an RFC
3986 join would drop `/v1.0`), an absolute URL is taken as is, anything else
is joined with a slash. The decision is made on the final parsed URL: exact
origin equality with the base and no userinfo, parsed or as written. The
`AdmittedUrl` is sent as its own serialization.

Every send path takes its transport from `attached_net`, and an EWS lane
from `public_folder::ews_client`. A client without an attached `AccountNet`
cannot occur, so an empty or poisoned slot is `Internal(InvariantViolated)`,
never `Network(Unsent)`, which the engine would retry forever. The EWS
session reports it as `PushSessionEvent::Failed`; best-effort public-folder
discovery reports it as an operator warning.

The bearer paths accept nothing else: `execute_wire`, `download_stream`,
`EwsClient` (which holds its admitted endpoint or the reason there is none),
and `execute_aux`, whose `AuxTarget::Bearer` takes an `AdmittedUrl` while
`AuxTarget::Anonymous` takes an `UploadUrl` and never carries the bearer.
Only `Base::admit_upload` builds an `UploadUrl` (see
[mail-writes.md "Hosting attachments on OneDrive"](mail-writes.md#hosting-attachments-on-onedrive)).
Server links deserialize as `ProviderLink`, which yields no requestable
string, so a link cannot be followed, minted into a caller cursor or
persisted without admission:

| Link provenance | Admitted at | Refusal |
|---|---|---|
| Server `@odata.nextLink` / `@odata.deltaLink` | receipt, before follow or mint | `Protocol(ContractViolation)`, `Acknowledged` |
| Caller page cursor | decode, against the owning mailbox's client | `Request(Malformed)` |
| Persisted delta link or page marker | resume (`cursor::admit_resume_url`) | `SyncState(SchemaIncompatible)`, reseeds the scope |

Bare link cursors must be absolute; paged JSON cursors may also hold a `/`
path. Invalid UTF-8 in a cursor is malformed. Graph documents links as
complete URLs on the issuing service root, so exact origin equality breaks no
documented flow; a reverse proxy that rewrites the base but not returned
links is refused.

## Autodiscover

Autodiscover runs over `AccountNet` on the Outlook origin. Two lookups use
it: `GetUserSettings` (public-folder routing, content-mailbox SMTP) and the
POX `alternativeMailboxes` delegate lookup. Both follow redirects under one
procedure:

1. Read the answer's `ErrorCode`, user level before response level, since
   Exchange reports per-user redirects under a response-level `NoError`.
2. `RedirectAddress` (POX `redirectAddr`) names a new mailbox against the
   same endpoint; `RedirectUrl` (POX `redirectUrl`) names an endpoint that
   must admit onto the Outlook origin. A cross-origin endpoint is
   `Unsupported(Discover)`, because the bearer was issued for the configured
   resource.
3. A `RedirectWalk` records every (mailbox, endpoint) pair asked, across SOAP
   and POX, so a redirect back to an asked pair is caught before it is sent
   and is `Protocol(ContractViolation)`.
4. A chain of distinct hops longer than `MAX_REDIRECTS` is
   `Internal(LimitExceeded)`: the crate's own cap, since a long chain may be
   legitimate.

A self-contradicting answer (a code without a target, a target without a
redirect code, a URL named as a mailbox, a non-http endpoint, an undefined
POX `Action`) is `Protocol(ContractViolation)`. A malformed, truncated or
non-Autodiscover document is `Protocol(ParseFailed)`, as are text runs that
do not unescape, since dropping one would splice its neighbours into a
different address. Both parsers require one complete document with the
expected root.

Failures reported inside an HTTP 200 are classified by the code, never as
caller input, since the only inputs are the account's address and settings
this crate names. All carry `Acknowledged` evidence and the code as native
code:

| Code | Classification |
|---|---|
| `ServerBusy` | `Server(RateLimited)`, account throttle scope |
| `InternalServerError` | `Server(Unavailable)` |
| `InvalidUser`, POX `500` | `NotFound(Mailbox)` |
| `InvalidRequest`, `InvalidSetting`, POX `600` | `Request(Malformed)` |
| `SettingIsNotAvailable`, `InvalidDomain`, `NotFederated`, unknown codes, other POX codes, POX `<Error>` without a code | `Server(Error)` with no status (`ProviderRefused`) |
| A setting absent with no per-setting error | `Protocol(MissingField)` |

Unknown POX numeric codes are `ProviderRefused` because guessing a transient
meaning would retry something that may be permanent. A POX `<Error>` fails
the delegate lookup with that classification rather than reading as a user
with no delegates.

## Opening an account

`AccountFactory::open(account_id)`:

1. Attaches a per-open fork of the client under the engine `AccountId`.
2. Validates the token with a `users/me` profile fetch (`get_profile`), whose
   `mail` or `userPrincipalName` seeds the public-folder Autodiscover lookups.
3. Constructs a `GraphAccount` and runs `list_mail_folders_recursive` to seed
   the `FolderTree`. That listing goes into `open_folder_seed`, a one-shot
   slot the first `discover_cursor_scopes` consumes instead of walking again,
   since the engine runs discovery moments after open and a deep mailbox has
   no fixed listing cost. A discovery rerun lists for real, because noticing
   folders created since open is what a rerun is for.
4. Runs opt-in delegate Autodiscover. Its failure is the only skip Graph
   records on `OpenedAccount::skipped_scopes` (account-scoped, since
   discovery itself failed); configured shared mailboxes always install.

Cursors mint lazily from `establish_initial_cursor` and the first inventory
page.

## State the account owns

`GraphAccount` composes state owners. Production code cannot take webhook
registration locks, EWS registration or release locks, or public-folder
write locks outside their owners; lock-blocking tests use test-only
accessors. Enterprise users expect closing or unsubscribing to keep failed
cleanup obligations and to stop renewal from resurrecting retired coverage,
so those transitions live on the registry holding the relevant lock.

- **`MailboxRouter`**: the primary `GraphClient` and an immutable map of one
  `for_shared_mailbox(id)` client per foreign mailbox. Every foreign
  operation selects the owner client before building or following a URL, and
  continuations keep it although Graph's links are absolute. A persisted id
  whose owner left the configuration is refused locally rather than stripped
  and sent to `/me`, which addresses a different mailbox (see
  [sync.md "Stale shared-mailbox owners"](sync.md#stale-shared-mailbox-owners)).
- **Capabilities and push state**: the built `AccountCapabilities`,
  `PushConfig`, shared lane lease, shutdown token, `PushTasks`,
  `WebhookRegistry` and `EwsRegistry` (see [push.md](push.md)).
- **Scope index**: `Arc<RwLock<CursorIndex>>` and `Arc<RwLock<FolderTree>>`.
- **Mail validator cache**: the bounded LRU `etag_index` (below).
- **Trash cache**: `MailboxRouter` resolves `deletedItems` once per mailbox
  per opened account (primary key empty, shared key its routing key). Only a
  resolved, nonempty id is cached; a missing or empty id is a lookup contract
  violation with the move unsent, and a failed lookup propagates. The literal
  `deletedItems` is a valid move destination but not the id
  `container_is_trash` compares against, so answering with it would turn
  "destroy a thread already in Trash" into a no-op move reported as success.
- **`PublicFolders`**: policy, routing and metadata snapshot, discovery
  completeness and the bounded item-class cache.
- **Priority and bandwidth**: `set_priority` and `set_bandwidth_cap` delegate
  to the account's own `AccountNet` fork. Same-id reattachment keeps the
  bandwidth budget; cross-id retagging selects the destination budget.

Reopen is engine-delegated. A replacement has fresh caches, lane lease, EWS
ledger, pending gaps and shutdown token; the engine drains the retiring
session set before starting the replacement's lanes. Health lives in the
engine.

## Validators

`crates/graph/src/etag.rs` defines the crate-private `GraphETag`.
`from_odata_annotation` keeps an observed entity tag; `from_change_key` wraps
an opaque change key as `W/"<changeKey>"`. No string converts implicitly, and
`graph_etag` prefers the OData annotation. The mail cache, hydration
observations, preflight maps and `MessagePatch::etag` hold typed validators;
batch builders convert to strings only when serializing headers. Weak
validators keep their exact spelling, and shared validation admits `W/` or
`w/` (see [types/mutation.md "Shared entity validators"](../types/mutation.md#shared-entity-validators)).

Shared account values (`ContactCard::version`, `CalendarEvent::version`,
fingerprint versions) are `ServerVersion::ETag` with protocol and object
type. EWS read versions keep `Protocol::Ews` and cannot enter Graph REST
conditional writes. Callers pass read versions back unchanged.

The mail `etag_index` is a `HashMap<Arc<str>, _>` paired with a
`BTreeMap<u64, Arc<str>>` of recency tickets, so insert, hit and evict never
scan: the lock is taken once per hydrated page and once per mutation
preflight. `MESSAGE_SELECT` requests `changeKey`; the projection prefers
`@odata.etag` and otherwise wraps the change key. Which writes record, evict
or keep an entry is on
[mail-writes.md "Validator cache transitions"](mail-writes.md#validator-cache-transitions).

## Per-batch byte accounting

`GraphClient` has an optional `ByteTally`, and `GraphAccount::metered()`
returns an account view whose primary and every shared client report into one
fresh accumulator, since a foreign-mailbox request belongs to the batch that
made it. Both wire funnels record, so OneDrive chunk PUTs, the session cancel
and Autodiscover are counted. Each engine stream takes one accumulator and
each emitted batch `take`s it.

`metered()` clones the account into a second `GraphAccount` value over the
same account, with a metered `MailboxRouter` that keeps the shared Trash
cache. Every field that must be one thing per account is therefore
`Arc`-shared (maps, lane lease, EWS ledger, pending gaps, effect registry,
topology senders). A plain field holding account state would fork across the
metered view, and the halves would disagree, for example about whether push
is down. The tally is the one deliberately per-view field.

Both funnels record from the request-local `RequestByteCounter` handed to
`RequestBuilder::count_bytes_into`, not from the `Response`, so a failed
request counts its drained bytes. Hydration and mutation lanes turn request
errors into per-item failures and still emit a batch, so a success-only
record would report zero for exactly those batches. `EwsClient::execute`
records into the same tally on success and error. `GetStreamingEvents` feeds
no batch tally: its counter is complete only when drained, and push traffic
is not an engine batch.

One batch is many requests: a mutation chunk is the `$batch` plus one etag
GET per id the preflight re-read, and a delta walk pages. The declaration has
a `graph.quota` `QuotaScope` with the engine `AccountId` as its component, so
Graph's per-tenant bucket is per account.

## Execution budget

Every buffered Graph request carries a two-minute execution budget
(`GRAPH_EXECUTION_TIMEOUT`, `AccountSpec::execution_timeout`). Its clock
starts once the request holds its mailbox concurrency slots, so a queue on
the four-slot mailbox limit never spends it; it covers attempts, net's short
retry waits and the body drain. Without it a slow server could hold a request
for minutes before the engine learned anything. Streamed downloads and EWS
streaming never take it, and an `execute_aux` caller that passes its own
budget (the upload session) is exempt in favour of that budget. Long server
waits are returned at once with the hint (see
[net/request.md "Timeouts and deadlines"](../net/request.md#timeouts-and-deadlines)).

## Capabilities

`build_capabilities(push_config, has_shared_mailboxes)` in
`capabilities.rs`:

| Field | Value |
|---|---|
| `cursor_freshness` | `ServerIssued`: Graph mints `@odata.deltaLink` |
| `blob_range` | `Conditional`, per handle (`fileAttachment` only); no pre-download digest |
| `push` | `None` -> `None`; `Webhook` -> `Webhook` (out of process, `push_in_process()` false); `EwsStreaming` -> `InProcess` |
| `mutation.concurrency` | `ExpectedVersion` for mail flags and contact and event update and delete; mail move and destroy false |
| `mutation.replay_safety` | `None`: no client-mintable replay token |
| `mutation.reassertion` | `set_flags` and `destroy` true |
| `batching_policy` | `max_items: 20, max_wait: 100ms, flush_on_input_close: true` (Graph's `$batch` limit) |
| `rate_limit_class` | `Tiered`; `quota_signal: RetryAfter` |
| expiry | `requires_uidvalidity_recheck: false`; no history or delta token expiry (expiry is reactive: 410 or `InvalidDeltaToken`) |
| `filter_rule_shape` | `Rules`; all five filter flags true |

`pim_methods` is true for container, category, extended-property,
importance and is-read writes, the send and draft lifecycle,
`scheduled_send`, `scheduled_draft_send`, search, mail folder CRUD,
`identities_list`, vacation, typed hydration, contact and calendar
primitives, `directory_search`, `directory_enumerate` and
`host_attachment`. It is false for `remove_from_container`, `set_keyword`,
`set_label_membership`, standalone `attachment_upload`, `identity_update`,
`quota_get` and `origination_date`. `send_as` is derived per account: true
only while the shared-client map is non-empty, refreshed once if delegate
discovery widens it during `open`, so an account with no shared mailbox does
not promise a path on which every request would fail.

Conveniences: `starred = Category` (reserved `$flagged` maps to
`flag.flagStatus`); replied and forwarded set `PidTagLastVerbExecuted` 102
and 104; `label` and `folder` are `Category`; `mdn_sent_keyword = None`,
because `isReadReceiptRequested` is read-only.

`Account::protocol` returns `Protocol::Graph`, including for inherited
default-method refusals, and local refusal helpers build through
`AccountError::unsupported`.

## Settings

`identities_list` returns the primary `me` profile as the default identity;
Graph identity ids are email addresses. `identity_update` and `quota_get`
are unsupported. Vacation get and set map to
`mailboxSettings.automaticRepliesSetting`; a start or end outside the
representable instant range is `Request(Malformed)`, never clamped.

## Caller-owned page cursors

Every paginated surface accepts and returns the shared `PageCursor`.
`paging.rs` owns one versioned `GraphPageCursor` envelope with disjoint
surface variants: contacts list and search, directory search, groups and
expansion, event range and search, mail thread and message search. Each walk
keeps its position data inside the envelope (admitted links, skip counts,
directory mode, event-search criteria, public-folder positions, mailbox-aware
mail state); the per-walk bindings are on the walk's own page. Every decode
checks version and surface before interpreting a position, URL positions pass
origin admission, and there is no bare-link or untagged legacy fallback.
Refusals are `AccountError::invalid_page_cursor` with `Protocol::Graph`: an
enterprise user expects a stale page to restart only that walk, without
searching another collection or resetting sync state.

The envelope (version 2) is bound to the account that minted it through an
`owner` field compared before the position is read, so a cursor from another
account is refused before any URL is admitted; a `/me` link continued under
another bearer would walk that account's mailbox. `GraphAccount::page_owner`
is read once at open: the API base, the bearer's user object id, the factory
client's route key (`me` or the shared mailbox) and the object id that route
resolved to. A factory built on a shared-mailbox client reads the bearer
subject through an explicit `/me?$select=id`, since `/users/{mailbox}` names
the mailbox, not who authenticates. The engine `AccountId` is not the
identity: what a position means depends on who the server authenticates.
This rests on the `TokenSource` contract that a source serves one principal
for its lifetime.

Public calendar and contact positions bind `public_page_owner`:
`page_owner` plus a random per-handle nonce. EWS may authenticate with an
independent Outlook source and endpoint whose identity is not readable here,
so those positions continue only on the handle that minted them.

Known limit: a shared mailbox is identified by its routing key. If that
address is reassigned between pages, a cursor can continue across the
reassignment. Resolving each mailbox's object id at open would cost a round
trip per mailbox for a case the rest of the handle does not detect either.

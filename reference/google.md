# bifrost-google reference

Factory-returned accounts have `bifrost_types::ClosingAccount` as their
outermost boundary. The shared `Account::close` contract governs admission:
calling close synchronously shuts admission, and work first polled afterward
refuses with `AccountClosed` / terminal `Cancelled`, including inherited
unsupported methods and new streams. Pure accessors and cursor classification
remain available. Admitted work retains provider shutdown behavior and
transmission evidence. Provider transport and resource guards remain in place
for work admitted before close; an enterprise user removing an account expects
new work to stop without hiding the outcome of an already admitted write.

Closed-account refusals, including push registration, use the shared
`AccountClosed` / terminal `Cancelled` classification. Active operations interrupted
by shutdown retain their existing transmission evidence and recovery.

Generic net translation receives the context throttle scope, falling back to
account scope, just like the provider status ladder. Response excerpts use
net's shared byte cap and truncation marker.

Every request declares its `ReplayPolicy`; the table lives at the call sites.
Label modify and absolute replacements use Idempotent. People updateContact
uses Never for its body etag; Calendar updates and RSVPs use Never for scheduling
side effects. Unabsorbed DELETEs are Never. Non-replayable requests stop at the
first ambiguous retryable status or in-flight drop; 401/429 refusals keep their
existing retries.

Current architecture of the Google Account-layer code under
`crates/google/src/account/`. Public surface is
`bifrost_google::account::{GoogleAccountFactory, PubSubConfig}`;
everything else is crate-private behind `Account` / `AccountFactory`.
The mail path uses a `GmailClient` for Gmail REST history-id sync,
Cloud Pub/Sub push, and flag canonicalization; People contacts and
Google Calendar ride alongside it.

Gmail response history IDs are decimal strings decoded once into the internal
`HistoryId(u64)` type for profiles, messages, history pages and watches.
Malformed or overflowing profile, history-page and watch IDs fail JSON decoding
and map to `Protocol(ParseFailed)` with acknowledged response evidence. Message
history IDs are optional version metadata: absent, malformed, overflowing or
non-string values yield `ServerVersion::Unavailable`, preserving readable mail
and sibling messages rather than hiding them because one version is unusable. Change requests
and watch state retain the validated type; cursor payloads retain their
existing numeric `u64` representation and subscription handles retain strings.

Gmail has no UID model and no mailbox-scoped server state. A single
`historyId` walks the account-wide change log, and labels play the
role of folders: one `CursorScope::Account` cursor per account, a
`changes_stream` paging `users.history.list`, and mutations routing
through `messages.batchModify` / `batchDelete`.

## Gmail project quota holds

`GoogleAccountFactory::with_quota_project(id)` configures the canonical
quota-consuming Cloud project identity and rejects empty or whitespace-only
input. Use the project NUMBER everywhere, consistently across factories.
This is a grouping identity only: no billing or quota-project header is sent.
The budget identity and net gate key are both `gmail-project|ID`.
`quota::project_budget` constructs that identity for client declarations and
local-hold error stamps, and `quota::project_hold_key` derives the net
`HoldKey` from that budget; local-hold decoding accepts only the Gmail project
namespace. Other provider holds cannot invent a Gmail project budget.

The shared request funnel accepts `reqwest::Method`, with no string-method
panic. After API surface selection, `gmail::endpoint::GmailEndpoint` resolves the Gmail
path once and owns its quota units and data-concurrency admission. Watch and
stop identities bypass the data queue, including when query parameters are
present. History error contexts carry the same endpoint identity instead of a
separate boolean. Gmail endpoint resolution runs only after the typed API view selects Gmail.
Calendar, People and Drive views select their service explicitly; URL spelling
never selects initial quota, concurrency or error attribution. The shared
transport still matches configured URL roots to refuse cross-service redirects.


Error contexts explicitly distinguish Gmail, Calendar, People and Drive.
Only the Gmail surface can select the project budget. On Gmail,
`dailyLimitExceeded` means the project's daily API limit and remains
`Server(QuotaExhausted)`. `rateLimitExceeded` remains `Server(RateLimited)`;
Google's documentation disagrees on user versus project scope, so the client
conservatively treats that reason as project-wide. `userRateLimitExceeded`,
a concurrent-request 429 (even with a `rateLimitExceeded` reason), and
undocumented `quotaExceeded` remain account-scoped and never stamp the
project budget. Without a configured
project, throttling retains `ThrottleScope::Account` and has no project gate.
Calendar and People daily or rate errors never stamp or record it. Typed API handles select the request surface. Redirect admission uses the most
specific configured URL path root, including when bases share an origin or nest
under the Gmail base. Google rejects
cross-surface redirects with a terminal net `Error::RedirectRejected` before dispatching the
target; same-surface redirects continue through net's normal policy. A
request-level net redirect guard keeps the initial gate, observer, quota cost
and concurrency attribution valid for the whole redirect walk. This applies
to typed and raw builders, including the raw Drive session-creation POST;
pre-authenticated Drive chunk uploads and cancellation use the same guarded
builder funnel and disable redirects. Session creation accepts a `Location`
only on the configured Drive origin's `/upload/drive/v3/files` subtree
(the exact path or descendants, matching scheme, host and port, without userinfo).
The default is HTTPS `www.googleapis.com` on port 443. Chunk PUT and cancellation
validate that surface again before dispatch. A successful session-creation
response cannot authorize sending to Gmail, Calendar, People or another host. Thus Calendar/People cannot redirect into a held Gmail API, and
Gmail cannot record Calendar/People errors into its project hold.

The client observes each error response before net's retry decision and
resolves its deadline once. A delta-seconds `Retry-After` arrives already
anchored by bifrost-net at header receipt (`RetryHint::Until`) and the hold
keeps that monotonic deadline exactly (`HoldDeadline::from_instant`), with
the wall time only as its reporting projection; an HTTP-date stays absolute.
A provider hint wins. Without one, a daily limit waits until the next civil
date's midnight in `America/Los_Angeles`, using jiff zoned arithmetic and a
bundled timezone database. This is neither a fixed UTC offset nor an addition
of 24 hours: transition days can be 23 or 25 hours. A project rate limit without
a hint uses a one-second stamped fallback. The response carries the hold's
monotonic deadline as `ServerCause`'s `RetryHint::Until`, so the engine's
pacing ends when net's refusal does whatever the wall clock does, and net
records that deadline using its shared hold's maximum semantics.

Every Gmail request funnel attaches that gate: typed requests, raw builders,
`users.watch`, and `users.stop`. Label lifecycle polling and the watch renewer
therefore make no wire calls while held, including when a request was already
waiting for admission when another account recorded the hold. A local refusal
uses the hold's winning kind, stamps the same budget, retains prior attempt
evidence, and reports `RetryHint::Until` at the hold's monotonic deadline.
If a prior non-idempotent attempt was acknowledged, including a mutation that
returned a redirect, the refusal carries effective `InFlight` evidence and
reconciles through `ThrottledMidFlight`; it does not replay the mutation.
It never renews the deadline. Dropping all account handles and reopening on the
same Net does not erase the hold. Different project identities are independent.
Local refusals also retain `AccountError::is_local_hold()` provenance through
Google's error decoration, so the engine paces the operation without installing
or extending another shared hold for the same refusal.

`GoogleAccount::throttle_keys` declares the project budget for
`CursorScope::Account`, nonempty generic `ObjectId` work, label memberships,
and a push registration naming `CursorScope::Account` (the only request that
sends `users.watch`, which the project hold gate also refuses).
Those generic object hydration and mutation paths route only to Gmail;
Calendar and People have separate typed `EventId` and `ContactId` APIs.
Other cursor scopes and membership kinds declare no Gmail project budget.
The declaration and the stamped error therefore name the same engine bucket,
including across accounts on one project.

Holds are in memory only. Raising the provider quota early does not clear an
already recorded deadline; it expires naturally. Recovery under a daily hold
can end with "recovery wait budget exhausted" before midnight. That is intended:
the recovery lane is bounded, and exhaustion does not authorize another wire
attempt through an active project gate.

## Module layout

Public modules:

- `account` - public `GoogleAccountFactory` and `PubSubConfig`; the
  opened account itself is returned inside `OpenedAccount`.

Internal modules:

`crates/google/src/account/`:

- `mod.rs` - crate-private `GoogleAccount`, public
  `GoogleAccountFactory`, `impl Account`.
- `capabilities.rs` - `AccountCapabilities` builder.
- `cursor.rs` - `GmailChangeState`, envelope encode/decode,
  `cursor_from_state`.
- `scopes.rs` - `discover_cursor_scopes`, `discover_memberships`,
  `scope_lifecycle_stream`, `ScopeCache` / `ScopeSnapshot`.
- `inventory.rs` - inventory pass and `get_stream` hydration.
- `changes.rs` - history-id driven change stream.
- `push.rs` - Cloud Pub/Sub `watch`/`stop`, `PubSubConfig`, the
  `PubSubControl` watch actor, and the process-wide `MailboxWatch`
  registry that coordinates `users.stop` across instances of one mailbox.
- `mutation.rs` - `bulk_set_flags`, `bulk_move`, `bulk_destroy`.
- `pim.rs` - mail primitive dispatch facade and shared local error helpers.
  Its `pim/` modules own separate responsibilities and their tests:
  `labels_single.rs` owns single-message/thread label writes and relocation;
  `compose.rs` owns send, drafts, `MailDocument` and rendering;
  `hydrate.rs` maps Gmail message/thread payloads through the shared MIME selector;
  `search.rs` adapts search requests to the shared query encoder;
  `settings.rs` owns containers, identities and vacation settings.
  `pim/test_support.rs` supplies shared hermetic fixtures.
- `filters.rs` - Gmail settings filter list/create/delete and
  typed-rule mapping.
- `query.rs` - shared Gmail query encoder; search predicates adapt to filter
  conditions before encoding. Stored filters retain native criteria fields,
  routing query fallbacks through the same escaping, grouping, date and
  container encoder. The public predicate types remain separate.
- `flags.rs` - Gmail-label-to-IMAP-flag canonicalization and the
  reverse `LabelPatch` translation used by mutations.
- `blobs.rs` - `open_blob` / `open_blob_range` over Gmail
  attachments, plus `open_raw_rfc822` (whole message via `format=raw`,
  decoded by `inventory::raw_bytes`).
- `cloud.rs` - `host_attachment`: Drive resumable upload + sharing
  permission, one call. Session POST uses the raw `account_net()`
  builder (sets `X-Upload-Content-*`, which typed `post` cannot); the
  pre-authed chunk PUT skips auth (`.without_bearer_auth()`) and
  resumes on 308 via `Range: bytes=0-N`. A 308 never advances by the bytes
  just sent, so it can never silently skip a gap. An ABSENT `Range` on a 308
  is Google's documented "no bytes received yet" and reads as offset 0; the
  progress check below then refuses it (no progress from offset 0, or a
  regression after earlier progress), so it is never resumed past. The
  shared `bifrost_net::resumable::UploadDriver` bounds total chunk attempts to the expected chunk count plus
  eight, so malicious tiny progress cannot hold the caller forever. Then a
  `permissions` POST (`type: anyone` / `type: domain` + account domain)
  and a `webViewLink` GET. The chunk PUTs and the session cancel run with
  per-request `follow_redirects(FollowRedirects::Disabled)`, so every 3xx
  reaches this module as a plain response and nothing is ever sent to a
  `Location`. Drive's 308 carries a `Range` and no `Location` and arrives as
  progress; any other 3xx, or a 308 WITH a `Location`, is a redirect the resumable protocol
  never uses and is `Protocol(ContractViolation)`, without echoing the
  server-chosen `Location`. The permission body, and so the account domain,
  is derived before the session POST: the account email is Gmail's own
  profile value, so one with no domain is `Protocol(ParseFailed)` with
  `AttemptCause(Unsent)`, refused with nothing sent rather than after the
  upload, which would leave an uploaded file nothing shares.
  The upload's local refusals are classified by what happened, and only
  those raised before any request blame the caller: a mismatched declared
  size or an empty payload is `Request(Malformed)`, refused before the
  session POST, so no session exists to cancel. The refusals that follow a
  complete response carry `AttemptCause(Acknowledged)`: a 2xx session response with no `Location`
  is `Protocol(MissingField)`; a `Location` that is present but not
  visible-ASCII text, or not an absolute http or https URL with a host, is
  `Protocol(ParseFailed)`, since accepting it would send every chunk PUT and
  the cancel to a bogus URL. An absolute URL outside the configured Drive upload
  surface is `Protocol(ContractViolation)` and is refused before any chunk or
  cancellation is sent; a present 308 `Range` that does not parse
  is `Protocol(ParseFailed)`; a 308 claiming bytes never sent, fewer bytes
  than it already reported, or every byte without completing the upload is
  `Protocol(ContractViolation)`. A chunk that made no progress is legal
  (Drive documents resending from its reported offset), so refusing it,
  like the exhausted chunk-attempt budget, is this crate's own limit:
  `Internal(LimitExceeded)`, terminal `InternalFailure`. A misaligned chunk
  size or an empty payload reaching the chunk loop, and the loop ending
  with neither a file response nor a refusal, are unreachable by
  construction and map to `Internal(InvariantViolated)` with no attempt
  cause.
  A resumable session is server-side state that Drive holds for about a
  week, so any failure of the upload leg cancels its own session on the
  way out. Account shutdown interrupts the chunk loop and awaits that cleanup;
  session creation is allowed to finish so its response can supply the cleanup
  URI, and completed uploads finish their sharing leg. Cleanup uses one
  un-retried `DELETE` against the session URI, bounded by its
  own deadline (`GDRIVE_CANCEL_TIMEOUT`). Its success, failure or unconfirmed
  outcome is a typed compensation of the session step; it never replaces the
  primary error. 499, 404 and 410 confirm cancellation. An unfollowed redirect
  is a Failed compensation with its actual response error; an unadmitted URL
  sends no cancel and records no compensation. Session creation, accepted chunks,
  the completed file and the sharing permission are separate historical effects.
  Non-final failed chunks update UploadSession; a failed final chunk creates an
  incompletely identified CloudFile. A successful permission POST followed by a
  failed webViewLink GET has an effectless primary and a committed permission.
  These effects are Repeatable relative to hosting: replay may leave expiring
  sessions or unlinked files, so recovery follows the failed leg. No session URL
  enters scopes, and the chunk PUT and the cancel are both sent
  `credential_url()`, so their failures pass through
  `bifrost_net::Error::redact_request_text` inside the transport and the
  transport's error text cannot carry the URL into an export, neither as the
  primary error nor as the compensation. A successful session status without a usable
  Location raises application to Uncertain, because the session may exist.
  Dropping the future cannot await cancellation and spawns no detached cleanup.
- `error.rs` - translation boundary from `crate::Error` to
  `AccountError` via the central `AccountErrorBuilder`.

`crates/google/src/gmail/api.rs` is the Gmail wire wrapper used by these
modules. `gmail/types.rs` owns the shared Gmail responses, including inventory
list pages; inventory calls the same list method as search. `gmail/endpoint.rs`
owns method costs and data-concurrency classification. `gmail/quota.rs` owns
project holds and deadline policy; `quota.rs` retains the API surface enum and
its crate-local import door. `calendar/{api,types}.rs`,
`people/{api,types}.rs` and `drive/{api,types}.rs` own their service-bound views,
wire representations and extracted URL encoders. Account modules retain domain
mapping and multi-step sequencing. `transport.rs` owns attachment, byte tallying,
recorded sends and shared configuration; `client.rs` and `types.rs` retain
crate-local import doors without duplicate implementations. The original mail
handle is named `GmailApi`, with `GmailClient` retained as a crate-local import
alias; CalendarApi, PeopleApi and DriveApi borrow that shared attachment. Every dynamic label, thread, message, attachment, draft,
filter, send-as, and page-token component is passed through
the matching `bifrost_net::url` path or query encoder before URL
assembly. The Drive hosting path applies the path rule to returned
file ids.

## GoogleAccount / GoogleAccountFactory

Consumers construct `GoogleAccountFactory` with
`from_access_token(token)` (raw) or `from_token_source(Arc<dyn
TokenSource>)` (shared source, read live per request), then optionally
attach a `PubSubConfig` via `with_pubsub_config`/`with_pubsub_topic`.
`from_token_source_with_net(source, net)` uses an application-owned `Net`,
including its transport, shared governor and registries; attachment still waits
for `open(account_id)`.
The factory is the only public entry point; the raw `GmailClient`,
Gmail wire DTOs, and crate-local `Error` are `pub(crate)`.

### Four independent API bases

The crate talks to four Google surfaces, and each base is configured
separately because none can be derived from another:

| Surface | Production base | Override |
|---|---|---|
| Gmail mail | `www.googleapis.com/gmail/v1/users/me` | `from_access_token_with_api_base` / `from_token_source_with_api_base` |
| People (contacts, directory) | `people.googleapis.com/v1` | `with_people_api_base` |
| Calendar | `www.googleapis.com/calendar/v3` | `with_calendar_api_base` |
| Drive origin | `www.googleapis.com` | `with_drive_api_base` |

Calendar shares a HOST with Gmail but not a path root, so it cannot ride the
Gmail base; People differs in both. All four compose, so a harness can redirect
any subset.

Calendar defaults to its production base. A harness supplies the full Calendar
API base, including its path root, through `with_calendar_api_base`. The
override is per factory, so accounts in one process can use different
Calendar endpoints.

Rate limits are registered against hosts derived from the configured bases.
Each bucket is scoped by engine account identity AND API surface (Gmail, People,
Calendar or Drive). Every buffered request selects that scope in the shared
send funnel, including raw Drive builders. Thus production APIs sharing
`www.googleapis.com` do not debit Gmail quota units or wait behind mail
hydration: users expect calendar reads to remain independent of mail traffic.
Gmail uses method quota costs; the other surfaces use request costs. Drive
registers the host of its configured origin. Malformed base overrides fall back
to the corresponding production host for registration. Declaring several scopes
on one host does not warn at attach; `bifrost-net` warns only if a request
reaches that host without an explicit scope, which this funnel never does.
For redirect admission, a URL under no configured base is classified Drive: the
production case is a server-issued Drive resumable-upload session URL, which the
Drive bucket meters. Such a request goes unmetered client-side only when its
host has no registration (redirected test bases, or a session URL on another
host). It is still bounded by Google's 429s. Refusing it would fail a user's
attachment upload in order to protect a budget the server enforces anyway.

### Gmail data concurrency

`GMAIL_DATA_CONCURRENCY` is an explicit local policy of 32, equal to the
hydration fan-out width (`HYDRATE_BATCH_SIZE`), not a discovered Gmail ceiling.
Gmail enforces an unpublished per-user concurrent request limit shared across
all clients of that user; no local bound can guarantee staying under it.
This bound prevents concurrent walks and scopes from multiplying the per-walk
width. `FullWithBlobs` issues two requests per hydration future, so even one
walk previously peaked near 64 data requests.

Each Gmail data request adds a weight-1 `RequestBuilder::concurrency_limit`
claim. `AccountNet::shared_concurrency_limit` supplies the handle from its
per-Net registry, keyed by `LimitKey::namespaced("google.gmail", components)`
with engine account id and Gmail API base origin (scheme, host and effective
port) as separate length-prefixed components.
The client retains the handle, so overlapping clients for that key share it.
Typed requests and raw-builder Gmail mutations are covered. `users.watch`
renewal and `users.stop` are independent of this concurrency queue; rate
admission, token refresh and retries still apply. Calendar, People and Drive
remain ungated: they share the account transport, have narrow fan-outs, and
advertise no concurrency limit. There is no account-wide concurrency claim.

### Execution budget

Every buffered Google request carries a two-minute execution budget
(`GOOGLE_EXECUTION_TIMEOUT`, `AccountSpec::execution_timeout`). Its clock starts
once the request holds its Gmail concurrency slot, so queueing behind a busy
backfill never spends it; it then covers the attempts, net's short retry waits
and the body drain. Without it a slowly answering server could hold a request
in the transport for minutes before the engine learned anything. Payload doors
are exempt (`GmailEndpoint::carries_payload`: message and thread fetches,
attachments, sends and drafts, and any unlisted endpoint; and every Drive
request built through `execute_builder`, which are upload sessions and their
chunks): a healthy 25 MB message over a slow link outlasts any fixed budget,
and net's inactivity timeouts still catch a stall. The Drive cancel keeps its
own end-to-end timeout.

### Per-batch byte accounting

`GmailClient` carries an optional `ByteTally`. `metered()` hands back a handle
that is one `Arc` bump over the same client and reports every request's
request-local `bytes_in` into a fresh accumulator; each engine
stream takes one at construction and each emitted batch `take`s it, so
consecutive batches partition the traffic. The record sits at `send_recorded`,
the single point every buffered request leaves through, which is what keeps
`delete`, `post_no_content` and caller-built `execute_builder` requests counted
rather than free. It records from the request-local counter, not from the
`Response`, so a FAILED request contributes too: the mutation lane turns a
refused `batchModify` / `batchDelete` into per-item failures and still emits a
batch, and the `batchDelete` permission fallback's refused primary call is pure
error-path traffic.

This matters because one batch is routinely many requests: an inventory batch
covers a `users.messages.list` page plus up to 32 concurrent
hydration futures, whose requests share the Gmail data bound, and a mutation batch covers `batchModify` plus any
label refresh and per-id TRASH fallback. The two remaining zero-valued sites are
genuinely synthetic - `discover_cursor_scopes` returns a constant, and a
`discover_memberships` cache hit performs no request - and say so at the call
site. Blob batches keep their own exact transferred size and do not use the
accumulator. `open_raw_rfc822` takes its size from the request-local response
tally before decoding the base64url MIME field, so it reports the JSON
envelope bytes rather than the smaller decoded message. The Drive
resumable-upload session in `cloud.rs` builds its own
requests off `account_net()` and so sits outside the accumulator; it feeds no
`bytes_in` field, so no lane reports a number it did not measure.

`GoogleAccountFactory` carries an `Arc<GmailClient>` and an optional
`PubSubConfig`. `open(account_id)` asks the client for an
account-scoped clone attached to `bifrost-net` under the engine
`AccountId`, does one `users.getProfile` round-trip, decodes
`profile.historyId` into a crate-private `HistoryId(u64)` (a present non-number
is `Protocol(ParseFailed)`, not a missing field), and stores the
`GmailChangeState` as `seed_state`. The opened `GoogleAccount` retains:

- `client: Arc<GmailClient>` (crate-private REST wrapper).
- `capabilities: AccountCapabilities` snapshotted at open.
- `profile: GmailProfile` for `email_address` and history-id
  identity checks downstream.
- `seed_state: OpaqueChangeState` used by
  `establish_initial_cursor` to mint a cursor without a second
  network call.
- `pubsub: Arc<PubSubControl>` holding the watch actor command sender,
  shutdown token, due-time watch, gap/fresh flags and lane lease. The actor owns the
  optional config, lifecycle state, active-handle set, and its claim on the
  mailbox's shared watch exclusively. It is built from the profile's email
  address, the key under which instances coordinate `users.stop`.
- `scope_cache: Arc<ScopeCacheState>` for the shared label vocabulary used by
  canonicalization: an `RwLock<ScopeSnapshot>` for the snapshot plus a
  `tokio::sync::Mutex` that serializes refreshes and invalidations. Membership
  discovery returns a fresh cached snapshot without a request; stale reads
  re-check after taking the lock. Container listing still fetches the latest
  server view, but its write uses the same lock. Lifecycle diff state is
  held separately in account-owned `lifecycle_baseline`. Lifecycle polls refresh
  this same vocabulary under the shared lock before announcing changes.
- `lifecycle_baseline` retains the last observed label snapshot and undelivered
  lifecycle events across replacement streams.
- `shutdown: CancellationToken` for the watch actor, cancellable account
  streams, adapter-wrapped PIM, People, and Calendar futures, and Drive cleanup.
- `set_priority` / `set_bandwidth_cap` delegate to the underlying `AccountNet`.

Clients (`from_access_token` or `from_token_source`) retain their parent
`Net` without attaching a placeholder account. `open(account_id)` is
the first point that mints an `AccountNet`, under the engine id. A
failed open detaches that registration before returning the error.
`GoogleAccountFactory::from_token_source_with_net` accepts a consumer-owned
`Net`; callers still interact with opened accounts through the shared `Account`
trait.

`AccountFactory::open(account_id)` returns `OpenedAccount` with an
always-empty skip lane (single-namespace account; open probes only the
principal's own profile). `reopen`
flows from the engine: it drops the previous `Arc` and calls the factory
again with the same `AccountId`. The factory holds the credentials and
client, so the new `GoogleAccount` carries a fresh
`shutdown`/`pubsub`/`scope_cache` and reads the current profile at open. The
engine's reopen subscribes on the replacement before it tears down the old
handle, so the two instances briefly share one mailbox and one remote watch;
see the push section for how that is kept from killing the fresh watch.

`close()` is idempotent and cancellation-safe. It marks `closed` and cancels
`shutdown` synchronously, before the returned future exists, so the watch actor
and the push and scope-lifecycle streams are retired whatever the caller does
with that future. The future then makes a best-effort `users.stop` call for a
locally active Gmail watch, unless another instance in this process holds a
live watch on the same mailbox (see the push section) - it needs the
transport, so it cannot precede the detach - and clears the watch state; the `bifrost-net` detach runs from a drop
guard constructed before the future is returned, and therefore happens on
completion, on mid-poll cancellation, and when the future is dropped
without ever being polled. A stop
failure is classified and logged but cannot keep a closing account alive. The
one thing a dropped close future cannot guarantee is the remote half: Gmail
may keep delivering until the 7-day watch expires.
Every later `close()` waits on a completion flag the same drop guard publishes,
so a concurrent close returns only once the first close's teardown completed
or its owner dropped it, never while `users.stop` is still in flight.
`Drop` also cancels and detaches as a fallback when a consumer omits
`close()`. The watch actor and `push_stream` both select on
`shutdown.cancelled()` and retire cleanly. The scope lifecycle stream selects
on it during both its polling wait and an in-flight `labels.list` request, and
stops before emitting queued lifecycle events. The token is also threaded
through inventory, changes, hydration and mutations. `repair_inventory`,
membership discovery and blob reads use the adapter's stream wrapper. PIM,
contacts and Calendar futures use its future wrapper. A cancelled active future
carries conservative in-flight evidence; event and contact updates explicitly
require reconciliation because a first leg may already have committed. The
generic wrapper deliberately adds no target scope: after an event move the
original scope may be wrong, and it has no operation-owned continuation state.
Drive hosting handles the token internally so shutdown of an active upload
awaits session cleanup rather than dropping the multi-request future.

## Capabilities

`gmail_capabilities()` in `capabilities.rs`:

- `cursor_freshness: CursorFreshness::ServerIssued`. The `historyId` is
  server-issued and monotone per account; trusted without a local clock.
- `blob_range: BlobRangeSupport::No`. Gmail attachments arrive base64url inside
  a JSON envelope with no HTTP Range surface; `open_blob_range` enforces it.
- `blob_digest_pre_download: false`. Attachment metadata carries
  no digest separate from the body.
- `push: PushCapability::OutOfProcessPubsub`. Push lives on Cloud Pub/Sub, not a
  connection bifrost owns; `push_in_process()` is false and consumers wire their
  own subscriber feeding `InvalidationSink`.
- `mutation.concurrency: ExpectedVersion` enables event update, delete and RSVP
  only. Gmail `batchModify` has no conditional history-ID primitive; versioned
  bulk mail refuses supplied tokens before I/O.
- `mutation.replay_safety: MutationReplaySafety::None`. No client-mintable
  dedup token; the engine's cohort key never reaches the account.
- `mutation.reassertion: { set_flags: true, destroy: true }`. Gmail ids are
  immutable and `batchModify` / `batchDelete` converge when reapplied; the flag
  judge is described under "Flag observation and reassertion capability".
- `batching_policy: BatchingPolicy { max_items: 1000, max_wait:
  75ms, flush_on_input_close: true }`. 1000 = Gmail's `batchModify`
  cap.
- `rate_limit_class: RateLimitClass::Tiered`. Per-user quota units,
  not a uniform rps cap. Gmail publishes a per-user rate of 250 quota units
  per second; the Gmail host bucket is deliberately registered below it, at
  100 units/s with a 100-unit burst, so a backfill leaves headroom for the
  interactive traffic sharing the same per-user budget.
- `quota_signal: QuotaUnits`. Every Gmail request debits the published
  per-method cost, applied in `GmailClient::execute` and, for the raw batch
  mutation builder, by calling `GmailClient::gmail_quota_cost` directly.
  Method costs are transcribed from Google's published quota table (May 2026
  revision, rechecked August 2026) in `client.rs::gmail_quota_cost`, which
  carries the provenance note. A Gmail method absent from that table is billed
  at 20 units rather than 1, so an unchecked method cannot under-charge. The
  host `cost_default` of 1 unit applies only to the non-Gmail Google surfaces
  sharing the transport (Calendar, Drive, People).
- `requires_uidvalidity_recheck: false`. Gmail has no
  UIDVALIDITY model.
- `historyid_expires_after: None`. No documented `historyId` retention window;
  expiry is detected reactively via `classify_history_error` (404/410 ->
  `RestartScope`), not on a timer. `describe_cursor` reports
  `CostClass::Expensive` only when the cursor envelope no longer decodes against
  the open account's email-address; that flips `SyncStrategy::ServerCursor` and
  `freshness` to `None`, prompting re-establish.
- `delta_token_expires_after: None`.
- `pim_methods`:
  - Supported: `add_to_container`, `remove_from_container`,
    `set_label_membership`, `set_is_read`, `send_message`,
    `draft_create`, `draft_update`, `draft_discard`, `draft_send`,
    `search`, `search_messages`, `containers_list`,
    `container_create`, `container_rename`, `container_delete`,
    `identities_list`, `identity_update`, `vacation_get`,
    `vacation_set`, `thread_hydrate`, `message_hydrate`,
    `address_books_list`, `contacts_list`, `contact_get`,
    `contact_create`, `contact_update`, `contact_delete`,
    `contact_search`, `contact_autocomplete`, `directory_search`,
    `calendars_list`,
    `events_in_range`, `event_get`, `event_create`,
    `event_update`, `event_delete`, `event_rsvp`, `event_search`,
    `event_autocomplete`, and `host_attachment` (Drive hosting).
  - Unsupported: `set_keyword`, `set_category`,
    `set_extended_property`, `set_importance` (Gmail has no
    message-importance field), `attachment_upload`, `container_move`,
    `scheduled_send`, and `quota_get`. The Gmail REST API has no
    scheduled-send lever (web-UI only), so a scheduled `SendRequest` is
    rejected `Unsupported(Send)` before any wire call, and
    `cancel_scheduled_send` / `reschedule_send` are `Unsupported`.
    A successful send receipt carries the nonempty Gmail message id as
    `SubmissionRef::Message`, which addresses the message. An empty id
    yields a locally generated `SubmissionRef::Correlation` token.
    `draft_send`'s per-call `save_to_sent` is ignored like
    `SendRequest::save_to_sent`, since Gmail files the Sent copy itself.
    `send_as` is likewise false, so a `Some(send_as)` request is the
    `Unsupported(Send)` branch of the rule stated on `SendRequest::send_as`.
- `filter_rule_shape: Rules`. Gmail filters are wired for
  list/create/delete plus local validation; `filter_update` is
  unsupported (no update/replace endpoint).
- `conveniences.starred: LabelMembership("STARRED")`. The shared
  `AccountConveniences::set_starred` dispatches to Gmail's `STARRED` label.
  Labels dispatch via `label: LabelMembership` (engine id), folders via
  `folder: ContainerMembership`.
  Replied and forwarded convenience shapes are `None` because Gmail
  derives that state from messages rather than exposing a writeable
  flag. `mdn_sent_keyword` is `None`: Gmail's read-receipt model is
  read-only, so `mark_mdn_sent` returns `Unsupported(MarkMdnSent)`.
  Hydrated `Message.importance` is always `Normal`.

## PIM primitives and conveniences

`pim.rs` implements the S1-W2 Gmail shape for the unified Account
trait.

Mail mutation primitives use Gmail label modification:

- `add_to_container` and `remove_from_container` dispatch to
  `users.messages.modify` or `users.threads.modify` depending on
  `MutationTarget`.
- `set_label_membership` is the same add/remove label operation.
- `set_is_read` flips Gmail's `UNREAD` label with inverted polarity.
- `set_keyword`, `set_category`, `set_extended_property`, and
  `set_importance` are `Unsupported` (see the capability list above).
- The Archive container is synthetic: adding to Archive is lowered as
  a relocation (see below), never as a label to apply; removing from
  Archive is a no-op (archive is the absence of a display container,
  not a native label).
- `move_thread` is ONE `threads.modify`: the add and every removal
  (the exclusive display containers plus the caller's `source` label)
  ride the same request, so there is no window where the thread sits
  in both containers.

One relocation rule, shared by `flags::move_placement_patch` between
the bulk `batchModify` driver, single-object builders in `pim.rs`,
and filter move/delete actions, so a consumer cannot get different wire semantics depending
on which entry point it reached. `INBOX` / `SPAM` / `TRASH` are Gmail's
mutually exclusive display containers: Gmail renders a message under
whichever of them it carries, whatever else is also attached. "Move
into `destination`" therefore lowers to *add `destination`, remove
every exclusive container that is not `destination`*:

- `INBOX` -> add INBOX, drop SPAM + TRASH (un-spam / un-trash).
- a user label -> add it, drop INBOX + SPAM + TRASH, so filing a
  spammed or trashed message actually takes it out of Spam / Trash.
- `archive` -> add nothing (it is not a Gmail label id, and Gmail
  rejects a modify that tries to apply it), drop all three.
- `SPAM` / `TRASH` -> add it, drop the other two.

Case-insensitive matches for the three system destinations are normalized to
their canonical Gmail wire spelling before entering `addLabelIds`; user label
ids retain the caller's exact casing.

An optional `source` is the one part the destination cannot imply - a
user label being filed out of - and it joins the same
`removeLabelIds`. It is skipped when it is the synthetic `archive`,
equal to the destination, or already implied. Identity compares known system
labels without ASCII case sensitivity, but compares opaque user label ids
exactly. Moving between user ids that differ only in case removes the source;
enterprise Outlook users expect filing out of one label to remove that label.

Composition renders MIME through the shared `bifrost-mime`
serializer (`render_rfc5322`, shared with IMAP send) and sends the
base64url message through Gmail. `MailDocument` keeps Gmail
orchestration (draft-patch apply, hydration) and emits `Bcc:` so Gmail
learns blind recipients:

- `send_message` stamps the requested origination instant, or the send
  second, into the UTC Date header. An explicit `draft_send` origination
  instant makes bifrost fetch raw MIME and replace the Date in the same
  `drafts.send` call, preserving other message bytes and the thread id.
  Replacement removes all existing Date fields and their continuations,
  including obsolete spellings with whitespace before the colon, so
  recipients see only the requested origination date.
  A DKIM-signed draft retains its header bytes. An unsigned draft needs a
  real header/body separator (`bifrost_mime::split_header_block`): without
  one the bytes are ambiguous between a header-only draft and a body run into
  its header, so the send is refused as malformed. With no explicit instant,
  `draft_send` hands Gmail the stored draft as-is. Gmail's Sent view uses
  the server's `internalDate` on hydration.
- `send_message` calls `users.messages.send`. Inline attachments are
  encoded into the MIME tree. Pre-uploaded attachment handles are
  unsupported (Gmail has no separate message-attachment upload).
- An HTTP 5xx from `messages.send` or `drafts.send` records an uncertain
  submission. Gmail may already have queued the message, so an outbox
  observes the outcome before retrying.
- A successful `messages.send` or `drafts.send` response with an empty
  message id still reports success and provider-managed Sent filing.
  The correlation token identifies the receipt locally. Users expect an
  acknowledged send to appear sent, since reporting failure invites a duplicate.
- `draft_create`, `draft_update`, `draft_discard`, `draft_send` call
  Gmail drafts endpoints. `draft_update` fetches the draft in `full`,
  projects editable fields into `MailDocument`, applies the patch, then
  replaces the draft with the re-rendered raw MIME. A patch selecting a
  sending identity without a From override saves that identity's send-as
  address as From, so users see the delegated sender they selected. An
  explicit From wins, and an explicit clear uses the account default.
  Omitting both fields preserves the stored From when present.
- `attachment_upload` returns `Unsupported`; large over-limit
  attachments use `host_attachment` (`cloud.rs`) -> Google Drive.

Search translates the shared `SearchRequest` AST into Gmail query
strings and uses `users.threads.list` for thread-shaped search and
`users.messages.list` for message-shaped search. `provider_query` lets
consumers use Gmail-specific operators such as `larger:5M`. Alone it is the
whole `q`, trimmed and otherwise sent as typed (whitespace-only is absent).
Beside a structured filter it is conjoined as a `SearchFilter::ProviderQuery`
leaf. That leaf is the same raw query inside the tree, parenthesised, and is
`Request(Malformed)` when blank or when it fails a delimiter screen: `()` and
`{}` must nest on one stack outside double quotes, quotes must close, and no
backslash may appear (no escape grammar is modelled). This is the shared
`embeddable_raw_query` screen in bifrost-types under Gmail's delimiter pairs.
The screen keeps the text from closing a group or quote it did not open; it does
not prove the text a well-formed Gmail expression. A blank `From`, `To`,
`Subject`, `Body`, `In` or `Labeled` operand is `Request(Malformed)` in search
and in stored rules alike, judged on the tree as written, before constant
folding: it would render as a valueless operator (`subject:`) Gmail gives no
meaning to, and folding it to "every message" could widen a rule that moves or
deletes mail. A rule listed from Gmail with a blank criterion is read back
unchanged, so recreating it is refused rather than guessed at.
The shared search contract permits providers to widen `Body` to message text.
Gmail has no body-only operator, so searches and stored rules send `Body`
as a free-text term. Gmail also matches headers such as the subject. A
subject-only hit can appear in search results or trigger a stored rule, and
`Not(Body(...))` excludes it. This follows Gmail's own message-text search
and keeps body search available on Gmail accounts. A value
that would lex as syntax (a colon, a leading `-` or `+`, a bare `OR` / `AND`)
is quoted in every field, so `Body("in:trash")` is a phrase, not the folder
operator. User labels (`Labeled`, and `In` for a non-system id) are sent as
`label:<id>`, though Gmail documents `label:` as taking the display name; that
id form is unverified against live Gmail. `Attachment(Any)` is `has:attachment`, `Attachment(Name)` is
Gmail's `filename:` (name or extension, word matching; blank is
`Request(Malformed)`), and `Attachment(MediaType)` is `Unsupported`: Gmail
has no MIME-type operator, and `filename:application/pdf` would be a
filename search. Both list endpoints explicitly send
`includeSpamTrash=true`; inventory and search therefore see the same
first-class Spam and Trash containers that history changes can name.
The inventory page walk calls the same `mail_list_query` builder as
search, including its page-token query encoding.

Container CRUD treats Gmail labels as `ContainerKind::Label` and returns
native label ids. System labels `INBOX`, `SENT`, `DRAFT`, `TRASH`, `SPAM`
map case-insensitively to the matching `FolderRole`; search and server-filter
container queries share that same case rule, including synthetic Archive.
User label ids retain exact case. Archive is a synthetic label-shaped
container with native id `archive` and `FolderRole::Archive`. Create,
rename, and delete call Gmail label endpoints. Each dispatched label mutation
marks the shared vocabulary stale afterward, including an attempt whose
response is ambiguous, so later flag translation refreshes before using the
old label list. Moving containers is unsupported because Gmail labels are
flat.

Settings primitives map to Gmail settings endpoints:

- `identities_list` and `identity_update` use
  `users.settings.sendAs`. Gmail stores the signature as HTML; when only
  `IdentityPatch.signature_text` is supplied, the client escapes its text and
  converts line breaks to `<br>` before writing. An explicit
  `signature_html` patch is sent as HTML unchanged and takes precedence.
- `vacation_get` and `vacation_set` use
  `users.settings.vacation`.
- `quota_get` returns `Unsupported`; the Gmail API profile exposes
  message counts but not storage quota bytes.

Hydration primitives use Gmail's `full` and `metadata` formats.
`thread_hydrate` calls `users.threads.get` and projects each message.
`message_hydrate` picks the cheapest format for the requested
`HydrationProjection`, parses common address and threading headers, maps
label ids to `MembershipScope::Label` memberships and canonical flags, and
surfaces attachment blob handles for `FullWithBlobs`. Hydration reads every repeated From, To, Cc, Bcc
and Reply-To field in wire order with the shared address parser, including
quoted-pair handling and RFC 2047 display-name decoding. Accepted addresses
survive malformed siblings, and any rejection marks `Message.incomplete` in
every projection. Users retain readable mail and see that the recipient list
is incomplete before relying on reply-all. The checked parser does not expose
accepted siblings on failure, so rejected fields require a second, tolerant
parse to retain them. `draft_update` reparses the same five address fields with
`bifrost_mime::parse_address_list_checked` before fetching inline attachments or writing.
Any rejected item returns `Request(Malformed)` and leaves the stored draft
untouched, so an update never writes a shortened address list. Accepted
addresses preserve quoted commas and escaped quotes without introducing
phantom recipients or re-encoding encoded-words.

Google Calendar maps shared lifecycle status, availability, visibility,
attendees, and recurrence on create/update. Organizer is server-derived
for created events; create payloads carrying a shared organizer are
rejected as unsupported rather than silently dropped.

The Gmail overrides for multi-call conveniences are:

- `move_thread` sends one `threads.modify` carrying the target add and
  every removal (the exclusive display containers plus the `source`
  label when supplied), as described above; there is no separate
  add-then-remove sequence. The implementation lives in the crate so
  it can own a cloned client inside the boxed future.
- `delete_thread` moves to `TRASH` unless the caller says the thread
  is already in Trash, in which case it calls `users.threads.delete`
  for permanent deletion.

Other conveniences inherit the trait default. `set_starred` routes
through `set_label_membership` because capabilities advertise
`LabelMembership`. `apply_label` and `remove_label` use the default
provenance dispatch for Gmail label ids. The synthetic `archive`
container is label-shaped for round trips, but applying it is the
documented relocation operation: it removes INBOX, SPAM, and TRASH
rather than adding a native Gmail label.

People contacts use `people/me/connections`, `people:get`,
`people:createContact`, `people:updateContact`, and `people:deleteContact`.
Auto-collected addresses (People `otherContacts.list`) are surfaced as a
distinct corpus: a synthetic read-only address book `google:other-contacts`
(no create / update / delete) appears in `address_books_list` carrying
`ContactCorpus::OtherAutoCollected`, and a `contacts_list` scoped to that
book id routes to `/v1/otherContacts` (read-mask limited to
names / emails / phones / metadata), stamping each card
`OtherAutoCollected`. Every other book, group, and card is
`ContactCorpus::Main`; `contact_get` derives the corpus from the resource
name (`otherContacts/*` -> auto-collected). The discriminator lets the
consumer route the two corpora to distinct local stores without matching
on the provider.
`contact_update` returns the contact's id afterwards in `ContactUpdated`.
People documents that an edit linking a contact to a profile (a verified
email or phone) can change its `resourceName`, so the `updateContact` answer's
name is the reported id and the target of a following photo leg. The update
decodes only the returned identity. An absent, empty or non-string name is
an unidentified success (`UpdatedWithoutIdentity`,
with the `Protocol(MissingField)` leaf); if a photo was still to send, it is
not sent to a guessed name, and the error carries a partial-commit record of
the committed fields leg (`Blocking`, targets incomplete). An Outlook user
expects acknowledgement that the fields were saved even if the response
cannot identify the contact. A photo failure
after a fields leg that renamed the contact records that leg `Blocking`
against the new name, since the original request addresses the old one. A
photo-only update returns the input id. Address-book moves are refused, so
nothing else changes the id.
`contact_create` reads the successful response's `resourceName`; an absent or
empty value is an acknowledged success without an id (`Created` with a
`CreatedWithoutIdentity` warning carrying the `Protocol(MissingField)` leaf with
acknowledged evidence), never a failure. Every Google create door applies the
same rule (`account::created`): Gmail drafts, labels and filters, Calendar
events and People contacts. Gmail draft and label creates decode their answer
into `CreateAnswer` (an optional id), not `GmailDraft` / `GmailLabel`, so an
answer that omits the id or the draft's `message` still reports the save. Only
an answer that is not a JSON object, or whose id is present but neither a
string nor `null`, stays an unreadable-success `Protocol(ParseFailed)` error.
Update fetches the raw `Person`, preserves its CONTACT source identity and
requires that source's ETag, and replaces only
fields named by the shared `ContactPatch`. Display-name updates rewrite the
first modeled name's given/family split while preserving unmodeled People name
fields and additional name entries. Create and update send email, phone and
postal address labels verbatim in the writable People `type` field, so a
custom label survives a save. People supplies `formattedType` as an output-only
display value. Readers use it as a fallback when People returns the literal
`custom` type with a nonempty display label. Create and update encode preferred
emails, phones and postal addresses with `metadata.sourcePrimary`, the People preference for
the contact source. Readers continue to use the merged `metadata.primary`
from People responses. Contact search sends the People empty-query warmup
before `searchContacts` so the cache is populated after mutations; a transient
warmup failure is ignored because it only primes the cache, while terminal
failures propagate. If modeled fields are acknowledged but a requested photo
update or deletion then fails, the error records the committed Repeatable
Updated contact effect with the photo request as its own Updated primary.
Application comes from the photo leaf; the original kind, scope, transmission,
recovery and timing are preserved. Replay refetches source metadata and converges
on the requested values; versioned photo updates are refused before I/O.
The account
exposes the synthetic `google:contacts` address book plus People
`contactGroups.list` groups. List/search accept no id, `google:contacts`, or
`contactGroups/*` ids; group-scoped queries filter returned contacts by
`contactGroupMembership`, and group-scoped creates include the matching People
membership. Groups are labels, not locations: every card reports its corpus
book (`google:contacts`, or `google:other-contacts` for an id with the
`otherContacts/` prefix), never a group. An update's `address_book_id` is
therefore accepted only as an echo of that book and is refused as
`Unsupported(ContactUpdate)` before I/O for any other target, group ids
included. Adding a membership would be a copy the synced card never shows as a
move, and the only membership to drop is `myContacts`, which hides the contact
from the main list; an enterprise user moving a contact expects it moved or a
clear refusal. A versioned echo-only patch is still refused, since no write
would enforce the version. The shared `photo_url` is read-only; photos are
written as bytes. A URL set or clear is refused because People
`updateContactPhoto` requires image bytes, not a URL, and a create carrying
`ContactCreate.photo_url` is refused `Unsupported(ContactCreate)` before I/O
rather than creating the contact without the photo the user set - a URL copied
from a Google card included. Both refusals carry
`UnsupportedReason::DataRepresentation` and a `PhotoUrl` / `Unwritable` field
violation, so a copy flow can drop the URL instead of reading the refusal as
"this book takes no creates"; a versioned patch carrying a raw photo is refused
with a `Photo` / `ExclusiveWith(ExpectedVersion)` violation in the same pass.
Raw `ContactPatch.photo` updates call `updateContactPhoto` (its field mask
travels in the body, not the URL), and clearing that field calls
`deleteContactPhoto`. On read, `photo_url` skips People's `default` photos
(the generated letter avatar shown when nobody provided one; an absent
`default` is proto3 JSON for false) and prefers the provided photo People marks
`metadata.primary`, else the first provided one, so a card reports a photo only
when the contact has one.

Both `pim_methods.directory_search` (non-empty lookup) and
`pim_methods.directory_enumerate` (empty-query enumeration) are true.
Directory pages default to `truncated: false`; continuation remains in
`next_cursor`.

`directory_search` (organization directory / GAL, distinct from the personal
`contact_search` corpus) returns `Page<DirectoryCard>`. An empty query
enumerates via `people:listDirectoryPeople` (no warmup); a non-empty query runs
`people:searchDirectoryPeople`, preceded by an empty-query warmup like the
`searchContacts` family. Both use `sources=DIRECTORY_SOURCE_TYPE_DOMAIN_PROFILE`
and a `names,emailAddresses,phoneNumbers,organizations` readMask; email-less
rows are dropped, the first email is the key and the rest fill
`additional_emails`. Authorization failures, including missing directory scope,
propagate on warmup and every query page. A 403 cannot distinguish an absent
directory from withdrawn access. Enterprise users expect an actionable refusal,
rather than an apparently empty organization. Transient warmup failures still
fall through to the authoritative query.

Google Calendar RSVP fetches the raw event, updates only the matching
account attendee's `responseStatus`, and sends the attendee array back
with unmodeled attendee fields preserved. It selects the provider attendee
marked `self: true`, falling back to a case-insensitive profile-email match
when Google omits that marker; if no account attendee is present, RSVP is
`Unsupported(EventRsvp)` because the event state offers no target. `Delegated`,
`Unknown`, and future shared RSVP statuses are refused as
`Unsupported(EventRsvp)` before the event is fetched because Google has no
safe `responseStatus` mapping for them. Event status maps through Google
Calendar `status` on read, create, and update; an absent `status` reads as
`Confirmed` (Google's documented default), so `Unknown` means only an
unrecognized value. Event search sends `showDeleted=true` only when
`EventSearchRequest::include_cancelled` is set (default `false`, where Google
hides cancelled events), on both the single-calendar and cross-calendar paths;
the cancelled stubs that returns cross the tombstone-tolerant projection
described below. Event search uses the
requested calendar when supplied; otherwise it walks the calendar list and
searches each, using an internal cursor that records the calendar id plus
the provider page token. `calendars_list` walks every `calendarList` page at
the provider's 250-item maximum, rejects repeated page tokens, and has a
finite 10,000-page request budget. It returns the whole `Vec<Calendar>`
rather than a `Page`, deliberately: the walk is bounded, a real account is
one page, and the trait reserves `Page` for corpora that are large by nature
(`contacts_list`). Each page is one ordinary request
against `www.googleapis.com`, so it debits the host `cost_default` of one
unit through the same governor as before; the paginated walk costs units
in proportion to the pages the provider actually hands back, and no
Calendar traffic rides for free. Calendar ids occupy path components on
event resource URLs, while the `events.move` destination occupies a query
value and uses the corresponding encoder. The two encoders differ only on
the complete `.` and `..` components, which the path encoder
double-escapes so the URL parser cannot resolve a provider id as path
navigation; in a query value dots carry no structural meaning. Cross-calendar
search respects the requested `limit`, never over-fetching at a calendar
boundary and clipping any loose provider page.

`events_in_range` reads the window on the viewer's clock (`EventRange::window`,
`reference/types.md`): a floating or date bound is the viewer's wall clock or
start of day, a zoned bound resolves in its tz-database zone (one nobody
resolves, and any missing or malformed bound, is refused `Request(Malformed)`
before any request). Google selects an all-day event by the midnights of the
CALENDAR's zone, not the viewer's, so a June 2 birthday on a calendar fourteen
hours ahead of the viewer can end before the viewer's June 2 begins; the query
therefore covers both the viewer's timed window and the viewer's dates read
at every midnight from UTC+14 to UTC-12 (fourteen hours each side), whole
seconds rounded outward with `timeMin` a second below the start (it compares
event ends strictly). `RangeWindow::admits` prunes the rows that cover let in:
timed rows by instant, all-day rows by their date labels against the viewer's
dates. A cancelled row is never pruned: it is deletion evidence for an
occurrence the consumer may hold. A page the pruning empties still carries
its continuation.

Range continuations use the owner-bound `google-page-3` envelope (see
"Caller-owned page cursors"). The provider token is bound to the calendar id, the planned window's exact instants and
civil dates, the viewer's zone, and the emitted selection and ordering
parameters (including `timeMin` and `timeMax`).
The local overlap guard can change even when the widened provider bounds
stay the same. A changed walk or a legacy unbound range cursor yields
`invalid_page_cursor` before any request, so an Outlook user switching weeks
or viewer zones reloads the view without skipping events. Equivalent bounds
that plan the same window can continue it. Page size can change between pages.

`events_in_range` requests `showDeleted=true` alongside `singleEvents=true`, so cancelled recurring
instances remain visible as `EventStatus::Cancelled` instead of disappearing
from a range reread. Google may return such tombstones with only
`originalStartTime`; the projection uses that value for both time fields so
the stable instance id and cancelled status can cross the shared
`CalendarEvent` surface. A cancelled STANDALONE event is a different shape
again - a bare stub carrying an id and `status: "cancelled"` and no `start`,
`end` or `originalStartTime` at all - and it projects with an empty-valued
`start` and an `end` of `None` rather than being refused (a cancelled event
with a start and no end likewise has no end, not a copy of its start): a deletion notice is
not a malformed event, and it is the notice `showDeleted=true` was asked
for. The tolerance is gated on the cancelled status. A LIVE event the
provider sends without times is still a projection error
(`Protocol(MissingField)`), and that includes a live event with a start and
no end: Google documents that an end is provided even when the event's end
is unspecified (`endTimeUnspecified: true`), so projecting a missing one as
zero-length would invent a duration the provider promised to state. The one
exception is `endTimeUnspecified: true`: there the provided `end` is a
placeholder, not a real end, so the projection discards it and
`CalendarEvent.end` is `None`, and a missing `end` on such an event is not
refused. A read-modify-write that echoes `None` into `EventPatch.end` sends no
end at all. `endTimeUnspecified` is not a writable Events property, so "no
end" cannot be written, and an empty (or whitespace-only) `end` a caller passes
is never sent as `dateTime: ""`. A patch carrying one omits `end`, leaving the
stored end untouched, so a write neither fails nor fabricates an end. That holds when the patch also
carries `start`: an echoed unchanged start cannot be told from a move without
fetching the event, and a real move past Google's stored placeholder end is
refused by Google itself. A create with an empty `end` is refused as
`Unsupported` before any request: an insert needs some end, and inventing one
is what the projection refused to do, so the caller must supply it. An
empty `start` has no "no start" reading and is refused as `Request(Malformed)`
naming `start`. All of this runs in `reject_unusable_write_times`, before any
request and, on update, before the calendar move, alongside the all-day check.
The same guard checks the SHAPE of every non-empty start and end, as
`Request(Malformed)`: a bare `YYYY-MM-DD` date for an all-day value (the write's
derived `is_all_day()`, or an explicit patch conversion instruction), an RFC
3339 timestamp with an offset for a timed one, or a local date-time beside a
`timezone`. Google would answer a bad value with a 400, which already
classifies as the caller's malformed input with nothing sent in error, and that
is honest on a create or a plain field patch. The local check exists for the
update that also moves the calendar: `events.move` has already succeeded when
the field patch is rejected, so the common malformed time shapes are refused
before the first leg. Accepted limit: the `timezone` NAME is not validated (no
time-zone database is carried, and a false refusal is worse than Google's
400), so an unknown zone combined with a calendar move can still leave the
event moved with a failed destination patch. That PATCH error retains its leaf classification and records the Blocking
Moved effect plus the destination Updated primary.
RSVP patches only `attendees` and re-sends no time.
Projection failures are per item, not per page. `page_from_events` routes a
refused event onto `Page::failed_ids` under its composite native id and
serves the rest of the page, matching how bifrost-jmap and bifrost-caldav
treat per-item conversion failures; collecting through `Result` previously
let one item destroy every neighbour in the page and left the walk no way
past it. Cross-calendar search concatenates the per-calendar `failed_ids`
into its aggregate `Page` rather than zeroing the lane. The shared typed start
owns `is_all_day()`, including a cancelled instance whose effective start comes
from `originalStartTime.date`. No independent bool can contradict that date.
Write and range guards inspect shared parsed kinds, and paired write bounds use
the shared compatible-shape and exclusive-end validation, each bound first
resolved in its IANA `timeZone` so the pair orders by instant however it was
spelled. A zoned bound carrying an instant another provider attached (an end in
the second pass of a fall-back hour, read from JMAP or CalDAV) is written as
that instant with its offset in the zone (UTC when a historical offset has
seconds), since Google reads a bare `dateTime` compatibly and would move it to
the first pass. Calendar update
uses `events.move` when `EventPatch.calendar_id` targets a different
calendar, then applies any remaining field patch against the destination.
Patch-local validation runs before the move, so a patch that could never
be applied cannot strand the event in the destination calendar.
That provider operation is non-atomic. If the move succeeds and the field
PATCH fails, the returned error preserves the PATCH's leaf classification,
chain, hint and destination scope. A committed Blocking Moved step names source
and destination Event ids; the Repeatable Updated primary names the destination.
The operation recovery protects replay with PartialCommit, CheckTarget and
ObserveOnly for retryable leaves, while leg_recovery preserves the PATCH advice.
Auth/permission and terminal leaves retain their class with the record.
No compensating move is issued.
A recurrence write (`EventPatch::recurrence_write`) always writes the
`recurrence` key; `RecurrenceEdit::Clear` sends `[]` (the Google idiom for
clearing RRULE/RDATE/EXDATE), while an absent recurrence, or a
`RecurrenceEdit::Set` carrying no rule and no dates (a copied read of a
one-off or an occurrence), omits the key. `update` drops such a `Set` before
its versioned no-field check and snapshot planning, so it is no change.
Google carries the timed/all-day distinction in the `start`/`end` shape
(`date` vs `dateTime`), not a flag. A patch with fewer than both bounds (an
empty `end` echo does not count) that asks for a mode - its explicit
`is_all_day`, else the kind of its `start`, else of its `end` - is checked
against the stored event's mode before any move (`partial_mode_request`,
`write_snapshot`): the event is read, a mode differing from the stored
`start` shape, or a stored `start` that shows neither, is refused
`Unsupported(EventUpdate)` before anything is written, the missing bound is
never filled in from the read, and the PATCH is conditioned on the read's
etag (a caller version differing from it is a conflict before send). After a
move the same check runs on the move response. Changing mode needs both
bounds. `Unsupported`, not `Request(Malformed)`: the patch is valid shared
input that other providers apply as it stands (CalDAV re-emits the stored
DTSTART/DTEND under the new value type, JMAP sets `showWithoutTime`), so a
`ClientBug` classification would be false. A patch carrying exactly one bound
is ordered against the other bound in the snapshot before any move and again
against the move response. Timed bounds
are compared by the instants their wire values name, including offsets
attached during encoding. Unresolved zones and bare wall clocks in a
daylight-saving fold or gap are left to Google. Timed bounds may be equal.
Google returns all-day dates verbatim, so an all-day end must be strictly
later than its start. An `endTimeUnspecified` placeholder is ignored when
checking a new start. A proven inversion is `Request(Malformed)`, so a
calendar editor can refuse a bad range before relocating the event. A patch
left with nothing to write, such as an `is_all_day` equal to the stored mode,
sends no PATCH.
Create and update attendee payloads accept only Google's `accepted`,
`declined`, `tentative`, and `needsAction` response statuses. Shared
`Delegated`, `Unknown`, and future statuses are refused as
`Unsupported(EventCreate | EventUpdate)` before any request; an update checks
them before moving the event so it cannot strand the event after the move.

Calendar event updates and `event_delete_if_version` accept caller ETags via
`If-Match`. A stale token maps to `ConcurrencyConflict`; unsupported token
kinds and versioned relocations are refused before I/O. No-version event
writes keep their previous behavior. `event_rsvp_if_version` reads the attendee array but preserves the caller's
ETag on the resulting PATCH, even if the GET returns a newer tag. A stale
caller therefore conflicts. Ordinary `event_rsvp` keeps its existing
unconditional behavior and lost-update window.

## Cursor envelope

`GmailChangeState` carries:

- `history_id: u64`.
- `profile_email: String`.
- `schema_version: u8` pinned at `1`.

`encode_gmail_state` serializes to JSON and wraps as
`OpaqueChangeState { protocol: ProtocolKind::Gmail,
envelope_version: 1, bytes }`. Serialization is an invariant boundary:
the data-only state must serialize, and an impossible encoder failure
panics instead of minting an empty poisoned cursor. `decode_gmail_state` rejects
wrong protocol, wrong envelope version, and wrong schema
version, each translating to `SyncState(SchemaIncompatible)`.
A payload that fails JSON deserialization takes the shared
`CursorDecodeFault::Malformed` classification, also `SchemaIncompatible`.
The shared contract rebuilds unreadable durable state, including dependent
backfill state. This gives a user with an unreadable saved checkpoint a clean
resync instead of repeated resume failures.

`decode_gmail_state_for_profile` layers an identity check on top: the decoded
`profile_email` must equal the open account's `email_address` under an
ASCII-case-insensitive comparison. A mismatch
returns `GmailLocalError::AccountIdentityMismatch`, translated to
`SyncState(SchemaIncompatible)` with support-only text naming both sides,
preventing a checkpoint
from one Google account being replayed into another (for example after the
consumer rotates accounts under the same persistence key).

`cursor_from_state` projects to
`ChangeCursor { scope: CursorScope::Account, server_state,
advanced_through: None, envelope_version: 1 }`. There is no
`advanced_through`; Gmail does not page over time intervals.

## Per-scope inventory / changes / hydration

`CursorScope::Account` is the only scope. `inventory_stream`,
`establish_initial_cursor`, `push_subscribe`, and the change
stream each reject any other scope with a
`SyncEvent::Terminated(AccountError)` whose kind is
`Unsupported(_)` and recovery is `Unsupported(_)` - the central
recovery mapping resolves an `Unsupported` kind to the terminal
`Unsupported` `RecoveryClass`.

Topology discovery declares the single Gmail namespace and its family
complete from the opened profile. The namespace key is the provider's mailbox
address in its ASCII-case-insensitive comparison form. It contains
`CursorScope::Account` even for an empty mailbox. Labels are membership edges
inside that scope, and People and Calendar operations are outside this
history cursor.

Consumer rebaseline classifies a validated Gmail account cursor as all email
objects and their authoritative label memberships. It uses the same full
inventory walk, including Spam and Trash. It checks the live profile against
the installed cursor before listing and again before the final page. Users
expect rotating credentials to another mailbox to stop a sweep before it can
authorize removals. Pages and completion use the full account coverage domain
and the cursor's lack of a separate identity generation. Each complete
`Done`, including for an empty mailbox, carries the change cursor built
from the history ID sampled before listing. The engine can install that
cursor at complete End, and the next live poll can replay a deletion of mail
that the sweep enumerated and that disappeared before the poll. Rebaseline
pages carry no cursor.

`inventory_stream` samples `users.getProfile` before the first list
page, then walks `users.messages.list` in pages of 500 ids and
hydrates each page through `users.messages.get` with the `metadata`
format under `buffer_unordered` concurrency of 32. Page boundaries are
`PageBoundary::Page` for intermediate batches and `PageBoundary::Final`
for the last batch. The final batch is emitted even when it has no items,
so an empty mailbox or a terminal page whose listed messages all vanished
still exposes the boundary and checkpoint. A message-level
`NotFound(Message)` during hydration is discharged as the ordinary list/get
deletion race - the id came from this walk's own listing and the cursor is
anchored before the walk, so absence is the correct inventory state. Every
remaining object-attributable permanent hydration failure becomes an
`InventoryObligation::Object` (key `gmail:message:<id>`, stable across
walks so the same unreadable message re-raises the same key; no
provider-native repair token, since a Gmail message is re-readable from
its id alone) and the walk continues. A failure whose `RecoveryClass` requires
stream-level action, including retry, reconciliation, engine recovery, auth
loss, or account authorization repair, terminates the walk and discards the
unfinished page. Inventory hydration uses the same recovery predicate as the
mutation lane. Terminating on an object-attributable permanent failure would
discard every page already emitted for one unreadable object, then hit the same
object on the retry, forever. Each emitted batch and the terminal
completion carry an `InventoryCoverageReport` over
`CoverageDomain::full(scope)`: complete while no obligation exists,
degraded and naming every unresolved obligation from the first one onward
- a checkpoint certifies the results before it, so a page checkpoint
claiming `Complete` would let the cursor advance past an object nothing
recorded. A LIST-page failure (as opposed to a per-object hydration
failure) still terminates the walk.

The checkpoint that final batch and the terminal `Done` carry is
derived from the pre-walk profile sample, and **the engine does not
read it**. Gmail answers `establish_initial_cursor` with
`CursorEstablishment::Ready`, not `EstablishViaInventory`, so the
change cursor is anchored at `open()` from `seed_state` and
`changes_stream` starts from it immediately, in parallel with the
inventory walk - a message that races the walk is caught there, not by
anything inventory emits. Gmail's inventory therefore only ever feeds
the backfill path (the default `inventory_partition_stream` resolves
`InventoryPartition::Full` to `inventory_stream`), and
`BackfillRunner::run_partition` substitutes its own
`Checkpoint::Backfill` on every page and discards the terminal `Done`
checkpoint outright.

Sampling the profile before rather than after the walk is kept because
it is the honest ordering for a value that claims to describe the start
of the pass, but it is presently inert: nothing downstream consumes it.
Emitting a `Checkpoint::Change` at all is a mild deviation from the
`inventory_stream` contract, which reserves the terminal checkpoint for
scopes that returned `EstablishViaInventory`. Revisit both if Gmail
ever moves to inventory-established cursors.

Inventory and hydration resolve the label vocabulary through
`labels_for_flags` before canonicalizing flags, never through
`snapshot` directly. `ScopeSnapshot.fetched_at` is an
`Option<Instant>`, so a cache that has never been populated is stale
regardless of age while a successful fetch that returned no labels is
fresh for the usual five minutes. If the initial refresh fails with
nothing cached, the operation fails rather than canonicalizing against
an empty vocabulary; a populated stale cache stays usable when a later
refresh fails. Membership discovery and flag translation use the same
single-flight reader and fallback policy, including a successfully fetched empty
list. Failed refreshes arm a shared 30-second monotonic cooldown. Readers with
a previously fetched snapshot reuse it immediately during that cooldown;
readers without one and authoritative refreshes wait under the single-flight
lock before retrying. Each failed attempt rearms the cooldown, bounding outage
traffic even before the first successful fetch. A successful fetch clears it.
Cancellation drops the waiting reader without admitting another request early.
Explicit invalidation disables fallback until a fresh fetch succeeds.
This keeps known folders browsable during an outage, as an Outlook user expects;
authoritative container listing and lifecycle polling still propagate errors.

A complete successful label poll commits its baseline and pending changes
before yielding `ScopeLifecycleEvent::Polled`; partial failures yield no
heartbeat. The engine uses this heartbeat to reset reconnect backoff.

`scope_lifecycle_stream` shares an account-owned baseline and pending event
queue, independent of the label vocabulary cache. The first successful label
fetch seeds the baseline without emitting Created events. Later polls diff
against that baseline, so cache refreshes by other operations cannot consume
changes. Both the baseline and queued events survive replacement streams;
dropping a stream halfway through a diff does not discard the remaining events.
Rename events carry the stable label id and both display names. Unknown or
missing native label types still emit metadata renames, while exact flag
replacement requires proven `type: user` ownership. These are deliberately
different questions: an Outlook user should see updated display metadata without
that granting permission to replace an unknown label. Known system labels do not
emit locale-driven renames. Category labels retain explicit Add/Remove support.

The first poll runs immediately and successful polls use a thirty-second cadence.
Every classified poll failure emits `ScopeLifecycleEvent::Terminated` once and
ends the stream. The engine owns reconnect backoff, retry hints and throttle
holds. Waiting and in-flight reads select against the account shutdown token.

`get_stream` consumes a stream of `ObjectId`s in batches of 32
and emits `AccountStream<SyncEvent<ItemOutcome<HydratedObject>>>`.
Per-item hydration outcomes flow as `ItemOutcome::Succeeded` for a
hydrated message and `ItemOutcome::Failed(BatchFailure)` carrying
classified object-attributable permanent `AccountError`. A recovery class
that requires stream-level action terminates the stream instead of blaming
one object; resolved sibling outcomes are emitted before that terminator.
A single object-attributable failure no longer poisons the stream. The
boundary a hydration batch carries is derived only from what draining
the id stream already revealed: a batch cut short because the id stream
closed is `PageBoundary::Final`, every other batch is `PageBoundary::Page`,
and an empty input emits only `Done(None)`. A last batch that happens to
fill exactly to the 32-id hydration width therefore stays `Page`, with the
terminal `Done(None)` as its only end marker. This is deliberate and must
not be "fixed" with a one-item lookahead: the ids arrive from a
backpressured producer that may be waiting on hydration output before it
yields again, so polling for one more id before hydrating the batch
already in hand deadlocks the two sides against each other. The
dispatch per `Projection` is:

- `FlagsOnly` - `format=minimal` then `flag_set` over the label list; version
  `Unavailable`, since Gmail has no caller-versioned flag door.
- `Metadata` - `format=metadata` via `inventory_entry_from_message`.
- `FullWithBlobs` - `format=raw` for bytes plus `format=full` to
  enumerate attachment blob handles, the two issued CONCURRENTLY
  (`future::try_join`) since neither depends on the other's answer.
  Both calls are irreducible: `raw` is the only format returning the
  original MIME bytes and returns no `payload` part tree, while `full`
  is the only format returning the part tree carrying
  `body.attachmentId` - an id Gmail mints that appears nowhere in the
  message's own bytes, so it cannot be recovered by parsing the raw
  MIME, and `format=metadata` returns headers without parts and cannot
  supply it either. The pairing is also cheaper than it looks: `full`
  inlines `body.data` only for parts WITHOUT an `attachmentId`, so a
  20 MB attachment is not transferred twice; the duplication is the
  inline text bodies. The real cost is the second call's 5 quota units.
- `Headers` / `Preview` / `TextOnly` / `Full` - `format=raw`, with
  `HydratedObjectKind::RawMime`.
- Any other variant falls back to `format=metadata`.

A hydration batch runs up to 32 hydration futures (`buffer_unordered`),
with their data requests sharing the account's Gmail bound of 32,
matching the fan-out `inventory_stream` already used, and each future carries
its own id alongside its result so a per-item failure still names the object it
could not represent. The label vocabulary is resolved once per batch and
projected into a `LabelNameIndex` (id -> name) once, rather than rebuilt inside
`canonical_flags` for every message; `flags::canonical_flags` and
`flags::flag_set` remain as the by-slice entry points over the same index.
The label refresh runs after the id drain and before any
`users.messages.get`, so a refresh failure means not one id of the batch was
transmitted. The stream emits `SyncEvent::Terminated` alone - no per-id lanes,
because nothing was attempted for them and `Terminated` means unreported - and
the error is scoped `ErrorScope::Account` with resource `Label`, not to an
arbitrary first id. Scoping it to `ids[0]` named a message the failing
`labels.list` never mentioned and said nothing about the other 31; there is no
message-collection `ErrorScope` to name the batch as a whole, so the
account-wide resource that actually failed is the honest scope. The operation
stays `HydrateMessage` so the failure is still attributable to the hydration
lane. `labels_for_flags` is single-flight: a stale cache is refreshed under a
`tokio::sync::Mutex` in `ScopeCacheState`, with the staleness re-checked after
the lock, so 32 concurrent hydrations issue one `labels.list` rather than 32.

### Shutdown observation

`inventory_stream`, `get_stream`, `changes_stream` and the mutation driver all
take the account's `CancellationToken` and select on it around every provider
call and every wait on an input stream. Without it, a stream that outlived
`close()` kept calling Gmail through a deregistered `AccountNet` - unmetered,
and reporting the result as a transport fault rather than as a closed account.
The adapter also wraps `repair_inventory`, `discover_memberships`, blob reads,
and the network-backed PIM, People and Calendar futures with that token. A
wrapped stream ends silently on close. A wrapped future called after close is
refused before its inner operation is polled; cancellation after it has been
polled returns `Transport(Network)` with `AttemptCause(InFlight)`, because the
adapter cannot inspect the request's progress. The operation identifies the
recovery lane, but this adapter error does not retain a resource-specific scope.
For `EventUpdate` and `ContactUpdate`, shutdown overrides idempotency to false:
these composite writes may already have committed a move or contact fields
before their second request is interrupted. Their generic shutdown error requires
reconciliation (`TransportDropAfterSend`, `CheckTarget`), never a plain retry of
the original input. Unlike a provider error handled inside the update path, this
adapter error has no destination continuation; callers must inspect provider
state, including the requested destination calendar, before continuing.

The rule for the READ streams is that cancellation ends them SILENTLY: they
return without a `Done`, a `PageBoundary::Final`, a checkpoint or a coverage
report. A dropped in-flight read loses nothing, and the one thing that would be
unsafe - a partial walk published as complete - is exactly what is excluded.
Hydrated items already collected for an unfinished page are discarded with it.

The mutation driver cannot follow that rule, and does not; see the mutation
pipeline below.

`changes_stream` decodes the cursor, re-verifies
`profile_email`, then `users.getProfile`-checks that the open
account still matches the cursor's recorded identity. A drift
yields a `SyncEvent::Terminated(AccountError)` with kind
`SyncState(SchemaIncompatible)`, which the central mapping
resolves to `Engine(SchemaIncompatible)`. Email identity comparisons
are ASCII-case-insensitive in both cursor decoding and the live profile
check - `getProfile` returning different casing must not wedge the account into
a permanent `SchemaIncompatible`-clear-re-establish cycle.

This per-poll round trip is **kept deliberately**, and the cost objection to it
has already been raised and answered. It genuinely doubles the request count and
the failure surface on the 30-second poll path. It is also the only thing today
that catches a rotated token now pointing at a DIFFERENT Google account before
that account's history is mixed into the existing slot, and there is no
token-source identity binding upstream to lean on. It comes out when that
binding exists, not before; do not re-file it as free savings.

With the identity confirmed, the stream pages `users.history.list` from
`startHistoryId`. All data batches emit `checkpoint: None`. After the last
page, even on a quiet mailbox, `SyncEvent::CaughtUp` carries the change
checkpoint and a frontier. The checkpoint uses the first response's
`historyId`, the mailbox's current history record observed by that request.
The frontier uses the monotonic time just before that request, and is
certified only after the history walk drains. Later requests can observe newer
history IDs while draining older pages. Keeping the first boundary preserves
replay of those concurrent changes. A response with a history ID preceding
`startHistoryId` terminates the walk as a provider contract violation.
[Google Gmail history API](https://developers.google.com/workspace/gmail/api/reference/rest/v1/users.history/list)

History entries map to `Change` variants in
`changes_from_history`:

- `messagesAdded` -> `ObjectChange::Created` plus one
  `ScopeChange::Added` per label on the new message.
- `messagesDeleted` -> `ObjectChange::Destroyed`.
- `labelsAdded` / `labelsRemoved` -> `ScopeChange` rows scoped
  per label.

## Paging inventory

Google's four internally traversed walks use
`bifrost_net::pagination::check_next` for repeated-token detection and their
10,000-page budgets. The helper checks repeats first: a known provider cycle
is a more specific diagnosis than a local size limit, which an honestly huge
corpus can also hit. Completion without a token succeeds on the budget boundary.
The caller retains the seen set and completed-page count so suspended streams
keep their existing state. Calendar uses the same admission before following
the next token, including on its final budgeted page.

Every walk hands its refusal to the error boundary as one crate-level
`PageRefusal` (`RepeatedToken` or `BudgetExceeded`), converted to the
matching `GmailLocalError` variant, so every walk classifies the two guards
the same way. They are classified by who is at fault, not as a missing field:

- A repeated token (`GmailLocalError::PageTokenRepeated`) is the provider
  cycling, a contract breach no further paging fixes:
  `Protocol(ContractViolation)` with `AttemptCause(Acknowledged)`, because a
  complete response carried the token. It derives the terminal
  `ProviderContractViolation`.
- An exhausted page budget (`GmailLocalError::PageBudgetExceeded`) is
  neither a provider fault nor a bug - it is what an honestly huge collection
  looks like, and the implementation declined to go further:
  `Internal(LimitExceeded)`, terminal `InternalFailure`, with no attempt
  cause.

The production paging sites are:

- Gmail `search` and `search_messages` each request one provider page and return
  its `nextPageToken`. They are bounded by one request per call and resume at a
  page boundary, not inside an over-delivered page.
- Gmail `inventory_stream` traverses `users.messages.list` with repeated-token
  detection and a 10,000-page budget. It has no durable mid-walk resume token;
  cancellation or refusal terminates without `Done`, a final boundary, or a
  checkpoint, so partial enumeration can never claim full or degraded coverage.
- Gmail `changes_stream` traverses `users.history.list` with repeated-token
  detection and a 10,000-page budget (`MAX_HISTORY_PAGES`). It cannot resume
  mid-walk, and only its terminal `CaughtUp` checkpoints, using the first
  page's history boundary as described above. Each guard discards the page
  in hand and emits `SyncEvent::Terminated` with the classification above.
  The next walk starts from the same `startHistoryId`.
- People `address_books_list` traverses `contactGroups.list` with repeated-token
  detection and a 10,000-page budget. It returns `Err` on refusal, never the
  accumulated prefix as a complete address-book list.
- People personal-contact list, other-contact list, contact search,
  other-contact search, autocomplete, and directory search each request one
  provider page and return its token. They are bounded by one request per call
  and resume at page boundaries. None clips an over-delivered page, so none needs
  an intra-page offset to preserve returned items.
- Calendar `calendars_list` traverses the calendar list with repeated-token
  detection and a 10,000-page budget. It returns only after the traversal, so it
  cannot resume mid-walk.
- Calendar `events_in_range` and a search constrained to one calendar each
  request one provider page and return its token. They are bounded by one request
  per call and resume at page boundaries.
- Cross-calendar event search first runs the bounded `calendars_list`, then
  walks the calendars in a fixed order, the primary calendar first and the
  rest by id, until the requested result limit or a provider page boundary.
  Google's list order is not stable between calls, and walking it skipped or
  repeated calendars when it reordered mid-walk; ids and the primary flag do
  not move. A calendar added mid-walk that sorts before the position is not
  visited by that walk. The position names a calendar and one of three
  states: enter it afresh; follow Google's next token at the `maxResults` of
  the request that issued it (Google requires a continuation to repeat its
  request, so the walk never varies the size of a token it follows); or
  replay the request of a page the previous call stopped inside, at its
  recorded size, skip the raw rows already consumed and check that they still
  fingerprint the same (FNV-1a over event ids, the row's serialization for an
  id-less row, and whether each row projected, so a row once reported in
  `failed_ids` that now projects is a changed page). An empty next token
  ends the calendar. A page longer than the room left, including one Google
  over-delivers, is resumed inside rather than clipped. A replayed prefix
  that changed is `ConcurrencyConflict` with `AttemptCause(Acknowledged)`,
  restart the search, never a silent skip. A token handed back unchanged is a
  repeated-token page refusal. A refused row is consumed in wire order and
  reported once, and does not count toward the limit.

## Repairing inventory coverage debt

Gmail is the first `Account::repair_inventory` implementor, and it exercises the
object lane only - it has no region obligations to repair.

`repair_inventory` re-reads each requested message with
`users.messages.get(format=metadata)` and rebuilds its `InventoryEntry` from
that fresh read. Rebuilding is the point, not a side effect: the obligation was
raised because the object could not be REPRESENTED, so confirming it still
exists proves only half of what is owed. The rebuilt entry crosses the Account
boundary as proof and is then discarded by the engine, which publishes only the
id - the same thing a successful walk publishes.

A `NotFound` becomes `DefinitiveIrrelevance::AbsentUnderCursorBridge`, and the
reason is the cursor model rather than the status code. The scope cursor is
anchored at the `historyId` sampled BEFORE the walk that raised the obligation,
so any deletion since then is carried by the change stream the consumer is
already reading; absence is therefore the correct inventory state and nothing is
owed. Under a different pagination or cursor model the identical `NotFound`
would NOT be dischargeable, which is why the conclusion is typed and carries its
authority rather than being inferred from the error kind. This is the same
argument the inventory walk already uses to discharge a message deleted between
`users.messages.list` and `users.messages.get`.

Everything else defers, costing one attempt against the lineage budget. A region
request reaching this account is an engine bug; it is answered with `Deferred`
rather than dropped, so the one-terminal-outcome-per-request contract holds even
then.

The label map is fetched once per pass. If that fetch fails no per-request
conclusion is possible, so the stream terminates and the engine converts every
outstanding attempt to a local deferral - it must not record a conclusion the
account never reached. That terminator is scoped by
`GmailErrorContext::repair_labels()`, the sibling of the hydration lane's
`hydrate_labels()`: `ErrorScope::Account` with resource `Label`, keeping
`AccountOperation::SyncInventory`. It deliberately does NOT reuse the inventory
walk's context, whose `resource: Message` would classify a `labels.list` 404 as
a missing MESSAGE and whose `Cursor(CursorScope::Account)` scope is the
coordinate bifrost-sync routes cursor directives by - a transient label-vocabulary
fault has nothing to say about the cursor.

## Push: Cloud Pub/Sub

Push is out-of-process. `PubSubConfig` holds a `topic` and an
optional `label_ids` filter. Wiring is opt-in: an account opened
without `with_pubsub_config` rejects `push_subscribe` with
`AccountError::Unsupported`.

`push_subscribe` sends a command to the watch actor, which issues `users.watch`
with the configured topic and atomically enters
`Watched { history_id, expiration }`. The returned `SubscriptionHandle` is a
JSON envelope `{ topic, history_id, expiration, handle_id }`. Gmail may return
the same watch state for several subscribers on a quiet mailbox, so `handle_id`
is a process-local monotonic identity that keeps each subscription removable
independently. Older persisted envelopes without `handle_id` remain readable
for unsubscribe.

Gmail only accepts the account-wide `CursorScope::Account` push scope. A
`push_subscribe` request with at least one account scope creates one watch and
reports every account entry succeeded; each other scope is reported as an
`Unsupported(PushSubscribe)` failure correlated to its `CursorScope`. A
request with no account scope is `Ok` with no handle, every scope on the
failed lane and no watch created: each was refused for its own standing
reason, and an enterprise user expects those folders shown as polled, not the
account's push reported broken. `Err` is kept for whole-request faults,
answered before any scope is judged: an empty request, a closed account, and
push unavailable (no Pub/Sub topic configured). A failed `users.watch` also
returns `Err`, so no successful scope is claimed when the request itself
failed.

The account exposes one Registration lane when Pub/Sub is configured. The
watch actor owns handles, mailbox ownership and all server effects, but no
renewal timer or failure damper. It publishes a due-time watch and accepts
`Renew` commands. The session waits for the due time, checks the engine's
`PushGate`, asks the actor to renew, and reports `Healthy` on completion or
ends `Failed` on any classified error. The engine applies the five-minute
failure backoff. A new session scans immediately and adds no cadence delay.
Successful cadence remains one day before expiry, six days without expiry,
with a five-minute floor.

Terminal renewal errors move the actor to Unwatched; Retry, Reconcile and
Engine errors retain the previous watch and keep it due now. No error is
locally retried. The actor never races a watch request against shutdown or
session stop: it completes and `commit_watched` either installs it or retires
it with best-effort stop. Dropping a session cannot cancel that effect.

Renewal compares the previous expiry with completion wall time. A gap is
committed atomically with the watch and drained as one account invalidation.
After terminal failure, a later subscribe also compares the lapsed watch's
expiry, records any gap, and sets `fresh`. Its next session reports `Healthy`
for that successful watch call, restoring health without waiting days for
renewal. An initial subscribe has no gap or fresh signal. Sessions enforce
one driver with `LaneLease`, report `Established` once coverage exists, and
end `Stopped` on stop or shutdown. Health is engine state, with no broadcast
ring or terminal replay latch in the actor.

`push_subscribe`, renewals, `push_unsubscribe`, and close are actor messages or
actor-owned transitions, so no lifecycle state is assembled from independently
locked fields. A renewal cannot recreate a watch after a successful stop, and a
concurrent subscribe cannot be stopped by the preceding teardown.
`push_unsubscribe` decodes the handle envelope, and on a `Retired` lifecycle
returns `Ok(())` with no wire call - `Retired` is absorbing, `close()` has
already stopped the watch and cleared the handle set, so a late unsubscribe is
idempotent teardown rather than a reason to issue a post-close `users.stop` or
to overwrite `Retired` with `Unwatched`. Otherwise it removes the handle from
the active-handle set. A non-last known handle, or an unknown handle while other
known handles remain, is a no-op. When the set is empty, including on a fresh
process receiving a persisted handle, it calls `users.stop`. A failed stop for
the last known handle re-inserts that handle and leaves the `Watched` state
intact so the engine can retry. A successful stop
enters `Unwatched`. The active-handle set lets multiple
subscribers share one Gmail watch; correctness after restart does not depend on
that in-memory set surviving.

A Gmail watch belongs to the MAILBOX, not to the account instance that made it:
`users.watch` on a mailbox that already has one replaces it, and `users.stop`
takes no watch identity and stops whatever watch the mailbox has. Two live
`GoogleAccount` instances for one mailbox therefore share one remote watch, and
the engine's reopen creates exactly that pair. Uncoordinated, the old account's
teardown `users.stop` killed the replacement's fresh watch and push stayed
silently dead until the next renewal, up to six days. A process-wide
`MailboxWatch`, found through a registry keyed by the profile
`MailboxAddress` and holding weak references so an idle mailbox's coordinator
is freed (the dead entry is pruned on the next lookup), coordinates
instances:

- `holders` counts the actors in this process that currently own a live watch
  on the mailbox. Each actor's `WatchOwnership` takes its claim right after a
  successful `users.watch` (idempotent, so a renewal re-enters harmlessly) and
  releases it when the actor is no longer `Watched` or `Renewing`, when a stop
  completes or is deferred, and on drop, so a dead instance never pins another
  instance's stop decision.
- `exchange`, an async mutex, serializes every `users.watch` and `users.stop`
  for the mailbox across instances, and the claim is taken inside that lock. A
  stop decided on a zero count therefore cannot reach Gmail after another
  instance's watch the count did not yet show.
- Every teardown path (unsubscribe, close, the refused-commit stop in
  `commit_watched`, and the handle-encode-failure rollback) goes through
  `stop_exclusive`, which sends `users.stop` only when no OTHER holder exists;
  otherwise it skips the wire call and the actor's claim moves to the other
  holder. An instance that holds no watch of its own, such as one receiving a
  handle persisted across a restart, also defers to a live holder.

The bias is deliberate: a watch nobody stops is cheap (it expires, and a
notification with no listener is dropped), while a watch stopped under a live
listener silently kills push. Every ambiguity, such as a claim released late or
a second consumer in the process using another topic, errs toward skipping the
stop. Residual: instances in OTHER processes are invisible to the registry and
`users.stop` cannot be scoped to a watch, so cross-process teardown of a shared
mailbox can still stop a live watch until the next renewal.

The Pub/Sub message payload itself is not parsed by this crate;
the consumer subscribes to the Pub/Sub topic out of process,
decodes the JSON envelope, and feeds the change hint into the
engine's `InvalidationSink`. The Account layer only owns the
watch lifecycle.

## Mutation pipeline

`bulk_set_flags`, `bulk_move`, `bulk_move_from`, and `bulk_destroy`
share a single `mutation_stream` driver:

- Drain up to 1000 ids per round (the Gmail `batchModify` /
  `batchDelete` cap).
- Translate the operation once per stream: `SetFlags` runs
  through `translate_flag_op` against the cached label list;
  `Move` builds an add/remove `LabelPatch` via `move_patch` from the
  destination and the optional source (see the relocation rule above);
  `Destroy` carries no translation.
- Gmail is the reason `Account::bulk_move_from` exists: `batchModify`
  carries `addLabelIds` and `removeLabelIds` in one request, so the
  source detach is free here, where the destination-only `bulk_move`
  forces a consumer into one `remove_from_container` PER ID. `bulk_move`
  is `bulk_move_from` with `source: None`.
- Post the batch:
  - `SetFlags` / `Move` -> `users.messages.batchModify`.
    A 404 from a multi-id request is ambiguous because Gmail rejects the whole
    request when any one message is absent. For each label body, the driver
    bisects that body's id list, keeping successful sub-batches live for the
    remaining label bodies and reducing 404 sub-batches to singletons. Only a
    singleton that still answers 404 receives `NotFound(Message)`, and it is
    excluded from later bodies. Bisection is used instead of per-id replay
    because the common sparse-failure case takes logarithmic rounds rather than
    one extra request per message.

    The driver tracks acknowledgements per id across the label bodies. An id is
    `Applied` (or `Downgraded` for unsupported flags) only after every body has
    succeeded. A permanent non-404 failure on a later body after an earlier
    body was acknowledged becomes `Uncertain` with the failure attached, since
    part of the requested patch already landed. A retry-class error terminates
    the stream; fully resolved ids and ids with an acknowledged partial patch keep
    their lanes in a non-final page ahead of `Terminated`. A sub-batch with no
    acknowledged effect remains unreported unless its request was ambiguous in
    flight, so the engine can re-issue it.

Shutdown of a mutation stream follows the TRANSMISSION EVIDENCE, not the loop
that caught it. Before dispatch, cancellation ends the stream silently: no byte
has crossed the side-effect boundary for the batch in hand, so nothing is owed.
Once `batchModify` / `batchDelete` has been dispatched, dropping the future
would lose writes Gmail may already have applied, and reporting them `Failed`
would assert they did not land. For label patches, the driver preserves already
resolved outcomes, reports ids with an acknowledged partial patch or an
unanswered request as `Uncertain`, and leaves untouched ids unreported. For
`batchDelete`, if that request itself is still unanswered, every dispatched id
is `Uncertain`. The accounted items are emitted on a `PageBoundary::Page` batch
(never `Final` - the operation did not complete), followed by
`SyncEvent::Terminated` carrying
`Transport(Network)` with a secondary
`AttemptCause(TransmissionState::InFlight)`. That is the same rule
`bifrost-imap` applies to an `InFlight` drop, and it is what routes a
non-idempotent mutation to reconciliation rather than to a blind retry. The
select is `biased` toward the request so an answer that has already arrived is
classified normally even when the token fires in the same poll, and the
driver's pending-event slot is drained BEFORE the shutdown check so the
terminator parked behind accounted lanes cannot be swallowed by the token
that produced it.
  - `Destroy` -> `users.messages.batchDelete`. On a parsed 403 Gmail reason of
    `forbidden` or `insufficientPermissions` it falls
    back to a label patch that moves the messages into `TRASH`,
    matching the scopes Gmail OAuth tokens with the
    `gmail.modify` scope can perform but `gmail.metadata` cannot.
    An unparseable 403 body follows ordinary classified failure handling and
    never triggers the downgrade.

    A successful fallback reports `MutationSuccess::Downgraded { actual:
    MovedToContainer(TRASH) }`, never
    `Applied`: those messages moved to Trash and still exist. Reported as
    `Applied` they came back on the next inventory or history pass, were
    destroyed again, and the account sat in a permanent reconcile loop - on
    the ordinary `gmail.modify` scope, which triggers this fallback by design
    rather than by misconfiguration. `bifrost-sync` treats the reported
    `Downgraded` effect as final and never reads it back against the original
    destroy target. An uncertain fallback observed as present may reassert,
    repeat the fallback, and end `Downgraded`; a reasserted `batchDelete` that
    now succeeds instead fulfils the original request.

    Before dispatching the fallback, the driver sets its actual effect in the
    shared progress ledger. Each successful trash sub-batch is recorded there as
    `Downgraded` immediately, so normal completion, terminal failure and shutdown
    all observe the same outcome. Failed and uncertain ids keep their lanes.
    `the_destroy_trash_fallback_downgrades_only_what_it_trashed` pins that lane
    preservation. `cancelled_trash_fallback_preserves_downgraded_sub_batch`
    cancels with one trash sub-batch acknowledged and another pending, asserting
    the downgrade, the uncertain pending id and the terminator. The scripted
    transport test `destroy_scope_failure_sends_trash_fallback_and_reports_downgraded`
    drives the production 403 classification, asserts both request bodies, and
    pins the downgraded outcome without a socket.
- The driver reads one item ahead at the 1000-item boundary. Every
  final mutation batch is marked `PageBoundary::Final`, including a
  stream whose item count is exactly divisible by 1000, followed by
  `SyncEvent::Done(None)`.

Result classification:

- All ids in a successful batch -> `ItemOutcome::Succeeded` with
  `MutationSuccess::Applied`.
- A legitimate empty patch (label op with no changes) ->
  `ItemOutcome::Succeeded` with `MutationSuccess::Skipped` per id.
- A `Destroy` that fell back to a TRASH patch for scope reasons ->
  `ItemOutcome::Succeeded` with `MutationSuccess::Downgraded { actual:
  MovedToContainer(TRASH) }` per
  successfully-trashed id (see the `Destroy` bullet above).
- A non-label move scope is malformed caller input and produces
  `ItemOutcome::Failed` per id with a `Request(Malformed)` account error.
- Unsupported flags do not prevent representable flags in the same operation
  from reaching Gmail. Successfully modified ids produce a
  `MutationSuccess::Downgraded { actual: FlagsPartiallyApplied { unsupported } }`
  outcome, preceded by a `WarningKind::StrategyDowngraded` warning. This replaces
  the earlier deliberate all-or-nothing policy.
- An operation with NO representable half sends no request and changes nothing,
  so it takes no success lane at all: every id gets `ItemOutcome::Failed` with
  `Unsupported(UpdateFlags)` -> `RecoveryClass::Unsupported`, alongside the same
  warning. `Downgraded` is not available here - its published contract in
  `crates/types/src/error/stream.rs` requires that the target actually changed,
  and `bifrost-sync` treats every downgrade as a final reported effect,
  which would falsely claim a mutation ran. `Skipped` is equally wrong:
  it claims the target was already in the requested state.
- A retry-class or auth-class error -> stream-level
  `SyncEvent::Terminated(AccountError)` so the engine can re-issue
  via `error.recovery()`. Label-patch ids with an earlier acknowledged body
  are emitted as `Uncertain`; ids with no acknowledged effect remain
  unreported unless their current request was transmission-ambiguous. A
  `batchDelete` request with `InFlight` transmission evidence also contributes
  an `Uncertain` lane.
- Any other non-404 error -> per-id `ItemOutcome::Failed(BatchFailure {
  error, .. })`, carrying the projected `AccountError`, unless an earlier
  label body was acknowledged for that id, in which case the partial patch
  is `Uncertain` and carries the same error for read-back.

Flag canonicalization in `flags.rs`:

`GmailLabelId` classifies known system ids, categories and opaque user ids for
projection, role selection, search and write admission. `GmailLabelType` decodes
native ownership as User, System or Unknown; missing and unknown ownership stay
conservative during exact replacement. `GmailFlag` owns flag parsing and display
for both encoders, reverse translation, observation and mutation vocabulary
refresh. It rejects empty label ids consistently, retains case-sensitive opaque
ids, and accepts empty names and names containing colons. Users expect a renamed
label to retain its identity when a queued flag mutation is replayed.

Account-facing `FlagSet` values preserve synthetic `$gmail-label:` tokens with
`Flag::literal`, including exact ids and advisory names. Consumers constructing
such tokens must use that constructor too; ordinary keywords use the default
ASCII-case-insensitive identity. Hydration, exact-set translation and flag
fingerprints retain case-distinct label ids so an edit cannot lose a different
label merely because its id differs only in case.

- Gmail labels project to IMAP-style flags: `UNREAD` toggles
  `\Seen` (presence of `UNREAD` removes `\Seen`), `STARRED` is
  `\Flagged`, `DRAFT` is `\Draft`, `IMPORTANT` is
  `$Important`. Provider system-label comparisons are
  ASCII-case-insensitive. Folder-like labels (`INBOX`, `SENT`,
  `TRASH`, `SPAM`, `CHAT`) drop out. Every other label id - user labels and
  the `CATEGORY_*` system labels alike - projects to
  `$gmail-label:<id>:<name>`.
- The reverse direction in `translate_flag_op` handles `Add`,
  `Remove`, `Patch`, and `Set`. A `$gmail-label:` flag resolves on
  its label id alone; the embedded display name is advisory, so a
  server-side rename does not invalidate a queued mutation. Generic
  label flags resolve user labels and `CATEGORY_*` system labels, the
  two families `canonical_flags` emits with this spelling. Reserved system
  ids such as `INBOX`, `TRASH`, and `UNREAD` are refused in this lane, so a
  caller-forged flag cannot bypass the relocation patch or contradict
  `\\Seen` translation. If a well-formed id is absent from the current
  vocabulary, mutation translation forces one serialized `labels.list`
  refresh and retries before reporting it unsupported; if it remains absent,
  the original unsupported result is retained.
- `Set` re-derives an add/remove patch over the writable canonical flags
  plus the *user* label vocabulary. Since the patch is built without
  knowing what the target messages currently carry, an exact set
  names every known user label it omits, so `remove_label_ids`
  scales with the account's user label count rather than with the
  incoming flag set. `CATEGORY_*` labels are exempt from that
  re-derivation in both directions - Gmail's classifier owns them,
  so they resolve without poisoning the patch but are never added or
  removed by a `Set`.

  That vocabulary-sized removal list is load-bearing, not an oversight
  awaiting a read-back-then-diff replacement. One `LabelPatch` is computed
  once per mutation and applied to up to 1000 ids, which is sound only
  because the patch is
  state-independent: it asserts the same absolute set for every target
  whatever each currently carries, making it idempotent and immune to a
  concurrent label change landing between decision and write. A diffed
  patch is per-message by construction, so it would need a `messages.get`
  per target (5 quota units each) to learn current state, shatter one
  `batchModify` into one call per distinct diff, and open a lost-update
  window: a label added by another client after the read is absent from
  the diff's `removeLabelIds` and survives an exact-set meant to clear it.
  The engine's read-back guard does not close that window, since it
  verifies after the write rather than supplying pre-state. A few KB of
  request body is the cheaper side of that trade.

  Two different caps bound one `batchModify`, and only one of them is on
  the ids. `GMAIL_BATCH_MODIFY_LIMIT` (1000) bounds `ids[]`;
  `GMAIL_MODIFY_LABEL_LIMIT` (100) bounds `addLabelIds` and
  `removeLabelIds`, which the `users.messages.modify` reference documents
  for both lists and the `batchModify` reference leaves unstated. Since
  the two methods share one label-mutation path and Gmail only
  *recommends* keeping an account under 500 labels, the crate holds every
  request under the documented figure rather than assuming the silent
  method is unbounded. `mutation::batch_modify_bodies` therefore lowers a
  patch onto as many capped request bodies as its longer label list
  needs. They initially carry the same ids; if one body returns 404, the
  driver bisects its id list and carries only surviving ids into later
  bodies. This is the one bound the 404 bisector cannot reach: halving
  the id list leaves the label list exactly as long, so a label-heavy
  account without the split would 400 on every exact-set with no recovery
  path. Splitting is sound for the same reason the vocabulary-sized list
  is: an idempotent, state-independent patch says nothing about labels a
  given request does not name, so applying every body to each surviving
  id converges on the same final label set. An account under the cap -
  nearly all of them - still emits exactly one request.
  Once a multi-id 404 starts recovery, that request and all later
  `batchModify` calls in the mutation batch share a 128-request budget (6,400
  quota units). This leaves room for a 100-body patch and a single missing id
  in a full-size batch while stopping mass-delete fanout. Reaching the budget
  emits `Internal(LimitExceeded)` with acknowledged evidence, preserves
  outcomes already resolved, and leaves unvisited ids unreported. The cap is
  finite because the input batch is already bounded at 1000 ids: a one-body
  all-404 split would otherwise issue at most 1,999 calls (99,950 units). The
  detector sees HTTP status only, and batchModify supplies no per-id result,
  so it cannot distinguish a missing message from a missing label if Gmail
  uses 404 for either resource.
- `DRAFT` and `SENT` are read-only projections: Gmail answers 400 for either id
  in `addLabelIds` or in `removeLabelIds`, so neither ever reaches the wire from
  any reverse translation path, including a crafted `$gmail-label:SENT:...`
  spelling. Excluded from the wire is NOT the same as absent from the report,
  though - a flag the driver cannot send is a flag it did not apply - so
  `\Draft` and a read-only `$gmail-label:` flag land in `unsupported_flags` and
  are reported through the partial-application path above rather than dropped.
  Their OMISSION from a `FlagOp::Set` is deliberately not reported: draft-ness
  and sent-ness are structural in Gmail rather than toggles, so every ordinary
  exact set omits them, and reporting each one as partially applied would make
  `Applied` unreachable for `Set` while telling a consumer nothing actionable.
  The residual gap - a `Set` omitting `\Draft` against a message that really is
  a draft - needs a read-back the translation layer does not have.
- Any other unrecognized flag falls into `unsupported_flags`, while its
  representable siblings are still applied as a downgraded mutation.
- A canonical flag set is hashed (FNV-1a) into the
  `Fingerprint.flags_hash` field of an `InventoryEntry`.

Gmail accepts no client-mintable idempotency header on these endpoints, so the
mutation impls send none; cohort correlation stays inside `bifrost-sync` and
never reaches the account.

## Blobs

`open_blob` decodes the `BlobHandle.id` (a JSON
`{ message_id, attachment_id }` payload), fetches the
attachment, base64url-decodes the body, and emits a single
`Batch { items: vec![bytes], page_boundary: Final }` followed
by `Done`. The batch's `bytes_in` is the exact buffered JSON response-body
length transferred, not the smaller decoded attachment size.

`open_blob_range` always short-circuits with a Fatal carrying
`Unsupported(OpenBlobRange)`. Gmail attachment bodies are base64url inside
JSON and expose no byte-range transport, and a forged handle claiming range
support cannot bypass that provider capability.

`attachments_for_message` walks the MIME tree, surfacing any part
whose `body.attachment_id` is set as a `MessageAttachment` with
`source: AttachmentSource::Blob(handle)`. Inline bodies (no attachment
id) are not surfaced. `message_from_gmail` calls it under `Full` and
`FullWithBlobs`, matching the cross-provider rule that `Full` reports
attachment metadata without bytes and only `FullWithBlobs` implies
fetchable content. The `inline` marker reads only the leading
`Content-Disposition` token, case-insensitively; parameter text such as a
filename containing `inline` does not make an attachment inline. Draft re-render
uses the same disposition and Content-ID helpers as attachment hydration.
Send, draft create and draft update refuse a caller References entry that is
blank, only brackets, or holds whitespace or a control character, before any
request, as `InvalidArgument` field `references` (the entry rule every
provider's References writer shares, `bifrost_types::message_id`; the shared
renderer joins the entries and every reader splits on whitespace).
Inventory and message hydration share References parsing, stripping brackets
and discarding empty tokens.
Full message hydration and draft rendering adapt Gmail's MIME tree to the shared
MIME body selector. Gmail body data is base64url-decoded once and treated as
already transfer-decoded; Content-Type parameters retain the declared charset.
Selection respects multipart alternatives and excludes text attachments from
body candidates. Full hydration marks missing payloads, unavailable text body
bytes, invalid base64url and selector defects as incomplete; external body bytes
are not fetched by this mapping. A text body with no data, an explicit size of zero
and no attachment id is complete and empty: users should not see a download
warning for intentionally blank mail. An omitted size is unknown, not zero;
attachment metadata likewise preserves an absent size as unknown.

`blob_handles_for_message` remains as the
`Vec<BlobHandle>`-only helper `open_blob`'s tests build against.

Single-object mail mutations retain their message or thread scope and resource.
Thread relocation reports `MoveThread`; both trashing and permanently deleting
a thread report `DeleteThread`. Closed push unsubscribe retains its unsubscribe
context without adding an account cursor scope. Malformed blob handles have no
parent scope; valid handles anchor errors to the decoded parent message id.

## Error translation

Classifiers return one `PrimaryCause`. Typed reason overrides and HTTP
fallback both apply provider scope and project budget to its throttle payload
before construction. History loss carries the account cursor scope in its
state cause. See `reference/error-model.md`.

`account/error.rs::into_account_error(error, ctx)` is the single
boundary converting `crate::Error` (Net / ObservedNet / Response / JsonDecode /
Base64 / Local) into an `AccountError`. `GmailErrorContext` carries
the calling operation so `bifrost-types::recovery::derive` produces a
precise `RecoveryClass`; the crate keeps no local classification
tables. Send and draft-send contexts inherit idempotency from the shared
operation table without a local override.

Mapping highlights:

- Stable Gmail reason codes from `GmailErrorEnvelope.primary_reason()`
  route to typed `WireCause::Gmail(GmailSignal::*)` variants (decoded by
  `GmailSignal::from_code`, which also accepts the `google.rpc` status
  spellings Google sends in place of a reason) and
  the appropriate `AccountErrorKind` (e.g.
  `dailyLimitExceeded`/`quotaExceeded` -> `Server(QuotaExhausted)`;
  `rateLimitExceeded`/`userRateLimitExceeded` -> `Server(RateLimited)`).
  Project attribution follows the surface and configured identity above.
- Authentication failures (HTTP 401 or `authError`) ->
  `Authentication(ReauthorizationRequired)` -> `AuthLost`.
- Authorization failures (HTTP 403 outside the quota path) ->
  `Authorization(PermissionDenied)` -> `NoPermission`. The
  `InsufficientScope::needed` carrier is selected per `AccountOperation` via
  the API surface and `gmail_scope_for` for Gmail (`gmail.send`/`compose`/`labels`/`modify`/`readonly`/
  `metadata`/`settings.basic`, and `directory.readonly` for `DirectorySearch`).
- Transport network failures (DNS, TLS, timeout) ->
  `Transport(_)` with an `AttemptCause` whose
  `transmission_state` carries the wire-level evidence; the
  central mapping picks `Retry::SameRequest` for idempotent ops
  and `Reconcile` for non-idempotent ops caught mid-flight.
- HTTP fallback uses `bifrost_net::classify_status` for both envelopes with
  unknown reasons and plain transport failures. 408/502/503/504 and typed
  `backendError` -> `Server(Unavailable)`. 507 is quota exhausted with throttle
  scope; 409/412 are conflicts, 400/422 are malformed requests, and 413 is
  `Request(PayloadTooLarge)`. Other
  5xx retain net's status-bearing `Server(Error)` classification. Users receive
  the same recovery when only the response body format changes. The declared
  history-endpoint 400/404/410 overrides and resource hints reach generic net
  failures too. Only the `history.list` request itself carries the History
  endpoint and the `CursorScope::Account` recovery target: the changes walk's
  `getProfile` probe and an undecodable cursor use a separate prelude context,
  and inventory contexts carry `Cursor(Account)` for diagnostics only, so a
  404 or 410 from them never restarts the history cursor. Throttle scope and optional project budget are applied once
  from the resulting classification, including typed reason overrides.
- Every `Error::Response` and every post-200 decode failure
  (`JsonDecode`, `Base64`) pushes
  `AttemptCause(Acknowledged)` onto the chain so the central
  mapping never falls back to "absence treated as Unsent" for an
  actually-acknowledged request. The post-200 decode failures push
  `AttemptCause::unreadable_success()`, so a write leg they fail
  (the post-move event PATCH, the contact photo leg) reads as
  `Uncertain` rather than `NotApplied`.
- `historyNotFound` invalidates a cursor only on the history endpoint. On
  other endpoints it falls through to HTTP status classification. Users expect
  unrelated resource failures to preserve sync progress.
- `failedPrecondition` from the history endpoint ->
  `SyncState(CursorInvalid)`. `failedPrecondition` on Gmail, Calendar or People elsewhere ->
  `ConcurrencyConflict` (etag / version mismatch semantics),
  routed through `Retry::AfterStateRefresh`. Drive retains HTTP status classification
  for this reason because it does not establish an etag conflict.
- Deleted or expired Pub/Sub registrations map to `Server(Unavailable)` with
  retry advice, including during watch renewal. Losing push does not invalidate
  the history cursor. Users retain sync progress while push retries and existing
  gap hints drive history catch-up; only actual history loss restarts the scope.
- 404 / 410 on the history endpoint -> `SyncState(CursorInvalid)`
  -> `Engine(RestartScope(scope))`; the scope is always
  `CursorScope::Account`, so this reseeds from `getProfile`.
- 404 on non-message resources routes to the appropriate
  `ResourceKind`: `Draft`, `Identity`, `Vacation`,
  `PushSubscription` (for Pub/Sub watch). Blob 404 maps to the
  parent message's `NotFound(Message)`.
  Explicit context resource hints take precedence; otherwise the resource
  comes from `ErrorScope::resource()`, then defaults to `Message` if unknown.
  Not-found IDs come from `ErrorScope::object_id()`. Calendar and contact
  collection scopes retain their resource kind without an object ID.
- Gmail-envelope `Retry-After` is the hint bifrost-net anchored at response
  receipt (`RetryHint::Until` for delta-seconds, `RetryHint::At` for an
  HTTP date), placed on the originating
  `ServerCause::{Unavailable, RateLimited, QuotaExhausted}` and forwarded to
  `RetryAdvice::retry_hint`; a project-quota refusal instead carries its
  hold's `RetryHint::Until`. Unrecognized bodies retain net's generic hint
  handling. No Gmail path reparses `Retry-After` from headers, observed or
  not, and none reads the real wall clock: the injected client clock only
  computes the hintless midnight fallback and the hold's reported wall time.
  There is no separate `retry_not_before` side-channel.
- Local failures (`GmailLocalError::*`) map by who is at fault, per the
  three disjoint blame families in `reference/error-model.md`:
  - `InvalidRequest` (caller input this crate cannot use, refused before
    the request it would shape is sent) -> `Request(Malformed)` ->
    `ClientBug`. Google Calendar and People route an event id without a
    calendar id, a non-UTF-8 page cursor, a range bound that names no
    window on the viewer's clock, and an unsupported address-book id here (`caller_input_error`). A
    cross-calendar search cursor naming a calendar no longer listed is
    state that moved rather than caller input: `ConcurrencyConflict` with
    `AttemptCause(Unsent)`, retried after a state refresh. A replayed
    cross-calendar page whose consumed rows changed is the same conflict with
    `AttemptCause(Acknowledged)`.
  - `Unsupported` and `BlobRangeUnsupported` -> `Unsupported(op)`. An RSVP
    whose event has no attendee for the account is also `Unsupported(EventRsvp)`;
    the provider event state, not caller syntax, has no target for the action.
  - `MissingField` (a response lacking something it must carry, such as a
    live event missing start or end, or - as warning evidence on an
    otherwise successful create - a created event with no id) ->
    `Protocol(MissingField)`, with `AttemptCause(Acknowledged)`. Every
    producer raises it after a complete response arrived, so it must never be
    raised for a missing LOCAL value (that is `Internal`) or missing caller
    input (`Request(Malformed)`). A field that is present but unusable is not
    missing: a `historyId` that does not parse, in the profile or a history
    page, is `Protocol(ParseFailed)`.
  - `ProviderResponse` (a complete, successful-status response that broke
    its exchange's contract, such as the Drive resumable upload's) ->
    `Protocol(MissingField | ParseFailed | ContractViolation)` by
    `ProviderFault`, with `AttemptCause(Acknowledged)`.
  - `ProviderValueUnusable` (a value an EARLIER provider response supplied,
    such as the profile's email address, is unusable for the request now being
    built, which is refused before any byte is sent) -> the same `Protocol`
    kinds by `ProviderFault`, but `AttemptCause(Unsent)`: the provider's
    fault, yet this exchange never reached the wire. The Drive hosting
    path's account-domain derivation is its producer.
  - `PageTokenRepeated` -> `Protocol(ContractViolation)`, acknowledged;
    `PageBudgetExceeded` -> `Internal(LimitExceeded)` (see Paging
    inventory above).
  - `Internal` (a state this crate believes impossible) ->
    `Internal(InvariantViolated)`;
    `LimitExceededAfterResponse` (this crate's own limit stopping a
    multi-request exchange after every request sent was answered) ->
    `Internal(LimitExceeded)` with `AttemptCause(Acknowledged)`. Both
    derive the terminal `InternalFailure`.
  - The cursor-envelope protocol, envelope-version and schema-version
    mismatches and the account-identity mismatch produce
    `SyncState(SchemaIncompatible)` -> `Engine(SchemaIncompatible)` so the
    engine clears the cursor and dependent backfill state. A payload that does
    not deserialize uses that same shared `CursorDecodeFault` classification.

`mutation_error(ids, error, ctx)` is the ordinary per-id fan-out for batched
mutations: it translates the crate-level error once via `into_account_error`
and produces one `ItemOutcome::Failed(BatchFailure { error:
account_error.clone(), .. })` per id - `AccountError` is `Arc<Inner>`-backed,
so the clones share storage. The label-patch driver intercepts ambiguous
multi-id `batchModify` 404s before this fan-out and isolates them by bisection.
When a later label body fails after an earlier one was acknowledged, the
per-id failed lane is promoted to `Uncertain` because the requested patch has
already changed the message.

## Known limitations

- Only `CursorScope::Account`; non-Account scopes return `Unsupported`.
- No blob range (`BlobRangeSupport::No`); push requires a consumer-supplied
  Pub/Sub topic (`with_pubsub_config`), else `push_subscribe` is `Unsupported`.
- `historyId` expiry is reactive (no advertised TTL). Gmail mail concurrency
  and replay safety remain unavailable. Calendar update/delete/RSVP support caller
  ETags; other no-version writes retain their existing behavior.
- No independent message attachment-upload primitive (callers send inline bytes;
  over-limit attachments go through `host_attachment` -> Drive); flat labels, so
  `container_move` is unsupported; no storage-quota bytes, so `quota_get` is
  unsupported; replied/forwarded are not writeable Gmail flags.
- Server-side Gmail filters map to typed rules. Direct criteria
  (`from`/`to`/`subject`/attachment/size) plus native query strings surface as
  `FilterCondition::ProviderExpression`. Writes reject names, disabled rules,
  stop-processing, and unstorable actions. `filter_update` is unsupported.
  Read/write asymmetry: `To`, `Cc`, and `Recipient` conditions all collapse
  into Gmail's `criteria.to` on write (Gmail's `to` matches all recipient
  fields), and `criteria.to` projects back as `FilterCondition::Recipient` on
  read - so a created `To` filter reads back as `Recipient`. A consumer doing
  create-then-list equality checks must expect this.

### Accepted residuals

Assessed and deliberately left as they are. These are decisions, not gaps,
and each is also stated at the code it describes.

- **Cross-calendar event update is non-atomic.** Google exposes the move and the
  field PATCH as separate requests. If the move succeeds and the destination
  PATCH fails, the returned error keeps the PATCH's original kind, recovery
  class, retry hint, scope, telemetry, and cause chain. It is scoped to the
  event in its DESTINATION calendar because the caller's source-scoped composite
  id no longer addresses it, and carries support-only text recording that the
  move succeeded. A user-safe diagnostic exposes partial commitment and the
  continuation: when recovery allows, pass the destination-scoped event id
  and original patch to `event_update`; never replay the source id. This
  skips the already completed move. Retry advice applies to the destination
  PATCH, preserving terminal/auth classes and a 429's deadline. The model
  has no typed continuation carrier. No compensating move is attempted,
  since that adds another blind write and another partial-failure window.
- **A `close()` future dropped mid-`users.stop` leaves the Gmail-side watch
  running until it expires.** The local half is cancellation-safe at every await
  - `closed` and `shutdown.cancel()` happen synchronously before the future
  exists, and the bifrost-net detach lives in a drop guard constructed BEFORE
  `Box::pin` and moved in. (A guard built inside the async block is never built
  at all if the future is dropped before its first poll, and with `closed`
  already set `Drop` would skip the detach too, leaking the rate-limiter
  registration unreclaimably - the same shape as the bug the guard was added to
  fix.) Only `users.stop` remains inside the future, because it needs the
  transport the detach sheds, so retrying it after a cancelled close is not
  possible.
- **Watch teardown is coordinated within a process only.** Instances of one
  mailbox in this process share a `MailboxWatch` and skip `users.stop` while
  another holds a live watch; instances in other processes are not visible and
  `users.stop` cannot be scoped to a watch, so a stop from another process can
  still kill a live watch until its next renewal. Errs toward skipping the
  stop on every in-process ambiguity (see the push section).
- **`open_blob_range` always returns a classified `Unsupported(OpenBlobRange)`**,
  including for a forged handle claiming `supports_range`. That is a decision
  that Gmail attachments have no byte-range transport, not a stub awaiting
  implementation. The earlier "defensive" branch returned `stream::empty()`,
  which is a silently-ended stream for any consumer awaiting bytes.
- **`get_stream` marks `PageBoundary::Final` only from information the drain
  already has.** A batch cut short by the id stream closing is `Final`; a last
  batch that fills exactly to `HYDRATE_BATCH_SIZE` stays `Page` with the
  following `Done` as terminator. **Do not "finish" this with a one-item
  lookahead.** The ids come from a backpressured producer that may be waiting on
  hydration output before it yields again, so polling for id 33 before hydrating
  ids 1-32 parks both sides forever - and short of a deadlock it holds every
  partial batch until one more id arrives. `bifrost-sync` reads `Final` in no
  hydration path, so the boundary is advisory; losing it on one alignment is far
  cheaper than a stall.
- **Inventory has no per-item failed lane; unreadable objects travel as
  coverage debt instead.** `InventoryEvent` carries no `ItemOutcome` wrapper.
  The list/get deletion race (`NotFound(Message)`) is discharged outright, and
  object-attributable permanent hydration failures are recorded as an
  `InventoryObligation` on the batch and completion coverage reports (see the
  inventory section above) and repaid through `repair_inventory`. A recovery
  class requiring stream-level action terminates the walk and does not claim
  coverage for the unfinished page.

## Unsupported error construction

Gmail scheduled sends, cancellation and rescheduling carry
`UnsupportedReason::ScheduledSendUnavailable`; delegate send-as refusals carry
`SendAsUnavailable`. Blob range refusals carry `RangeTransport`. These reasons
preserve the existing Unsupported operation and recovery classification.

Local refusal helpers use `AccountError::unsupported` through the shared error
funnel, retaining their provider, scope and diagnostic decoration.
`Account::protocol` returns `Protocol::Gmail`, including for inherited
default-method refusals.

## Caller versions on contact and event updates

`EventPatch.expected_version`, `event_delete_if_version` and
`event_rsvp_if_version` enforce caller ETags through Calendar's native `If-Match` support. Compound relocations and
empty versioned event patches are refused. There is no refresh-and-retry of
a rejected caller token. Native contract:
https://developers.google.com/workspace/calendar/api/guides/version-resources

`ContactCard.version` exposes the CONTACT source's `metadata.sources.etag`,
never the merged `Person.etag` cache token. People `updateContact` requires
contact source metadata and rejects a stale source ETag with 400
`failedPrecondition`. Field updates preserve the fetched source identity and
send the caller's `ContactPatch.expected_version` ETag in that source when
supplied, without refresh-and-retry. Caller-versioned updates require exactly
one CONTACT source carrying an ETag and fail locally otherwise. Unversioned
updates use that source ETag when it is unique and present, and then omit the
merged `Person.etag` from the body; when CONTACT sources exist but their token
is missing or ambiguous, they keep the merged-`Person.etag` request and leave
source metadata unchanged, because the API does not say which of several
sources a write targets. `ContactCard.version` is absent for ambiguous or missing
source tokens and for OTHER_CONTACT. Contact update concurrency is advertised
for these field writes.
Versioned empty patches and any versioned patch containing a photo action are
refused before I/O, since the separate photo actions cannot enforce that token.
The resource definitions distinguish the two ETags:
https://developers.google.com/people/api/rest/v1/people#Person
https://developers.google.com/people/api/rest/v1/people#Source
The update precondition is explicit:
https://developers.google.com/people/api/rest/v1/people/updateContact

`contact_delete_if_version` continues to refuse supplied versions before I/O,
and conditional contact deletion is not advertised. `deleteContact` documents
only the resource name and an empty body, with no ETag precondition. A local
GET-and-compare cannot enforce a precondition across the deletion race:
https://developers.google.com/people/api/rest/v1/people/deleteContact

Gmail history IDs cannot condition `batchModify` or `batchDelete`; inherited
versioned bulk methods refuse supplied mail versions per target and send only
unversioned targets through the ordinary mail implementation.

## Flag observation and reassertion capability

The account declares flag and destroy desired-state reassertion safe on stable
Gmail ids. Its flag judge uses the label snapshot and write translator,
compares labels by id rather than display name, and interprets Seen as the
inverse of UNREAD. Named Draft, unsupported tokens, invalid operations, and
an unfetched vocabulary are Indeterminate. Set leaves classifier categories,
omitted Draft, and observed labels outside the snapshot alone, as writes do.
A stale snapshot can cause bounded futile reassertion. The pure judge clones
the vocabulary and translates once per observed id, costing O(ids x labels).

Gmail's classifier can re-add IMPORTANT after a write, making a target
unsatisfiable. After an uncertain write, such a target can spend its remaining
attempt budget on writes that cannot stick. This bounded futility is accepted,
like label-snapshot staleness.

## Multi-step producer audit

Calendar move/PATCH, People fields/photo and Drive hosting attach partial-commit
records. Gmail chunked batchModify already reports per-item success, failure and
uncertainty, as do bulk mutation streams. Reaction reads have no write effects.
Single-request event/contact/filter creates are outside this multi-step contract;
an acknowledged create without a usable id is a success, not a partial commit.
Other event/contact writes
are single requests and need no multi-step record.

## Shutdown replay policy and token syntax

Calendar and People updates declare their shutdown replay policy beside their
update implementation and partial-commit construction. The adapter applies that
policy without maintaining an operation list. Cancellation loses leg progress,
so both updates require reconciliation rather than blind replay: users expect a
completed move or contact field edit to survive interruption. Ordinary failed
legs retain their partial-commit continuation.

Calendar caller ETags use the shared HTTP entity-tag validator. People source
ETags are opaque JSON tokens and are preserved verbatim when nonempty; HTTP
quoting validation would reject supported contact tokens. Empty or non-ETag
caller versions remain Unsupported on People updates.

Destroy reassertion remains safe on stable Gmail ids even when a permission
refusal leads to TRASH fallback. An uncertain delete should converge to absence
for the user. Each reassertion may pay another 50-unit batchDelete refusal before
the fallback; a reported Downgraded result is not replayed by reassertion.

Streaming error boundaries use `RecoveryClass::is_item_local` from bifrost-types
to decide whether an item failure must terminate the stream.

## Mailbox identity and cursor-bridged absence

`account/mailbox.rs::MailboxAddress` owns the ASCII-insensitive mailbox key
used by cursor checks, live profile checks, watch coordination and Drive sharing
domain extraction. Production watch keys already come from `getProfile`, not
caller configuration; the earlier alias warning at that site was stale. No
alias, dot, plus-address or gmail/googlemail rewriting is guessed. Enterprise
users expect unrelated mailboxes to remain separate unless the provider gives
them the same profile identity. The key consumes provider strings and persisted
cursor copies; it does not claim type-level proof of getProfile provenance.
Send-as identities remain separate: Gmail identity IDs are sendAsEmail values,
and selecting a delegated sender must preserve that sender on the message.

`cursor::absence_proven_by_cursor_bridge` is the common inventory/repair proof
for `NotFound(Message)`: the history cursor sampled before the walk bridges any
subsequent deletion. Users expect deleted messages to disappear without repair
debt. Repair returns the typed evidence, and its support detail names the
message. The cursor ordering bridges a subsequent deletion but does not itself
establish why the GET said not-found: treating a `users.messages.get` 404 as
authoritative current absence in the same mailbox is a provider assumption.

The walk discharges such an absence with a debug trace and no obligation, and
deliberately carries no per-object evidence in `InventoryEvent`. No new
obligation is created for an absence established during the walk. An
acknowledged complete covering walk settles any earlier debt for that id;
otherwise the earlier debt stays for the repair lane, which reaches the same
typed proof. A per-object evidence lane would settle such earlier debt sooner
despite unrelated gaps in the walk, but it is not needed for enumeration
correctness, and the cost of its absence is conservative stale accounting (an
earlier row that is operator-blocked or retry-exhausted stays unresolved until
a complete walk or explicit repair), never lost mail. Mutation 404 isolation
proves an operation target is missing, not inventory coverage, and
deliberately does not use this cursor proof.

Structured Gmail search and stored-filter date bounds use Unix seconds,
preserving time of day without timezone-dependent calendar-date interpretation.
Fractional bounds round by Boolean polarity: outward (`after` floors,
`before` ceils) when asserted, inward beneath an odd number of `Not`s.
Rounding therefore never drops a real match of the whole query, which is
what a user typing a search expects. Only bounds Gmail cannot represent at all
(pre-epoch, or past signed Unix seconds) are refused as `Request(Malformed)`
before sending. Stored negations compile into `query` with their polarity,
rather than compiling a positive child into `negatedQuery`.

An unbounded `DateRange` and an empty `And` are true; an empty `Or` is false.
These constants fold through the tree before rendering. Fully constant queries
use `has:attachment` paired with its complement (OR for true, AND for false),
so they compose with provider terms without changing the mailbox search scope.
The compiler refuses an unfolded constant or an empty fragment as
`Request(Malformed)` instead of emitting empty groups or OR operands.
Gmail binds OR tighter than juxtaposition (`a b OR c` is `a AND (b OR c)`),
so every `Or` operand is parenthesised on its own, `((x) OR (y))`; a
two-sided date range, the Archive container and an `And` are several terms.
A stored rule's raw `ProviderExpression` that fills its whole native field
(the only `query` fragment, or the only negated raw expression, which becomes
`negatedQuery`) is sent as written, so a filter listed from Gmail recreates as
read, including one this crate wrote whose escaped quotes the screen refuses.
Composed with any other query fragment, or nested in a group, it passes the
same delimiter screen as the search leaf and is parenthesised: stored criteria
join fragments with spaces, so `"invoice` and `urgent"` would merge into one
phrase and `subject:a OR` would take the next fragment as its right-hand side.
Expressions the encoder
builds itself (`filename:`, `label:`) are not screened: its own escaped quote
would fail it. Both search and stored filters use this encoder. Any change to
the emitted `q` makes a search cursor minted for the old string fail
validation; the caller restarts the search.

## API attribution and organization sharing validation

Response and decode errors retain a typed Gmail, Calendar, People or Drive
service. Raw builder dispatch also takes that enum rather than a string with a
Drive fallback. Transport errors retain the view's surface even without an
error response, and response/decode translation takes its service from the
error itself. Operation contexts supply service only for local refusals. Error translation preserves Gmail provider/protocol/wire signals
for Gmail, and stamps Provider::Google with API-specific protocol and wire
variants for Calendar, People and Drive. Native reason/status, HTTP evidence
and API response diagnostics survive translation. The account's primary
protocol remains Gmail; this does not split the account into per-API handles.

Insufficient-permission scopes follow the API surface: Calendar calendar-list
reads use calendar.calendarlist.readonly, event reads calendar.events.readonly,
and event writes calendar.events; People reads use contacts.readonly, writes
contacts, and directory search directory.readonly; Drive hosting uses drive.file.
Gmail retains its operation-specific scopes. Users should be asked for access
to the failing service, rather than unrelated mail access.

Organization sharing validates the profile address separately from mailbox
identity comparison. It requires a nonempty dot-atom local part and DNS-shaped
domain labels, rejecting repeated at-signs, whitespace, empty labels and invalid
label characters. Unsupported address syntax is refused conservatively as an
unusable provider value before creating an upload session. Enterprise users
expect a malformed mailbox value to prevent sharing, rather than select a
possibly unrelated organization. Identity matching remains ASCII-insensitive
and does not reinterpret aliases.

## API error identities

Calendar, People and Drive errors stamp Provider::Google and their respective
Protocol::GoogleCalendar, GooglePeople or GoogleDrive. Structured response reasons
carry matching WireCause variants, including unknown reasons. Gmail retains its
existing Gmail identities. Transport errors use the same context API identity;
API-specific OAuth scopes and Gmail-only project budget attribution are preserved.

## Local mutation refusals and persisted Google keys

`LabelPatch.unsupported_flags` contains flag tokens only. Unknown flag operations
have a separate operation refusal marker; invalid move scopes return a typed
`MoveRefusal` before a patch exists. Both yield per-target request failures with
no wire write. Consumers never receive refusal prose as partially applied flags.

Calendar event ids keep minting the historical `calendar::event` spelling, so
the same event keeps the same id across an upgrade instead of looking new to a
consumer that already stored it; the typed JSON key is minted only when a
component itself contains `::` (Google calendar addresses and base32hex event
ids never do), and readers accept both. Cross-calendar search cursors are
transient and encode a tagged JSON position; every earlier position layout is
refused as an invalid cursor, since none recorded the size its token was
issued at or a place in a list-order-independent walk. A cursor naming a
removed calendar still reports a concurrency conflict and asks the caller to
restart the search. Enterprise users
expect saved event references to keep opening the same event. Single-calendar and Gmail search
cursors retain their provider token bytes.

Blob keys retain the existing JSON fields and now own their encoding/decoding;
string-only serialization cannot silently mint an empty handle. Subscription
handles deliberately retain their existing JSON payload: the actor keys live
registrations by the complete serialized value, not just `handle_id`. Old handles
remain readable and are never reserialized during removal. The watch metadata
also distinguishes registrations across process-local counter reuse. Message
obligation keys retain `gmail:message:` plus the whole opaque message id; this
single-coordinate suffix has no delimiter ambiguity and preserving its bytes
preserves repair retry identity. Message-list search consumes the typed wire
response rather than a positional three-tuple.

## Stream phases and watch registry boundary

Changes, hydration and mutation use separate phase enums rather than boolean
completion pairs. The change probe owns its cursor, and walking owns a validated
start history id, so a profile-checked walk without that id is unconstructable.
Hydration owns a deferred termination in its phase. Mutation pending output owns
its continuation, preserving warning-before-batch ordering and delivery of
uncertain outcomes followed by termination even after shutdown. Input exhaustion
still emits exactly one Done; termination never adds Done. The obsolete test
constructing a walking stream without its start id was removed with that state.

Watch coordination is process-wide by design, not pending a Net-scoped store.
Hold and concurrency registries are per-Net because they model local policy,
where two Nets being independent is a caller's choice. The watch coordinator
models remote state: `users.watch` replaces and `users.stop` stops whatever
watch the mailbox has, whichever Net or factory issued it. Two accounts for one
mailbox on different Nets (an injected Net beside `Net::shared_default`, or the
two TLS variants of the shared Net) are not independent at Gmail, and a Net- or
factory-scoped coordinator would let one send `users.stop` under the other's
live watch, silently killing push. Process scope is the widest this side can
observe, so it is the scope that follows the remote collision domain.

The key is the profile address alone, so it can over-approximate that domain:
two mock backends reached through the API-base test seams that report the same
address share one coordinator, and one backend's live holder suppresses the
other's stop. That errs in the documented safe direction (a skipped stop). Net
identity would be no better a
namespace, since one backend can span Nets and one Net can reach several
backends; if backend isolation ever becomes a supported requirement, the key
gains an explicit remote-authority component. The coordinator prevents
destructive teardown only: two instances using different topics or label
filters still replace each other's watch configuration, which no scoping
choice fixes.

## Shared upload sequencing

`bifrost_net::resumable` owns window arithmetic, Content-Range encoding,
resume-offset admission, final-window detection and redirect classification for
Drive and OneDrive. Drive supplies header decoding and `NoProgress::LocalLimit`;
its documented resend response remains a local work refusal. Provider errors,
chunk acknowledgement counts, cancellation and partial-commit records remain in
`account/cloud.rs`. The shared driver does not dispatch requests or follow URLs.

## Session credential transport

Pre-authenticated upload session sends use
`AccountNet::session_request(method, &SessionUrl)`, which jointly suppresses the
account bearer, redacts transport URL diagnostics and disables redirects.
Provider URL admission remains local; the shared credential wrapper does not
admit an origin. Users expect upload credentials and payloads to stay on the
admitted destination. The shared resumable driver still owns chunk sequencing.

The account bearer itself is restricted in the transport: `for_account` sets
`AccountSpec::trusted_origins` to the origins of the four configured bases
(Gmail, People, Calendar, Drive), so an account-bearer request to any other
origin is refused before sending. Base overrides are applied before
`for_account`, which is why the set is complete; a test client built over an
injected `AccountNet` keeps that handle's own restriction.

Mutation termination uses `ItemOutcome::from_submission_error` for dispatched
ids without earlier acknowledged bodies. The per-id progress ledger still reports
earlier accepted bodies as uncertain and leaves unattempted ids for re-issue;
submission-level evidence cannot replace those per-id facts.

Google send rendering uses `bifrost_types::compose::validate_send_recipients`
on the resolved document; empty To, Cc and Bcc is Request(Malformed). Raw sends
parse recipient headers strictly before dispatch, apply the same check, and
preserve the submitted octets. Stored-draft sends fetch the full draft and
strictly validate its To, Cc and Bcc before submitting the stored id, without
rewriting its contents. Users expect missing or unrepresentable recipients to
fail before submission. Gmail has no conditional draft send, so concurrent edits
between validation and send remain possible. Draft saves may remain recipient-free.

Mutation progress has one `outcomes_before_stop` projection for shutdown and
other terminal errors. The shutdown error carries InFlight attempt evidence;
dispatched ids remain uncertain, while unattempted ids remain available for
re-issue. Earlier acknowledged bodies retain their separate per-id evidence.

## Shared entity validators

`bifrost_types::EntityTag` owns strong/weak classification and preserves the
original token bytes. `ServerVersion::ETag` wraps it with the producing
protocol and object type. `ContactCard.version` and `CalendarEvent.version`
carry the complete `ServerVersion`, ready to pass back unchanged.
HTTP caller-token validation lives on the shared entity-tag type; a token
without a weak marker still needs syntax validation before it is accepted as
an HTTP precondition. `StrongTag` has a private field.

Calendar caller tags use HTTP validation. People source tokens use the same
byte-preserving carrier but remain opaque JSON values: a weak-looking prefix
has no HTTP precondition meaning there. Nonempty People tokens are forwarded
verbatim, so adopting the shared representation does not reject supported
contact updates or rewrite a caller's source version.

### Persisted cursor decoding

Payload header validation uses `OpaqueChangeState::open` in bifrost-types.
`CursorDecodeFault::builder` owns recovery classification: wrong protocol,
unreadable layout or malformed bytes require `SchemaIncompatible`; a readable
payload under a different scope requires `CursorInvalid` with that scope.
Account identity mismatch requires schema clearing because no retained scope can
safely consume another account's token. An enterprise user expects durable state
to rebuild without blaming the provider or silently missing mail.
Payload versions use `PayloadVersion`; change and backfill outer versions use
`TraitEnvelopeVersion`. These are separate types with explicit numeric access
for storage; existing wire values are unchanged.

## Calendar event update identity

`event_update` returns `EventUpdated`. After `events.move`, the destination
calendar and the response's native event id form the id for both the pending
PATCH and the successful result. An Outlook user can keep working with the
event at its new address immediately. An acknowledged move without a usable
id is a success with `UpdatedWithoutIdentity` when the move finishes the
request. When fields still need writing, the move is reported as a blocking
partial commit and no PATCH is sent without a known destination id.

## Calendar recurrence writes and no-op mail mutations

Calendar create and recurrence patch rendering call `EventRecurrence::parsed_rule`
before writing RRULE text. A malformed rule is a local malformed-request refusal;
an omitted patch still leaves recurrence alone, and `RecurrenceEdit::Clear`
still clears it. Users expect invalid meeting rules to fail before a write.
A written rule (create, `Set` or `Rule`) whose pattern does not generate the
series start Google will hold is the same malformed-request refusal
(`RecurrenceRule::admits_start` against the start's wall clock on its
`timeZone`; the patch start, else the snapshot's, judged in
`prepare_snapshot_patch` so a move re-judges it at the destination). Google
would add the start as an extra occurrence; an Outlook user asking for every
Tuesday from a Monday start does not expect a Monday meeting. An
unjudgeable pattern, or a start whose zone the tz database does not know,
passes. A start moved with no recurrence edit onto a date the stored RRULE does
not select (a Monday series moved to a Tuesday) is the same refusal naming
`start`, judged on the snapshot, which every start move therefore reads (the
PATCH then goes under the snapshot's etag); only where the stored start was
itself on the pattern, so a series already held off it is not refused for it.
An Outlook user moving a series onto another weekday restates the pattern.

Before that pattern check, a start moved with no recurrence edit is refused
`Unsupported` while the event's own stored array keeps a value keyed on the
old clock: an RDATE or EXDATE line, a rule with an `UNTIL` (or one that does
not parse), or a line the crate cannot model
(`refuse_start_move_over_clock_keys`). A daily 09:00 series moved to 10:00
would keep a 09:00 exclusion naming no meeting, so a cancelled meeting comes
back, and a 09:00 cutoff would drop the last meeting. Shifting the keys by the
move's delta is a guess (DST, week shifts), as JMAP and CalDAV rule, so the
caller restates the recurrence with the move. A start naming the stored one is
no move (`same_start`): an exact echo, the same DATE, or the same instant
under the same named zone; a zone change is a move even at one instant, and a
date-time with no named zone matches only its exact echo. `COUNT` keeps no
key. An instance's array is empty, so its series' dates never veto it.

A create or `Set` rule's `UNTIL` goes through the same conversion a `Rule`
edit's does (below): a form the start's clock cannot hold exactly is
`Unsupported`, a zoned local cutoff is written in UTC. A startless `Set`
carrying an `UNTIL` is rendered from the snapshot's start for that reason. On
create, `Set`, `Rule` and `End` alike an `UNTIL` before the series start is
the malformed-request refusal on `recurrence.rrule`, compared in the cutoff's
own domain (dates, instants, or floating wall clocks; inclusive, so a cutoff at
the start passes): such a rule holds no meeting past the start.

The `recurrence[]` array is read by `account/calendar/recurrence.rs`, which
tokenises the lines and resolves TZIDs through the bundled tzdb; the RDATE and
EXDATE value rules are bifrost-types `calendar::recurrence_dates`, shared with
bifrost-caldav. Every value is put on the series clock, the event start's
`timeZone` (its own offset when it names none): a `TZID=` value in that zone
keeps its written wall clock, a UTC or other-zone value goes through its
instant, accepted only when the series wall clock names it back, and a
`VALUE=DATE` date stays a date (`reference/types.md`, "Recurrence date keys").
An RDATE period keeps both ends and must run forwards; a nominal duration on
another clock becomes its end. The duration grammar is RFC 5545's, so fractions
and years or months are not durations. A declared `VALUE` that does not match
its payload or property, a malformed or empty value, and a value that must be
converted through a TZID the bundled tzdb cannot resolve are dropped with a
warning and mark the recurrence `incomplete`; a floating guess could name a
different meeting. The RRULE is matched case-insensitively; the first is kept.
A second RRULE, an EXRULE, a line of any other name or one that does not
tokenise, and an RDATE/EXDATE line with a repeated or multi-valued `TZID` or
`VALUE` (a repeat is read under the first, a list names no one zone or type)
also mark the recurrence `incomplete`: the shown schedule may not be the
series', and a copy written over another series would make an Outlook user's
meetings vanish or come back. A loss that leaves the schedule intact marks it
only as not carried whole, below: a parameter on the RRULE (its rule parts
follow the colon) and any other date-line parameter (`X-`), since Google
documents no parameter beyond `TZID` and `VALUE` that changes what a date
line means. `EventCreate` does not read the flag (on any provider).
The writer emits each key with `TZID=` the start's `timeZone` (in UTC, `Z`,
when the start names none, rekeyed from the start's own offset),
`;VALUE=DATE:` for a date and `RDATE;VALUE=PERIOD:` for a period, and refuses
as caller input a key it cannot convert and a period that runs backwards. A
recurrence patch that carries dates and no start is encoded from the stored
start the snapshot read returns, before any move. So a zoned exclusion written
by another client still excludes the same meeting after a bifrost recurrence
save.

A schedule replacement or clear writes the whole array. The update reads
the event first and refuses the patch as `Unsupported` if the projection
lost any part of a line. That includes a dropped RDATE/EXDATE value, a second
RRULE, an EXRULE, a line of any other name or one that does not tokenise. An Outlook-style user who only
changed the repeat rule must not see a cancelled meeting come back; scalar
edits stay available. That check sees only the snapshot, so a recurrence write
whose input is marked `incomplete` (copied from a read that lost dates or
lines, or aliased keys) is refused `Unsupported` before any request: replayed
after the series was repaired, or onto another series, it would rewrite the
array without what the read lost. A caller changing the schedule sends a
recurrence it built. `create` refuses a recurrence marked `incomplete` the
same way before any request, even one with no rule and no dates
(`reference/types.md`, "Recurrence on create"). A rule or a clear on a snapshot that names a series
(`recurringEventId` or `originalStartTime`) is `Unsupported` too, checked
before the move and on its destination: the schedule belongs to the series,
and an Outlook user editing one meeting expects only that meeting touched. The
PATCH carries the etag of the snapshot that passed
as `If-Match`, so a change landing after the read is a conflict. A caller
`expected_version` the read already proves stale is a `ConcurrencyConflict`
before any write is sent. A parameter on the RRULE, or a parameter with no
`=`, also counts as not carried, and so does an RDATE/EXDATE parameter other
than one single-valued `TZID` and one `VALUE` (an `X-` parameter, a repeated
`TZID`, `VALUE=DATE-TIME,DATE-TIME`): its values still read, but the writer
would emit the line without it. This is CalDAV's rule. With a move, the source is checked before the move
and the move response, which is the destination resource, is checked again and
supplies the `If-Match`; a refusal there reports through the partial-commit
path, since the move has committed.

`RecurrenceEdit::Rule` installs the authored rule and its termination.
`RecurrenceEdit::End` requires one stored RRULE and changes only its
termination. It keeps the line header and the spelling and order of every
other rule part. Both edits preserve each stored RDATE and EXDATE line
verbatim, including unreadable date values. An Outlook user changing the
pattern or cutoff expects cancelled and added meetings to remain as saved.
An RDATE after an end-only cutoff still adds its meeting. Both edits refuse
an EXRULE, a second RRULE, an unknown property, or a line that cannot be
tokenised. The instance check applies to both edits.

End edits refuse any supplied `start` or `is_all_day`. Rule edits refuse
those fields when the snapshot has date lines. With no stored date lines a
rule uses the authored start when supplied. UNTIL uses DATE for an all-day
start and UTC for a zoned or fixed-offset start. A floating cutoff on a
zoned or fixed-offset clock is converted only when it names one exact
instant. Incompatible cutoff kinds and unresolvable conversions are
`Unsupported`. The patch is conditioned on the snapshot etag, and a move
rechecks the destination and rebuilds the array from its lines and clock
before sending the destination PATCH.

`recurrence_id` comes from `originalStartTime` as the shared key on the
series clock, its `timeZone`: a `date` is a date key, an offset-less
`dateTime` is the key as written, and an offset `dateTime` goes through the
instant it names to that zone's wall clock. With no `timeZone` the value's own
offset is the clock, the one a master start with no `timeZone` projects to
(Google requires a zone on recurring events, so that is a degraded path). An
instant with no key on its clock (an unresolvable zone, the second pass of a
fall-back hour) leaves `recurrence_id` absent with a warning.
Single-label writes admit Message or Thread before accepting an empty patch.
Those are currently the only constructible target variants; the order preserves
that refusal contract if the shared target vocabulary grows.

Response headers retain `bifrost_types::RetryHint` directly. Delta-seconds are
resolved once using the observer clock with checked addition, and HTTP dates
retain their absolute instant; translation does not maintain another retry enum.

Resumable upload completion is accepted only after the submitted chunk reaches
the full payload length. A premature success is a provider contract violation,
because users expect a successful attachment upload to contain every byte.

Gmail flag equality recognizes system flag spelling case-insensitively. Generic
`$gmail-label:<id>:<name>` flags compare both fields with exact case, matching
opaque provider ids rather than merging distinct labels. Write lookup still
ignores the advisory name so a server rename does not block an edit.

Gmail resolved-recipient validation stamps `Protocol::Gmail` on empty-send
refusals, including raw header and patched-draft paths.


Gmail absent-target handling requires subject-specific evidence before applying
`AccountOperation::skips_absent_target`. Label `batchModify` and single-message
or thread modify 404 responses can name a missing label operand; even singleton
bisection does not disambiguate them, so these remain errors. `batchDelete` has
no per-id response and cannot report which subjects were already absent. Direct
thread DELETE has no label operand: `DeleteThread` absorbs `NotFound(Thread)`
as `Ok(())`, without recording a committed write. An Outlook user expects a
vanished thread gone from view but a missing destination reported as an error.

## Caller-owned page cursors

All paginated Account surfaces use the shared opaque `PageCursor` type.
`account/page_cursor.rs` owns the one envelope,
`google-page-3:{tag}:{owner_len}:{owner}{criteria_len}:{criteria}{token}`
(lengths in bytes): the stable AccountOperation ledger tag, the minting
account's owner, the walk criteria every surface defines (below) and
Google's token. Each Google token is returned only inside its surface's
envelope; thread/message search, contact list/search, directory search and
calendar range/search reject one another's cursors. The owner-less
`google-page-1` and `google-page-2` layouts, untagged bytes, foreign tags and
malformed UTF-8 use `AccountError::invalid_page_cursor` with the receiving
operation and its Gmail, GooglePeople or GoogleCalendar protocol. Every
surface validates the envelope (version, tag, owner, criteria) once, before
any I/O: before the contact and directory warmups and before the
cross-calendar search enumerates calendars. The cross-calendar position inside
it is parsed before that enumeration too; only resolving its calendar id
against the enumerated list waits for it.
An enterprise Outlook user expects stale results to reload that caller-owned
walk without resetting account sync state.

The owner (`PageOwner`, fixed in `GoogleAccount::open`) is the mailbox address
Gmail's `getProfile` reported, case-folded by `MailboxAddress`, together with
the configured Gmail, People and Calendar API bases. One owner covers all
three surfaces because one `GoogleAccount` serves them under one token source,
and a token source serves one user for life. A cursor from another account,
or from the same login behind another API base, is refused before its
position is sent under this account's bearer. The owner is stable across
reopens rather than a per-handle nonce, because an enterprise Outlook user
expects a saved search to keep scrolling after the app restarts; Google's
stable subject id would need an OpenID scope the caller's token is not
required to carry. Known limit: a Workspace address reassigned to a different
person, with the same bases, accepts a cursor its previous holder persisted.
That cursor is then followed under the new person's own token against their
own data, so nothing is disclosed; the walk may skip or repeat rows. A rename
restarts the walk once a later open observes the new address (an open handle
keeps the owner it read, and a case-only change keeps the same key).

Gmail thread and message search bind, as criteria, the exact `q` the provider
token was issued for (empty when no query was sent). `search` compiles `q` once, checks a resumed
cursor against it, sends that same `q`, and binds the next cursor to it. A
mismatch is `invalid_page_cursor`: Gmail does not define a `pageToken` sent
with a different `q`, and an enterprise user who changes a query expects fresh
results. The binding is the emitted `q`, not the structured request, so two
requests compiling to the same `q` continue each other; `limit` is not bound.

Every other surface binds its walk the same way, as a JSON array, and a
mismatch is `invalid_page_cursor` before any request. An enterprise Outlook
user who edits a search, switches folder or flips a filter expects fresh
results from the first row, not the tail of the previous walk.

- Event search binds `[calendar id or null, query, include_cancelled]`. Null
  is the cross-calendar walk, so a single-calendar token is never parsed as a
  cross-calendar position and a position is never sent to Google as a
  `pageToken`. The literal calendar id is bound (`primary` and the concrete
  id are separate walks: the id names the returned events). Page size is not
  bound.
- Cross-calendar search carries its calendar-id/provider-token position as
  the token of that envelope; disappearance of its calendar remains a
  state-refresh conflict. The per-calendar fetch returns Google's raw next
  token, and only the account boundary mints a cursor.
- Contact list binds `["connections", group or null]`, or `["otherContacts"]`
  for the synthetic other-contacts book, so neither endpoint receives the
  other's token. The group filter runs after Google's page, so a cursor
  carried to another group would skip that group's members on the pages
  already walked. No book and `google:contacts` select the same rows and
  share a walk.
- Contact search binds `[query, group or null]`; the address book is
  validated before the cursor, so an unsupported id is never read as "no
  group". Page size is not bound.
- Directory search binds `[query, pageSize]`, the exact wire page size. The
  query picks `listDirectoryPeople` (empty) or `searchDirectoryPeople`, and
  Google requires every parameter of a continuation to match the call that
  issued its token, so a changed size is a restart signal rather than a 400
  mid-scroll. The size is the caller's limit capped at the endpoint maximum
  (1000 list, 500 search), so limits capping to the same size share a walk.
- A zero limit on any search surface (Gmail threads and messages, contact
  search, directory search, event search in both modes) answers the empty
  terminal page, no items and no cursor, after the cursor checks and before
  any request: every one of these endpoints reads a zero page size as its
  default size, so sending it returned rows the caller declined. It ends the
  requested walk without evaluating matches. A zero-limit directory
  continuation is judged by its query and a size a real request could have
  sent, since no zero-size request exists to match. The calendar range read
  refuses a zero limit as `Request(Malformed)` instead: a successful empty
  final page there is coverage evidence a consumer may clear cached
  appointments on, and an Outlook user keeps seeing their meetings until the
  calendar was actually checked.

HTTP resource fallback uses only the operation resource hint or typed scope.
Scopeless filter and directory errors do not invent a Message subject on 403
or 404: users expect permission and absence reports to identify only known
resources. A 404 without either hint retains the generic HTTP status error.

## Credential-safe provider error exports

Google error exports preserve typed reason/status codes, HTTP status and shaped
request/trace ids using bifrost-net's shared correlation helpers. Provider messages
and fallback response bodies never enter support exports. Response Debug and
Display omit body text, and envelope Debug omits message text. Captured body byte
counts remain available. Enterprise users expect support consent to protect
credentials that a provider or proxy may echo; classification still reads the
original response evidence.

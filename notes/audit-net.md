# Audit: bifrost-net against the owner's plans

Scope: `crates/net`, how the HTTP provider crates (jmap, google, graph,
dav-core, carddav, caldav) use it, and how IMAP, SMTP and bifrost-sync touch
it. Plans: `notes/original-bifrost-net.md` (the crate design, "the net plan")
and `notes/original-net.md` (the Phase 2.1 error-boundary plan, "the error
plan"). I read the plans and the code only, not `reference/`, `docs/`, other
notes or git history. Code comments were read as claims and checked where it
mattered.

## Summary verdict

The core of the owner's design survived and is mostly well executed:

- one process-wide `reqwest` client behind `Net`
- a per-account `AccountNet` handle
- a builder that hides most of reqwest
- single-flight OAuth refresh behind a `TokenSource` trait
- a typed retry loop that honours `Retry-After`
- a token-bucket governor with cost per request
- a bandwidth meter with IMAP and SMTP sinks
- native-tls only
- an error boundary (`NetErrorContext` plus conversion into `AccountError`) that follows the error plan closely

The provider crates really did consolidate. No HTTP crate builds its own
`reqwest::Client`, and none keeps its own retry loop. DAV and the JMAP
WebSocket both go through net's hop walk and tunnel.

Five things went wrong or drifted without anyone weighing them against the plan:

1. **Priority is dead plumbing, end to end.** The engine calls
   `Account::set_priority`, every HTTP account forwards it to
   `AccountNet::set_priority`, and net stores it in a `Mutex<Priority>` that
   nothing reads except tests. The plan's central fairness promise ("a
   backfill cannot starve a user-visible open this email now") is not
   implemented anywhere in net. It is presented as if it were.
2. **Observability, the plan's second payoff, is essentially gone.** The
   request pipeline and the OAuth refresher contain no `tracing` calls at all.
   There is no `bifrost.net.request` span, no attempt attribute, no record of a
   retry or a 429 sleep, and no account id on any span. `traceparent` is sent,
   but its trace-id is a fresh random UUID on every request, and its span-id is
   a process-local `tracing` slab id that tracing reuses. So the header claims a
   correlation it does not have.
3. **IMAP and SMTP now depend on bifrost-net, and so on reqwest, hyper and
   h2.** The plan explicitly promised the meter "adds nothing to their
   dependency footprint". The drift is larger than the meter. net now also owns
   `Credentials`, `TlsMode` and `TlsService` for raw-TCP protocols, plus the
   blocking condvar twin of the bandwidth budget for SMTP's blocking transport.
   net has turned from "the HTTP transport" into "the shared account-plumbing
   crate that also does HTTP".
4. **The per-host shared governor the plan argued for exists only as a
   compatibility mode.** Every production registration (Google, Graph) keys its
   bucket by account (Graph) or by account plus API surface (Google). JMAP and
   DAV register no bucket at all. This drift is right, but the host-only door,
   the unscoped `acquire`, `refund`, `unregister` and `cost_default_for`, and
   the unused `RequestCost` trait all remain as unreached surface.
5. **A 429 inside net does not slow the account's other requests.** On a
   retryable status, net refunds the tokens to the bucket and sleeps only the
   request that got the 429. Siblings keep debiting the refunded tokens. The one
   exception is Google's project-quota `SharedHold`. A general shared pause
   exists only in the engine, after net gives up. The plan's refund rule caused
   this ("refund the unused cost and wake waiters immediately"), and the plan
   was wrong about it.

Size: about 21,400 lines, roughly half of them tests. The growth bought real
user-visible capability: enterprise proxy support with a lockout-safe 407
latch, credential-origin admission, replay safety and commit evidence for
non-idempotent writes, ranged-download validation, resumable uploads, per-mailbox
concurrency for Graph, and redirect policy. A large part of it, though, is
lifecycle machinery (`retag`, registration tokens, bucket generations,
attach counts, weak registries) that exists because account identity arrives
after the transport handle is built. That part is machinery serving machinery,
and a construction-order change would delete most of it.

---

## 1. Kept, changed or lost: decision by decision

### Crate boundary and ownership

| Plan decision | State | Notes |
|---|---|---|
| net owns the `reqwest::Client`, one per process | **Kept, with a twist** | `Net::new` builds one per `Net`. `Net::shared_default()` and `Net::shared_accepting_invalid_certs()` are process-global `OnceLock` singletons that share one governor, meter and hold registry across the two TLS trust classes (`net.rs` `shared_build`). Reasoned in the comments: TLS trust is a property of the client. |
| net does not own JSON shapes or protocol error parsing | **Kept for parsing, eroded for shapes** | net does not parse provider bodies (the error plan requires this, and `classify_status` is status-only). But net now hosts several protocol-shaped utilities: `status_line` (WebDAV `<D:status>` parsing), `pagination::check_next`, `resumable` (Google and Graph chunked upload sequencing), `url::AdmittedUrl` and `TrustedOrigins`. Each was moved here to remove a duplicate between two crates, with a stated reason (`status_line.rs` says so). That is defensible deduplication, but net is now the workspace's shared drawer. |
| net does not own IMAP or SMTP transport | **Kept** | Raw TCP stays in those crates. |
| IMAP and SMTP only touch the meter, through `MeterSink` | **Changed substantially** | IMAP and SMTP depend on net, unconditionally, for: `MeterSink` and `MeterSinkHandle`; `BandwidthBudget` and `Reservation` (the byte cap on their sockets); `TokenSource`, `OAuthRefresher` and `TokenSnapshot` (XOAUTH2); `Credentials`, `TlsMode` and `TlsService`; `token_source_account_error`; and `Net::shared_default()` (the IMAP factory). The plan's justification ("they already depend on tokio and bytes") is now false: they compile reqwest, hyper, hyper-util, h2 and tokio-native-tls for an HTTP stack they never use. |
| IMAP and SMTP open a `bifrost.net.account` span with `bifrost.net.protocol` | **Lost** | Not present. |

### HTTP pool

| Plan | Code |
|---|---|
| `pool_idle_timeout` 90 s | 60 s (`config.rs`). Silent change with no reason given. Harmless. |
| `pool_max_idle_per_host` 8, h2 keepalive 30 s and 10 s, tcp keepalive 60 s, connect 10 s | Kept. |
| No client-level timeout; per-request timeouts belong to the protocol crate | **Kept and refined.** `AccountSpec` carries `request_timeout` (total), `response_headers_timeout` (per attempt, default 10 s) and `read_timeout` (inter-chunk, default 30 s). Builders override them per request, and `RequestDeadline` shares one deadline across legs. Better than the plan. |
| `user_agent` on `NetConfig` | Moved to `AccountSpec`. Sensible. |
| Per-host concurrency is enforced by the governor | **Changed, and correctly.** See section 4: a token bucket cannot cap in-flight requests. |

### OAuth refresh

**Kept, and close to the plan.** `TokenSource { current, refresh }`, an
`OAuthRefresher` with a `Fresh`/`Refreshing { waiters }` state machine and a
spawned driver task, proactive refresh 60 s before expiry, a `max_age`
fallback for opaque tokens (55 min, an improvement on the plan's "only on
401"), 401-triggered forced refresh that is itself single-flighted
(`refresh_if_unchanged`), and a zeroizing `AccessToken` with a redacted
`Debug`.

Additions with reasons: failure backoff (transient failures double up to one
issuer call per minute; authoritative 401 or 403 from the IdP jumps straight to
the ceiling to avoid an IdP lockout), `RefreshFailed { retry_after }` exactly
as the error plan asks, and `CoordinatedTokenSource` / `coordinate` so that
several legs (Graph REST, Outlook EWS, IMAP, SMTP) can share one refresh
flight.

`set_access_token` is gone, as planned. `StaticTokenSource::set` is the
replacement for consumers that push tokens.

### Retry

**Kept in shape.** `RetryPolicy { max_attempts 3, initial_backoff 1 s,
max_backoff 60 s, honor_retry_after_cap 60 s, statuses, network_errors }`.
The 401 budget is separate from the network budget. A redirect hop resets the
attempt budget.

Changed:

- `RetryableSet` was folded into the policy. `statuses` is now additive on top
  of an unconditional `is_server_error()`.
- **Replay safety was added.** It did not exist in the plan and is the single
  most valuable thing in the crate. See section 5.
- On 429, when the attempt budget or the deadline runs out, the error is
  `RateLimited`. On any other retryable status it is
  `RetryBudgetExhausted { stop_reason }`.

`backoff_for` claims decorrelated jitter. I did not verify the jitter
algorithm line by line.

### Rate governor

| Plan | Code |
|---|---|
| Per-host token bucket, `RateLimit { host, quota_per_second, cost_default, burst }` | Kept, plus `quota_scope`. The bucket key is `(host, QuotaScope)`. |
| Per-request cost (`.cost(5)` for `messages.get`) | Kept. Google derives cost per Gmail endpoint (`GmailEndpoint::quota_cost`). |
| `Notify` wait, refund wakes waiters | Kept, and hardened into strict FIFO admission with ticketed waiters, per-instance generations (so a refund from a detached bucket cannot credit its replacement) and cancellation-safe drop guards. Well done. |
| Priority multipliers (Background /4, Bulk /8, Foreground reserved 25%) | **Lost.** See section 4. |
| Per-host sharing across accounts (five Gmail accounts share 250 u/s) | **Reversed in practice.** Google keys by account plus surface; Graph keys by account. Better: see section 3. |
| Gmail 250 u/s burst 50; Graph 10/s burst 3; JMAP no limit | Graph is 10/s with burst 10 per account. Google uses named constants per surface. JMAP and DAV register none. |
| `RequestCost` trait | Defined, never implemented or used. Plan residue. |

### Bandwidth

**Kept and extended.** `BandwidthMeter`, `AccountMeter { observed_bps,
bytes_in, bytes_out }`, a sliding window and `MeterSink` are all there. The byte
cap the plan described as "an additional token bucket sized in bytes" became
`BandwidthBudget`. It is a GCRA-style scheduler (`tat`), with independent
inbound and outbound schedules, an explicit stated bound ("bytes <= c*(T+1)+A"),
a blocking condvar path for the blocking SMTP transport, and a
`BandwidthRegistry` so that every leg of one account (HTTP, IMAP, SMTP,
ManageSieve, DAV) shares one budget per direction. Real capability, and it goes
beyond the plan.

Caveat: sharing holds only if the consumer wires the same `BandwidthRegistry`
into every `Net`, the engine and the IMAP factory (`types/src/account.rs`
`set_bandwidth_cap` doc). If they miss one, the result is silent
under-enforcement. That is a consumer footgun the plan's single-`Net` design
did not have.

### TLS

**Kept.** native-tls only, `root_certs`, `with_root_cert`,
`dangerous_accept_invalid_certs`. The plan said "no production override", but
the code has `Net::shared_accepting_invalid_certs()` and JMAP's
`accept_invalid_certs` factory flag selecting it. The comment argues this
honestly: silently ignoring the caller's request would fail every request of a
self-signed deployment. I agree for an enterprise client facing on-premises
servers. The plan's "test fixtures only" position was unrealistic.

### Tracing

**Lost, apart from a decorative header.** See section 2, finding 2. The module
comment in `trace.rs` admits the gap ("Known gap: per-request trace_id") and
blames the dependency cost of `tracing-opentelemetry`. That is a weighed
decision about the dependency, but the span and attribute half of the plan
needs no new dependency, and it was simply not done.

### Public API surface

| Plan | Code |
|---|---|
| `Net::new`, `attach_account(id, AccountSpec) -> AccountNet`, `detach_account` | Kept, plus `AccountNet::detach()`, auto-detach on last drop, `retag`, registration tokens. |
| `AccountNet::{get, post, put, patch, delete}` async returning the builder | Kept, not async (better), plus `request(Method, IntoUrl)`, `admitted_request`, `session_request`. |
| `download_stream(url, range)` | Kept, with strict 206 and `Content-Range` validation. |
| `meter`, `set_bandwidth_cap`, `set_priority` | Kept. `set_priority` does nothing. |
| `RequestBuilder` hides reqwest | **Partially.** It hides `reqwest::RequestBuilder` and the client. But `reqwest::StatusCode`, `reqwest::Method`, `reqwest::IntoUrl`, `reqwest::Url` and `HeaderMap` appear in signatures (`statuses_as_data`, `request`, `redirect_guard`, `Response::status`), and every provider crate still depends on reqwest directly for those types. The plan's "swap reqwest without breaking call sites" goal is not met. Using the `http` crate's types (net already depends on `http`) would meet it cheaply. |
| No raw client accessor | Kept (`client()` is `pub(crate)`). |
| `Error` enum as planned | Reshaped per the error plan; see below. |

The builder grew a lot of capability: `concurrency_limit` and
`concurrency_claim`, `quota_scope`, `hold_gate`, `observe_errors`,
`redirect_guard`, `hop_policy`, `credential_url`, `statuses_as_data`,
`replay` / `idempotent`, `without_bearer_auth`, `count_bytes_into`,
`deadline`, and `follow_redirects`. Each has a consumer. Together they make the
builder a per-request policy language rather than the plan's thin
header/body/cost/retry/timeout surface.

### Error boundary (error plan)

**Largely kept, and faithfully.** These are present:

- `NetErrorContext { provider, protocol, operation (non-optional), scope }`
- `TransmissionState` on `Network`, `Timeout` and `Tls`
- send-error ordering in `send_error_to_error`: builder first, then proxy 407, then a native-tls source-chain probe, then `timeout && connect`, and so on
- `FinalResponse` preserved on `RateLimited`, `RetryBudgetExhausted` and `AuthLost`
- `RangeFailureKind`, `MalformedRedirectKind`, `InvalidRequest`
- `Net::new` failures mapped to `InvalidRequest`
- `RefreshFailed { retry_after }`
- no context-free `From<Error> for AccountError`
- defensive arms for `Tls { Acknowledged }` and for `RetryBudgetExhausted { final_response: None }`
- `Cancelled` mapped to `Attempt(InFlight)`

`NetSetup` was deleted rather than kept for compatibility. Fine under the
pre-1.0 ruling.

Changes:

- `into_account_error(error, ctx)` became
  `into_account_error_with_throttle_scope(error, ctx, impl Into<HttpErrorPolicy>)`.
  The name now understates what it takes: the policy also carries status
  overrides, a resource hint, a cursor-recovery target and a throttle budget.
  Rename it to `into_account_error(error, ctx, policy)`.
- Status table differences from the plan: 412 maps to `ConcurrencyConflict`,
  413 to `PayloadTooLarge`, and 410 maps to `CursorInvalid` only when the
  request carried a `cursor_recovery_target`, not when the error's diagnostic
  scope happens to be a cursor. That last one is an argued improvement: "a
  profile probe filed under a cursor scope has no server position to lose".
  Better than the plan.
- Variants the plan did not foresee: `HopPolicy(Box<AccountError>)`,
  `LocalHold`, `AttemptHistory`, `ProxyAuthentication`,
  `ProxyAuthenticationResponse`, `UnexpectedResponse`,
  `UnauthenticatedRedirectHop`, `ResponseTooLarge`.
  - `HopPolicy(Box<AccountError>)` is a **layering inversion**. The transport's
    raw error carries an already-classified account error, so translation for
    that arm is the identity, and a consumer that matches on `bifrost_net::Error`
    sees a finished `AccountError` inside it. It exists because DAV's hop policy
    classifies dialect refusals itself. A cleaner shape is a
    `HopRefusal { kind, evidence }` that net classifies, or a generic
    `Box<dyn Error>` that the DAV crate classifies after net returns.
  - `AttemptHistory` makes `Error` recursive. It is correct, but every consumer
    that matches on `Error` must now unwrap it first, which is easy to forget.

---

## 2. Argued or drifted

**Argued, with the plan's concern answered:**

- Per-account and per-surface quota scopes instead of per-host. The comments in
  Google's `default_account_net` ("calendar reads independent of mail
  hydration") and Graph's `mailbox_budget` (Microsoft meters per app per
  mailbox) answer the plan's own concern, which was matching the provider's
  real quota domain. The plan got the provider facts wrong.
- No tenant throttle scope (`types/src/error/recovery.rs` `ThrottleScope` doc).
  Explicitly argued against the error plan's table: a tenant hold "paused
  mailboxes it never throttled". See section 4.
- `ConcurrencyLimit` as a separate primitive from the token bucket
  (`concurrency.rs` header: "Rate limiting independently meters request rate").
- `accept_invalid_certs` as a second shared client.
- 410 cursor targeting and 413 mapping, as above.
- Proxy 407 latch (`proxy.rs` `Routing` doc): a long, specific argument from
  the enterprise lockout scenario.
- The `TokenSource` issuer traffic not being metered (`auth.rs` trait doc).

**Drifted, one fix at a time, never weighed against the plan:**

- **Priority.** Nobody decided not to build it. The field, the setter, the
  getter, the forwarding in five crates and the `Account` trait doc ("should
  forward this to `AccountNet::set_priority`") were all built. The consumer of
  the value never was. The comment on the field, "stored as its actual type so
  a new priority cannot silently decode as Normal", shows a fix was made to how
  the dead value is stored. That is the clearest instance in this crate of fixing
  the thing in front of you without asking whether it is wired.
- **Tracing.** No point at which span instrumentation was weighed and dropped.
  It is just absent. The only thing weighed was the OpenTelemetry dependency.
- **IMAP and SMTP dependency on net.** Each step was locally reasonable:
  - the meter (planned)
  - the budget, so the byte cap covers sockets
  - `TokenSource`, so XOAUTH2 shares refresh
  - `Credentials`, because it holds a `TokenSource`
  - `TlsService`, because `Credentials` sits next to it

  Nobody re-asked the plan's question of what this does to those crates'
  dependency footprint.
- **Lifecycle machinery** (registration tokens, `retag`, generations, weak
  registries). This accreted as a series of leak and ordering fixes (the
  comments in `net.rs` `Drop for AccountNetInner` and `retag` narrate them:
  "JMAP never detached", "A -> B -> A"). This is the AGENTS.md "fix opens a hole
  one layer up" pattern, applied to teardown. Nobody stepped back to ask why an
  `AccountNet` exists before its `AccountId` is known.
- **The refund-on-429 rule.** Carried over from the plan without
  re-examination, and then hardened (generations, FIFO wake) rather than
  questioned.
- **Shared-drawer growth** (`status_line`, `pagination`, `resumable`). Each
  move was argued as deduplication, but never against the plan's "net does not
  own protocol shapes".

---

## 3. Is the drift fine?

**Better than the plan:**

- **Quota scopes keyed by account or surface.** Gmail's 250 units/s is per user
  (Google documents "per-user rate limit"). The plan's own text quoted
  "per-user rate limit" and then designed a shared per-host bucket. That was a
  real error: five Gmail accounts on one desktop client would throttle each
  other to 50 u/s each. Microsoft meters Outlook per app per mailbox, so a
  per-host Graph bucket would let one heavy shared mailbox starve the user's own
  inbox. The code is right.
- **Separate concurrency limit.** Graph's documented limit is 4 concurrent
  requests per mailbox per app. JMAP advertises `maxConcurrentRequests` and
  `maxConcurrentUpload`, which the JMAP transport now honours. Gmail has a data
  concurrency limit. None of these can be expressed as a token bucket. The
  plan's "governor is the actual in-flight ceiling" conflated rate with
  concurrency, and the code fixed it.
- **Replay policy and the attempt ledger.** This is the part an enterprise user
  would notice most if it were missing: a POST send that timed out mid-body is
  never blindly retried by the transport, and the evidence that it "may have
  committed" reaches the engine, which reads back instead of resending. The plan
  had "Network error and network_errors: exponential backoff" for everything,
  which would have double-sent mail.
- **Timeouts split into total, header and inter-chunk.** The plan left this to
  "the protocol crate's command surface" and gave no mechanism.
- **The ScriptedDispatch seam below the pipeline**
  (`test_support.rs`, `Dispatch` trait), instead of JMAP's `HttpTransport`
  mock above it. Provider tests now exercise the real retry, redirect and rate
  logic. That is strictly better than the plan's "keep the mock-transport trait
  for test injection".
- **Proxy support and the 407 latch.** Missing from the plan entirely, and
  essential in corporate deployments.

**Worse than the plan:**

- **Priority.** The plan's mechanism was flawed (see section 4), but having
  nothing while the API claims something is worse than either the plan or an
  honest absence.
- **Tracing.** Strictly worse. Support staff for an enterprise deployment
  cannot see from bifrost's own logs that a request was retried three times
  with 60 s sleeps. The trace-id in the header is uncorrelatable noise.
- **IMAP and SMTP compiling an HTTP stack.** Worse for every consumer of
  `bifrost-smtp` and `bifrost-imap` as standalone published crates. A
  downstream user of the SMTP client gets reqwest, hyper and h2 in their tree.
- **reqwest types in the public surface.** Worse than the plan's goal, at
  little benefit.

**Neutral or fine:**

- pool idle 60 s
- `user_agent` moved to `AccountSpec`
- `RetryableSet` folded into the policy
- `NetSetup` deleted

**The API surface as a whole:** the plan's surface was small, and the code's
is large but mostly earned. The parts I would cut or reshape:

- the unscoped governor methods
- `RequestCost`
- `HostOnly` as a production concept (keep it only for a consumer that really
  wants host sharing)
- `retag`
- `Net::detach_account(id)`, which detaches the "oldest registration"
- `HopPolicy(Box<AccountError>)`
- `into_account_error_with_throttle_scope`'s name
- the two global `OnceLock` Nets

---

## 4. Plan tensions on the net side

**Does bifrost-sync depend on bifrost-net?** Yes
(`crates/sync/Cargo.toml`). Settled once and consistently, but for a different
reason than the plan gives. The plan placed net below "any HTTP surface in
bifrost-sync (account discovery, ad-hoc blob downloads, one-shot sends)". No
such surface exists: sync makes no HTTP requests. Sync uses net only for
`BandwidthMeter`, `BandwidthRegistry` and `BandwidthBudget` (`engine/mod.rs`,
`engine/attach.rs`, `control.rs`), plus `into_account_error_*` in one test.

The edge is real, but it is a "bandwidth types" edge, not a transport edge.
Combined with the IMAP and SMTP edges, the right move is to split net:

- a light crate (call it `bifrost-netcore`, or fold the pieces into
  `bifrost-types`) holding `BandwidthBudget`, `BandwidthRegistry`,
  `BandwidthMeter`, `MeterSink`, `TokenSource`, `AccessToken`,
  `OAuthRefresher`, `Credentials`, `TlsMode`, `HoldKey` and `LimitKey`,
  depending only on tokio, zeroize and bifrost-types;
- `bifrost-net` proper (reqwest) on top of it.

Then sync, imap and smtp depend only on the light crate. This is the plan's
stated intent ("adds nothing to their dependency footprint") made true.

**Where `Priority` and `AccountId` live.** In `bifrost-types`, re-exported by
net (`lib.rs`). Settled once, consistently. The plan's file layout said
"Priority (re-exported from sync-engine contract where defined)", and the
outcome matches that.

**How priority reaches the net rate governor.** It does not. The path ends at
`AccountNetInner::priority`, which no production code reads. In detail:

- engine `Control::apply_to` calls `account.set_priority`
- the jmap, google, graph, carddav and caldav accounts and dav-core call
  `AccountNet::set_priority`
- `AccountNet::set_priority` stores the value
- nothing reads it

The only readers are the carddav and caldav tests asserting `net.priority()`
round-trips. Those tests pin the storage, not any behaviour.

The plan's mechanism was also unsound as written. Priority is per account, so a
"Foreground reserved 25% slice" cannot tell the user's open-this-message
request apart from the same account's backfill. Both carry the account's single
current priority. Dividing "the bucket size" by 4 or 8 for a `Background`
account, when buckets are shared, would shrink other accounts' capacity too.

The engine has its own fairness in `sync/src/scheduler/budget.rs` (per-account
and global semaphores with a reserved mutation share). That is where foreground
versus background is actually decided today.

The honest options are:

1. **Delete** `AccountNet::set_priority`, the field and the trait-doc instruction.
   Say plainly that net is priority-blind and that the engine schedules. This is
   a removal of a no-op, not of a capability, so it needs no owner ruling under
   the standing lesson. Still, flag it to the owner, because it is the plan's
   headline promise.
2. **Build it properly.** Make priority a per-request attribute
   (`RequestBuilder::priority`, defaulted from a task-local the engine sets
   around work), and make admission priority-aware both in the governor's FIFO
   and in `ConcurrencyLimit`'s FIFO: a foreground waiter jumps background
   waiters, and a slice of burst and concurrency is reserved for foreground.

I recommend option 2. For an Outlook-class client, "the message I clicked
opens while a 200k-message backfill runs" is the visible promise. Today it
holds only to the extent that the engine's semaphores leave a permit free.
Net's FIFO bucket and Gmail's data-concurrency limit will queue the click
behind every backfill request already waiting.

**Semaphore or token bucket for in-flight concurrency?** Both, as separate
mechanisms, and that is right. `ConcurrencyLimit` (`concurrency.rs`) is a
weighted, strictly FIFO semaphore with shared keyed instances
(`shared_concurrency_limit`). Graph uses one per mailbox with capacity 4, and
`$batch` claims weight equal to its subrequest count, capped at 4. JMAP uses
the session's `maxConcurrentRequests` and `maxConcurrentUpload`. Gmail uses one
for data endpoints. The token bucket handles rate.

The plan wanted the Graph semaphore replaced by the governor and the
governor to be "the actual in-flight ceiling". The code went the other way,
consistently, and is correct.

One caveat: the permit is held across retries, redirects and `Retry-After`
sleeps (`request.rs`, "Held across retries and redirect hops"). A Graph 429
with a 60 s hint therefore parks one of the mailbox's 4 slots for a minute. That
is defensible, since the mailbox is throttled anyway, but it should be a stated
choice. It also cuts against priority: a foreground request waits behind
sleeping throttled requests.

**Does tenant-wide throttle scope drive engine behaviour or only
observability?** Neither, because it no longer exists. The error plan's table
mapped Graph to `Tenant`. The code removed `ThrottleScope::Tenant` and instead
lets a crate declare and stamp a process-wide `ThrottleBudget`. Graph mints
`graph-outlook|{origin}|mailbox:{id}`; Google mints the project hold key. The
engine then holds all work that declares that budget.

Settled once and argued in `types/src/error/recovery.rs`. The code is right and
the plan was wrong: a tenant hold would have paused every mailbox in the
organisation for one mailbox's 429.

What remains generic in net is `HttpErrorPolicy::throttle_scope`. Providers pass
`ScopedResource`, `Account` or `None`, and net's conversion stamps it only on
rate and quota causes (`apply_throttle`). So scope does drive engine holds, via
`ThrottleKey`, not just observability.

**Do net's internal retries and the engine's retries stack?** Yes,
multiplicatively, and nothing coordinates them:

- Net: up to `max_attempts = 3` per logical request, including 429 and 5xx,
  each sleep up to 60 s (`honor_retry_after_cap`), plus one 401 refresh-retry,
  plus a fresh budget after each redirect hop.
- Engine mutations: up to `mutation_max_retries = 5` resubmissions
  (`sync/src/types.rs`), each of which runs net's 3 attempts. The scheduler
  also re-drives failed sync scopes.
- Worst case for one idempotent flag change on a flapping 503: 6 campaign
  attempts times 3 wire attempts, 18 wire requests, with net's backoff inside
  and the engine's advice-driven delay outside.

`RetryBudgetExhausted` converts through the ordinary status table, so the
engine cannot tell "net already retried this three times" from a first-attempt
503. `retry_after_history` reaches only diagnostic text.

Google and Graph set no `request_timeout` (only JMAP at 30 s or 45 s and DAV
set one), so a net-level retry sequence on those providers is bounded only by
per-attempt header and read timeouts and the 60 s sleep cap. A foreground
request can sit for about 2 minutes inside net before the engine even learns of
the throttle.

This was never decided. The plan said "single retry policy applied to every
request" and also assumed the engine retries on `RecoveryClass::Retry`, without
addressing the product.

Recommendation: decide which layer owns patience.

- My preference is that **net retries only what is invisible to the engine**:
  connection resets and `Unsent` transport failures, a short 5xx retry with no
  `Retry-After`, and the 401 refresh.
- On any 429, or on any `Retry-After` longer than a few seconds, **net returns
  immediately with the hint**, and the engine's throttle registry, which already
  holds siblings and accounts sharing a budget, does the waiting.

That fixes the stacking, the permit-parking, the sibling problem below, and the
invisible 2-minute foreground stall in one move.

---

## 5. Built without a plan

| Thing | Purpose | Would a user or consumer notice its absence? |
|---|---|---|
| Replay policy (`ReplayPolicy`, `request_is_replayable`, conditional-header rule) and `AttemptLedger` / `CommitEvidence` | Never blindly replay a write that may have committed; feed "may have committed" to the engine for read-back | **Yes, badly**: duplicate sends, duplicate events, double moves. The most important unplanned work in the crate. |
| Proxy routing (`proxy.rs`), CONNECT tunnels for WebSocket, 407 latch, `clear_proxy_rejections` | Corporate proxies, PAC-free env-style config, no-lockout policy | **Yes**: corporate users behind a proxy could not connect at all. |
| `TrustedOrigins` / `AdmittedUrl` / `SessionUrl` / `HopPolicy` / `redirect_guard` | Never send the bearer to an origin the provider did not admit; redirect walk with per-hop credential choice (Graph versus Outlook EWS audience); session URLs that are themselves credentials, redacted in errors | **Yes**, as security: token leakage to redirected or attacker-supplied URLs. |
| `ConcurrencyLimit` | Provider concurrency limits | **Yes**: Graph 429 storms at more than 4 per mailbox; JMAP servers rejecting over-limit. |
| `SharedHold` / `hold_gate` | Gmail per-project quota: once Google says the project is out, stop all accounts on that project until the deadline | **Yes**, under quota exhaustion: otherwise every account hammers a dead quota. |
| `BandwidthRegistry`, a cross-leg budget, blocking path | One byte cap per account across HTTP, IMAP, SMTP and DAV | Somewhat. A metered-connection user would notice SMTP uploads ignoring the cap. |
| `ResponseTooLarge`, `max_buffered_response` (64 MiB) | Bound memory on a buffered body | Yes in failure cases (an out-of-memory crash on a hostile or buggy server). |
| `statuses_as_data` | DAV and JMAP read bodies of 207, 412 and similar as data, not errors | Required by DAV semantics. |
| `resumable`, `pagination`, `status_line` | Deduplicated protocol helpers | Not by users. These belong in a protocol-utility module, not the transport. Harmless where they are, but they blur the crate's identity. |
| `retag`, registration tokens, auto-detach, generations, `account_hosts` map | Account lifecycle when the `AccountNet` is built before the engine assigns an id, and is reopened | **No.** This is machinery serving machinery; see section 6. |
| `Credentials`, `TlsMode`, `TlsService` | Shared credential config for IMAP, SMTP and ManageSieve | Consumers would notice only if it vanished without a replacement. Its location in net is wrong. |

---

## 6. Scale

The plan sketched nine small modules. The code has 28 modules and about 21.4k
lines, about half of them unit and pipeline tests (`request.rs` alone is 5.6k
lines, of which roughly 3.5k are tests). Production code is roughly 10k lines.

Where the growth went, roughly in order of size:

1. **Request pipeline** (`request.rs` production ~2.1k, `redirect.rs`,
   `exchange.rs`, `upload.rs`, `attempt.rs`): replay safety, redirect
   semantics, deadlines, the header clock, evidence. **Buys user-visible
   correctness.** Keep it, but restructure it (see section 7).
2. **Auth** (~1k): single flight, backoff, proxy rejection interplay,
   coordination. **Buys real things.**
3. **Error and its conversion** (`error.rs` ~660, `account_error.rs` ~900,
   `http_status.rs`): mandated by the error plan. **Buys correct recovery.**
   It is verbose but mechanical.
4. **Bandwidth** (`bandwidth.rs`, `budget.rs`, `metered_stream.rs`, ~1.3k):
   **Buys a cap that holds across protocols.** It is somewhat
   over-engineered: the formal bound and the blocking twin are there for one
   consumer each.
5. **Proxy** (~490): **buys corporate connectivity.**
6. **Lifecycle bookkeeping** spread across `net.rs`, `rate.rs` and
   `concurrency.rs`: generations, tickets, attach counts, registration tokens,
   `retag`, weak-keyed registries, the two global `OnceLock`s. I estimate
   600-900 lines plus their tests. **This buys nothing a user would notice.** It
   exists because:
   - (a) a protocol client can be constructed with an `AccountNet` before the
     engine mints the account id (`with_account_net` then `retag`)
   - (b) the same id can be reattached while old handles live
   - (c) buckets are refcounted per registration and can be dropped and
     recreated under parked waiters

   If `AccountId` were a construction input (the factory receives `Net` and
   id), and buckets were owned by `Arc` handles held by each `AccountNet`
   instead of a refcounted map entry looked up by string, most of it would
   disappear: generations, `attach_count`, `registration_id`, `retag`,
   `detach_account(id)` "oldest" semantics, and `WaiterGuard`'s generation
   filter.
7. **Shared-drawer utilities**: small.

So most of the growth is earned, and the part that is not is concentrated and
removable.

---

## 7. What I think of the code

**Good:**

- The hard invariants are stated next to the code that implements them, in
  terms of what a user would see (lockouts, duplicate sends, a re-auth prompt
  for a working account). Many comments read like small design notes.
- Cancellation safety is taken seriously: rate debits refund on drop, waiter
  guards, the spawned refresh driver, permits released when the body stream
  drops.
- `rate.rs` and `concurrency.rs` are each tight, readable state machines.
- The `Dispatch` seam and `test_support` are a good architecture for testing
  a transport hermetically.
- Error classification is total, with explicitly reasoned defensive arms.

**Bad:**

- **`send_streaming_inner` is a single ~600-line async function** with a
  labelled loop, eleven pieces of mutable loop state
  (`hop, attempts, auth_budget, redirects, ledger, prior_attempts,
  pending_response, refreshed_token, rate_debit, retry_after_history,
  bytes_out`) and eight early-return error paths, each of which has to
  remember to record into the ledger and the evidence. This is the
  highest-risk code in the workspace for the "fix opens a hole one layer up"
  defect shape, and its size is why. Restructure it as an explicit per-attempt
  state machine:
  - an `Exchange` struct owning the loop state
  - `admit()` (claims, proxy latch, rate, token, hold), `dispatch()`,
    `on_response()` returning `Next::Retry(delay) | Next::Follow(step) |
    Next::Refresh | Done(Ok|Err)`, and a single `finish()` that applies
    evidence once

  That makes "every exit records evidence" structural instead of a review
  checklist.
- **Comments narrate history and audits**, for example "Audit boundary: the
  2026-07 google+net bug sweep exercised this module only through its
  integration suite" at the top of `account_error.rs`, `graph/client.rs`
  `attach_account`, "A filed finding ... was checked 2026-09-07 and is not a
  defect". These are process ledgers in source code. They rot and add noise.
  Remove them.
- **Comments that claim things the code does not do**: the `Account` trait's
  "should forward this to `AccountNet::set_priority`" implies an effect; the
  `lib.rs` crate doc claims net owns "W3C traceparent injection" without
  saying the trace id is random; `rate.rs` "Graph's query endpoints are 10"
  versus actual registration cost 1. Each is a small lie that misleads a
  maintainer.
- **Two global singleton Nets**, with a consumer wiring requirement (one
  `BandwidthRegistry` everywhere) that fails silently. A library should not
  have process-global transport state that some construction paths use and
  others bypass (JMAP picks `shared_for_tls` when nothing is injected; IMAP
  uses `shared_default`).
- **Graph's client has two construction modes** (`net: Option<Net>` with
  `account_net: RwLock<Option<AccountNet>>`) and a `displaced.detach()` dance.
  These are symptoms of the lifecycle issue above.
- **reqwest leaking through types**, and every provider crate depending on
  reqwest anyway.

**Would I want to maintain it?** The leaf modules, yes. The request pipeline,
not in its current form, and the lifecycle layer, not at all. With the
restructure of `send_streaming_inner`, the crate split, the `AccountId`-first
construction and a decided retry layering, this would be a crate I would be
glad to own.

---

## 8. Other findings (bugs, smells, surprises)

1. **A 429 refunds the bucket and leaves siblings unthrottled.**
   `request.rs` calls `refund_acknowledged` on every retryable status,
   including 429. The bucket gains capacity at the moment the server asked for
   less, and the account's other in-flight and queued requests keep firing
   until each one gets its own 429. The fix:
   - On 429, do not refund. Instead record a bucket-wide pause
     (`tokens = min(tokens, 0)` and a "not before" on the bucket), or a
     `SharedHold` keyed by the request's quota scope, so all requests in that
     scope wait.
   - Better still, per section 4, return the 429 to the engine immediately.
   - Refund on 5xx is debatable; refund on redirect is fine.
2. **traceparent span-id is a reused slab id.** `tracing::Id` values are
   recycled after spans close, and `Id::into_u64` is subscriber-specific, so the
   span-id sent to Google and Microsoft can collide across unrelated
   operations. Combined with a random trace-id, the header is worse than
   absent: a provider-side trace lookup by span-id could match a different
   operation. Either propagate real context or stop sending `traceparent` until
   there is real context.
3. **Zero logging in the request pipeline and auth.** A support engineer
   cannot see retries, backoffs, Retry-After sleeps, refreshes, proxy latches
   or redirect hops. Add at least `debug!` events per attempt, carrying the
   account, method, origin, attempt number, status and chosen wait, plus one
   span per logical request.
4. **Google and Graph have no total request timeout.** `AccountSpec::new`
   defaults `request_timeout: None`. With 3 attempts and up to 60 s
   `Retry-After` sleeps, plus per-attempt 10 s headers and 30 s inter-chunk
   reads, a single "open this message" can take over two minutes inside net. In
   the meantime it holds a mailbox concurrency permit.
5. **`RequestCost` trait is dead** (defined, never implemented or used).
6. **Unscoped governor methods** (`acquire`, `acquire_generation`, `refund`,
   `unregister`, `cost_default_for`) address only the `HostOnly` bucket, which
   no production code registers. They are dead doors that look like the main
   API.
7. **`RateLimitGovernor::register` keeps the first registration on a
   conflict**, with only a warning. Since buckets are now per account, a
   conflict means the same account re-registered with different limits (for
   example after a config change on reattach while an old handle lives), and the
   new limits are silently ignored until every old handle drops.
8. **`is_proven_refusal` treats 429 as proof of no commit.** That is true for a
   provider's own front door. Graph `$batch` subresponse 429s are handled by the
   provider crate, but a 429 from an intermediate gateway after the origin
   committed would let a non-idempotent write replay. This is low likelihood;
   worth one sentence of acknowledgement in the code.
9. **`AccountNet::bearer()`** exposes the live access token to any holder of
   the handle. That is needed for the WebSocket and IMAP paths, but it
   contradicts the plan's spirit of not reaching around the abstraction. Narrow
   it to `pub(crate)` plus a typed door for the tunnel, if the consumers
   permit.
10. **`Error` carries `HopPolicy(Box<AccountError>)`**, a raw-transport error
    holding a classified one (see section 1). Consumers matching on
    `bifrost_net::Error` must know to unwrap both `AttemptHistory` and
    `HopPolicy`.
11. **`NetConfig::pool_idle_timeout` default drifted from 90 s to 60 s** with no
    reason given. Trivial, but nothing pins the plan's value or explains the
    change.

## Recommended direction, in priority order

1. **Decide retry ownership.** Net retries only invisible, short and `Unsent`
   failures plus the 401 refresh. It returns 429 and long `Retry-After` hints
   immediately and never refunds on 429. The engine's throttle registry waits.
   Give Google and Graph a total deadline.
2. **Priority:** either build per-request priority into both FIFO admissions
   (governor and `ConcurrencyLimit`) with a foreground reserve, or delete the
   dead setter and the trait instruction. Do not leave it as it is.
3. **Split the crate:** move account plumbing (bandwidth, token sources,
   credentials, keys) into a light crate so that sync, imap and smtp stop
   compiling reqwest.
4. **Make `AccountId` a construction input** and delete `retag`, registration
   tokens, generations and the id-only detach. Replace the global `OnceLock`
   Nets with explicit injection, and make the shared `BandwidthRegistry` a
   property of one `Net` that IMAP and the engine receive, so the wiring cannot
   be missed.
5. **Restructure `send_streaming_inner`** into an explicit exchange state
   machine with a single evidence-recording exit.
6. **Instrumentation:** one span per logical request and an event per attempt.
   Either real trace-context propagation or no `traceparent`.
7. **Replace reqwest types in signatures with `http` types**, drop reqwest from
   the provider crates' direct dependencies where only types are used, rename
   the conversion to `into_account_error`, and delete the dead doors
   (`RequestCost`, unscoped governor methods).

# Holds, quotas, concurrency and bandwidth

What a request must be admitted through before and while it runs: provider
holds, the per-host rate governor, concurrency claims, work-class priority,
and the bandwidth budget, plus the byte meter that observes traffic. The
request loop that takes these admissions is in [request.md](request.md).

## Admission order

Each pass of a wire attempt runs in this order:

1. Check a known hold, holding nothing.
2. Look up the credential.
3. Take concurrency claims, checking the hold again once granted.
4. Take rate admission.
5. Check the hold a third time, after token lookup, and dispatch.

Every local wait releases the claim before it starts: transport backoff
(which also refunds the unanswered attempt's rate debit), an absorbed status
retry sleep, the 401 refresh, a hold sleep, and the move to a redirect hop
after the 3xx body drains. The next attempt queues again at its original
precedence, behind same-rank waiters. Provider limits that claims model (JMAP
`maxConcurrentRequests`, Graph's per-mailbox four) count concurrent server
work, which an answered and drained attempt no longer is. The final attempt
keeps its claims until the response body ends.

The request's total deadline bounds each admission and expires as
`Timeout { Unsent }` with earlier attempts as evidence. Each re-entry looks
up the credential again: a token whose issuer expiry passed while the attempt
queued sends the pass back once to resolve it outside admission, rather than
spending the single 401 recovery. A 401 replacement token is kept until the
attempt that sends it dispatches.

## Provider holds

`Net::shared_hold(key)` and `AccountNet::shared_hold(key)` open a `SharedHold`
on the Net's `HoldKey` registry. The registry owns each entry until its
monotonic expiry, so dropping every handle cannot erase an unexpired hold;
expired entries are pruned opportunistically, and handles look the key up on
every access. Explicit Nets have their own registries; the two shared TLS
variants share one.

`HoldDeadline` pairs a `tokio::time::Instant` for enforcement with a
`SystemTime` for reporting, resolved together at response observation.
`SharedHold::record(deadline, kind)` keeps the later deadline with its
`HoldKind::{RateLimited, QuotaExhausted}`: quota wins a tie, and a shorter
deadline of either kind cannot relabel or weaken a longer one. `HoldKind`
stays restricted to rate and quota because generic unavailability cannot
create timed holds; its `server_kind` and `server_cause` projections own the
conversion into the error model.

`RequestBuilder::hold_gate(key)` checks the registry at the three points in
[Admission order](#admission-order), on every attempt including retries and
redirect hops, so a known hold never queues for capacity. A held gate
returns `Error::LocalHold { key, held, evidence }` without dispatching or
recording into the hold, after releasing the claim and refunding an armed
rate debit. Already dispatched attempts finish.

The claim queue and rate admission do not wait out a hold published
meanwhile. Every `record` that leaves a live hold signals the registry; the
request, subscribed before its first check, rereads its own key and a hold
on it ends the wait at once, releasing its queue place and any permits.
An enterprise user whose mailbox was just throttled expects the throttle
reported or briefly absorbed now, not a request sitting on the mailbox's
capacity until its deadline turns the hold into a timeout. A deadline ending
either wait while the key is held reports the hold. A publication on another
key leaves the waiter queued.

`RequestBuilder::absorb_short_holds()` applies the retry-ownership split
([net.md](../net.md#who-owns-a-retry)) to the gate: a hold whose remaining
time, plus hold time already slept, is at most
`RetryPolicy::max_absorbed_wait` and fits the deadline is slept holding no
claim or debit, and the pass restarts; any other hold refuses. Bounces never
number an attempt, and the gate's sleep allowance is separate from the
status-retry one. Graph opts in; Gmail's project hold does not.

`LocalHold` translates to the hold's server kind with
`RetryHint::Until(deadline.instant)`, the deadline net enforces, so later
pacing neither outruns nor overshoots it. Translation also stamps
`AccountError::is_local_hold()`: net owns the provider deadline, and the
engine takes operation-only pacing from `throttle_holds()` rather than
recording the refusal into its bucket again. The protocol crate stamps its
budget identity. A hold after an earlier possible commit reconciles
([errors.md](errors.md#attempt-ledger-and-refusal)).

## Rate-limit governor

`RateLimitGovernor` keeps token buckets keyed by `(host, QuotaScope)`.
`RateLimit::new` selects `QuotaScope::HostOnly`; provider clients use
`with_quota_scope` for tenant or user quotas.

Each request resolves a scope before its first attempt and at every redirect
hop. `RequestBuilder::quota_scope(scope)` wins for every hop; otherwise the
request uses the scope the account declared for that host. `attach_account`
builds the per-host default from the keys that registered, so a rejected
declaration cannot point requests at a missing bucket, and takes the first
declaration per host. Several scopes on one host are legitimate (Google
declares one per API surface on `www.googleapis.com`), so attach does not
warn; `resolve_quota_scope` warns per request when such a host is reached
without an explicit `quota_scope`, the one case that silently debits the
first bucket. An account talking to one host under two quotas, like Gmail's
per-project and per-user shape, must name the scope per request.

Scoped admission joins a ticket queue in work-class order
([Request priority](#request-priority)). Only the head debits, and
membership, head identity, refill and debit are decided in one critical
section, because an Interactive arrival can be inserted ahead of a waiting
head at any moment. Each waiter has its own `Notify`, so wakes are addressed:
admission wakes the successor, a refund wakes the head, and cancellation
removes the ticket and hands off. The head polls refill at most every 250 ms,
on the Tokio clock.

A ticket names a bucket instance: each bucket has a generation, and waiter
ids restart for a new one. Removing a host's final registration drops the
bucket and wakes every waiter, and a waiter whose generation or ticket no
longer matches completes unmetered. Matching by host name alone would strand
a woken waiter when another account reregistered the host before it resumed,
which is ordinary detach and reopen churn. The cancellation guard is
generation-scoped so it never evicts a recycled ticket of the replacement.
Debits carry the generation from `acquire_generation`; guard-drop and
acknowledged-response refunds require it, so detach and reopen cannot credit
the replacement bucket.

Other rules:

- **Cost**: `RequestBuilder::cost`, else the bucket's `cost_default` for the
  same resolved scope, else 1.
- **Cost above burst**: `Error::CostExceedsBurst` rather than hanging, since
  the bucket can never fill that high.
- **Unregistered hosts**: unmetered.
- **Invalid registration**: a non-finite, zero or negative
  `quota_per_second`, `burst == 0` or `burst < cost_default` on a new host
  warns and returns `false`. `Net` records only successful registrations in
  the attachment's host set, so a rejected account cannot unregister another
  account's bucket.
- **Duplicate registration**: the first registration of a key wins; a later
  different one warns and joins the existing bucket. Each `register`
  increments the attach count, invalid duplicates included, so teardown stays
  symmetric.

## Concurrency limit

`ConcurrencyLimit` bounds admitted demand where the governor meters rate. Its
cloneable handle chooses the scope: one account, several, or chosen
requests. `AccountSpec::concurrency_limit` adds a weight-1 claim to every
request; `RequestBuilder::concurrency_limit` adds another, and
`concurrency_claim(limit, weight)` adds weighted demand. Claims on one limit
are summed with checked arithmetic (overflow is `InvalidRequest`); zero
demand is debug-asserted and raised to one. Distinct limits are taken in
process-unique identity order to avoid lock cycles, and cancellation or
deadline expiry drops all claims taken so far.

Each limit has one mutex over capacity, admitted demand and a waiter queue in
work-class order. Only the head is considered, so cheap followers wait
behind an expensive head. A head fits within the capacity available to it,
or runs alone when admitted demand is zero. At a limit of two or more,
non-Interactive heads see one unit less (the Interactive reserve), so a
non-Interactive claim wider than `limit - 1` runs only on an idle limit.
Admitted demand exceeds capacity only for one exclusive oversized claim
(recorded at full demand) or while work drains after a shrink. Growing and
releasing pump the queue; shrinking revokes nothing. A zero capacity is
raised to one with a warning.

Admission follows queue order, but granted waiters may resume in any order,
and a granted future neither polled nor dropped reserves capacity.
Cancelling a queued future removes it; cancelling an unpolled grant releases
its demand. Wakers are collected under the mutex and woken after unlocking.
`send` releases on return; `send_streaming` and `download_stream` keep the
guards in the body stream until it ends, fails or drops, so holding a stream
open while awaiting more work on the same limit can deadlock.

`AccountNet::shared_concurrency_limit(key, limit)` uses a registry on the
owning `Net`, never process-global. Entries are weak: a live key returns the
same handle, and after every handle and claim drops the key gets a fresh
identity. A lookup asking a different capacity keeps the existing one and
warns; resize with `set_limit`. JMAP gates its API POSTs by
`maxConcurrentRequests` with one per-request weight-1 claim and no account
claim; uploads and downloads are scoped separately per RFC 8620.

## Request priority

A backfill must not starve the message a user opens, and both are requests
on one account, so every request has a `bifrost_types::WorkClass`
(`Interactive`, `Live`, `Backfill`). Its standing is the class applied to the
account priority (`WorkClass::priority`, the rule the sync lanes use),
resolved when the request enters admission and kept across retries and
hops. The class is `RequestBuilder::work_class` if set, else the class
installed around the first poll, else `Interactive`. `WorkClass::scope`
installs it per poll, so it reaches inline provider requests but not a
`tokio::spawn`; provider push maintenance scopes itself `Live`. The engine
runs its calls through `ClassedAccount`: `Live`, `Backfill` for a walk
admitted as backfill, `Interactive` in a passthrough door. `AccountNet::priority` starts at
`Normal`.

Both queues order by net-core's `precedence` module, which IMAP's session
pool also uses:

- Interactive waiters go ahead of all others, FIFO among themselves.
- Non-Interactive waiters order by rank, FIFO within a rank; a better-ranked
  later arrival passes a waiter at most `MAX_OVERTAKES` (8) times, after
  which the waiter is a barrier, bounding how long live traffic holds
  backfill out.
- The governor has no token reserve: an Interactive head waits for its own
  cost to refill.

Guaranteed: queued Interactive waiters precede queued non-Interactive ones at
each limit and bucket, and at a stable limit of two or more, non-Interactive
grants leave one unit for Interactive work, except while a full-width
non-Interactive grant is outstanding. Not covered: an earlier weighted
Interactive head can hold a later single-unit one; capacity granted before a
shrink is not reclaimed; a claim holds its unit through rate admission and
its whole body; credential refresh is single-flight outside the queues, so
an open can wait on a refresh a backfill started (it needs that token anyway,
and holds no claim); IMAP mail does not admit through net
([imap/account.md](../imap/account.md#work-class-priority)).

## Registry identities

`HoldKey`, `LimitKey` and `QuotaScope` name hold, concurrency and rate
bucket identities, with typed ordering. `QuotaScope::HostOnly` is the
host-wide bucket; an empty quota string normalizes to it, and `as_str` is the
only string access. `namespaced(namespace, components)` encodes component
byte lengths, so delimiters cannot collide. Google and Graph mint
provider-specific keys; holds keep the provider throttle-budget identity for
error attribution.

The registries have different lifetimes: registration tokens own host
references and meter counts ([account.md](account.md#registration-and-release)),
holds last until expiry, claims own permits, and bandwidth grants can outlive
a retag. Detach erases none of the last three.

## Bandwidth meter

`Net::meter()` returns its `Arc<BandwidthMeter>`. Pass it to
`SyncEngineBuilder::with_bandwidth_meter`,
`ImapAccountFactory::with_bandwidth_meter` and `MeterSinkHandle::from_meter`
to observe HTTP and socket traffic together. Counters and admission grants
have independent lifetimes, and the bandwidth registry is shared separately.
Each account has an `AccountCounters` wrapping a ten one-second-bucket
window; `AccountMeter::observed_bps()` is total bytes over the trailing ten
seconds. Meter registrations are counted per id, so one detach cannot remove
a concurrent reopen's entry.

Outbound metering records `body.len()` when each attempt is handed to
reqwest, headers excluded. It estimates attempted payload: reqwest does not
expose when a body is written, so an `Unsent` connect failure can count bytes
that never left, while counting after dispatch would miss partial writes.
Inbound metering is per chunk on every body the transport reads: successes,
terminal errors, retry drains, 401 recovery and followed redirects.

Two returns drop a body unread, so its bytes appear in no counter:
`ResponseTooLarge`, whose purpose is to stop reading, and `RangeNotHonored`,
whose body is usually the full resource the caller declined. Both are
terminal errors whose bytes the caller never receives, and the meter is a
payload-sizing tool, so this is not a gap.

Token-endpoint traffic from `OAuthRefresher` is neither metered nor capped.
`TokenSource` is shared by HTTP, IMAP and SMTP and owns arbitrary provider
exchange machinery; counting it would mean replacing that abstraction with
an HTTP-specific request model. Target API traffic is fully metered and
capped.

Request-local counts are separate from the account meter, so concurrent
requests cannot contaminate each other. One `RequestByteCounter` is created
before the retry and redirect loop, so drains, 401 recovery, redirects,
retries and the final body all count. A buffered `Response::bytes_in` and
`bytes_out` are final; a `StreamingResponse` counter is only as complete as
the caller's draining. `RequestBuilder::count_bytes_into` installs a
caller-owned counter readable after an `Err`, and every protocol wire funnel
records from it, since those callers turn failures into per-item results and
still emit a batch.

Above this, each protocol crate keeps a batch-scoped accumulator (`ByteTally`
in Google, Graph and JMAP; `DavByteTally` in dav-core), because one engine
batch covers several requests. Each emitted batch takes and clears it, so
batches partition traffic. A delta across the account meter would attribute
concurrent scopes' traffic to the batch. DAV installs its tally on a cloned
`DavDispatch` per stream and records before decoding, so it counts fetched
body octets, not decoded XML, and excludes headers and framing.

`MeterSink` lets IMAP and SMTP feed `record_bytes_in` and `record_bytes_out`
into the same meter. `MeterSinkHandle` owns the `AccountId` for a raw-socket
transport; `from_meter` wraps a `BandwidthMeter`, and `new` takes any
`Arc<dyn MeterSink>`. The meter and every sink are lookup-only: recording
against an unknown or detached account is a no-op that never reregisters it.

## Bandwidth cap

`BandwidthBudget` is a cloneable handle with one cap and two independent
fixed-slot GCRA schedules, inbound and outbound. `None` is unlimited;
`Some(0)` becomes `Some(1)` with a warning. Each reservation is bounded by
the requested length, one second of the cap and `MAX_OFFER` (256 KiB);
unlimited offers are also bounded by `MAX_OFFER` and tracked until finished
or dropped. Account setters take `Option<bifrost_types::BandwidthCap>`, whose
finite caps are positive, so zero cannot enter through
`AccountNet::set_bandwidth_cap`.

This is a payload cap at the plaintext layer: HTTP bodies and stream bytes
above TLS. TLS, HTTP headers and bytes buffered below the adapter are
outside it. It smooths rather than guarantees a wire rate. Per direction,
over any window of T seconds with a constant finite cap c:

```text
bytes <= c * (T + 1) + A
```

A is every unspent allowance outstanding at the window start: queued, ready
or offered reservations, including earlier-cap grants at their issued size
and outstanding unlimited offers. There is no bound across unlimited
intervals. Each sequential adapter operation holds at most one admission;
stream adapters that reserve before a pending read pre-spend that slot,
which can waste capacity but never blocks siblings. HTTP reserves only once
it has a hyper chunk.

A finite reservation advances the theoretical arrival time by its issued
bytes over the cap, rounded up to a nanosecond, and is ready within one
second of now. An issued slot never moves. Dropping before offer, or a short
successful I/O, pulls the tail back only when that reservation is still the
tail in the current epoch; a non-tail cancellation or a dropped offered I/O
refunds nothing. A finite cap change prices only later reservations. Lifting
to unlimited clears the schedules and advances the epoch, as does imposing a
cap. Waiters select on their ready time and a watch of (cap, epoch), discard
stale reservations and reread the policy; installation and epoch validation
share one mutex. Setting an unchanged cap is a no-op. Times use the Tokio
clock.

`blocking_admit` is the same admission for blocking `std::io` adapters,
without a runtime. The waiter parks on a condvar over the schedule mutex,
which every policy change notifies; each wake rereads the epoch, discards a
stale reservation and reserves again, so a cap lift wakes it at once. Async
code never calls it, and paused Tokio time does not drive it.

An engine attachment scopes its cap setters with a `BandwidthCapOwner`.
Owned writes are ordered with revocation under the owner's lock, so detach
revokes the old owner's writes before the id can attach again, even if a
provider setter has not reached the budget yet.

`BandwidthRegistry` is an injected `AccountId`-to-`Weak` map with one lock
for lookup and insert; final budget teardown removes its entry only if the
pointer still matches. `Net::with_bandwidth_registry` injects it,
`Net::bandwidth_registry` exposes it, and `Net::new` creates a private one.
`BandwidthRegistry::shared()` is the process registry the shared TLS Nets
use, so a socket factory defaulting to it shares budgets with the default
HTTP transport. Wire one registry into every Net, the engine and the IMAP
factory: matching ids in different registries do not coordinate.

## Stream adapters

`MeteredStream<S>` wraps an `AsyncRead + AsyncWrite + Unpin` stream with a
budget. Each lane keeps at most one admission future or offered reservation
across `Pending`. Inner I/O gets at most the grant; success finishes with the
actual count, zero at EOF included, and a short success refunds only the
tail. Errors and dropping an offered operation keep the charge. Flush and
shutdown pass through, and uncapped admission returns at once.

The boundary is above `S`, so wrapping TLS meters plaintext, framing above
the wrapper included; the JMAP WebSocket adapter therefore counts frame
headers and the upgrade exchange. Its optional `with_meter_sink`
(`AccountMeter::sink_handle`) observes successful completions only. It
installs no peer timeout; admission precedes inner I/O, so a timer inside
`S` starts after admission, while a caller's timeout around the adapter
includes it. ManageSieve wraps `PeerReadTimeout` inside `MeteredStream` to
exclude admission from its peer allowance; it and the JMAP WebSocket install
the account sink.

IMAP and SMTP keep private `WireMetering` adapters
(`crates/imap/src/connection/wire.rs`,
`crates/smtp/src/transport/smtp/client/metering.rs`) on the same
`BandwidthBudget` and `Reservation` contract, reporting through
`MeterSinkHandle`. `MeteredStream` would be wrong for them:

- IMAP admits at `WireReader`, above TLS and COMPRESS. At the COMPRESS
  switch a read can hold a plaintext tagged OK followed by compressed bytes;
  IMAP finishes and counts only the plaintext prefix and charges the suffix
  after inflation, where `MeteredStream` would count the whole read and then
  charge the inflated bytes again. Its connection-local inbound counter
  survives upgrades and supplies `DriverTask::bytes_in` for batch deltas.
- SMTP and LMTP share one adapter between the blocking and Tokio
  transports. The blocking side delegates to `blocking_admit`; the Tokio
  stream exposes admission separately so reply peer time and write timers
  exclude it while setup deadlines include it, and it keeps an offered grant
  and the native-tls write length across `Pending` and cap changes.

Replacing them must keep those parser, upgrade, counter, deadline, TLS retry
and blocking boundaries; deduplicating wrapper code is not the goal.

# Requests, deadlines and retries

How one logical request runs through `RequestBuilder`: construction, the
exchange walk, statuses selected as data, response observers, deadlines and
body ceilings, the retry decision, replay policy, and the multi-request
transfers built on top (range reads, page walks, resumable uploads). Who
owns which wait is in [net.md "Who owns a retry"](../net.md#who-owns-a-retry);
holds, claims and rate debits are in [admission.md](admission.md); the error
values and the attempt ledger are in [errors.md](errors.md).

## Building a request

A request is built fluently from an `AccountNet` and sent once:

```rust
let response = account.post(url)
    .header("X-Custom", "value")
    .json(&body)
    .cost(5)                       // rate-limit quota debit
    .retry(RetryPolicy::default())
    .timeout(Duration::from_secs(30))
    .send()
    .await?;
```

`AccountNet` has `get`, `post`, `put`, `patch`, `delete` and
`request(http::Method, url)` for extension methods such as WebDAV's
`PROPFIND`, `REPORT` and `MKCALENDAR`. All route into one `RequestBuilder`,
which consumes `self` on every setter and never exposes reqwest. Setters of
note beyond the example:

- **`body(Bytes)`**: raw payloads where `json()` is the wrong encoding
- **`replay(ReplayPolicy)`**: the request's replay declaration (see
  [Replay safety](#replay-safety)); `idempotent(bool)` is the same setter
  with `true` as `Idempotent` and `false` as `Never`
- **`without_bearer_auth()`**: pre-authenticated URLs and Basic auth (Gmail
  upload URLs, JMAP Basic), which still use the shared retry, rate and
  metering pipeline; caller headers pass through unchanged
- **`dispatch_guard`**: a provider check run after capacity and credentials
  are ready for each wire attempt, retries and redirects included; a refusal
  ends the exchange as cancelled and keeps earlier attempt evidence

URL text is parsed at construction; a malformed URL is a deferred
`InvalidRequest` raised before admission or credential lookup. `request` also
accepts an owned `reqwest::Url`, and hops carry parsed URLs through admission,
quota resolution and wire construction without reparsing. `json`,
`header` and builder-policy failures are deferred the same way so setters
stay chainable; the first deferred error wins and both send paths return it
before admission.

`send` buffers the body; `send_streaming` hands it up as a `ByteStream`. Both
share `send_streaming_inner`, and each retry is a fresh wire request: rate
debit, outbound metering, body send, inbound metering. `Response` and
`StreamingResponse` are `#[non_exhaustive]` with `status()` and `headers()`;
`StreamingResponse.body` is metered and capped like every body
([admission.md](admission.md#bandwidth-meter)).

## Exchange core

Internally `exchange::Hop` owns the changing method, URL, payload, credential
flags, replay declaration and resolved rate key. Its follow operation applies
method and body rewriting, header admission, credential stripping and quota
re-resolution together. The walker owns separate budget types for retries,
the one 401 recovery, redirect hops and the overall deadline, so no budget
can be reset or borrowed from another, plus one attempt ledger
([errors.md](errors.md#attempt-ledger-and-refusal)). Every pass-through uses
one response constructor; metering, deadlines and concurrency claims stay
attached until the body completes or drops.

## Statuses as data

`RequestBuilder::statuses_as_data(statuses)` replaces the request's
selection. A selected status returns at once through the normal response-body
path, before diagnostic draining, error observation, 401 refresh, status
retries or redirect following, including an explicitly selected 401 or 3xx.
The one exception is a 407 from this Net's forward proxy to a plain-http
request: it is the proxy refusing its credentials, never data
([routing.md](routing.md#proxy-authentication-refusals)). Unselected statuses
keep the transport policy.

Enterprise consumers need complete precondition and fallback responses
without pretending a response was a transport failure, so selected bodies use
the buffered ceiling, inactivity timeout, bandwidth admission and absolute
deadline rather than the diagnostic cap. Streaming leaves body ownership with
the caller. DAV selects client refusals other than 401, 408 and 429, plus
501, so its preconditions and MOVE or filter fallback get complete bodies
while net keeps auth recovery and transient retries.

`Response::evidence()` exposes the ordered exchange ledger and diagnostics,
including the terminal status; `StreamingResponse::ledger` exposes the same,
and its body keeps diagnostic history for a later failure. Credential-URL
history is redacted before exposure, and selecting a status does not erase an
earlier possible commit. A provider that rejects a buffered response calls
`Response::into_status_error()`, which keeps the ledger and caps the body,
then translates it with its `HttpErrorPolicy`
([errors.md](errors.md#account-error-projection)). An ambiguous 5xx on a
non-replayable write still requires reconciliation; a direct 412 stays a
state conflict. Consumers reading statuses as data inspect `terminal()` while
classifying the complete error.

## Response observers

Two callbacks see error responses before net decides what to do with them:

- **`observe_error_status(callback)`**: fires at header receipt with status,
  headers and the receipt-anchored `Retry-After`, and an empty body. A caller
  publishing a hold from a 429 uses it so a sibling cannot dispatch while a
  slow 429 body is still arriving.
- **`observe_errors(callback)`**: fires for responses of status 400 or above
  that remain transport errors, before auth recovery or retry, with a
  `FinalResponse` holding the capped diagnostic prefix and any truncation or
  read-failure marker. The same read supplies the error evidence, so the body
  is not drained twice. A provider observer can record a hold before net
  retries; a response not classifiable from the prefix supplies none.

Selected statuses as data bypass both. Successes and 3xx are never observed,
so redirect and pass-through streaming stay unchanged.

When the total deadline expires during the diagnostic drain, the observer
still runs with the buffered prefix and a timeout marker, and the terminal
error depends on the status:

| Status | Terminal result | Why |
|---|---|---|
| 429 | `RateLimited` with prefix and hint, no retry | the throttled attempt is a refusal, subject to an earlier commit |
| 5xx with valid `Retry-After` | status, hint and marked prefix kept | the caller can honor the server's timing; replay safety stays with the ledger |
| 401, 403 | status, headers, marked prefix; no refresh | users still get the sign-in or permission guidance |
| unselected 409, 412 | status, headers, marked prefix; no retry | users get the conflict and can refresh stale state |
| anything else | acknowledged timeout with attempt evidence | |

An inactivity timeout during the drain marks the prefix and leaves the
status and hint to the normal retry decision.

`bifrost_net::error::cap_status_body(Bytes)` is public for protocol crates
keeping an excerpt outside the net error path. It keeps bodies up to
`STATUS_BODY_CAP` (4 KB) and appends the truncation marker beyond. Pass the
uncapped bytes so an earlier local truncation does not hide the overflow; it
does not drain a stream or detect read failures.

## Timeouts and deadlines

`NetConfig::connect_timeout` (10s) bounds DNS, TCP and TLS setup on the shared
client; reqwest owns that timer, so expiry is `Unsent` and a POST can be
replayed. Per account, `AccountSpec::response_headers_timeout`
(`ResponseHeadersTimeout::{Unbounded, Bounded}`, 10s) is the only
response-header bound, and `read_timeout` (30s) bounds inactivity between
body chunks.

There are two total bounds, named apart because their clocks start at
different moments:

- **End-to-end deadline**: `RequestBuilder::timeout` or `deadline`, running
  from the call and bounding the wait for a concurrency claim too.
- **Execution budget**: `AccountSpec::execution_timeout`, for buffered
  `send` only, running from the call but paused during every claim wait.
  Queueing behind healthy siblings is not a slow server; counting it turned a
  busy backfill into local `Timeout { Unsent }` errors that a mutation
  campaign spent its retries on without reaching the wire.

The earlier expiry wins. Streamed responses (`send_streaming`,
`download_stream`) never take the execution budget.
`without_execution_budget()` exempts one buffered payload door while keeping
an end-to-end timeout; `without_timeout()` clears both and keeps the
inactivity bounds (JMAP's EventSource uses it). With neither set, net invents
no total deadline, which keeps a slow but progressing response distinct from
a stalled one. JMAP, DAV, Google and Graph set an execution budget; Google
and Graph exempt their payload doors (see the
[Google execution budget](../google/account.md#execution-budget) and the
[Graph execution budget](../graph/account.md#execution-budget)).

`RequestDeadline::from_timeout(Some(duration))` starts an absolute deadline;
pass the same value to `RequestBuilder::deadline` across several protocol
legs. `None` is unbounded, and a later timeout or deadline setter replaces
an earlier one. `RequestDeadline` owns all its arithmetic, so no call site
reads the instant and per-attempt time cannot be confused with the overall
bound. The deadline is computed once before the redirect walk; the
execution budget's end moves later by each claim wait. Each attempt gets only
the time remaining, and rate admission, token lookup or refresh, header
waits and retry sleeps are bounded by the earlier of the two, claim waits by
the deadline alone. Redirects reset per-hop retry and 401 budgets, never the
deadline.

Expiry maps by phase:

| Phase | Error | Replay |
|---|---|---|
| before the replacement attempt dispatches | `Timeout { Unsent }` | safe for any method |
| awaiting headers | `Timeout { InFlight }` | non-replayable requests reconcile |
| body, after headers | `Timeout { Acknowledged }`, as `Protocol(PartialResponse)` | non-replayable possible commit narrows to reconcile |

A body cut short must reach the caller as an error, never a clean end of
stream, or `send()` would return a prefix as the whole payload.

## Body delivery and ceilings

Every response body goes through one delivery adapter: buffered and
streaming successes, downloads, status diagnostics, redirect drains and
pre-retry discards. It holds the current hyper chunk, meters it, admits
bounded slices against the account's inbound bandwidth budget, and checks the
deadline before each slice is delivered, including after a suspended
consumer resumes. Inactivity is timed only while awaiting hyper, so a
bandwidth wait cannot look like a stalled peer.

Unselected error statuses drain through
`read_capped_response_body(response, account, deadline)`, never
`reqwest::Response::bytes()`: a server that stalls mid-body after 4xx headers
would otherwise block forever on a door without a total deadline, and
`bytes()` buffers everything before any cap. The drain stops after
`STATUS_BODY_CAP` plus one byte; the rest of that hyper chunk was fetched and
metered but not admitted. Diagnostic evidence marks the cap, an inactivity or
overall timeout, and a connection failure distinctly.

`AccountSpec::max_buffered_response` (64 MiB default) caps what `send`
accumulates, failing with `Error::ResponseTooLarge` before the allocation
that would exceed it. Every JSON call in Google, Graph and JMAP buffers, so
without it an outage page, misrouted blob URL or hostile response could
exhaust memory. `None` disables it. `send_streaming` has no buffered ceiling;
the caller owns backpressure. The DAV dispatcher converts
`ResponseTooLarge` into `Protocol(PartialResponse)`.

Each attempt and body-preserving redirect gets a fresh `UploadBody` whose
exact size hint keeps `Content-Length` framing. It reserves bandwidth before
yielding each bounded slice: cancellation before a yield refunds only a
current tail, and a yielded slice stays charged, because this is admission,
not transmission evidence. Retries pay again. The response-header timer
excludes request-body admission waits while the absolute deadline runs on;
admission pauses only unspent header time.

## Retry decision

The retry loop treats each outcome by its kind:

| Outcome | Action |
|---|---|
| 2xx | return |
| 3xx | redirect walk ([routing.md](routing.md#redirect-classification)); reqwest never follows |
| 4xx not in `policy.statuses`, not 401 | terminal `Error::Status` |
| 401 | force one refresh ([auth.md](auth.md#target-401-recovery)), separate from `max_attempts`; a second 401 is `AuthLost` |
| 5xx or in `policy.statuses` | retry candidate, gated by replay policy |
| 429 | retry candidate when in `policy.statuses`; keeps its rate debit |
| network, timeout, decode | retry if `policy.network_errors`, attempts remain, and the failure is replayable |
| attempts spent or replay forbids | `RetryBudgetExhausted`, or `RateLimited` for a 429 |

`policy.statuses` adds to the unconditional 5xx set. A surfacing 3xx means
redirects were disabled, the status passed through, or the hop limit
errored; conditional-request callers read its headers.

The effective wait is the server's `Retry-After`
([errors.md](errors.md#retry-after-hints)), never less than local backoff:
exponential with proportional jitter (half the base plus up to one base),
capped at `policy.max_backoff` (5s), so `Retry-After: 0` or an elapsed hint
does not retry hot. Jitter comes from `Uuid::new_v4`, not the clock, so a
clock jump cannot change the wait.

Net sleeps only short waits. A wait above `policy.max_absorbed_wait` (5s),
or one ending past the deadline, is not slept: the failure returns at once
with the server's uncapped hint, `RateLimited` for a 429, else
`RetryBudgetExhausted` with `RetryStopReason::ServerWait`. The same holds
when a timer wakes past the deadline. Net never clamps a long hint and
retries early. If the deadline expires during backoff after a 429, the
drained 429 is the terminal `RateLimited` and no retry dispatches.

Rate debits follow the outcome: a 429 keeps its debit, so a throttled request
cannot return quota to siblings; other retried statuses refund; a
policy-stopped attempt neither waits nor refunds. Each debit is held by an
armed guard that refunds if the future drops before the server answers
([admission.md](admission.md#rate-limit-governor)).

## Replay safety

Every provider request declares `ReplayPolicy` at its call site:

- **`Idempotent`**: reads, including POST reads; absolute writes by stable id
  whose replay preserves state and answer; protocol-defined resumable
  uploads
- **`IdempotentUnlessConditional`**: absolute writes with optional header
  guards; DELETEs whose call site absorbs 404 or 410 as the end state
- **`Never`**: creates, sends, moves, actions, unabsorbed DELETEs,
  body-level guards (`ifInState`, People etags, Graph batch subrequest
  guards), calendar writes and RSVPs that can send scheduling messages, and
  anything with undocumented safety

Undeclared safe methods default to `Idempotent`, PUT and DELETE to
`IdempotentUnlessConditional`, others to `Never`. `request_is_replayable` is
the resolver net and DAV share. A precondition is an `If-Match`,
`If-None-Match`, `If-Unmodified-Since`, WebDAV `If` or `If-Schedule-Tag-Match`
header. `If-Modified-Since` and `If-Range` are excluded because their methods
are safe, and `Overwrite: F` because MOVE and COPY already default to
`Never`. Safe methods stay replayable under `IdempotentUnlessConditional`,
and explicit `Idempotent` wins over guards. A method-rewriting redirect clears
the declaration so the new GET gets its method default; earlier commit
evidence stays.

Transport retries need `Unsent` evidence or a replayable request; past
`Unsent` an unreplayable request's side effect may already exist. A remote
HTTP/2 `REFUSED_STREAM` guarantees the stream was not processed (RFC 9113
section 8.7), so `send_error_to_error` classifies it `Network { Unsent }`;
other non-connect, non-timeout failures are `Network { InFlight }`. The loop
rebuilds the upload body each attempt because reqwest cannot clone it.

Status retries on an unreplayable request are allowed only for the proven
refusals ([errors.md](errors.md#attempt-ledger-and-refusal)); a generic 5xx
acknowledges a response without proving refusal and can follow a committed
write. The response is still drained and observed before that gate, keeping
diagnostics, holds and `Retry-After`. An unreplayable terminal transport
failure past `Unsent`, or an ambiguous retryable status, is wrapped in
`AttemptHistory` with a `MayHaveCommitted` verdict even with no earlier
attempts, and translation narrows it to reconcile.

The accepted cost is a read-back after the first ambiguous status on a
`Never` request, even with attempts left. Narrowed absolute writes get
check-target read-back; creates, sends, moves and destroys keep their
protected lane. A body-level conflict cannot follow automatic replay of a
`Never` write: [503, 200 conflict] stops at 503 and reconciles, while a
genuine first-response conflict stays a conflict.

## Range fetches

`download_stream` fetches a byte range as a stream. A requested range must be
answered `206 Partial Content` with a matching `Content-Range`; a `200 OK`
returns `Error::RangeNotHonored`, rejected before any byte is yielded so the
caller never assembles a misaligned blob. A bare request accepts `200 OK`.
Validation reads the original `ByteRange`, not the generated header.

| Request | Accepted `Content-Range` |
|---|---|
| closed, within the resource | exactly the requested window |
| closed, past the resource end | a window ending exactly at the known tail; a shorter one is `ContentRangeMismatch` |
| open-ended, `bytes N-M/T` | `M == T - 1`; accepting a shorter end would admit truncated bodies |
| open-ended, `bytes N-M/*` | any `M >= N`, unverifiable without a total |

`ByteRange { length: Some(0) }` returns an empty stream without touching the
network or meter, and the encoder rejects it as `RangeNotHonored { kind:
LocalInvalid }` for hand-rolled callers. A `start + length` overflow is
rejected the same way rather than emitting `bytes=N-u64::MAX`.
`download_stream` takes no concurrency claim.
`AccountNet::download_stream_gated(url, range, DownloadGate)` adds a hold gate
(optionally absorbing short holds) and the header-time observer.

## Page walks and resumable uploads

`pagination::check_next` is the pure admission policy for Graph's `PageWalk`
and Google's history, inventory, address-book and calendar-list walks. It
takes the caller's seen set, completed-page count, budget and optional
continuation. A missing continuation completes. A repeat wins over budget
exhaustion, because a proven provider cycle is a stronger diagnosis than a
local size limit that an honestly large collection can also reach. The
caller translates the refusal and keeps its stream state and ordering.

`resumable::UploadDriver` centralizes bounded chunk windows, attempt
admission, `Content-Range` encoding and final-window detection.
`ChunkWindow::resume_with` takes a provider decoder and error translator;
`admit_resume` serves parsers with a separately tested offset boundary. Its
rules:

- a completion response is refused until the submitted window reaches the
  total, so a premature success cannot truncate a file
- offsets cannot regress, skip unsent bytes, stall, or acknowledge the whole
  file without a completion response
- no progress is `NoProgress::LocalLimit` for Drive's legal resend and
  `NoProgress::ContractViolation` for OneDrive's advancing-offset promise
- Drive caps attempts at the expected chunk count plus eight; OneDrive keeps
  strict progress and its own absolute deadline

`is_redirect` tells a resume status without `Location` from a redirect;
dispatch must still disable redirects. Providers own I/O, shutdown,
deadlines and durable effect records, and a window's final flag stays
readable there when an in-flight future drops.

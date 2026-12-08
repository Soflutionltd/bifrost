# Credentials and token refresh

The credential vocabulary every protocol shares, the `TokenSource` contract,
the OAuth single-flight refresher with its fallback and backoff, the
coordinated and static sources, non-blocking snapshots, and how a target 401
is recovered. Per-hop credential selection is in
[routing.md](routing.md#hop-policy).

## Credentials and stream TLS vocabulary

`credentials::Credentials` holds a password plus username, or an OAuth
identity plus a live `TokenSource`; SMTP, IMAP and submission alias it.
`HttpCredentials` is `Credentials<()>`, HTTP Basic or identity-free bearer
input, shared by both DAV clients and the DAV dispatcher; the default
`Credentials<String>` keeps a SASL identity. `Debug` never formats token
sources. Every password is a `bifrost_sasl::Secret`, which zeroizes and
redacts even when formatted alone, and constructors can move existing
zeroizing allocations without a plain `String`.

Net-core depends on SASL for secret storage; SASL has no net dependency, so
token sources live above SASL and pull no transport into it. DAV coordinates
its source on attachment, while stream protocols look up per connect and
translate token errors themselves.

`credentials::TlsMode` is `Implicit`, `StartTls` or `None`. Its
`port_for(TlsService)` is the single default-port table: IMAP 993 or 143,
SMTP relay 25, submission 587, LMTP 24, ManageSieve 4190. A configured port
always wins. It does not replace SMTP's connector parameters or
opportunistic upgrade policy.

`AccessToken` wraps `Zeroizing<String>`; its `Debug` shows only length and
expiry. `AccessToken::from_zeroizing` moves an existing zeroizing allocation
in without a plain copy.

## OAuth single-flight

`OAuthRefresher` runs `Empty` to `Refreshing` to `Fresh`. The first `token()`
from `Empty` drives the refresh; concurrent callers register a oneshot in
`Refreshing.waiters` and wait. Success stores `Fresh { token, refreshed_at }`.
Failure fans an `Arc<Error>` to every waiter, since `Error` is not `Clone`.
The driver is spawned apart from the requesting task, so cancelling the
request that started it neither poisons the state nor strands waiters.

`Error::RefreshFailed { retry_after, source: Arc<Error> }` keeps transient
failures distinct: `Network` and `Timeout` survive as themselves, and a token
endpoint 401 or 403 maps to `AuthLost`. A 429 or 503 from the issuer stores
the receipt-anchored hint ([errors.md](errors.md#retry-after-hints)); only
actual waits cap it. A driver that drops its sender unanswered (cancelled,
panicked, runtime shutting down) gives waiters `RefreshFailed` with
`Error::Cancelled`, which maps to `Retry(AfterAuthRefresh)`. As `AuthLost` it
would tell the engine a shutdown race means the user must reauthorize.
Token-source failures from `current()` pass through the request loop
unchanged.

Each issuer refresh runs in its own root span
([observability.md](observability.md#request-telemetry)), since it serves
every waiter.

## Freshness

A token is refreshed proactively:

- **With an issuer `expires_at`**: 60s before expiry.
- **Without one** (opaque): once older than `max_age`, default
  `DEFAULT_TOKEN_MAX_AGE` (55 min, a 5 min margin under the usual 60 min
  issuer lifetime). `AccountSpec::token_max_age` sets it and
  `attach_account` applies it with `OAuthRefresher::with_max_age`. Treating
  opaque tokens as fresh until a 401 would cost every expiry a failed
  request.

Every instant the refresher compares is on the Tokio clock: `refreshed_at`,
`refresh_not_before` and `Backoff::retry_at` are `tokio::time::Instant`, and
the expiry is lifted with `Instant::from_std` at comparison (`token_expiry`).
`AccessToken::expires_at` stays a `std::time::Instant` so callers mint tokens
from any clock; the two share a timeline. On the Tokio clock, paused-time
tests can drive the proactive and max-age windows as well as the backoff.

When a proactive refresh displaces a cached token with a known expiry,
`Refreshing` keeps it as a fallback. A transient failure restores and
returns it while still valid, and defers the next proactive attempt by 30s so
an issuer outage does not cost one refresh call per request; expiry
overrides the delay. Terminal authentication failures never use the
fallback.

## Backoff

A failure with no usable fallback enters error backoff: calls in the quiet
interval return the shared typed failure without contacting the issuer, one
caller drives the next attempt at the boundary, and success resets the
escalation. It bounds the issuer call rate, not the failures: every request
in the interval still fails, locally.

| Failure | Interval | Why |
|---|---|---|
| transient | 1s, doubling per consecutive failure to 60s | a blip costs at most 1s; a long outage settles at one call per minute per account |
| issuer 401 or 403, or `AuthLost` from the source | 60s at once | re-asking cannot help, and hammering a refusing IdP gets the account blocked |
| proxy refusal | 60s, for both the fallback deferral and the backoff | the proxy will refuse again |

Forced refreshes obey the error backoff; the state decides, not the caller.
They skip the proactive deferral after a fallback restore, because a target
401 is new evidence the kept token is dead: it starts one issuer call, and a
failure enters the backoff. A call that would cross a proxy that already
refused the credential fails locally at the latch
([routing.md](routing.md#the-proxy-latch)).
`OAuthRefresher::clear_proxy_rejection` clears a cached proxy refusal while
keeping a usable fallback, unrelated failures and in-flight coordination.

## Target 401 recovery

A 401 from the target forces one refresh, on a budget separate from
`max_attempts`. The request passes the token it used back to the refresher,
and a forced refresh starts only if that token is still cached. If another
request already replaced it, the newer token is returned without an issuer
call while usable (unexpired, or younger than `max_age` if opaque), including
when it is the fallback of a flight in progress. A second 401 is `AuthLost`
with `Acknowledged` state and the 401 as final response.

A target 401 for the token a flight would fall back to removes that fallback
for the whole flight, whether the 401 caller started or joined it. A failing
issuer call then reports its failure instead of handing everyone the token
the origin just rejected, which the 401 request would spend on its single
retry and report as `AuthLost`: a reauthorization prompt for an issuer
outage or a proxy refusal. A bare forced refresh with no rejected token is no
evidence against the cached one: ordinary callers keep the fallback, but the
forcing caller gets the failure.

A 401 with a Bearer `insufficient_claims` challenge (`claims::claims_challenge`)
still takes the one forced refresh: it is the only way a raw source's
refused token leaves the cache, and the consumer's `refresh()` may already
return a token that satisfies the claims. The challenge is remembered for
the hop and reset with the auth budget on a redirect, so one resource's
challenge never applies to another's refusal. If the retry is refused
without its own challenge, or the refresh fails with `AuthLost`, the
`AuthLost` keeps the remembered challenge; a transient refresh failure stays
itself. The projection reads it into `AuthCause::ReauthorizationRequired {
challenge }` on every 401, and on a 403 only where
`StatusPolicy::claims_challenge_on_403` opts in (Graph), since elsewhere it
would promote a permission refusal to an account-wide sign-in.

`OAuthRefresher::install(token)` puts a token obtained outside the refresh
path, such as a sign-in that met a claims challenge, ahead of everything:
waiters get it, backoff clears, and an install generation fences the flight
already out so it publishes neither token nor backoff. A resource can refuse
an unexpired token, and only a target 401 evicts one, so a 403 or `$batch`
claims challenge would otherwise keep getting the refused token.

## Coordinated sources

`coordinate(Arc<dyn TokenSource>)` returns a `CoordinatedTokenSource` with
the default max age; `CoordinatedTokenSource::with_max_age` sets another.
`AccountNet` stores this admitted type; `AccountSpec` is the raw input.
`as_source()` lets other protocol legs share the exact cache through
trait-object APIs. DAV stores the same handle behind its credential-origin
gate and selects it through its hop policy, with account bearer injection
off.

`TokenSource::is_coordinating()` is false by default and true for
`OAuthRefresher` and `StaticTokenSource`, which `attach_account` keeps
unwrapped so several attachments share one cache. An `OAuthRefresher`'s own
max age wins over `AccountSpec::token_max_age`. Wrapping a
`StaticTokenSource` would hide later `set` updates behind a snapshot. Do not
nest refreshers by hand: the outer proactive refresh calls the inner forced
one and can cost an extra issuer exchange.

`AccountNet::bearer()` reads the same coordinator for non-HTTP wire paths.
JMAP keeps a coordinating source across reopens and shares it between HTTP
and WebSocket; its WebSocket setup has the JMAP timeout, a User-Agent, one
rejected-token-aware 401 retry, the Net's proxy and TLS trust, and refuses
redirects. Coordinating sources given to Graph and Google are kept by
attachment too.

`StaticTokenSource` is for callers that hand over minted tokens and rotate
them out of band. It is an `Arc<RwLock<AccessToken>>`: `set` replaces the
token, `token()` reads it, and `refresh()` equals `current()` because there
is no refresh material, so the next call sees a rotation.

## Token snapshots

`TokenSource::snapshot()` returns `Result<TokenSnapshot, Error>` without
refreshing, polling async work or waiting for a lock. The states are
`Usable(AccessToken)`, `RefreshRequired` and `Contended`; the default is
`RefreshRequired`, which assumes nothing about polling a source outside a
runtime. Blocking SMTP uses it. `OAuthRefresher` uses `try_lock` with its
normal freshness and deferral rules, and active backoff returns the typed
source error; empty, stale and refreshing states need async resolution.
`StaticTokenSource` uses `try_read` and needs async resolution for an expired
token. A snapshot never starts a refresh driver.

`TokenSnapshot::contention_account_error(protocol, operation)` maps only
`Contended` to transient authentication unavailability, without transport
cause or attempt evidence, so a busy cache retries rather than reauthorizes.
`token_source_account_error` is the one classifier for a failed lookup
through `current` or `snapshot`; IMAP, ManageSieve and SMTP stamp only
protocol and operation, and the caller's context adds the rest. It keeps an
issuer outage on retry and real credential loss on reauthorization.

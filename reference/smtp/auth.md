# SMTP authentication

This page covers SMTP AUTH: token resolution for OAuth credentials,
mechanism selection, the SASL exchanges, secret handling and how SASL
failures map to SMTP errors. The credential types are on
[transport.md "Credentials and TLS mode"](transport.md#credentials-and-tls-mode);
the shared SASL computation is in [sasl.md](../sasl.md).

## Token resolution

The OAuth token is read live from the shared token source at each connect,
so a token rotated on the source is presented on reconnect without
rebuilding the transport. Token resolution is one adapter effect per OAuth
exchange:

- **Async** reads it through `oauth2_token().await`, so a token source may
  lock, join an in-flight refresh or refresh over the network.
- **Blocking** reads it through `oauth2_token_blocking()`, which uses only
  the synchronous, non-refreshing `TokenSource::snapshot()` and creates or
  polls no async token future. Static sources and fresh refresher caches
  resolve without a runtime; an empty or stale refresher is left unchanged.

Blocking resolution has these failure shapes:

- **Cache-lock contention**: a typed transient refresh error the caller can
  retry. With `account-error` it is built by
  `TokenSnapshot::contention_account_error` as transient authentication
  recovery, without fabricating a network failure; without it, a retryable
  connection failure.
- **Refresh required**: refused with an instruction to use the async SMTP
  transport, as local `InvalidInput`. The safe trait default also requires
  async resolution, so a custom source must implement snapshot support to
  serve blocking SMTP.

How token-source failures are classified is on [errors.md "Token-source
failures"](errors.md#token-source-failures).

## Mechanisms and selection

`Mechanism` (`#[non_exhaustive]`) covers PLAIN, LOGIN, XOAUTH2, OAUTHBEARER,
SCRAM-SHA-1, SCRAM-SHA-256, SCRAM-SHA-1-PLUS and SCRAM-SHA-256-PLUS. SCRAM
computation comes from `bifrost-sasl`, which is the single authority for the
`-PLUS` suffix and token spelling; SMTP owns only the wire sequencing.

Authentication stores `MechanismChoice::{Default, Explicit}`. Defaults
resolve against the current credential kind at use; an explicit list, empty
included, survives credential replacement. The password default,
`PASSWORD_MECHANISMS`, is SCRAM strongest first, then PLAIN. LOGIN is not in
it: it is opt-in legacy, like IMAP's `allow_login = false`. A server
advertising only `AUTH LOGIN` therefore fails under the default with "no
compatible authentication mechanism" rather than downgrading silently;
callers that need LOGIN pass it through
`authentication(vec![Mechanism::Login, ..])`.

Plaintext AUTH is refused by default for every mechanism, SCRAM and OAuth
bearer tokens included, through SASL-owned `authentication_allowed`.
Trusted local relays opt in with `dangerous_allow_insecure_auth(true)`.

### Password selection

`password_mechanism` in `authentication.rs` adapts SASL-owned `negotiate` to
choose one mechanism from the advertised and allowed sets, in the order
`SCRAM-SHA-256-PLUS`, `SCRAM-SHA-1-PLUS`, `SCRAM-SHA-256`, `SCRAM-SHA-1`,
`PLAIN`, `LOGIN`. These rules apply:

- A 535 is final and walks no retry ladder: descending from a bound
  mechanism to an unbound one or to PLAIN would be a silent security
  downgrade.
- RFC 5802 section 6 downgrade protection drops the unbound `SCRAM-SHA-N`
  candidate when `SCRAM-SHA-N-PLUS` is advertised.
- A PLUS candidate is skipped only when no TLS peer certificate exists. If a
  certificate is present but its channel binding cannot be computed, the
  typed parse error propagates, so authentication cannot fall through to
  PLAIN.
- SASL-owned `binding_from_peer_certificate` computes opaque
  `ChannelBindingData` at most once per authentication.

Selection returns a `PasswordSelection` with the actual `ScramRung`, and the
session passes its GS2 input directly into the exchange with no
re-selection or fake empty binding. `Mechanism::password_client` refuses
SCRAM, so a SCRAM exchange cannot be built without its binding-aware
constructor.

### OAuth selection

OAuth credentials never use SCRAM. `oauth_mechanism` picks the first allowed,
advertised rung in shared OAUTHBEARER-before-XOAUTH2 order. With no allowed
advertised OAuth mechanism, both drivers fail locally with a policy error
before certificate resolution or password selection, so a token never
enters the password ladder. The session requests one token-resolution
effect, then constructs `SaslClient` with the identity and the resolved
token; its pending-token state is distinct from an active client, with no
optional token in payload encoding.

## Exchanges

PLAIN, LOGIN, XOAUTH2 and OAUTHBEARER run on one retained
`bifrost_sasl::SaslClient` per attempt, which owns the challenge budget,
LOGIN's username-then-password position, OAuth's mechanism-specific error
acknowledgement and the validity of terminal success:

| Mechanism | Challenges answered |
|---|---|
| PLAIN | None after the initial response |
| LOGIN | Exactly two: username, then password, by position |
| XOAUTH2, OAUTHBEARER | One error challenge, then terminal refusal |

Any further `334`, or a `235` before the mechanism completed (an early LOGIN
success, success after an OAuth error answer), is a parse-class refusal that
retires the connection. SMTP validates `235` through `finish()` before
refreshing the hello. Enterprise users expect a completed, verified exchange
rather than a server's unsupported claim of success. LOGIN ignores the
server's human-readable prompt text.

AUTH continuation formatting treats challenge responses as continuation
lines even for mechanisms with an initial response, which the OAUTHBEARER
failed-auth dummy exchange (`AQ==` on the wire) requires.

SCRAM runs as a no-initial-response `334` challenge exchange driven by
`ScramExchange`, the SMTP base64 framing adapter over the shared
`SaslClient`. The server-final may arrive as a 334 followed by an empty
client acknowledgement and 235, or folded into 235, after an optional
enhanced status code that the decoder skips before base64 decoding.
`ScramExchange::new` prepares both credentials before AUTH, and the exchange
takes its typed `Mechanism` from the shared client rather than storing a
second wire name. The SCRAM exchange stays in SMTP because it interprets
SMTP challenges and errors; it is not a protocol-independent computation.

Credential storage and live token resolution are in
`authentication/credentials.rs`, SMTP challenge decoding in
`authentication/framing.rs`, and selection and the SCRAM driver in
`authentication.rs`.

## Local refusals before AUTH

OAuth SOH, NUL, CR and LF in either identity or token are refused locally
before AUTH is written, and PLAIN's NUL validation also runs first. A
credential-preparation or token-resolution failure leaves the connection
usable, so the caller can repair credentials or retry without an unneeded
disconnect. A SCRAM selection paired with a non-SCRAM mechanism returns
`Internal` through the session's normal abort path.

## Secret handling

AUTH payloads and SCRAM client lines stay `bifrost_sasl::Secret` values
through the command boundary:

- Initial and continuation base64 framing returns a `Zeroizing<String>`. The
  SCRAM client-first is base64-framed once with a zeroizing encoder, and the
  client-final once by its SMTP adapter.
- The session serializes each AUTH command into a zeroizing, redacted
  `WriteSecret` op, wiped after the adapter's write attempt or when a
  cancelled future drops it.
- Generic command buffers are zeroizing and wiped before reuse and after
  each write attempt.

The wipe covers the buffer the command was serialized into, not an
allocation the serializing `write!` outgrew and replaced, so an unusually
long AUTH line can still leave one stale heap copy. The `Auth`
representation is an enum whose start, initial-response and continuation
variants have their formatting invariants structurally, so formatting has
no optional response to unwrap.

## SASL error mapping

`SaslError` maps at the `From<SaslError> for Error` boundary. Typed
`ScramServerError::refusal_class()` owns the table (see [sasl.md](../sasl.md)):

| SASL class | SMTP `ErrorKind` |
|---|---|
| Credential | `Authentication` |
| Policy | `Policy` |
| Protocol | `Parse` |
| Unavailable | `ServerUnavailable` (shared Server Unavailable, retryable) |
| LocalRuntime | `LocalRuntime` |
| InvalidCredential | `InvalidInput` |

Mechanism stamps keep the enum until support diagnostic rendering.

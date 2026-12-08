# Trace context, telemetry and metrics

How net propagates W3C Trace Context on its wire paths, the tracing spans and
events it emits per exchange and per streamed body, and the optional
metrics. The ambient `TraceContext` type is in
[types/account.md](../types/account.md#trace-context); the
engine's task handoffs are in
[sync/observability.md](../sync/observability.md), "Spans and metrics".
Correlation-id validation is in
[errors.md](errors.md#credential-safe-diagnostics).

## Trace context

One `trace::ExchangeTrace` covers a logical exchange: every wire attempt,
the 401 retry and every redirect hop. It picks its mode once, at the start:

- **Explicit**: the caller set a `traceparent` header. It, with exactly one
  `tracestate`, leaves the ordinary header copy and is forwarded intact. A
  malformed, duplicated or non-`00` value declines propagation for the
  exchange (a `bifrost.net.trace` debug event); it is never repaired.
- **Recorded**: `NetConfig::trace_recorder` shares a `trace::TraceRecorder`
  across the Net's accounts. Without an explicit parent, the recorder gets
  the bounded method and any ambient parent's ids and flags. An accepting
  recorder owns the trace id and sampling decision and supplies each attempt
  span id; a declining one leaves the next mode in effect.
- **Inherited**: the consumer installed a `bifrost_types::TraceContext`
  with `TraceContext::scope`, ambient per poll like `WorkClass`. It is
  forwarded intact, `tracestate` included: bifrost exports no span, so it is
  a non-recording intermediary and the server's parent is the consumer's
  span.
- **Generated**: bifrost is the root, with a fresh trace id per exchange, a
  fresh span id per attempt and flags `00`, since nothing is exported to
  claim sampling for.

Installing a context authorizes sending it to the first-hop destination of
every bifrost-owned exchange under it, session URLs and caller URLs
included. The pair goes only to the exchange's first-hop origin (scheme,
host, effective port), checked per attempt against the URL sent: a hop to
another origin carries neither header, a hop back carries them again. An
orphan `tracestate` is dropped and only version `00` is understood. A
consumer `TokenSource`'s issuer traffic is outside this guarantee.

An accepted exchange and each attempt get one terminal recorder callback. An
attempt starts after local admission and ends at response headers or a
dispatch failure, with the bounded method and zero-based redirect hop
(retries share a hop); outcomes are a status or a bounded error kind.
Redirects off the first origin still record attempts. A context with a
different trace id or sampling decision, or a span id repeating the exchange
or an earlier attempt, emits a debug event and suppresses both headers for
that attempt while the recorder lifecycle continues. Dropping an exchange
ends any pending attempt, then the exchange, both as cancelled.

JMAP's WebSocket upgrade uses the same recorder. Its exchange starts at the
validated session destination, spans credential lookup and any 401 retry,
and ends when the connection is installed or the upgrade fails. Each upgrade
attempt starts after tunnel and TLS setup; a 401 is an answered attempt, and
a 101 with the wrong subprotocol is an answered attempt and a failed
exchange. The outer deadline ends both as `timeout`.

## Request telemetry

Every exchange runs in an `info` span `bifrost.net.request` (same target)
with these fields:

- **`method`**: standard and DAV methods by name, else `other`
- **`class`**: work class
- **`host`**: only a host the account declared in a `RateLimit`, a
  configured literal never expanded from a provider template that could
  hold an id
- **`trace_mode`**, **`trace_id`**
- **`attempts`**: wire attempts dispatched
- **`status`**, **`outcome`**: `response`, an `Error::kind_name`, or
  `cancelled` when the future drops

Net knows no account: the span nests under whatever is current, which in the
engine is the account's span. Events: `attempt answered` and `attempt failed
in transport` (debug, with `attempt_span_id`), `retrying` (info; `reason`
transport, status, auth_refresh or redirect; `wait_ms`; `wait_source`
retry_after or backoff), `server wait returned to the caller` (info),
`request failed` (info) and `request ended` (debug), and `buffered body
drained` for `send`. The `bifrost.net.trace` event for a recorded attempt has
`recorded_trace_id`, `recorded_span_id` and `wire_context`. Nothing logs a
path, query, header value, body, `tracestate` or foreign error text.

A body handed up as a stream (`send_streaming`, and the download behind
`download_stream_gated`) ends on its own `info` span `bifrost.net.body`
(fields `method`, `trace_id`), created at handoff and following from the
request span, which still closes at header handoff. One debug event
`streamed body ended` records `outcome` once: `complete` at the first
observed end of stream, the error's `kind_name` at the first error, or
`dropped` when the caller drops it first, never-polled included. A caller
that stops after its last wanted chunk without polling the end reads as
`dropped`: an enterprise support engineer must tell a download the user saw
to its end from an abandoned one, and only an observed end shows the former.
A range refused before handoff and a locally answered zero-length range are
not streamed bodies.

Each single-flight issuer refresh runs in its own root span
`bifrost.net.token_refresh` (target `bifrost.net.auth`), never a child of the
request that started it. Starting and joining a flight are debug events at
the caller; the flight records `outcome` once: `refreshed`,
`failed_kept_token`, `failed`, or `failed_terminal` (warn, with error kind
and consecutive failures).

## Metrics

Metrics are behind optional `metrics` features through the `metrics` facade,
a no-op until the consumer installs a recorder. Net's and sync's features
each enable net-core's; sync's does not enable net's. Labels are bounded and
none names an account.

| Name | Kind | Labels | Counted |
|---|---|---|---|
| `bifrost_net_exchanges_total` | counter | method, outcome, status | once per exchange, at header handoff |
| `bifrost_net_attempts_total` | counter | method, result (status class or `transport_error`) | per wire attempt answered or failed |
| `bifrost_net_retries_total` | counter | reason | per decision to make another attempt |
| `bifrost_net_absorbed_wait_seconds` | histogram | source | each wait slept in full |
| `bifrost_net_returned_waits_total` | counter | status | server waits returned to the caller |
| `bifrost_net_buffered_bodies_total` | counter | outcome | `send` body drains |
| `bifrost_net_streamed_bodies_total` | counter | outcome (`complete`, error kind, `dropped`) | once per streamed body, at its terminal outcome |
| `bifrost_net_token_refreshes_total` | counter | outcome | once per issuer refresh flight |

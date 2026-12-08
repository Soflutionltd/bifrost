# bifrost-smtp reference

`bifrost-smtp` is the SMTP and LMTP client: blocking and Tokio transports
over one sans-I/O protocol core, connection pooling, the account submission
facade, and a message builder with DKIM signing. It descends from lettre
0.11.22 and has diverged substantially, and it uses native-tls only. This
page lists the subsystem pages and holds only the conventions every
subsystem shares; read the page for the subsystem you are changing.

## Pages

Each page covers one subsystem:

- [smtp/transport.md](smtp/transport.md): transport and builder types, the
  blocking half, feature boundaries, ports and connection URLs, dial
  policy, TLS backend, credentials and TLS mode, wire dialect, telemetry,
  the connection pool.
- [smtp/timeouts.md](smtp/timeouts.md): what the timeout bounds in each
  runtime, the async setup deadline, TLS handshake bounds, address
  resolution, write and per-reply read deadlines, teardown, bandwidth
  metering.
- [smtp/protocol.md](smtp/protocol.md): the protocol core and I/O adapters,
  the session, connection state, envelope construction, transaction
  boundaries and the 421 override, PIPELINING, DATA and BDAT framing,
  requirements read off the message bytes, SendOptions and DSN, VRFY and
  EXPN, LMTP.
- [smtp/auth.md](smtp/auth.md): token resolution, mechanism selection, the
  SASL exchanges, secret handling, SASL error mapping.
- [smtp/errors.md](smtp/errors.md): the wire error type, command phase,
  transmission evidence, batch lanes, account error translation, submission
  status, the account submission facade.
- [smtp/message.md](smtp/message.md): the message builder, header encoding,
  address fields, multipart structure, the delivery gate, bodies, header
  edits after build, generated Message-IDs, DKIM.
- [smtp/testing.md](smtp/testing.md): the core and conformance layers, the
  `Transcript` peer, transport and pool tests.

## Module layout

The crate is laid out as follows:

```text
crates/smtp/src/
  message/              builder, headers, MIME parts, address parsers
  transport/smtp/
    client/             core (transaction), session, reply, envelope,
                        connection and async_connection (the I/O
                        adapters), net, async_net, metering, tls
    surface.rs          shared builder, transport product, aliases
    transport.rs        blocking connection factory and tests
    async_transport.rs  Tokio connection factory and tests
    dial.rs             Tokio TLS and socket dial sequence
    connection_url.rs   connection URL parser
    pool/               blocking and Tokio pools
    authentication.rs   mechanism selection, SCRAM exchange
    authentication/     credentials, challenge framing
    account_error.rs    the AccountError translation boundary
    batch.rs            per-recipient lane resolution
    commands.rs         EHLO, MAIL, RCPT, DATA, BDAT, AUTH and the rest
    extension.rs        ServerInfo, SendOptions, MAIL and RCPT parameters
    response.rs         reply parser, enhanced status codes
    error.rs            SMTP Error, ErrorKind, SmtpCommandPhase
    test_support.rs     in-process Transcript harness and timed peers
  submission.rs         account submission facade
  error.rs              message-builder Error
```

## Shared conventions

These hold across every subsystem:

- `client::` is private; low-level connection and stream types are
  crate-internal.
- `#[non_exhaustive]` is on the message-builder `error::Error`, SMTP
  `ErrorKind`, `Mechanism`, the DKIM enums and `CertificateStore`; the SMTP
  `Error` struct has private fields.
- Async traits use native `impl Future + Send` return types, not
  `async-trait`.
- A local failure is a typed error, never a panic through the caller's
  send: an enterprise send queue needs ordinary error handling to decide
  whether retry is safe.

## Behaviour decisions

Where a behaviour has no technical answer, the pages state the choice and
the enterprise Outlook expectation that settled it, beside the rule. Limits
not verified against live servers are marked at the rule they qualify.

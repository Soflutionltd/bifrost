# bifrost-dav-core reference

`bifrost-dav-core` is the private crate under `bifrost-caldav` and
`bifrost-carddav`. It owns everything the two DAV dialects share: the request
dispatcher and its credential gate, principal discovery, the Multi-Status
(207) reader, the outcome rules for PUT, DELETE and MOVE, and the collection
kernel that both `Account` impls call for paging, cursors, inventory and
change streams. This page lists the subsystem pages and holds only the
contracts every subsystem shares. The dialect pages are
[caldav.md](caldav.md) and [carddav.md](carddav.md).

## Pages

Each page covers one subsystem:

- [dav-core/dispatch.md](dav-core/dispatch.md): `DavDispatch`, credentials
  and origin admission, the redirect walk, principal discovery and its
  fallback, replay declarations and attempt evidence, status classification,
  the request guard, diagnostics and the transport boundary.
- [dav-core/multistatus.md](dav-core/multistatus.md): the 207 parser,
  `ResponseParts` rules, member status precedence, `classify_207`, XML
  decoding and the shared content-line encoder.
- [dav-core/writes.md](dav-core/writes.md): what a PUT, DELETE or MOVE
  answer proves, relocation, reconciliation targets, partial-commit records
  and entity-tag validators.
- [dav-core/collection.md](dav-core/collection.md): the `Dialect` kernel,
  snapshot cursors and observation decisions, watermark page cursors,
  filtered queries and their degrade, multiget fan-out, establishment seeds
  and lifecycle.

## What the dialects keep

The dialect crates keep their property sets, query bodies, discovery after
the principal and payload projections. CalDAV also keeps iCalendar,
scheduling, recurrence-qualified ids and the RFC 6578 `sync-collection`
drain; CardDAV keeps vCard, the directory guard and the ctag polling hook. A
fix to batching, settlement, paging, cursor envelopes, inventory coverage,
relocation, the dispatcher or the 207 reader belongs in dav-core. The two
published factories and configuration types stay separate, so an enterprise
user gets the same partial-failure and cursor behaviour from both protocols
while their scheduling and directory policies stay explicit.

## Closing an account

Factory-returned DAV accounts have `bifrost_types::ClosingAccount` as their
outermost boundary, under the shared `Account::close` contract (see
[types/account.md "Closed-account stream policy"](types/account.md#closed-account-stream-policy)).
Work first polled after close refuses with `AccountClosed`, including
inherited unsupported methods and new streams; pure accessors and cursor
classification stay available. Work admitted before close keeps its
transport, resource guards and transmission evidence: an enterprise user
removing an account expects new work to stop without hiding the outcome of an
already admitted write. The idle lifecycle stream is on
[dav-core/collection.md](dav-core/collection.md#lifecycle-and-unsupported-methods).

## Errors

DAV errors are `AccountError`s under [error-model.md](error-model.md). Each
dialect binds `Dialect::DAV`, which fixes the protocol stamp and resource
kinds the shared status ladder uses, and `dav_error_constructors!` binds the
local error entry points once. `Account::protocol` returns the dialect's
protocol, including for inherited default-method refusals, and local refusal
helpers go through `AccountError::unsupported`. Status mapping is on
[dav-core/dispatch.md](dav-core/dispatch.md#status-classification).

## Shared entity validators

`bifrost_types::EntityTag` and `ServerVersion::ETag` are owned by
[types/mutation.md "Shared entity validators"](types/mutation.md#shared-entity-validators);
`CalendarEvent.version` and `ContactCard.version` carry the whole
`ServerVersion`, ready to pass back. How a validator becomes a precondition is on
[dav-core/writes.md](dav-core/writes.md#validators-and-preconditions).

# bifrost-jmap reference

`bifrost-jmap` is the JMAP client: RFC 8620 core, RFC 8621 mail, RFC 8887
WebSocket push, RFC 9404 blobs, RFC 9425 quotas, RFC 9610 contacts, RFC 9670
sharing, Calendars draft-26 and Sieve draft-14, with a
`bifrost_types::Account` implementation over them. This page lists the
subsystem pages and holds only the contracts every subsystem shares; read the
page for the subsystem you are changing.

## Pages

Each page covers one subsystem:

- [jmap/protocol.md](jmap/protocol.md): typed wire domains, method dispatch,
  request building, response correlation and per-id answers, PatchObject
  paths, object modules, feature gates, the scripted-wire test seam.
- [jmap/transport.md](jmap/transport.md): the transport and its doors,
  session discovery and templates, core limits, capability block states,
  concurrency gates, uploads, downloads, EventSource, redirects, credential
  destinations, credentials.
- [jmap/push.md](jmap/push.md): the WebSocket connection, request door and
  pending map, frame decoding, push flattening, the push lane, routing and
  subscriptions.
- [jmap/account.md](jmap/account.md): Account modules, factory and open,
  optional families, registry and Email state cache, session divergence, byte
  accounting, close, advertised capabilities, shared mail accounts,
  owner-qualified ids.
- [jmap/sync.md](jmap/sync.md): cursor envelope and decoding, scope
  classification, establishment, inventory, change walks, consumer
  rebaseline, hydration, the mailbox lifecycle stream.
- [jmap/mail.md](jmap/mail.md): bulk mutations, eligibility, flag
  reassertion, thread mutations, message and raw reads, containers, settings,
  Sieve filters.
- [jmap/send.md](jmap/send.md): send doors and their outcomes, identity
  selection and send-as, drafts and draft update, scheduled sends, held and
  filed schedules, the recovery sweep.
- [jmap/search.md](jmap/search.md): search routing, filter translation, the
  two search doors, client-verified attachment-name search.
- [jmap/paging.md](jmap/paging.md): caller-owned page cursors for search,
  contacts and calendars, and when a walk ends.
- [jmap/calendar-contacts.md](jmap/calendar-contacts.md): shared address
  books and calendars, caller versions, contact projection, calendar reads,
  times, recurrence, edited occurrences, attendees and RSVP.
- [jmap/errors.md](jmap/errors.md): the crate error type, error translation,
  `unknownMethod` refusal history, partial-commit evidence, unsupported
  reasons, support exports.

Beside these, [jmap/DEFERRED.md](jmap/DEFERRED.md) lists unimplemented spec
work and accepted deferrals, [jmap/API.md](jmap/API.md) is the archived ADR
for the pre-1.0 surface, and [jmap/MDN.md](jmap/MDN.md),
[jmap/SMIME.md](jmap/SMIME.md) and [jmap/SHARING.md](jmap/SHARING.md) are
per-RFC implementation plans.

## Public surface

The only external surface is `bifrost_jmap::sync`, with the `sync` feature:

- `JmapAccountFactory`, registered as `Arc<dyn AccountFactory>`
- `JmapAccountFactoryBuilder`, the open-time builder
- `JmapCredentials`, Basic or bearer
  (see [credentials](jmap/transport.md#credentials))
- `ReconnectPolicy`, the WebSocket reconnect backoff configuration

Everything else in `crates/jmap/src/` is `pub(crate)` or narrower: the
protocol client, typed wire objects, transport, method macros, error type and
helpers. Consumers construct the factory, open an `Arc<dyn Account>`, and call
`bifrost-types::Account` methods.

## Closing an account

Factory-returned accounts have `bifrost_types::ClosingAccount` as their
outermost boundary, under the shared `Account::close` contract (see
[types.md "Closed-account stream policy"](types.md#closed-account-stream-policy)).
Calling close shuts admission synchronously: work first polled afterward
refuses with `AccountClosed`, terminal `Cancelled`, including inherited
unsupported methods, new streams and push subscription, the last with account
scope. Pure accessors and cursor classification stay available. Work admitted
before close keeps its transport, resource guards, shutdown behaviour and
transmission evidence: an enterprise user removing an account expects new
work to stop without hiding the outcome of an already admitted write. JMAP's
teardown is on [jmap/account.md](jmap/account.md#close-and-reopen).

## Request replay policy

Every request declares its `ReplayPolicy` at the call site. A non-replayable
request stops at the first ambiguous status or in-flight drop; 401 and 429
refusal retries remain.

| Request | Policy | Reason |
|---|---|---|
| Typed batch whose methods all declare `REPLAY_SAFE` | `Idempotent` | |
| Any write, including an unguarded update-only set | `Never` | Side effects and sequential patches do not compose safely on replay |

An unanswered guarded `Email/set` id reconciles, including an internally
probed `ifInState`; unguarded ids keep their retry advice. A 503 followed by a
200 `stateMismatch` stops at the 503 and reconciles, while a genuine
first-response conflict stays a conflict.

## Behaviour decisions

Where a behaviour has no technical answer, the pages state the choice and the
enterprise Outlook expectation that settled it, beside the rule. Limits not
verified against a live server are marked as such at the rule they qualify.

# bifrost-google reference

`bifrost-google` implements the `Account` trait over four Google APIs: Gmail
REST for mail, with history-id sync and Cloud Pub/Sub push; People for
contacts and the organization directory; Google Calendar; and Drive for
hosting over-limit attachments. One `GoogleAccount` serves all four under one
token source. This page lists the subsystem pages and holds only the
contracts every subsystem shares; read the page for the subsystem you are
changing.

## Pages

Each page covers one subsystem:

- [google/layout.md](google/layout.md): module map of the wire and account
  layers, URL component encoding.
- [google/account.md](google/account.md): factory and API bases, request
  surfaces and rate buckets, Gmail data concurrency, execution budget, byte
  accounting, open and close, the shutdown adapter, capabilities, mailbox
  identity, caller-owned page cursors.
- [google/sync.md](google/sync.md): history ids, cursor envelope, topology
  and rebaseline, inventory, the change stream, hydration, the label
  vocabulary and lifecycle stream, inventory repair, cursor-bridged absence.
- [google/push.md](google/push.md): Pub/Sub subscription and handles, the
  renewal lane, unsubscribe, the process-wide mailbox watch registry.
- [google/mail.md](google/mail.md): the relocation rule, single-object label
  writes, labels and settings, sending and drafts, message hydration, blobs,
  the bulk mutation pipeline, flag translation and reassertion.
- [google/search.md](google/search.md): the Gmail query encoder, search,
  stored filters, search cursors.
- [google/calendar-contacts.md](google/calendar-contacts.md): People
  contacts, versions and directory; Calendar list, search, range reads,
  projection, time and recurrence writes, moves, RSVP, versions.
- [google/drive.md](google/drive.md): Drive resumable upload, session URL
  admission, cleanup and partial commits.
- [google/errors.md](google/errors.md): Gmail project quota holds, error
  translation, local refusals, page refusals, API attribution and scopes,
  support exports.

## Closing an account

Factory-returned accounts have `bifrost_types::ClosingAccount` as their
outermost boundary, under the shared `Account::close` contract (see
[types/account.md "Closed-account stream policy"](types/account.md#closed-account-stream-policy)).
Calling close shuts admission synchronously: work first polled afterward
refuses with `AccountClosed`, terminal `Cancelled`, including inherited
unsupported methods, new streams and push registration. Pure accessors and
cursor classification stay available. Work admitted before close keeps its
transport, resource guards, shutdown behaviour and transmission evidence: an
enterprise user removing an account expects new work to stop without hiding
the outcome of an already admitted write. Google's teardown is on
[google/account.md](google/account.md#closing-an-account), and what close does
to the remote watch on
[google/push.md](google/push.md#close-and-the-remote-watch).

## Request replay policy

Every request declares its `ReplayPolicy` at the call site. A non-replayable
request stops at the first ambiguous retryable status or in-flight drop;
401 and 429 refusals keep their retries. The policies with a reason worth
stating:

| Request | Policy | Reason |
|---|---|---|
| Label modify, absolute label replacement | `Idempotent` | The patch asserts an absolute state |
| People `updateContact` | `Never` | Its body has a source etag |
| Calendar updates and RSVPs | `Never` | Scheduling side effects |
| An unabsorbed `DELETE` | `Never` | |

## Behaviour decisions

Where a behaviour has no technical answer, the pages state the choice and the
enterprise Outlook expectation that settled it, beside the rule. Limits not
verified against live Google APIs are marked as such at the rule they qualify.

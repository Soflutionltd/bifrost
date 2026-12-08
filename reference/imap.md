# bifrost-imap reference

`bifrost-imap` is the IMAP client crate: a driver-task connection model
derived from Daaki, over Tokio and native-tls only, and an `Account`
implementation with optional SMTP submission, ManageSieve filters, and
composed CardDAV and CalDAV accounts. This page lists the subsystem pages and
holds only the contracts every subsystem shares; read the page for the
subsystem you are changing.

## Public surface

Consumers construct `ImapAccountFactory` and use it through
`Arc<dyn bifrost_types::AccountFactory>`. The crate root exports:

- the factory and configuration: `ImapAccountFactory`, `ImapAccountConfig`,
  `ImapConfig`, `ManageSieveConfig`, `SmtpSubmissionConfig`,
  `SubmissionCredentials`, `SubmissionTls`, `Credentials` and `AuthPolicy`
- the UID polling surface: `ImapPoller`, `ImapMessageRef`, `InvalidImapRef`,
  `ImapMessageView` (the account's `WireView`), `FolderObservation`,
  `UidScan`, `UidListing`, `UidPage`, `RawMessage`, `Uid` and `UidValidity`

Raw IMAP, ManageSieve, parser, command, protocol-error and sync-helper
surfaces are crate-internal.

## Pages

Each page covers one subsystem:

- [imap/connection.md](imap/connection.md): the driver task and setup, the
  read loop and framing, the one command path, admission, commit and
  withdrawal, exchange retirement, transmission evidence, APPEND, COPYUID and
  the MOVE fallback on the wire, pipelines, connect, wire bandwidth admission.
- [imap/protocol.md](imap/protocol.md): mailbox names, capability authority,
  authentication, typed ids and sets, codec strictness, SEARCH results and
  membership readers, SELECT responses, typed operands, typed events,
  streaming FETCH, code ownership and tests.
- [imap/account.md](imap/account.md): open, the UID polling surface, module
  map, folder identity, the session pool and physical budget, bandwidth,
  close, the folder registry and lifecycle, shared folders, roles, DAV
  composition.
- [imap/sync.md](imap/sync.md): object ids, cursors, message views, identity
  generations, inventory and resume, consumer rebaseline, UID partitions,
  change strategies, QRESYNC negotiation, scope wakes from data commands.
- [imap/retained.md](imap/retained.md): retained selections for folders
  whose UIDs are not sticky.
- [imap/mail.md](imap/mail.md): one outcome per id, hydration, raw reads and
  part handles, mutations, caller versions, removal, PIM partial commits,
  hierarchy writes.
- [imap/search.md](imap/search.md): filter compilation, provider queries,
  paging and cursors, gaps and skips, attachment search, thread handles.
- [imap/submission.md](imap/submission.md): SMTP submission, receipts, Sent
  copies, raw sends and resends, read receipts, drafts and draft send.
- [imap/filters.md](imap/filters.md): the ManageSieve client and filter
  adapter.
- [imap/push.md](imap/push.md): push lanes, admission, acquisition, NOTIFY
  registration, exclusions.
- [imap/errors.md](imap/errors.md): the error mapping onto
  [error-model.md](error-model.md).

## Closing an account

Factory-returned accounts have `bifrost_types::ClosingAccount` as their
outermost boundary, under the shared `Account::close` contract (see
[types.md "Closed-account stream policy"](types.md#closed-account-stream-policy)).
Calling close shuts admission synchronously: work first polled afterward
refuses with `AccountClosed` and terminal `Cancelled`, including inherited
unsupported methods and new streams. Pure accessors and cursor classification
stay available. Work admitted before close keeps its provider shutdown
behaviour, transport and resource guards, and transmission evidence: an
enterprise user removing an account expects new work to stop without hiding
the outcome of an already admitted write. IMAP's teardown is on
[imap/account.md](imap/account.md#close).

## Behaviour decisions

Where a behaviour has no technical answer, the pages state the choice and the
enterprise Outlook expectation that settled it beside the rule.

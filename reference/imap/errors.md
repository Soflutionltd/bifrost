# Errors

This page covers how IMAP failures become `AccountError`s: the internal error
categories, the omission and invariant classes, driver-death phases, local
refusals, scope readers and throttle keys, stale epochs, request limits,
OAuth lookup, and the wrappers that move evidence to the enclosing operation.
The shared contract (`AccountErrorKind`, `RecoveryClass`, the central
`derive`, partial commits, local refusals) is
[error-model.md](../error-model.md); this page states IMAP's mapping onto it.
ManageSieve's code mapping is on [filters.md](filters.md#response-codes).

## The internal error

`Error` is `pub(crate)` and `#[non_exhaustive]`. Its categories are
`ServerStatus`, `Transport`, `Bye`, `LocalRefusal`, `Provider`, `Internal` and
`ResultLimit`, plus the OAuth, incomplete-MOVE and unsent-operation wrappers.
Payloads own their diagnostics and equality; I/O equality compares
`io::ErrorKind`, OAuth equality compares the retained classified error by
pointer. Transport evidence is `Option<TransmissionState>`. The account
boundary converts through `error::into_account_error(error, ctx)`; consumers
never see this taxonomy. Account translations have one `PrimaryCause`, from
which kind, scoped recovery and throttle metadata derive.

`ImapErrorContext` has the calling `AccountOperation` (required), optional
`ErrorScope`, `Provider`, explicit `transmission_state` and
`idempotency_override`. Mail-action modules thread the operation through
`error::op_err`, `folder_err` and `folder_preflight_err`; multi-call helpers
(`copy_messages`, `delete_messages`, `set_flag`, `hydrate_decoded`,
`refresh_folders`, `folder_from_scope`) take an explicit `op`. That lets
recovery distinguish `Reconcile` from `Retry::SameRequest` for non-idempotent
operations like `AddToContainer` and `DraftCreate`.

Every locally malformed error the account mints has its calling operation:
`envelope::malformed` (id decode) and `error::pim_malformed` (mailbox
validation, operand refusal, search assembly, page cursors) both take an
`AccountOperation`, and the helpers between them and their entry points
thread it down rather than guessing. The recovery is `ClientBug` either way;
the operation attributes the bug to its lane. `account/error.rs` owns IMAP
domain error construction and decoration (malformed ids, cursor faults,
mutation refusals, search, polling and push refusals) under an armed
`dead_code` lint, with synthetic fixtures in its test-only `test_support`.
Submission has its own translation boundary, and account-closed, unsupported
and page-cursor classifications are in bifrost-types.

`Error::response_code()` returns the first structured `ResponseCode`;
recovery consumes it through the typed `ImapResponseCode`.
`types::response` owns `From<&ResponseCode>` into `ImapResponseCode`, whose
`code()` owns diagnostic names; auth and status classification derive
`native_code` from it, an unknown extension code's actual name included.
Named codes are single tokens, so RFC 5464 `METADATA <sub>` codes are
hyphen-joined (`METADATA-MAXSIZE`) and a limit argument is support-only text.

## Contract violations and omissions

| Failure | Kind | Connection |
|---|---|---|
| `ProviderFailure::Protocol`: the server violated the wire contract | `Protocol(ContractViolation)`, `ProviderContractViolation` | fatal |
| `ProviderFailure::Parse` | `Protocol(ParseFailed)` | fatal |
| `ProviderFailure::Missing`: an omission after a completed exchange | `Protocol(MissingField)`, `ProviderContractViolation` | reusable |

`Missing` is a server completing a command without a response or field the
protocol makes mandatory: a tagged OK without the untagged CAPABILITY,
STATUS, QUOTA, QUOTAROOT, ACL, LISTRIGHTS, MYRIGHTS, METADATA, ID, NAMESPACE,
SEARCH or ESEARCH it owes, a LOGOUT OK without BYE, SELECT without FLAGS,
EXISTS or the revision's LIST or RECENT, a SELECT without UIDVALIDITY, a
STATUS without the requested APPENDLIMIT, a tagged OK where a `+` was owed. It
shares `Protocol`'s text and recovery but not its kind, so diagnostics can
tell "left something out" from "sent something wrong". It is not
connection-fatal because every producer raises it after the exchange
completed (in a consumer's `finalize` on its own tagged OK, or in the account
after the command returned), so framing is intact; a producer that could
raise it mid-exchange must use `Protocol`. Completion-time consumer failures
are real `Error`s in `Finalized::output`, so the driver decides fatality
before publishing. LOGOUT reads the tagged status first: a tagged NO or BAD
is the answer, and a missing BYE is an omission only on success.

A missing or zero UIDVALIDITY is judged by one helper,
`selected_uidvalidity`, at every site (sync, PIM, search, raw reads) as
`Missing`: the server's omission, never a caller-blaming `Request(Malformed)`.

`ServerStatus::No`, `Bad` and `Auth` have no attempt field: they prove
`Acknowledged` by construction, and outer driver phase stamps cannot remove
it. Otherwise recovery rows keyed on `Acknowledged` would collapse to the
`Unsent` arm and misread refusals as retryable drops. A STORE refusal without
a more specific code is `Server(Error)`. A tagged NO whose only code is
`UIDNOTSTICKY` (which describes a selection) is `ProviderRefused`, so a
refused command does not force re-inventory. BYE is a separate fatal category
whose attempt is relative to the active command. A transport timeout is
non-fatal to the framing classifier; other transport losses retire the
connection.

A `Transport(_)` kind must never have an `Acknowledged` attempt: `try_build`
rejects the pair and this boundary `.expect`s it. `into_account_error`
demotes it to `InFlight` rather than dropping the cause, since dropping would
leave `derive` on `Unsent` and blind-retry a non-idempotent operation.
`Error::with_attempt` permits the pair on transport variants, which is why
the guard exists.

## Client-side failures

Failures on the client side of the wire map to `Internal(_)`, never a
provider fault ([error-model.md](../error-model.md) owns their recovery):

| Internal error | Kind | Connection |
|---|---|---|
| `Invariant(_)`, `mid_exchange: None`: framing intact (before the first byte or after completion) | `Internal(InvariantViolated)` | reusable |
| `Invariant(_)`, `mid_exchange: Some(state)`: bytes of the exchange are on the wire | `Internal(InvariantViolated)` | fatal |
| `InternalFailure::Runtime`: a local facility failed (the entropy source for a SCRAM nonce) | `Internal(RuntimeFailure)` | reusable |
| `InternalFailure::Panicked` | `Internal(Panicked)` | |
| FETCH retained-result, literal and SEARCH expansion budgets | `Internal(LimitExceeded)` | |

Mid-exchange invariants include the SCRAM server signature missing from
client state, STARTTLS and COMPRESS refusals after the server's tagged OK
(the stream is already swapped), the post-STARTTLS CAPABILITY downcast, a
literal continuation refused outside a pipeline, and the BYE digest without a
status. Their attempt state is required
(`Error::internal_mid_exchange(message, state)`), since part of the exchange
was sent by construction and a missing state would read `Unsent`. The budget
limits are implementation safety limits, not malformed input; completed
FETCH and SEARCH answers keep `Acknowledged`, and a literal cap fires before
the reply is consumed and has `InFlight`.

## Driver death

A driver death has the caller's phase. `ImapConnection::observe_driver_panic(phase)`
turns a dead driver into `DriverPanicked` (with the message) or `DriverGone`
(`Transport(Network)`) and stamps `phase` on every outcome, including when
another caller already took the join handle. Only the caller knows the phase:
`Unsent` when the driver never committed the command, `InFlight` once it had.
The submit helpers in `connection/auth.rs`, `set_keepalive`, IDLE's waits and
`Pipeline` execution all pass it, so a committed non-idempotent command
reconciles rather than being declared failed. The phaseless
`Error::driver_gone()` is test-only; production mints through `driver_gone_at`
or `observe_driver_panic`.

IDLE is where the phase is easy to get wrong. `next_event` submits no command,
so it stamps a death `Unsent`. When `ImapConnection::idle` sees the event
channel close, it first does a non-blocking `Pending::try_take` on the IDLE
result channel: the driver answers IDLE before exiting whenever it can, so the
real outcome (a BYE, an I/O failure) is returned (or `ServerTerminated` for an
`Ok`) instead of a generic `DriverGone`. With no answer it withdraws IDLE and
restamps `Unsent` if never committed, `InFlight` once committed. Inside the
driver, IDLE's own reads stamp transport failures `InFlight`.

## Local refusals

Refusals before the first byte follow
[error-model.md "Local refusals"](../error-model.md); none is
connection-fatal:

| Variant | Cause | Kind |
|---|---|---|
| `InvalidInput` | caller input the encoder or a validator refuses | `Request(Malformed)` |
| `InvalidState` | wrong session state, or UTF8=ONLY before `ENABLE UTF8=ACCEPT` | `Request(Malformed)` |
| `MissingCapability` | an extension is missing, or the revision removed the command (LSUB, STATUS RECENT or CHECK on rev2; STATUS DELETED without rev2 or `QUOTA=RES-MESSAGE`) | `Unsupported(op)` |
| `UnsupportedOperation` | a variant of a published `#[non_exhaustive]` request type this crate has not learned | `Unsupported(op)` |
| `StateChangedBeforeSend` | the driver's head-of-queue check found the session moved | `ConcurrencyConflict`, `Unsent` |

A session already in Logout is `Closed` with `Unsent` at either check
(`helpers::state_refusal`). Payloads are typed, with the text kept alongside:
`MissingCapability` has a `CapabilityFailure` (the capability and a reason:
not advertised, not enabled, prohibited, removed in rev2, literal too large,
or a set of alternatives), and the other three have a `LocalFailure` with the
`ValidationError` rule or `StateRequirement`. `MissingCapability` stays
distinct from `UnsupportedOperation` because `should_disable_qresync` reads it
as evidence about the server: it downgrades on a QRESYNC capability failure of
any reason, a missing ENABLE, or an alternatives gate QRESYNC would satisfy.
Consumers inspect typed fields, never prose.

Local unsupported refusals go through `AccountError::unsupported` with an
`UnsupportedReason`: `CapabilityUnavailable` for missing capabilities,
`MissingMailboxRole` for a draft without Drafts or a trash move without
Trash, `SendAsUnavailable` for send-as, keeping their provider, scope and
diagnostic decoration.

## Moving evidence to the enclosing operation

A failed prerequisite uses `Error::OperationNotSent` (`for_unsent_operation`):
the helper's wire refusal and acknowledgement stay on its source while the
error reports `Unsent` relative to the enclosing APPEND, COPY or mutation, and
translation unwraps it and applies that evidence after wire classification.
An enterprise user expects a refused preparatory SELECT to fail without
reconciliation for a move that was never sent. Its mirror,
`Error::OperationUnverified`, is for an acknowledged operation whose
verifying helper failed afterwards (the removal probe after a no-UIDPLUS
plain EXPUNGE): translation applies `InFlight`, so the operation reads
`Uncertain` even when the helper was a server refusal. Mutation lanes follow
the recorded primary's application ([mail.md](mail.md#partial-commitment)).
No error category reparses text.

## Scopes and throttle keys

Mailbox-scoped response codes carry a typed cursor scope. If selected state
is lost without a known mailbox, classification requests account rediscovery
via `CapabilityChanged` rather than inventing a folder target, so lost
selected state recovers without quarantining another folder.

Folder producers build `ErrorScope::Cursor(Folder(id))` through
`with_folder_scope`; `ErrorScope::Mailbox { id }` is built only by tests. The
scope readers inside `classify_response_code` (`resource_from_scope`,
`id_from_scope`, `mailbox_throttle`) each accept both shapes: a reader
matching only the latter would degrade on every real folder failure while its
test passed, turning a per-mailbox `[LIMIT]` into an account-wide pause or
dropping the folder id from `RequestCause::NotFound`. Keep new readers
symmetric.

The engine records a folder-scoped `[LIMIT]` as
`ThrottleKey::Folder { account, folder }` and finds the work to hold only
through `Account::throttle_keys`. `ImapAccount` declares the same key for a
folder scope (`ThrottleWork::Scope`, through `route_scope`, so a DAV
collection answers for its sub-account), for each object in the folder
(`ThrottleWork::Objects`), and for a non-DAV folder membership
(`ThrottleWork::Membership`, a move destination or source). Every arm builds
the key from the same `MailboxName::account_id()` the error scope uses, so
the recorded hold and the held work meet
(`every_work_shape_on_a_folder_declares_the_key_its_limit_records`).

### Shared-folder revocation

The account's `folder_error` sends shared-folder permission denials through
`error::shared_folder_error` and `AccountError::revoke_foreign_scope` to
`SyncState(ScopeRevoked)` scoped to `Cursor(Folder(id))`, deriving
`Engine(DisableScope(scope))`, with the original error as source: access
cause, response code, attempt evidence, native code and text all kept, the
revocation cause primary. Losing a delegated folder must leave an enterprise
user's own mailbox usable. Mutation reports the denied folder's ids as
per-item failures and continues; push SELECT and NOTIFY denials exclude the
folder and reconfigure ([push.md](push.md#exclusions)).

## Stale epochs

A stale UIDVALIDITY is `SyncState(CursorInvalid)` with
`ErrorScope::Cursor(Folder)`, deriving `Engine(RestartScope(Folder))`.
`error::uidvalidity_changed_error` owns the choice for mutation, hydration,
PIM reads, raw reads, part handles, search continuation and sync cursors, each
keeping its operation; `concurrency_conflict_error` and `store_failed_error`
build the same scope. An enterprise user expects the folder to refresh and the
action to retry against the new generation: the engine clears the cursor and
re-establishes inventory, and replaying the old UID is unsafe since it may
name another message. Bulk campaigns forward the directive and count the
target as engine-blocked, not terminal. Direct PIM and hydration
passthroughs return the advice and queue best-effort scope recovery against
the cursor seen when the error arrived. Stale targets are known `Failed`
items, not `Uncertain`, and valid targets in the same window may complete.

## Request limits

`APPENDLIMIT`, `TOOBIG`, `MAXCONVERTMESSAGES`, `MAXCONVERTPARTS` and
`METADATA MAXSIZE` are `Request(PayloadTooLarge)`, covering cardinality as
well as size; native codes and acknowledgement stay on server refusals, and
the APPENDLIMIT preflight guard is `Unsent`. Non-empty mailbox deletion and
ManageSieve `ACTIVE` are `Request(PreconditionFailed)` with terminal
`ProviderRefused`.

## OAuth token lookup

IMAP and ManageSieve token lookups share `account::error::oauth_token_error`,
which classifies through `bifrost_net_core::token_source_account_error`, the
owner SMTP also uses. Each carries its leg's protocol (`Protocol::Imap` or
`Protocol::ManageSieve`). `Error::OAuthToken` keeps net's preclassified
`AccountError`; the account decorates it with operation, provider and scope
without inventing an IMAP acknowledgement. A token endpoint outage or lost
refresh driver keeps retry recovery and real credential loss keeps
reauthorization: an enterprise user with valid credentials expects an outage
to retry without asking for a new password. Connect-time STARTTLS refusal is
on [connection.md](connection.md#configuration-and-connect).

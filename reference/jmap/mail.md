# Mail reads and mutations

This page covers the mail doors other than sending and search: the bulk
mutation pipeline, mutation eligibility, the shared `Email/set` executor,
single-target and thread mutations, message, thread and raw reads,
containers, settings, and Sieve filter scripts. Sending and drafts are on
[send.md](send.md), search on [search.md](search.md).

## Bulk mutation pipeline

`bulk_set_flags`, `bulk_move` and `bulk_destroy` share a `mutation_stream`
engine:

- Targets batch at `maxObjectsInSet` clamped to `[1, 500]`.
- Unversioned narrow keyword patches that do not add `$draft` omit
  `ifInState`. Whole-keyword replacement, additions of `$draft`, moves and
  destroys use the exact state of their eligibility reads and retry once after
  `stateMismatch` (see [Eligibility](#mutation-eligibility)).
- Local routing outcomes and final eligibility refusals or skips are emitted
  before the next request, and set outcomes as soon as the response is
  classified. An unversioned conflict retry rebuilds eligibility for the
  targets still awaiting a verdict.
- Other call errors can end the stream with `SyncEvent::Terminated`.
- `bulk_move` accepts only `MembershipScope::Mailbox`.

`FlagOp::validate_for_account` runs before routing or batching and refuses an
empty additive or subtractive operation, a wholly empty patch, or a patch
naming one flag in both sets, as one `Terminated(Request(Malformed))`; nothing
is routed, probed or sent. `set_flags` admits only the four modelled `FlagOp`
variants, and the patch builder returns an error for a variant that reaches
its fallback: an unknown variant is a local `Unsupported`, not malformed
provider data. A caller flag write naming the reserved `$bifrost-` keyword
namespace is refused, see [send.md](send.md#reserved-keywords).

### Routing

Each target is routed independently: its owner-qualified id selects that
account's Mail handle and state cache, and only the native id goes into the
account-scoped `Email/set`. A batch never mixes accounts, and the returned
outcome uses the original qualified id. A target with no usable route is
answered on the item lane with a local `NotFound(Message)` before any
request, never `Skipped`, which needs server-confirmed absence.

`bulk_move` validates the destination against each target's owner and fails a
mismatched target on the item lane as `Request(Malformed)` before anything is
sent, the same call bifrost-graph makes for a cross-mailbox move. Owners are
compared as declared accountIds, registered or not. A destination naming no
account is a local `NotFound(Mailbox)`. `Email/set` resolves the message and
the mailbox inside one `accountId`, so one account's mailbox id sent to
another names whatever mailbox that account holds under the same id, and the
move would report `Applied` after filing the message somewhere unasked.

Per-owner batching is bounded on both axes (`RouteBuffers`). Draining empties
a route in place, so the owner list holds one entry per account. A partial
batch is flushed once `batch_size` further targets have gone to other owners,
so a quiet share's short batch is not held to end of input by a busy one.
Destination rejections advance the input count without occupying a buffer.

### Close during a bulk stream

The account registers each bulk stop with its close gate. Close fences those
submissions synchronously, and a stopped stream wakes from input and from any
HTTP admission wait before its first wire attempt. Each HTTP attempt checks
admission at net's dispatch boundary: `Email/get`, the scheduled-submission
checks and their fallback reads, and `Email/set`. An eligibility result
authorizes only local selection under its exact state; the write needs its own
admission. Requests already admitted may settle, each settled verdict
available during drain. Targets still buffered, and eligible targets whose
write was stopped before dispatch, yield `StoppedBeforeDispatch`. An Outlook
user detaching an account expects completed edits to stay visible and queued
edits to stay unsent.

### Per-id outcomes

Per-id outcomes come from `SetResponse::updated` / `destroyed` and are
classified by `mail_set.rs::classify_set_response`, the same classifier the
single-operation progress adapter uses:

| Answer | Outcome |
|---|---|
| Success | `Applied` |
| `notFound` covered by `AccountOperation::skips_absent_target` | `Skipped`, never `Applied` or a committed step |
| `blobNotFound` | Keeps its error, `Request(PreconditionFailed)` |
| In neither lane | `Protocol(PartialResponse)` with `Attempt(Acknowledged)` |
| `stateMismatch` surviving retry | `Failed(ConcurrencyConflict)` |
| Other set error | The per-item set error mapping |

A vanished message should disappear without an error or a false claim that
this operation moved it. `blobNotFound` names a missing input (an expired
upload, an attachment or import blob), and an Outlook user must not be told
the message was deleted because an attachment upload expired. For an
unanswered id, unguarded idempotent flag work retries, guarded flag work
reconciles with `CheckTarget`, and possibly applied moves and destroys
reconcile rather than being reported `NotFound`. Partial-commit primary,
committed and failed-sibling targets keep the consumer's namespace, owner
qualification included.

## Caller versions on bulk writes

Versioned bulk mail accepts a caller `StateAt` and sends it as `ifInState` on
the owning account's `Email/set`. Bulk admission validates the token against
each target's resolved account before grouping. An Email state belongs to one
account, not one message (RFC 8620 section 5.3), so ready targets with the
same owner and caller state share one `Email/set`, bounded by
`maxObjectsInSet` and the local 500 cap, and different owners or states never
share one. A pending input flushes a partial chunk. A later chunk with the
same old state can still conflict after an earlier success, and the token is
never advanced on the caller's behalf. A stale caller state is a per-target
conflict without a retry.

## Mutation eligibility

Whole-keyword replacement, adding `$draft`, changing mailbox membership and
destroying mail first read the correlated Email ids and keywords, split at
`maxObjectsInGet`. Narrow patches that do not add `$draft` need no read.

- A missing or contradictory answer, missing keywords or an empty Email state
  refuses that target; a correlated `notFound` follows the operation's
  absent-target policy. Eligible siblings proceed.
- An Email carrying `$bifrost-held` or any reschedule marker
  (`$bifrost-rescheduling`, a withdrawing, withdrawn or dispatching marker) is
  refused with message-scoped `Unsupported`. An Outlook user changes a
  scheduled message through the scheduled queue; a filed schedule
  mid-reschedule has no pending row between its cancel and its replacement,
  and its claim, read under the write's own exact-state guard, is the only
  fence.
- Whole-keyword replacement combines the public flags with the reserved
  keywords read from each eligible Email.
- Moves, membership changes and destroys also refuse ready Emails named by a
  pending submission on the same owner, filed schedules from other clients
  included: an Outlook user moving a scheduled message to Trash expects the
  send to stop, so the refusal directs them to cancel or reschedule.
  Keyword-only writes and Mail-only owners skip this check.

The pending-submission guard queries by ready Email ids and pending status,
then correlates the hits to an `EmailSubmission/get` by result reference in
one request. A full page without a total, or a total beyond the page,
triggers independent limit-one checks, so a heavily scheduled Email cannot
block its siblings. A vanished submission row gets one fresh lookup.
Unproven results fail closed as pre-write failures. The Email state guard
cannot detect a new submission that leaves the Email unchanged after the
lookup.

Each set uses the exact common Email state of its eligibility reads.
Unversioned conflicts repeat the Email and Submission reads and rebuild the
set once; versioned calls require the read's state to match the caller's
version and keep that guard. Narrow keyword patches without a caller version
are unconditional, so an Outlook user can edit a flag during unrelated mailbox
activity.

## Flag observation and reassertion

The account declares flag and destroy desired-state reassertion safe: ids are
immutable, and keyword patches, keyword replacement and destroy converge when
reapplied. The generic flag judge uses the same ASCII-case-insensitive
keyword identity as writes. A server can re-add maintained keywords, such as
attachment annotations, after a set, so after an uncertain write an
unsatisfiable target can spend its remaining attempt budget on writes that
cannot stick. That bounded futility is accepted; reassertion gives no
lost-update guarantee.

## Single-target and thread mutations

`pim/mail_mutation.rs` owns the single-target and thread workflows, and
`sync/mail_set.rs` is their shared executor with the bulk mutations. Narrow
keyword patches preserve unrelated properties. Gmail labels and Graph
categories and extended properties return `Unsupported`.

`MutationTarget::Thread` resolves through `Thread/get`. `Thread.emailIds`
decodes as optional, because a `/get` may project it away, and both readers
(`thread_hydrate` and the mutation-target expansion) refuse a response that
omits an explicitly requested `emailIds`. Both correlate the Thread row to the
requested id: an unrelated row would move, flag or destroy another
conversation, so it, a silent answer or a contradictory one fails retryably as
`Protocol(PartialResponse)` scoped to the thread, and only an explicit
`notFound` is `NotFound(Thread)`. An expansion failure is reported under the
mutation's `AccountOperation`, which drives the recovery class. Thread member
ids use the thread's owner namespace.

`patch_mailbox_membership` (`add_to_container`, `remove_from_container`, and
the legs of `move_thread` / `delete_thread`) applies the `bulk_move` owner
check for the same reason: owners disagreeing is `Request(Malformed)` before
`resolve_target` runs, and a container naming no account is a local
`NotFound(Mailbox)`. A thread's owner is decoded from its qualified id; other
target shapes are left to `resolve_target`'s `Unsupported`.

`move_thread` and `delete_thread` from elsewhere add to the target, then
remove from the source. The move resolves the thread once, and both legs apply
that fixed id set (`patch_mailbox_membership_of`) in bounded `Email/set`
batches, so a message delivered to the thread between legs cannot lose its
source membership without gaining the target. The source leg removes
membership only for members whose destination update was confirmed, checks
eligibility again, and keeps destination progress if a member turns pending
between legs. The two-leg non-atomicity is the cross-provider shape. Two-leg
operations accumulate both legs and attach once.

When the caller says the thread is already in Trash, `delete_thread` expands
the thread and reads each member's `mailboxIds` from its correlated row; only
members in the resolved Trash mailbox are destroyed, so Sent, Inbox and other
copies survive. The caller's container is compared with the resolved Trash id
by exact opaque id equality, owner qualification included: an enterprise
Outlook user deleting from a distinct folder expects a move to Trash, never an
expunge because the id differs only in letter case. Pending submissions are
checked only after confirming the Emails are still in Trash, chunks after
earlier writes included.

Thread keyword and membership updates and Trash destruction split large id
sets at `maxObjectsInSet`. In a multi-request Trash destroy each response's
`newState` guards the next batch. A later refusal or incomplete response
keeps every committed `Deleted` step and each failing id's own error;
`SetProgress` drains all ids in the failing chunk and omits unattempted later
chunks. Keyword and membership patches record Updated `Repeatable` effects,
and guarded thread destroy records Deleted `Repeatable`, because each replay
re-resolves membership and reads a fresh state. A missing `newState` after a
fully confirmed chunk is an effectless `ParseFailed` barrier with committed
ids, hence terminal; a later retryable refusal stays retryable.

## Message, thread and raw reads

`thread_hydrate` does `Thread/get` then `Email/get`. Its member read skips a
member declared `notFound` (deleted between the reads) but fails the whole
hydration retryably for a member left unanswered or carried by two rows: a
`ThreadHydration` has no per-member failure lane, and a conversation silently
missing a message is worse than a retry. `message_hydrate` selects headers,
preview or full projections and returns blob handles without downloading.
Single-message and thread hydration use the registry route and qualify
message, thread, container and attachment ids with the owning account. An
empty native `threadId` is no thread, so an Outlook user opening a lone
search match sees a message without a conversation.

Blob and raw-message reads select one slot for both the `Email/get` and the
download leg. `open_raw_rfc822` correlates `Email/get` with the requested
message:

| Answer | Outcome |
|---|---|
| Explicit `notFound` | `NotFound(Message)` |
| Correlated Email without `blobId` | `Protocol(MissingField)` scoped to the message: RFC 8621 makes `blobId` server-set |
| Neither the Email nor its `notFound`, including a different Email | `Protocol(ContractViolation)` |
| HTTP 404 on either leg | `Server(Error)` 404, scoped to the message, never absence |
| Other status | Keeps the message as its resource (a 403 is `PermissionDenied` on it) |

An enterprise Outlook user must not see unrelated server data reported as a
vanished message or receive another message's body. A 404 cannot tell a
deletion race from a failing route or content store.
`JmapErrorContext::message_transfer` carries this rule.

## Containers

Container CRUD is `Mailbox/get` / `Mailbox/set`. Mailboxes surface as
`ContainerKind::Folder`, and `Mailbox.role` maps to `FolderRole` (`inbox` to
INBOX, `sent` to SENT, `drafts` to DRAFT, `trash` to TRASH, `junk` to SPAM).
`mayShare` is projected into `ContainerRights::may_share`, false when the
server omits it.

- Rename, move and delete select the registered owner from the qualified
  container id; child creation selects its parent's owner. Moving to the root
  keeps the folder in its account. Naming a parent in another account is
  `Request(Malformed)`, since one `Mailbox/set` cannot span accounts; a
  container or parent naming no account, or an unreachable one, is a local
  `NotFound(Mailbox)` before any request.
- Rename and move require the native id in `updated` (a null value included)
  or surface its `notUpdated` error. An id in neither lane is an unguarded
  unanswered write; `newState` alone cannot prove the folder changed.
- `container_delete` leaves `onDestroyRemoveEmails = false`, so deleting a
  non-empty mailbox fails rather than dropping messages.
- These writes do not move lifecycle positions; only the lifecycle walk
  publishes the sidebar changes it delivered.

`containers_list` lists every account's mailboxes with
`native_id = encode_foreign(accountId, mailboxId)`, the same bytes as the
memberships inventory, hydration, discovery and the lifecycle stream emit. A
shared account's rows have `namespace = Shared`,
`owner = PrincipalId(accountId)`, `owner_local_id` = the bare mailbox id, and
the parent re-encoded in the same namespace; the primary's rows are
`Personal` with no owner. A shared account's `Mailbox/get` failure degrades
to a `SkippedScope` naming the account on `ContainerList::skipped_scopes`, so
one unreachable share neither blanks the sidebar nor vanishes silently; a
primary failure fails the call.

A shared mailbox answered without `myRights` is still listed, with a
`SkippedScope` naming its qualified id and a `Protocol(MissingField)` error:
`Container::rights` gates submit and the read-only distinction, and `None`
would read as a protocol with no rights notion. `fetch_mailboxes` asks for
`myRights` by name and RFC 8621 section 2 makes it server-set. Primary
mailboxes are not classified, since rights on the user's own mailbox are not
consulted.

## Settings

Settings use `Identity/get` / `Identity/set`, `VacationResponse/get` /
`set` (id `singleton`) and `Quota/get`. `identity_update` supports name,
signatures and reply-to; default-identity selection is unsupported. Identity
ids are qualified with the Submission account that listed them, and
`identity_update` edits only an identity of that account: one naming another
account or none is a local `NotFound(Identity)`, since a same-id identity of
another account is somebody else's signature. Identity and vacation updates
require an `updated` answer for the requested id, and a missing one is an
unanswered write: an Outlook user must not see settings saved without
confirmation. Identity selection for sending is on
[send.md](send.md#identity-selection).

## Server-side filter scripts

`filters.rs` maps filter primitives onto JMAP Sieve. Typed
`ServerFilterCreate::Rule` / `ServerFilterPatch::Rule` return `Unsupported`.
Filter ids are qualified with the Sieve account that listed or created them,
and update and delete act only on an id of that account; any other is a
local `NotFound(Filter)`, because editing a same-id script of the current
Sieve primary would edit somebody else's rule.

- **`filters_list`** runs `SieveScript/query`, hydrates with
  `SieveScript/get` batched at `maxObjectsInGet`
  (`capabilities::max_objects_in_get`), and downloads each script's blob.
  Each answer is reconciled against the submitted ids; with no per-item lane,
  an unanswered or `notFound` id fails the whole page retryably as
  `Protocol(PartialResponse)` (`error::query_answer`), since a script the
  query named and the get disclaimed is a delete that raced the two calls,
  and a dropped id would read as a deleted filter. Downloads run
  concurrently at `api_request_concurrency` width through `buffered`, never
  `buffer_unordered`, so the first failing script in list order is the error
  returned.
- **`filter_create`** uploads the body as `application/sieve`, creates a
  `SieveScript`, and sets `onSuccessActivateScript` when asked active.
  Draft-14 lets the server ignore an invalid activation reference, so an
  active create whose `created` entry reports `isActive` false or omits it is
  still `Ok(Created)` with a `FilterActivationIncomplete` warning advising a
  refresh: an Outlook user who saved a rule as enabled expects "saved" plus a
  note that it may not be running. It is judged independently of identity,
  so an id-less create whose requested activation was not confirmed carries
  both warnings.
- **`filter_update`** patches name and body (a body uploads a fresh blob
  first); `is_active: true` activates through `onSuccessActivateScript`.
  An activation-only update first reads the target with `SieveScript/get`
  and guards the set with that state, so an Outlook user enabling a vanished
  rule gets `NotFound`; a script already active needs no write, and
  otherwise the set must confirm `isActive: true` for that id. Deactivation
  also reads the target's `isActive` first: an inactive target leaves
  activation alone while still applying name and body edits, and an active
  one uses `onSuccessDeactivateScript` guarded by the read's state, so a
  concurrent activation is a conflict rather than deactivating another
  script. There is
  no automatic retry after `stateMismatch`: preserving concurrent rule edits
  takes precedence over authorizing the patch against a newer ruleset, and
  the caller refreshes and retries. A target in neither read lane fails
  retryably; an explicit `notFound` is `NotFound`. An activation-only request
  submits no update map, so any `notUpdated` entry is a contract violation
  whose diagnostic keeps every unexpected id.
- **`filter_delete`** destroys the id. **`filter_validate`** uploads, then
  calls `SieveScript/validate`, mapping set errors to `FilterValidation`
  diagnostics.

Filter create and update leave only unreferenced server-collected temporary
blobs before the set, so they need no partial-commit producer.

# bifrost-types reference

`bifrost-types` is the protocol-neutral contract crate shared by every
account implementation and by `bifrost-sync`. It contains no transport
and no engine. Protocol crates implement `Account` and
`AccountFactory`; consumers program against the types in this crate.

The shared structured error contract is documented separately in
`reference/error-model.md`.

## Protocol identity

The identity vocabularies describe different domains. `ProtocolKind` is the
set of protocols that mint opaque change cursors; `Protocol` also names
submission and auxiliary APIs and has `Unknown` for unavailable identity.
`From<ProtocolKind> for Protocol` owns their exhaustive conversion here.
Engine-local `bifrost_sync::mutation::ProtocolSalt` is the campaign's
`ProtocolKind` plus a consumer payload, not a parallel per-protocol enum, so
no mapping from the non-exhaustive `ProtocolKind` (and no catch-all salt)
exists. The key and salt do not cross the Account boundary; custom salt
payloads remain available in the engine's `MutationReport::cohort_keys`.

`Provider` names a vendor or vendor API, including the expression language of
`FilterCondition::ProviderExpression`. A vendor expression is not cursor
provenance. `PushSource` identifies a delivery mechanism, including synthetic
coalescing. DAV's private `DavProtocol` selects a closed dialect policy and its
resource kinds; its exhaustive conversion belongs beside that policy.

None of these folds into another. `ProtocolKind` is not `Protocol` restated:
it is the closed set an opaque cursor may name, with persisted cursor tags, so
widening it to `Protocol` would admit SMTP, EWS or `Unknown` as cursor
provenance. `PushSource` is not `Protocol` restated: `Coalesced` has no
protocol, and one protocol can be delivered by more than one mechanism, so its
current one-to-one alignment with protocols is coincidental. `Protocol`
(wire leg) and `Provider` (operator) answer different questions.

`Account::protocol()` is required and names the primary account protocol for
inherited refusals. Implementors can explicitly return `Unknown` when no
identity is available. It does not replace per-error protocol/provider stamps:
Google Calendar and People failures differ from Gmail failures on one account,
and IMAP can compose DAV and SMTP legs. An enterprise user needs the failing
service identified rather than every failure attributed to their mail service.
Cursor provenance likewise remains the source of identity for errors about a
particular checkpoint. A blanket account context would overwrite this evidence.

Cursor and ledger codecs keep their historical protocol tags independently.
Graph is tag 3 in a cursor and tag 6 in a ledger; semantic conversion never
converts those persisted bytes or changes either format.

## Async object-safe surface

`AccountFuture<T>` and `AccountStream<T>` are boxed, `Send`, and
`'static`. `Account` and `AccountFactory` are object-safe and used as
`Arc<dyn Account>` / `Arc<dyn AccountFactory>`. The workspace is
async-only.

`AccountFactory::open(account_id)` creates one live account handle,
returned as `OpenedAccount { account, skipped_scopes }`. The skip lane
names the parts of the account's discovered surface open could not
bring up and left out of the handle - a foreign JMAP account whose
seeding probe failed, an IMAP-composed DAV sub-account that did not
open, a failed Graph delegate-Autodiscover pass - each with its
classified `AccountError`. The lane exists because both alternative
shapes are wrong: failing the whole open blocks the user's primary
mail on someone else's shared mailbox being down (initial attach does
not retry `factory.open`), and skipping silently erases the share for
the session. `Err(_)` from `open` therefore means the PRIMARY surface
is unavailable. Like `Page`, `OpenedAccount` is deliberately not
`#[non_exhaustive]`: every factory constructs it, so a future lane
breaks every constructor.
`AccountFactory::forget_account(&account_id)` releases state a factory
retains for an id across opens (JMAP's method refusal history). It
defaults to a no-op and is called only on permanent removal
(`SyncEngine::remove_account`), never on detach or reopen: a user who
reconnects expects the client to keep what it learned about the server,
and a user who deletes the account expects none of it to survive. A
direct caller must ensure no `open` of that id is outstanding or can
start. Graph and IMAP keep the no-op: Graph's webhook rows are released
by its close path, and a row erased after a failed delete would lose the
server id the next open uses to clean up.
`Account::close()` is idempotent local teardown. It closes protocol
connections and workers. It does not delete durable server-side push
subscriptions unless the provider documents that it does (Graph deletes its
webhook rows); explicit teardown uses `push_unsubscribe`.

`Account::push_restore_scope` tells the provider that a fresh live cursor
was installed. It restores withdrawn coverage and lets the provider clear
push exclusions tied to the prior cursor. Users expect push to resume when
a folder comes back after a restart.

Providers can expose future-only advisory scope wake hints through
`Account::scope_wakes`. Subscribing is local and does no provider I/O.
Hints ask a consumer to bring forward a scope's next sync attempt. They
may be skipped under load or arrive after the scope has moved on, so
consumers still poll normally and apply lifecycle checks to any work they
schedule from a hint.

`Account::defer_changes` lets a provider return a local capacity miss before
an installed change cursor is driven. The default permits the drive. A provider
may record demand in the check, which returns promptly without provider I/O
or a held lease and permits the drive after close. A deferred drive keeps
its position and stays eligible for scheduled polling and scope wakes.

`Account::defer_establishment` is the scope-based check for local capacity
before repair, deferred inventory and cursorless establishment during
reattach. During reattach it runs on the prospective replacement account.
The same local,
nonblocking contract applies. A provider deferring repair of an installed
cursor must let the ordinary drive raise recovery again when capacity
returns.

## Work class

`WorkClass` (`work_class.rs`: `Interactive`, `Live`, `Backfill`) says what a
provider call serves; `WorkClass::priority(account)` is the one rule turning it
and the account priority into an admission priority, used by the sync
engine's lanes and `bifrost-net`'s HTTP queues. The class is ambient: a
thread-local installed for the duration of each poll by `WorkClass::scope` /
`scope_stream` (and for a synchronous call by `WorkClass::enter`), restored on
drop; outside any scope code runs as `Interactive`. It does not cross a spawn.
`ClassedAccount` is a second generated forwarding impl from the same trait
walk as the closing gate: gated and classifying methods are called with the
operation's class installed (the installed class, else `Live`) and return a
future or stream that installs it on every poll; exempt methods and `close`
forward unchanged, so `inventory_resume_stream`'s `Some`/`None` and the
synchronous close are untouched.

## Trace context

`TraceContext` (`trace_context.rs`) is a validated W3C Trace Context, version
`00` only (trace id, parent id, flags, optional `tracestate` of at most 512
printable ASCII bytes; all-zero ids refused). It is ambient the same way as
`WorkClass`: `TraceContext::scope` / `scope_stream` install it per poll,
`enter` for a synchronous call, and it does not cross a spawn. A consumer
installs its own tracer's current context around a call into an account;
`bifrost-net` uses it on eligible exchanges according to the trace policy
in `reference/net.md`. Installing the context authorizes that propagation.
`TraceContext::capture` snapshots the current context
synchronously and restores it on each poll of the delegated future.
`scope_optional` restores saved provenance, including the absence of context.
The engine uses these helpers for one-to-one provider handoffs described in
`reference/sync/observability.md` ("Spans and metrics"). A tracing span alone does not install a wire context.
`TraceContext`'s `Debug` hides the `tracestate` value.

## Closed-account stream policy

The wrapper is `bifrost_types::ClosingAccount`, with its `Account` impl
generated by `bifrost_types_macros::closing_account` (crate
`crates/types-macros`) from the trait declaration. Every trait method carries
an `#[admission(..)]` policy (`Operation`, `classify` for
`inventory_resume_stream`, `exempt`, `close`) and a method without one fails to
compile; `ClosingAccount::EXEMPT_METHODS` lists the live synchronous accessors.
Every provider factory returns the wrapper outermost. A shared generated
wrapper was chosen over per-provider gates and over chokepoint gates (net
builder, IMAP pool checkout, DAV dispatch) because chokepoints are bypassed by
cached-URL discovery, the ManageSieve connection, local validation and
`Unsupported` defaults, up-front DAV batches, and requests already past a check
while waiting on rate admission or a token.

Provider shutdown guards stay as a second boundary and are not redundant:
IMAP send and draft guards run after the send lock, polling EXAMINE also
serves the `ImapPoller` that is not an `Account`, JMAP, Graph and Google push
guards protect registration and lease ownership for already admitted work, and
Google's adapter keeps its initial check and cancellation race so a close
between admission and first poll stays a local refusal rather than an ambiguous
in-flight failure.

Cursor classification stays live after close: after close no provider work is
admitted and no inventory completion is claimed, but a stored ordinary cursor
still classifies `None` and engine establishment installs it locally without
polling a gated method. Fencing that local install is the engine's lifecycle
concern, not the wrapper's.

`ClosingAccount` owns admission and the close signal. A call first polled
when closed refuses before invoking the provider. Admitted futures retain the
provider result, including transmission and partial-commit evidence.

Admitted discovery, inventory (ordinary, resumed and partitioned), changes,
hydration, blob/raw-message, repair and scope lifecycle streams stop on one
`Terminated(AccountClosed)` when closure wins their next poll. Closure wakes
pending readers and drops the provider stream and its caller-owned input;
there is no draining, invented repair outcome or inventory `Done`. Events
already delivered keep their transaction semantics. A provider terminal event
already delivered remains the last event, including after close. An enterprise
user removing an account expects unfinished reads to stop without certifying
coverage they never received.

Bulk mutation streams (`UpdateFlags`, `BulkMove`, `BulkDestroy`) instead drain
provider outcomes, errors and completion, because an enterprise user needs
already committed changes retained rather than concealed by cancellation.
Push streams also drain: the provider owns session cleanup and its terminal
`Failed` or `Ended` event. Draining means continued polling by the consumer,
not a background task or a guarantee that a stalled provider finishes.
Provider shutdown guards remain active inside these admitted streams.
A push caller can supply a scope observer through `PushGate`. Providers
sample before a request and attach the opaque identity to the matching
`ObservedUnitFailed` event. The sync engine uses that earlier identity to
keep a user's restored folder online if an old refusal is delayed. Without
an observer the provider yields `UnitFailed`.

Every bulk door takes a `BulkStop` shared by one submission. Stop fences
admission of new units and wakes the submission. Providers use
`BulkAdmissionGate` to register before taking work, check admission at each
unit's dispatch boundary and stop registered submissions on close. Registration
after close starts stopped. A write already admitted can settle, and the
provider publishes each decided verdict as it becomes available. This lets a
user removing an account see which changes already took effect.
`ClosingAccount` forwards the handle and trips registered stops on close.

`BulkMutationOutcome::Outcome` contains the existing success, failure and
uncertainty lanes. `StoppedBeforeDispatch` carries the requested object ID
when the provider took a target and can prove it never started the write.
This outcome bypasses refusal, retries and recovery. It says nothing about
earlier attempts for that target. The versioned adapter stops pulling outer
targets while allowing the active inner stream to finish publishing.

The sync engine trips the handle on detach, releases its guards and polls
for verdicts for up to one `detach_timeout` independently of provider close
(`reference/sync/lifecycle.md`, "Lifecycle").

## Account trait tiers

The trait is intentionally broad. Its methods group by independent lane as
follows:

| Lane |
|---|
| capabilities, provider metadata, and scheduling controls |
| cursor discovery, lifecycle, classification, inventory, hydration stream, and changes |
| push |
| blob and raw-message reads |
| streaming bulk mutation |
| mail mutation primitives |
| compose, attachment, draft, and scheduled-send operations |
| search |
| containers |
| settings |
| filters |
| contacts and directory |
| calendar |
| typed thread and message hydration |
| provider hooks for thread operations and autocomplete |
| close |

`Account::cursor_selection_changed` classifies a stored cursor against
the current native selection without I/O. Providers return true only
when a scope key still exists but names a different native selection.
The engine fences and re-establishes that scope and records a consumer
rebaseline demand. Cursor decoding errors keep their ordinary recovery
classification. JMAP uses this hook for its primary Type slots.

`Account::cursor_continuity_lost` is its sibling: a pure classifier,
default `false`, answering true for a cursor whose baseline no longer
stands for everything the consumer was told, so no continuation proof can
rest on it. The engine records the verdict on the registry entry, refuses
certificates for it, reopens a repaired scope holding it while an account
rebaseline is owed, and refuses to complete a repair whose rebased cursor
already has it (`reference/sync/rebaseline.md`, "Rebaseline sweeps", continuation
certificates). Graph
answers it for public-folder cursors.

Push, contacts and directory, calendar, filters, and settings are genuinely
independent optional lanes. They are already separated at the behavioral
boundary by `AccountCapabilities`, structured `Unsupported` results, and
default implementations where an implementation can safely be shared.

A supertrait split is object-safe, but does not reduce the cost that motivated
the audit. `Arc<dyn Account>` must retain every lane because this is the single
consumer handle, so `Account` would have to inherit every new supertrait. Each
existing implementation would then be divided into many impl blocks, and a new
lane would still change the main trait bound and every implementor that does not
receive a blanket implementation. Narrow optional traits exposed through
accessor methods avoid that bound, but add one accessor per lane, duplicate the
capability decision at runtime, and make consumers branch between capability
metadata and a second dynamic-trait presence check. Blanket forwarding traits
merely duplicate the 94 signatures and leave additions centralized on
`Account`.

The audited decision is therefore to keep one object-safe trait. The method
count is real but is not currently causing mechanical duplication: optional
lanes have defaults, required sync methods are coupled by engine invariants,
and consumers need one erased handle spanning all advertised capabilities. A
future split should be triggered only if a consumer can operate on a narrower
handle without retaining `dyn Account`; that would remove a dependency rather
than rearrange the same one.

The required protocol surface in `account.rs` covers:

- capability and scheduling controls;
- cursor-scope and membership discovery;
- lifecycle, inventory, partitioned inventory, and changes streams;
- hydration and blob access;
- push subscription CRUD and the in-process push stream;
- bulk mutation primitives;
- compose, draft, search, container, filter, settings, contact,
  directory, and calendar operations;
- typed message and thread hydration;
- graceful close.

`conveniences::AccountConveniences` owns all 11 consumer conveniences, with a
blanket implementation for every `Account + ?Sized`. Import it alongside
`Account` for method syntax on concrete accounts, `dyn Account` and Arc handles.
The separate extension keeps shared product policy out of the provider contract.

Label, starred, replied, forwarded and MDN helpers read `ConvenienceShape`.
Providers declare the primitive and every sentinel value; dispatch never
switches on protocol identity. `set_read` aliases `set_is_read`.

Four provider hooks remain on Account: `move_thread_provider`,
`delete_thread_provider`, `contact_autocomplete_provider` and
`event_autocomplete_provider`. The extension forwards to these so provider
composites and IMAP's delegate routing retain their behavior. Shared hook
fallbacks live in the convenience module: thread operations report their
structured Unsupported operation, while autocomplete requests the first search
page with the caller's limit. Providers override hooks when needed.

## Capabilities

`AccountCapabilities` is the declarative dispatch contract. Important
fields include:

- `cursor_freshness`;
- `push: PushCapability`;
- mutation concurrency, replay safety and reassertion (below);
- batching and rate-limit hints;
- blob-range support;
- protocol expiry hints;
- `pim_methods` for optional compose, contact, calendar, filter, and
  settings methods;
- `filter_rule_shape`;
- `conveniences`, including starred, replied, forwarded, and MDN
  dispatch shapes;
- rediscovery-time foreign namespace discovery
  (`discovers_foreign_namespaces_on_rediscovery`): discovery POTENTIAL, not
  current membership. True iff re-opening the account can surface
  shared / other-user namespaces granted after the last open (the
  account discovers its foreign surface only at open and no provider
  signal rules such namespaces out). IMAP derives it from NAMESPACE;
  JMAP is constitutively true; configuration-driven foreign surfaces
  (Graph, Gmail delegation, DAV) are false. Consumers act on it by
  scheduling `SyncEngine::reattach` at a cadence of their choosing.

Consumers should inspect capabilities before presenting an operation.
An implementation must still return a structured error if an advertised
operation fails or support changes at runtime.

`cursor_freshness`, `blob_digest_pre_download`, `rate_limit_class`,
`quota_signal`, `requires_uidvalidity_recheck`, `historyid_expires_after`
and `delta_token_expires_after` are read by `CapabilityDelta::between`.
Committed engine reattach publishes their changes through
`AccountControl::CapabilitiesChanged`. These fields remain diagnostic snapshot
metadata; they do not drive engine scheduling, retry budgets or cursor
validation. In particular, neither bifrost-net nor the engine derives a
request-rate budget from `RateLimitClass`.

Each provider declares its own `BatchingPolicy` defaults in its capability
snapshot. The shared type specifies no per-provider numeric defaults. Graph
reads its declared `max_items` when batching hydration and mutations.

`PimMethodSupport` remains the published snapshot. Its declaration generates
both its existing fields and `gate(operation, protocol)`, which returns the
canonical `Unsupported(operation)` for a disabled method. IMAP's snapshot
gates consume this helper. Operations without a PIM field are refused by the
helper, so it is not a general Account dispatcher. Provider prerequisites and
the false-direction capability contract tests remain necessary.

The mapping is deliberately not a method/field/operation bijection. `Send`
checks ordinary sending only; `send_as` can be true while `send_message` is
false. `scheduled_send` gates only the `SendRequest::scheduled` request field:
the doors over a send already queued (`cancel_scheduled_send`,
`reschedule_send`, `scheduled_sends_list`) answer for the account that queued
it and map to no flag, so `gate` refuses them and they are called directly;
`directory_enumerate` gates the empty-query path of directory search. Required
Account method declarations, composing convenience defaults and operation
variants therefore remain explicit rather than generating default refusals
from the flag list. A generated refusal would not gate provider overrides or
prove support, and replacing composing defaults would lose behavior.

`compose::classify_send_as_rejection` owns the flag-selected rejection for
Graph and JMAP: unavailable means Unsupported(Send) with SendAsUnavailable;
available but unroutable means Request(Malformed) with the `send_as.mailbox`
field pointer. Protocol identity and provider diagnostic text survive. Routing
and refusal order remain provider-owned, including JMAP's foreign scheduling
and per-share submission checks. An Outlook user should be asked to correct
a mailbox only when that account can send as another mailbox, and a rejected
route must never become a personal send.

`MutationCapabilities::reassertion` is a `MutationReassertion { set_flags,
destroy }`, default off (`MutationReassertion::NONE`). Declaring a door says
it may be reapplied, after a valid observation shows the target unsatisfied,
to the same object: it requires stable, never-reused object identity and a
door whose reapplication converges on the requested state without a second,
different side effect. It authorizes desired-state reassertion only. It is
not replay-token deduplication (`replay_safety`) and supplies no lost-update
guarantee: a reassertion may overwrite a concurrent writer's later change.
Moves have no field and are never reasserted.

## Cursor scopes and memberships

`ObjectType::CalendarEvent` is the single calendar-event domain across Graph,
CalDAV, Google and JMAP. The former `Event` variant described the same objects,
not a separate kind of calendar entry. An enterprise user expects the same
calendar to have one sync identity, including through IMAP calendar composition.
Providers and composed routing therefore use `CalendarEvent` consistently.

Storage writes retain `CalendarEvent` tag 6. The shared scope decoder maps both
historical `Event` tag 3 and tag 6 to `CalendarEvent`; tag 3 is retired for writes
and must never be reassigned. This applies to type and folder-type scopes in
change cursor envelopes, backfill envelopes, ledger coverage domains, error
scopes and engine ledger scope lists. No envelope version changes are needed.
The in-memory checkpoint store keys by decoded `CursorScope` (and partition for
backfill), so both historical spellings become the same key. Downstream durable
stores that index raw encoded scope bytes must also decode and canonicalize
existing keys, or look up both historical encodings, before accessing rows by
the new canonical tag 6. Decoding a row alone cannot migrate an external index.
If both spellings were stored, consumers must reconcile their checkpoints and
coverage debt rather than silently overwriting one row with the other.

`CursorScope` answers where change state advances:

- Gmail: `Account`;
- JMAP: commonly `Type(ObjectType)` or `Query(QueryId)`;
- IMAP: `Folder(FolderId)`;
- Graph and DAV collections: `FolderType { folder, ty }`.

`MembershipScope` answers where an object belongs:
`Folder`, `Mailbox`, `Label`, `Query`, or `Owner(PrincipalId)`. The two enums must not be
collapsed. One account-wide cursor can cover many memberships, and one
object can have several memberships.

`MailboxId` identifies a native mail container. `PrincipalId` identifies its
owner or send-as route; `Container::owner` and `SendAs` carry `PrincipalId`.
These identities remain distinct even when their strings match. An enterprise
Outlook user opening a share expects its owner to stay separate from a personal
folder with the same server id.

`cursor::ScopeShapes` and `CursorScope::{covers, removal_projection}` own the
membership topology exhaustively in this crate. `ScopeShapes::scopes_for`
generates only advertised per-membership shapes that cover the membership.
`MembershipScope::folder_id` is the explicit native Mailbox-to-Folder bridge;
`canonical` supplies container index keys; `same_container` supplies the same
identity comparison for readback and removal
consumers. Owners never cross that bridge or generate lifecycle folder cursors.
They are annotations covered generically by account-wide cursors only;
a narrow owner hint needs provider knowledge and otherwise uses the engine's
existing unknown-membership fallback. No owner is inferred from an opaque
folder string. Mailbox memberships admit Email/Mailbox/Thread types; labels
admit Email/Thread. Folder and query memberships carry no object type,
so a type-wide cursor conservatively covers them. A type cursor cannot claim
an owner: JMAP primary Type(Email) and foreign-account folders coexist, and
linking a foreign owner to the primary cursor would miss its changes.
Removal projections destroy objects for account/type scopes and remove canonical Folder/Query memberships
for narrow scopes. Compare a canonical Folder removal with native mailbox
membership using `same_container`.

`ChangeCursor` combines a scope, protocol-tagged opaque server state,
an optional progress marker, and an outer envelope version. The outer version
comes from `CHANGE_CURSOR_ENVELOPE_VERSION`; `validate_envelope` is the gate the
engine applies before dispatching a stored cursor to a protocol account, and it
is a strict equality check, never a range. Migration of an older persisted
layout belongs entirely to `wire::cursor`'s envelope decoder, exposed through
`bifrost-sync`'s storage API, which stamps the current version on the way out.
Direct account consumers can call `bifrost_types::wire::cursor` without the
engine. Store the whole `Checkpoint::Change` envelope with the owning account
and scope, alongside the durable changes it acknowledges. The codec docs
describe how to resume and when to re-establish the scope.
A `ChangeCursor` a protocol crate is handed is always at the layout that crate
compiles against. `ChangeCursorEnvelopeMismatch` reports `expected` and `found`.
`OpaqueChangeState::envelope_version` is `PayloadVersion`, while the outer
change cursor and backfill checkpoint use `TraitEnvelopeVersion`. Their private
representations prevent substituting one version axis for another. Change and
backfill deliberately share their outer storage layout and version axis.
`OpaqueChangeState::open` validates the expected protocol and exact payload
version before a protocol decoder reads bytes. `CursorDecodeFault::builder`
owns the recovery policy described in `reference/error-model.md`; providers
supply only fault identity, operation, scope and diagnostic decoration.
The engine calls `Account::establish_initial_cursor` when a scope needs a
cursor before streaming changes. Providers must support repeated calls for the
same account and scope, including cursorless reattach, establishment retries
and scoped restarts. Usable state captured at account open can serve as the
delta origin. `CursorEstablishment` is either `Ready(ChangeCursor)` or
`EstablishViaInventory`. In the latter case the terminal inventory
`Done` event carries the new change checkpoint.

## Stream vocabulary

`SyncEvent<T>` is the common stream protocol:

- `Batch(Batch<T>)`;
- `Progress`;
- `Warning`;
- `Done(Option<Checkpoint>)`;
- `Terminated(AccountError)`.

A batch carries items, page-boundary metadata, wire observations, and
an optional checkpoint. The item set and checkpoint are one consumer
transaction. A checkpoint must not be persisted unless the matching
items were persisted. `PageBoundary::Partial` carrying a checkpoint is the
one combination that cannot describe such a transaction, and `try_new` /
`validate_boundary` name it on both `Batch` and `InventoryBatch`
(`BatchBoundaryError::PartialCarriesCheckpoint`).

`InventoryBatch::removed` names objects removed from the inventory scope.
Entries, removals and the accepted checkpoint form one consumer transaction.
Folder and query removals remove membership; account and type removals destroy
the object. The constructor and `lift_complete_walk` initialize this lane empty;
providers with inventory tombstones fill it explicitly. `ObjectChangeKind::Updated`
is an upsert for both known and unknown ids; `Created` is an optional precision hint.

`Change::Observed(Observation)` is a provider's read of one object (`id` and
`fingerprint`) yielded by `changes_stream` beside the cycle's changes. It is a
hint, not a change: no row creation, no edge write, no destroy cancellation, no
rebaseline sweep entry, and an id the consumer does not hold is ignored. The
consumer compares the fingerprint against the one on the hydration result it
last applied for the id, treats a held state without one (or whose displayed
flags a `FlagsOnly` result or its own write changed since) as unknown, and
re-reads on any difference. It compares at the apply boundary, so a read of the
id still in flight is compared when it lands, and a consumer persisting the
cycle's checkpoint finishes or persists the outstanding re-reads with it. It
exists for value-compare change detection, where a state that moved and moved
back compares equal to the provider's baseline while the consumer still shows
the intermediate state; the EWS public-folder scan emits it (an Outlook user
expects the read state they see to match the server's). The engine forwards it
on the live path like an `ObjectChange`; the caller-built delivery doors do not
refuse it, since it carries no authority.

An inventory page or completion carries a `PageCheckpoint` rather than an
`Option<Checkpoint>`: `None`, `Advance(checkpoint)`, or `Withheld(Option<..>)`.
The variant is a function of the coverage beside it - `Withheld` exactly when
that coverage holds a checkpoint barrier - so a barrier page cannot be read as
an ordinary advancing one, which an `Option` could not prevent: it could not
tell "no checkpoint" from "a checkpoint the barrier forbids". `PageCheckpoint::new`,
`InventoryBatch::try_new` and `InventoryCompletion::new` derive the variant; a
literal that disagrees is `BatchBoundaryError::CheckpointDisagreesWithCoverage`
from `InventoryBatch::validate_boundary` or `InventoryCompletion::validate`. The
only way to take a position is `accepted(barriers_waived)`, which makes the
caller state whether an operator waived the barriers; `offered()` ignores the
barrier and is for diagnostics only.

`try_new` is a convenience, NOT a gate. `Batch`'s fields are public and stay
public - every protocol crate constructs one literally, and making them
private would delete published fields - so an implementor can always build
the nonsense shape without touching the constructor. The invariant is
therefore enforced where it can be: `bifrost-sync` validates every batch and
inventory completion it receives at the account boundary and, on a violation,
terminates the scope with a classified `Internal(AccountContract)` whose
recovery is `InternalFailure` - the `Account` implementation minted the shape,
so the provider is not blamed. That class is terminal, so the engine stops the
scope and publishes `SyncEvent::Terminated` instead of re-polling the
unchanged cursor forever. A guard that only refuses the batch would trade a
nonsense state for a silent non-progressing scope.

`ScopeLifecycleEvent` carries created, renamed, and deleted membership
events, `Polled` after a fully successful poll and state commit, or a
structured termination. Providers own successful poll cadence and end on
their first failure; engine reconnect backoff resets only on `Polled` or
a lifecycle change, and carries its count across account replacement.

Consumer controls and injected push ingress belong to `bifrost-sync`, which
exports `Control`, `DurableCheckpointSet`, `InvalidationSink`, `SinkPush`,
`WatchEvent`, `AccountControl`, and `PauseReason`. There are no compatibility
re-exports here. `Checkpoint`, `Partition`, `Priority`, `InvalidationHint`,
`HintPayload`, and `PushSource` remain shared protocol and transport vocabulary
in `bifrost-types`; protocol push sessions yield `PushSessionEvent`.

### Inventory ranges and completeness

Every range in `InventoryPartition` and `CoverageCoordinate` is half-open,
`[from, to)`. `Uid` and `UidRange` used to be inclusive while `Time` and `Page`
were not; one enum with two conventions is an off-by-one magnet for every
implementor, so `Uid` is now half-open like the rest. Its endpoints are `u64`
so that an exclusive end of `u32::MAX + 1` is representable; the UID values
themselves remain `u32`.

A completeness claim always names its extent. `InventoryCompletion::complete`
and `InventoryCoverageReport::complete` take a `CoverageDomain`, not a
`CursorScope` - there is no scope-only shortcut anywhere in the crate, because
a partition walk that passes `CoverageDomain::full(scope)` discharges the
coverage debt for the whole scope on the strength of having enumerated one
window of it. `unsupported_inventory_stream` accordingly emits only
`Terminated`; a refusal proves nothing and now claims nothing.
`CoverageOutcome::Degraded` carries `NonEmptyInventoryObligations`, so an empty
ledger is represented only as `Complete`; `InventoryCoverageReport::degraded`
funnels through the same rule.

An `InventoryCompletion` also DECLARES whether the enumeration continues past
its partition: `PartitionEnd::Exhausted` or `MoreBeyond`. An open-ended page
walk stops on the declaration and never on an entry count, so a short or empty
window says nothing by itself. A whole-scope walk is `Exhausted` by definition.
`lift_complete_walk`, for producers whose `SyncEvent` stream cannot declare, is
the one place that infers it: `Exhausted` for a whole-scope domain, and for a
partition domain exactly when the stream yielded no entry at all.

`Fingerprint::flags_hash` is produced by `canonical_flags_hash` and by nothing
else. Producers with no flag set pass an empty iterator (the empty set has a
defined, non-zero hash) rather than hard-coding `0`; producers of objects with
tracked state but no flags encode that state as `key=value` pseudo-flags. The
value is comparable within one provider and object namespace only.

An inventory representation is "changed" when ANY field of `InventoryEntry`
differs: id, membership set, blob id, fingerprint, thread id, message id,
references, or in-reply-to. `InventoryEntry::differs_from` is the canonical
comparison. Its exhaustive destructuring forces a decision for every new field.
Membership order and duplicate memberships do not change the set. Size lives
only in `Fingerprint::size`; Graph leaves it absent. Comparing `Fingerprint` alone is insufficient: JMAP mailbox
membership can change without keyword state changing.

Consumers receive entries as `Change::Inventory` on the sync engine's walk
pages. The variant is engine-only (a provider's `changes_stream` never yields
it) and is an observation at walk time with no freshness claim;
`reference/sync/stream.md` ("Inventory entries") states what a consumer may and may
not do with it.

## Mutation outcomes

`Flag` owns flag identity and retains the original spelling for provider writes.
`FlagSet` uses that identity for membership, equality, insertion and set
operations; iteration yields immutable `Flag` values, preserving both spelling
and identity through collection and cloning.
`FlagOp`, `HydratedObjectKind::FlagsOnly`, `Message::flags` and
`Account::flag_target` all carry `FlagSet`. The single-keyword Account door
and filter set/clear-keyword actions carry `Flag`.

Ordinary keywords compare ASCII-case-insensitively, so `\Seen` and `\SEEN`
occupy one member. `Flag::literal` explicitly preserves opaque provider identity;
string prefixes never select an identity rule. Synthetic Gmail label tokens
use this constructor and retain exact spelling, including opaque ids and
advisory names; the provider judge still resolves renamed labels by id. Graph category flags, including their `category:` prefix, compare
ASCII-case-insensitively while retaining the category name sent to the provider. These rules preserve the
providers' existing write vocabulary: an enterprise Outlook user must not edit
a distinct label because its opaque id differs only in case. Fingerprinting, validation
and generic read-back use this same identity. Gmail label fingerprints now
distinguish case-only label changes; previously persisted fingerprints can
therefore produce a one-time update without requiring cursor migration.

`FlagOp::validate` is the account-boundary guard for flag mutations. Empty
add/remove deltas and an entirely empty patch are invalid; `Set(empty)` means
"clear all flags". A patch may not name the same flag in both sets under
`Flag` identity. Invalid operations are caller errors and must
be rejected before provider I/O.

`Account::flag_target(target, observed, op)` judges one complete `FlagsOnly`
observation against a flag operation and returns a `FlagTargetState`:
`Satisfied`, `Unsatisfied`, or `Indeterminate`. It is pure and judges in the
provider's own write vocabulary; a token the write does not model or the
observation cannot see is `Indeterminate`. The default is
`flag_target_state`: an invalid operation is `Indeterminate`, and flag
identity comes from `Flag`, so `Set({"\Seen", "\SEEN"})` equals an
observed `{"\seen"}`. Providers whose write translates flags override it.

The judge relies on a `get_stream` contract: a `FlagsOnly` success carries
the object's whole flag state. When a provider cannot establish that from
the response, the item is a per-item `Failed(Protocol(MissingField |
ParseFailed))`, never an empty set. A wire that legitimately omits an empty
flag collection (Gmail's `labelIds`) reports the empty set it means.

`HydratedObjectKind::FlagsOnly { flags, version }` also carries a
`ServerVersion` read from the same response as `flags`, so a consumer
refreshing flags before a caller-versioned flag write
(`bulk_set_flags_if_version`) needs no `Metadata` read. `version` is a
precondition for exactly the flags returned, or `Unavailable`: JMAP returns
the `Email/get` `StateAt`; IMAP a `ModSeq` only when MODSEQ was fetched with
the FLAGS (CONDSTORE mailbox); Graph REST the `@odata.etag` (else change-key)
validator its Metadata fingerprint uses, and only for completely validated
flags (the body-projection degrade arms carry `Unavailable`); Gmail and Graph
EWS public folders `Unavailable`, since no caller-versioned flag door
enforces their versions. A version is never reported beside flags it cannot
be proven to guard, because an enterprise user's flag write admitted against
a state they never saw is a silent lost update.

Batch and streaming mutations use the same closed three-lane model:

- succeeded;
- failed;
- uncertain.

Outcome envelopes carry their key as a type parameter: `ItemOutcome<T, K>`
(default `K = ObjectId`), `BatchSuccess<T, K>`, `BatchFailure<K>`,
`BatchUncertain<K>`, and `BatchOutcome<T, K>` (collected defaults use
`K = BatchItemId`). Streaming hydration and mutation methods return keys that
are the requested `ObjectId`, preserving qualification rather than using the
hydrated object's id or a string conversion. Campaigns validate membership in
the current submission before processing any outcome. Collected reaction reads
also use `ObjectId`. Push subscriptions use `SubmissionIndex(usize)` so repeated
scopes have distinct positional keys. Only caller-minted Vec batches use
`BatchItemId(String)`.

`BatchOutcomeBuilder::finalize` enforces that every submitted key of type `K`
appears exactly once, counting repeated ids as repeated
submissions. A whole-operation `Err` means
nothing was transmitted. `Ok(BatchOutcome)` means every item is
accounted for. `BatchOutcome::iter()` follows stable builder push order.
Consumers correlate by the outcome's `item` key. `ItemOutcome::Uncertain` means the write may have landed
and must be read back rather than replayed blindly.

`AccountOperation::is_idempotent` is the default retry input for the error
model. Absolute-state writes are idempotent. Sends, creates, moves,
destroys, uploads, and other side-effecting writers are not. A producer
can narrow it per request with `idempotency_override(false)`: bifrost-net
does so when a request whose replay policy forbids replay may have
committed. The operation table alone, never the override, decides whether
`PartialResponse` also carries `DedupeByClientId`: it must be non-idempotent
and `AccountOperation::reconcile_dedupes_by_client_id`, which is false for the
destroy and relocation families (`reference/error-model.md`).

## Paginated results

`PageCursor` (`page.rs`) is the opaque continuation type for `Page::next_cursor`,
all page-taking `Account` methods, and the search/contact/calendar request
shapes. It is distinct from bytes, change cursors and inventory progress.
Consumers pass it back to the same surface; `as_bytes` / `into_bytes` and
`from_bytes` support storage, and transparent serde preserves the byte-array
representation. Debug output reports only its length. Restoring bytes does not
validate them: the owning provider does that when resuming. Each provider
versions its own payload and decides what a cursor is bound to (the query,
the folder scope, the owning account, a pinned query state); that binding is
stated in the provider's reference. Cursor refusals through
`AccountError::invalid_page_cursor` tell callers to restart the page walk
without clearing durable account state.

- CalDAV and CardDAV bind the cursor's walk digest to the absolute
  `current-user-principal` URL resolved at account open.
- Graph checks the version 2 envelope's `owner`, which identifies the API
  base, authenticated user and factory mailbox route and its resolved mailbox.
  Exchange public-folder cursors additionally bind to the handle that minted
  them through a per-handle nonce.
- JMAP binds mail search and contact and calendar page cursors to the native
  `accountId` queried, including for walks on the primary account.
- IMAP mail search cursors carry the folder, UIDVALIDITY and UID, with no
  account identity. For folders with non-sticky UIDs, they also carry the
  generation of the retained selection and can resume only in that selection.
- Google cursor envelopes (`google-page-3`) bind the operation and page token
  to the minting account owner and the walk criteria. The owner combines the
  case-folded mailbox address from Gmail `getProfile` at account open with
  the Gmail, People and Calendar API bases. The criteria are the emitted
  `q` for Gmail thread and message search, the calendar and range window for
  Calendar range reads, and the calendar ID or cross-calendar mode, query
  and `include_cancelled` for event search. Contact listing binds the corpus
  and any group filter, contact search binds the query and group filter, and
  directory search binds the query and wire page size. A cursor mismatch
  returns `invalid_page_cursor` before any I/O.

A zero `limit` on any search surface (mail thread and message search,
contact search, directory search and event search, public folders included)
means "stop here without searching", on every provider: the call ends the
walk with the empty terminal page (no items, no cursor, no
`estimated_total`, empty failure lanes) after every LOCAL check has run -
capability gates, cursor decoding and its binding to the walk, filter
compilation, routing snapshots - and before any request. Live state is not
consulted (an IMAP folder's UIDVALIDITY, a JMAP `queryState`), so a
zero-limit page makes no claim that its cursor would still resume. A caller
asking for no results gets none: flooring to one served a row it declined,
and refusing turned a harmless request into a client bug. Google directory
search accepts a zero-limit cursor for the same query and any valid wire
page size for that query. Range reads are not search surfaces: Google
Calendar range reads refuse a zero limit as `Request(Malformed)`, since an
empty final range page is coverage evidence.

`Page<T>` (`page.rs`) is the envelope `search_messages` and the other paged
list surfaces return, and the core of `search`'s `ThreadSearchPage` (below): `items`, an opaque protocol-owned
`next_cursor`, an optional `estimated_total`, and two degradation lanes
with distinct namespaces. `failed_ids` names RESOURCES (item-namespace
native ids) the provider fetched but could not materialize.
`skipped_scopes` names SCOPES a multi-scope walk quarantined instead of
visiting - each `SkippedScope` carries a mandatory `ErrorScope` (which
scope went unsearched) plus the classified `AccountError` that caused the
skip (for Graph, a shared mailbox whose delegate access was revoked:
terminal `NoPermission`). A skip entry is advisory - the walk continued
and `items` remain valid - but absence of results from a skipped scope is
not evidence of absence. `truncated` (false at every constructor) says a
provider result limit cut this page's results short with no continuation
for the cut part, so a terminal page is not necessarily exhaustive. It can
coexist with `next_cursor` (Graph search sets it on the page where one
mailbox hit the `$search` ceiling while the walk continues into the next), so
a consumer ORs it across a walk's pages; a later page cannot recover what an
earlier one capped. It is independent of both degradation lanes
(`reference/error-model.md`, "Page completeness"). Both `Page` and `SkippedScope` are deliberately
NOT `#[non_exhaustive]`: protocol impls construct them directly, and a new
lane must break every constructor so each one answers the new question
instead of silently defaulting it.

`ThreadSearchPage` (`page.rs`) is what `Account::search` returns: `page`, a
`Page<ThreadId>`, plus `unplaced`, a list of `UnplacedHit { id: ObjectId,
error: AccountError }` for confirmed matches the provider could not place in
a thread (a JMAP email without `threadId`, a Graph message without a usable
`conversationId`). `id` is owner-qualified exactly as `search_messages`
returns it, `error` is a `Protocol(ContractViolation)` scoped to that
message, and entries are deduplicated by message id in walk order. A hit
there is a known match a UI can show as a lone message; it is not a
`skipped_scopes` entry (a skip means results there are unknown) and not
`failed_ids` (that lane is in the thread namespace). Failing the page
instead would withhold its good threads and continuation, letting a server
that keeps returning the hit block the rest of the walk. A page whose every
hit is unplaced is a success with empty `items` and whatever continuation the
walk earned. It is a separate envelope rather than a `Page` lane because the
question never arises on any other paged surface; IMAP and Google always
place every hit (`ThreadSearchPage::placed`). Neither type is
`#[non_exhaustive]`, for the same reason as `Page`.

`SkippedScope` is the shared degradation vocabulary, not a search-only
one. Two sibling envelopes reuse it under the same
not-`#[non_exhaustive]` rule: `OpenedAccount` (`account.rs`), the
`AccountFactory::open` result described above, and `ContainerList`
(`container.rs`), the `containers_list` envelope pairing the
materialized containers with the namespaces a multi-namespace
enumeration skipped instead of listing. In all three the skip is
advisory - the returned data remains valid - and the classified error
lets a consumer distinguish a transient outage (a retry or reopen
heals it) from a revoked grant.

## Provenance and container vocabulary

Identifiers are typed newtypes. `Container`, `Label`, and related
values preserve provider-native provenance. Convenience dispatch reads the
account declaration for the provenance wire kind:

- Gmail engine labels route through label membership;
- Graph categories route through category mutation;
- JMAP and Graph native container ids route through container
  membership;
- keyword-like shapes route through keyword mutation.

`Container::native_id()` borrows the native string from its private
provenance, so there is no independently mutable duplicate. `provenance()`
reads the metadata and `with_provenance` replaces it together with the native
id. The public `kind` remains a presentation classification, independent of
`provenance().kind`, which records the wire classification. A consumer can
present a native label as a folder without changing its protocol identity.
`Container::new` retains its existing arguments and every metadata builder.

Graph declares its reserved `"$flagged"` category sentinel in its own
capability builder. Gmail declares its `"STARRED"` membership id there too.
The shared crate forwards these values without knowing their native meaning.

## Hydration and blobs

`Projection` controls bulk `get_stream` hydration. Typed
`HydrationProjection` drives single-message hydration.
These selectors deliberately remain distinct: the bulk result can be flags,
inventory metadata or MIME bytes, while every typed projection returns a
parsed `Message`. Combining them would admit flags-only and metadata requests
with no corresponding parsed-message result, or require a second selector to
recover the distinction. The object-safe stream chooses its projection at
runtime; flag and move read-back still check `HydratedObjectKind` before treating
a result as state evidence. A mismatched kind leaves that state unresolved.

`Message::memberships` uses `Vec<MembershipScope>`, exactly as inventory does:
Gmail labels remain `Label`, primary JMAP mailboxes remain `Mailbox`, and IMAP
and Graph folders remain `Folder`. Foreign JMAP mailboxes use qualified
`Folder` memberships plus `Owner`; shared IMAP messages retain their discovered
`Owner` annotation too. Parsed reads and thread hydration preserve these
identities so opening a message cannot move it into a different mailbox view
or conflate a shared folder with a personal folder. Consumers use
`MembershipScope::same_container` to compare placement with typed destinations
instead of inferring a provider from an untyped container string.

`HydratedObject`, `Message`, and `ThreadHydration` keep parsed content
separate from inventory and change signals. `HydratedObject::blobs` remains
the engine-side `BlobHandle` shape. User-facing `Message::attachments` uses
`MessageAttachment`: `AttachmentSource::Blob` is an on-demand provider
handle, `AttachmentSource::Inline` is decoded RFC 5322 content already
carried by a hydration response, and `AttachmentSource::None` is metadata
from a provider with no redeemable attachment handle. `Message::incomplete`
marks a parser-limited body or attachment so consumers do not present a
prefix as a complete message.

Three unrelated "attachment" families live in this crate and only the naming
suggests kinship:

- `compose::AttachmentHandle` / `compose::AttachmentInline` - OUTBOUND, what a
  caller hands the serializer to send.
- `hydration::MessageAttachment` / `AttachmentSource::Inline` - INBOUND, what a
  hydrated `Message` carries to a consumer.
- `bifrost_mime::DecodedAttachment` - the MIME selector's intermediate
  attachment representation (in the `bifrost-mime` crate, see
  `reference/mime.md`), which consumers can project into `MessageAttachment`.
  It knows nothing about blobs.

`AttachmentInline` and `AttachmentSource::Inline` are not related.

`Message::draft_parts` lists removable stored occurrences separately from
`Message::attachments`. Each `DraftPart` describes an attachment or a named
inline resource and includes its opaque `AttachmentPart` reference. An empty
list means hydration established no removable occurrence. Only JMAP fills
the list, when full hydration identifies removable parts of an editable draft.

Pass the reference back to the account that issued it. On JMAP it binds the
qualified Email id and `partId` to a witness of the blob id and ordered
header fields. The editor compares the witness exactly. Hydrate the
replacement draft to obtain fresh references after a save replaces it.
See [JMAP's part selection and edit rules](jmap.md#pim-primitives-and-conveniences).

Blob methods return byte streams. `open_blob_range` is only usable when
advertised by `blob_range`; `open_raw_rfc822` returns verbatim
server-assembled message bytes.

Address-list parsing, header decoding, the MIME parser and the outbound
renderer live in `bifrost-mime` (`reference/mime.md`), which depends on this
crate. `compose::Address` stays here as contract vocabulary; the parsers that
produce it are `bifrost_mime::parse_address_list` and
`parse_address_list_checked`.

## File map

```
crates/types/src/
  lib.rs              public module and re-export surface
  account.rs          Account, AccountFactory, OpenedAccount, provider hooks
  conveniences.rs     AccountConveniences and shared hook defaults
  capabilities.rs     declarative feature and dispatch shapes
  cursor.rs           cursor scope, membership scope, cursor state
  cursor/topology.rs  coverage, container identity, lifecycle shapes, removals
  events.rs           SyncEvent, Batch, Checkpoint, Control, push hints
  push.rs             lanes, sessions, stop, maintenance gate, pacing and lease
  coverage.rs         inventory coverage domains, reports, obligations
  mutation.rs         mutation targets, flags, labels, fingerprints
  repair.rs           inventory repair requests and terminal outcomes
  hydration.rs        projections and hydrated object vocabulary
  blob.rs             blob handles, byte ranges, range support
  container.rs        containers, labels, roles, provenance,
                      ContainerList skip-lane envelope
  compose.rs          send and draft request vocabulary
  account_compose.rs  account routing, discovery fan-in and capability projection
  search.rs           message search requests and results
  filter.rs           server-filter model
  settings.rs         identities, vacation, quota
  wire/               versioned storage codecs and shared byte primitives
  contact.rs          contacts and address books
  directory.rs        directory search and groups
  calendar.rs         calendars and events
  cloud.rs            hosted attachment vocabulary
  ids.rs              typed identifiers
  page.rs             Page envelope + SkippedScope skip lane
  error/              structured error, recovery, batch, warning model
```

## Caller versions on bulk mail

`MailMutationTarget { id, expected_version }` carries an independent optional
`ServerVersion` for each target. The `Account` methods
`bulk_set_flags_if_version`, `bulk_move_if_version`,
`bulk_move_from_if_version` and `bulk_destroy_if_version` take `self: Arc<Self>`
and a stream of these targets, plus the stop handle and operation arguments
of their unversioned counterparts. Cohort correlation and idempotency keys
belong to `bifrost-sync`.
The versioned methods submit targets independently with bounded memory and
backpressure; callers that do not need preconditions can retain bulk batching
through the existing methods. Each pulled target gets its own outcome, local
refusals do not poison siblings, and a terminal error stops further admission.

`MutationConcurrency::ExpectedVersion(VersionedDoors)` names `MAIL_SET_FLAGS`,
`MAIL_MOVE` and `MAIL_DESTROY` separately from contact and event update/delete
and event RSVP. `VersionedDoors` is a private-bit set built from named constants
with `union`, queried with `contains` and `is_empty`. `VersionedDoors::NONE` is
the sole no-door value; there is no separate concurrency `None` variant.
Providers may apply their own guards independently of the advertised
caller-version doors. An advertised door may still refuse a compound form
that cannot preserve one native atomic guard.
Unsupported version kinds are refused; a stale supported version is a
`ConcurrencyConflict`. No supplied version is refreshed and retried silently.

`MutationConcurrency::gate_version(operation, expected_version, protocol)`
admits absent versions and refuses supplied versions for unadvertised doors.
IMAP and Graph bulk flag writes apply it per target before token admission or
I/O, retaining unguarded siblings. A successful gate does not validate token
kind or implement a wire precondition. The trait's versioned defaults must
still refuse every supplied version: metadata cannot supply a missing guard
implementation. The engine dispatches caller versions to the provider rather
than rejecting a whole mixed batch from this snapshot.

IMAP accepts caller MODSEQ for single-STORE flags. Graph accepts caller ETag for
message PATCH. JMAP accepts caller account Email state for flags, move and
destroy (`bulk_move_from_if_version` ignores `source`, as the unversioned
JMAP move does); an unrelated account change can also
reject that state. Google mail and the standalone DAV accounts refuse supplied
bulk mail versions. An absent version uses the existing mutation behavior.

`event_rsvp_if_version(event, status, expected_version)` defaults to local
refusal for a supplied token and delegates to ordinary RSVP for `None`.
Google Calendar enforces the caller ETag on its attendee PATCH. CalDAV RSVP
sends a scheduling reply before a local resource PUT, so it cannot promise
one atomic caller precondition for the whole operation and refuses tokens.

## Acknowledged creates

`created.rs` exports `Created<T>`, the success of the five create doors
(`draft_create`, `container_create`, `filter_create`, `contact_create`,
`event_create`). Holding one means the server acknowledged the create; the
identity is a separate fact (`id() -> Option<&T>`). Uncertainty stays in
`Err`. Private fields and two constructors keep the invariant that an
unidentified create carries a `WarningKind::CreatedWithoutIdentity` warning
saying why; `with_warning` adds advisory warnings to an identified create for
an ancillary leg that degraded, or for advice the server attached to a
successful create: `WarningKind::FilterActivationIncomplete` (a filter saved
whose activation was refused or never confirmed; the activation leg's error
attached, no claim about the resulting active state) and
`WarningKind::ServerAdvisory` (the server completed the request with advice of
its own, such as Sieve compiler warnings, its text in `protocol_detail`).
IMAP ManageSieve produces both; JMAP's filter create also produces
`FilterActivationIncomplete`. Provider boundaries validate the native id
(absent or empty means unidentified) before wrapping or joining it.

`updated.rs` exports `Updated`, the success of `filter_update`: the server
stored the edit, and its warnings (the same `FilterActivationIncomplete` and
`ServerAdvisory` kinds, in the order they happened) say what did not go to
plan after that. They are advisory, never an instruction to repeat the edit.
IMAP ManageSieve is the producer; JMAP and Graph return it empty.

`updated.rs` also exports `ContactUpdated`, the success of `contact_update`:
the edit was stored, and `id() -> Option<&ContactId>` is the contact's id
afterwards, which a provider may have changed (a Graph or CardDAV move, a
Google People profile link). The consumer adopts it before addressing the
contact again. It addresses the contact through the account but is not
promised byte-equal to a later sync key (a DAV href may be spelled
differently), as with `Created`. Private fields keep the invariant that an
unidentified update carries a `WarningKind::UpdatedWithoutIdentity` warning:
the server stored the edit without naming the contact afterwards, which is
still a success, never an instruction to repeat it.

`event_update` returns `EventUpdated` with the same contract. Its
`id() -> Option<&EventId>` gives the id that addresses the event after the
update, including a new URL after a CalDAV move or a new composite id after a
Google Calendar move. An Outlook user can keep working with the event
immediately. A completed update without a usable id carries
`UpdatedWithoutIdentity` and leaves identity discovery to sync. The engine
passes the id and warnings through unchanged.

## Partial write effects

`error/partial.rs` exports PartialCommit, PartialCommitBuilder, PrimaryLeg,
Step, StepOutcome, Compensation, CompensationOutcome, StepId, StepEffect,
StepReplay, Application, StepTargets, TargetCorrelation, TargetRef, TargetRole,
OperationPlan, Prerequisites, PlannedDirective and ReplaySafety, plus the export shapes
PartialCommitTelemetry, PartialCommitExport, StepExport and CompensationExport,
from the error module and crate root.
AccountError exposes the record, failed-leg recovery and per-leg throttle
observations. The builder validates application and compensation evidence before
freezing the derived operation plan. Telemetry and support tiers export the
record at their respective consent levels; see `reference/error-model.md`.

`StepTargets::correlation` can record a client-chosen lookup value for a
target whose server identity is unknown. `TargetCorrelation::MessageId`
stores the bare Message-ID used for the write. A match locates a candidate,
and a miss leaves the outcome unresolved. Correlation leaves replay safety
unchanged and appears only in the consented target export.
See [Partial commitment](error-model.md#partial-commitment).

`push.rs` defines normalized `BackoffPolicy` values for engine-owned pacing.
Its const constructor preserves the one-millisecond floor and raises a smaller
maximum to the initial delay.

## Push sessions

`PushSubscription` keeps its handle and outcome ledger private. `new` validates
that a handle exists exactly when the succeeded lane is nonempty;
`all_succeeded` uses the same gate. `handle()` and `outcomes()` borrow the
values, and `into_parts()` returns both owned values. Rebuilding a modified
result goes through `new`, so coverage cannot drift from the handle.

`Account::push_lanes` declares independent Connection or Registration slots.
`effective_push_lanes(&dyn Account)` is the shared availability decision:
`PushCapability::None` yields no lanes; every other capability uses the declared
list unchanged, including an empty list. Lane kind owns session delivery;
the capability's provider variants remain metadata. Health, supervision and
subscription carry-over all use this decision, so an enterprise user is never
shown push coverage for a lane that cannot run. Reattach tears down old
subscriptions without recreating them when the replacement has no effective
lanes; polling continues to cover its scopes.
`push_stream(lane, stop, gate)` drives one re-runnable session: establishment
is separate from demonstrated `Healthy` progress, all failures reach the
engine, and each terminal event follows cleanup. `LaneLease` enforces one
live driver per lane. Every provider runs its session body through
`leased_push_session`, which claims the lease on first poll and, on the
terminal item (`Failed` or `Ended`; `UnitFailed` is not terminal), drops the
body and then the lease BEFORE returning the item: a consumer may keep an
ended stream while it opens the replacement session, and that replacement must
not fail "already driven". A body's async cleanup (an IMAP LOGOUT) therefore
finishes before it yields its terminal item. Invalid and concurrently driven lanes fail with an
Internal(AccountContract) error. Direct consumers must drive and pace every
lane; subscribe only registers coverage. Registration maintenance checks
`PushGate` before each request and retains committed gap obligations in
account state until yielded. Effects needing to survive drop run in
account-owned tasks or actors. SessionStop resolves on explicit stop or
stopper drop. `bifrost-sync::WatchEvent` is the external receiver-to-sink
vocabulary.

`ContainerRights::may_share` reports authority to change folder sharing. JMAP
projects `mayShare`, IMAP projects ACL administration, and EWS EffectiveRights
leaves it unknown. `PushCapability::Webhook` describes Graph webhooks; EWS
streaming uses `InProcess`.

## Calendar times and range guard

`EventTime` is immutable parsed state. `EventTimeKind` distinguishes a civil
Date, a Floating local date-time, a Zoned local date-time with a retained
provider timezone, and an Offset instant. `parse(value, timezone)` refuses
missing or malformed input; `From<Date>`, `From<DateTime>` and `From<Timestamp>`
also construct valid bounds. `value()` retains the original spelling, including
offset and fractional precision; `timezone()` retains unknown provider TZIDs.
`kind()`, `instant()` and `local_datetime()` read the parsed state without
repeating provider-local shape grammars. A named timezone is an annotation,
not proof that the local time resolves uniquely in an IANA database: parsing
never resolves one.

A zoned wall clock can also carry the instant it names, attached by the
provider that resolved it: `resolved_in(zone)` attaches the compatible
resolution (a fold takes the earlier pass, a gap moves forward, the RFC 5545
and RFC 8984 rule), and `zoned_at(local, zone, at)` attaches an instant the
provider computed, such as a duration end in the second pass of a fall-back
hour, which its bare wall clock would name as the first. `resolved_instant()`
is that instant or an explicit offset's; `instant()` stays the explicit offset
only, the "caller spelled an instant" signal writers key on. Equality includes
the attached instant, so the two passes of a repeated hour are different
values. `with_timezone` drops it on a zone change, `converted` on a date turned
timed, and `without_resolution()` strips it for a decision that must not rest
on the provider's zone rules. Which rules a zone name stands for is the
provider's knowledge (the tz database, a Windows name map, a resource's own
VTIMEZONE), which is why the type does not resolve names itself.

`from_observed` additionally preserves Unspecified and Invalid observations.
These let a consumer inspect a tombstone or edit metadata on a damaged meeting
without fabricating a time. Writers validate touched bounds; an untouched
malformed bound must not prevent an unrelated scalar patch. Empty-end policy
remains provider-specific. `validate_end` owns compatible bound shapes and
ordering: a date-only end is exclusive and must be later than the start, and a
date never pairs with a timed bound. Timed bounds that both name an instant
(explicit or attached) are ordered by instant and may be equal. Without
instants, two floating clocks, or two clocks (an explicit offset counting its
own) under the same unresolved named zone, are ordered by wall clock; an
explicit instant never pairs with a floating clock or with a zoned clock
nobody resolved. Local times in different zones nobody resolved are not
ordered here: a provider resolves the bounds it writes before calling this.

`CalendarEvent::is_all_day()` and `EventCreate::is_all_day()` derive their
answer from the typed start. Neither payload stores a sibling flag.
`EventPatch::is_all_day` remains an explicit conversion instruction for stored
bounds, including a patch that supplies no new times. It is not an alternative
type tag. For valid bounds, `EventTime::converted` produces a date for an
all-day conversion and midnight in its retained timezone (floating when absent)
for a date converted to timed. For Unspecified and Invalid observations, it
records the requested all-day mode while retaining the original spelling,
timezone and kind, without fabricating a date. A damaged all-day meeting can
therefore remain an all-day row without a usable start; its bound still fails
write validation. Providers retain their
conversion limitations, such as Google's requirement for both bounds.

`ReminderTrigger::Relative` carries a parsed `ReminderOffset`; its `span()`
retains nominal days separately from exact hours. `Absolute` carries a
`Timestamp`. Invalid provider triggers remain explicit `Unparsed` observations,
so event detail can report damaged data without inventing or dropping an alarm.

`EventRange::new(calendar_id, start, end, viewer_zone)` constructs a first
window with no page cursor or result limit, preserving the supplied bounds.
`viewer_zone` is required: a range is read on the clock of the person looking
at the calendar, as Outlook reads it, so a floating 23:30 meeting is on their
23:30 and a June 2 birthday on their June 2. An optional zone defaulting to UTC
was the defect this replaced: floating rows and date or floating bounds were
selected against UTC for every non-UTC viewer. `ViewerZone` (in
`bifrost_types::calendar`) is a tz-database zone with its IANA name, since
protocols name it on the wire; `ViewerZone::utc()` is the explicit UTC viewer.

`EventRange::window()` is the one planning rule every provider derives its wire
bounds and row guard from, after attaching the instants its own zone rules give
the range's zoned bounds. The resulting `RangeWindow` holds the timed interval
`[start, end)` as instants (an offset is itself, a zoned bound its resolved
instant, a floating bound the viewer's wall clock, a date the viewer's start
of that day) and the viewer's dates the window covers (the requested dates for
a pair of dates, otherwise the hull of the dates the viewer's clock reads
inside it). A zoned bound nobody resolved, a missing or malformed bound and an
end not after its start are refused (`RangeWindowError`); a pair of dates may
have an empty timed interval when the viewer's zone skipped the date (Samoa's
2011-12-30), which is still a day request.

`RangeWindow::label_cover()` gives viewer-clock wall clocks that cover the
window for a provider comparing rows by their labels (a JMAP query in the
viewer's `timeZone`): the lower label is lowered past any fall-back transition
within two days after the start (a row ending in the repeated hour reads below
the start) and past a spring-forward gap just before it (a floating label in
the gap names a later instant), then one second for a strict `after`; the upper
label is raised to the old clock's limit at any transition within two days
before the end, the end itself included. Two days exceeds the difference
between any two tz-database offsets. A pair of dates also covers its own
midnights.

`RangeWindow::admits` is the shared defensive guard run after provider
selection. A non-recurring all-day row is matched by its date labels against
the window's dates, since a label means the same day in any zone; one whose
labels are missing or name no span (deletion evidence) is kept. A timed row is
compared by instants only when its start and end both name one
(`resolved_instant`: explicit offsets and provider-resolved zoned clocks); ends
are exclusive, a zero-length event includes the window start and excludes its
end, and a window with no instant (a skipped date) holds no timed row. Floating
rows, unresolved zoned rows, unknown or malformed ends and recurring series
(RRULE, RDATE or `incomplete`) are retained: a floating row's end may come from
civil arithmetic across a transition, and UNTIL limits occurrence starts, not
their ends. Calendar users expect matching meetings to stay visible rather than
disappear under an incomplete local comparison. This is a conservative guard,
not occurrence expansion or request validation. A CalDAV listing fallback can
therefore include candidates whose overlap cannot be established locally.

## Submission validation and reverse paths

`Account::draft_send` takes an optional origination instant after its
schedule. It carries the time the user pressed Send independently of deferred
delivery. IMAP and Gmail use it to finalize the Date for unsigned drafts. Exchange
owns the date for Graph draft submissions, which ignore the instant. JMAP
applies it by sending a restamped staging Email in the draft's place and
retiring the draft once the send is accepted, because an existing Email's Date
is immutable (`reference/jmap.md`). IMAP, Gmail and JMAP refuse an instant
outside RFC 5322's range before any wire contact. No provider refuses a draft send over the instant: an outbox
replay of a queued draft must not become permanently unsendable over
metadata. Dav-only accounts refuse `draft_send` outright.

Across providers, unknown submission acceptance returns `Err`. An enterprise
Outlook user needs an actionable error when acceptance is unknown. A
`SendReceipt` would signal success. Revisit only if a consumer requires a
distinct "maybe sent" receipt state in its UI.

`SendReceipt::staging` names the submitted message's Email (a message id,
never a `DraftHandle`) when a post-submission step meant to file it in Sent
or remove it was refused or not confirmed, with the step
(`StagingAction`) and how it ended (`StagingOutcome`). Only JMAP sets it,
from the implicit `Email/set` that follows its submission; it is set for a
scheduled send too, whose receipt id is the schedule handle. `email` is
`None` when the server acknowledged the send without naming its Email: the
warning still tells the user a working copy may remain in Drafts, with no
target to clean up by id.

Acknowledged acceptance is a receipt, even when the provider named nothing
the receipt could address: Gmail mints a local `CorrelationToken`, and JMAP
correlates an acknowledged submission whose Email went unnamed by the
`jmap-submission:` EmailSubmission id, or a minted `jmap-local:` token.

`SendRequest::validate_recipients` and `compose::validate_send_recipients`
own the requirement for at least one To, Cc or Bcc recipient. Draft patches
are partial updates, so validate the resolved draft rather than a patch alone.
The MIME send renderer, Google send renderer, JMAP send boundary and shared
header submission resolver use this rule before submitting. The header
resolver (`HeaderMap::submission_envelope`) and Message-ID minting live in
`bifrost-mime`; see `reference/mime.md`.

Gmail and Graph file a Sent copy even when `SendRequest::save_to_sent`
is `Some(false)`. This is a provider limit of the send paths used here.
The send proceeds and the receipt reports `SentCopy::ProviderManaged`.
This preserves the user's ability to send and avoids a post-send delete
that could race server-side filing.

A cancel receipt separates confirmed queue withdrawal from draft placement.
`CancelSendReceipt::Withdrawn` carries `DraftRestoration`, so an Outlook user
can see that a send stopped while the return to Drafts is still unconfirmed.
`WithdrawalUnconfirmed` records an acknowledged provider operation that
did not prove withdrawal. The optional `abandon_scheduled_send_claim` method
lets the user release a provider's unresolved message claim after accepting
that a pending or in-flight send could still take effect.

## Draft edits

`Account::draft_update(draft: DraftHandle, edit: DraftEdit)` applies an edit
and returns an `AccountFuture<Result<DraftUpdated, AccountError>>`.
`DraftEdit` combines a partial `DraftPatch` with `remove_parts`, a list of
stored references from [hydration](#hydration-and-blobs). `From<DraftPatch>`
creates an edit with an empty removal list. `Account::draft_create` takes
`DraftPatch`, so a create cannot request removal of stored parts.

Gmail and Graph refuse a non-empty removal list with
`Unsupported(RequestShape)` before writing. An Outlook user who removes an
inline image expects the saved draft to omit it. See
[JMAP's draft edit rules](jmap.md#pim-primitives-and-conveniences).

`DraftUpdated::written_message_id` records the bare Message-ID used to write
a replacement draft. In-place edits leave it unset. When a provider
acknowledges the replacement without identifying it, use the Message-ID to
look for a candidate. A search hit alone gives no authority to remove the
original draft. See [JMAP's replacement rules](jmap.md#pim-primitives-and-conveniences).

## Read-minted mutation versions

`ContactCard.version` and `CalendarEvent.version` are optional `ServerVersion`
values, also used by inventory fingerprints and caller mutation preconditions.
Consumers copy the observed value into a patch's `expected_version`, a
conditional delete/RSVP argument, or `MailMutationTarget.expected_version`.
These placements follow the existing request shapes; a common wrapper would
add another API layer without strengthening the precondition.

`ServerVersion::etag(protocol, object_type, tag)` mints a private-field
`EntityVersion`; `ServerVersion::jmap_state(account_id, object_type, state)` mints
a private-field `JmapStateVersion`. Provider read adapters supply the identity,
never the consumer's interpretation of a raw string. Entity versions validate
both protocol and object type; JMAP validates native account ID and object type.
A mismatched token is locally Unsupported, never a retryable state conflict.
An enterprise user should refresh a genuinely stale edit, not retry forever
with a mailbox state on an email or a personal token on a shared message.
Capability metadata still decides which native conditional doors exist.

JMAP PIM single reads and query hydration attach the /get response's type state,
not queryState. Email and Mailbox inventories retain distinct type identities;
foreign email versions retain the selected native account ID. State equality
alone never supplies provenance. Caller state remains frozen across writes,
including chunks: successful writes do not silently advance a caller token.

`entity_tag()` exposes original validator bytes for observation and provider-owned
unversioned guards; it is not conditional-write admission. HTTP writers use
`expected_etag`; People uses `expected_opaque_etag` because its CONTACT-source
token is opaque JSON. EWS observations are stamped Ews and cannot enter Graph
REST writes. MODSEQ and Gmail history snapshots retain their existing mail-only
forms; Gmail history is observation-only, never a conditional-write token.

## Shared entity validators

`bifrost_types::EntityTag` owns strong/weak classification and preserves the
original token bytes. `ServerVersion::ETag` wraps it with the producing
protocol and object type. `ContactCard.version` and `CalendarEvent.version`
carry the complete `ServerVersion`, ready to pass back unchanged.
HTTP caller-token validation lives on the shared entity-tag type; a token
without a weak marker still needs syntax validation before it is accepted as
an HTTP precondition. `StrongTag` has a private field.
Weak marker recognition and HTTP admission both accept `W/` and `w/`.
Classification ignores surrounding whitespace conservatively, but HTTP admission
rejects it; `as_str` always retains the original bytes for opaque provider tokens.

## Durable evidence and tag ownership

`AccountError::diagnostics` borrows the complete `DiagnosticInfo`, including
support-only text. Callers must apply consent policy before exporting it. The
sync ledger clones this into its historical `ErrorDigest`, without reconstructing
causes or recovery advice on load.

`wire::cursor` owns the cursor envelope, scope and object/protocol tag codecs,
including checkpoint dispatch and the outer-version migration boundary.
`wire::ledger` owns the versioned error kind, error scope, operation, provider,
protocol, resource, diagnostic, coverage-domain and repair-target codecs.
All shared vocabulary encoders match exhaustively in this crate, including
nested error kinds and diagnostic visibility. A new variant therefore requires
an explicit storage representation at compile time rather than a runtime panic
in a consumer store. `AccountOperation::ledger_tag`, `ObjectType::cursor_tag`
and `ProtocolKind::cursor_tag` retain their existing exhaustive tag projections.

Preserve existing bytes and append new tags. Cursor changes update the shared
outer envelope version and migration window. Ledger vocabulary changes retain
historical decode gates and advance `wire::ledger::VOCABULARY_VERSION` beyond
the current enclosing sync ledger version; sync asserts that its version is at
least that value. A tag is gated at the first version that could WRITE it,
which can predate the vocabulary version that advertises it:
`AccountOperation::ScheduledSendsList` (tag 83) shipped ungated while sync was
at ledger version 23 and is advertised by vocabulary version 28, so it decodes
from 23 (`SCHEDULED_SENDS_LIST_OPERATION_VERSION`). Operation tags below 83
decode at every version. A tag sync reads under its envelope version must be
gated at the sync version that first wrote it, not an earlier vocabulary
number: coverage coordinate tag 5 is gated at 33, so a sync row of version 29
to 32 holding it reads as corrupt. Engine-owned ledger layout and migrations
remain in sync.
`wire::Reader` and the length-prefixed primitives compose these codecs without
a dependency on the engine. `wire::DecodeError` distinguishes incompatible
schemas from malformed bytes; sync maps those to its existing schema recovery
and malformed-storage errors. Historical reserved cursor tags retain schema
recovery. This ownership move changes neither stored bytes nor readable versions.

`ConvenienceShape::replied` and `forwarded` select a keyword with its value,
an extended property with its name and value, or unsupported. `starred`
selects a keyword, label membership id, category name, or unsupported.
`mdn_sent_keyword` declares a writable keyword or None. `label` and `folder`
select independent `LabelShape` primitives: keyword/category use native
spelling, membership uses the engine id. IMAP and JMAP declare keyword labels
and container folders, Gmail membership labels and container folders, Graph
category labels and category folders. DAV's default shape supports neither.
Provider-owned declarations retain Gmail's STARRED label, Graph's flagged
category and MAPI replied/forwarded last-verb values without embedding that
vocabulary in the neutral convenience layer.

DAV collection cursors use `FolderType` with Contact or CalendarEvent.
Composition routes those scopes by object type without rewriting cursor state.
`ErrorScope::Namespace { prefix }` names an unavailable IMAP namespace prefix;
it carries no object resource identity.

## Recurrence syntax and observations

`calendar::recurrence` owns `RecurrenceRule`, `RecurrenceUntil`,
`RecurrenceDay`, `RecurrenceEnd`, `RecurrenceEndKind` and
`RecurrenceRuleError`, also exported at the crate root.
The private parsed rule validates RFC 5545 parts, numeric bounds, duplicates,
COUNT/UNTIL exclusion and frequency-dependent BY constraints. UNTIL retains
DATE, floating DATE-TIME and UTC DATE-TIME separately; BYDAY carries a weekday
and optional ordinal. RFC 7529 scale/skip and leap-month syntax and opaque
X- parts are retained, leaving scale support to providers. The parser preserves
original text and part order. DTSTART-dependent constraints, such as matching
UNTIL's value shape and timezone to the event start, remain at the event adapter.
The one DTSTART question the type answers is pattern membership:
`RecurrenceRule::admits_start(wall, date_only)` says whether the start (its
wall clock on the series clock) is an occurrence of the rule's pattern,
`None` where it cannot judge (`BYSETPOS`, `BYWEEKNO`, `RSCALE`, `SKIP`,
extensions, time parts on a date-only start, `BYSECOND=60`). RFC 5545 s3.8.5.3
leaves an unsynchronized pair undefined, RFC 8984 adds the start as an extra
occurrence and Graph keeps only the pattern, so the JMAP, Google and CalDAV
writers refuse a written rule (create, `Set`, `Rule`) that is proven not to
generate the start, as `Request(Malformed)` on the rule, and a start moved
under a kept rule onto a date it does not select, as `Request(Malformed)` on
`start` (unless the stored start was already off the pattern). Graph answers
the same two questions with its own predicate over its compiled pattern
(`pattern_may_admit`), with the same refusals.

`EventRecurrence::rrule` deliberately retains observed text, including malformed
server text. Replacing the observation with an infallibly valid value would
make a malformed rule erase a meeting or block an unrelated scalar edit.
`parsed_rule()` is the interpretation boundary. Graph and JMAP project the
shared parsed rule into their supported provider vocabulary; CalDAV validates
it before writing RECUR text. Malformed caller rules are request faults;
valid rules a provider cannot express remain Unsupported. This does not change
`RangeWindow::admits`, which retains recurring masters without expanding them.

**Recurrence patches.** `EventPatch::recurrence` is an
`Option<RecurrenceEdit>`: absent leaves the recurrence alone,
`RecurrenceEdit::Clear` makes the event a one-off, and
`RecurrenceEdit::Set` writes a schedule. Clearing is its own operation, never
an empty value, because an empty value is what a read delivers for a one-off,
for an occurrence (only `recurrence_id`), and for a series whose rule the
provider could not read (no rule, `incomplete`, as Graph and its EWS lane
deliver an unknown pattern kind). A consumer copying the event it read into a
patch while editing the title must not turn a meeting series into a one-off;
an Outlook user editing a meeting's title expects its schedule untouched,
neither cleared nor refused. So a `Set` with no rule, no RDATE and no EXDATE
is no edit, whatever `incomplete` and `recurrence_id` say. Every provider
applies `EventPatch::without_recurrence_echo` at its update entry, so its
presence checks (is anything changing, which snapshot to read, whether a move
carries content) see the real change, and reads the recurrence only through
`EventPatch::recurrence_write`, which yields `None` for no edit and an empty
recurrence for `Clear`; inside a provider an empty recurrence therefore means
"clear". A `Set` carrying a rule or dates is a schedule write, and every
provider reads `incomplete` on it: one marked `incomplete` is refused
`Unsupported` before any I/O on Google, CalDAV and JMAP, and on Graph unless
it matches the stored series as an echo or an end-only range edit. Its rule
and date lists are what a read could carry, not what the series holds, so
replaying it onto that series after a repair, or onto another series, would
drop what the read lost. Providers keep their snapshot refusals besides (the
body or object written over may itself hold what the model cannot carry), and
`Clear` stays subject to the refusals a provider makes where removing the
rule would lose data it holds. An editor should leave `recurrence` out when
the user did not touch the schedule.

**Rule-only and end-only edits.** `RecurrenceEdit::Rule(RecurrenceRule)`
replaces the series' rule (its end included) with one the user built and
keeps every stored RDATE and EXDATE as stored; `RecurrenceEdit::End(
RecurrenceEnd)` changes only how the stored rule terminates, keeping its
pattern, anchor and dates. Neither restates dates, so neither can drop what a
read lost, and both work on a series read `incomplete`: an Outlook user who
changes when a series repeats, or when it stops, expects cancelled meetings to
stay cancelled and added ones to stay added, shown here or not. They are two
operations rather than one inferred from a rule's text because the intents
differ: an end-only edit inferred from a restated rule would compile the old,
possibly lossy, projection over a pattern changed since the read, and an
authored replacement equal but for its end would silently keep a stored
pattern. `RecurrenceEnd` is opaque (`never`, `count`, `until`), each
constructor round-tripping through the RRULE parser, so a `COUNT` past
`i32::MAX` or an out-of-range `UNTIL` cannot be built; `applied_to` is the
shared text-level termination edit. `End` is a RULE end: an RDATE after the
cutoff still adds its meeting. `EventPatch::recurrence_write` yields `None`
for both; providers read them through `rule_edit` and `end_edit`, and
`changes_recurrence` is the presence test covering all three writes.

Provider contract: `Rule` is refused `Unsupported` where the stored rule part is beyond the
shared model (Google: any recurrence line other than at most one RRULE and
recognizable RDATE / EXDATE lines; CalDAV: a second RRULE or an EXRULE; JMAP:
several `recurrenceRules` or any `excludedRecurrenceRules`), where edited
occurrences would be orphaned (CalDAV override VEVENTs, JMAP patched
overrides), and when the same patch carries `start` or `is_all_day` while
stored dates are kept, since those are keys on the stored clock. Graph
compiles `Rule` as a replacement, never as an echo or range edit. `End` needs
exactly one stored rule, is refused whenever the patch carries `start` or
`is_all_day`, edits the native rule in place (the RRULE value with its
property header kept, the JMAP rule object's `count` / `until`, Graph's range
over its stored pattern), and refuses an `UNTIL` it cannot carry onto the
stored clock exactly. JMAP refuses both on a row with a native
`recurrenceId`. Until a provider wires them it refuses both `Unsupported`
before any I/O, never reading them as no edit.

**Recurrence on create.** Every provider refuses an `EventCreate` whose
recurrence is marked `incomplete` `Unsupported` before any I/O, even one with
no rule and no dates: an empty marked value is what a keyless occurrence, a
Graph series whose pattern could not be read, and a JMAP series whose only
override key was dropped all deliver, and create has no stored schedule to
keep. An Outlook user copying a meeting series expects the copy to repeat as
the original does or to be told it cannot, never a copy on a different
schedule or a silent one-off. A caller copying one occurrence as a standalone
event sends a fresh recurrence. Accepted limit: an unmarked recurrence is what
the read reports it carried, not a whole-series clone. Edited occurrences
(CalDAV override VEVENTs, JMAP patched overrides) are not in the create
payload, and a reader loss the provider does not report is not caught.

`incomplete` means the shown schedule may not be the series' real one: a date
dropped or aliased, a rule not read exactly (Graph's inexact or unknown
pattern), or a rule line the model has no room for. Google and CalDAV mark a
second RRULE and an EXRULE so; JMAP refuses the whole row on several
`recurrenceRules` or any `excludedRecurrenceRules`, and Graph holds one
pattern per series.

**Recurrence date keys.** `EventRecurrence::rdate`, `exdate` and
`recurrence_id` are typed keys (`OccurrenceKey`: a date, or a wall clock;
`RecurrenceDate` adds an RDATE `Period`), in one syntax and on one clock for
every provider, as the owner ruled: an occurrence's original start as a local
date-time on the SERIES CLOCK, a bare date for an all-day occurrence. The
series clock (`SeriesClock::of_start`) is the zone the series' start names,
else the start's own numeric offset for a zoneless explicit instant, else
floating. A key's spelling is `EventTime`'s (`2026-06-03`,
`2026-06-03T09:00:00`). A wall clock follows the series as RRULE expansion
does, where an instant would stop matching once the series moved zone; JSCalendar
keys its overrides the same way. On an occurrence row `recurrence_id` is on its
series' clock, not on its own start's. Each provider converts at its edge
through `calendar::recurrence_dates`: a line value in the series' own zone keeps
its written wall clock unresolved (so a zone only a VTIMEZONE defines still
reads); a value in UTC or another zone goes through its instant, accepted only
when the series clock's wall clock names that instant back (the second pass of
a fall-back hour has no key); a floating value is series-local; a date stays a
date. A nominal period duration is kept as written on the series' own clock and
carried as its end otherwise. The writers convert from the clock the caller's
start names to the clock the provider writes the start in
(`SeriesClock::rekey`). CalDAV spells the result with `TZID=`, a `Z`,
or `VALUE=DATE` / `VALUE=PERIOD` as that clock needs. Only RDATE accepts
periods. The shared writer refuses an EXDATE period because a reader would
discard it, leaving the excluded meeting visible after sync.

When CalDAV or JMAP writes a zoneless explicit-offset start, it uses UTC if
the rule is absent or `rule_survives_rekey` proves the rule expands alike in
UTC. For example, moving a Monday `00:30+01:00` start to Sunday `23:30Z`
with `BYDAY=MO` would generate Monday nights. The proof is defined by
`RecurrenceRule::expands_alike_after_shift`. If the proof fails, the writer
preserves the caller's wall clock and offset in a named fixed zone so a
copied series keeps its meeting times and weekdays. Both use a verified
whole-hour `Etc/GMT` name (`Etc/GMT-1` for +01:00). CalDAV writes a
single-offset VTIMEZONE and uses a resource-local `Bifrost-Fixed-N` name for
fractional offsets or conflicting definitions. JMAP returns `Unsupported`
if the fallback needs an offset with no supported fixed zone, including a
fractional offset.

Recurrence keys follow the selected start clock. CalDAV converts a supplied
local DATE-TIME `UNTIL` for a timed fixed-zone start to UTC using that zone.
JMAP renders a supplied UTC cutoff as a local time on the selected clock.
Read-back carries a generated `Etc/GMT` zone by name. CalDAV reads a start or
end under a zone the tz database does not know, which the resource defines
with one constant offset (its own `Bifrost-Fixed-N`, or another client's
custom fixed zone), back as the zoneless offset time it means, so a copy built
from the read-back fields keeps its times and weekdays. A tz-database name
the resource redefines with one constant offset the tz database does not keep
from the bound onward (a single-offset `Europe/Oslo` block) reads back the
same way. An offset echo of the
same wall time and instant keeps a stored fixed zone. The provider references describe
the rules for moving a start while retaining stored recurrence.

`recurrence_id` is read-side identity: no create writes it (a
created event is standalone, so a copied occurrence row becomes its own event).
A CalDAV resource holding only overrides is keyed on the one basis they all
state (one clock, one value type); overrides stating different bases fail the
resource, as an unkeyable one does.
Graph's EWS public-folder lane reads the recurring master for each expanded
instance through `RecurringMasterItemId`. It keys `OriginalStart` on the
master's `StartTimeZone`, using the date there for an all-day master and the
wall clock there for a timed master. If the master is missing, access is
denied, or its zone or all-day mode cannot be read, the lane delivers the
instance without a `recurrence_id` and sets `recurrence.incomplete`.

A value that cannot be put on the series clock is dropped and
`EventRecurrence::incomplete` is set, as it is when two explicit keys name one
instant (`aliased_keys`: a spring-forward gap time and the time after the gap):
the date lists are then partial and the source is authoritative, and
`RangeWindow::admits` keeps such a series rather than prune it on a master that
may have lost the very RDATE that put it in the window. Nothing is guessed.

Accepted limit. A stored JMAP split-off's midnight `recurrenceId` is typed by
the row's own `showWithoutTime` (a date when the row is all-day), so a split-off
whose all-day mode differs from its series' gets the other key type than the
series slot. The series mode is not recoverable: JMAP Calendars draft-26 section 1.4.1
lets same-`uid` objects share an account only when each has a distinct non-null
`recurrenceId`, so a stored split-off never has its base in the account (with
the base present, the edit is a patched override, typed by the base's mode).
Sibling split-offs each describe their own mode, and `recurrenceIdTimeZone`
supplies only the clock. Dropping every midnight key instead would unmatch the
common all-day split-off. A consumer expanding `rrule` must match generated
slots against keys on the same clock. The module also owns the strict RFC 5545 duration split
(`RfcDuration`: nominal days, exact time, a canonical `Display`) and
`zoned_end`, which counts days from the RESOLVED start. Zone lookup and
content-line tokenising stay with the provider. A provider that replaces a
whole recurrence from its projection refuses to do so over a read that dropped
anything.

**Calendar rights.** `Calendar::can_create_events`, `can_update_events` and
`can_delete_events` are rights over the calendar's EVENTS. A provider's right
to delete or rename the calendar itself (JMAP `mayDelete`) is a different
permission and is never mapped onto them: a writer share that cannot delete the
calendar can still delete meetings in it, which is what an Outlook user who can
edit a team calendar expects.

## Account composition ownership

`account_compose::merge_capabilities` owns contact/directory and calendar PIM
projection and caller-version door merging. Its exhaustive 60-field PIM literal
requires an explicit owner for new fields; there is no default update that can
silently drop a delegate capability. Mail fields stay primary-owned, 12 contact
and directory fields come from contacts, and nine calendar fields from calendars.
Absent delegates contribute false fields and no versioned doors. Versioned doors
are selected by lane, including calendar RSVP, never unioned across accounts.
This protocol-neutral owner lives beside typed routing and discovery fan-in
because these are account-contract decisions, rather than IMAP wire policy.
Factory attach failures retain the typed `OpenedAccount::skipped_scopes` lane;
discovery fan-in emits `WarningKind::ScopeSkipped` with the originating
`AccountError` and its optional scope. The warning is advisory; the merged
stream still returns primary and healthy delegate items followed by `Done`.

## Validated windows and account policy values

`TimeWindow`, `UidWindow` and `PageWindow` have private endpoints and fallible
`new` constructors enforcing `from <= to`. Every window is half-open; missing
time bounds are unbounded and equal endpoints form an empty window. UID
endpoints use u64 to represent u32::MAX + 1, reject larger ends, and carry the
epoch as the pair (`ImapMessageView`, UIDVALIDITY): RFC 6855 Section 7 lets two
IMAP message views show different message sets under one UIDVALIDITY, so
`UidWindow::same_epoch` compares both and is the only UID comparison coverage
uses. The view is mandatory on a window; UID coverage persisted before views
were recorded (ledger coordinate tag 2) decodes as
`CoverageCoordinate::LegacyUidRange` (a validated `LegacyUidWindow`, so the
encoder never writes bounds the decoder refuses), which only a `Full` domain
covers and
which covers nothing, and the viewed form is tag 5 from ledger version 33
(`wire::ledger::VIEWED_UID_RANGE_VERSION`). A UID checkpoint key is
`uid:v{view code}:{uid_validity}:{from}:{to}`; an older spelling decodes as
`InventoryKey::Opaque`. `InventoryPartition` and `CoverageCoordinate` carry
these same windows. `CoverageDomain::for_partition` copies the window and never takes
an unrelated epoch or a non-UID sentinel. `InventoryPartitioning` describes
planning hints, not requested windows: an inclusive maximum UID remains u32,
with its epoch, while page totals and page sizes remain counts.

`InventoryPartition::durable_key` owns checkpoint identity alongside the enum.
Its exhaustive match forces every new partition variant to choose a durable
encoding instead of colliding on an external consumer's fallback key. Existing
`full`, `time:F:T`, `uid:E:F:T` and `page:F:T` bytes are unchanged; omitted time
bounds encode as empty fields. `wire::partition::InventoryKey` owns inventory
key encoding and decoding; `durable_key` maps each partition into that codec.
In bifrost-sync, `backfill/marker.rs::BackfillKey` delegates inventory grammar to
this codec and owns completion keys and their legacy proof rules. Both codecs
preserve unknown stored keys as opaque bytes.

`SnapshotIdentity` retains value `Eq` for durable-record round trips and
record deduplication. It is not a coverage proof. Only `same_snapshot_as`
compares provider snapshots, and it refuses two unstable observations. Making
value equality non-reflexive would violate the derived record `Eq` contract.

`ByteRange` describes `[start, start + length)`, or an unbounded tail when
length is absent. HTTP adapters translate to an inclusive last byte and check
arithmetic overflow. The representation was already length based; its former
inclusive documentation described the wire endpoint rather than the API.

`BandwidthCap` is a positive byte rate backed by `NonZeroU64`. Account and control
setters take `Option<BandwidthCap>`; `None` is unlimited. Zero is rejected by
construction, rather than selecting a 1 B/s trickle. Net-budget adapters extract
its numeric rate when applying account policy.

`CloudUploadMeta` carries name, declared MIME type and share scope. Upload
length comes from the payload bytes; consumers cannot supply a conflicting size.
Attachment media-type strings preserve the declared wire value. The existing
`bifrost_mime::parse_content_type` is deliberately tolerant and substitutes text/plain
on malformed input, so it cannot validate outbound declarations or replace raw
inbound evidence without losing information. The attachment fields therefore
retain their strings rather than silently adopting that parser's fallback.

`CapabilityDelta::between` compares all 15 top-level negotiated snapshot fields
in declaration order, with exhaustive destructuring guarding additions. Keys
name those fields; values are diagnostic Debug renderings, not a wire codec.
The fixed snapshot schema expresses transitions in `changed`, leaving `added`
and `removed` empty. A committed reattach publishes a nonempty delta through
`AccountControl::CapabilitiesChanged`; a provider detecting a change before a
replacement open may still have no second snapshot for its error's delta.

## Absent mutation subjects

`AccountOperation::skips_absent_target` owns an exhaustive per-operation ruling.
Flag, starred, replied, forwarded, MDN, keyword, label, category, extended-property,
importance and read-state edits, bulk and thread moves/deletes, container membership
edits and draft discard skip a confirmed absent subject. An enterprise Outlook
user expects mail deleted elsewhere gone from view, without an error or a false
claim that this call changed it. Reads, sends, uploads, creates, scheduling changes,
settings and non-mail edits retain NotFound: absence cannot supply requested
content, deliver mail or confirm those edits. Missing destinations and input blobs
are never evidence that the subject is absent. This policy does not authorize
blind replay after an ambiguous write.

Graph bulk and PIM message writes and JMAP's shared mail-set classifier consume
this owner. A skip is `MutationSuccess::Skipped`, never an applied write or a
committed partial-effect step. Other provider adapters must explicitly apply the
policy where they establish subject absence.

An acknowledged identity-changing move can report
`MutationSuccess::Moved { replacement }`. Its batch key is still the
submitted source id. The optional replacement addresses the destination
item. An omitted replacement leaves its identity unknown even though the
provider acknowledged the move.

Recipient validation accepts the calling `Protocol` and stamps empty-send
refusals. Provider-neutral MIME rendering and header resolution pass `Unknown`;
account boundaries stamp their protocol when propagating renderer failures.

## Request refusals

`RequestErrorKind::{PayloadTooLarge, PreconditionFailed}` distinguish provider
input limits and unsatisfied target state from malformed caller requests. Their
matching `RequestCause` variants retain support diagnostics. Both derive terminal
`ProviderRefused`, stable request message keys and `FixClientRequest` remediation.
`UnsupportedReason` is optional metadata on Unsupported errors, set by the
builder and read through `AccountError::unsupported_reason`; decoration preserves
it and `try_build` rejects it on other kinds. It lets an enterprise client explain
which feature or request shape is unavailable without parsing support prose.
Consumers use the declared `LabelShape` to select label primitives.
Ledger vocabulary version 14 appends request subkind tags 2 and 3. Historical
rows keep their existing bytes and reject those tags before version 14.

## Cause-owned error construction

`AccountErrorBuilder::new` accepts `PrimaryCause`, which excludes bare attempts
and unclassified wire evidence. Its exhaustive `kind()` projection owns the
public kind; protocol primary causes retain their subkind and wire payload.
`TransportErrorKind` is shared by transport causes and classifications.
Rate/quota causes carry `Throttle`; scope-directed state causes require
`CursorScope`. Decoration and partial-commit evidence retain their existing
fallible validation. See `reference/error-model.md` for the construction and
rebinding contracts. Stored ledger kind tags and diagnostic bytes are unchanged;
this reshapes live construction, not persisted vocabulary.

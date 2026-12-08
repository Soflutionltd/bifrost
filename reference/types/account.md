# The Account trait and its handle

This page covers the `Account` and `AccountFactory` contract: protocol
identity, the object-safe async surface, ambient work class and trace
context, the closed-account wrapper, the trait's lanes, capabilities,
conveniences, push sessions and account composition. Cursor and stream
vocabulary is in [sync-vocabulary.md](sync-vocabulary.md); mutation
results and versions are in [mutation.md](mutation.md).

## Protocol identity

The identity vocabularies describe different domains:

- **`ProtocolKind`**: the closed set of protocols that mint opaque change
  cursors, with persisted cursor tags.
- **`Protocol`**: also names submission and auxiliary APIs, and has
  `Unknown` for unavailable identity. `From<ProtocolKind> for Protocol` owns
  the exhaustive conversion.
- **`Provider`**: a vendor or vendor API, including the expression language
  of `FilterCondition::ProviderExpression`. A vendor expression is not
  cursor provenance.
- **`PushSource`**: a delivery mechanism, including synthetic coalescing.

None of these folds into another. Widening `ProtocolKind` to `Protocol`
would admit SMTP, EWS or `Unknown` as cursor provenance. `PushSource`'s
`Coalesced` has no protocol, and one protocol can be delivered by more than
one mechanism. `Protocol` (wire leg) and `Provider` (operator) answer
different questions. DAV's private `DavProtocol` selects a closed dialect
policy and its resource kinds; its exhaustive conversion lives beside that
policy.

The engine-local `bifrost_sync::mutation::ProtocolSalt` is the campaign's
`ProtocolKind` plus a consumer payload, not a parallel per-protocol enum, so
no mapping from the non-exhaustive `ProtocolKind` and no catch-all salt
exists. The key and salt do not cross the Account boundary; custom salt
payloads remain available in the engine's `MutationReport::cohort_keys`.

`Account::protocol()` is required and names the primary account protocol for
inherited refusals; an implementor with no identity returns `Unknown`. It
does not replace per-error protocol and provider stamps: Google Calendar and
People failures differ from Gmail failures on one account, and IMAP can
compose DAV and SMTP legs. An enterprise user needs the failing service
identified rather than every failure attributed to their mail service.
Cursor provenance remains the identity source for errors about a particular
checkpoint, and a blanket account context would overwrite that evidence.

Cursor and ledger codecs keep their own persisted protocol tags. Graph is
tag 3 in a cursor and tag 6 in a ledger; semantic conversion never converts
those persisted bytes or changes either format.

## Async object-safe surface

`AccountFuture<T>` and `AccountStream<T>` are boxed, `Send` and `'static`.
`Account` and `AccountFactory` are object-safe and used as
`Arc<dyn Account>` and `Arc<dyn AccountFactory>`. The workspace is
async-only.

`AccountFactory::open(account_id)` creates one live account handle,
returned as `OpenedAccount { account, skipped_scopes }`. The skip lane names
the parts of the discovered surface open could not bring up, each with its
classified `AccountError`: a foreign JMAP account whose seeding probe
failed, an IMAP-composed DAV sub-account that did not open, a failed Graph
delegate Autodiscover pass. Failing the whole open would block the user's
primary mail on someone else's shared mailbox being down, since initial
attach does not retry `factory.open`; skipping silently would erase the
share for the session. `Err(_)` from `open` therefore means the primary
surface is unavailable. Like `Page`, `OpenedAccount` is deliberately not
`#[non_exhaustive]`: every factory constructs it, so a new lane breaks every
constructor.

`AccountFactory::forget_account(&account_id)` releases state a factory keeps
for an id across opens (JMAP's method refusal history). It defaults to a
no-op and is called only on permanent removal (`SyncEngine::remove_account`),
never on detach or reopen: a user who reconnects expects the client to keep
what it learned about the server, and a user who deletes the account expects
none of it to survive. A direct caller must ensure no `open` of that id is
outstanding or can start. Graph and IMAP keep the no-op: Graph's close path
releases its webhook rows, and a row erased after a failed delete would lose
the server id the next open uses to clean up.

`Account::close()` is idempotent local teardown of protocol connections and
workers. It does not delete durable server-side push subscriptions unless
the provider documents that it does (Graph deletes its webhook rows);
explicit teardown uses `push_unsubscribe`.

`Account::push_restore_scope` tells the provider a fresh live cursor was
installed. It restores withdrawn coverage and lets the provider clear push
exclusions tied to the prior cursor, because users expect push to resume
when a folder comes back after a restart.

`Account::scope_wakes` optionally exposes future-only advisory scope wake
hints; it defaults to `None`.
Subscribing is local and does no provider I/O. A hint asks the consumer to
bring a scope's next sync attempt forward. Hints may be skipped under load or
arrive after the scope moved on, so consumers still poll normally and apply
lifecycle checks to any work they schedule from a hint.

`Account::defer_changes` lets a provider return a local capacity miss before
an installed change cursor is driven; the default permits the drive. The
check may record demand, returns promptly without provider I/O or a held
lease, and permits the drive after close. A deferred drive keeps its
position and stays eligible for scheduled polling and scope wakes.

`Account::defer_establishment` is the same local, nonblocking check, keyed
by scope, before repair, deferred inventory and cursorless establishment.
During reattach it runs on the prospective replacement account. A provider
deferring repair of an installed cursor must let the ordinary drive raise
recovery again when capacity returns.

## Work class

`WorkClass` (`work_class.rs`: `Interactive`, `Live`, `Backfill`) says what a
provider call serves. `WorkClass::priority(account)` is the one rule turning
it and the account priority into an admission priority, used by the sync
engine's lanes and `bifrost-net`'s HTTP queues.

The class is ambient: a thread-local installed for each poll by
`WorkClass::scope` and `scope_stream` (for a synchronous call, by
`WorkClass::enter`), restored on drop. Outside any scope code runs as
`Interactive`, and the class does not cross a spawn. `ClassedAccount` is a
second generated forwarding impl from the same trait walk as the
[closing gate](#closed-account-stream-policy). Gated and classifying methods
run with the operation's class installed (the installed class, else `Live`)
and return a future or stream that installs it on every poll. Exempt methods
and `close` forward unchanged, so `inventory_resume_stream`'s `Some`/`None`
and the synchronous close are untouched.

## Trace context

`TraceContext` (`trace_context.rs`) is a validated W3C Trace Context,
version `00` only: trace id, parent id, flags and an optional `tracestate`
of at most 512 printable ASCII bytes, with all-zero ids refused. Its `Debug`
hides the `tracestate` value. It is ambient the same way as `WorkClass`: `TraceContext::scope` and
`scope_stream` install it per poll, `enter` for a synchronous call, and it
does not cross a spawn. `capture` snapshots the current context and restores
it on each poll of the delegated future; `scope_optional` restores saved
provenance, including the absence of context. A tracing span alone does not
install a wire context.

A consumer installs its own tracer's current context around a call into an
account, and installing it authorizes propagation. The propagation policy
is in `reference/net/observability.md` ("Trace context"). The engine's
one-to-one provider handoffs are in `reference/sync/observability.md`
("Spans and metrics").

## Closed-account stream policy

The wrapper is `bifrost_types::ClosingAccount`, with its `Account` impl
generated by `bifrost_types_macros::closing_account` (crate
`crates/types-macros`) from the trait declaration. Every trait method has
an `#[admission(..)]` policy (`Operation`, `classify` for
`inventory_resume_stream`, `exempt`, `close`), and a method without one fails
to compile. `ClosingAccount::EXEMPT_METHODS` lists the live synchronous
accessors. Every provider factory returns the wrapper outermost.

One generated wrapper replaces per-provider gates and chokepoint gates (net
builder, IMAP pool checkout, DAV dispatch), because chokepoints are bypassed
by:

- cached-URL discovery and the ManageSieve connection
- local validation and `Unsupported` defaults
- up-front DAV batches
- requests already past a check while waiting on rate admission or a token

Provider shutdown guards remain a second boundary:

- IMAP send and draft guards run after the send lock.
- Polling EXAMINE also serves the `ImapPoller`, which is not an `Account`.
- JMAP, Graph and Google push guards protect registration and lease
  ownership for already admitted work.
- Google's adapter keeps its initial check and cancellation race, so a close
  between admission and first poll stays a local refusal rather than an
  ambiguous in-flight failure.

`ClosingAccount` owns admission and the close signal. A call first polled
when closed refuses before invoking the provider. Admitted futures keep the
provider result, including transmission and partial-commit evidence.

Cursor classification stays live after close. No provider work is admitted
and no inventory completion is claimed, but a stored ordinary cursor still
classifies `None`, and engine establishment installs it locally without
polling a gated method. Fencing that local install is the engine's concern.

Admitted read streams stop on one `Terminated(AccountClosed)` when closure
wins their next poll. That covers discovery, inventory (ordinary, resumed and
partitioned), changes, hydration, blob and raw-message, repair and scope
lifecycle streams. Closure wakes pending readers and drops the provider
stream and its caller-owned input; there is no draining, invented repair
outcome or inventory `Done`. Events already delivered keep their transaction
semantics, and a provider terminal event already delivered stays the last
event. An enterprise user removing an account expects unfinished reads to
stop without certifying coverage they never received.

Bulk mutation streams (`UpdateFlags`, `BulkMove`, `BulkDestroy`) instead
drain provider outcomes, errors and completion, because the user needs
already committed changes kept rather than concealed by cancellation. Push
streams also drain: the provider owns session cleanup and its terminal
`Failed` or `Ended` event. Draining means continued polling by the consumer,
not a background task or a guarantee that a stalled provider finishes.
Provider shutdown guards stay active inside these admitted streams.

A push caller can supply a scope observer through `PushGate`. Providers
sample it before a request and attach the opaque identity to the matching
`ObservedUnitFailed` event; without an observer the provider yields
`UnitFailed`. The sync engine uses the earlier identity to keep a user's
restored folder online if an old refusal is delayed.

Every bulk door takes a `BulkStop` shared by one submission. Stop fences
admission of new units and wakes the submission. Providers use
`BulkAdmissionGate` to register before taking work, check admission at each
unit's dispatch boundary and stop registered submissions on close;
registration after close starts stopped. A write already admitted can
settle, and the provider publishes each decided verdict as it becomes
available, so a user removing an account sees which changes took effect.
`ClosingAccount` forwards the handle and trips registered stops on close.

`BulkMutationOutcome::Outcome` contains the success, failure and uncertainty
lanes. `StoppedBeforeDispatch` has the requested object ID when the provider
took a target and can prove it never started the write. This outcome
bypasses refusal, retries and recovery, and says nothing about earlier
attempts for that target. The versioned adapter stops pulling outer targets
while letting the active inner stream finish publishing.

The sync engine trips the handle on detach, releases its guards and polls
for verdicts for up to one `detach_timeout`, independently of provider close
(`reference/sync/lifecycle.md`, "Lifecycle").

## Account trait tiers

The trait is broad on purpose. Its methods group into these independent
lanes:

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

Push, contacts and directory, calendar, filters and settings are optional
lanes, separated at the behavioral boundary by `AccountCapabilities`,
structured `Unsupported` results, and defaults where an implementation can
be shared.

The trait stays one object-safe trait. `Arc<dyn Account>` is the single
consumer handle and must keep every lane, so a supertrait split would make
`Account` inherit every new supertrait, divide each implementation into
many impl blocks, and still change the main bound for each new lane;
blanket forwarding traits would duplicate every signature while additions
stayed on `Account`. Required sync methods are also coupled by engine
invariants. Narrow optional traits behind accessors would duplicate the
capability decision at runtime and make consumers branch on a second
presence check. Split the trait only when a consumer can operate on a
narrower handle without keeping `dyn Account`, which removes a dependency
rather than rearranging it.

`Account::cursor_selection_changed` classifies a stored cursor against the
current native selection without I/O. Providers return true only when a
scope key still exists but names a different native selection. The engine
fences and re-establishes that scope and records a consumer rebaseline
demand. Cursor decoding errors keep their ordinary recovery classification.
JMAP uses this hook for its primary Type slots.

`Account::cursor_continuity_lost` is its sibling: a pure classifier,
default `false`, answering true for a cursor whose baseline no longer stands
for everything the consumer was told, so no continuation proof can rest on
it. The engine records the verdict on the registry entry, refuses
certificates for it, reopens a repaired scope holding it while an account
rebaseline is owed, and refuses to complete a repair whose rebased cursor
already has it (`reference/sync/rebaseline.md`, "Rebaseline sweeps"). Graph
answers it for public-folder cursors.

## Conveniences and provider hooks

`conveniences::AccountConveniences` owns every consumer convenience, with a
blanket implementation for every `Account + ?Sized`. Import it alongside
`Account` for method syntax on concrete accounts, `dyn Account` and `Arc`
handles. The separate extension keeps shared product policy out of the
provider contract. `set_read` aliases `set_is_read`.

Label, starred, replied, forwarded and MDN helpers read the account's
`ConvenienceShape`. Providers declare the primitive and every sentinel
value, and dispatch never switches on protocol identity:

- **`replied` and `forwarded`**: a keyword with its value, an extended
  property with its name and value, or unsupported.
- **`starred`**: a keyword, label membership id, category name, or
  unsupported.
- **`mdn_sent_keyword`**: a writable keyword or `None`.
- **`label` and `folder`**: independent `LabelShape` primitives.
  Keyword and category use native spelling; membership uses the engine id.

IMAP and JMAP declare keyword labels and container folders, Gmail membership
labels and container folders, Graph category labels and category folders.
DAV's default shape supports neither. Gmail's `"STARRED"` label, Graph's
reserved `"$flagged"` category and the MAPI replied and forwarded last-verb
values are declared in each provider's capability builder; the shared crate
forwards them without knowing their native meaning. Consumers select label
primitives through the declared `LabelShape`.

Convenience dispatch reads the account's provenance wire kind:

- Gmail engine labels route through label membership.
- Graph categories route through category mutation.
- JMAP and Graph native container ids route through container membership.
- Keyword-like shapes route through keyword mutation.

Four provider hooks stay on `Account`: `move_thread_provider`,
`delete_thread_provider`, `contact_autocomplete_provider` and
`event_autocomplete_provider`. The extension forwards to them, so provider
composites and IMAP's delegate routing keep their behavior. The shared hook
fallbacks live in the convenience module: thread operations report their
structured `Unsupported` operation, and autocomplete requests the first
search page with the caller's limit.

## Capabilities

`AccountCapabilities` is the declarative dispatch contract. Its fields
include:

- `cursor_freshness`
- `push: PushCapability`
- mutation concurrency, replay safety and
  [reassertion](#mutation-reassertion)
- batching and rate-limit hints
- blob-range support
- protocol expiry hints
- `pim_methods` for optional compose, contact, calendar, filter and settings
  methods
- `filter_rule_shape`
- `conveniences`, the [dispatch shapes](#conveniences-and-provider-hooks)
- `discovers_foreign_namespaces_on_rediscovery`

The last field is discovery potential, not current membership. It is true
when re-opening the account can surface shared or other-user namespaces
granted after the last open, because the account discovers its foreign
surface only at open and no provider signal rules such namespaces out. IMAP
derives it from NAMESPACE, JMAP is always true, and configuration-driven
foreign surfaces (Graph, Gmail delegation, DAV) are false. Consumers act on
it by scheduling `SyncEngine::reattach` at a cadence of their choosing.

Inspect capabilities before presenting an operation. An implementation must
still return a structured error if an advertised operation fails or support
changes at runtime.

`CapabilityDelta::between` compares every top-level negotiated snapshot
field in declaration order, with exhaustive destructuring guarding
additions. Keys name those fields; values are diagnostic `Debug`
renderings, not a wire codec. The fixed schema expresses transitions in
`changed`, leaving `added` and `removed` empty. A committed engine reattach
publishes a nonempty delta through `AccountControl::CapabilitiesChanged`; a
provider detecting a change before a replacement open may have no second
snapshot for its error's delta. The fields `between` reads,
`cursor_freshness`, `blob_digest_pre_download`, `rate_limit_class`,
`quota_signal`, `requires_uidvalidity_recheck`, `historyid_expires_after`
and `delta_token_expires_after`, are diagnostic snapshot metadata: they do
not drive engine scheduling, retry budgets or cursor validation, and
neither `bifrost-net` nor the engine derives a request-rate budget from
`RateLimitClass`.

Each provider declares its own `BatchingPolicy` defaults in its snapshot;
the shared type specifies no per-provider numbers. Graph reads its declared
`max_items` when batching hydration and mutations.

`PimMethodSupport` is the published snapshot. Its declaration generates both
its fields and `gate(operation, protocol)`, which returns the canonical
`Unsupported(operation)` for a disabled method. IMAP's snapshot gates use
this helper. Operations without a PIM field are refused by the helper, so it
is not a general Account dispatcher, and provider prerequisites and the
false-direction capability contract tests are still needed.

The mapping is not a method, field and operation bijection:

- `Send` checks ordinary sending only; `send_as` can be true while
  `send_message` is false.
- `scheduled_send` gates only the `SendRequest::scheduled` field. The doors
  over a send already queued (`cancel_scheduled_send`, `reschedule_send`,
  `scheduled_sends_list`) answer for the account that queued it and map to
  no flag, so `gate` refuses them and they are called directly.
- `directory_enumerate` gates the empty-query path of directory search.

Required method declarations, composing convenience defaults and operation
variants therefore stay explicit rather than generating default refusals
from the flag list. A generated refusal would not gate provider overrides or
prove support, and replacing composing defaults would lose behavior.

`compose::classify_send_as_rejection` owns the flag-selected send-as
rejection for Graph and JMAP. Unavailable is `Unsupported(Send)` with
`SendAsUnavailable`; available but unroutable is `Request(Malformed)` with
the `send_as.mailbox` field pointer. Protocol identity and provider
diagnostic text survive. Routing and refusal order stay provider-owned,
including JMAP's foreign scheduling and per-share submission checks. An
Outlook user should be asked to correct a mailbox only when that account can
send as another mailbox, and a rejected route must never become a personal
send.

### Mutation reassertion

`MutationCapabilities::reassertion` is a
`MutationReassertion { set_flags, destroy }`, default off
(`MutationReassertion::NONE`). Declaring a door says it may be reapplied to
the same object after a valid observation shows the target unsatisfied. That
requires stable, never-reused object identity and a door whose reapplication
converges on the requested state without a second, different side effect.
It authorizes desired-state reassertion only: it is not replay-token
deduplication (`replay_safety`) and gives no lost-update guarantee, since a
reassertion may overwrite a concurrent writer's later change. Moves have no
field and are never reasserted.

## Push sessions

`PushSubscription` keeps its handle and outcome ledger private. `new`
validates that a handle exists exactly when the succeeded lane is nonempty,
and `all_succeeded` uses the same gate. `handle()` and `outcomes()` borrow
the values and `into_parts()` returns both. Rebuilding a modified result
goes through `new`, so coverage cannot drift from the handle.

`Account::push_lanes` declares independent Connection or Registration slots.
`effective_push_lanes(&dyn Account)` is the shared availability decision:
`PushCapability::None` yields no lanes, and every other capability uses the
declared list unchanged, including an empty list. Lane kind owns session
delivery; the capability's provider variants are metadata.
`PushCapability::Webhook` describes Graph webhooks, and EWS streaming uses
`InProcess`. Health, supervision and subscription carry-over all use this
decision, so an enterprise user is never shown push coverage for a lane that
cannot run. Reattach tears down old subscriptions without recreating them
when the replacement has no effective lanes; polling continues to cover its
scopes.

`push_stream(lane, stop, gate)` drives one re-runnable session.
Establishment is separate from demonstrated `Healthy` progress, all failures
reach the engine, and each terminal event follows cleanup. `LaneLease`
enforces one live driver per lane. Every provider runs its session body
through `leased_push_session`, which claims the lease on first poll. On the
terminal item (`Failed` or `Ended`; `UnitFailed` is not terminal) it drops
the body and then the lease before returning the item, because a consumer
may keep an ended stream while it opens the replacement session, and that
replacement must not fail "already driven". A body's async cleanup (an IMAP
LOGOUT) therefore finishes before it yields its terminal item. Invalid and
concurrently driven lanes fail with an `Internal(AccountContract)` error.

Direct consumers must drive and pace every lane; subscribe only registers
coverage. Registration maintenance checks `PushGate` before each request
and keeps committed gap obligations in account state until yielded. Effects
that must survive drop run in account-owned tasks or actors. `SessionStop`
resolves on explicit stop or stopper drop. `bifrost-sync::WatchEvent` is the
external receiver-to-sink vocabulary.

`push.rs` defines normalized `BackoffPolicy` values for engine-owned pacing.
Its const constructor keeps the one-millisecond floor and raises a smaller
maximum to the initial delay.

## Account composition ownership

`account_compose::merge_capabilities` owns contact, directory and calendar
PIM projection and caller-version door merging. Its exhaustive PIM literal
requires an explicit owner for each new field, so no default update can
silently drop a delegate capability. Mail fields stay primary-owned, the
contact and directory fields come from contacts, and the calendar fields
from calendars. Absent delegates contribute false fields and no versioned
doors. Versioned doors are selected by lane, including calendar RSVP, never
unioned across accounts. The owner lives beside typed routing and discovery
fan-in because these are account-contract decisions, not IMAP wire policy.

Factory attach failures keep the typed `OpenedAccount::skipped_scopes` lane.
Discovery fan-in emits `WarningKind::ScopeSkipped` with the originating
`AccountError` and its optional scope. The warning is advisory: the merged
stream still returns primary and healthy delegate items followed by `Done`.
DAV collection cursors use `FolderType` with `Contact` or `CalendarEvent`,
and composition routes those scopes by object type without rewriting cursor
state.

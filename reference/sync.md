# bifrost-sync reference

Current architecture of the sync engine.

Scope: scheduler, multiplexer, backfill orchestrator, push
reconciler, mutation pipeline, and checkpoint envelope versioning. The
engine uses `bifrost-types` for account contracts and `bifrost-net-core` for
shared bandwidth controls. The engine's normal dependency graph is HTTP-free.
Consumers wire one `Arc<dyn AccountFactory>` per account.

## Consumer controls and injected push

`consumer.rs` owns the engine's consumer API, exported from the crate root:
`Control`, `DurableCheckpointSet`, `InvalidationSink`, `SinkPush`, `WatchEvent`,
`AccountControl`, and `PauseReason`. These are not exported by `bifrost-types`.
`control.rs` supplies `SyncControl`, the concrete `Control` implementation.
The shared checkpoint, partition, priority, and invalidation hint vocabulary
remains in `bifrost-types` because protocol and transport code also uses it.

`Control::pause` and `Control::checkpoint_now` return
`Result<DurableCheckpointSet, AccountError>`. The set covers all durable change
scopes and backfill partitions for the account. It keeps the last checkpoint
per durable lane, compares independently of lane order, and is empty before
any checkpoint becomes durable. Its private lane identity helper lives with it.

While a boundary is outstanding, an individual checkpoint store call that
exceeds `EngineConfig::reopen_step_timeout`, or an exited writer, returns a
retryable error. The writer tracks each store call separately, including
calls during retirement drains. A slow overall drain can still succeed when
its store calls keep making progress. Enterprise users can retry a pause
whose save stalled without resuming sync or receiving a false durability
confirmation. Pause stays in force and each failed `checkpoint_now` releases
its own share of the checkpoint latch. The store call continues under its
existing owner. Direct writer operations such as acknowledgements and lane
reads still await their writer reply. Detach takes precedence, and a
quiescent account can return its durable set even if the writer has exited.

`InvalidationSink::push` is synchronous so a webhook or Pub/Sub receiver can
inject `WatchEvent` from a non-async thread; `push_attributed` additionally
names the `TopologyRevision` the watch was bound to, so a retired watch cannot
act on the replacement (see "Push"). `SinkPush::Refused` returns the
event for resubmission after pause or saturation. Invalidations are retained as
bounded intent and may widen into a full reconcile; controls are handled
synchronously and may overtake pending invalidations. `AccountControl` reports
capability changes, pause reasons, and resume signals to the consumer.
`PauseReason::TenantThrottle` is reserved and has no producer. The engine
honors tenant throttles through throttle holds.

A webhook receiver can call the sink inside its local tracing span. The
coalesced reconcile runs under the attachment's worker span and records
`follows_from` links to up to eight distinct contributing spans. The cap
applies even when hints widen to a full sweep or wait across merges. The
reconciler spends the links on the first dispatch attempt. Links use the local
tracing subscriber and do not depend on W3C propagation or affect delivery.

## Architecture

```
SyncEngine
  AccountSlot per attached account:
    current: ArcSwap<Incarnation>
    control: SyncControl
    workers: Vec<WorkerTask {join, abort}>
    writer: detachable WriterHandle
    subscriptions: SubscriptionRegistry (this attachment only)
    registrations: SlotRegistrations (engine-wide indexes)
    Multiplexer task        -> per-scope poll + lifecycle + reopen
    Backfill orchestrator   -> partition runner per scope
                               (parks on the account's backfill bound)
    Push reconciler task    -> drains bounded invalidation intent
    Push lane supervisor    -> Account::push_stream -> bounded ingress / recovery
    Ack writer task         -> AckRequest -> CheckpointStore
    Control applier task    -> priority / bandwidth-cap watchers
    Bandwidth feed (optional) -> BandwidthMeter -> control atomic
    Reopen listener         -> worker queue + slot lifecycle inbox -> serial dispatch
    Mutation campaigns      -> bulk_set_flags retry loop
  Shared:
    Scheduler (four-lane: Foreground / Normal / Background / Bulk)
    BudgetGate (global + per-account semaphores)
    CursorRegistry (scope -> cursor; membership index)
    BackfillBound (per account; the backfill bound's wait plus its admission)
    CheckpointStore (consumer-provided; InMemoryCheckpointStore for tests)
    InvalidationSinkInner (per-account SinkTargets)
```

`slot.current` is `ArcSwap<Incarnation>` so reopens are
visible to spawned tasks immediately: every iteration calls
`current.load_full()`. No `RwLock` on the hot path.

`engine/context.rs` owns `AccountSlot`, `WorkerTask` and `WorkerRole`.
`SlotContext` is an alias for `Arc<AccountSlot>`; workers share the installed
slot instead of copying its handles. Recovery borrows the same slot, its typed
writer endpoint and the request's expected account generation. Public
configuration and connection identity remain in `types.rs`.

Detach removes the slot's writer endpoint synchronously, before spawning its
owned teardown task. The task keeps it through the discard drain, then drops
it before awaiting the writer. Workers and callers retaining a slot Arc cannot
pin that endpoint or obtain the next attachment's writer. Already cloned writer
handles still receive the documented bounded final drain. After account close,
detach takes and drops `SlotRegistrations` before releasing the lifecycle
reservation. Old slot Arcs can outlive detach without later unregistering a
fresh attachment's sink, budget, backfill projection, throttles or meter.
This preserves the user's expectation that detaching one attachment cannot
silently disable the account they attach next. The sink's route alone is
retired earlier, under the lifecycle reservation and before the slot leaves the
account map (`InvalidationSinkInner::retire_route`): a consumer push to an
account whose detach has begun answers `NotAttached`, never `Accepted` for an
invalidation its stopping reconciler would not act on. Its ingress is closed in
`DetachingAccount::begin`, after the stop and shutdown signals. Pinned by
`a_detach_in_progress_admits_no_push`.

The slot's throttle handle shares engine deadlines but carries this attachment's
separate retirement token as its recording fence. Worker shutdown at the start
of detach does not retire recording. Retirement happens after account close
and push-registry cleanup, before releasing engine registrations and the
lifecycle reservation. Holds observed during that teardown window survive:
a user reattaching immediately after a provider 429 must honor its wait.
Already recorded account and resource holds survive detach; writes through
the retired handle cannot add or extend them. Retirement and recording share
the deadline-map lock so a concurrent write cannot cross that boundary.
Explicit provider-budget holds remain recordable after retirement
because their identity is independent of the attachment.

Control channel ownership is detachable: `SyncControl` clones share one
optional account-control sender, taken by `stop` at the start of detach.
The slot publishes and subscribes through that handle rather than retaining
another sender. Existing control receivers drain buffered events then see
`Closed`, even if a slot Arc or consumer control clone survives. The retained
engine-state watch publishes `Stopping` and closes at the same boundary;
late subscribers see that terminal snapshot on a closed watch. Pause and
checkpoint requests on a stopped control return an account-detached error,
including when the account was already quiescent. Resume cannot revive it.

The engine uses distinct names for three independent mechanisms:
`cursor::coverage::PublicationStream` keys publication supersession and
acknowledgement, `engine::backfill_bound::BackfillBound` waits for unread-page
capacity and manages scheduler admission, and `push::supervisor::PushSupervisor`
owns push sessions and their recovery. `control::DurableStream` keys durable
checkpoint snapshots by scope and partition. Scheduler lanes remain priority
queues;
`bifrost_types::PushLane` and `PushLaneKind` identify protocol push sessions.
The backfill setting `BackfillConfig::lane_capacity` limits unread pages,
while `EngineConfig::lane_capacity` bounds each scheduler queue.

## Construction

`SyncEngine::builder(store)` and `SyncEngineBuilder::new(store)` require an
`Arc<DynCheckpointStore>`. Use durable storage to preserve sync progress across
restarts, as users expect. Pass `Arc::new(InMemoryCheckpointStore::new())`
explicitly when sync progress only needs to live in the current process.

Builder methods:

- `budget(ConcurrencyBudget)` - sets `EngineConfig::budget`.
- `config(EngineConfig)` - replaces the whole config.
- `with_bandwidth_registry(Arc<bifrost_net_core::BandwidthRegistry>)` on the
  builder or engine configures slot-owned payload budgets. Configure it before
  attaching accounts, using ONE registry across every Net and the IMAP factory.
  Each account has independent inbound and outbound budgets shared across its
  protocol legs. Without a registry, cap forwarding behaves as before. The
  payload smoothing bound is defined in `reference/net.md`.
- `with_bandwidth_meter(Arc<bifrost_net_core::BandwidthMeter>)` -
  accepts `net.meter()` to share the HTTP counters with the engine and the IMAP
  factory. When unset, `Control::bandwidth_observed`
  returns 0 for every account.
- `build()` - validates the budget, constructs the scheduler
  with the configured lane capacity, returns `SyncEngine`.

## Lifecycle

```rust
let control = engine.attach(account_id, factory).await?;
// ... engine drives the account ...
engine.detach(account_id).await?;
engine.shutdown().await?; // explicit cleanup; preferred over Drop
```

`attach`:
1. Take the per-account lifecycle guard
   (`AsyncMutex<HashSet<AccountId>>` on `engine.lifecycle_inflight`)
   and reject duplicate / racing attaches with
   `Error::AccountAlreadyAttached`. The guard is released on
   success, failure and cancellation paths. Before slot installation,
   `AttachingWriter` owns the reservation, opened account, bandwidth budget and
   early checkpoint writer. Cancellation transfers them to an asynchronous
   cleanup task. The writer gets `detach_timeout` to drain and is aborted if
   it exceeds that bound, including when a retained sender keeps its channel
   open. Account close then gets a fresh `detach_timeout`. As on detach, abort
   can forfeit unpersisted acknowledgements and cause redelivery. `attach`
   answers once that bounded phase is over. The reservation is released before
   that answer when the writer has exited by then; an ABORTED writer still
   running is joined first and the reservation released only after its future has been dropped,
   so a write it was parked in cannot land after a successor attach (which
   gets `AccountAlreadyAttached` meanwhile). Pinned by
   `failed_attach_holds_the_id_until_an_aborted_writer_has_exited`.
   The store claim (`claim_attachment`) runs as a task the cleanup owns. An
   attach cancelled while the claim is pending holds the id until the claim
   answers, never aborting it: a claim landing after a retry's would advance
   the epoch past it and fence the retry's writer out. The join is unbounded,
   like the aborted-writer join; a claim task that panics releases the id
   with an error log. Pinned by
   `a_cancelled_attach_holds_the_id_until_its_claim_answers`.
   Cleanup uses the runtime handle captured by attach,
   so dropping the attach future outside an entered runtime does not panic.
   The captured Tokio runtime must remain alive to execute cleanup.
   A failed `attach_inner` does not strand the slot. `detach` holds the same
   guard for its whole
   teardown (see below), so an attach racing a detach of the same id is
   refused rather than admitted into that window.
2. When a bandwidth registry is configured, acquire a strong account budget
   BEFORE opening, and set its cap to `None`, matching the initial control
   channel. A failed open releases this owner by RAII. The budget moves into
   `AccountSlot` on success and stays alive across replacement opens until
   detach releases the slot. The ControlApplier writes cap changes directly to
   this budget as well as forwarding to the current Account, so changes during
   a slow replacement open take effect immediately. Replacement opens reuse
   the same budget and its current cap and schedules. Applying the cap to a
   replacement account holds the control snapshot through its setter, so a
   concurrent control change cannot be overwritten by a saved cap.
   `factory.open(account_id).await` -> `OpenedAccount { account,
   skipped_scopes }`. The engine threads its own `AccountId` through
   so the protocol crate can register against `bifrost-net` /
   `MeterSink` / trace correlation under the same key the engine knows
   the account by. The skip lane - parts of the surface the protocol
   crate discovered but could not bring up (an unreachable foreign
   JMAP account, a failed composed-DAV open), each with its classified
   error - is warn-logged and stored on the slot;
   `SyncEngine::open_skipped_scopes(account)` exposes the current
   lane. `Err(_)` still fails the attach as `OpenFailed`: the contract
   reserves it for the primary surface being unavailable, precisely
   because this path has no retry budget (only the reopen path does).

   This open-time lane is the only skip lane the engine STORES. For the
   page-level lanes see "Page loss lanes" below.
3. Read `capabilities()` (snapshotted on the slot).
4. `discover_topology()` yields the ordered cursor scopes and provider
   namespace evidence. The default adapts `discover_cursor_scopes()` without
   certifying absence. Attach and replacement retain the discovery evidence
   on `AccountTopology`; an incomplete stream or unclassified scopes
   withhold absence authority. For each scope, `establish_initial_cursor(scope)`:
   - `Ready(cursor)`: persist, start `changes_stream` immediately.
   - `EstablishViaInventory`: defer to backfill; the inventory
     pass's terminal `Done` carries the cursor.
   - Error whose derived `RecoveryClass` is
     `Engine(DisableScope(_))` (`scope_local_establish_failure`,
     pure): SKIP the scope, log, keep attaching. The protocol crate
     has already classified the failure as independently
     quarantinable (a revoked shared mailbox, an unreadable public
     folder), and the running path honors that via `disable_scope`;
     this is the same rule at attach. Previously every establish
     error propagated, so one dead share failed the whole account
     and the consumer got no sync at all, primary mail included.
     Any other error still fails the attach.
5. `discover_memberships()` -> populate `CursorRegistry`
   membership index for push-hint routing. `CursorScope::covers`
   in `bifrost-types` is the shared topology mapping (account-wide
   cursors cover every membership; folder-typed cursors cover the
   matching folder; query cursors cover the matching query). A `Mailbox`
   membership only matches a type-qualified folder or type cursor for Email,
   Mailbox or Thread. Contact and calendar types cannot claim it by string
   equality. `Folder` memberships have no type tag and retain exact FolderId
   matching; their identity cannot disambiguate equal mail and DAV folder ids.
   Every refresh (this one, the deferred inventory worker's, a scope
   re-establishment's, reattach staging's) links each batch in one registry
   cut fenced on the topology generation its account belongs to and on each
   target scope's incarnation from the batch's snapshot: a scope deleted or
   re-established meanwhile gets no edge back, and a refresh from an account
   a cutover replaced links nothing and ends quietly. The deferred worker
   and scope re-establishment sample generation and account handle together
   under the registry lock and pass that generation into the refresh.
   Attaching and staging use the entry-sampling form on private registries.
6. Spawn workers: ack writer, control applier, push reconciler,
   push lane supervisor, multiplexer,
   backfill orchestrator, deferred-inventory worker (if any),
   reopen listener, bandwidth feed (if a meter is wired). Store
   all `WorkerTask`s. The push lane supervisor parks while
   `effective_push_lanes` is empty and wakes on the reopen-generation signal,
   so a capability change does not require spawning a new task.
7. Return `SyncControl`.

Any error after `factory.open` and before slot installation closes the
opened account best-effort before returning, so failed discovery or
establishment cannot strand protocol workers or connections.

`detach` removes the slot, takes its writer endpoint, sends `Stop` and
cancels shutdown before spawning the owned teardown task. That task awaits
stream workers, drains the writer, waits for the reopen lock, closes the
current account and releases the slot registrations. Each waiting phase has
its own `EngineConfig::detach_timeout` (default 5s); stragglers are aborted. The
repair worker cancels its drive on shutdown and aborts and joins its child
attempts before exiting. Detach waits for that join even if the worker
deadline has elapsed, so provider close follows release of repair streams,
drive leases and establishment owners.

Worker awaits are two-phase and ORDERED: every stream worker first, the ack
writer last. Each stream worker holds a clone of the writer's request sender,
so the writer's channel only closes - and the writer only drains and persists
what it already received - once they are all gone; waiting on the writer first
burns the whole `detach_timeout` and then aborts it with unpersisted work. The
writer is identified by `WorkerRole::AckWriter` through `take_ack_writer`, not
by its spawn position. It IS spawned first, and the predecessor read
`drained[0]` on that basis - an unannounced coupling between spawn order and
teardown order that any reordering of the spawn block would have broken
silently.

Each teardown PHASE carries its own fresh `detach_timeout`; they do not share one
deadline. There are four: the worker awaits, then the writer phase (the teardown
discard drain and the ack writer's final drain, which run while the writer is the
last worker alive), then the wait for the slot's reopen lock, then
`Account::close()`. The four timed waits total up to `4 * detach_timeout` (20s at
the default), plus any repair child drain beyond the worker deadline.
All four timed waits reach their limits only when a wedged worker, a
checkpoint store that stops answering, a reattach wedged inside a provider
call, and a provider close that never returns all coincide.

The reopen-lock wait is what makes detach and a consumer-driven `reattach`
exclusive. A reattach is not a worker, so nothing else orders the two: the
writer phase waits for it only incidentally (an in-flight reattach holds a clone
of the writer's sender, so the writer cannot drain until it returns) and only
for that one budget. A reattach outlasting it used to race the close: detach
closed the old account while the reattach swapped in a replacement nobody would
ever close, and the reattach then closed the old account a second time. Reattach
holds the lock from its open through the swap and the close of what it replaced,
so detach takes it around its load and close: an in-flight reattach finishes
first and detach then closes its replacement, and one that has not opened yet
waits, sees the cancelled shutdown token, and opens nothing. On a lock-wait
timeout the close proceeds without the lock, with a warning. Which account it
closes stays exact even then: detach sets the slot's cutover seal
(`AccountSlot::cutover_sealed`) before it cancels the token, and a reattach
swaps `current` only under that seal while it is unset, so an overrunning
reattach either swapped first (detach loads and closes its replacement, and the
reattach closes the old account) or finds the slot sealed and unwinds as an
abort, closing its own replacement and returning an error. The replacement's
scope discovery and membership read, which most often overran, end on the
slot's shutdown token (they only read the replacement, which the abort closes,
and the membership read links only into the staged registry, so a partial
index is never installed), and a shutdown check follows the read, so such a
reattach asks the replacement for no push and deletes none of the old
subscriptions. `factory.open` ends on the shutdown token too: its future is
dropped while the reopen guard is still held, so whatever it recorded before
the drop is ordered ahead of `remove_account`'s `forget_account` exactly as a
failed open's is, and `AccountFactory::open`'s contract forbids work outliving
the drop from publishing or removing factory state for the id. A detach
therefore never waits on a factory that does not answer. What the lock still orders is push
teardown, which a timed-out wait skips and reports unconfirmed; and an aborted
reattach's provisional-row rollback is a writer request, so once detach has
stopped the writer it is lost. Losing it costs nothing durable: every
provisional row is written with its change-lane purge mark, so the next
attachment purges it rather than resuming it (see "Provisional state" below).

The per-phase budget is not a nicety. A shared deadline silently zeroes whichever
phase runs last, so a provider stream that neither yields nor ends - on any
worker poll without a shutdown arm, such as the deferred-inventory worker's
membership refresh - burnt the whole budget in the worker phase and left the writer to be aborted IMMEDIATELY, with `remaining == 0` and no
drain at all. That is exactly the "writer aborted with unpersisted work" outcome
the two-phase ordering and `take_ack_writer` exist to prevent, arrived at by a
different route. Pinned by
`tests/detach_close_clamp.rs::a_straggler_worker_does_not_cost_the_ack_writer_its_drain`.

A writer that exhausts its OWN budget is answered explicitly rather than falling
through the generic straggler path (`await_ack_writer_until`, not
`await_worker_until`). It is either blocked in the `CheckpointStore` or still
waiting on its request channel: every ENGINE-side sender is gone by that point,
and a retained `BackfillCheckpointWriter` holds the writer only weakly (see
Lifecycle), so the channel stays open only for a consumer call in flight at
detach. The diagnostic must not name the store as the culprit. Abort is still the only
available outcome (the account is gone; no caller can reach the writer for a
retry; waiting longer only lengthens the bound above), but it gets its own log
line, because the acknowledged work it was carrying is precisely what the drain
exists to persist. The consequence is redelivery, not loss: an acknowledgement is
durable only once the writer says so, so the account resumes from an older
checkpoint on the next attach.

An abort takes effect at the task's next yield, so a writer inside a poll - a
store call that has not returned - outlives the `abort()` call. The id is
therefore not released until the aborted writer's exit has been OBSERVED. The
owner takes the writer out of `slot.workers` before spawning `run` and hands its
`JoinHandle` to a witness task (`WriterWitness`), which publishes the exit only
after the join answers; `run` waits on and aborts the writer through it, and a
handle held by `run` would die with it on a panic. When the writer has not
exited by the end of `run`, the owner aborts it (idempotent), answers the
caller, then awaits the witness and only then releases the reservation. The
detach bound above is about the answer, and holds; the id's reuse waits for the
old writer, and a same-id attach meanwhile gets `AccountAlreadyAttached`. With
the writer's exit already observed the id is released before the answer, as
before, so an immediate retry never sees a spurious refusal. Stream workers keep
abort-and-move-on: they reach the store only through the writer, whose drain
ends only once their senders are gone, and joining them could deadlock detach
against a consumer holding a `push_health` watch borrow while the push
supervisor blocks in `send_replace`. A `CheckpointStore` that detaches its own
work (`spawn_blocking`) can still land it after the future is dropped; the
attachment fence stops that at the store: attach claims the account
(`CheckpointStore::claim_attachment`) before seeding proof order, every write
carries the claimed fence, and the store refuses one older than the latest
claim (`Error::AttachmentFenced`), after which the displaced writer stops for
good. The fence orders owners; it does not hand a displaced writer's unwritten
work to its successor. Residue: a writer whose poll never returns keeps the id
reserved for as long as it does not.

`Account::close()` is clamped too, and every await in the teardown now is. Its
budget is a FRESH `detach_timeout` rather than the remainder of the worker
deadline: detach has always been "worker awaits
PLUS the trailing phases", and sharing the deadline would take the close budget away
whenever a straggler had already spent it, reporting a healthy close that needs
one round trip as hung. A TIMED-OUT close is treated exactly as a FAILED one -
warn, drop the handle, carry on to the registry cleanup, report success to the
caller - because no other outcome is available to it: the slot left
`engine.accounts` at the top, so nothing can reach the handle for a retry, and
retaining it would keep a dead incarnation's connection reachable under an id a
fresh `attach` may already have claimed. The two get distinct log lines, since
"the provider refused" and "the provider never answered" want different
follow-up. Pinned by `tests/detach_close_clamp.rs`, whose four tests separate a
clamped hang from a refusal by elapsed budget and by whether the close future
ever completed, and pin both trailing phases against a straggler worker.

The whole teardown runs under the same `lifecycle_inflight` guard
`attach` takes, claimed together with the slot removal under one lock
acquisition. The slot leaves `engine.accounts` at the top while the
registry cleanup (invalidation sink, budget gate, backfill registry,
bandwidth meter) happens at the very bottom,
after up to four `detach_timeout` budgets of worker awaits, writer drain, the
reopen-lock wait and `Account::close()` (five for `detach_with_teardown` and
`remove_account`, whose push deletes get a budget of their own; a removal whose
close phase could not take the reopen lock waits one more `detach_timeout` for
it before answering, so its factory forget cannot race an in-flight open).
Without the guard an attach landing in that window saw no slot, no
in-flight entry, succeeded, and then had its brand-new registrations
unregistered by the detach's tail - leaving an account that reported
itself attached while silently dropping every out-of-process push
(`push` returns early on a missing sender), with nothing logged. A
racing attach now gets `AccountAlreadyAttached`, which is literally
true: the incarnation is attached and draining. A racing detach, and an
attach still in flight, both yield `AccountNotAttached`. Pinned by
`tests/attachment_lifecycle.rs::attach_cannot_land_inside_an_in_flight_detach`.

Throttle deadlines are engine-owned and survive detach until expiry. They
describe provider holds on stable account identities or shared budgets, so
detaching and reattaching must not let a user bypass a provider wait. Expired
entries are pruned opportunistically during throttle lookup. Account close
refusals are observed before retirement, as are subscription cleanup failures
that arrive during the teardown window. Workers, queued requests and racing
reattach cleanup can still finish in that window; their observations describe
the draining attachment and are accepted. Once teardown retires the handle,
even those paths cannot extend account or resource holds inherited by a new
attachment. Explicit provider budgets remain independent of retirement.

Once detach claims the reservation and removes the slot, it synchronously
raises the teardown signals (`DetachingAccount::begin`: inert departure sweep,
`Stop`, shutdown cancel, capacity wake) and spawns an owned `DetachingAccount`
task before its next await, so a slot absent from the account map always has
its departure sweep inert. Cancelling the
caller, including before that task's first poll or during its final lifecycle
lock acquisition, leaves teardown running. The task owns the removed slot,
writer sender and registry handles, and releases the reservation only after
registry cleanup finishes. Merely releasing the reservation on cancellation
would let a replacement race old workers and old registry cleanup. Cleanup
requires the Tokio runtime to remain alive.

A panic in that teardown must not keep the id reserved for the engine's
lifetime, which is what it used to do: the task unwound before reaching the
release, and every later attach of the id was refused until the app restarted.
An enterprise user removing and re-adding an account expects that to work, so
the release is made unwind-proof in two layers. Provider calls are contained
where they are made: a panicking `close` (raised building its future, polling
it, or dropping it at the timeout) is handled like a refused one, a panicking
push delete like an unconfirmed one, and the factory's forget hook was already
caught; `run` and `take_writer` no longer `expect` on poisoned locks. Behind
that, `run` executes on its own spawned task, and when it panics anyway (an
engine bug) the owner salvages the slot - aborts any workers still listed,
drops the subscription registry with the stranded warn, retires throttles,
drops registrations - then releases the id and answers
`Error::TeardownPanicked` (a `remove_account` whose forget is deferred behind a
held reopen lock answers first and releases once the forget runs, as it does
without a panic). `begin`, which runs before either boundary exists, still
reaches the poisoned-lock `expect`s in `SyncControl::stop`; nothing on a
provider path poisons those locks. Workers `run` had already drained are
aborted by a drop guard, so an unwind cannot leave them running. The ack writer
is not among what salvage has to reach: its witness belongs to the owner, which
joins it before releasing the id exactly as on the ordinary path. Stream
workers aborted by the guard are not joined, as on the ordinary path; stranding
the id was judged the worse outcome. Pinned by
`a_panicking_provider_close_still_releases_the_id`.

`shutdown(self)` cancels the engine-root token FIRST, then enumerates attached
accounts and calls `detach` for each (logging but not failing on per-account
errors). Strongly preferred over relying on `Drop`, which can only fire a
best-effort sync cancel.

Cancel-first is load-bearing. Every slot's shutdown token is a child of the root
(`engine/attach.rs`), so the cancel trips the same token `DetachingAccount::begin` cancels
per account, only earlier and for all accounts at once. Cancelling AFTER the
sequential loop - which is what it did - left the last of `N` accounts fully
operational (polling, publishing, writing) for up to
`(N - 1)` worst-case detaches after the consumer called `shutdown`: a caller
that believed it had stopped the engine had only started a queue whose tail was
still working.

What cancel-first claims is narrow: **cancellation is REQUESTED for every
account before cleanup begins.** It does not establish quiescence and does not
mean publication has stopped.

**Respond promptly**: the control applier, the bandwidth feed, the push lane
supervisor (which then drains its sessions within `drain_bound`), the
multiplexer main loop, the push reconciler, and backfill and
deferred inventory while in their subscriber / pause / throttle / capacity /
admission waits.

**Stop at the next poll boundary, but on different signals.**
`BackfillRunner::run_partition` selects the account shutdown token at its
`inventory_partition_stream` poll (through its required `PagePublisher`) and returns
`Error::ShuttingDown`, which withholds both the partition outcome and the scope
completion marker. `InventoryFusion::run_stream` does the same with its own
publisher shutdown token at its provider poll - the slot's shutdown token for the
deferred-inventory worker, the recovery context's for re-establishment - and
also returns `Error::ShuttingDown` rather than `NoCursor`, which callers would
read as a finished walk. `drive_changes_stream` selects the account BOUNDARY at its
`changes_stream` poll - `Stop` and `Pause`, never `CheckpointNow`, which is the
one request that genuinely needs a checkpoint-bearing item to satisfy - so it
stops when that account's own `detach` publishes `Stop`, which for a later
account in the shutdown loop is some time after root cancellation. The per-scope
poll task and the push reconciler additionally select the shutdown token around
the whole drive, and the poll task selects its per-scope token too, which is
what releases the drive LEASE when a scope is deleted or restarted while the
account boundary is still `Run`. The push reconciler also selects shutdown
around its engine-directive send on the bounded reopen channel, so a full
channel behind a busy listener cannot outlive shutdown; that send holds no
admission, lease or activity, so it never blocks a pause from draining. The
per-scope poll task's engine-directive send selects shutdown the same way: poll
tasks are not detach workers and nothing holds their handles, so a parked send
would otherwise outlive detach. It does not select the per-scope token, because
the directive may be account-wide. The attached lifecycle reader hands work
to the slot's inbox without waiting for the listener. A deletion retires every scope it names locally (cursor, fence,
epoch, poll token) before enqueueing supervisor bookkeeping. The user's view
can therefore drop a deleted folder even while the checkpoint store is
stalled. The multiplexer aborts the reader when it exits. Standalone
multiplexers still send to the consumer's channel after retiring every scope
in the event.
Work already queued ahead of the deletion cannot tell from the epoch whether
it is handled, so the reader also marks each deletion pending before it bumps
any epoch (`PendingDeletions` in `multiplexer/deletions.rs`). The mark travels
inside the engine-private `SupervisorRequest::Deletion` envelope and is
released by the listener under the reopen lock after it retires obsolete
topology, or dropped when the inbox closes at shutdown. A reattach leaves
already queued entries in place. Before enqueueing deletions, the reader
registers one retirement op for all affected scopes and both lanes, removes
their durable snapshots, and starts a detached attempt to invalidate those
lanes in the store; the reader does not wait for it, so a store that never
answers cannot stop lifecycle processing. The registration gates the lanes
and the writer resolves that same op through an independent wake, its timed
retry and at detach.
A cancelled send or an undispatched request therefore leaves the writer
responsible for making the retirement durable. The listener still orders parked repairs and
topology changes and releases the mark under the reopen lock.

The mark gates establishment decisions; it is not a publication barrier. What
orders a scope's retirement against publication is the scope fence raise,
which `PendingCoverage::with_scope_fence` serializes against every
fence-guarded send under the coverage lock. A send that wins that lock is
ordered before the retirement even if the reader has already taken the mark,
and is indistinguishable from one admitted a moment before the mark: the
provider deletion had already happened either way, and ingress retires its
checkpoints as it does for any established folder. A send
holding the retired fence that loses the race is refused. Advisory sends that
take no fence (warnings, terminations) are outside this ordering.

While a scope's
mark holds, every fresh establishment of it declines: `establish_if_absent`
(a queued `ScopeCreated`, a parked or recorded restart), `establish_without_reset`,
the schema reset's owed scopes, and a scope restart, which rechecks it, with
the epoch it was admitted at, under the scope's owner before deleting anything
(and announces a capability downgrade only after that recheck). A count, not a
flag: with `Deleted`, `Created`, `Deleted` queued, the create between them
still sees the second deletion. A consumer-built `ReopenSender` carries no
witness, since nothing in its handshake consumes marks. Pinned by
`a_create_queued_between_two_deletions_establishes_nothing`,
`a_restart_of_a_folder_whose_deletion_is_pending_does_nothing`,
`an_unattributed_restart_does_not_adopt_an_epoch_moved_since_admission` and
`a_deletion_stays_pending_until_its_request_is_handled_or_refused`.

Reattach discovery reads the mark too, after sampling the scope's epoch, and
establishes, stages and waits on nothing for a scope whose deletion is pending:
inventory it walked for a deleted folder would reach a consumer that already
dropped the folder, and the later purge cannot take it back. It cannot simply
skip the scope either: the replacement's listing may show a folder recreated
since, which no lifecycle event will report to the replacement's reader. So the
cutover owes the scope a discovery revalidation, bound to the installed
generation and held in `PendingDeletions` rather than with the parked scope
repairs, because the deletion handler revokes every parked repair of the scope
and this obligation exists to outlive that deletion. Before the provider lists
the scopes, the reattach snapshots every scope's deletion state: whether a
deletion is pending, and its deletion revision (a per-scope count of marks ever
taken, which survives the count returning to zero). The cutover owes one for
every discovered scope whose deletion was pending at the snapshot, is pending
at the cutover, or whose revision moved since the snapshot, so a deletion that
predates the listing, or is raised mid-attempt, or is raised and dropped
unhandled before the attempt reached the scope, still leaves the second look
owed. The obligation runs once no deletion of the scope is pending (the first
of two does not release it), whichever way the last request ended: the
listener gives a batch of runnable revalidations one turn between two
requests, under the reopen lock, drops each whose generation has moved on (the
newer replacement's discovery owns the scope), asks the installed account to
list its scopes again within the close budget, and establishes a scope still
listed through `establish_if_absent` at the epoch it sampled before the read.
A deletion raised at any point since the obligation was claimed (a moved
revision) owes it again; an epoch moved with no deletion raised is another
retirement, a quarantine, which ends it. A failed or unanswered read is
retried on the capacity recheck against the epoch the failed attempt sampled,
unless a deletion was raised meanwhile, so a quarantine during the delay is
not undone. Pinned by
`a_folder_deleted_during_a_reopen_is_established_only_after_its_deletion_clears`,
`a_deletion_dropped_before_the_cutover_still_owes_the_skipped_folder_its_revalidation`,
`a_deletion_raised_after_the_listing_owes_its_folder_a_second_look`,
`a_deletion_pending_at_the_listing_owes_its_folder_a_second_look`,
`one_rediscovery_establishes_only_listed_folders_of_the_installed_incarnation`,
`a_failed_rediscovery_retries_without_undoing_a_quarantine_since` and
`a_revalidation_runs_only_once_the_last_mark_clears`.

In every case cancellation stops the loop at a poll boundary. It never
interrupts the processing or publication of an event the stream has already
RETURNED TO THE LOOP: the registration and the broadcast are synchronous and a
`select!` cannot split them. It can, however, discard an item that became ready
in the same poll as the cancellation - the changes drive's select is unbiased,
so either branch may win, and the runner's is `biased` toward cancellation on
purpose. So the honest guarantee is not "declines to read another event" but
this: no publication is ever partial, and no cursor advances past an item the
consumer did not receive, so a discarded item is re-read by the next drive.

**Do not**: the deferred-inventory worker's membership refresh after a
successful establishment (`link_discovered_memberships`) does not select on
cancellation while reading `discover_memberships`, so a wedged provider stream
there keeps the worker alive until teardown aborts it at the deadline. The
detach teardown tests use exactly that as their straggler.

The push reconciler shares the registry's scope lifetime and drive tokens.
Deletion or cursor replacement releases its lease even when the provider is
stalled.

Because the engine now drops pending provider streams as a matter of routine -
on every pause, not only at teardown - `Account::changes_stream` requires its
streams to tolerate that and leave the account usable, and states so.

**The reopen listener is both**, and which one depends on what it is doing when
the token fires. Idle, its select covers the wait for the next request and it
exits at once. Inside `handle_account_error` it does not: the recovery backoffs
and the replacement-open boundaries consult the token, but the provider calls,
writer requests, scope re-establishment and membership discovery it awaits do
not, so a wedged provider operation keeps that worker alive until its own
account reaches its worker deadline.

The attachment shutdown token trips each active submission's `BulkStop`.
When a bulk mutation campaign observes shutdown, it records
`Error::ShuttingDown`, releases activity and admission, and continues polling
for up to one `detach_timeout` from observation. The deadline wins even when the provider
stream keeps producing events. Provider close proceeds independently.
A user removing an account keeps already-decided verdicts, including replacement
IDs from committed moves. During root shutdown, the mutation surface stops
admitting new work even for an account several detach budgets away. Its read
surfaces can still be discoverable and its writer can accept acknowledgements
while the account waits its turn.

A strict publication cutoff is a separate, deliberate change, and would have to
be named as one.

Detach stays SEQUENTIAL. Cancel-first already lets the cooperative workers
across all accounts wind down concurrently; sequential cleanup then limits the
overlap of discard processing and provider closes without changing failure
attribution, and a dying process is the wrong place to introduce fan-out. The
conservative total is therefore still `4 * N * detach_timeout` plus overhead -
typical joins get faster, but an unresponsive provider operation or a slow store
still justifies the bound.

The reattach path (driven internally by `EngineDirective::RestartAccount`
through the reopen lane, and public as `SyncEngine::reattach`) is a
staged reattach. It opens a replacement,
reapplies priority and bandwidth, rediscovers cursor scopes and
memberships into a temporary registry, establishes newly-appeared
scopes, removes vanished cursors, recreates registered push
subscriptions whose requested scopes still exist, refreshes the
capability snapshot, and then swaps the
handle and registry topology. Right after the synchronous cutover it
replays priority and bandwidth policy onto the replacement. During staging
the applier serves the installed account. Users expect changes made during
reconnect to reach the replacement without setting them again. Detach revokes
the attachment's authority at the bandwidth budget write, so an old setter
that resumes after a fresh attach cannot restore the old cap. On a successful
swap the replacement
open's `skipped_scopes` replace the slot's stored lane, so a healed
namespace disappears from `open_skipped_scopes` and a still-degraded
one reappears with a fresh classification. The public entry is what a consumer pairs
with `capabilities().discovers_foreign_namespaces_on_rediscovery`: when that
flag is true, a share granted after the last open surfaces only through
this rediscovery, and the scheduling cadence (how often the reattach's
wire cost is worth paying) is consumer policy - the engine does not
schedule speculative reattaches on its own.

That flag is advisory TO THE CONSUMER, not a promise the engine keeps.
Nothing in `bifrost-sync` reads it: it is not an input to any engine
decision, and no internal caller of `SyncEngine::reattach` exists at all.
It reports rediscovery POTENTIAL (IMAP derives it from NAMESPACE, JMAP is
constitutively true), and a consumer that wants shares granted after open
to appear must read it and drive `SyncEngine::reattach` on its own clock.
The engine will not grow a rediscovery timer: the right interval depends
on things it cannot see - whether the app is foregrounded, whether the
connection is metered, whether shares are common in the deployment - and
a reattach is a full staged operation with real wire cost, so an interval on
the consumer's side is both cheaper and better informed. An
`EngineConfig` interval was rejected (default-off would go unused,
default-on would be wrong for most deployments); an
`accounts_awaiting_rediscovery()` accessor that exposes the candidate set
without owning the clock is the alternative to revisit first if consumer
footwork turns out to be the problem. The slot's `current` is an
`ArcSwap<Incarnation>`: the account together with the account generation it
was installed under (zero at attach, one more per committed reattach), swapped
as one value under the reopen lock. A generation watch, published after the
swap with the same number, wakes the push and lifecycle readers even when
their old streams never end; it is a wake signal only, and a stale recovery
request is judged against the installed incarnation, never against the watch,
since a read of the watch and the account could straddle the cutover.

Recovery requests are stamped with the generation of the incarnation whose
operation failed: `Recovery { stamp: Stamp::Incarnation(g), .. }` from push
lanes, poll drives, the lifecycle reader's stream terminations, push reconciler
drives, direct-call restart advice and mutation campaigns (every read-back,
item and stream directive), and the deferred inventory worker's in-task
dispatch. A push lane's stamp can lag its account across a cutover, never
lead it (see the push lane section); a lagging stamp is only declined and
raised again. Every engine-directive arm declines a stamped request under
the reopen lock, before any effect, once a different incarnation is installed:
two drives failing on one connection both raise `RestartAccount`, and only the
first may replace it; a stale `SchemaIncompatible` or `DisableScope` must not
reset or disable the replacement. Declining is safe because the replacement's
own workers re-drive the preserved cursors and streams and raise the directive
again if the fault persists, and a cursorless deferred scope is established by
reattach's own discovery. The only `Stamp::Unattributed` producer is a
termination through the unattributed consumer door, `InvalidationSink::push`,
which acts on whichever incarnation is current: that push names no instance,
and sampling the current generation at push time would label an event that may
predate a reattach with the replacement's identity. A consumer that binds its
watch to a `TopologyRevision` uses `push_attributed` instead, which stamps the
incarnation the revision names (see "Push"). The decline
is pinned by `a_stale_stamped_recovery_is_declined_after_its_account_was_replaced`; the
producers' stamps by `a_lifecycle_termination_is_stamped_with_its_streams_incarnation`,
`a_deferred_walk_recovery_is_stamped_with_the_incarnation_it_walked`, and the
campaign's three directive lanes by
`a_campaigns_scope_directives_are_declined_after_its_account_restart` (item),
`a_campaigns_termination_directive_is_declined_after_its_account_restart`
(stream termination) and
`a_campaigns_read_back_directive_is_declined_after_its_account_restart`
(read-back), alongside the poll-drive and reconciler tests.

An account generation cannot tell a scope's cursor from its replacement: a
`DisableScope` queued behind an establish-if-absent that restored the scope at
the same lifecycle epoch would quarantine the fresh cursor. A poll or push
reconciler drive whose scoped directive targets the scope it drove therefore
stamps `Stamp::Scope { generation, incarnation, epoch, drive }`. It carries
the account generation, registry incarnation, lifecycle epoch and the drive
fence captured with the leased cursor. The drive samples epoch and incarnation
before its post-admission fence check, so a sample that crossed a delete and
reinsertion never drives. The listener puts the scope
and epoch on `RecoveryContext::attributed` and the incarnation beside it;
`stale_attribution` then declines a `RestartScope`, `DisableScope` or
`DowngradeCapabilityForScope` for that scope, under the reopen lock and before
any effect, unless the registry still holds that incarnation at that epoch. A
restart acts at the attributed epoch and rechecks it and the incarnation under
the scope's establishment owner. It compares its drive fence and consumes the
entry in one registry write. If a replacement wins, the provider's verdict
belongs to the old cursor. The engine tries the replacement and acts on any
verdict raised by that drive.
The registry reads the registration and its scope drive counter in one
lookup. Provider deletion advances the lifecycle epoch before retiring the
registry entry, so a drive that samples in that interval can pair the new
epoch with the retiring cursor. See
`a_queued_quarantine_spares_a_cursor_restored_since_its_drive` and
`a_drive_stamps_scope_identity_only_for_the_scope_it_drove`.

`Stamp::at_receipt` samples scoped verdicts as the engine receives them.
Push lanes without a provider observation sample on receipt, campaigns
sample each classified submission or read-back verdict, direct calls sample
their restart advice, and attributed consumer pushes sample at ingress.
A scoped verdict carries the current
cursor incarnation or, for a vacant scope, the current scope drive counter.
The counter distinguishes uninterrupted vacancy from an install followed by
a reset that left the scope vacant again. Account-wide verdicts retain their
account stamp. Receipt attribution fences later engine work. IMAP also
checks its assignment when accepting or yielding a scoped push refusal.
The IMAP refusal carries the engine's scope identity from before SELECT or
NOTIFY, so a restore between provider yield and engine receipt still fences
the refusal (see `reference/imap.md`, push lifecycle).

Deferred inventory and inline scope repair sample the same identity before
releasing the scope's establishment owner, using the walk's original
lifecycle epoch. Quarantine checks the attribution again after acquiring that
owner because a deferred install can commit while the reopen lock is held.
An Outlook user whose shared folder came back expects it to keep syncing.
Its own poll reports any revocation that persists, and a fresh cursor from
an inline scope repair rejoins IMAP push even when the earlier refusal had
only excluded the folder locally.
Campaign handoff still waits for the action to release its admission
guards. Repeated verdicts about one cursor coalesce, while a verdict about
a fresh cursor is eligible for handoff.

Cursor and membership topology live under one registry state lock, so
reattach replaces both atomically. The same replacement increments a
registry generation while holding that lock. Every live change drive
captures the generation with its scope lease and conditionally publishes
the batch and installs its cursor together under the state lock. The swap
also overlays the final live cursor snapshot onto every retained scope.
The live registry owns per-scope drive fences, including counters for absent
scopes. Public cursor replacement and deletion advance that scope's counter.
Topology staging preserves these counters and advances the separate account
fence.
A batch from an old handle that finishes after cutover is therefore fenced
out before broadcast or durable ack, instead of rolling either cursor copy
backward. This fencing avoids waiting for an unbounded old stream during
a reattach.

Scheduled-send cancellation forwards the provider's `CancelSendReceipt`
unchanged. A confirmed withdrawal can reach the caller with restoration
unconfirmed, so the caller can report that the send stopped while the draft
is still being reconciled. `abandon_scheduled_send_claim` forwards a
user-authorized release of an unresolved provider claim.

## Page loss lanes

`Page<T>` carries two lanes beside `items`: `failed_ids` (resources the
provider fetched but could not materialize - an unparseable vCard, a
resource refused inside a 207) and `skipped_scopes` (scopes a multi-scope
walk quarantined rather than visited, each with its classified error).
Absence of results from a skipped scope is missing data, not evidence of
absence.

`Page` appears only on on-demand QUERY surfaces (`search`,
`search_messages`, `contacts_list`, `contacts_search`, `directory_*`, the
calendar list/range walks, `scheduled_sends_list`), never in the background
sync pipeline, which runs on streams and `SyncEvent`. The engine forwards some
of them (`contacts_list`, `events_in_range`, `event_search`, `directory_search`,
`directory_groups_list`, `directory_group_expand`, `scheduled_sends_list`,
whose skipped scope is a Submission owner whose queue could not be fully read)
and does not expose the
rest (`search`, `search_messages`, `contacts_search`) at all, so in every
case the consumer physically receives both lanes in the returned `Page`.
That copy is the actionable one: it names the scopes and carries their
errors.

What the engine adds is an announcement, not a record.
`announce_page_loss` emits ONE `SyncEvent::Warning`
(`WarningKind::Engine(EngineNotice::IncompletePage { skipped_scopes, failed_ids, truncated })`,
with a `next_action` pointing at whichever signals are present) on the
account's normal change stream when a forwarded page comes back with
either lane non-empty or with `Page::truncated` set. Truncation joins the
lanes because a result limit (a CardDAV directory gateway's 507, or
overflow past the caller's limit) otherwise reads as an ordinary end of
results, where an enterprise Outlook user searching the directory expects
"there may be more results". It warns even beside a `next_cursor`: the cut
part has no continuation. The message carries COUNTS only - `failed_ids`
holds native provider identifiers, which are not user-safe text. A page
with both lanes empty and `truncated` unset emits nothing.

The stream is the one of the attachment that SERVED the call: the
passthrough (`direct_page`) resolves the slot once, before the provider
await, and publishes through that slot's delivery. A detach plus a fresh
attach under the same id while the call is in flight must not put the old
attachment's warning on the replacement's stream, which never ran the
query; once detach has closed the serving delivery the warning is dropped,
and the returned `Page` still carries every signal. An in-slot `reattach`
keeps the slot and its delivery, so a page from the retiring incarnation
still warns on the account's stream.

This is deliberately an event rather than engine state, and the reasoning
is worth keeping: a page lane is true of one walk at one moment. Unlike
the open-time lane there is no later point at which it can be said to have
healed, so accumulating it would need an invented expiry, an invented
dedupe key, and a cap. Worse, an accessor would be systematically
incomplete - the query surfaces the engine does not expose would never
contribute - so it would report "no skips" while a direct `Account` call
had just quarantined three scopes. A warning stream makes no completeness
claim; a queryable lane named after the data would.
If every requested scope of a registered push subscription vanished,
the record is dropped rather than widened to all discovered scopes; its
old handle is explicitly unsubscribed before the swap. The pass buys one
retry on the issuing account for a first live-handle refusal without a
pending wait. It tries the other handles before it aborts and records each
failure, so the retry can carry the remaining handles. A refusal with a
pending wait keeps its deadline on the handle. If the replacement commits,
the old handle crosses as an owned orphan, while any recreated coverage
carries the consumer's intent. On abort for another reason the old row
keeps its desire. Later reopens and the orphan timer skip that handle
until the deadline. An enterprise user expects mail to reconnect while
old push delivery is being cleaned up.
The pass is bounded by ONE close-budget deadline (`detach_timeout`), as the
replacement unwind is, since it runs under the reopen lock. Only a `Live`
row can block the swap: one whose delete is refused without a pending hold,
times out or panics becomes `LiveTeardownFailed`, one the deadline leaves untried becomes
`LiveTeardownDeferred`, both stay `desired`, and the attempt aborts with the
provider's refusal, or `PushTeardownUnconfirmed` when no refusal explains
it. Every other row that fails or goes untried is carried as an orphan, so a
stall costs one aborted attempt too. Deferred rows are tried first on the
retry, then `Live`, then rows whose delete already failed: a priority for
the handle that never got an attempt on the account that minted it, not a
guarantee, since the deletes ahead of it can spend the retry's budget as
well and it then crosses the swap as an orphan. The RECREATE ask is waited
for only within the close budget, and never cancelled, because a dropped call
may have created a subscription it never returned: see "Engine push asks"
below.
A handle whose teardown SUCCEEDED before the pass aborted is recorded at
once as `torn_down` (a wanted record) or removed (a pure orphan). A
`torn_down` record is still `desired`, so the retry recreates it, but it is
never handed to `push_unsubscribe` again, and `SubscriptionRegistry::take`
(consumer `unsubscribe_push`, detach) drops it rather than tearing it down.
`Account::close()` is called best-effort after the swap. Any failure
before the swap closes the replacement and leaves the running handle
installed - and any subscription already created on that replacement is
torn down first, with every handle whose delete did not succeed kept in
the registry as an orphan (`teardown_unconfirmed`, not `desired`).
The engine uses explicit `push_unsubscribe` to confirm deletion. Provider
implementations may also clean up subscriptions during `close()`, as Graph
does for webhook and EWS subscriptions. An unconfirmed subscription can
keep delivering until it is deleted or expires. The engine carries orphan
handles across swaps without recreating their subscriptions and retries
their deletion on the next reopen,
`unsubscribe_push`, or the account's orphan-teardown timer
(`PushConfig::orphan_teardown_retry_interval`). Each timer-driven teardown uses
sync scheduler admission and checks the current incarnation's declared throttle
keys for the orphan's retained scopes plus account holds. It releases admission
while waiting on a hold, and rechecks after admission. An activity guard covers
the provider attempt, including its timeout, so pause and checkpoint quiescence
cannot report completion while cleanup is in flight. New cleanup is refused
under Pause, CheckpointNow or Stop; failed teardown records every throttle
observation before the next attempt. The next timer pass retries after resume.
Enterprise users expect a pause to include background cleanup and repair.

`SubscriptionState` represents five states: `Live`, `LiveTeardownDeferred`,
`LiveTeardownFailed`, `TornDownAwaitingRecreate`, and `Orphan`. The
`desired()`, `teardown_deferred()`, `teardown_unconfirmed()` and
`torn_down()` predicates below derive from that
state; there are no independently writable flags. A failed teardown notification
cannot resurrect a handle already known torn down. The predicates answer
different questions. `teardown_unconfirmed` says a server-side teardown
of the handle was attempted and failed, so it may still be live and its
teardown is retried. `desired` says the row's accepted coverage is still
the consumer's, so a reopen recreates it on the replacement first. A record
is always `desired`, `teardown_unconfirmed`, or both, and which scopes reopen
recreates first is driven by `desired` alone. What the consumer asked for
lives beside the rows, as the registry's push INTENT (see `subscribe_push`
below); a row is only what a provider accepted under one handle. The two were
once one flag, and a reopen
aborted by a failed old-side teardown then marked the consumer's live
subscription as an orphan: the retry carried the old handle but never
recreated it, and the subscription silently vanished. Such an aborted
reopen (`mark_unconfirmed`) now leaves `desired` alone, since the old
account stays installed and the coverage is still wanted. Only
`into_orphan` clears `desired`, and it is applied to a consumer
unsubscribe whose teardown failed, to a replacement-side handle unwound
by an aborted reopen (the consumer's desire still lives in the record it
was recreated from), and to an old handle carried past a committed reopen
(its desire now lives in the recreated record; carrying it as desired too
would subscribe twice on the next reopen).
A repeat failure on an already-unconfirmed record is logged rather than
aborting the swap, because a handle belonging to a long-dead connection
must not wedge every future reopen.

A reattach is cancellation-safe end to end. `reattach_account` is reachable
through a public future (`SyncEngine::reattach`, which a consumer may time out)
and through the reopen listener (aborted at the detach deadline), so it can be
dropped at any await, and what it owns has to be cleaned up by something a drop
still runs. That something is a `ReattachGuard`, armed at CONSTRUCTION: it is
built inside `open_replacement` in the same synchronous step that receives the
replacement from the factory, and travels with it (`Replacement`) into
`reattach_account`, so there is no interval, including one before the
function's first poll, in which a live replacement is owned only by a local. It
tracks four debts, each cleared by the step that settles it and only after that
step's await has answered:

- Push handles the replacement created (`live`). Each handle
  `push_subscribe` returns goes straight into the guard. The cutover hands the
  registry CLONES while the guard keeps the originals, and `disarm`s only once
  `replace` has accepted them, so neither an await nor a panic anywhere in the
  cutover leaves a handle owned by nothing; a refused `replace` leaves the
  guard as it was. The replacement's capabilities, the one provider call the
  cutover used to make, are read once BEFORE the old handles are retired, so a
  panicking accessor aborts the reattach with the old account and its push
  intact (pinned by
  `a_replacement_capabilities_panic_aborts_before_retiring_old_push`). An
  ordinary abort
  empties them through `unwind_replacement_subscriptions` (which removes a
  record only after its delete answered, restoring a refusal as an orphan in
  the same synchronous step, and bounds the whole delete phase by one close
  budget, retaining an unanswered or untried handle as an orphan).
- The close owed to an account. Until the swap that is the replacement; the
  swap hands the guard the previous account inside the commit hook before
  fencing scopes or publishing topology. A later unwind closes the old
  connection and leaves the installed replacement open. The close is awaited through the guard and
  cleared only once it returns, so a drop parked inside a close owes it again.
- The rollback of provisional cursor rows (`rollback_owed`), armed
  synchronously before the first fresh-scope establishment (whose resume read
  may claim a row) and cleared once `reattach_abort` answered, or once the
  close budget ran out on it and the abort was handed to the writer again
  synchronously, by the route a dropped guard uses.
- The commit of those rows (`commit_owed`), which the swap converts the
  rollback into: past the swap an abort would delete cursors belonging to a
  reattach that succeeded. The hook transfers the commit obligation and the
  set of admitted scopes at the swap, so a panic later in the hook still
  posts a commit for those rows. A reconnect should preserve the replacement
  cursors once their account is installed. The obligation clears once the
  commit is enqueued or, if the channel had no room within the close budget,
  once the verdict is posted through the guard's fallback.

Every writer wait a reattach makes for its provisional rows is bounded by the
close budget, so an attempt that reaches provisional insertion under a stalled
checkpoint store can be abandoned before cutover: it returns
`Error::CheckpointStore`, the old generation stays installed, and the reopen
lock is freed for work that needs no writer (`subscribe_push`,
`unsubscribe_push`). The waits before insertion are bounded too, by the next
paragraph's rule. The inserts share one deadline and an insert that
does not answer fails the attempt with `Error::CheckpointStore`; an abandoned
insert either never reached the writer's queue or sits ahead of the abort,
which deletes it. A rollback or commit that does not answer is posted
synchronously while the lock is still held, which is what orders it ahead of
the next attempt's claiming read (that read flushes posted verdicts first). A
timed-out abort may therefore reach the writer twice; the second deletes only
what the attempt still owns. Under a stalled store a failed reattach can
return before its rows are deleted, each still carrying its purge mark. Pinned
by `a_stalled_store_bounds_a_reattach_insert_and_its_rollback`. The commit's
bound covers only its handoff to the writer (queue admission, else the
mailbox), with ordering against a later claiming read; it does not wait for
the commit to land.

A reattach's writer exchanges before the cutover (`prepare_topology`, the
requests `run_establish` makes for it, `prepare_selection_resets`) go through
a bounded clone of the writer handle (`WriterHandle::bounded`), and its waits
for a scope's establishment owner are bounded alike (a preempted holder parked
on the writer does not observe preemption). Each exchange, queue admission and
reply, gets `reopen_step_timeout`; the first overrun trips the clone, every
later exchange on it fails at once without being enqueued, and the attempt
fails with a retryable `Error::CheckpointStore`: a public `reattach` returns
it, and `restart_account` spends an attempt and backs off, pausing with
operator attention once its budget is spent. An enterprise user whose store
hangs mid-reconnect expects a retry and then an error, not a frozen account.
This is sound only because every request on that path has a settlement for
landing after its caller gave up: the writer serves its channel before posted
verdicts, so the attempt's abort lands after any request already admitted
and deletes what the attempt staged (claimed rows, attempt-scoped demands,
confirms and selection staging); a late `prepare_topology` leaves only the
listing memory any aborted attempt leaves, and its transition begin is refused
once the attempt's guard ended the transition; the claiming read and lineage
loads settle only state the writer owns. A request that moves a scope fence
would have no such settlement, since a fence the abandoned caller never
adopted would supersede the scope's next owner, so a reattach makes none: a
stored cursor needing a lineage bootstrap, or of a condemned lineage, is
staged as a deferral, and the live resume after the cutover bootstraps or
condemns it under its own owner. Pinned by
`a_stalled_store_before_staging_fails_the_reattach_instead_of_freezing_it`.
Scheduler admission is not bounded: the permit pool is shared with healthy
long walks, so a deadline there would fail reattaches under a healthy store.

Every other writer wait made under the reopen lock is deliberately awaited
inline under the current settlement contracts: `run_establish`'s requests
for the scoped repairs and discovery revalidation, the scoped
repairs' own reads and resets, schema recovery's account reset,
and `handle_deletion`'s two-lane reset. For a provider deletion's in-place
topology cut (`commit_topology_cut`), an over-budget prepare leaves the cut
uncommitted and defers the discovery batch to the capacity recheck, paced
from the failure. An over-budget activation keeps the committed topology and
finishes its writer exchange outside the reopen lock. Once that exchange
answers, the supervisor can retry establishment for the same account
generation and folder lifecycle. Detach cancels the wait. A user expects
newly listed folders to fill in after the store recovers while reconnects and
deletions can proceed during the stall. A timeout on the reply would not stop the request: the
writer still runs it, so each of these live mutating requests would need a
contract for landing after its caller gave up (a scoped repair's retry carries
its walk fence across attempts, so a lineage begin it abandoned would leave
the scope to no owner), and the store calls themselves get no
timeout at all, because an abandoned `apply_transition` that lands after a
newer write rewinds the row (only `invalidate_scope` gives up inside its own
attempt). A single writer serves the account, so a stalled store already stops
its durable sync whatever the lock does. Detach does not depend on these waits:
its worker phase aborts the reopen listener at its deadline, its writer phase
requests the writer's abort at its own budget (a pending writer call observes
channel loss once the writer future is dropped), and its reopen-lock wait has a
fresh budget of its own. The push controls do not depend on them either: their
wait for the reopen lock is bounded by `EngineConfig::reopen_step_timeout` and
answers `Error::AccountBusy`, with nothing read or taken, when it runs out.
Public `reattach` waits for the lock under the same bound and answers
`Error::AccountBusy` with nothing admitted or opened (`ReplacementOpen::Busy`
in `open_replacement`); the deadline wraps the lock wait alone, shutdown and
the pause boundary win a tie, and each uninterrupted wait gets a fresh budget
(a pause or a provider hold that releases the lock restarts it). It means
contention, not a store verdict: a healthy reconnect whose steps together
outlast one budget produces it too, and a retry queues again. An enterprise
user who clicks reconnect on an account whose repair is parked on a stalled
store expects an answer, not a spinner. Pinned by
`a_reattach_behind_a_held_reopen_lock_answers_busy_and_opens_nothing`. The
internal `restart_account` keeps an unbounded lock wait: it runs on the
listener, whose work is serial anyway, and its budget is spent on attempts. Past
a cutover the old account's retirement (refused-install unwind, push drain,
close) runs right after the bounded commit handoff, ahead of activation and the
vanished-scope requests, so a stalled store does not keep the old connection
alive. A scoped or schema repair and a committed reattach's post-cutover tail
still hold the lock through a stalled store; that alone freezes nothing a
consumer waits on through the lock, since every consumer-facing lock wait is
bounded. A registered retirement's later `handle_deletion` work is a second
retirement (ingress retired the scope in memory first) and what it guards
needs the stalled writer, so queueing it behind the listener is not visible.
A `restart_account` dispatch holds the listener through its retry budget and
then pauses with operator attention, which is the retry-then-error a user
expects.

At replacement cutover the engine transfers the commit verdict, retirement of
the old connection, and the remaining resets to a task in the same poll as the
swap. It holds the reopen lock and the activity registration through
settlement. Public reconnect answers after the bounded commit and retirement
handoffs, bounded topology activation, and deferred-walk handoff. A user whose
mail is already connected to the replacement expects that reconnect to answer
even when durable cleanup stalls. Activation reconciles the evidence installed
when the writer processes it and moves no fence. The reopen listener waits for
the full tail while the attachment runs. Caller cancellation leaves the task
running. Detach seals reset admission and gives requests already sent the
writer-drain budget. The task drops its strong sender before awaiting each
reset reply, and channel loss ends the loop. The reopen-lock phase then orders
the close against the retiring task as usual.

The provider steps a reopen waits on under the lock are bounded, each by its own
`reopen_step_timeout` (default two minutes): the replacement's
`factory.open`, its topology discovery, its membership read, and the provider
decision inside `run_establish` (`establish_initial_cursor`, for every caller).
Per step, so a slow step never zeroes the next. An overrun fails the attempt
with a retryable `Transport(Timeout)` error: a public `reattach` returns it, and
`restart_account` spends an attempt and retries with backoff, pausing as
operator attention once its budget is spent. A membership-read failure takes
the explicit bounded rollback the shutdown branch takes, since it fails after
durable staging. An enterprise user whose server hangs mid-reconnect expects a
retry and then an error, not an account that stays frozen; the budget is how
long one step may block the account's other reopen work, not how long a healthy
step takes.

Provisional state is attempt-scoped. Each guard mints a random UUID that
can identify the attempt in the durable ledger. Every reattach writer request (`ReattachInsert`,
`ReattachAbort`, `ReattachCommit`, `ReattachConfirm`, and a claiming read's
`ReattachClaim`)
carries it, and the writer keeps a scope-to-attempt map. An abort deletes only
rows the named attempt owns. A commit carries the scopes whose staged cursor
its cutover installed (`admitted`): it promotes the attempt's rows among them
and refuses and deletes every other row the attempt owns - a scope the cutover
refused, or one the attempt claimed and then installed nothing for (a
superseded, skipped or cursorless establishment) - since the installed
topology does not stand behind it. A later attempt inserting the same scope
takes ownership.

A fresh Ready cursor staged for reattach carries the change-lane generation
from its establishment read, even when that read found no row.
`ReattachInsert` compares it atomically with the write. Retirement during
staging forces a fresh establishment, so a replacement folder cannot resume
from a cursor staged for an earlier incarnation.

Every provisional row is born condemned. `ReattachInsert` writes the row and
the scope's change-lane purge mark in one atomic transition, and only a commit
releases the mark ("pardons" the row): one that admitted the scope, for an
unrefused, pardonable row of the committing attempt, while the scope's live
lifecycle epoch (the writer holds the attachment's cursor registry) still
equals the row's. A row is pardonable when the attempt's cutover installs it
as written: its own `ReattachInsert`, or a row its claiming read adopted that
its establishment then confirmed (`ReattachConfirm`, sent only when the stored
cursor is classified `Ready` and installed as read). Every claim clears it, so
a claimed row resumed through an inventory fusion, which installs a different
terminal cursor, is condemned by a commit admitting the scope rather than
pardoned (pinned by
`a_reattach_confirms_a_claimed_row_only_when_it_installs_it_as_read` and
`a_commit_pardons_a_claimed_row_only_once_confirmed`). An
admitted row whose scope a provider deletion or quarantine retired between the
cutover and the commit's dispatch is condemned like a refused one. The pardons
are one ledger write made before the rejected rows' deletes, so no retirement
can land between the epoch check and the pardon's start; a refused pardon
leaves the rows provisional and marked. Whatever else happens - an abort, a
rejection, a retirement, or a verdict that never reaches the writer because
detach stopped it first - leaves the mark durable, and the next read of the
lane purges the row. The accepted cost: a cutover whose commit is lost to a
detach, or whose pardon the store refused, leaves a mark the next attachment
honours, and that scope is established afresh. The durable state is
indistinguishable from a refused cutover's, and an enterprise user is better
served by a re-establishment than by resuming a cursor no verdict confirmed.
While a row is still provisional and unrefused its mark is "born-only": the
purge settle that guards every read and write of the lane leaves it alone (so
an ordinary read still sees the row as absent and a same-lifecycle claim can
still adopt it), and every writer of the row - an acknowledgement's change
write, `PersistEstablished`, a lineage begin that deletes the row - releases
the mark inside its own atomic write instead of deleting first. A restart or
deletion reset owes the lane's mark itself, so it flags the row refused before
its first await: no commit can then pardon the reset's mark. A disable owes no
mark and leaves the birth mark to the verdict. Pinned by
`a_reattach_row_whose_verdict_never_arrives_is_not_resumed`,
`a_committed_reattach_row_is_pardoned_and_resumable`,
`a_commit_does_not_pardon_a_row_retired_after_its_cutover`,
`a_refused_pardon_leaves_the_row_condemned` and
`a_live_establishment_releases_a_replaced_rows_birth_mark`.

An acknowledged checkpoint
discharges a scope's provisional state whichever attempt owns it only after a
change-cursor acknowledgement is validated and durable. Rejected, withheld or
failed acknowledgements preserve abort ownership. A durable backfill checkpoint
does not promote the provisional change cursor for the same scope. An
already-persisted change publication is answered durable, but it wrote
nothing now and promotes nothing: its watermark says only that a write at or
past it landed, which is no evidence about the row in place, and stripping
ownership on it would keep a pending cutover verdict or an abort from deleting
a row the cutover never installed. Nothing is lost: the write that moved the
watermark already promoted the row, a later reattach insert keeps an unowned
row, and every writer delete of an unowned row sits behind a fence raise that
answers such a replay `Unknown`. A verdict that condemns rows (an abort's
rollback, or a commit's delete of the rows its cutover did not install) marks
each one refused and writes its change-lane purge mark (already owed since the
insert) in one ledger write BEFORE the first delete, and releases a row's mark
only once its delete is confirmed. Rollback removes ownership only after its cursor delete succeeds; a
failed delete leaves the row refused, owned and marked, so nothing promotes it
and the next read or write of the lane, in this attachment or a later one,
settles the purge before touching it. The mark is written first because a
delete that detach aborts mid-flight never answers `Err`: recording the
refusal only in the writer's memory handed the next attachment the row to
resume, a cursor no installed topology stood behind and no acknowledgement
confirmed. The cost is that a persistently refused delete parks the scope (a
read answers `PurgeBlocked`, an insert or establishment fails on the settle)
rather than letting a later write overwrite the row, as a restart's mark does.
Pinned by `a_refused_reattach_delete_keeps_the_row_unresumable_across_a_detach`
and `a_reattach_delete_aborted_mid_flight_keeps_the_row_unresumable`.
A scope reset likewise releases ownership only after its change-cursor delete
succeeds. A failed debt-ledger write, backfill delete or change-cursor delete
preserves the mark, so a later abort can still remove the surviving row. An
account reset clears all marks only after the account checkpoint clear succeeds.
Once the row has been deleted, later debt persistence does not restore ownership:
a subsequently established cursor must survive the old attempt's abort.

A reattach that RESUMES a stored row (`run_establish` reading it through the
writer's `GetChangeCursorClassified`) passes a `ReattachClaim` as `claim_for`:
its attempt and the scope's lifecycle epoch read before the establishment. If
the row is still provisional the writer moves ownership to the resuming
attempt, in queue order with inserts, aborts and commits. Without that, a
dropped attempt's late abort deleted a row the installed topology depends on.
Each provisional row keeps the epoch it was established under, and a claim
made under another epoch sees the row as absent and leaves it with its owner:
a provider deletion or a quarantine retired that lifecycle since, and a
quarantine's refused delete owes no purge mark, so nothing else would stop the
row being resumed. Within one lifecycle, an aborted attempt's row whose delete
failed is no longer taken over: the abort owed its purge mark, so the claim
settles the purge first and reads the scope as absent (or answers
`PurgeBlocked` while the store refuses), and the reattach establishes fresh.
An enterprise user pays one re-inventory rather than resuming a cursor no
acknowledgement confirmed. A committed row has no
provisional entry and is untouched. Reads outside a reattach never claim:
attach reads the store directly, and a scope restart's read sees a
still-provisional row as absent (see "Resume ownership" below). The
inventory fusion does not read stored cursors through the writer. Because the
claim can land inside `run_establish`, the guard arms `rollback_owed` before
each fresh-scope establishment rather than only before the first insert; an
abort with nothing owned is a no-op.

On a drop the guard enqueues the writer's `ReattachAbort` or `ReattachCommit`
synchronously with `try_send`. That is deliberate: the request lands in the
writer's queue ahead of anything a later reattach could insert, and the writer's
abort handles only rows still provisional. On a full channel the request is
posted to the writer handle's shared `Verdicts` mailbox synchronously inside
`Drop`, because the next reattach must not overtake it: its claim would adopt
a row the cutover did not install and promote it at its own commit, or take
over a row the abort was about to delete. A spawned send gave no such order,
and lost the request outright when the runtime that dropped the reattach shut
down while the writer ran on another. A posted
request is at every instant in the mailbox or in the channel, never only in a
task's future: a flush reserves channel capacity, then moves the entry under
the mailbox lock. A task spawned with the post flushes it; every claiming read
flushes it before enqueueing itself (the claimer holds the reopen lock, so no
later verdict can be posted behind its check); and the writer serves an entry
whenever its channel has nothing ready (checked under the mailbox lock, so a
flushed older entry is never overtaken by a younger one) and drains the rest
before it exits, so a verdict whose flusher never ran is still applied before
detach completes. A later attempt therefore never takes over an aborted
attempt's row: a delete that landed left none, and a failed one left a purge
mark its claim settles first.
Pinned by `a_posted_drop_verdict_is_applied_before_the_next_claim` and
`a_posted_drop_verdict_is_applied_at_writer_exit`.
Then it spawns one
task that deletes any remaining handles on the replacement, registers refusals
as orphans, and closes whatever account is owed (a second close after a
cancelled first one, since the cancelled call proved nothing). The deletes
and the close run without the slot's reopen lock, so a concurrent reattach does
not wait on network calls; only the registry write takes it, because a reattach
commits with `replace` built from its own snapshot, so an unlocked restore
landing between that snapshot and the commit would be erased and the provider
subscription never retried. Under the lock the restore lands before the
snapshot (carried like any orphan) or after the commit (`restore_orphans`
merges). The lock wait races the registry's seal: once detach has sealed it,
`restore_orphans` refuses whatever arrives, so the write needs no ordering
and goes ahead unlocked instead of waiting on a departure that holds the lock.
Because the deletes run outside the lock, a teardown departure
(`detach_with_teardown`, `remove_account`) cannot learn their outcome from the
lock either. Every replacement handle is therefore counted as pending push
debt in the registry from the moment the reattach receives it (always under
the lock), and the debt is settled at each ownership transition: the registry
accepting the commit, a confirmed delete, a retained orphan, or a refusal by
the seal, which moves the unit to the stranded tally in the same update. A
cleanup task dropped before it settles moves what it still owes to the
stranded tally. The same value counts the engine's push asks that have not
answered (`asks`), whose unit converts into one pending handle in the same
update when an ask answers with a handle, and asks whose outcome is lost
(`lost`: the provider call panicked, or its task died inside it). Every count
lives in one watched value, so a reader never counts a handle twice or not at
all.
The reattach guard captures its runtime when it is built. That runtime owns
cleanup and any fallback writer send even when a plain thread drops the
future. It must remain alive to run the cleanup.

Each attachment owns its subscription registry and its shutdown token. Late
writes cannot reach a fresh attachment under the same account id. Registry
writes still check that token under the registry mutex, which `take` also
holds. Detach cancels before taking the records, so a transfer either precedes
the final take or is refused. This ordering protects server-handle cleanup:
accepting a handle after that take would leave nobody to retry it. It no
longer protects an engine-wide account-id map. The reopen lock still orders
snapshot/replace against orphan restores, while detach's wait for that lock
remains bounded.

A refused `record` or `replace` names subscriptions that are LIVE on the
provider, so refusal is followed by teardown, not a drop. Detach's "leave
subscriptions alive" policy is a consumer's deliberate keep of what it knowingly
subscribed; neither of these is that. `subscribe_push` deletes the handle it just
created, on a spawned task that takes the call's reopen guard with it and is
then awaited, so a caller dropping the future while the delete is parked can
neither strand the handle nor release the lock early (a `detach_with_teardown`
waiting on that lock reads the stranded tally only after the delete settled).
It returns `Error::AccountNotAttached` when the delete is confirmed, since the
consumer is told the call failed and will never hold the handle, and
`Error::PushTeardownUnconfirmed { known: 1 }` when it is not (refused, timed
out after `detach_timeout`, or panicked): the subscription may still be
delivering and the caller has no handle, which matters more than the provider's
last error. That is the path of an answer that arrived within the call's wait;
one that arrives after it is deleted by the ask itself (see "Engine push
asks"), and the call has already answered `Error::AccountNotAttached` when the
account was detaching by then. It also checks the token after taking the
reopen lock, so a detach that won the queue creates nothing. A refused reattach install leaves the
replacement's `desired` handles in the `ReattachGuard`, which still owns them
because the registry was only offered clones; they are deleted after every
step that publishes the cutover, so a drop anywhere still deletes them. The carried orphans, which name the previous
connection's handles, are dropped as detach drops stranded records. The
reattach still returns `Ok`: the swap committed, and reporting failure would send
the caller's retry budget after a change that cannot be undone. Pinned by
`a_subscription_registered_after_detachs_take_is_torn_down_not_inherited` and
`a_reattach_commit_after_detachs_take_tears_down_what_it_could_not_register`.

Orphan retries use whichever account instance is current. The cleanup task
tries the replacement that created the handle first. IMAP and JMAP keep
instance-local registries of random handles and accept an unknown handle
without a wire request. Graph webhook handles carry subscription ids, and
their factory-shared leases can reach the current ids after renewal. A delete
can therefore work across instances, and an already-gone row counts as
deleted. Graph EWS subscriptions belong to the push session and its owning
account's release ledger, so unknown EWS handles are accepted without a
delete. Google re-derives the mailbox's watch state. The engine retains an
orphan when a retry returns a teardown error.
Known residue: a drop parked inside `push_subscribe` itself may leave a
provider-side subscription whose handle the engine never received (the account
implementation's cancellation contract).

Pinned by `reopen_drop_points.rs` (a drop before any replacement subscription
existed closes the replacement, a drop rolls back the rows it inserted, a drop
inside the final close of the old account re-issues that close and leaves the
committed rows alone, and a committed reattach owes nothing) and
`detach_orphan_race.rs` (an orphan restored after detach's take is not
inherited by the next attach), with the registry-level check itself pinned in
`push/subscription.rs`. No drop point exists between `open_replacement`
returning and `reattach_account`'s first poll today (the two are one
expression), so that interval is covered structurally, by building the guard
inside the former, rather than by a test that could not reach it.

Accepted gap: a handle whose old-side teardown succeeded before a later
refusal aborted the pass delivers nothing until the retry recreates it on the
replacement (its record stays `torn_down` and `desired`). Resubscribing on
the old account to cover the span was rejected: the abort usually means the
old connection is failing, and a success would mint a handle the retry must
tear down again.

Cursor establishment for newly discovered scopes is staged in memory. After
replacement subscription creation, reattach durably persists only the fresh
`Ready` cursors it created without a walk (`Established::insert_owed`) - a
scope whose row already existed in the store (persisted by a prior session and
rediscovered by the replacement) is resumed from, never rewritten. A cursor an
inventory or resume walk concluded is NOT written by the reattach: it becomes
durable when the consumer acknowledges the walk's terminal page, as on attach
and scoped recovery. Writing it at the cutover let a process exit before that
acknowledgement leave a stored cursor the next attach adopted as `Ready`, past
a baseline the consumer never committed - an enterprise user would silently
miss the unacknowledged part of the folder. The walk itself runs after the
cutover (see "Topology markers"), so its scope is cursorless when reattach
returns. Pinned by
`a_reattach_leaves_a_walked_cursor_to_the_consumers_acknowledgement`.

A provider deletion or a quarantine retires a scope without the reopen lock a
reattach holds, so the cutover admits each staged cursor under the live
registry's write lock (`CursorRegistry::replace_topology_admitting`): a scope
the reattach CARRIED from the live registry keeps the live cursor only while
there still is one (the staged copy is never reinstalled, so a retirement that
deleted the live cursor after the copy is not undone), and a scope it
ESTABLISHED keeps its staged cursor only while its lifecycle epoch is the one
read before its establishment. `retire_deleted_scope` bumps the epoch before
its delete takes that lock, so the check either sees the retirement or the
delete runs after the install and removes it. The same closure collects the
commit's `admitted` set: an established scope it keeps whose staged cursor is
not displaced by a live one. The insert loop skips a scope whose epoch already
moved, and the commit deletes every row the attempt owns outside `admitted`,
on a drop as on the ordinary path; the writer marks such a row refused before
deleting and owes its change-lane purge mark, so a failed delete leaves a row
nothing promotes and no read (a claiming one included) is handed, until the
settle of the next read or write of the lane deletes it. Both establishment reads sample the fence
before checking the epoch (the first one rechecks the epoch after reading its
fence), so neither walks under a deletion's fence. Pinned by
`a_scope_retired_during_a_reattach_is_not_installed_or_persisted`,
`a_reattach_commit_deletes_only_its_own_unadmitted_rows` and
`a_refused_row_survives_its_commit_unpromoted_and_unread`. A retirement
landing while the insert is queued or in the store write leaves no resumable
row: the row is born with its purge mark, and the commit's epoch check refuses
to pardon it. A live `PersistEstablished` carries an `EstablishedStamp` (its
walk fence and its caller's baseline lifecycle epoch), which the writer checks
before its purge settle and again at the store write, reading the epoch after
the fence, so one queued behind a
retirement is refused `Superseded` and writes nothing (pinned by
`a_persist_queued_behind_a_retirement_is_refused`). An acknowledgement whose
claim lookup runs after the retirement is fenced there too. For an
engine-observed provider deletion, the store orders a live write against the
ingress retirement. A write that commits first is masked by the retirement,
and an older generation cannot write a position after it. The registry also
suppresses local bookkeeping for a write that committed before retirement
and replied afterwards. If the process exits before either the invalidation
or its fallback mark is durable, the next attachment may find the old row.
That is an accepted limit of the current lifecycle feed, which delivers a
deletion with no replay position to withhold: a restart is decided again
only if the provider rejects the old row again, and a deleted scope's rows
stay orphaned until a scope of the same id is discovered and resumes from
them (see `SyncControl::retire_at_ingress`). No engine-side identity check is
added on resume: the cursor carries the only identity a provider exposes
(IMAP's UIDVALIDITY changes for a recreated mailbox, JMAP, Graph and Gmail
never reuse a folder id, and a DAV server rejects a sync token it did not
issue for the collection), so a recreated scope's resume from the orphaned
row is rejected and restarted, and a lost restart is decided again the same
way. A plain deletion request from a consumer-built reader still depends on
delivery to the supervisor. The establishment rejects a stale caller epoch
even when the retirement has yet to raise the fence and took no pending mark.
It also declines fresh live persistence while a deletion is pending, so a
folder already known to be deleted cannot acquire a fresh durable cursor.
Pinned by `an_unmarked_retirement_invalidates_the_establishments_baseline_epoch`
and `a_live_establishment_of_a_scope_whose_deletion_is_pending_writes_nothing`.
Without a durable ingress ordering point, a consumer-built deletion can still
race a write already inside the store and leave an unmarked row if the
process exits before the queued purge.

An aborted swap (store failure or old-handle teardown
failure) compensates by deleting exactly those freshly created rows, so a
replacement that is later closed cannot leave durable cursor state for a
topology the engine never installed, and the abort path can never destroy or
overwrite a preexisting row. Vanished-scope rows are deleted only after the
cutover is committed: the old account's ack writer persists checkpoints
concurrently with a reopen (nothing serializes it against one), so a
pre-cutover delete would need a snapshot-and-restore that races that writer
and could overwrite a newer acknowledged checkpoint. A failed post-cutover
delete, or a retired stream's late ack re-persisting one, leaks a stale row
that a later rediscovery validly resumes from - a leak, never data loss.
Compensation failure is error-logged because the checkpoint-store trait has
no transaction primitive.

The rule that makes the above safe: **never write what an abort would have to
restore**, and derive the "preexisting versus freshly created" classification
from the SAME store read the action uses. A separate pre-check `get` whose
errors were swallowed (`.is_ok_and`) demoted a preexisting prior-session row to
"created" on a transient read failure, and the abort path then deleted it - the
exact data loss the staged design existed to eliminate, resurfacing through the
error path of a duplicated read, plus a TOCTOU between the two reads.
`run_establish` now derives the origin off its own single read
(`EstablishOrigin`) and answers whether a durable insert is owed from it, so a
store error aborts the reattach before any durable write. Pinned by
`transient_get_failure_cannot_demote_preexisting_cursor_to_created`. Generally:
a classification that feeds a destructive compensation must come from the read
the action uses, and must fail closed on error.

**One writer per account owns every durable mutation.** Reattach does NOT
touch `CheckpointStore` directly: it persists freshly created cursors and rolls
them back through the same `WriterRequest` channel the ack writer serves.
Direct writes raced acknowledged ones, and not hypothetically - `run_establish`
supplies the account publisher to `InventoryFusion`, so a replacement's inventory pass
broadcasts checkpoint-bearing batches BEFORE the cutover, a consumer can
acknowledge one, and the abort path then deleted the row that acknowledgement
had just committed.

Serializing is necessary but not sufficient on its own: a FIFO queue would
order the acknowledged write ahead of an unconditional delete and faithfully
destroy it. The writer therefore tracks which scopes are still PROVISIONAL -
inserted by an uncommitted reattach and not since claimed by an
acknowledgement - and an abort deletes exactly those. That makes the rollback a
conditional delete implemented in the engine's single writer. The order also runs the other way: an
acknowledgement can commit the scope's row BEFORE the insert reaches the
writer. The insert therefore reads the row in its own writer turn, and a row
no attempt owns is kept, left unmarked, and answered `Ok` - the staged cursor
still cuts over in memory, while a restart resumes from the kept
acknowledged position. Overwriting and marking it let an abort delete the
consumer's position. A row an unsettled earlier attempt still owns is
overwritten and taken over. `commit_reattach_inserts` clears the marks past the
last abort point, so a later reattach's abort cannot delete rows belonging to
one that succeeded; it runs after the generation bump because the lifecycle
reader is waiting on that watch and no await belongs between the topology swap
and the bump that publishes it.

The store's attachment fence rejects writes from a displaced writer. Within
one attachment, ownership of provisional rows is ordered by the writer and
its reattach-attempt bookkeeping.

Attach starts the ack writer before cursor discovery and establishment, after
restoring the durable coverage proof order. Its cursor reads, schema reset and
fresh cursor persistence use `WriterHandle`; no attach-time durable mutation
bypasses the writer. Until slot installation `AttachingWriter` retains the
writer task, so setup failure or cancellation transfers it to bounded cleanup. Registrations
remain unpublished until discovery and establishment succeed. Deferred inventory
captures the current coverage fence after any schema reset, since the writer's
reset advances that fence even when no producer has started.

`engine/establish.rs::establishment` owns the common stored-versus-fresh cursor
decision, resume-hook classification, initial establishment and fresh-envelope
validation. Attach defers inventory until subscription; recovery and reattach
run fusion inline under the caller's captured fence. Writer resume reads retain
reattach attempt ownership. Only freshly created Ready cursors need a new
durable write; a walk's cursor is made durable by the consumer's
acknowledgement. An unreadable stored row resets the whole account only during attach
preflight; a replacement preserves it because it can still abort while the live
account acknowledges newer work. `engine_errors::classify_envelope` uses explicit
fresh or stored provenance: fresh invalid envelopes are scoped terminal account
contract failures, while stored invalid envelopes retain schema recovery. An
enterprise user must not lose healthy checkpoints to repair a faulty producer.

The same boundary covers recovery. `RecoveryContext` holds a `WriterHandle`,
not `Arc<DynCheckpointStore>`. Scope restart, disable, schema reset, established
cursor persistence, vanished-scope cleanup, and reattach compensation are all
writer requests. A reset first retires the scope's live publications, folds
their degraded debt into the writer-owned ledger, persists that ledger, and
then deletes the rows.

Retiring the publications and extracting their debt is ONE operation under the
ledger lock, taken BEFORE the first store await. Snapshotting the debt and
retiring afterwards leaves an await window in which a still-draining scope
registers a further publication: the later retirement drops it, its debt was
never in the snapshot the writer persisted, and the coverage obligation is lost
silently. The reset therefore runs the same operation a SECOND time once its
deletes have landed, folding in whatever was published during them.

Each reset pass burns a publication id under the coverage ledger lock, raising
an exclusive acknowledgement fence strictly beyond every earlier fence even
when nothing was minted. Minting and registration share ONE critical section:
an invalidation cannot miss a minted but not yet registered claim and strand
its debt. `register_if_fence` compares the producer's expected scope fence under
that same lock and returns a refused claim without minting or registering.
Refused claims send debt only through `record_refused_debt`; the writer ingests
before persisting and retains reports offered while its initial ledger load
fails, flushing them when a later request loads the ledger successfully.

The backfill runner receives the walk's fence rather than adopting a new one
at partition entry. Completion markers register conditionally too. Inventory
fusion carries `expected_fence` through pages, `Done`, and `put_if` finalization;
checkpoint-less batches check before forwarding. Every checkpoint-bearing
publication uses the same conditional registration, including test fixtures.
A superseded fusion emits a
scoped warning and returns `Invalidated`; establishment returns
`Error::Superseded`, which stops scoped retries and skips that scope during
reattach. `run_establish` receives its caller's fence, captured before awaited
store reads and pacing, and conditionally installs stored and fresh cursors.
Retries retain the same fence. Restart reads after its own reset; schema
recovery reads after the account clear, before re-checking each owed scope's
lifecycle epoch; establish-if-absent reads after its restart reset, before
re-checking the epoch; reattach reads before each scope. Reading the fence
BEFORE the epoch check is what makes it trustworthy: deletion bumps the epoch
before it raises the fence, so a deletion that passes the epoch check raised
its fence after the read and the establishment's installs refuse. The window a
caller cannot close - a deletion between its own reset and its fence read - is
retired by the deletion's queued `ScopeDeleted`.

Provider deletion uses `retire_deleted_scope`: bump the lifecycle epoch, raise
the scope fence, then delete the registry entry. Multiplexer and listener both
call it deliberately, so queued repairs' late cursors are retired too; every
deletion therefore bumps the epoch twice, and no reader may assume a park that
follows a deletion sees "the deletion's epoch plus one". Lifecycle epochs are
not the registry's `scope_generations` and must not be unified with them:
`CursorRegistry::delete` bumps a drive generation on EVERY registry delete -
restart, disable, account reset - so an obligation keyed to it would be voided
by the very repair that owes it. Only provider deletion and quarantine move an
epoch: `disable_scope` retires the scope through `retire_deleted_scope` too,
because a quarantine must revoke every obligation recorded for the scope before
it (a deferred attach item, a queued establish-if-absent, a parked repair or
schema-reset entry, an establishment about to park for a reader), and each of
those is checked against its recorded epoch under the reopen lock. Re-enabling
reads the epoch afresh (a provider `Created` at dispatch, reattach discovery).
The epoch map holds one entry per scope deleted or quarantined during this
attachment. Pinned by
`a_quarantine_revokes_an_establishment_recorded_before_it`.

A deferred inventory walk's failure is dispatched with its scope and recorded
epoch (`RecoveryContext::attributed`). Under the reopen lock, before any
effect, it is declined once that epoch has moved; the account-restart and
strategy-downgrade paths apply the same check where they take the lock. A
scoped directive naming another scope is never dispatched: the walk's epoch
cannot authorize acting on that scope, so `recover_walk` drops it, and since it
still says the walk failed (and nothing against the walked row) the walked
scope goes to the listener as a `SupersededWalk` carrying the walk's fence,
which establishes it with `Resume` while the fence still holds and `Restart`
once it has moved. An enterprise user whose folder listing failed expects the
folder to fill in, not to stay empty because the server blamed another one.
Pinned by `a_walk_failing_with_a_directive_for_another_scope_resumes_its_own`.
Inline, a scoped establishment acts on `DisableScope` only for its own scope,
and a failure from an attempt whose entry epoch has moved is dropped before
any disable, schema clear or exhaustion warning.

**A condemned row is purged before anything reads it.** A restart's durable
reset (`establish_if_absent`, `restart_scope_admitted`, or one of
`run_establish`'s own resets, reported through `PurgeEvidence`) that fails
does not walk: the condemned row may still be there, and a walk would resume it
or install it as Ready. The failure is recorded on the slot as an owed purge at
the scope's lifecycle epoch, and a `Restart` is parked on the capacity recheck
to retry it (`DeferredScopeRepairs::owe_purge`). Every path that would read
the row consults the record first: no-reset establishment resets instead,
reattach stages a restart for after its cutover instead of resuming, deferred
attach hands the scope to recovery. The record is discharged only by a
committed restart reset of the scope (which also retires its retry wake) or a
committed account clear; deletion or quarantine makes it inert. The restart
paths hold the scope's establishment owner from the absence check through the
reset, so a deferred walk cannot install the row in between.

Every parked `Restart` records the same condemnation, not only a failed reset:
a restart declined by a pause or a capacity miss before any reset ran has
condemned the row just the same. Without the record a replacement's discovery
would resume the row, and the wake would then be declined (when it carries the
retired incarnation) or find the scope registered. With it, reattach stages
the restart for after its cutover. A `Restart` raised on weaker
evidence (a deferred item whose fence moved, which cannot tell a committed
clear from a condemnation) costs one spare reset and re-walk, never a resume.
A restart declined by capacity or a pause writes its record holding the
scope's establishment owner, taken preempting (`condemn_absent`), and parks only
if the scope is still cursorless then: a deferred walk past its record check
either installed before the record (nothing is parked over the live cursor) or
is stopped before installing, and a walk taking the owner afterwards finds the
record. A record left by a walk that installed first is inert while the scope
is registered and is discharged by its next committed restart. Pinned by
`a_declined_restart_condemns_only_under_the_establishment_owner`.
A scope-attributed restart whose scope gained a cursor before the decision
is declined on every path, admitted or declined alike: the verdict's vacancy
stamp, and for a deferred walk the coverage fence it walked under, are checked
at dispatch and again under the owner. An enterprise user whose folder started
syncing again expects it to keep syncing; a provider rejection of a position
the new cursor carried forward reproduces on its own poll, which raises its
own restart. A fence-only loss hands the walk's scope on as a superseded walk.
Pinned by `a_walk_verdict_loses_authority_under_the_owner_when_its_fence_moved`.

Once recovery classifies a restart, it revokes publication authority and
registers a change-lane retirement before awaiting the store. The writer
resolves the same op, persisting it in the ledger if invalidation is still
unconfirmed. A deferred restart keeps the op with its scope lifecycle and
resumes that retirement before establishing. The writer carries a
recorded backfill loss across the restart's scope fence as a backfill purge
mark so the user can replay missing mail. A classified restart otherwise
preserves backfill progress. A directive restart (`RestartScope`, a capability
or strategy downgrade's restart) of a cursorless scope that a capacity miss
declines while the account runs makes its condemnation durable before it
parks: under the scope owner and an activity guard it reserves and starts the
same classified retirement its admitted path would, so only the walk waits,
and a detach before the wake leaves the op to the ledger instead of handing
the next attachment the rejected row. An op the slot already holds at that
epoch is reused, never minted twice; `restart_scope_admitted` reuses it too
for a scope still cursorless. A pause-declined directive restart records a
durable restart intent while leaving the checkpoint and lane authority intact.
A successor turns the intent into the same classified change retirement after
the attach schema preflight, before resuming any row or adopting a saved receipt.
It also replays intents for scopes omitted by discovery, since those scopes
can return during the attachment. A confirmed change purge or deletion, or a
committed account clear, discharges the intent. An enterprise user expects a
paused account to keep its saved position until sync runs again, and expects
sync to rebuild from a fresh position once the server rejects the saved one.
The establishment family (`ScopeCreated`, discovery revalidation,
recorded obligations) keeps the memory-only record on purpose: it classifies
the row before resetting, an unreadable row being the evidence an account
schema reset needs, and losing that record at detach is the same as the folder
having been created while detached. Pinned by
`a_capacity_declined_restart_retires_the_row_before_it_parks`.

`reset_scope_for_disable` also cleans up scopes that vanished from a
reattach's discovery without being proven absent (an `Unknown` omission); a
scope the cutover proves absent has both lanes retired instead (see
"Topology markers"). A surviving row is valid to resume, so disable owes no
change-lane mark. Like restart, it carries a recorded backfill loss as a
backfill purge mark when its scope fence makes the discard request stale.
Pinned by
`a_failed_restart_reset_walks_nothing_and_the_purge_stays_owed`,
`a_purge_record_is_owed_only_at_its_epoch_and_until_discharged`,
`a_reattach_honours_a_restart_parked_before_any_reset_ran`,
`a_refused_restart_delete_keeps_the_condemned_cursor_unresumable_across_a_detach`,
`a_restart_refused_by_an_unloaded_ledger_latches_its_condemnation` and
`a_restart_whose_mark_release_is_refused_reports_failure`.

A restart refused while the debt ledger is unavailable still fences the
scope's publications before answering. A late acknowledgement from the
condemned walk cannot restore its cursor once the store recovers. Retired
publication debt and any backfill purge owed for a recorded loss are held
by the writer until it can merge them into the ledger. Pinned by
`a_restart_refused_by_an_unloaded_ledger_fences_its_walk`.

`reset_scope_for_restart` and `reset_scope_for_disable` preserve backfill;
`reset_scope_for_deletion` deletes it. `reset_account_for_schema_recovery`
clears every change cursor and backfill row of the account, including completion
markers for undiscovered or unregistered scopes. Surviving markers would
suppress the inventory walk that migrates object ids.

Schema recovery registers activity before revocation. It raises the account
fence, snapshots registered scopes and their lifecycle epochs into an owed map,
seeds that map with a cursorless triggering scope when present, then deletes
registered cursors to revoke live drives. The writer invalidates all scoped
publications and folds their debt into its existing ledger, atomically clears
account checkpoints with that ledger (staged without barrier resume positions
or owed deletion purges of either lane, and committed only if the clear
succeeds), then
invalidates again and persists any
second-pass debt. A failed clear still attempts a ledger write so first-pass
debt survives; a failed second-pass write fails the reset. Provisional reattach
ownership clears only when the transaction commits. Account fences refuse all
pre-reset scoped publications, including foreign receipts; repair claims remain
acknowledgeable. The account reset retries with the bounded reopen backoff.
After success it increments the completed-reset generation and re-establishes
owed scopes whose epochs still match and which remain absent. Exhaustion warns,
pauses with `RetryBudgetExhausted`, and parks the owed map for resume. The
reopen lock serializes this bounded operation.

Deferred inventory items capture fence zero and their lifecycle epoch at attach
(the coverage ledger does not exist yet, so zero is every scope's fence at that
instant). The worker compares that fence when it pops an item and again once
admission is in hand, immediately before opening the stream, since a reset can
commit inside any pause, throttle or admission wait; stale items and
invalidated fusions request `SupersededWalk` with no admission held. This
keeps a queued stale resume cursor, whose first provider call is the likeliest
thing to fail with the same schema error, from triggering another account
clear.

The worker runs several walks at once (`run_deferred_inventory_establishment`
in `engine/attach.rs`): an enterprise user on a large mailbox expects new mail
in Inbox while Archive is still listing. One task polls every in-flight walk,
so detach still has one task to abort, and every wait and recovery of a walk
runs inside that walk's own future: one walk waiting on the reopen lock never
keeps a sibling from observing its preemption and releasing its scope. The
number in flight is `Account::establishment_concurrency` (the provider's
ceiling, from the resource a walk pins), never more than the account's sync
permits less one, so live polls of scopes already established keep a permit.
Ranking waits for the first numbered reader. Among ready items, a scope the
user is viewing (at the item's epoch) starts first, then the provider's
discovery order, which puts the primary Inbox first; in-flight walks are never
preempted for rank. On shutdown nothing new starts and each walk ends at its
own shutdown arms.

Since a sibling's recovery can supersede a scope while its walk runs, a walk's
outcome is read against the fence again once the walk returns (anything but
`Established` under a moved fence is treated as invalidated), and its recovery
carries the reset count and fence it was admitted under
(`RecoveryContext::attributed_fence`): the dispatch declines it, under the
reopen lock, once the scope's fence has moved, and a schema reset sees the
reset count the walk observed, not the current one.

The walk drops its scope's establishment owner before that dispatch takes the
reopen lock, and whatever moves the fence in between need not owe the
cursorless scope: an account schema clear owes only registered, parked and
triggering scopes. A dispatch declined for the fence alone (lifecycle, target
and presence all still hold; `RecoveryContext::superseded` records it) is
therefore followed by the same handoff the walk would have made had the fence
moved before it returned. Every fence-moved handoff is a `SupersededWalk`
request, which under the reopen lock is dropped for a replaced incarnation or
a scope that is registered, re-epoched or pending deletion; yields to a parked
obligation already owning the scope at that epoch for the installed
incarnation (a post-clear `AfterSchemaReset` park must not be replaced by a
`Restart`); joins a pending account clear's owed set (a scope restart run
before that clear would publish a listing the clear then invalidates); and
otherwise runs the `EstablishIfAbsent` `Restart`. A fusion invalidated by an
owed purge alone keeps the plain `Restart`. Pinned by
`a_walk_recovery_declined_by_a_clear_in_its_gap_still_establishes_its_scope`
and `a_superseded_walk_joins_only_a_pending_clear`.

A walk ended by a transient failure (a `Retry` or `Reconcile` plan) is retried
by the worker itself, without limit, after a backoff doubling from two seconds
to five minutes with any provider hint as the floor: the reopen listener only
logs a retry ("caller owns the retry"), so forwarding one left the folder
cursorless for the attachment, and a user who loses the network mid-listing
expects the folder to finish when it returns. The retry re-reads the scope's
durable row under its owner, since the failed attempt may have advanced it: an
inventory position resumes, no row starts fresh, a settled change cursor goes
to the listener as `EstablishIfAbsent { repair: Resume }`, and an unpurgeable
condemned row as a `Restart`. Engine directives and terminal failures still go
to recovery.

Each `EstablishIfAbsent` the worker sends is stamped with the item's
provenance: the incarnation whose observation the item's fence and resume
cursor are. That is the attach's incarnation until the item actually walks,
then the walked one. Admission alone does not refresh it. A replacement
declines the stamp, since its own discovery has staged the scope, so an old
observation cannot order a reset of a scope whose staged walk may already
have been acknowledged. The worker still walks an unparked item under a
replacement; only a capacity park binds the item itself. A stamped obligation
declined by a pause parks until the account runs, bound to its incarnation,
with no capacity recheck of its own (`park_until_run`). It does not replace a
capacity-parked `Restart` of the same scope, epoch and incarnation already
pending, whose recheck then still applies.

`CheckpointStore` remains a published consumer-implemented trait; the store fence
enforces attachment ownership, and the engine routes an attachment's durable
mutations through its single writer. `BackfillCheckpointWriter` is also published, but its `store` field is an
account-owned `BackfillCheckpointTarget`, not a store `Arc`.
`SyncEngine::backfill_checkpoint_writer(account, scope)` is async: in one
writer turn (`WriterRequest::IssueBackfillPermit`) it issues a permit for ONE
consumer backfill attempt on that scope and reads the scope's resume position,
and returns the helper with that position. `persist` sends
`WriterRequest::PersistBackfill` carrying the permit. The writer applies the
checkpoint beside its authoritative in-memory ledger, so the helper cannot
perform a read-modify-write outside writer ordering.

The permit is what a reset revokes. The writer records, when it ADMITS each
operation that deletes a scope's backfill rows (`reset_scope_for_deletion`, a
lost-page discard that actually deletes, the account clear), that permits
issued before it are stale, whatever the store then answers; a later `persist`
on such a permit answers `Error::Superseded` and writes nothing. The attachment fence protects ownership across attachments. Within an
attachment, publication fences act as cutoffs. A bounded discard's two passes
can leave the backfill publication fence where it was across a real delete. A
change-cursor restart deletes no backfill rows and revokes nothing, unless it
carries a recorded backfill loss into a purge mark.

A lost page condemns the rows past it before anything has deleted them, so the
permit is also bound to the scope's undelivered-page watermark, validated the
way a walk validates its resume position. Issue samples the watermark first,
and while the scope holds a current discard request it answers
`Error::Superseded` (retry once the loss is settled) rather than a position
past the lost page. It does not repair the loss itself: an engine walk
publishes concurrently with the writer, and an unbounded discard run from the
permit turn would retire a page registered before either of its fences without
counting it lost, so a page a departing receiver never read would leave no
trace and a walk settled on an unchanged watermark would never rerun. Otherwise
it reads the position and durable lane generation together and issues a permit
for that generation. A watermark that moved by the end of the read answers
`Error::Superseded` instead of the position, and a `persist` under a permit
whose watermark has since moved answers `Error::Superseded` and writes
nothing: a user whose backfill lost a page expects it replayed, not resumed
past. A request `detach` has already sent still refuses the permit: detach
sends copies and the entry stands until the writer settles it. One window
stays open: a loss recorded while a persist's store write is in flight. A
helper
built after a reset for work begun before it is indistinguishable from fresh
work; the method's doc makes that ordering the caller's. A completion partition
the ledger does not permit (`completion_permitted`) is answered
`AckOutcome::Withheld(CompletionRefusal::OpenDebt)` with nothing written: the
marker is what makes the next attach skip the scope, and the
debt it would hide is mail the user is owed. The helper is the published door,
built by `SyncEngine::backfill_checkpoint_writer` or, for a standalone writer,
by `WriterHandle::backfill_checkpoint_writer`.

The helper holds the writer WEAKLY (`WeakWriter`, an `mpsc::WeakSender`). The
writer task exits only when every sender is gone and detach waits for that exit,
so a strong sender in a helper the consumer forgot to drop used to cost every
`detach` and `remove_account` its full writer budget against a healthy store,
then an abort forfeiting accepted checkpoints; an enterprise user removing an
account expects it gone at once. A `persist` upgrades for the enqueue only and
drops the strong sender before awaiting the reply. The engine door's helper
also carries the slot's shutdown token, cancelled synchronously when detach
claims the slot, so after that its writes answer `Error::ShuttingDown`; a
write that won the enqueue first is in the ordered queue and served by the
drain. The standalone door's helper answers `ShuttingDown` once every
`WriterHandle` is dropped, so a standalone caller keeps a handle while it uses
the helper. Residue: a `persist` suspended in a capacity wait on a full queue
holds its strong sender until it is polled or dropped. Pinned by
`engine::reattach_tests::a_retained_backfill_helper_does_not_hold_detach_open`
and `a_standalone_backfill_helper_does_not_keep_its_writer_alive`.

Those two doors are the only way to obtain a target: the writer issues it.
A bare-store route (`BackfillCheckpointTarget::direct`, writing straight at a
store under the caller's own attachment fence) was removed by owner ruling
(2026-12-06) as a door that bypassed the writer's lineage bookkeeping. An
engine-less caller loses nothing it needs: `WriterHandle::spawn` claims the
attachment itself, and its helper settles owed marks and tracks delivery loss
as the engine's does. `loss_baseline` is therefore always present.

A `SyncEngine::reattach` call or an engine-initiated reopen queues behind `Pause` and runs after
resume: pause is a quiescence boundary, not permission to open a
replacement connection in the background. The activity registration that
makes the account non-quiescent is taken BEFORE `factory.open()`, not
after it, so `pause` cannot report quiescence while a replacement
connection is being established; a pause that wins the race against the
registration means nothing was opened at all, and the caller loops back
to the boundary wait without spending a retry attempt.

## Stream contract: broadcast + consumer ack

### Object changes and inventory removals

`ObjectChangeKind::Updated` is an upsert. An unknown id is a create;
`Created` is an optional precision hint, and consumers must tolerate either
kind for an existing or unknown id. The engine forwards live object kinds
unchanged and keeps no object-existence index. Consumers hydrate and insert
or refresh the object before acknowledging the batch.

`InventoryBatch::removed` carries removals observed while walking inventory.
Both `InventoryFusion` and `BackfillRunner` put them in the SAME synthetic
change batch as the page entries (`Change::Inventory`, see "Inventory
entries") and accepted checkpoint. Folder and
folder-type scopes emit `ScopeChange::Removed` for that folder; query scopes
remove query membership; account and type scopes emit `ObjectChange::Destroyed`.
A scope removal does not assert global destruction. Consumers apply the whole
batch, including removals, and its checkpoint in one transaction before acking.
A barrier page still delivers removals, but carries no accepted checkpoint.
Graph fills this lane from delta tombstones; other providers leave it empty.
If a nonempty removal list arrives for a cursor scope without a defined
projection, the walk emits a scoped `Internal(AccountContract)` termination
before forwarding the batch or its checkpoint. Neither global destruction nor
dropping the removal is a safe guess.

### Identity generations

A membership whose server renumbers it (an IMAP folder whose UIDVALIDITY
changes) gives every message a new id. Inventory of the new generation emits no
removal for ids it never enumerates, and the engine keeps no object index, so
retiring the old ids is a consumer-applied predicate rather than a list of
removals.

- `Account::identity_generation(id)` classifies an id into the membership and
  `IdentityGeneration` it was minted under; `SyncEngine::identity_generation`
  forwards it. `Account::cursor_identity(cursor)` does the same for a change
  cursor. Both are pure, stay answerable after close, and accept every
  spelling the provider ever minted, so stored rows classify without
  migration. They say what an id or cursor belongs to, never what a membership
  uses now. Providers without generations answer `None`; IMAP answers the
  folder and its UIDVALIDITY, or, for a folder whose UIDs are not sticky, the
  client-minted generation of the retained selection that served it, stable
  across polls while that selection lives (`reference/imap.md` "Retained
  selections").
- `InventoryBatch::identity` and `InventoryCompletion::identity` name the
  selection a page or an empty walk came from. They are evidence, not
  authority: they never retire anything on their own.
- `Change::MembershipGeneration { membership, generation }` is the
  authoritative retirement. Applying it, in the transaction of the batch that
  carries it and in commit order, deletes every edge of `membership` whose id
  classifies to a different generation (an object left with no edge is gone,
  sibling memberships stay) and stores `generation` as the membership's
  predicate. Every later write of an edge of that membership, from a stream
  batch or a hydration result, is refused at commit when the id classifies to
  another generation: that is what stops a hydration result for an old id,
  already outside the engine, from reinserting a retired message. Edges are
  admitted while no predicate is stored. In a participating membership an id
  that does not classify is refused. A refused hydration result is the
  "no longer available while the folder refreshes" outcome, never a different
  message.

**What the engine announces.** Only a `CursorScope::Folder` names one
membership, so only folder scopes announce (`cursor::lineage`); a stamp on a
wider scope is evidence and nothing more. For a folder scope:

- Every batch an establishment walk publishes, and the announcement-only lead
  of its terminal checkpoint's send (or, for a walk with no checkpoint to
  publish, a checkpoint-free page of its own; so an empty folder announces
  too), carries `Change::MembershipGeneration` at its head. Every live batch
  repeats the INPUT cursor's generation, and a checkpoint-bearing live `Done`
  is led by an announcement-only page in the same send, so a consumer that missed the
  establishment's announcement (for example, after a restart) learns it from the next live
  publication. Backfill pages announce their stamp's generation.
- Announcing is destructive, so its authority is durable: a **scope lineage**
  (`ScopeLineage { id, generation }`, `CheckpointStore::begin_scope_lineage`).
  An establishment walk's first identity stamp decides. The lineage's own
  generation is a same-identity repair: nothing begins and every row stays. Any
  other generation, or no lineage, begins a new one BEFORE the walk's first
  publication: a fresh random id, written atomically with the deletion of the
  scope's change cursor and backfill rows. Every row the store keeps for a
  scope therefore belongs to its current lineage, so a backfill completion is
  never adopted across a renumbering.
- The single writer owns the lineage and mirrors it into the coverage ledger,
  where every registration and every fenced send is admitted only if it
  announces exactly the mirrored generation (a scope without a lineage admits
  only publications that announce nothing). A begin checks the owner's fence,
  marks the lineage unknown (nothing announcing publishes), retires the scope's
  publications and raises its fence in one critical section; the walk continues
  under the fence the begin minted. That fence is handed back to the
  establishment even when the walk then fails, or the begin's store write
  failed after it moved the fence, so a retry continues under it instead of
  reading its own begin as a superseding reset (`run_establish` writes it back
  into its caller's walk fence; the deferred worker carries it on the queued
  item). A failed begin leaves the lineage unknown until it is read again. An
  account clear drops every mirrored lineage, so a scope whose provider has no
  generations keeps publishing and an announcing walk re-reads its lineage.
- A stored Ready cursor bootstraps its lineage using the snapshot the engine
  classified. `read_change_lane` returns the cursor and its row tag together
  with both lane generations. The backfill generation requires no backfill
  payload decode, so a bootstrap can discard obsolete backfill data even if
  that data is unreadable. The store compares both generations and the
  classified row identity before adopting the cursor, and the writer returns
  both new generations with the new fence. A same-generation write can
  replace a row with byte-identical cursor data, so a tagged row is compared
  by tag. This keeps a stale bootstrap from adopting the replacement or
  deleting backfill progress from a newer lane.
- Every acknowledgement receipt carries the lineage it was admitted under (ack
  token version 4), and the writer refuses one of another lineage before it
  reads a claim or the ledger, with `AckRejection::RetiredLineage`. A lineage
  id is never reused, so a G -> H -> G return does not revive a G receipt
  replayed from before the H announcement: generation equality is not
  continuity. A reattach's insert of a staged cursor carries the lineage too.
- Establishment is exclusive per scope (`PendingCoverage::establishment_owner`,
  taken before the stored-cursor read and any admission, held through the
  cursor install, released before any reopen-lock or supervisor wait), so two
  walks of one scope never interleave their announcements. The recovery paths
  (scoped restart, establish-if-absent, reattach), which wait for it under the
  reopen lock, take it preempting; the deferred-attach worker takes it
  preemptibly, so its walk stops at the next provider poll when a recovery
  path needs the scope and the worker queues the scope again. A preemptible
  acquirer that gets the owner while a preemptor waits starts preempted, the
  worker's admission wait races the preemption, and it releases the owner
  before sleeping out a throttle hold. A stream that never yields therefore
  cannot hold the reopen lock hostage. A deferred walk
  that fails with an engine error restarts the scope through scoped recovery
  (bounded by its retry budget) instead of leaving it without a cursor.
  `run_establish` answers the lineage its installed cursor belongs to, read
  while it still owns the scope, and a reattach carries that into its insert.
- A provider batch carrying its own `Change::MembershipGeneration` is an
  `AccountContract` violation: retirement is the engine's to announce.
- Only a folder scope can have a lineage, so the writer reads lineages for
  acknowledgements of folder scopes only; `PagePublisher::publish_page` stays a
  public door for pages that announce nothing, admitted on scopes without a
  lineage, and refuses a page whose batch carries a retirement of its own;
  `ChangeDelivery::publish_unacked`, `publish_acknowledgeable` and
  `publish_backfill` refuse one too. A reattach establishes
  each discovered scope once, however often discovery repeats it.
- A resumed inventory walk whose first stamp is not its input cursor's
  generation publishes nothing and restarts the scope, and so does one whose
  generation is not a present lineage's: a resumed position continues its
  lineage and never begins one over another (only a scope with no lineage at
  all, a pre-lineage position, may begin one from a resume). A condemned stored
  cursor's reset is the establishment's own fence move, carried into its retry. A walk whose later
  stamp, page checkpoint or terminal cursor names another generation is an
  `AccountContract` failure. A backfill partition whose completion is stamped
  with a generation other than the lineage's fails with no progress, so an
  partition cannot conclude the walk for the wrong generation, even when
  it emitted no data.
- A reattach whose own establishment of a scope was superseded stages the
  live cursor another establishment installed meanwhile. A reattach holds the
  establishment owner of every scope it established until the attempt ends,
  so no begin can retire a staged cursor's lineage before its cutover; should
  one be retired anyway, its first live publication is refused by the gate and
  restarts the scope, so nothing of it reaches the consumer.
- The terminal event and its announcement share one admission in both
  live and fusion sends. A numbered receiver receives the announcement first
  and retains the shared slot through dequeue of the terminal event. An
  observer can lose the announcement to ring overflow. Every later live
  publication of the scope repeats the announcement.
- Every live drive is engine-owned: `drive_changes_stream_admitted` takes a
  control and a registry drive generation, not optional ones. It announces
  only when its input is the registry's current cursor (checked, not inferred
  from the generation). A drive handed a cursor other than the registry's
  announces nothing and judges no output cursor's generation; on a scope with
  a lineage the gate refuses it, so it mints no receipt and asks for a restart.
  A retained cursor of a retired lineage cannot be re-minted that way. The
  public control-less `drive_changes_stream` and the public `InventoryFusion`
  run methods were removed by owner ruling (2026-12-06): a control-less drive
  sent through no lineage gate and installed its cursor unconditionally, a
  consumer's resume cursor kept across G -> H -> G passed `decide_lineage`
  (which compares generations, not lineage ids), and a consumer's fusion took
  no establishment owner, so two walks of one scope could overwrite each
  other's terminal cursor. A custom change producer now reaches consumers by
  implementing `Account`.
- A resumed walk that asks for its scope's restart (a condemned resume
  position) has its stored row deleted by `run_establish` before it returns,
  under the owner, so the retry walks the scope fresh instead of failing on the
  same row; a reattach whose establishment was superseded by a deferred begin
  (the only fence move possible under its reopen lock) retries once under the
  moved fence before skipping the scope.
- A FRESH `Ready` cursor carrying an identity is an `AccountContract` failure:
  a head cursor reconstructs none of the baseline the consumer may lack, so a
  provider with identity generations establishes through inventory. A STORED
  `Ready` cursor is adopted when its generation is its lineage's. One with no
  lineage predates lineages (the engine that wrote it never announced): its
  lineage begins at its generation, keeping the cursor and purging the scope's
  backfill rows, so a folder upgraded from that engine walks its history once
  more. One of another generation is condemned and the scope restarts, and so
  is a folder cursor naming no generation under a present lineage.
- Accepted, because each heals without wrong data persisting: a reattach that
  aborts after its staged walk began a lineage leaves that retirement in force
  (it reflects the server's current generation, and the scope is left as it
  was before the reattach); a deferred-attach cursor installed over a staged
  one of a newer lineage cuts over, and its first publication is refused and
  restarts the scope; a pre-v4 receipt replayed after an account clear can
  recreate an older position with no lineage, which the provider's own
  generation check sends back through a restart and a fresh announcing walk.
- A live drive captures its fence with its input position; once a begin or
  reset moves the fence, it publishes and installs nothing and asks for a
  restart (a quiet stop when its drive generation is gone too).

The pins: `an_empty_renumbered_folder_announces_its_generation_and_retires_the_old_lineage`,
`a_same_generation_repair_keeps_the_lineage_and_its_rows`,
`a_return_to_an_earlier_generation_does_not_revive_its_writes`,
`a_resumed_walk_selecting_another_generation_publishes_nothing`,
`a_live_drive_announces_its_input_generation_and_stops_after_a_begin`,
`an_account_clear_does_not_stall_a_scope_without_generations`,
`a_provider_supplied_retirement_is_refused`,
`a_preempting_acquirer_cancels_the_preemptible_holder`,
`a_preemptible_acquirer_behind_a_waiting_preemptor_starts_preempted`,
`the_public_page_door_refuses_a_caller_built_retirement`,
`a_resume_never_begins_over_a_present_lineage`,
`a_drive_of_a_cursor_outside_the_registry_mints_nothing`,
`a_failed_walk_hands_back_the_fence_its_begin_minted`,
`an_empty_backfill_of_another_generation_concludes_nothing`,
`a_page_checkpoint_of_another_generation_is_refused_at_the_page`,
`an_establishment_waits_for_the_scope_owner_before_it_reads_or_walks`, the
`ready_lineage_tests` and `a_lineage_begin_purges_the_scope_rows_and_nothing_else`.
`an_identity_stamp_on_a_wide_scope_publishes_no_membership_generation` pins that
a wider scope's stamp forwards nothing more than its entries.

### Batch boundary validation

Before anything else, `drive_changes_stream` and `InventoryFusion::run_stream`
call `validate_boundary` on every batch the account yields. `Batch`'s fields
are public, so `PageBoundary::Partial` carrying a checkpoint is constructible
and no type can stop a protocol crate from emitting it.

A violation is NOT a bare `Error::Other`.
`recovery::batch_boundary_violation` classifies it as
`Internal(AccountContract)`, which derives to terminal `InternalFailure`. The
boundary is authored by the `Account` implementation, so the failure is
attributed to client code rather than the provider. The driver publishes
`SyncEvent::Terminated` to subscribers and returns `ChangesEvent::Terminated` /
`FusionOutcome::Terminated`, so `plan_recovery` stops the scope. An
implementation emitting a nonsense boundary does not heal by being asked
again.

More generally, `handle_drive_outcome` normalizes every `Error::Account` onto
the same `plan_recovery` path as `ChangesEvent::Terminated`; the generic
log-and-repoll arm is reserved for engine-internal errors with no account
recovery classification. Cursor-envelope rejection publishes `Terminated`
before returning its classified account error, so an engine directive is
dispatched and subscribers are not left with a silently stalled scope.

The protocol tag on that error follows the offending checkpoint's change cursor,
using the exhaustive types-owned `From<ProtocolKind> for Protocol` conversion.
`Account::protocol()` identifies the primary account protocol, which can differ
from a composed cursor's origin. These checkpoint-only constructors have no
failing-leg identity for an untagged checkpoint and use `Protocol::Unknown`.

**Both inventory front ends and the live driver refuse a BACKFILL checkpoint
outright**, and the reason is about the bound rather than about envelopes. Both
register the publication and then use the unstamped change delivery, so an entry created
there is never stamped with a delivery, and an unsent stamp is deliberately
never swept. A `PublicationStream::Backfill` entry minted that way would sit
charged against
the account's backfill bound until an acknowledgement, departure or reset freed
it: a permanent slot of the bound spent per scope. No provider in this workspace
attaches one, so refusing costs nothing real. Fusion fails the inventory pass,
which is retried; the live driver terminates the scope as a contract violation
with its own message, so the consumer is told rather than the driver re-polling
the same cursor for ever. Pinned by
`a_fusion_batch_may_not_carry_a_backfill_checkpoint` and
`the_live_driver_refuses_a_backfill_checkpoint`.

Fusion also refuses any checkpoint variant it does not recognize, before
publication. Fence-guarded registration independently refuses an unkeyed lane
without minting a publication and returns the coverage claim to its producer:
without a scope there is no fence it can safely compare.

**A checkpoint naming another scope is refused before anything acts on it.**
Registration keys by a checkpoint's own scope, the registry installs a cursor
under its own scope, and `WriterHandle::ack` routes by the receipt's checkpoint
scope, so a walk or drive of scope A that published B's position could make B's
cursor durable from A's stream. Fusion judges the OFFERED checkpoint of every
page and of its `Done` right after boundary validation, before the lineage
decision, the barrier judgment and any registration (a withheld position too,
since a waived barrier could admit it later); the live driver judges every
output checkpoint beside its envelope check; establishment judges a fresh
`Ready` cursor at ingress. Each is an `Internal(AccountContract)` failure
attributed to the scope the engine asked about, published as `Terminated` on
the stream paths. The scope a caller supplies is checked as well:
`drive_changes_stream` refuses an input cursor of another scope, and
establishment a stored row of another scope, with `Error::CursorScopeMismatch`
(a wiring or store fault, not the provider's); `PagePublisher::publish_page`
takes the page's scope and refuses a checkpoint naming another before minting.
`finalize` keeps its own check as the install's backstop. Pinned by
`a_fusion_checkpoint_naming_another_scope_is_refused_before_anything`,
`a_live_checkpoint_naming_another_scope_is_refused`,
`a_live_drive_of_another_scopes_cursor_is_refused`,
`the_public_page_door_refuses_a_checkpoint_of_another_scope` and
`an_establishment_cursor_of_another_scope_is_refused`.

### Broadcast

`drive_changes_stream` broadcasts each `Batch` (item plus
optional `Checkpoint`) onto the per-account broadcast channel and
advances the in-memory `CursorRegistry` immediately so the next
poll iteration starts from the freshly-yielded cursor. It does
NOT write to `CheckpointStore`, and it holds no handle on the writer
channel - the driver has no way to persist even if a future edit wanted
it to, which is what makes the consumer-ack rule structural rather than
conventional. Durable persistence is consumer-ack-driven:

Polling and push reconciliation enter the same `CursorRegistry::with_drive`
scope for each `CursorScope`. The combinator snapshots the cursor and registry
generation under the lease, holds it through exactly one stream drive, and
releases it before recovery handoff, retry delay, channel backpressure, or poll
cadence sleep. This makes lane + scope a single-producer channel without
letting an idle poll delay a push invalidation:
the next producer starts from the cursor installed by the previous one,
and checkpoint supersession cannot retire another producer's unacked
batch.

The narrowed extent is a contract, not an implementation detail: **only the
drive is serialized.** Anything that reads a drive's effect must read it inside
the combinator, because the other producer may start on the same scope the
instant the callback returns - the poll loop measures whether its own drive
advanced the cursor there, for exactly that reason, since measuring it after
the fact would credit a push reconcile's progress to the poll and pin the
cadence at `poll_min`. What protects durable state is not the lease but the
generation fence: `publish_if_drive_generation` refuses a publication whose
generation the registry has moved past, and a deleted scope makes the next
`with_drive` return `None` instead of driving an unowned cursor.

The fence is a pair, `DriveGeneration { registry, scope }`. Reattach
advances `registry` when it replaces topology. Deletion and public cursor
replacement advance `scope` without disturbing sibling drives. Public
`publish_if_generation` uses the topology fence and advances the scope
fence when it installs a cursor. A drive uses both fences to publish status
and advance its position.

Deleting a scope does NOT remove its drive lease. The lease entry outlives the
scope so a re-established incarnation waits for the previous incarnation's
drive to finish: dropping the entry lets the new drive mint a different mutex
and run its protocol stream concurrently with the old one, and the generation
fence stops the stale publication but not the concurrent wire work. Lease
entries no drive holds are pruned on the same call, which is safe precisely
because a held lease keeps a second `Arc` alive and `claim_drive` clones it
under the same write lock.

1. Consumer subscribes via `account_changes_stream`, receives a
   `MultiplexerEvent { scope, event, checkpoint }`.
2. Consumer atomically persists `(items, checkpoint)` in their
   own store.
3. Persist `encode_ack_token(event.ack_token().expect("token"), keys)` with
   the batch, then call `SyncEngine::ack(account, token)`. Scope, checkpoint
   and acknowledgement lane come from that opaque token. Diagnostic-only
   events have no token.
4. The per-account writer task (one per slot, reached through the slot's
   `WriterHandle`) receives an `AckRequest`,
   writes to `CheckpointStore`, announces the commit if the lane is current,
   and releases the publication to wake `pause` / `checkpoint_now` waiters. The returned `DurableCheckpointSet`
   contains the latest durable checkpoint for every change scope and
   backfill partition; it is empty when the account is safely idle
   without any durable checkpoint yet.

On restart the engine reads the last-acked cursor from the store
and re-runs `changes_stream` from there; items the consumer
never durably persisted come across again, as far as the server still shows
them (a change undone on the server meanwhile leaves no evidence). A deletion
does not on a snapshot-diff provider when the consumer
committed a batch whose acknowledgement never landed: the restarted consumer
hands the tokens it committed to `SyncEngine::attach_resuming`, which makes the
lost position durable before the scope starts (see "Saved acknowledgements at
attach").

### Saved acknowledgements at attach

On a snapshot-diff provider (CardDAV, CalDAV without a sync token, the IMAP
known-UID diff) the change cursor is the snapshot, and a deletion is reported
only for an object the previous snapshot holds. A process that dies between
the consumer's commit and the acknowledgement leaves the durable row older
than what the consumer holds: an object created in the lost batch and deleted
on the server meanwhile is in neither snapshot, so its deletion is never
reported. An enterprise user would keep a deleted contact for good. The
consumer's store holds the evidence the engine lacks, the token it committed;
`SyncEngine::attach_resuming(account, factory, saved)` takes those tokens:
every one the consumer has not seen answered `AckOutcome::Durable`. All of
them, not the newest per scope: a later token can stand past a batch nobody
received (which ends its chain, below) or on a branch an earlier one does not
share, and then only the earlier one recovers its position. It answers the
control and the tokens it did not settle: change tokens of a scope this attach
did not establish (not discovered this time, held back by a purge the store
refuses, or whose adoption a change-lane retirement interrupted) that a later
attach could still adopt; the consumer keeps those for the next attach.
Adoption reads and writes only the change lane and is fenced on that lane's
ingress retirement gate alone (admitted at entry, revalidated after each row
read and before each write, and before the durable announcement), so a scope
whose establishment is deferred on its backfill lane still adopts at the attach
that defers it, and its parked resume continues from the adopted position. The writer sorts them against the scope's row without writing
(`Writer::classify_saved`): kept are tokens admitted as adoption admits them,
of the row's lane generation, reachable from the row's position directly or
through another kept token (a later adoption re-reads the row after each write,
so such a token is a bridge); covered are tokens at or shallower than the row
on its own chain, settled with nothing replayed. Nothing is kept for an absent
or untagged row, or one condemned by an owed purge or retirement, so a token of
a purge-blocked scope, or of a lane a retirement or the account-wide schema
reset moved to a new generation, is acknowledged for its debt and dropped
rather than handed back at every attach. The scope has no producer, so its row
only moves in ways that make a token less adoptable. A store failure while
sorting fails the attach. Every other token handed in is settled, adopted or
acknowledged, and
the consumer drops it: a token not adopted now can never be later (the stored
row only moves forward on this attachment's own chains), and
`SyncEngine::ack` answers a prior attachment's receipt `Withheld`. That
acknowledgement imports the receipt's debt even when the scope's change lane
awaits a retirement (pending at the ingress gate, or owed and unconfirmed):
the gate fences positions, and a foreign change receipt writes none, so the
writer replays its debt and withholds it without reading the gated row
(`Writer::ack_foreign_debt`). Refusing it as `AckStore(LaneRetirementPending)`
failed the whole attach over one folder whose history was being retired, and
lost the only record of an object a departed attachment could not fetch.
Backfill receipts and this attachment's own keep the refusal. Pinned by
`a_foreign_change_receipt_keeps_its_debt_under_a_pending_retirement`.

What orders a prior attachment's receipt against the stored row is its **row
ancestry** (`cursor::chain`), never cursor bytes, which a snapshot can repeat:

- Every engine install of a live cursor that is not a drive publish starts a
  chain at depth 0 under a random id. Attach or recovery seeding a stored row
  names that row's tag as the chain's root. A fresh `Ready` establishment
  (attach or live recovery) writes its row under the chain's own depth-0
  position, which the chain descends from, and so does a reattach's
  provisional insert of a staged fresh cursor once the commit promotes it (an
  insert that keeps another row leaves the chain unlinked). A value-only `put`
  and a public `register_cursor` start no chain.
- A fusion establishment's `Done` publication carries depth 0 of the chain the
  installed cursor starts, with no root; its acknowledgement writes the row
  under that position. The fusion's final page does not carry it even when
  its checkpoint is equal: it is published before the `Done` exists.
- Each publication of a lease-holding live drive (the multiplexer poll and the
  push reconciler, through `CursorRegistry::with_drive_entry`) carries the
  next position of the chain of the entry the lease captured, and installs it.
  A drive without a lease carries none (only tests build one). A drive's lane
  authority (lane generation and chain) comes from that leased entry, never
  from a registry lookup by cursor bytes; the drive keeps it only if the
  registry still holds that exact entry when it starts. Every publication,
  including status, checks the leased drive fence under the registry lock.
  A public replacement advances that fence and cancels the leased drive.
  A batch of changes that reached no numbered receiver ends the chain:
  its installed entry starts a new rootless one, so no later receipt is
  adopted past changes no consumer committed (resuming from the older row
  offers them again). A checkpoint-free page of changes that reached nobody
  ends the chain at the next position the same drive installs past it; a
  drive that stops first leaves the cursor where it was, and the next drive
  offers the page again. A checkpoint-only `Done` that reached nobody carries
  no changes and breaks nothing.
- The position rides the receipt (ack token version 7). A live acknowledgement
  writes its row under the position's tag (a chain tag: high bit of `epoch`
  set, so it never equals a minted tag).

At attach, per discovered scope, before establishment reads the row and before
any producer exists, the writer adopts in one turn: among the handed receipts
of this scope and account that this ledger did not mint, bound to their own
checkpoint, of the scope's current lineage and of the stored lane generation,
whose position **descends from** the stored row (the stored tag is the chain's
root, or a shallower position of the same chain), it writes the deepest one's
position under its tag, with the receipt's debt imported and never its proof,
then reads the row again and repeats. Nothing is adopted while the scope owes a
durable change-lane retirement or purge or holds a provisional row, for a
receipt the coverage ledger answers `Unknown` (a raised fence), or when the
candidates span more than one chain: two branches from one row (two processes
that each died unacknowledged from the same stored row) have no order, and
adopting either could step over the other's committed creations. A handed
receipt with no position is neither a candidate nor a rival (inventory pages
carry none); a positionless live receipt on another branch (a custom drive)
therefore goes unseen, an accepted limit. A receipt whose position is the stored row or a
shallower one of its chain (its acknowledgement, or a later one, landed and the
reply was lost) is settled with nothing written
and no debt replayed, which could reopen debt that acknowledgement discharged.
Every handed
token not adopted then goes through the ordinary acknowledgement, which writes
no position and keeps a change receipt's debt (a prior attachment's backfill
receipt imports nothing, as through `SyncEngine::ack`, and a repair receipt
has only what its own acknowledgement path records); a store
failure there fails the attach too, so that debt is never dropped behind a
successful attach. A store failure
during adoption (a write, or a lineage read) fails the attach, as a failed row read does: resuming from the older row would publish
from it, and its first acknowledgement would make the token ineligible for
good. The consumer retries the attach with the same tokens.

Adoption writes only what the receipt's own live acknowledgement would have
written, and only when the stored row is its ancestor, so it opens no door
the live lane does not have. It relies on what handing a token asserts, as
acknowledging one does: the consumer's store committed every earlier batch of
the account stream (the shared-prefix contract). The consumer must stop
committing from the previous attachment's receivers before attaching again.
`SyncEngine::ack` after attach keeps withholding a prior attachment's position:
by then a drive may have published from the stored row, and a sibling written
over its successor would rewind the scope.

Accepted limits, each recovering nothing rather than writing a wrong row:
a fusion baseline whose `Done` acknowledgement never landed (no durable root),
including one whose final inventory page was acknowledged (the page's row is
not the chain's depth 0). Adoption recovers nothing in these cases. When
establishment lacks a trusted continuation, the durable scope rebaseline
demand carries the repair (see "Consumer rebaseline demands"). Other limits
include an untagged baseline (a cursor written with
`put_change_cursor`, or a row from before row tags); a reattach insert that
kept another row; a custom drive; a handoff missing the token that bridges two chains; and a
retirement a prior attachment decided (a raised fence) but died before making
durable, which adoption cannot see. Pinned by `crates/sync/tests/
snapshot_diff_ghost.rs` and the `cursor::chain` unit tests.

The engine's inventory fusion (`InventoryFusion::run_admitted`, crate-private) follows the same shape for
`EstablishViaInventory` scopes: inventory batches stream as the
cursor-establishment pass progresses. A provider may attach a page checkpoint
before its terminal cursor exists; that checkpoint persists only after the
consumer ack, and BOTH cursor-establishment paths - `establish_initial_cursor`
at attach and `run_establish` on reopen - ask whether the saved state is a
resumable inventory position before putting it into the registry. The default
`is_inventory_cursor` implementation delegates directly to
`inventory_resume_stream(cursor.clone()).is_some()`, and the resume seam guards
both directions of that equivalence once reached. A mismatch is a scoped cursor
invalidation (`RestartScope`), not an envelope schema change. Deferred attach
forwards a stored resume candidate to the ordinary recovery path so only that
scope is reset and re-established. Both initial and replacement attach check the
classifier and stream before deciding whether a stored cursor can enter the
changes registry. Either positive answer defers the cursor to the resume guard,
which catches disagreements before a page position can reach `changes_stream`.
The terminal `Done` still installs the ordinary live change cursor in the
registry.

`ChangesEvent` is the per-batch outcome returned by the driver:
`Advanced` / `Done` / `Stopped` / `Paused` / `Terminated(AccountError)`.

`account_changes_stream` returns a numbered `ChangesReceiver` with
`recv` and `try_recv`. Data publications, including pages without checkpoints,
use bounded queues. A publication reserves one unit for its entire numbered
fan-out. Under the delivery lock it rechecks membership and publication
authority, queues the event, and stamps its delivery. Producers advance their
cursor only after publication. A membership generation announcement and its
terminal event share one unit, so a queue of capacity one can accept both.

A unit stays charged until the last eligible receiver dequeues it or departs.
Acknowledgements settle shared durable state. Multiple numbered receivers may
read and acknowledge the same feed, and a repeated acknowledgement uses the
shared publication watermark. Each acknowledgement certifies the whole prefix
in that durable state.

That certificate is the consumer's, and the engine does not check it. An
acknowledgement asserts that the shared consumer store durably reflects every
data-bearing publication through and including the acknowledged one, applied in
numbered-stream order, checkpoint-free inventory pages included; a walk's
`Done` certifies the walk's earlier pages even when it carries no rows. The
engine registers no checkpoint-free page, so it has no record from which to
refuse a later acknowledgement until earlier pages are committed. Ruled
2026-12-07: an acknowledgement covers the pages before it, and coarse
acknowledgement (commit N publications, acknowledge the last checkpoint) stays
supported. The alternative, refusing a later acknowledgement until every
earlier page is acknowledged, would make every page acknowledgeable and remove
coarse acknowledgement. What settled it: a user expects mail that synced to be
there after a restart, and the store that holds it is the consumer's; a
consumer that acknowledges past a gap in its own store is outside the contract,
as one that acknowledges before committing is. The engine-side gaps it can see
(a page that reached no numbered receiver, a departing receiver) are its own to
handle; see the establishment window below, the delivery-gap chain break in
the live drive, and "Live delivery gaps" under the rebaseline demands. The
`SyncEngine::ack` doc carries the same text for consumers.

`account_changes_observer` uses the same receive API over a best-effort
broadcast ring. Overflow yields an account-scoped `ChangeStreamLagged` warning
with the skipped count, followed by retained events. Observer overflow leaves
the numbered queues, checkpoints and walks intact.

## Multiplexer

`Multiplexer::run` drives:

- **Adaptive polling** per scope:
  `AdaptiveCadence` starts at `MultiplexerConfig::poll_initial`
  (default 60s), halves on observed change down to `poll_min`
  (default 30s), doubles after **five** consecutive no-change
  ticks up to `poll_max` (default 30 minutes). The pure helper is
  `Multiplexer::updated_cadence(cur, seen_change, min, max)`.
  Every recovery delay in the poll loop - the `Retry` and `Reconcile` arms of
  `handle_drive_outcome` - selects on the scope token and the account shutdown
  token, so a deleted scope or a detaching account leaves immediately instead
  of waiting out a provider hint (which made detach burn toward
  `detach_timeout` and abort the task rather than draining it). The two
  recovery backoffs on the engine side, `re_establish_scope_with_backoff` and
  `restart_account`, wait through the shared `sleep_unless_shutdown` for the
  same reason. Pinned by `a_cancelled_scope_does_not_wait_out_its_retry_hint`
  and `a_recovery_backoff_is_cut_short_by_shutdown`.
- **Provider scope wakes** from `Account::scope_wakes` can bring forward an
  existing scope's ordinary poll. The multiplexer subscribes on attachment
  and switches streams after account cutover. Each live poll task holds at
  most one pending hint. Account generation, drive generation and lifecycle
  epoch fence that hint through scheduler admission. A due poll covers any
  hint already pending when it starts. A hint for a scope with no live poll
  task can be dropped. The cadence still runs when hints are missed or the
  stream ends. The early turn observes the same admission, pause, throttle
  and recovery rules as a scheduled poll. Only the result of that turn can
  trigger recovery.
- **Viewed scopes.** `SyncEngine::set_viewed_scopes` synchronously replaces
  the installed provider's view set. Pass an empty slice to clear it, or
  several scopes for simultaneous views. Providers can use the set to
  prioritize local resources. Each newly viewed scope with a live poll
  task gets the same coalesced, admitted early turn as a provider wake.
  A user opening a folder should get a capacity check promptly even if
  its poll has backed off. A scope without a live poll keeps its existing
  inventory or recovery path. The setter is ordered with cutover. Updates
  during replacement staging go to the installed provider. After cutover
  the consumer asserts the view again against the replacement topology,
  since a reused scope id alone cannot prove folder continuity.
- **Topology and replacement notice.** `SyncEngine::topology` returns the
  installed incarnation's `AccountTopology` (discovered scopes, scopes the
  previous incarnation tracked that this one did not discover, scopes
  refused at cutover, the open's skip lane) under a `TopologyRevision` that
  names the attachment and the cutover. It moves only at attach and at a
  committed cutover, inside the same view-lock critical section that clears
  the view; deferred scopes becoming ready later do not move it.
  `set_viewed_scopes` takes the revision the view was decided against and
  refuses any other with `Error::StaleTopology`, changing nothing, so a
  delayed handler cannot pin a reused scope id of one replacement (or of an
  earlier attachment) onto the next. Every committed cutover, automatic
  recovery included and whether or not capabilities changed, publishes
  `AccountControl::Replaced(revision)` after the snapshot is readable. The
  channel is lossy by design: the notice is a prompt to re-assert the view,
  which the consumer can redo at any time from `topology()`. Settled by the
  yardstick: an Outlook user whose folder stays open through a reconnect
  expects it to keep refreshing, not to go quiet until they click it again.
  `vanished` and `refused` are reasons to reconsider a view, never proof of
  deletion.
- **Local capacity deferral** from `Account::defer_changes` ends an admitted
  poll or push drive before it opens the changes stream. The drive releases
  its activity, scheduler admission and cursor lease. The installed cursor
  and lineage stay in place, and the engine emits no publication and spends
  no recovery budget. Push reconciliation continues with sibling scopes.
  The scope's poll task rechecks on its regular cadence (bounded by
  `poll_max`) or sooner on a current scope wake. That periodic check also
  covers capacity changes without a wake, including physical session
  pressure. Scope deletion and account cutover use the ordinary poll
  lifecycle and generation checks.
- **Capacity during scoped recovery.** `Account::defer_establishment` can
  defer `RestartScope` or establish-if-absent before any reset, preserving
  committed rows. An installed cursor keeps its normal poll. A cursorless
  scope gets one pending establish-if-absent request, rechecked after 30
  seconds when running. It holds no reopen lock, scope owner or scheduler
  admission between checks and spends no repair attempts. The supervisor
  checks the captured scope lifecycle epoch and account generation before
  resuming the ordinary recovery path.
- **Capacity during deferred attach and after a schema clear.** Deferred
  attach keeps the original Start or Resume item and its scope fence in the
  inventory queue. A capacity miss delays that item by 30 seconds while
  runnable sibling scopes proceed. Nothing is reset on a miss, and the
  retry checks the scope lifecycle and account incarnation before opening
  inventory. It still requires a numbered subscriber. After an account-wide
  schema clear, a cursorless scope that misses capacity is rechecked through
  the supervisor with the same lifecycle and incarnation checks. It owes
  establishment only and skips the per-scope and account resets. Neither wait
  holds a scope owner, scheduler admission or the reopen lock.
- **Capacity during reattach.** The replacement checks capacity for discovered
  scopes without installed cursors. Existing cursors carry through cutover.
  A capacity miss stages a cursorless obligation and leaves the scope's
  stored position untouched. The engine schedules it only when that
  replacement becomes current, then rechecks capacity every 30 seconds
  while running. Scope deletion and later cutovers invalidate the retry.
  Once capacity returns, ordinary establishment can resume the stored
  position without an initial scope reset. Runnable siblings proceed
  during reattach, and a parked retry holds no reopen lock, scope owner
  or scheduler admission. Users keep their last committed listing while
  they wait for another readable turn.
- **Scope lifecycle** events from `Account::scope_lifecycle_stream`.
  `Created` and `Renamed` consult the account's cursor model: the shapes
  (`Folder`, each `FolderType` object type, `Query`, wide) that discovery
  advertised or the registry has held since the last topology replacement,
  which replaces it. It is remembered, not read off the live cursors, so a
  registry that momentarily holds no cursor of a shape still maps to it.
  Account-wide and type-wide models already cover the new membership
  and create no cursor. Per-folder and query models translate the
  membership into matching `ReopenRequest::ScopeCreated` requests so the
  engine establishes only shapes the protocol already advertises. The
  listener establishes such a scope only if it is still absent, reading its
  lifecycle epoch under the reopen lock when it handles the request: a
  reattach whose discovery ran while the request was queued may already have
  established it on the replacement, and a restart would delete that healthy
  cursor. Deletion is ordered by the lifecycle inbox, and an epoch read by the
  multiplexer would predate the listener's own bump for a deletion queued
  ahead, revoking a folder deleted and created again; a deletion queued
  behind the create is marked pending before the reader retires the scope,
  and the listener declines the create while that mark holds. A `Renamed` whose
  old and new membership are the same stable id (every in-tree producer
  emits that shape) is the create half alone: cursor scopes are keyed by
  id, so a display-name change invalidates no cursor, durable row or
  parked repair, and establish-if-absent leaves a registered scope
  untouched. A `Renamed` across ids is the delete half on the old id plus
  the create half on the new one; the model survives the delete half, so
  renaming the last folder cursor still creates the new id. `Deleted`
  (and the delete half of a cross-id `Renamed`) retires every scope the
  membership index names and every per-membership scope of the deletion
  reach - each shape seen during the attachment, across topology
  replacements, with wide shapes never suppressing per-folder ones - so a
  deletion reaches a scope whose establishment is queued or parked though
  no cursor of its shape is registered. It cancels the per-scope token, drops
  the in-memory cursor, and registers an op covering the change and backfill
  lanes of every affected scope. The reader enqueues the deletion mark and
  the registered retirement before waiting for another provider event.
  Invalidation removes the change cursor and all backfill rows, including
  completion, independently of the listener. The listener cancels obsolete
  repairs under the reopen lock. The op-bearing request leaves durable
  cleanup to the writer, so its later dispatch cannot purge replacement
  progress. A user who discarded the deleted folder's data expects a
  recreated folder to receive a full baseline.
  While store invalidation remains unconfirmed, the writer records the original op
  under each affected lane in the ledger. A pending retirement gates new
  authority until its store invalidation or fallback mark is durable. A
  later settle replays the original op, so a delayed retry preserves progress
  written after the retirement. Every writer path that reads or writes a
  lane's rows first settles any legacy bare purge mark on that lane. The
  backfill lane: `get_backfill`, permit issue, consumer `persist`, and a
  backfill acknowledgement. The change lane: the change-cursor read,
  `PersistEstablished`, `ReattachInsert`, and a change acknowledgement. A
  lost-page discard does not settle: it writes no row, and a settle failure
  ahead of it would skip the fence it raises. Settling persists the mark,
  deletes the lane's rows, and only then writes a ledger without that lane's
  mark. Until it succeeds, the request fails with the store error. The
  orchestrator walks or establishes from scratch on a resume-read error, and
  an acknowledgement fails as a store failure. The marks are durable, so a
  later attachment is bound by them too. The lanes are owed apart because the
  change read gates attach: a folder whose backfill rows the store keeps
  refusing to delete must not keep the account from attaching. A refused
  change-lane settle does not either: attach's preflight reads through
  `WriterRequest::GetChangeCursorClassified`, which answers a settle the
  store refused (delete or either ledger write) as `ChangeRead::PurgeBlocked`,
  apart from an unloadable ledger or a failed row read, which still fail the
  attach. A blocked scope stays discovered but is left out of initial
  establishment and the deferred inventory (as is a scope whose retired-lineage
  reset is refused in `establish_one`, or whose establishment reread meets a
  refused bare purge), and once the slot exists it gets a
  restart parked on the capacity recheck at the epoch preflight read
  (`DeferredScopeRepairs::owe_purge`). Its wake runs `establish_if_absent`,
  whose read retries the settle and re-parks on another refusal, so the
  folder is established fresh once the store lets the purge land. A
  committed account schema clear at preflight unblocks every scope. An
  enterprise user expects the mailbox to sync with one folder late, not no
  mail because one folder's stale row cannot be deleted. Pinned by
  `a_refused_purge_blocks_only_its_own_folder_at_attach_and_is_retried`.
  A reattach's resume read classifies the same way, and so does every
  `run_establish` read: a `PurgeBlocked` answer is reported as
  `PurgeEvidence::Failed`, so a reattach records the condemnation on the slot
  and stages the scope's restart (`StagedWait::Purge`) instead of failing the
  replacement and spending the account's restart budget, and a scoped recovery
  owes the purge as a parked restart. Pinned by
  `a_refused_purge_at_a_reattach_stages_only_its_own_folder`.
  `PurgeBlocked` is only a bare purge mark (no retirement op) whose delete the
  store refused: nothing but a caller's retry settles it. A refusal by a
  change retirement the writer owns is `ChangeRead::Pending`: one registered
  and not yet resolved, or an op the ledger owes whose invalidation is
  unconfirmed, refused or stalled, or whose settling ledger write was refused.
  The writer drives each to completion itself and keeps the lane gated until
  then, so every reader waits it out as a deferral, never a restart: attach
  (preflight and every establishment reread) parks a `Resume` and skips
  adopting the scope's saved receipts, which are sorted with every
  unestablished scope's; `run_establish` reports `PurgeEvidence::Deferred`;
  the deferred-inventory reread requeues. A restart over it minted a second
  retirement of the lane, turned a resume into a re-download, and at an
  attach establishment reread failed the whole attach. Pinned by
  `the_resume_read_refusals_report_their_own_evidence`.
  An unreadable stored row met outside preflight reaches the schema clear
  through a live scoped establishment, which reads the row under the reopen
  lock and the scope's owner and dispatches the decode failure: a
  deferred-inventory reread hands the scope to the listener as a `Resume`
  (`Reread::Unreadable`), and a reattach, which must not clear inside a
  replacement, stages it as a capacity wait (`PurgeEvidence::Unreadable`, set
  only for durable-row evidence) rather than failing the replacement and
  pausing the account. No verdict travels with either handoff. A classified
  restart counts a decode failure of its follow-up read as its change
  retirement settled, as it counts `BackfillDeferred`. Pinned by
  `an_unreadable_row_found_by_a_reattach_reaches_the_schema_clear` and
  `a_deferred_reread_of_an_unreadable_row_goes_to_the_listener`.
  The classified read admits and settles the change lane before it looks at
  the backfill lane. A refusal charged to the backfill lane alone (a pending
  backfill retirement at admission or at the final revision check, or a
  refused backfill settle, with the change lane's admission still holding) is
  answered as `ChangeRead::BackfillDeferred`, never as `PurgeBlocked`: it is
  no verdict about the change row. Attach (preflight and every establishment
  reread) parks such a scope as a `Resume` on the capacity recheck; `run_establish`
  reports `PurgeEvidence::Deferred`, which scoped recovery parks as the
  repair its continuation would re-offer and a reattach stages as
  `StagedWait::Capacity`; a deferred-inventory reread requeues the walk; and a
  classified restart counts it as its change retirement settled. Treating it
  as a purge block condemned the row and parked a restart that retired a valid
  change cursor; an enterprise user expects the folder to resume where it
  was, not re-download. Because a parked resume can now reach a row attach
  never inspected, the live `run_establish` path restarts a stored cursor
  whose native selection changed, as attach's `establish_one` does. Its reread
  after that reset is classified as the first read is (a purge block owes the
  purge, an unreadable row is the schema directive), and a deferral there
  carries the committed reset (`PurgeEvidence::Deferred { reset: true }`), so
  the parked retry resumes the emptied row instead of owing the served restart
  again. Pinned by
  `a_backfill_only_retirement_defers_the_classified_read_without_condemning`.
  A Ready bootstrap's lineage begin answers the same way when it finds the
  classified read stale: a lane retirement pending at its admission or
  registered during its write, an owed mark it settled itself or found still
  awaiting its store confirmation, or the store refusing the generations or
  row identity the read supplied (`BeginFailure::reread`,
  `ReadyLineage::Deferred`). The establishment still owns the scope, so it is
  deferred to a fresh read like the backfill refusal of the read itself:
  attach parks a `Resume` instead of failing the account, scoped recovery
  parks without spending an attempt, a reattach stages a capacity wait. These
  answered a plain error or `Superseded` before, failing the attach or leaving
  a scoped repair with nothing to own the folder. A fence another owner moved
  stays a plain `Superseded` and outranks the mark; a failed settle keeps its
  own error. Pinned by
  `a_retirement_after_the_classified_read_refuses_the_begin_as_stale` and the
  `ckpt_bootstrap_refuses_*` pair. The fusion walk's deleting begin answers
  the mark the same way, as `FusionOutcome::Deferred` before anything is
  published: `run_establish` reports `PurgeEvidence::Deferred` (carrying a
  restart reset it committed first) while it still owns the fence the begin
  adopted, and the deferred-inventory worker requeues the item on the
  capacity recheck to read its lane again. Read as a lost walk it restarted
  the scope (condemning the row) or left a scoped repair with nothing parked.
  That reread, and every deferred-inventory reread, treats a change
  retirement the writer owns (`ChangeRead::Pending`) as a wait, not a
  restart: the writer finishes the op on its own, and a restart requested
  over it carried no fence. Pinned by
  `ckpt_fusion_deleting_begin_compares_both_classified_lanes`.
  Preflight takes its schema verdict from the raw rows of every discovered
  scope before any classified read (`WriterHandle::inspect_change_rows`: no
  admission, no settle, never a position), served by the writer ahead of
  its ledger load, so nothing has been submitted that could delete a row
  yet: the classified read settles an owed change purge before it reads,
  and the op-ordered retirement it replays deletes asynchronously, so a
  condemned unreadable row used to be deleted unclassified. An unreadable
  row clears the account before the classified reads run; a row that cannot
  be fetched fails the attach like any failed preflight read. Runtime
  classified reads still purge a condemned row unread: account-wide schema
  detection is preflight's, over the rows of discovered scopes. Accepted
  limit: an undiscovered folder holding the account's only unreadable change
  row behind a restored retirement has it deleted unjudged, and a sibling's
  surviving backfill completion marker then never yields a decode failure.
  Closing it needs a verdict made atomically with the deletion at the store
  or a durable format signal; a read before the asynchronous delete leaves
  the same race. Pinned by
  `an_unreadable_row_behind_a_deferred_read_still_clears_the_account_at_attach`
  and `an_unreadable_condemned_row_still_clears_the_account_at_attach`.
  A deletion without an ingress op (a plain `ScopeDeleted`) attempts both
  deletes whatever the ledger write and the other
  delete answer, then writes the ledger once more, releasing the lanes whose
  delete landed and keeping the rest owed; that write is also the second
  attempt at marks the first write could not make durable. A deletion
  dequeued while the ledger cannot be loaded revokes permits, attempts both
  deletes, and latches each lane whose delete failed into the ledger at its
  first successful load. While the ledger cannot be loaded, both resume reads
  fail closed, and the change read never answers `SchemaIncompatible` or
  `LedgerUnreadable` for an unreadable ledger: attach and scoped recovery read
  the first as a verdict on the cursor row, and only attach's bootstrap read
  may act on the second.
  When the writer's queue drains at detach, it writes its current ledger once
  more if any purge mark is still owed (loading it first and adopting the
  latch if it never loaded), inside the writer task the exit witness covers,
  so a store that recovered before the detach still receives a mark the
  reset's own writes could not land. Pinned by
  `a_writer_drain_makes_a_refused_deletion_mark_durable`.
  A process exit before any durable invalidation or fallback mark can still
  lose the retirement. A recreated folder whose
  establishment exhausts its bounded reads while the store refuses the settle
  is not stranded: `establish_if_absent` parks a capacity-recheck restart
  that retries it. A change receipt the deleted folder's consumer retained cannot
  write that folder's position back after the settle: a receipt replayed
  into a later attachment writes no position at all (see the writer's
  prior-attachment rule below).
  A ledger written by envelope version 20 owed the backfill lane only; its
  marks are read as owing both lanes, since they were written by a deletion
  that owed both. A version-20 writer could persist a replacement cursor
  under such a mark, so the upgrade can cost that recreated folder one
  re-establishment.
  Not every protocol feeds this stream: IMAP deliberately emits
  no lifecycle events (the stream stays open and yields nothing
  until shutdown). IMAP discovers folders only at open/reopen, and
  mid-session folder mutations surface as
  `WatchEvent::Invalidated` via push IDLE rather than as
  `ScopeLifecycle` events, so a folder that appears after attach is
  invisible to the engine until the next account reopen. True
  NOTIFY-MAILBOXES / LIST-diff lifecycle detection for IMAP is a
  deferred feature, not a bug. The lifecycle reader reloads the
  replacement account whenever the reopen-generation watch changes;
  a naturally-ended or retryable stream reconnects with exponential
  backoff from 30 seconds to 480 seconds. Opening a stream alone does
  not reset the delay; only a `Polled` heartbeat or lifecycle event does.
  Replacement carries the consecutive-failure count and waits its earned
  delay before opening the new stream.
  Retry and reconcile errors record shared throttle holds and wait at
  least the larger of the backoff and provider retry hint. The reader
  rechecks account-wide holds before opening another stream, and both
  shutdown and account replacement interrupt the wait. Authenticated
  requests retain transport ownership of token refresh.
  JMAP forwards read failures, including failures of its expired-history
  snapshot repair; successful expired-history repair stays local because
  its Mailbox position is private to lifecycle. Google commits its baseline
  and pending differences in account state before yielding `Polled`.
  Both providers end on the first failure and let the engine retry.
  A terminal lifecycle error is broadcast once and parks the reader
  until account replacement. Engine directives are handed to the reopen
  channel exactly once per stream failure - only `RestartAccount`, the one
  directive that actually replaces this reader's connection, then waits
  for the generation change. That wait is bounded (30s): a reopen that
  exhausts its budget or queues behind a pause never bumps the
  generation. Every other directive (scope restarts, scope disable,
  schema reset, capability downgrade, operator override) is handled
  without swapping the account, so the reader reconnects on its own
  backoff instead of parking for a signal that is never coming.
  A paused account polls no lifecycle. The reader opens a stream only
  while the boundary reads `Run` (not merely "not `Pause`": a checkpoint
  taken inside a pause writes `CheckpointNow` over `Pause` and restores
  it), and an observed `Pause` drops the open stream, cancelling any poll
  in flight, with no failure recorded; resume opens a fresh one at once.
  An ordinary `Run -> CheckpointNow -> Run` keeps the stream, since a
  reopen polls immediately, so a pause coalesced under a checkpoint latch
  is seen only when the latch restores it and the stream may make
  progress until then. Once a pause is observable the reader pulls
  nothing more: the boundary arm is biased ahead of the stream, because a
  `next()` cannot tell a buffered event from advancing the provider into
  a new request. The cost is that a JMAP page dropped part-way replays on
  resume, repeating deletions already applied. The pause arm sits in the
  pull, not in the apply, so a transition already pulled applies to
  completion; that is the one
  way a `Created` still reaches the reopen listener under a pause, where
  its establishment declines and parks until `Run`. `pause()` does not
  wait for the reader: it holds no activity, publishes no checkpoint, and
  a guard spanning the provider's cadence wait would block quiescence.
  The drop relies on the same tolerance a generation change already
  needs: JMAP commits its position only after yielding a page, so a
  dropped page replays, and Google hands each event over from a queue
  shared with the next reader. An enterprise user who pauses an account
  expects it to stop talking to the server, and resuming needs no resync.
- **Reopen requests** go out through a `ReopenSender`: engine directives as
  `ReopenRequest::Recovery`, lifecycle facts as `ScopeCreated` /
  `ScopeDeleted`. Of the directives, `RestartScope` deletes the in-memory
  and durable cursor before re-establishing and `RestartAccount` routes up
  to the engine's reopen path; capability shifts arrive as
  `RestartAccount`.

Per-scope cancellation tokens live in
`Multiplexer::scope_tokens` so a `ScopeLifecycle::Deleted` stops
the matching poll task without disturbing siblings. Each entry is a
`ScopeToken { generation, token }` and an exiting task retires its
registration by generation match (`retire_scope_token`), never by key.
Removing by key lets a departing task evict a successor's entry: task A
exits while its scope is momentarily absent from the registry
(mid-`restart_scope_admitted`), the 1s scan spawns B under the same key, A's
cleanup deletes B's entry, and the next scan - seeing no token - spawns
C. B and C then poll one scope forever, which is both doubled wire
traffic and two concurrent producers on a lane+scope that the
checkpoint supersession rule in `control.rs` assumes has exactly one.

Terminal parking belongs to `CursorRegistry::RegistryState`, keyed by scope and
bound to the failing `DriveGeneration`. Both polling and push reconciliation
call `CursorRegistry::park_scope_for_drive`; its generation check and park are
atomic with deletion and topology replacement. A late terminal result cannot
park a successor. `scope_is_parked` serves both discovery and reconciliation,
and `with_drive` refuses a parked scope even if it queued for the lease before
the verdict. Parking cancels the scope lifetime token, ending an active drive
and waking a poll task out of cadence or recovery waits. The cursor and
incarnation remain registered. If a replacement wins before the poll can park,
the poll continues only while it owns the live scope. Users expect a terminal
scope to stop repeating its error until a restart or successful reattach,
including after push hints.

Every exiting poll task retires only its own registration. Poll ownership uses
topology generation and scope incarnation, which survive an ordinary public
cursor replacement. A replacement remints the drive token and preserves the
scope lifetime token, terminal park and server-requested wait. A superseded
drive releases its lease and polling and push reconciliation can drive the
replacement. Scope deletion cancels the lifetime token and clears the park
and wait. Re-establishment supplies a new scope incarnation and both tokens.
Topology replacement cancels every old drive token, clears terminal verdicts
and revives the lifetime token of each retained parked scope. Retained scopes
keep their cursor, incarnation and any server-requested wait.
A terminal lifecycle reader broadcasts once and waits for shutdown or an account
generation change, then opens the replacement's lifecycle stream.

Fresh unsupported change cursor envelopes from changes or inventory fusion
are scoped `Internal(AccountContract)` failures with terminal recovery. They
do not request an account-wide schema reset; schema recovery is reserved for
incompatible persisted envelopes. A published `Terminated` outcome reaches
recovery before a concurrently changed pause or stop boundary is honored.

Output is a `broadcast::Sender<MultiplexerEvent>`. The event
carries `{ scope, event: Arc<SyncEvent<Change>>, checkpoint }`.

After publishing any complete stream item, `Pause` returns `Paused` and
drops the activity guard even when that item carried no checkpoint.
`CheckpointNow` still waits for a checkpoint-bearing item because its
request is specifically for a durable cursor boundary.

## Backfill

A scope-local throttle encountered between partitions parks the walk in
`BackfillScan`, keyed by scope and incarnation, while other scopes proceed.
The parked state retains the driver, including its totals and coverage
verdict, the pending partition already taken from the driver, and the
original scope fence and undelivered watermark baseline. It holds no
scheduler admission, activity guard or provider stream.

When the deadline passes, the orchestrator retries the pending partition
before requesting another. It bypasses fresh planning, `begin_walk` and
durable checkpoint reconstruction. Current declared throttle keys are
checked again, including after admission; another scope-local hold parks
the same walk again. Scope removal or an incarnation change discards it.
The original fence remains authoritative after admission and at completion.
A changed undelivered watermark abandons the parked walk without completion
and sends it through the existing scratch-restart path.

The rescan wait is shortened to the earliest parked, held or retry deadline,
within the normal one-second discovery cadence, and selects shutdown.
Account-wide holds continue to sleep inline. Planning, barrier queries and
checkpoint reads are local work and take no scheduler admission; the partition
start uses `DriveStart` after these waits and checks the original walk fence
and registry incarnation before opening its stream.

`BackfillRunner::run_partition` walks
`inventory_partition_stream(scope, partition)` and broadcasts each
page as a synthetic `Batch` carrying a `BackfillCheckpoint`. It does
NOT write to `CheckpointStore`: durable persistence is
consumer-ack-deferred, exactly like `drive_changes_stream`. The
consumer persists the page items, then calls
`SyncEngine::ack` with the page's acknowledgement token; the
ack writer commits it through the store transition
(`CheckpointStore::apply_transition`, row and ledger together). This keeps
at-least-once intact for cold-start hydration - a crash between
broadcast and the consumer's write re-walks the partition on restart
(the orchestrator always restarts a scope from its first partition),
so no inventory page is lost. An eager engine-side write would let the
store record progress the consumer never durably persisted, losing
that page's objects permanently. The orchestrator continuously rescans
the cursor registry by scope incarnation and plans partitions from
`Account::inventory_partitioning(scope)`. It walks one scope at a time and
picks each next scope after the subscriber wait, re-reading eligibility and
rank at every pick (`next_backfill_scope`): a scope the user views at its
current lifecycle epoch first, then the provider's discovery order from the
current topology, scopes the topology does not list last within each tier
(ties among those keep registry order). A running walk is never preempted.
Each pass's roster is the incarnations live as it starts, each given one
turn, so a scope that parks cannot take every turn and a recreated folder
waits for the next pass rather than overtaking one already waiting. An enterprise user
opening a folder whose history is still filling in expects that folder next.
JMAP and Gmail need no discovery hint for this: their mail scope is
account-wide, not a folder. Before walking any scope the
orchestrator parks on `wait_for_real_subscriber` (the same guard the
deferred-inventory fusion path uses): cold-start pages broadcast onto
the per-account channel during `attach`, but the consumer can only
`account_changes_stream` after `attach` inserts the slot, and a
`tokio::broadcast` receiver that joins late starts at the ring tail and
never sees values sent before it subscribed (the slot keeps a sentinel
receiver so the channel never closes, and the send "succeeds" in front of
no real reader). The gate asks `ChangeDelivery::has_numbered_subscriber`,
never the broadcast's receiver count, so neither the sentinel nor an
observer opens it. For a `Ready`-cursor account whose entire cold start
rides backfill (Gmail `CursorScope::Account`, JMAP
`CursorScope::Type(Email)`) skipping the wait silently drops the initial
inventory page and the consumer ingests zero objects. That gate and the
bounded lane below compose cleanly and answer different questions: the gate is
a one-time wait for a FIRST subscriber before the walk starts, while the lane
bounds how far ahead of that subscriber the walk may run. A subscriber that
arrives, satisfies the gate, and then leaves is handled by the lane's release
paths, not by re-entering the gate - the walk keeps running and its pages are
retired as undelivered, which is the pre-lane behaviour. Planning
(`backfill/plan.rs::backfill_plan_for`) maps the account's advertised
`InventoryPartitioning` straight to a list of `InventoryPartition`s through
three pure, published window planners in `backfill/partitioner.rs`:
`time_windows` for `TimeWindowed` (the default boundaries back from the
planning instant, plus a final window open at its lower end), `uid_windows`
for `UidRange` (newest-first chunks of `BackfillConfig::uid_range_chunk`), and
`page_windows` for a `PageCount` with a known total (forward chunks).
`Full` falls through as a single partition. There is no engine-side policy
object: the account is the only party that knows which dimension its
inventory can be cut along, and server clock skew, where a consumer calls a
planner itself, is applied by shifting the instant it passes in. The engine
itself plans from the local clock unshifted: nothing in the workspace measures
server clock skew, so `BackfillConfig::clock_skew_warn` is currently read by
nothing and no producer emits `WarningKind::ClockSkew`. Both are kept for a
measured-skew advisory that is not built. A plain HTTP `Date` header is not a
sufficient source on its own (intermediaries may add or replace it, and a
cached response's `Date` predates the request), and a frontend's clock need
not be the clock that stamps the inventory's timestamps, so a measured offset
must not shift backfill planning unless the account binds it to that
inventory's time semantics. No protocol
crate in this workspace currently advertises `PageCount`: JMAP Email used to,
and now reports `Full`, because its inventory pages `Email/query` by
`anchor` rather than by integer position and an engine partition
boundary would discard that anchor (see `reference/jmap.md`). The
`PageCount` strategy and the `OpenPages` plan it drives stay published
for a protocol whose paging really is positionally stable.

Every range partition in this workspace is HALF-OPEN, `[from, to)`, with no
exceptions. `InventoryPartition::Time`, `InventoryPartition::Page` and
`CoverageCoordinate::PageRange` always were; `InventoryPartition::Uid` and
`CoverageCoordinate::UidRange` were inclusive until this was unified, and are
now half-open too. Their endpoints are `u64` rather than `u32` for exactly that reason: a walk covering the whole UID space
has an exclusive end of `u32::MAX + 1`, which a `u32` cannot hold. The UID
values themselves are still `u32` - `InventoryPartitioning::UidRange`'s
`max_uid` and `uid_windows`'s `max_uid` stay `u32`, and the widening is only
in the range endpoints. IMAP serves `InventoryPartition::Uid`: its
incarnation-local SELECT/EXAMINE hint advertises UIDVALIDITY and a ceiling
covering both UIDNEXT minus one and the completed same-epoch baseline. Without
that observation, with an epoch disagreement, or for UIDNOTSTICKY it plans
`Full`. Redemption selects again, refuses an epoch mismatch or UIDNOTSTICKY
with `CursorInvalid` / `RestartScope`, and fetches the inclusive `from:to-1`
range without committing a folder change cursor. First inventory remains
fusion-owned `EstablishViaInventory`, with bounded descending requests and a
terminal change cursor rather than early `Ready` (see `reference/imap.md`,
"Inventory partition planning and redemption"). UID partitioning retains the
existing `LiveSupersedes` ordering limitation described below.
`CoverageDomain::covers` tests containment
(`self_from <= other_from && self_to >= other_to`).

UID partition keys include the epoch as `uid:{uid_validity}:{from}:{to}`.
Legacy keys without an epoch cannot resume a current UID window and re-walk
once. This is re-work rather than loss: a missing matching checkpoint starts
the chunk over. The planner carries the advertised UIDVALIDITY into each UID
partition, and coverage conversion copies it without a sentinel argument.
Shared `TimeWindow`, `UidWindow` and `PageWindow` constructors enforce ordered,
half-open endpoints. The ledger codec preserves its existing endpoint bytes
and rejects reversed or out-of-range decoded windows instead of panicking.

The deferred-inventory set captured at attach is a structural exclusion:
the first registry incarnation of each such scope belongs to
`InventoryFusion` and is never walked again by backfill, regardless of
which worker wins the subscriber wake. Newly-created scopes and later
delete + re-establish incarnations are discovered by subsequent scans
and receive their own pass.

That exclusion is in memory and lasts one attachment. Across attachments the
fused scope is kept from a second walk by the ordinary durable completion
marker, written by the ack writer rather than the orchestrator: a fresh
(not resumed) fusion walk whose terminal `Done` reports `Complete` coverage
of `CoverageDomain::full(scope)` with `PartitionEnd::Exhausted` authorizes
completion on its establishment window
(`PendingCoverage::authorize_establishment_completion`, under the backfill
lane generation the walk read), and the change-row write that confirms that
window is followed by a `complete:v2` write (`Writer::record_fused_completion`).
Without it the next attach finds the cursor, answers `Ready`, and inventories
every Graph scope and IMAP folder again, re-announcing each id.
The marker is withheld under the same conditions as the orchestrator's (open
debt, an outstanding backfill loss, an owed or in-flight backfill retirement
or purge) and is a second store write after the cursor's: a failure between
the two leaves only the old re-walk, and a change-only restart between them
leaves a marker without a cursor, which is the lifetime an orchestrator
marker already has across restarts. A resumed walk, a degraded or
non-exhaustive one, or a window disturbed or reopened before its terminal row
lands authorizes nothing, and the scope is walked on the next attach. For
Graph calendars the clean fusion `Done` claims `Full` over the installed
view, so that view satisfies cold-start backfill.

An empty fixed backfill plan falls back to one `InventoryPartition::Full`
request. Zero UID and item-count hints cannot establish durable completion
without asking the provider: an enterprise Outlook user expects an apparently
empty folder to be checked even when its planning hint is stale. The normal
partition outcome and failure rules decide whether that pass can complete.

Completion markers now use the `complete:v2` partition key. The old `complete`
key with `items_done` zero or one could come from an empty fixed plan without
inventory. It no longer suppresses inventory, for fixed and open-page plans
alike. Larger legacy markers still prove a nonempty walk and remain valid.
Ambiguous scopes re-walk once and earn the new marker through consumer
acknowledgement. This conservative replay makes missing history visible, as an
enterprise mail user expects; it requires no checkpoint-store schema change.
The new key sorts after the old key when progress is equal, including a
genuinely empty scope. Both keys remain completion sentinels for acknowledgement
safety checks; only the resume decision rejects ambiguous legacy markers.

The rescan retires an incarnation only on a durable conclusion: the plan
ran to completion, or the checkpoint store already carries its
completion marker. A partition failure or a checkpoint-store read
failure leaves the scope `Retrying`, so those incarnations
stay eligible and return on an exponential delay (5s doubling to a 5min
ceiling) rather than being filtered out for the rest of the attachment -
otherwise one transient request would cost that scope its whole backfill
until the next attach. `CursorRegistry::all_scope_incarnations`
enumerates live cursors and annotates each with its incarnation, so the
rescan can never plan a walk for a scope the registry has dropped.

Open-ended `PageCount` (`total: None`) drives `BackfillPlan::OpenPages`:
the orchestrator walks `Page { from, to }` windows of width `chunk`,
advancing `from = to` each pass, and terminates only when a partition's
completion DECLARES `PartitionEnd::Exhausted` (represented by
`BackfillPartitionOutcome::verdict` as `PartitionVerdict::Exhausted`). The entry
count is never read as that declaration: a server whose query cap sits below `chunk` returns a short
page with more behind it, and a window whose ids all vanished before
hydration is empty with more behind it. A partition stream that ends
without any completion declared nothing, so the walk ends there without
completing the scope - neither asking for windows forever nor writing a
sentinel over ground nothing proved. The same holds for every plan, not only
`OpenPages`: `run_partition` reports a silently ended stream as
`PartitionVerdict::EndedUnannounced`, so a fixed plan (Full, time windows,
UID ranges) no longer writes its completion sentinel over it, and the scope stays eligible for retry. Both
inventory front ends surface the silent end as a typed `SyncEvent::Warning`
of kind `WarningKind::InventoryEndedUnannounced`
(`inventory_walk::unannounced_end_warning`); the fusion walk establishes no
cursor. A silent end is a producer breaking the `InventoryEvent` contract,
and the user sees a scope that never finishes, so the reason travels on the
change stream rather than in a log (ruled 2026-10-04). Producers that emit `SyncEvent`
streams get the declaration from `lift_complete_walk`, the one place that
still infers it (see `reference/types.md`).

Resume: the `BackfillRegistry` (`BackfillState`)
is an engine-wide read-only projection of each account's `BackfillScan`.
The scan owns one record per `(CursorScope, ScopeIncarnation)`, with exclusive
fresh, running, parked, failed and settled phases. Retry history and loss
evidence survive holds and parked partitions in that record. One retain removes
all departed incarnations, including settled ones. Fusion's first-sighting scope
history remains attachment-wide so re-establishment cannot skip inventory again.
`SyncEngine::backfill_registry` still exposes the registry handle;
`snapshot(account, scope)` resolves the current live incarnation and
`snapshot_incarnation(account, scope, incarnation)` refuses a departed identity.
A newly established incarnation reads Pending before the next scan. Settled
status projects Completed only while its original loss watermark still agrees.
This gives an enterprise mail user current progress rather than stale completion
from a deleted folder. Consumers cannot write a second completion verdict.
Account projections are removed on detach, so identically-shaped scopes from
different accounts and later attachments cannot share completion. The sole durable record is
the consumer-acked `BackfillCheckpoint` in the `CheckpointStore`. On
completion the orchestrator broadcasts a durable completion marker - a
synthetic empty `Batch` whose `BackfillCheckpoint` sits on the
`completion_partition` sentinel key (`partitioner::completion_partition`,
distinct from every `page:F:T` / `uid:E:F:T` / `time:F:T` key). It rides
the same consumer-ack path as the page batches (`emit_backfill_complete`
-> broadcast -> consumer persist+ack -> ack writer `apply_transition`), and
because it is ordered behind every page it only lands durably after the
consumer has persisted all of them - a crash before completion re-walks
rather than recording a false "done". Its `items_estimated` records the
observed total and its `items_done` reports that same count, including zero for
an empty inventory. Under `backfill_checkpoint_is_later` completion wins resume
selection by key kind, independently of older partitions' counts, so a shrinking
folder or an empty final probe cannot make a completed walk repeat on every attach.

This skip-on-complete signal is uniform across plan kinds; the difference
is whether positional resume is also possible:

- **`OpenPages`** (no current producer; see `PageCount` above): the
  orchestrator runs the persisted
  checkpoint through the pure `open_pages_resume` decision - completion
  sentinel -> **skip entirely**; a `page:F:T` row whose batch closed its
  window -> resume the walk at `T`; a `page:F:T` row of a batch that did not
  close its window -> resume at `F`; a `page:F:T` row with no window mark ->
  start fresh at 0; no checkpoint or an unrecognised partition kind -> start
  fresh at 0. A provider may answer one window in several batches, all minted
  under the window's key (the key is the publication lane), so whether a
  batch closed its window rides the row's `progress_marker`
  (`partitioner::WindowMark`): only the batch published at the partition's
  barrier-free completion is `Closed`. A row with no mark was written when any
  batch resumed past its window, so its position may already sit past a hole;
  the one-time re-walk is what an enterprise user would choose over mail that
  never appears. `BackfillCheckpointWriter` callers can write any mark, as
  they can write the completion sentinel: there the mark is caller-asserted.
  A SHORT page (`items_done < T - F`) is
  deliberately not read as exhaustion: a partition may emit fewer entries
  than its window width while the scope still has results (ids deleted
  between the listing call and the hydration call, id-less objects
  dropped), so
  only the completion marker proves exhaustion. Resuming at `T` after a
  final page whose marker had not yet landed costs one probe window,
  whose declared `Exhausted` then lands the marker.
- **`Fixed`** (`Full` / `TimeWindowed` / `UidRange`): the partition list is
  a known finite set with no positional "resume from here", so the signal
  is binary - the completion marker is present (`backfill_complete_recorded`
  -> **skip the whole plan**, no inventory call) or it is not (walk every
  partition). A crash mid-plan leaves no marker and re-walks all partitions
  on re-attach; re-emitting consumer-acked pages is idempotent, so nothing
  is lost. Positional mid-plan resume is a possible future refinement.

Resume never skips a window the consumer has not durably persisted:
`get_backfill` returns a consumer-acked checkpoint, the consumer persists
pages in order before acknowledging (so an acknowledged row in a later window
implies the earlier windows are persisted, across their different publication
keys), a row moves past its window only when its batch closed it, and the ack
writer writes no row for a walk that has recorded a lost page since it began
(see "Only a walk's completion proves" below). A read error falls back to a
full walk.

Both decisions land in `BackfillPlan::resume`, which returns a
`ScopeResume` of either `Skip` or `Walk(ScopeWalkDriver)`. That is the
only place the two plan shapes differ: the orchestrator's walk loop
below it is written once, so barrier handling, completion-marker
withholding and the scan state projected by `BackfillRegistry` cannot drift
apart between them. A read failure routes through `walk_from_scratch`, which
is defined as the no-checkpoint answer rather than a second code path.

Pause and checkpoint waiters observe backfill boundaries through the
ack writer, which announces the committed checkpoint under the lane
retirement registry lock before releasing its publication boundary.

### Backfill flow control

Live changes, inventory and repair share the numbered data budget
(`MultiplexerConfig::changes_capacity`, default 256). Advisory traffic has
its own bounded allowance and uses immediate admission, except a termination,
which grows the allowance by one when it is spent so that a consumer draining
its queue always learns the scope stopped. Backfill also checks
`BackfillConfig::lane_capacity` (default 64) before registering a page, limiting
the share of queue capacity a cold start occupies. Producers waiting for
numbered capacity give back scheduler admission. Repair reserves capacity
before entering the writer turn, so it can still handle control and persistence
requests while delivery is full.

`ChangeDelivery` privately owns the raw broadcast sender. Slot, recovery,
multiplexer and backfill wiring carry no parallel sender. `with_ring_capacity`
and `with_capacities` build the channel inside the gate, so no raw sender
exists outside it; a caller that needs the ring kept open holds an `observe`
receiver. Attach passes `changes_capacity` to both capacities and keeps its
sentinel from `observe`. A numbered receiver comes from `subscribe(control)`,
which takes the control's publication ledger and retains it. When a departure
retires publications, the ledger wakes every `pause` or `checkpoint_now` waiter
over it. Each control rechecks its own generation and activity and reports
its own durable checkpoint snapshot. The receiver has no control handle, so
it lets control watches close when their last owner goes away. Status
publishers use `publish_warning`, `publish_terminated` or `publish_unacked`; the last refuses data events, including checkpoint-free pages. Observers subscribe through `observe`.

`PagePublisher` supplies each inventory walk with required delivery, control,
writer and shutdown services. It obtains coverage from the control's own ledger,
so retirement, boundary tracking and delivery stamping share that owner.
`publish_page` conditionally registers under the original walk fence, sends and
stamps backfill pages, and retires unreachable claims synchronously. A backfill
page that reaches no numbered reader advances the undelivered watermark.
`publish_inventory` owns the common entry and removal projection, preserves
page metadata, and checks the original walk fence before forwarding a
checkpoint-free page, including a barrier page. Checkpoint-bearing pages use
conditional registration instead. This is a point-in-time comparison for a
checkpoint-free page; it mints no durable evidence. Repair publishes ids only
(`inventory_walk::created`) and retains its separate obligation-discharge publication: it has no
page walk or progress checkpoint to judge.
`publish_marker` applies the same delivery and retirement rule to completion;
an unreachable marker returns `Withheld`, never `Published`. A user must get a
retry rather than a completed folder whose inventory reached nobody.

A runner's optional bound controls capacity and scheduler admission only. Fence
registration, removal validation, debt routing and poll cancellation do not
change when it is omitted. Fusion has no optional safety services or broadcast
mode. Tests can serve the required writer channel with an in-process double and
feed a stub Account; they exercise the same publication path as production.

An observer counts for nothing, and each of the three places that used to read
a raw receiver count now asks the gate instead. The subscriber gate
(`wait_for_real_subscriber`) asks `ChangeDelivery::has_numbered_subscriber`,
so an observer that arrives first no longer opens it and takes delivery of
pages the acknowledger - joining with an empty queue - can never see; that was
the failure shape before the bound existed, when a walk ran into the observer
and settled, and it is why the acknowledger once had to subscribe first, which
it no longer must. A publication that expects an acknowledgement is sent
through `ChangeDelivery::publish_backfill` or the crate's fenced send
(`PagePublisher` pages, markers, a live drive with a control) or the repair
send, all of which answer "did a NUMBERED
receiver take delivery" from the live set under the gate's own lock - a page
that reached only observers reached nobody, and is retired at once rather than
staying registered for an acknowledgement that can never come. And an observer
carries no control handle, so its lag is reported to it alone
(`ChangeStreamLagged`, "observer stream lagged") without abandoning any
registration; abandoning on an observer's lag voided every in-flight walk on
the account because a UI reader was slow. Its reads free no capacity
(`note_receipt` is keyed on the numbering, pinned by
`an_unnumbered_receivers_read_frees_no_capacity`), and it may be held unpolled
for ever at no cost. An observer cannot acknowledge: every copy written to the
ring has its `AckToken` stripped (`SubscriberState::broadcast`, the one ring
write), keeping its checkpoint as inert progress. A token there would let an
observer that lost an announcement lead to overflow resolve a retired,
unreached publication through the writer's receipt fallback and persist the
checkpoint (ruling 2026-12-07; only numbered delivery hands out receipts).
Pinned by `only_the_numbered_copy_of_a_fenced_send_carries_a_token` and
`an_unreachable_page_is_retired_and_records_the_walk_loss`. Nor can it answer
a Topology marker: the ring gets each marker as the demand-free provenance
snapshot of the same issuance, which yields no `TopologyToken` (see "Topology
markers"). The two are separate methods
rather than a flag on one, because the roles differ and a flag would let a call
site flip one into the other. Pinned by
`an_observer_counts_for_neither_the_gate_nor_the_delivery` and
`an_observers_lag_abandons_nothing`.

**Every numbered receiver MUST be polled or dropped.** Every receiver
`account_changes_stream` hands out is numbered, so a consumer that opens a
second such receiver for a UI and stops polling it holds up to `lane_capacity`
pages unread for the life of the attachment and can also fill the shared data
queue. `BackfillBound` warns on
`bifrost.sync.backfill` when a park BEGINS, at most once per 30s per account,
naming the account, the charged scopes and the receiver sequences holding the
charge (`PendingCoverage::backfill_charge_holders`). A receiver that only
watches should be an observer, which carries no such obligation.

The backfill bound tracks unread registered pages. Settling a registration
removes its lane charge. The delivery queue still retains any unread copies
and holds their shared slot until the last eligible numbered reader dequeues
or departs. A fast acknowledger therefore cannot run past a slower numbered
receiver's queue capacity.

**The permit is the RECEIPT, not the acknowledgement.** A page charges the lane
from its publication until every eligible NUMBERED receiver has read it off the
stream (`ChangesReceiver::recv` / `try_recv` call
`PendingCoverage::mark_received` with the receiver's own sequence, which pulses
the capacity wake); the entry and each page it subsumed carry their own set of
reader sequences, and `backfill_in_flight` counts a page while any live receiver
numbered below its `delivered_at` is absent from that set. Eligibility is the
numbering, because a numbered receiver starts with an empty queue. A later
subscriber never held the page and can never re-charge it, and a departing
receiver stops charging what it was holding
(`PendingCoverage::receiver_departed`, which is also the departure sweep,
called under the delivery lock) so a slow reader that walks away does not park the producer for the life of the attachment. The
producer therefore follows the slowest eligible consumer's READS while the
registration survives, subject to the removal caveat above. The consumer may
acknowledge on any schedule it likes - including never, at the
usual cost of never advancing its durable cursor. Read and acknowledged free
different things: a read returns lane capacity, an acknowledgement retires the
registration, its boundary waiter and its coverage claim. Acknowledging a page
already read frees no further capacity, because the read already did.

Binding queue and lane capacity to the acknowledgement - a
promise about the CONSUMER's durability - deadlocked a consumer that batches
acknowledgements against the parked producer, since nothing broke the wait but
an acknowledgement the consumer was holding. What the receipt bound gives up is
that the lane no longer limits the consumer's unpersisted backlog, which is the
ordinary trade on any channel, and with it the bound on how many superseded
pages one partition's surviving entry retains (see `BoundaryEntry::subsumed`).
That retained history is unbounded PER PARTITION, and for the `Full` plan -
which is what JMAP Email uses - there is one partition per scope, so it is
unbounded over the whole scope's backfill: one `AckToken`, its
`PublicationReceipt` and its coverage claim per page the consumer read and did
not acknowledge. Each such claim is cumulative, but `CoverageClaim::absorb`
collapses every maximal run of adjacent `Complete` reports over an identical
domain and generation to one, so a clean walk over one partition domain holds one proof per
claim and the retained evidence grows linearly in pages. Degraded reports, and
proofs separated by any other report, are never merged, so a walk with debt or
with distinct clean domains still grows faster.
Marking is keyed on the numbering: a reader the delivery gate never handed out
is not the acknowledger, and letting its read free the producer would let a walk
run a whole ring ahead of whoever answers for the pages.

The completion guarantee is unchanged, and deliberately does not consult the
receipt: a receiver that departs holding pages it read but never acknowledged
still strands them, and the departure sweep still records the loss.

A bounded `mpsc` for backfill was rejected on the same
contract: it is single-consumer, so pages would reach one receiver and vanish
for the rest, while a bound on the producer leaves the stream byte-for-byte
unchanged.

**The capacity is the publication ledger itself.** An account's backfill
in-flight count is the sum over its live backfill `BoundaryEntry`s in
`PendingCoverage`, each charging one for itself and one per page it superseded,
counting only the pages some live numbered receiver could still be holding in
the ring. `engine/backfill_bound.rs` holds no
ledger: `BackfillBound` is the wait plus the
account's scheduler admission. A first design kept a permit map beside the
ledger, and two reviews found the same defect four times over, the two
structures disagreeing about what was in flight. There is no separate release
call site to forget: the only path that RECORDS a release is the receiver's read
(`ChangesReceiver::note_receipt`), and every other ledger mutation that removes
or lightens an entry frees capacity as a side effect of what it was already
doing, pulsing one `Notify`:

- a numbered receiver's READ adds its sequence to the page's reader set, on the
  entry or on the `SubsumedPage` that holds it, and is the ordinary way capacity
  comes back - the charge lifts once the set covers every eligible live receiver;
- an acknowledgement removes the entry, or strips the acknowledged id from its
  survivor's `subsumed` when the page has since been superseded. It frees
  nothing further for a page that was already read - but removing the ENTRY
  frees every unread page folded into it as well, and it does so for every
  receiver, which is the narrowing described in the contract above;
- with no eligible live receiver at all, `page_unread` falls back to "has
  anybody read it": a page broadcast to nobody stays charged until some other
  path retires it - which is what keeps a send that reached only the slot's
  sentinel receiver charged until the runner retires it - while a page whose
  only reader has since departed has left the ring for good and frees the
  producer rather than parking it for the life of the attachment;
- a store failure after a valid acknowledgement retires the entry the same way.
  The entry tracks delivery, not durability, and holding it would park cold
  start over a transient store error;
- a REFUSED acknowledgement retires nothing. `AckFailure::Rejected` (a token
  from another lane, an undecodable envelope) is evidence about the caller and
  `AckFailure::Store` is evidence about the write; only the second retires.
  "Valid" is checked before any store read that could fail: the scope, the
  change envelope, and that the receipt names exactly the acknowledged
  checkpoint of this account (`PendingCoverage::receipt_binds`). A store
  failure on the lineage read that precedes the claim lookup therefore
  retires the publication being acknowledged and never a sibling a
  mismatched receipt names, which is refused as `UnknownPublication`;
- a send that reached only the slot's sentinel receiver is retired by the
  runner, as it always was;
- a durable scope reset (`invalidate_scope`, on both of the writer's passes)
  removes the scope's entries, subsumed pages included, and also extracts that
  scope's share of the carry-forward slot, so debt rescued by a sweep reaches
  the reset instead of dying with the attachment;
- a `PENDING_BOUNDARY_CAP` eviction of a charged entry;
- a receiver departure, which both recomputes the departing sequence's charge
  and sweeps what no remaining receiver can reach - below;
- `detach` cancels the slot token and pulses the wake, so a parked producer
  leaves at once rather than being awaited to `detach_timeout` and aborted.

A stale acknowledgement settles nothing: settlement is by publication identity
against the live entries, and there is no scope-wide branch to replay against.

**Supersession is the one place the literal rule is corrected.** Supersession
removes the older entry on purpose, so that a consumer can persist N batches
of one partition and acknowledge only the last, for any N below the bound.
Under the bare rule one partition could publish
without limit while holding one record. The survivor therefore inherits the
charge of what it displaced (`BoundaryEntry::subsumed`, each page with its own
delivery stamp), and acknowledging a superseded id settles exactly that page.
Only the backfill stream inherits: `PublicationStream::Change` never consults
the bound, and
inheriting there would let a subscriber that drains without acknowledging grow
one entry's history without limit.

**A parked producer holds no scheduler admission.** With a minimal budget the
account has one sync permit, and a backfill parked while holding it starved
polling and push reconciliation. `wait_for_capacity_holding_admission` keeps
the permit on the non-blocking fast path, releases it for a real park and
re-takes it on the wake. A refused re-admission is `WaitFailed::Refused`, which
the runner turns into a failed partition on the rescan ramp; it is never read
as `WaitFailed::ShuttingDown`, which would retire the whole orchestrator. The
completion marker takes no admission at all (`wait_for_capacity`): it does no
wire work and is emitted after the partition pass has handed its permit back.
`BackfillAdmission` owns the partition's budget permit by value. The runner
moves that owner through each capacity wait, which returns the retained or
reacquired permit. Dropping an unpolled or parked partition future releases
its admission without a separate release call. The cloneable bound stores no
permit, so keeping it alive cannot hold or release another pass's budget.
Capacity wakeup resumes the same already-open
stream with its original activity, account and publication fence; it does not
start a new drive or load a replacement account. Its low-level refused
re-admission remains a partition failure, distinct from drive-start refusal.

**Which receivers can still acknowledge a page is tracked per receiver.** A
new numbered receiver starts with an empty queue, so it can receive only
batches published after it subscribes. A receiver holding
unacknowledged pages that departs while a replacement is already subscribed
leaves pages nobody can answer for, and a subscriber count never sees it. So
`ChangeDelivery` numbers every receiver it hands out, stamps each backfill
publication with the numbering at send time (`delivered_at`), and on a
receiver's drop retires every entry, and every subsumed page, whose stamp is at
or beyond the lowest live number (`PendingCoverage::receiver_departed`, which
removes the departing number and sweeps against the ledger's own live set in
one ledger transition). The retirement
carries the pages' debt forward in the same ledger transition that removes
the entries, and announces a
`ChangeStreamLagged` warning on the stream. The warning reports the retired
batches and the retained debt. Pause and checkpoint requests can still
complete and may return a checkpoint that predates those batches.
A page registered but not yet sent
is never swept, since a receiver subscribing in that window really does receive
it. One mutex orders a send with its stamp, a subscribe with its number, and a
receiver's destruction with its unregister and sweep; the lock order is
delivery then coverage, never the reverse. Live-lane publications are never
stamped or swept, but one that expects an acknowledgement still goes through
the gate (the fenced send), which takes the same lock only to answer
whether a numbered receiver was live at the send; only events nobody
acknowledges - warnings, terminations, barrier pages - use `publish_unacked`.
The receiver holds a weak handle to the gate, so it can drain buffered events
and reach `Closed` after the last gate owner drops. With the gate gone, sends
and subscriptions have ended, and the receiver unregisters and sweeps under
the retained ledger's lock alone. A standalone consumer that drops its reader
still leaves unreachable pages recorded for retry. The acknowledgeability
question cannot be answered by the ledger alone, because `claim_checkpoint`
falls back to the publication receipt by design so acknowledgements can replay
after a writer restart.

**A producer registers under the fence its walk began with.** A parked page
has no publication id yet, so acknowledgement fences alone cannot revoke it.
The orchestrator snapshots `PendingCoverage::scope_fence` at walk entry and
passes it through every partition into `run_partition`; the runner never
adopts a newer fence. After waiting for capacity, pages use conditional
registration under the coverage lock. A refusal preserves the claim's debt
through the writer and returns `Error::Superseded`, failing the partition and
withholding completion. The partition admission check and the marker's two
early comparisons avoid starting work or parking capacity for a dead walk;
the marker still registers conditionally to close the comparison-to-mint gap.

Scope resets, provider deletion and account resets all move this fence.
The backfill-lane discard fences `fenced_backfill`, which `scope_fence` does not
read, so a walk that lost pages is still re-walked rather than aborted.
`MarkerOutcome` names
`Published`, `Withheld` and `ShuttingDown`, so a withheld marker records an
attempt and the orchestrator carries on with the next scope. The orchestrator
also re-checks the subscriber gate before every scope, not once at start, and
re-checks that the incarnation it is about to walk is still live.

Pinned by `tests/backfill_lane_flow_control.rs` (the stall at the bound on pages
held UNREAD, the release a single read buys and the further release an
acknowledgement of that same page does NOT buy, live
changes on a one-permit budget, no loss or duplication through an eight-slot queue, a
completed walk not stranding admission, the eager-acker bound-of-one walk,
detach while parked, the receiver replaced while parked, the retained receiver
seeing `Closed`, and the live driver's refusal of a backfill checkpoint), the
gate's unit tests in `engine/backfill_bound.rs`, `tests/backfill_scope_fence.rs`
(the
between-partitions reset, staged through an account pause - `run_partition`
holds the control's activity guard for a whole pass, so a `pause()` that returns
has proved the producer is parked at the top of the NEXT partition with no page
in hand - and triggered by a provider folder deletion, whose purge of the
scope's durable rows makes any later row or page proof that a walk kept running),
the ledger tests in
`cursor/coverage.rs`, the receiver-ordering and receipt tests in
`multiplexer::tests` (multi-threaded: a numbered receiver's read frees capacity
with no acknowledgement while its registration survives, a superseded page's
receipt reaches it inside its survivor, an unnumbered reader's read frees
nothing, an observer counts for neither the gate nor the delivery decision and
its lag abandons nothing), and the reset and ack-failure tests in
`engine/tests.rs`.
Everything in the integration file runs current-thread under `start_paused`
with no wall-clock sleeps; none of it is a race test. Each ablation named in
those tests' doc comments was applied, observed to fail the test, and restored,
with one deliberate exception: the single-lock ordering in `ChangeDelivery` is
structural and cannot be staged, since any hook between a send and its stamp
would deadlock on the same lock rather than race.

### Completion integrity across consumer replacement

The receiver sweep above made a pre-existing defect visible, and the engine
now guarantees against it: a consumer replaced mid-walk must not leave a
durable completion marker, or a durable resume position, over pages nobody
received. A receiver that departs holding unacknowledged pages strands them -
read or unread alike, since the sweep does not consult the receipt bit: freeing
lane capacity and answering for a page are different questions -
because its replacement joined with an empty queue. Left alone, the walk
completes, the replacement acknowledges the completion marker in good faith,
and every later attach answers `Skip` with the stranded pages never offered
again. The engine re-walks to ensure those objects are offered again.

**The guarantee ends where the attachment does.** A page delivered but
unacknowledged at `detach` is the consumer's to have persisted or to forfeit,
exactly as at a crash. The departure sweep goes inert the moment `detach`
begins (`ChangeDelivery::begin_teardown`, which sets the ledger's flag under
the delivery lock so a sweep already admitted finishes recording its loss and
its discard request first), so a receiver dropped anywhere in
the teardown window - during the discard drain, after it, or after `detach`
returns - records no loss and requests no discard. This also holds when the
receiver outlives the gate and unregisters directly through the ledger.
Only the sweep goes inert: the same departure still disturbs every open
establishment window, because a replacement acknowledging past a fusion
prefix only the departed receiver held must stay refused. What the departing
consumer itself acknowledged before it dropped the receiver is not refused for
that: the window is judged when an acknowledgement is submitted (see the
establishment window rules), so the position lands if the writer still settles
the request.
The ORDERING that puts the flag there - `begin_teardown` above the boundary
`Stop`, the shutdown cancel and the worker awaits, with no await between the
slot removal and it - is pinned separately from the flag's effect, by
`tests/backfill_lane_flow_control.rs::a_departure_inside_a_live_detach_records_no_loss`.
The unit test beside the sweep calls `begin_teardown` directly, so deleting the
production call or moving it below the worker shutdown leaves it green; the
integration test drives the real `detach`, holds it inside its worker await with
a parked deferred-inventory walk, and drops a receiver holding an
unacknowledged page into that window. Both ablations were run and both fail it.

One mechanical note that cost a round: parking a CHANGES stream does not hold
`detach` at all. The multiplexer spawns its per-scope poll tasks itself, holds
no handles to them and stops them through their per-scope tokens; the workers `detach` joins are the ones `attach` stored, so the
straggler has to be one of those - the deferred-inventory worker, the backfill
orchestrator, the multiplexer task itself. A test that stages a window must
assert it is really in one (`JoinHandle::is_finished`), because a detach that
has already returned passes every such test. Its positive control is
`a_loss_with_no_walk_running_is_settled_by_detach`, the identical setup with the
drop one step earlier, which does destroy the completion marker.

Ruled 2026-09-06, close by contract: the alternative was a durable "scope lost
pages" row, a new `CheckpointStore` method every downstream store implements,
bought for a consumer already outside the persist-then-acknowledge contract.
The drain of discard requests recorded BEFORE teardown still runs, with both
its writer awaits clamped to the writer phase's own fresh `detach_timeout`
deadline, so a store that hangs in `retire_lane` or `put_ledger`
cannot hang `detach`. A `pause` or `checkpoint_now` waiter parked on a
registration that detach has made unacknowledgeable (the public ack sender
goes at the top of `detach`) ends with an error when the boundary reads
`Stop`: the consumer's own control clone keeps the checkpoint watch open, so
the boundary is the only channel that can carry the verdict, and the
departure sweep that used to wake such a waiter by accident is inert.

**Every page that reaches nobody is recorded, per scope.** `PendingCoverage`
keeps a monotonic undelivered counter keyed by scope
(`undelivered_watermark`, bumped by `note_undelivered_publication`). Two paths feed it: a send reaching no numbered receiver and the departure
sweep (`receiver_departed`, attributing each retired entry through its own
lane). The sweep judges one
page at a time and count only pages that were actually sent, since a survivor
can be unsent while the pages folded into it were delivered, and an unsent
page is about to reach whoever subscribes next. Keyed by scope rather than
counted per account because the reading is a verdict on one walk; a shared
counter would re-walk scope Y for scope X's losses for as long as X kept
losing pages. Every writer records while holding the primary ledger lock, so
reset fences and loss attribution share one ordering; the counter keeps its
own mutex only so readers of the watermark need no primary ledger lock.

**A walk is judged whole by comparing two readings.** `BackfillScan::begin_walk`
takes the scope's reading as each walk starts, not when the batch was
selected, since one rescan hands out several scopes walked in turn, and the
scan owns it. The orchestrator compares after the walk; `emit_backfill_complete`
compares again after its capacity wait, because a departing receiver's sweep
both records the walk's last page undelivered and frees the capacity the
marker is parked on; and the orchestrator re-reads once more after the
emission, because the marker is itself a publication that can reach nobody. A
walk that is not whole records an attempt instead of settling, the registry is
marked from the same answer, and `MarkerOutcome::Withheld` keeps the
orchestrator running on the next scope.

**The marker carries its walk's reading to acknowledgement time.** With spare
capacity the marker reaches every receiver at once, so the loss can land after
it was published: A holds a page, B subscribes behind it, both receive the
marker, A departs, B acknowledges. The debt check cannot see this, because a
clean page that was never persisted owes nothing. So `register_walk_marker`
stamps the walk's reading into the publication RECEIPT, not the boundary entry,
which a store failure or a supersession removes while the acknowledgement is
still valid, and the writer's `completion_refusal` compares it against the
scope's current reading. `WalkNotWhole` is evaluated before `OpenDebt`, since
only the first is about the walk and its repair must not be masked. An
acknowledgement without a publication cannot be expressed: the writer's
`AckRequest` carries a required `AckToken`, and the only doors (`SyncEngine::ack`
and `WriterHandle::ack`) take the token itself. A tokenless acknowledgement would
skip the reading, every reset fence and the claim lookup at once, landing a
change cursor or a backfill resume position past an account reset, so the type
rules it out rather than a runtime refusal guarding a state no producer creates.

A publication minted by a PRIOR attachment is recognised by its receipt's
issuer (`minted_here`): a random identity drawn per `PendingCoverage`, which
token equality and hashing also include. The id's instance segment cannot do
this job. It counts ledgers from zero in each process, so a receipt the
consumer saved before a process restart can carry the new process's segment
and even a live publication's exact number. Such a receipt never writes a
position, of either lane, and answers
`AckOutcome::Withheld(CompletionRefusal::Unvouchable)` with no row touched. A
backfill receipt is withheld BEFORE the claim lookup and imports nothing. A
change receipt is withheld right AFTER it: its debt reaches the live ledger and
is persisted (its proof does not, staying in the dropped candidate), because a
receipt can be the only surviving record of a repair obligation. That holds
behind a reset or discard fence too: the lookup answers `Unknown` there, and
the writer reads the receipt's debt itself (`receipt_debt`). The fence refuses
a pre-reset POSITION; this attachment's own pending debt crosses the same
reset, so a departed attachment's debt crosses it as well. Import is a
rediscovery (its sightings join the entry, reopening it), because no
order relates a prior attachment's receipt to this ledger and refusing a
replay can drop a gap the receipt alone records; the accepted costs are a
redundant repair per replay, and a delayed receipt's expired token spending
the lineage budget into an operator-visible block. A repair result cannot
discharge what an import rebound, because results bind to an entry revision
(see "Repair and lineage budgets"). When a prior attachment's change receipt
imports debt that blocks completion, the writer reopens the live backfill scan
and records a backfill purge with the imported debt. This invalidates stored
completion and resume positions even if the process exits before the rescan.
It also applies to saved change receipts adopted at attach and to markers
written by inventory fusion. Enterprise users expect missing mail to arrive
even after a folder previously finished syncing. The position is withheld on
ordinary acknowledgement because nothing orders it
against what this attachment made durable since: a change cursor written back
over a later one rewinds the scope, and a snapshot-diff provider (CardDAV,
CalDAV without a sync token, the IMAP known-UID diff) then diffs the server
against the older snapshot, so an object the consumer committed in between and
the server deleted since is in neither and its deletion is never reported. The
stored row cannot order them either, since a snapshot cursor can return to the
exact bytes of an earlier one. A backfill row is the position the next walk
begins at, so replaying one a discard removed would resume past a hole; a
marker would land a completion no ledger can vouch for, and discarding on one
would delete a completion an earlier attachment earned. What a late
acknowledgement loses is the newer position: the fresh attachment re-reads
from the older row it holds. That is user-visible in one window. On a
snapshot-diff provider an object the consumer committed after that row's
snapshot and the server deleted before the next diff is in neither snapshot,
so its deletion is never reported - the window a crash before the ack also
leaves. A rewound cursor would open the same window over every position this
attachment made durable since. The consumer closes that window by handing the
token to the next attach instead (`SyncEngine::attach_resuming`, see "Saved
acknowledgements at attach"), where nothing rests on the stored row yet and
row ancestry orders the receipt against it. `Unvouchable` also covers the
no-publication case above. The consumer's acknowledgement succeeds, and only
the durable row is refused.

The same issuer test bounds the ledger's own watermarks. `claim_checkpoint`
answers from `persisted` and `folded` only for ids THIS ledger minted: both hold
this instance's ids and both compare by raw id, so a foreign id from an earlier
instance sits under them and a replay was reported `AlreadyPersisted` the moment
this attachment had persisted anything on that lane - a durable boundary
announced for a write nobody made. A foreign id goes to the receipt fallback,
which yields the debt the writer imports before withholding the position; no
foreign receipt is ever settled into `persisted`, since a later ledger's id
outranks every local one by number and would answer a local retry whose write
failed `AlreadyPersisted`. Number comparisons elsewhere follow the same rule. A
raised backfill fence refuses every foreign receipt, as the scope and account
fences do; the writer answers such a fenced foreign receipt `Withheld(
Unvouchable)` too, importing nothing. Importing change debt also raises this
attachment's walk-generation allocator past the imported generation, or no walk
of this attachment could discharge it. A bounded backfill discard takes its
ceiling as an `OwnPublication`, constructible only from an id this ledger
minted.

**A walk that lost pages forfeits its resume position, durably.** Withholding
the marker is not enough for `BackfillPlan::OpenPages`, whose resume starts
after the furthest acknowledged window, which sits past the hole. So
`BackfillScan` marks the incarnation `lost_pages` and its next walk takes
`walk_from_scratch`; and because that note dies with the attachment while the
rows do not, the scope's backfill rows are also dropped
(`WriterRequest::DiscardBackfillProgress`, rows only: no cursor, no ledger).
Detach carries a copy of each outstanding loss request, with its
recording-time scope fence and coverage instance segment, through asynchronous
writer queue admission, and leaves the request in the map. The scope fence
includes account-wide resets. Before changing completion state, retiring
publications or deleting rows, the writer drops requests superseded by a reset
or issued by another attachment, and drops a detach copy whose request the map
no longer holds (settled by an earlier discard, or taken by a reset). Copying
never refreshes the stamp: a reset between loss recording and the copy's turn
must also protect the replacement walk.
Every orchestrator discard uses this same stamped request and writer check:
loss noticed when resuming a parked walk, cleanup before a from-scratch retry,
and loss detected at walk completion. At new walk entry the fence is read
before revalidating the registry incarnation, closing the gap where an old scan
entry could borrow a replacement's fence. The stamp carries the original walk's
saved scope fence, including for a decision made after reset, plus the coverage
instance segment. Queue admission never adopts a replacement fence. The private
writer protocol requires a stamp, so no producer can opt out of the check.
There is one settlement rule, implemented once in the writer's `discard_backfill`:
a request is settled only when a CURRENT request's unbounded delete succeeds.
The orchestrator never settles. A reset moves the fence, turning every earlier
request stale, and removes the scope's request in its own writer turn: a
restart, disable or account clear takes it and owes a backfill purge mark in
its place, and a scope deletion, which owes its own backfill purge, settles it
under the lock that raises the fence. A stale success reply therefore cannot
remove a replacement walk's newly recorded loss request.
A current request still deletes resume rows; a sibling scope reset leaves it
current. The lifecycle reservation keeps the old writer's drain, or its abort
and observed exit, ahead of a same-account attach, and the instance check independently rejects foreign
requests. A user refreshing or reattaching a mailbox expects its newly earned
progress to survive an earlier walk's delayed loss cleanup.

Other progress deletion producers have their own ownership boundaries. The
marker acknowledgement path validates the receipt against reset and attachment
fences before its publication-ceilinged discard; a newer minted backfill page
suppresses row deletion even if already acknowledged. Reattach rollback deletes
only cursor rows still provisional for that exact attempt: acknowledgement,
live establishment, resume adoption and committed resets release or transfer
ownership. Scoped restart, disable, establish-if-absent, schema recovery and
post-cutover vanished-scope cleanup hold the reopen lock through writer replies
and replacement establishment; attach-time schema clear runs before slot
installation. These intentional topology transactions cannot queue a stale
cleanup behind a concurrent replacement transaction.

`engine/tests.rs` pins orchestrator queue admission across both scope and account
resets, decisions noticed after reset, replacement acknowledgements and retained
replacement loss requests. `engine/reattach_tests.rs` pins provider deletion's
retirement behind the topology lock. These tests use explicit future polling and
in-process writers, without timing assumptions.

The discard FENCES the attempt that wrote the rows, the way a reset does and
twice around its store awaits, or a late acknowledgement from a consumer still
holding one of that walk's pages rebuilds the row. It fences the backfill lane
only (`invalidate_scope_backfill`, a second per-scope fence map), because
fencing the whole scope refused live-lane acknowledgements the replacement
had genuinely received. The ack-time discard is ceilinged at the refused
marker's id, the newest id its attempt minted, so a delayed acknowledgement of
an old walk's marker cannot retire a retry that is already publishing.

A ceilinged discard compares the receipt's lane generation at the store.
A mismatch leaves replacement rows, permits and completion evidence intact.
Within the same generation, the ceiling protects the resume position earned
by a later walk. A ceilinged discard performs the fence and skips the
retirement once the scope has minted a backfill publication above the ceiling
(`PendingCoverage::backfill_minted_after`, answered from a per-scope
highest-minted record rather than from the live entries, because a later
attempt's publications are gone the moment they are acknowledged). The request
it cannot answer stays outstanding, exactly as before, and the later attempt's
own repair - the rescan's reopen and its unbounded pre-retry discard - is what
removes rows if any need removing.

A later walk that has READ the rows but minted nothing is invisible to that
check, so the delete can land under it. That is safe because resume validity is
decided at the walk, not here: `BackfillScan::begin_walk` reads the scope's
watermark, then asks `PendingCoverage::backfill_loss_outstanding` (under the
primary ledger lock, so a loss the baseline counts cannot hide its request) and
restarts from scratch while a current request is unsettled, whichever
incarnation's walk lost the page. A loss recorded after the baseline poisons the
walk through the watermark: no row, no proof, a withheld marker and a fresh
retry. Either way the delete costs re-work, never a resume past the hole. A
consumer backfill permit is held to the same rule at issue and at `persist`
(see "Lifecycle"). A request a reset outdated does not count, because a reset does not leave one
behind: a restart or disable, which keeps the backfill rows, takes the scope's
request right after each of its fence raises and turns it into a durable
backfill purge mark (`carry_backfill_loss` in the writer's reset), revoking the
scope's consumer permits; every read, persist and acknowledgement of the lane
settles that mark first, so the rows past the hole and a `Fixed` plan's
completion marker are gone before anything resumes. A user whose folder
restarted after a page was lost expects the missing mail replayed. A request
taken in the reset's second pass whose mark cannot be written makes the reset
answer `Err`. Detach runs outside writer order, which is why it sends copies
rather than draining the map: a reset queued ahead of a copy still finds the
request and carries it, and the copy is refused when it arrives.

**The discard is requested when the loss is recorded, and settled only by a
delete that succeeded.** `note_undelivered` records the scope in a request
set, because every trigger that ran at walk end lived in the attachment that
saw the loss and the orchestrator returns on shutdown from inside its
partition loop. The writer settles only the walk's OWN scope at walk end or
before its retry because that delete is the whole repair asked for; `detach` sends
copies of what is left while the writer is still alive. A failed delete leaves the
request outstanding, and so does the writer's `WalkNotWhole` discard, which is
ceilinged at the refused marker and therefore not the whole repair; the
rescan's reopen and its pre-retry discard are what settle that one.

**The rescan reopens a settled incarnation whose reading moved.** The marker
is published and the incarnation settled in one step, and the loss that voids
both can land afterwards, so `BackfillScan::settled` records the walk's
baseline and `select` compares it on every rescan: a moved reading unsettles
the incarnation as `lost_pages`. A retry that restarts from scratch discards
BEFORE it walks, since a loss landing after the marker's acknowledgement
leaves a durable marker that nothing else removes. The writer says whether it
deleted (`DiscardReply`). A stale reply (a reset replaced the walk the
request was stamped for, so every page it published would be fenced) abandons
the attempt without recording it, and the next rescan plans again under the
current fence. A delete that failed still lets the retry walk from scratch:
holding the walk until a delete succeeds would withhold the scope's inventory
for as long as the store keeps refusing, and an enterprise user expects the
mail delivered. The cost is that the request can stay outstanding after that
retry settles, with consumer permits answering `Superseded` until something
else settles it. `select` prunes the entire state record, including settled state, of any
incarnation the cursor registry no longer carries.

The comparison covers a FAILED attempt too, and the baseline survives the
failure for that purpose. `note_lost_pages` runs at a walk's end, so a departure
sweep landing after a transient partition failure is seen by nobody: the next
attempt resumes, takes the moved reading as its own baseline, judges itself
whole and earns a durable marker, while the discard request that loss raised
sits outstanding until `detach` acts on it and deletes the marker that second
walk legitimately earned - a full re-walk on the next attach, once per flaky
partition. Reopening it at the rescan makes the retry restart from scratch, and
that retry's pre-retry discard is what settles the request.

The engine reads the backfill lane when each walk starts, including a restart
from scratch. The backend returns the current generation even when the lane
is empty. A restart ignores the stored position and keeps the generation
from that same read. If the writer cannot read the lane, the scanner retries
before opening a provider stream: the walk needs durable authority to record
its pages and completion marker. A parked walk retains that authority when
it resumes. Its acknowledgements compare the captured generation in the
checkpoint transaction, so a retired walk cannot restore a position.

Two consumer-visible answers describe one durable outcome: an acknowledgement
that lands after the pre-retry discard is refused as an unknown publication,
one a moment earlier is answered `Ok` with the row withheld. In both cases
nothing became durable and the consumer's correct response is the same
re-read from its last durable checkpoint.

Pinned end to end in `tests/backfill_lane_flow_control.rs` by the mid-walk
replacement, the open-ended retry, the loss after the marker was published
and after it was durable, the incomplete positional walk across a detach, the
withheld marker not abandoning the account's other scopes, the runner's own
sentinel-only recording, the ack-time refusal reopening the incarnation and
the next attach, the loss with no walk running settled by detach, the detach
between a loss and the walk's end, the page acknowledgement replayed across a
detach, the walk-end drain deleting only its own scope's rows, and observer overflow during a walk that completes on its first pass. Pinned at the writer in `engine/tests.rs` by
the discard fence, its confinement to the backfill lane, the marker retried
after a store failure and after a loss, the marker replayed after reattach in
both directions, the failed and the ceilinged discard leaving the request
outstanding, the stale marker leaving the retry's pages alone and a later
attempt's rows alone, and open debt not masking the discard; at
the scan by the departed incarnation's residue, the loss after the checks and
the loss after a failed attempt; and at the ledger and gate by the watermark
tests, a prior attachment's replay not being answered from this ledger's
watermarks, and the abandonment's per-page recording. Each ablation named in those
tests' doc comments was applied, observed to fail the test, and restored.

`LiveSupersedes` is the ring-evicting `(VecDeque + HashSet)` set
`BackfillRunner::run_partition` filters each inventory page through,
via `filter_inventory_supersedes`. It filters removal ids as well as entries:
a newer live re-add supersedes a stale inventory tombstone, which otherwise
could erase the object after that re-add. When one id appears in both lanes of
the same page, both observations are suppressed. Default cap
`LIVE_SUPERSEDES_DEFAULT_CAP = 100_000`; overflow drops the oldest
insertion.

**Nothing populates it, and that is deliberate.** No production
path calls `add`, so the filter is a no-op and every inventory
entry and removal is forwarded. Cold-start can therefore re-emit an
entry for an object the live stream already announced, possibly older
than what the consumer holds. That is accepted: consumers must already
tolerate a repeated entry, because a crash mid-plan re-walks every
partition and re-emits consumer-acked pages, and an entry carries no
freshness claim in any case ("Inventory entries").

Populating it from `drive_changes_stream` looks obvious and is
wrong, for two independent reasons:

- **Publication is not receipt.** With no numbered reader a live batch
  can still reach the observer ring. Even if a numbered reader was present,
  it can depart before applying the batch, and its replacement starts with
  an empty queue. Recording on publication could suppress the inventory
  copy of an object the consumer never applied.
- **Selection and publication are separate operations.** The runner
  decides to keep an entry and broadcasts it later; the live feed
  records and broadcasts separately. These are distinct spawned
  tasks on a multi-threaded runtime, so they run genuinely in
  parallel - the absence of an await between the runner's `take` and
  its `send` does not close the window. A mutex makes each `add` and
  `take` atomic but does nothing for the compound take-then-publish,
  which is what the guarantee needs.

The only sound record trigger the engine has is the consumer ack:
`ack` is what this crate already treats as proof of
receipt, precisely because broadcast delivery is not. A correct
design buffers ids as pending keyed by their batch's checkpoint and
promotes them only on ack, with a policy for batches carrying no
checkpoint and a bound on the pending buffer. It would also need
take-and-publish to be one indivisible decision on both sides, and
a test-only seam to prove it - the window has no scheduling point,
so no mock server can stage the interleaving black-box.

`take` is O(1): it removes from the membership set only and leaves
a tombstone slot in the eviction ring, so a future sound producer
does not make cold-start quadratic. A tombstone cannot cause a
wrong suppression - suppression reads the membership set, which
only `add` writes - and eviction reclaims tombstone slots as they
reach the front, so membership reconverges on `cap` with no scan.

`BackfillCheckpointWriter` (in `backfill/checkpoint.rs`) is a
typed handle onto the attached account's single writer, bound to one consumer
backfill attempt on one scope (see "Lifecycle" for the permit). The runner no
longer persists (the ack writer does), so the wrapper is unused on the hot path
today; consumers obtain one through `SyncEngine::backfill_checkpoint_writer`
when they need the published helper, or from a standalone writer through
`WriterHandle::backfill_checkpoint_writer`.

`BackfillPartitionOutcome` carries counts and one `PartitionVerdict`:
`Exhausted { degraded }`, `MoreBeyond { degraded }`, `EndedUnannounced`, or
`StoppedAtBarrier`. A terminal completion can declare exhaustion while carrying
a barrier; the barrier verdict takes precedence because later checkpoints must
not cross unreplayable ground. `ScopeWalkDriver` retains the sticky barrier stop
and coverage eligibility directly, without a separate one-flag walk wrapper.

Planning and resume decisions live in `backfill/plan.rs`; planning takes the
advertised partitioning and an explicit current timestamp. Completion marker
construction and guarded publication live in `backfill/marker.rs`. Incarnation
scheduling and its registry projection live in `backfill/scan.rs`. The engine
orchestrator owns the async loop, admission and wiring. The existing typed
`backfill::marker::BackfillKey` is the shared engine key codec for resume and
the writer, re-exported by `partitioner`. It delegates inventory key grammar to
`bifrost_types::wire::partition::InventoryKey` and owns completion marker keys
and their legacy proof rules.

Partition SEQUENCING is not the orchestrator's; `ScopeWalkDriver` in
`backfill/scope_walk.rs` owns it, so a barrier stops the enclosing scope walk
rather than only the partition that hit it. See "A barrier taints the walk".

Contract-violation terminations from live changes drives use the same account
and scope generation fence as ordinary publications. A malformed batch or
checkpoint returned by an obsolete handle produces neither a termination
broadcast nor a recovery outcome for the replacement.

## Push

`InvalidationSinkInner` maps attached accounts to `SinkTarget`s. Each target
holds a bounded `PushIngress`, delivery gate, recovery sender, throttle bucket
and account boundary. The ingress stores invalidation intent only: distinct
cursor scopes and memberships in `InvalidationIntent::Specific(PushHints)`,
or `InvalidationIntent::Full`. Past `MultiplexerConfig::watch_capacity`
(default 256), it replaces specific hints with full intent. `dropped()` and
`bifrost_sync_push_dropped_total` (with the `metrics` feature) count these coarsenings, including coarsenings of merged reconciler work. No reconcile is
lost. Its synchronous mutex and latched `Notify` work off-runtime too.
Unregister closes the ingress and wakes its reader.

`InvalidationSink::push` returns `SinkPush`: `Accepted`, `Refused(event)` or
`NotAttached` (`push_attributed` adds `Superseded`, below). It acts on controls synchronously: reconnect requests a full
reconcile, disconnect and warnings broadcast account-scoped warnings, retry
and reconcile failures record shared throttles and warn
(`EngineNotice::PushRetrying`), terminal failures broadcast an account-scoped
`EngineNotice::PushDegraded { lane: None }` warning carrying the error. A push
failure parks no poll, so it is never a `SyncEvent::Terminated`: an
enterprise user whose push watch is refused still receives mail by polling,
and an account-scoped termination would read as "account dead". The
warning's error and scope keep the failing unit's attribution. Engine directives
are submitted to the bounded recovery queue only while the boundary reads
`Run`; a full queue or a paused/checkpointing boundary returns the original
event for resubmission. A refusal may persist through a consumer pause.
Controls intentionally overtake pending invalidations: invalidations are
idempotent wake-ups and no control verdict discharges them.

`InvalidationSink::push_attributed(account, revision, event)` is the
attributed door, for a receiver that bound its watch to the
`TopologyRevision` current when the watch was set up (from
`SyncEngine::topology` or `AccountControl::Replaced`). A revision's cutover is
the installed incarnation's `AccountGeneration`: both start at the initial
generation at attach and advance together in the one cutover critical section
of a committed replacement. The sink registers the attachment id and the
slot's installed incarnation when attach publishes the slot (not before, so a
failed attach leaves no entry), and judges a push with one load of the
incarnation, never taking the view lock (a provider callback inside
`set_viewed_scopes` may push). A current revision routes as `push`, except
that an engine directive carries the revision's generation and a scoped
directive also carries the scope identity sampled at ingress. A reattach or
scope restart that wins before dispatch leaves the new cursor alone. A
revision of an earlier cutover of this attachment returns `SinkPush::Superseded`
for `Terminated`, `Disconnected` and `Warning` (no directive, no throttle, no
banner about a retired watch), while
`Invalidated` and `Reconnected` still wake a full reconcile: an enterprise
user must not miss mail because the subscription that saw it predates a
reconnect, and the retired watch's narrow hint may name a reused scope.
Another attachment's revision, or one ahead of the installed incarnation,
returns `Superseded` with no effect at all. Effects admitted at the load may
land just after a concurrent cutover (a throttle or warning, as for the
engine's own lanes); only the queued directive is fenced afterwards. A
matching narrow hint can still resolve in a newer topology after it sits in
the ingress: the attribution fences recovery, not hint resolution.

Ingress and retained work share `InvalidationIntent::bound`: crossing the
distinct hint capacity replaces narrow intent with a full sweep and counts
exactly one coarsening. Retained work uses specific resolved cursor scopes;
full intent cannot retain a competing narrow set. The reconciler routes
specific hints through `scopes_for_hint`; full intent remains unresolved until the sweep so it sees current topology.

The reconciler owns a persistent work set. It resolves memberships at merge
time and full reconciliation at sweep time, retaining undispatched scopes.
Merges exceeding the hint capacity coarsen to full; resolving a full sweep
against a larger registry does not itself coarsen. A paused drive restores its
scope and parks under both `Pause` and `CheckpointNow`. Scope-local throttle
holds defer only their scopes. Account-wide directives retain the remainder
under a hold until the generation changes or 30 seconds elapse; the stored
generation, rather than a bare watch wake, decides whether it changed. It is
the generation of the incarnation the failing drive ran on, not the watch read
after the hand-off, so a reattach landing during the hand-off releases the hold
at once (pinned by
`a_reattach_during_the_failing_drive_releases_the_hold_at_once`). Ready
work sweeps before the task waits, so resuming needs no additional hint.
Parked, deleted and refused scopes discharge their work rather than spin.
Account errors from drives enter the same recovery path as stream terminations.

`PushSupervisor` owns the session set for each account generation. It runs lanes
selected by `bifrost_types::effective_push_lanes`, the same decision used to
seed push health and carry subscriptions across reattach. A disabled capability
or an empty declared lane list means no sessions and no recreated subscriptions;
old subscriptions still receive teardown and scopes remain polled.
It runs selected lanes concurrently, applies their declared backoff and account
holds, routes every unit/session failure, and resets failure counts only on
`Healthy`. Counts
cross replacement generations. Connection coverage losses owe a full reconcile
at the next establishment; Registration cutover debt is reconciled at lane
start. Every terminal unit or session failure broadcasts
`EngineNotice::PushDegraded { lane: Some(..) }` with the error; it promises only
that push failed while polling stays in place, not that the unit is never
retried. A terminal SESSION failure parks the lane, Connection and
Registration alike (health reads `Parked` before the warning is sent):
Terminal is the classification that means no automatic retry, and a
Registration lane that re-ran on backoff re-sent a refused credential or
permission request at its own cadence for the life of the generation. A
terminal UNIT failure (a Graph renewal pass failing one registration, which
reports `UnitFailed` and ends `Incomplete`) does not park: the owner keeps
that registration out of renewal, and the lane backs off and reruns so
healthy siblings keep renewing. A parked lane broadcasts once and stays parked
until an engine topology bump or a generation change wakes it,
except a `ProxyCredentialsRejected` park, which only the generation ends: a
topology change cannot repair a proxy refusing the user's credentials (they
live in the `Net`, fixed at construction), and each topology wake re-sent the
rejected password. The park itself is one per generation; the latch that stops
a replacement generation, a Registration lane rerun or the orphan teardown
retrier from re-sending a CONNECT-refused password lives in the `Net` they
share (reference/net.md, "Proxy routing and upgrades"), so a reused injected
`Net` fails those locally, while one built afresh tries once more. The wake
is the engine's topology watch, so a registration a caller installs on the
provider outside the engine (calling `Account::push_subscribe` on an account
object it kept from its factory, rather than through `SyncEngine`) does not
wake a parked Registration lane; the next generation does. A parked lane keeps
forwarding its queued recovery directives;
other failures back off and rerun. Blind reconfiguration is paced from the fourth attempt.
A session failing `Engine(RestartAccount)` waits, once its stamped request is
submitted, up to 30 seconds for the generation it asked for before its own
backoff. A lane going `Down` while no lane of its generation is `Down` or
`Parked` broadcasts the "push transport disconnected" warning
(`EngineNotice::PushDisconnected`; a parking lane broadcasts only its
`PushDegraded`, while a lane backing off after a terminal unit failure may
send both, since each states a distinct fact). A registration lane ending
`Incomplete` updates health and backs off without broadcasting
`PushDisconnected`, since other registrations may still be delivering.
Recovery broadcasts nothing (the owed reconcile is the signal).

Lane directives are `Recovery { scope, error, stamp: Stamp::Incarnation(generation) }` and
validated under the reopen lock before effects, like every stamped recovery
request (see the reattach section). A lane reads its generation from the
watch before loading the incarnation, so its stamp is never newer than the
account it runs on. Pending directives flush only
while the account boundary reads Run, without blocking session polling or
stop.

Pause starts no new Connection session and leaves everything else running.
A Connection lane's last admission check, after backoff and throttle waits,
requires the boundary to read `Run`; a lane parked there exits on its
generation's stop token, so retirement never waits for a resume. A session
admitted under `Run` keeps running through a pause, including any setup it
had not finished, and its invalidations wait in the reconciler, which parks
with its work set; Registration lanes keep renewing. So a pause itself owes
no reconcile: an enterprise user who pauses an account expects no new
connections in the background, and expects resume to pick up without a
resync. A session lost during the pause still owes the full reconcile its
replacement pays at establishment, after resume.

Every consumer-driven engine subscribe or unsubscribe call outside reattach
bumps topology when it ends, whatever the provider answered, including on
cancellation, and so do the detach and detach-race delete tasks. The orphan
teardown timer is the exception: it bumps only after a delete the provider
confirmed and the registry settled. A refused or timed-out timer delete
changes nothing a parked lane could benefit from, and bumping on it reopened a
lane parked on a terminal refusal (a revoked permission, say) once per timer
interval while an orphan stood, re-sending the refused request and
re-broadcasting `PushDegraded`. An enterprise user who has been told push
failed expects that to stay reported until something changes, not to be
re-notified on a timer. Maintenance sessions receive a gate that rechecks
account holds before each request.

`push_health(account)` returns a retained watch of each lane's Starting, Up,
Down (failure count and latest error), Parked or Draining state. Only Down and
Parked make `any_down()` true. Registration establishment does not clear Down;
only demonstrated healthy maintenance does. Health updates are per lane entry,
and receivers are notified only when an entry's state changes (a `Healthy`
per IDLE round or WebSocket frame does not wake them). Every lane of a retiring
generation reads `Draining`, whether it stopped mid-session or mid-backoff.

Generation retirement stops sessions and keeps polling bounded cleanup for
half the detach timeout, forwarding only invalidations. The next set starts
only after the old set drains. Reattach waits before closing the old account.
The retirement watch stores generation + 1, with zero meaning nothing retired;
this distinguishes generation zero's completed drain from initial state.
Detach drains workers before closing the account. Providers retain ownership
of effects that must survive a dropped stream.

Each slot owns a fresh `SubscriptionRegistry` (a mutex-protected vector plus
that attachment's shutdown token). It stashes each returned handle together
with only the scopes in `PushSubscription::outcomes()`' succeeded lane. Failed
scopes remain polling-only and are never recorded as covered. The validated
three-lane outcome accounts for every requested scope, and an all-rejected
request returns no handle. That accepted-scope snapshot lets account
reopen recreate subscriptions against the replacement topology.
Late cleanup can only reach the old attachment's registry. Writes still check
the registry's own shutdown token under its lock: accepting a newly created
server handle after teardown would abandon the cleanup obligation. A refused
transfer tells its caller to tear the handle down or report provider expiry.
`push/teardown.rs` provides `SubscriptionTeardown` through the registry.
Every engine-owned deletion uses its `delete` operation, which records all
shared throttle holds once and returns the provider refusal with its longest
local deadline. Reattach folds that deadline into `RepairPacing` without
observing the error again. Consumer unsubscribe and dropped-reattach cleanup
also record holds, so a failed background delete cannot silently let sibling
requests ignore a provider's rate limit.

Settlement distinguishes still-wanted registered coverage from owned handles
whose coverage is no longer wanted. The former retains desire on refusal and
marks successful deletion immediately; the latter becomes an orphan on refusal.
A timer's orphan snapshot can remove only orphan rows, preserving desired
coverage if registration changed while the delete was pending. Orphan retention
and detached-provider-expiry diagnostics share the same registry service.
Snapshot/replace ordering remains the caller's reopen lock, and cancellation
ownership remains with the existing reattach guard or registered timer row.
The delete itself imposes no timeout; each caller bounds its own wait. The
timer allows a generous five-minute attempt, because a retry holds no lock and
a provider's multi-id teardown should be given time to finish. Replacement
cleanup is bounded by the close budget (`detach_timeout`) instead: a reattach
unwind runs under the reopen lock, and an unanswered `push_unsubscribe` there
would otherwise hold the reattach short of its close, hold detach off the lock,
and stall `restart_account`'s retries. The unwind shares one deadline across
its whole delete phase rather than one per delete, since a replacement can hold
two handles (the RECREATE and the RETRY asks); a dropped reattach's cleanup,
which runs outside the lock, bounds each delete instead. Neither bound abandons
anything: a handle whose delete timed out or panicked, and on the unwind every
handle the deadline left untried, is retained as an orphan for the timer (or,
once detach has sealed the registry, counted as stranded for the departure to
report unconfirmed). The old-handle delete pass before the cutover shares one
close-budget deadline the same way. It preserves desire until cutover and
carries pending DELETE holds with the orphaned handles; see the reopen
teardown contract above.

The consumer can later call
`SyncEngine::unsubscribe_push(account)` to walk the handles back
through `Account::push_unsubscribe`. A failed teardown is returned to
the caller and its registry record is retained, while successful records
are retired; a later call retries only the failed handles. This composes
with Graph's retained server ids after a failed DELETE. The first provider
refusal is `Error::Account`; a delete that timed out, panicked or was not
reached is `Error::PushTeardownUnconfirmed`, and is retained the same way.
The call is cancellation-safe: the records leave the registry before their
deletes (so neither the orphan retrier nor detach races an in-flight one) and
are owned meanwhile by a spawned task that also holds the reopen guard, so a
caller dropping the future loses nothing and releases no lock early. One
`detach_timeout` bounds the batch, which is what bounds how long a wedged
provider delete holds off a reattach, a subscribe or a detach waiting on the
lock. Pinned by `a_dropped_unsubscribe_still_deletes_every_taken_subscription`.
It cannot certify a teardown while the registry's push debt holds anything
beyond its own rows (an engine ask not yet answered, a late handle still being
deleted, a lost ask, a stranded handle): it then answers
`Error::PushTeardownUnconfirmed`, with no refusal of its own, even when it had
no rows to delete. The debt is read once, under the lock with the take, and
not waited for, since the cleanup that settles it may itself need the lock. A
provider refusal still takes precedence.
`SyncEngine::subscribe_push` is the engine-side entry that returns the
per-scope result and records its handle only when at least one scope succeeded.
Every scope an `Ok` request named joins the slot's push intent (ordered by
first request, held in the registry under the same lock as the rows), accepted
or not, even when nothing was accepted and no handle exists; an `Err` records
nothing. Only the registry's `take` clears intent: `unsubscribe_push`, detach
and removal. An enterprise user who asked for push on a folder expects it back
after a reconnect that briefly lost the folder or once the provider stops
refusing it, and gone only when they unsubscribe.
Before calling the provider, it refuses an account with no effective push lanes
as `Unsupported(PushSubscribe)`, stamped with the account's protocol. Effective
lanes are empty when `PushCapability::None` disables push or `push_lanes()`
declares no lanes. Polling remains active: a user must not receive a live
subscription handle that replacement would silently discard for lack of push
coverage.
Reopen reads intent and never writes it. Its asks name only intent scopes
with a current or staged live cursor in the replacement discovery. A
cursorless scope retains its intent and any prior coverage priority. Users
expect a folder that already syncs to get a bounded push slot while another
folder is still establishing. The reopen first asks for the scopes
`desired` rows hold as accepted, in row order, so a bounded provider budget
keeps admitting the coverage the user had; an `Err` there aborts and retries
the reopen, including one attributed to a single scope, since attribution is
neither an eligibility verdict nor a rollback guarantee. The exception is
`restart_account`'s final budgeted attempt (`RecreateFault::Degrade`): there an
`Err` other than `AccountClosed` (which says the replacement itself is
unusable) does not by itself fail the attempt, since the alternative is pausing
an account whose replacement opened, discovered and established, and an
enterprise user whose live updates fail still expects mail to keep arriving.
That attempt records the throttle evidence, skips the best-effort ask below, and
commits with the whole intent polled; once the cutover has committed it
publishes an account-scope `Warning` of kind
`Engine(EngineNotice::PushDegraded { lane: None })` carrying the fault (a
detach that refused the install suppresses it). The recreate scopes become the
registry's owed coverage, which the next reopen's first ask names after the
`desired` rows, so they keep their place ahead of never-covered scopes. The
registry settles owed coverage at each committed cutover: an owed scope that
reopen did not ask (not discovered, or no push) carries in order, an asked one
is settled by any `Ok` answer and returns to ordinary intent, and a scope an
installed `desired` row accepted, or a later `subscribe_push` accepted, is
never owed; `take` clears it with intent. Any other abort on that attempt can
still pause. The public `SyncEngine::reattach` is one attempt and aborts on a
hintless push fault. Pinned by
`a_persistent_recreate_fault_degrades_the_final_restart_attempt`.

A RECREATE refusal that names a pending server wait (the deadline the ask task
anchored when it observed the refusal, operation-local and synthesized throttle
holds included) degrades on EVERY attempt, the public reattach included, unless
it is `AccountClosed`. It is the evidence a `Held` admission refusal (below)
carries, learned one call later. Aborting handed the wait to repair pacing,
whose allowance a long push hold exhausted, pausing `RetryBudgetExhausted` an
account whose mail could sync. Ruling: a push-only hold never counts against
the account repair allowance. No push refusal is re-recorded into repair
pacing: an aborting RECREATE fault paces the next attempt by the deadline the
ask task anchored, never by its hint resolved again, and the ask task already
wrote its holds into the throttle bucket, where
account-wide and shared-budget keys still pace the work that spends them.
Old-side DELETE refusals likewise record shared holds at the call and keep
pending retry deadlines with the affected handles, outside repair pacing.
Pinned by `a_recreate_refused_with_a_long_hold_commits_degraded_and_is_re_asked_after_it`
and `a_held_old_delete_is_carried_without_spending_repair_allowance`.

The reopen then asks, best effort, for the rest of the intent: an `Err` there
is logged, never fails the reopen, and the scopes stay polled and are asked
again after a transient fault or hold. Definitive refusals wait for a new
cursor incarnation or reopen.

Push re-admission (`engine/reattach/readmit.rs`). A reopen that commits with
coverage owed, or with its RETRY ask stalled (withheld, busy, unanswered),
refused with a hold, or skipped behind a degraded RECREATE, arms one task bound to the generation it installed, as
the registry accepts the install. A busy RETRY is included because the ask
holding the slot may be an earlier generation's re-admission, whose task this
cutover retires. It asks again no earlier than the hold (a 30 s backoff when
none was named), through the same admission as every engine ask. An ask it
stopped waiting for is waited out, off the lock, before the next round, so a
late refusal's operation-local hold is honoured too. A timed-out reopen
ask sends its own operation-local deadline to the batch that inherits it
at cutover. The batch waits off the reopen lock for the answer timing and
uses the later of that deadline and its initial backoff. The guard still
owns the answer and deletes any late handle. Shared holds are read through
normal admission; the timing signal belongs to this request and expires
with its generation or attachment. Every engine ask checks
the registry seal at the last moment before the provider call, since detach
seals without the reopen lock its caller holds. Each round runs under the reopen lock with a sync activity
held, rechecks detach and the installed generation there, and re-reads its
scopes under the lock: the owed coverage, or the held RETRY scopes still in
intent and uncovered, limited to scopes with a cursor that is not parked. Owed
coverage goes first and alone. An answer registers its handle and settles the
owed scopes asked, accepted or refused, as a reopen's answered RECREATE does;
it writes no intent. `Held` waits the remainder; a busy slot, an unanswered ask
or a retryable fault backs off (30 s doubling to 30 min, never earlier than a
hold the answer named). A
definitive refusal without a pending hold leaves the affected scopes polling
for the current cursor incarnation. An enterprise user whose live updates
paused behind a server's "not now" expects them back once the wait is over.
An unsupported folder stays polled without repeated requests for the same
view. Re-establishment after removal or a new account generation clears the
effect of the old refusal. An explicit subscribe can still ask the provider. An uncertain per-scope
outcome also suppresses automatic replay because the provider may already
have added coverage.

The re-admission worker is also armed on the first successful consumer ask,
including a handle-less answer. It watches the cursor registry's signal for
an absent-to-live install from any establishment path. It re-reads intent and
coverage under the reopen lock, including scopes that first gain a cursor or
return during a steady attachment. It preserves owed coverage priority and
backs off on a hintless transient refusal. Graph's handle-less `Ok` can
carry standing per-scope refusals. Scopes that previously had no push must
not cost the account its reopen.
Neither ask starts once detach has sealed the slot, and neither holds the
reopen lock past the close budget; see "Engine push asks" below.

Engine push asks. Every `push_subscribe` the engine makes (a reopen's
RECREATE and RETRY asks, and `SyncEngine::subscribe_push`) runs on its own
task (`engine/reattach/ask.rs`) and is never cancelled, because a dropped call
may have created a subscription it never returned. The caller only WAITS for
it, for at most the close budget (`detach_timeout`), because it holds the
reopen lock that every reopen, unsubscribe and detach queues on. Ownership has
one holder at every instant: the task until it sends its answer, the receiver
until the caller takes it, the caller once taken (a reattach guard's `live`,
or the registry through `record`). An answer that arrives after its caller
stopped waiting (the bound, a detach, or the caller's future dropped) is
deleted, never adopted: the caller was told the ask did not answer, and its
scopes stay intent, asked again by the next reopen. A late refusal still
records its throttle evidence. One ask per account id may be unresolved at a
time, across every attachment of that id, from its spawn until its disposition
settles (taken in time, answered without a handle, or its late handle deleted
or retained as an orphan), so a provider that never answers costs one task, and
for a reopen one retained replacement, per account rather than per retry or per
detach-and-attach cycle; an ask that finds the slot held is not sent. The slot
is `PushAskAdmission`, one per id for the engine's lifetime
(`SyncEngine::push_admissions`), shared by each attachment's registry; debt and
teardown accounting stay with the registry of the attachment that asked.
Pinned by `an_unanswered_ask_holds_off_the_next_attachment_of_the_same_id`.

Every engine ask, `subscribe_push` and a reopen's RECREATE and RETRY alike,
is also refused, before the provider is asked, while a hold is pending on the
registration it would send: the account-wide throttle hold, a bucket hold on any key the
account declares for the registration (`ThrottleWork::PushRegistration`,
whoever recorded it, a sibling account included), or the latest account-wide
hold a push subscribe refusal on this account id named (in time or late, on
this attachment or an earlier one). Folder and owner holds and
operation-local hints are not consulted: they name one resource or one call.
Registration keys are not the scope keys: those describe polling, which can
hold budgets a registration never spends (a Graph webhook create is
unmetered). Only the account-wide refusal deadline is kept on the admission,
because a retired attachment cannot write account holds into the bucket; a
refusal's budget holds land in the bucket even after retirement and are read
back through the declaration, so a refusal on one budget never holds an ask
that spends another. Both holds are read under the admission's lock once the
slot is known free, and the ask writes both before releasing the slot, so a
hold the previous ask recorded is always seen. An enterprise user asking for
live updates while the server has said "not yet" expects to be told when to
try again with mail still syncing, not to be blocked for the server's wait
while holding the reopen lock. A reopen's asks read the declaration of the
replacement, which is the issuer, at the ask itself: repair pacing waits only
the repaired scope's keys and the account-wide hold before the replacement
opens, so a budget held after that (by a sibling account, this account's
polling, or a late refusal) would otherwise be spent. The check is at
admission; a hold recorded between it and the provider call is not seen.
Pinned by `a_retry_inside_a_refusals_hold_is_told_to_wait`,
`a_refusal_after_detach_holds_off_the_next_attachment`,
`a_budget_refusal_after_detach_holds_off_the_next_attachment`,
`a_refusal_on_one_budget_does_not_hold_an_ask_spending_another`,
`a_sibling_budget_hold_refuses_only_a_registration_that_declares_it` and
`a_reopen_does_not_send_its_recreate_ask_into_a_registration_budget_hold`.

What a stalled ask does to its caller:

- A reopen's RECREATE ask that timed out or panicked aborts the attempt
  (`Error::PushSubscribeStalled`), except on `restart_account`'s final
  budgeted attempt, which degrades exactly as for a push fault (the
  recreate scopes owed, `PushDegraded` with no provider error attached). An
  enterprise user whose live updates are stuck still expects mail to keep
  arriving. Pinned by
  `an_unanswered_recreate_ask_bounds_the_reopen_and_is_settled_before_the_close`.
- A RECREATE ask that could not start because an earlier ask holds the slot
  (`Backpressure`) degrades the same way on EVERY attempt, the public
  `SyncEngine::reattach` included. It says nothing against the replacement,
  and only the earlier ask's settlement frees the slot, which no reopen
  hastens: aborting threw away a replacement that opened, discovered and
  established, and failed every manual reattach until that ask answered.
  Aborting only a restart's earlier attempts was rejected as well: they abort
  before the old account's push teardown runs, so a first teardown refusal
  would land on the final attempt and pause an account an earlier attempt
  could have committed with the refused handle carried as an orphan. Pinned
  by `a_stalled_recreate_ask_holds_the_slot_and_the_next_attempt_degrades`
  and `a_public_reattach_behind_a_held_ask_slot_commits_degraded`.
- A RECREATE ask withheld by a pending hold on its registration (`Held`)
  also degrades on EVERY attempt, for the same reason: the hold says nothing
  about the replacement. Waiting it out at the ask would hold the reopen lock
  for the server's wait; aborting so repair pacing waits it would stop mail
  recovery and spend the restart budget and repair allowance on a push-only
  budget. An enterprise user expects mail to keep arriving through a
  reconnect while live updates wait. Push re-admission asks for the owed
  scopes once the hold is over (above). Pinned by
  `a_reopen_does_not_send_its_recreate_ask_into_a_registration_budget_hold`.
- The RETRY ask is skipped and the reopen goes on, as for a fault, and so is
  a RETRY ask withheld by a hold on its own declared keys. RETRY is skipped
  outright whenever RECREATE degraded, even if it would spend a different
  budget: prior coverage leads, and distinct throttle keys say nothing about
  provider subscription capacity.
- `subscribe_push` answers `Error::PushSubscribeStalled` (`TimedOut`,
  `Backpressure` when another ask holds the slot and nothing was sent,
  `Held { wait }` when a pending hold refused it and nothing was sent, or
  `Panicked`), or `Error::AccountNotAttached` when the account was detaching
  by then; no intent is recorded either way. Pinned by
  `an_unanswered_subscribe_is_bounded_never_recorded_and_deleted_late`.

Where an abandoned ask's late handle is deleted depends on where its issuer
went. Before a swap the replacement is the issuer and the account owed the
close, so an abort hands the asks, the replacement's known handles and its
close to ONE retirement task, at the unwind and before the abort's other
awaits: it settles every ask, deletes each late handle on the still-open
replacement, and only then calls the close; there is no second owner of that
close to coordinate with. A known handle whose delete is refused meanwhile is
not published as an orphan while the replacement stays open (the timer would
retry it on the old account, whose permitted unknown-handle `Ok` would erase
the only record): it is retried on the replacement for as long as the asks
take, paced by the close budget, any hold a refusal recorded (the aborting
one included) and the account-wide hold, and once more before the close,
after every hold ran out. After a swap the replacement is the installed
account, so its asks carry no close authority: their late handles are deleted
on it and a refusal is retained as an orphan. An issuer a later reopen or a
detach closed first refuses the delete, and the handle falls to the orphan
retry contract above (or the stranded tally once sealed).
Discovered scopes the reopen left cursorless are asked too: a quarantine is
instance-local and discovery re-enables the scope. Intent follows the
`CursorScope` value, so a reused folder name inherits it. Only accepted scopes
are recorded in rows. Both entries
serialize on the slot's reopen lock:
reattach snapshots the registry, tears old handles down, and installs
the replacement set wholesale, so a registration or teardown landing
inside that window would either be silently erased - orphaning a
server-side subscription whose handle is connection-local state on
Graph and IMAP - or resurrect records the consumer just tore down.
The lock means both calls queue behind an active open/swap attempt rather
than racing it. A reopen queued behind `Pause` does not hold the lock
while it waits for `Run`, so `unsubscribe_push` remains available for
shutdown cleanup during an indefinitely paused account.

`open_replacement` also consults the slot's SHUTDOWN TOKEN on both sides of
`factory.open()`, and answers `ReplacementOpen::Detached` when it is cancelled -
closing the replacement it just opened before returning. `detach` deliberately
does not wait for consumer-driven activity, so nothing else excludes a public
`SyncEngine::reattach` whose `begin_activity()` landed just before detach flipped
the boundary to `Stop`: the open proceeds while detach removes the slot, awaits
the workers, and closes the old handle. With unchanged topology the reattach
establishes no cursor and recreates no subscription - the two paths that would
touch the dead writer channel and abort - so it used to run to completion, swap
the replacement into the orphaned slot, and close the already-closed previous
handle, leaving the replacement connection with no owner and never closed. The
public entry reports `AccountNotAttached`; `restart_account` simply stops.
Pinned by
`a_reattach_racing_detach_closes_its_replacement_instead_of_leaking_it`.

That property is structural rather than remembered. `open_replacement`
is the single acquisition site for an open/swap, taking the guard after
its activity registration and returning it in its `Ok` tuple so it lives
exactly as long as the open plus the `reattach_account` that consumes
it. Callers wait for the boundary to read `Run` before calling in and
hold nothing while they wait, so "hold the reopen lock across a pause"
is not a shape a caller can write. `handle_engine_directive`'s other
directives are bounded scope-local repairs that must not interleave with
a swap, so `handle_account_error` still takes the lock around them - and
skips it for `RestartAccount` precisely because that path reaches
`open_replacement`; reintroducing it there deadlocks loudly instead of
regressing quietly.

The scope repair (`RestartScope`, `DowngradeCapabilityForScope`, and the
trailing repair of `DowngradeStrategy`) deletes the scope's in-memory and
durable cursor and then re-establishes it, and holds the reopen lock throughout,
so it may not wait for `Run` either. It registers activity first
(`begin_scope_repair`) and, if the account is paused or pausing, DECLINES: it
deletes nothing and returns. The failing cursor stays in the registry, the scope
stays polled, and the poll raises the directive again after resume. Before this
the repair deleted first and the establishment's own registration was refused
under the pause, which stranded the scope for good: the multiplexer only polls
scopes still in the cursor registry, so nothing raised the directive again. Once
the repair has started it holds that one registration from before the delete
through the establishment, so a pause waits for a bounded repair rather than
landing inside it. The establishment underneath registers activity of its own
(`run_establish`, and the inventory walk it may run), and a second registration
would be judged against the boundary the pause just flipped; the repair therefore
runs them on `SyncControl::admitted_by(&activity)`, a clone whose registrations
succeed because the guard it was derived from is still counted. The handle is
passed whole, not dropped, because the inventory walk also publishes its
checkpoints through it. Pinned by
`a_repair_reaching_a_paused_account_leaves_the_scope_for_the_poll_to_re_raise`
and `a_pause_landing_mid_repair_waits_for_it_instead_of_stranding_the_scope`.

Schema recovery follows the same discipline for the whole account: it registers
activity before touching anything, declines outright on a paused account, and
holds the registration through the last re-establishment, run on
`admitted_by`. It deletes every scope before re-establishing any, so a pause
landing inside it used to strand all of them. A paused decline (and an
exhausted clear, which also pauses with `RetryBudgetExhausted`) parks an
explicit `DeferredSchemaReset` obligation with the scopes it owes, cursorless
triggers included; it does not rely on still-registered cursors re-raising the
directive. Parked maps merge by maximum lifecycle epoch. Each decline records
the completed-reset count; at listener execution a newer committed reset
turns the obligation into establish-if-absent work rather than clearing freshly
rebuilt state again. Provider deletion removes parked scope entries and
execution rechecks epochs. The obligation stays on the slot until the
listener claims it under the reopen lock; the timer only sends a payloadless
`SchemaReset` wake. A paused decline is an observation of the incarnation
installed when it was declined and carries that account generation: a park
under another incarnation replaces the stale map, and a claim after a reattach
or account restart discards it, as every stale `SchemaIncompatible` is
declined (the replacement re-raises the fault it can still observe). An
exhausted clear has already deleted the registry's cursors and left the rows,
so it is recorded as unfinished at the reset count it exhausted at and
survives a cutover until any clear commits; after a cutover it runs without
the old incarnation's scope map (the replacement may not discover those
scopes), owing the replacement's registered scopes, while the replacement's
staged walks see the account fence and hand themselves off. Until it runs the
replacement may serve the surviving rows; the committed clear's destructive
topology marker then tells the consumer to rebuild. Pinned by
`a_parked_observation_of_a_replaced_incarnation_is_discarded`,
`an_unfinished_clear_survives_a_cutover_until_a_clear_commits` and
`a_discharged_unfinished_clear_lends_no_authority_to_a_later_park`. If another pause declines only the establishments of
an already completed reset, those entries park as incarnation-bound scope
repairs. The timer re-offers establishment after 30 seconds once the account
is running. The retry skips both the account clear and the per-scope reset.
Pinned by
`schema_recovery_reaching_a_paused_account_deletes_nothing_and_runs_after_resume`,
`a_pause_landing_mid_schema_recovery_waits_for_it_instead_of_stranding_scopes`,
`a_schema_reset_whose_clear_keeps_failing_pauses_and_owes_its_scopes` and
`a_parked_schema_reset_after_a_completed_one_only_establishes`.

A `Created` lifecycle scope, a deferred inventory scope, or a scope a strategy
downgrade's replacement left cursorless has no cursor, so a repair declined
under a pause has nothing for the poll to re-raise the directive from. (The
`DowngradeStrategy` tail and `DowngradeCapabilityForScope` run the
`RestartScope` repair exactly - capacity deferral, decline, park; the tail parks
under the reopen lock it took itself. `restart_account` returns the generation
it installed, and the tail declines unless that generation is still current
when it retakes the lock, so a later replacement - another directive's
restart, a deferred walk's inline recovery - is fenced for an unattributed
request as for a stamped one. Changes to the scope alone within the installed
generation are fenced too. The dispatch samples the scope's lifecycle epoch,
and its incarnation when registered, under the reopen lock before the restart,
and the tail repairs
attributed to that epoch (a request's own attribution, when it carries one, is
kept instead), so a deletion or quarantine since declines it rather than having
the repair adopt the new epoch and establish a disabled scope. A cutover keeps a
retained scope's incarnation, so a scope registered at the sample and
registered under another incarnation when the tail retakes the lock was
restarted or restored by someone else, and keeps its fresh cursor (a request
stamped with a drive's incarnation keeps that expectation instead, so the tail
declines for any scope no longer holding it, cursorless included). Otherwise a
scope cursorless when the tail retakes the lock is repaired only while it stays
cursorless: a deferred walk that installs a cursor before the repair takes the
scope's establishment owner wins, and the repair neither resets it nor records
a purge against it. A scope cursorless at the sample and registered at the tail
is told apart by the restart's cutover, which reports the scope's incarnation
when it carried a live cursor the swap kept or established the cursor the swap
admitted: the tail then expects that incarnation and brings it forward, and
otherwise (a cursor some establishment installed after the cutover, already
under the downgraded account) it declines. The report is read after the swap
under the reopen lock; it is safe evidence for the tail's epoch-fenced repair,
not an exact record of the registry at the swap. The sample cannot see a provider deletion that bumped the
epoch before it was taken (local retirement runs outside the reopen lock,
ahead of its `ScopeDeleted`), so it is taken at the new epoch, the limit drive
stamps have; the deletion is still marked pending, though, and the tail's
repair declines it. The account the restart targets is pinned under the same
guard as the sample: the stamp's generation, or for an unstamped request the
one installed then, so a reattach landing before `restart_account` starts
supersedes the request instead of being restarted with a sample from the
account it replaced. The strategy downgrade
is announced once the restart has installed the replacement, before the tail,
and never for a request the restart declined as stale or abandoned after its
budget. A request already stale is declined under the reopen lock before the
restart. The restart itself declines, without the lock, when the installed
generation has moved off its target, and every wait it makes before taking
the lock (the pause gate, the backoff, the pacing wait, the reopen-lock queue,
and the give-up's own lock queue) is raced against the account generation's
publication, so a supersession landing during one ends it at once (the
generation never returns once moved, so a stale read is final). The decision
reads the installed generation, not the published value, and the locked
checks stay for a swap that lands after the race was polled and for scope
attribution. A capability downgrade is announced when its
restart passes its recheck under the scope's owner, or when a cursorless scope's obligation is parked, since
the parked restart that runs after resume announces nothing; a registered
scope declined or deferred is announced by the repair its poll's re-raise
runs. Pinned by `an_unattributed_downgrade_tail_declines_after_a_later_replacement`,
`a_downgrade_tail_spares_a_scope_replaced_within_its_generation`,
`a_downgrade_tail_does_not_establish_a_scope_quarantined_since`,
`an_absent_tail_repair_leaves_a_cursor_installed_since_alone`,
`an_exhausted_downgrade_is_not_announced`,
`a_stale_downgrade_pays_no_hold_and_pauses_nothing` and
`a_declined_capability_downgrade_of_a_cursorless_scope_parks_and_announces`.)
The dispatch returns it as a follow-up, and the reopen
listener (directly, or through `AccountSlot::recover`, which the
deferred-inventory worker also dispatches through) parks it in the slot's `DeferredScopeRepairs` with
the scope's lifecycle epoch. Each parked scope is a small task that waits for
the boundary to read `Run` and sends a `ParkedRepair` wake naming its entry's
revision back through the slot's reopen channel. The listener claims that
revision under the reopen lock and only then acts on the entry, so an `unpark`
(deletion or quarantine) or a newer obligation for the scope revokes a wake
already sitting in the queue, and a stale wake never claims a later entry with
matching fields. Replacing or removing an entry also cancels its task. It
is a task, not a wait in the listener, because the listener serializes real
directives and an unbounded pause would hold `RestartAccount` behind it. Under
the reopen lock the request skips a registered scope (restarting a live cursor
would reset healthy state; the check is made there, not in the task, so a
replacement established while the request was queued is safe) and a stale
epoch. Ordinary requests restart the scope because a declined `RestartScope`
can owe deletion of the durable cursor. Requests owed by a completed schema
clear go directly to establishment. Both paths can defer again under a pause
or a capacity miss. FIFO plus
deletion's `unpark` protect deletions preceding the park; the epoch
additionally protects a deletion the provider retired before its
`ScopeDeleted` was dispatched. Tasks leave through the shutdown token, so
detach never waits on one.
Pinned by `a_created_scope_declined_under_a_pause_is_established_after_resume`,
`a_scope_created_request_leaves_a_registered_cursor_alone`,
`a_parked_scope_is_dropped_by_detach`,
`establish_if_absent_skips_a_registered_or_deleted_scope`,
`a_downgrade_tail_declined_under_a_pause_parks_a_cursorless_scope`,
`a_park_claim_under_a_replaced_revision_takes_nothing` and
`a_quarantine_revokes_a_reader_wait_and_its_queued_wake`.

**Undelivered establishment waits for a reader.** A supervisor establishment
(scope creation, a scoped restart or repair, a parked capacity retry, or the
re-establishment a schema clear owes) whose inventory walk reaches no numbered
receiver gets `Error::InventoryUndelivered`. It spends no retry and broadcasts
no `Terminated`: the scope is parked in `DeferredScopeRepairs` behind the same
numbered-subscriber gate deferred attach uses, and re-offered once a reader
subscribes and the account runs. An enterprise user who opens the client after
a folder appeared expects the folder to fill in, not a terminated scope that
nothing retries. The park is made only while the scope is still cursorless, at
the lifecycle epoch read before the repair's reset, and behind the fence the
walk last held; a provider deletion moves one of them and is settled by its own
`ScopeDeleted`. The re-offered repair resumes the durable row rather than
resetting it again, so pages a consumer acknowledged before the gate closed
are kept; a resume that finds an unserved `Restart` pending from this
incarnation and schema-clear era still owes the reset, and one owed by a schema
clear stays establishment-only. A walk whose own in-loop reset committed
resumes its row and inherits nothing. The reader park replaces whatever older
obligation is pending for the scope. Pinned by
`an_undelivered_establishment_waits_for_a_reader_without_spending_retries`.
A reattach runs no walk at all: it defers every walking establishment behind
the cutover's Topology marker ("Topology markers"), and the deferred-inventory
worker it starts after the commit waits for a reader before it walks, so a
missing reader neither fails the attempt (which would spend the account
restart budget and could pause the account) nor spends a walk. A restaged
reader wait remains for a walk whose purge failed or a scope another path
left cursorless. Pinned by `a_reattach_stages_a_walk_that_reached_no_reader`.

**A schema clear takes the parked obligations it serves.** Once its clear
commits, and before it establishes anything, `handle_schema_incompatible`
takes every `DeferredScopeRepairs` entry of the current incarnation (or of
none) into its owed set as establishment only, revoking their queued wakes.
Left parked, a pre-clear `Restart` would replay its reset after the clear
re-established the scope. The take happens at commit, not before the clear
runs: an exhausted clear leaves every entry in the scope table with its own
binding and wake, and its parked reset's owed map holds only the registry's
scopes and the dispatch's own, so a reattach that discards that map (an
observation of one incarnation) loses no obligation bound to none. The reopen
lock is held from before the clear through the take, so no wake claims an
entry in between. A taken reader wait is walked once after the clear and parks
for a reader again if it still reaches nobody. Pinned by
`a_schema_clear_absorbs_a_parked_restart` and
`an_exhausted_schema_clear_leaves_parked_obligations_in_the_scope_table`.

A parked scope wake that reaches the listener while a clear is still pending
for the installed incarnation (its `SchemaReset` wake not yet dispatched, as
after a pause both waited out) yields to it: the `ParkedRepair` arm does not
claim the entry but re-arms it behind a fresh `Run` wake, and the clear then
takes it as above. The reset's task is armed whenever a clear is pending, and
once its wake is queued no re-armed wake overtakes it, so the clear runs first
eventually; a re-arm may reach the queue first more than once before that.
Establishing first would show the old row until the clear re-walked the
folder. The entry is not joined to the clear's owed map
(`DeferredSchemaReset::adopt`), because that map is an observation of one
incarnation and a reattach discards it; left in the scope table, the
obligation keeps its own incarnation binding. A wake of a replaced incarnation
is not yielded; its claim declines it. Pinned by
`a_parked_scope_wake_yields_to_a_pending_schema_clear`.

The one-shot establishments yield the same way, in the bodies they all funnel
through: `establish_if_absent` (a provider `ScopeCreated`, both discovery
revalidation establishments, a recorded `EstablishIfAbsent` `Restart`) and
`establish_without_reset` (a recorded `Resume` or `AfterSchemaReset`) check
for a pending clear after their absence, epoch and deletion checks and decline
exactly as they decline a pause: a `Restart` records its condemnation under
the scope's establishment owner and parks, a non-`Restart` hands back
`ParkScope`, and the parking keeps the binding a pause decline gets (the
request's incarnation for a recorded obligation, none for `ScopeCreated` and
revalidation). The clear's own post-commit establishment never meets the
check, since the commit has already ended the pending clear. A superseded
walk's handoff still joins the clear's owed map through `adopt` before it
reaches these bodies. Creation and lifecycle return obligations keep their
lifecycle binding through capacity, reader, hold and store retry deferrals,
including when a clear takes the obligation and re-establishment defers again.
A folder the provider reported should still fill in if reconnect discovery
omits it without proving it gone. Coalescing same-epoch parks preserves this
binding independently of the wait and any unserved restart. Work attributed
only to a replaced connection still yields to the replacement's discovery.

A schema replay yields to an eligible park at the same lifecycle epoch, so
the park keeps its wait and any progress already made. Deferred inventory
captures the completed-clear count before the read or walk that produced
`EstablishIfAbsent`. If a clear commits while the request is queued, the
listener yields to a current same-epoch park or offers establishment against
the cleared state. A new condemnation still requires its purge. Users keep
pages rebuilt after the clear, and cursorless scopes the clear did not know
about can still fill in. Pinned by
`one_shot_establishments_yield_to_a_pending_schema_clear` and the
cursorless recovery tests.

Two entry points sit one layer apart and their names read as near
anagrams of each other, so it is worth naming the difference:
`Account::push_unsubscribe(handle)` is the protocol-crate trait method
and destroys ONE subscription; `SyncEngine::unsubscribe_push(account)`
is the engine method that takes the account's registry records and
calls the trait method once per record. An application holds an engine,
not an `Account`, so an application calls the second.

`detach` drops the detaching incarnation's registry records. The handles
in the registry belong to that incarnation (on IMAP and JMAP they are
connection-local outright), so carrying them across a detach would let a
later attach of the same `AccountId` inherit handles minted by a dead
connection and present them to the provider as live. Dropping loses nothing retryable: after detach, `unsubscribe_push`
rejects with `AccountNotAttached` and reopen only runs on an attached
slot, so nothing could have reached those records anyway.

Detach is therefore the last point at which server-side teardown is
possible, and plain `detach` deliberately does NOT perform it - the contract
leaves that with the consumer, because push delivers to a consumer-owned
endpoint and an application that shuts down wanting events to queue for
its next start is a legitimate pattern that unconditional teardown would
break silently. A plain detach with records still registered means neither
`unsubscribe_push` nor one of the tearing-down doors below was used, so the
provider may retain live subscriptions until their provider-assigned expiry.
The engine logs that case on `bifrost.sync.push` and names the teardown doors.
Those doors do not emit the warning: records left there come from a skipped
push phase, which already answered `PushTeardownUnconfirmed`.

The other intent has its own door: `SyncEngine::detach_with_teardown`, so a
consumer that is done with the account states it once rather than remembering
a call inside a window that closes silently (xc-2, ruled 2026-09-07: an
explicit opt-in, leaving plain `detach` unchanged; unconditional teardown was
rejected for breaking the queue-for-later pattern silently, and a warning alone
still left the consumer with nothing to act on).

It is one slot-owned transition, not `unsubscribe_push` followed by `detach`.
Composed that way it looked the id up twice: a plain detach could retire the
slot while the unsubscribe was parked in a provider delete, a same-id attach
could install a successor, and the trailing detach removed the successor; and
the unsubscribe released the reopen lock before detach claimed the slot, so a
subscribe or reattach could install coverage that detach then stranded. Now
the slot is claimed and `begin` seals the registry first, and the deletes run
inside the owned teardown, after the writer phase, holding the reopen lock the
close phase takes, and before the close. `subscribe_push` and
`unsubscribe_push` both refuse once they see the cancelled shutdown under that
lock, so the registry the teardown takes is everything the attachment still
owns. A racing reattach or subscribe that had to compensate for the seal and
could not confirm its own delete counts that handle in the registry's stranded
tally, and the teardown reports the tally rather than answering `Ok`. A
dropped reattach's cleanup deletes outside the lock and may still be running,
so after its own deletes the teardown waits, within the same budget, for the
registry's pending push debt and any engine push ask still in flight to
settle, then reads the debt as one snapshot: pending and stranded handles are
counted, a cleanup delete still unanswered at the deadline is unconfirmed, and
one that confirms in time costs nothing. An ask still unanswered, or one whose
outcome is lost, is not a handle and is not counted in `known`, but the
teardown cannot be certified while either exists, so it is reported
unconfirmed even with `known` at zero. Pinned by
`a_departure_reports_an_unanswered_subscribe_as_unconfirmed`. If a
reattach held the reopen lock past its budget, no delete is attempted, because
the registry and `current` may straddle its swap and a handle paired with the
wrong connection is a silent no-op on IMAP and JMAP; the caller is always told
the teardown is unconfirmed, even with an empty registry, since the lock holder
may be a `subscribe_push` whose handle has no row yet. The error's `known`
count is a lower bound for that reason, and that branch leaves pending debt
out of it: a live reattach between its commit and its disarm holds a handle
that is both a row and a pending unit. The deletes share one fresh `detach_timeout`, a fifth
budget on this path only, and a refusal does not stop the loop.

The account is detached whatever the teardown's outcome. The first provider
refusal is returned as `Error::Account`; otherwise a delete that timed out,
panicked or never started, a skipped teardown, or a stranded tally is
`Error::PushTeardownUnconfirmed`. Pinned by
`detach_with_teardown_tears_push_subscriptions_down_before_detaching` and
`a_detach_racing_a_parked_teardown_finds_the_slot_already_claimed`, beside
`detach_drops_push_records_so_a_reattach_cannot_reuse_dead_handles`, which
pins that plain `detach` still does not tear down.

Permanent removal has a third door: `SyncEngine::remove_account` detaches
and then calls the slot factory's `AccountFactory::forget_account`, so state a
factory keeps across opens (JMAP's method refusal history) does not survive
into a later account under the same id, while plain `detach` and `reattach`
keep it. It also deletes the account's push subscriptions, in the same push
phase and with the same outcomes as `detach_with_teardown` (ruled 2026-12-02:
a user deleting an account expects nothing of it to keep running against the
server, so removal has no push-preserving variant). The account is removed and
forgotten whatever the push phase answered; a push error wins over a forget
failure, which is logged. A reopen lock held past the close phase's budget
skips the deletes and answers `PushTeardownUnconfirmed`; the further lock wait
below serves only the forget, since the account is closed by then. The forget
runs inside the owned teardown task, holding the reopen lock the close phase
took and before the lifecycle reservation is released, so neither a stale
reattach still inside `factory.open` nor a same-id attach can see or
repopulate the forgotten state, and dropping the caller's future cannot lose
it. If a reopen still holds the lock after a further `detach_timeout`, the
call answers with the push phase's result and the forget runs when the lock yields,
the id staying reserved until then. A panicking hook is reported as an error
rather than stranding the reservation. `AccountNotAttached` forgets nothing.
Pinned by `detach_keeps_factory_state_and_removal_forgets_it_once`,
`removal_forgets_only_after_a_held_reopen_lock_yields`,
`removal_deletes_push_subscriptions_before_close_and_forget` and
`a_refused_delete_is_reported_and_the_account_is_still_forgotten`.

Two races with detach DO tear down, because what they would otherwise leave is
a live subscription no handle anywhere names (ruled 2026-10-04):

- A `subscribe_push` whose registration lands after detach took the registry
  deletes the subscription it just created and returns `AccountNotAttached`,
  or `PushTeardownUnconfirmed { known: 1 }` when that delete does not confirm.
  The caller is told the call failed and never holds the handle, so this is
  not the queue-for-later pattern, which is a consumer's deliberate keep of a
  subscription it knowingly made.
- A reattach whose registry install lands after detach's take tears the
  replacement's subscriptions down and still returns `Ok`: the swap committed
  before detach ended the account. Accepted inconsistency: for a provider whose
  subscription outlives `Account::close()`, a clean detach would have kept the
  consumer's subscriptions alive for queue-for-later delivery, and this race
  deletes them. Graph's `close()` deletes its webhook rows anyway and JMAP and
  IMAP push die with the connection, so the two paths differ only for such a
  provider, and only when the race hits. The old handles were already torn
  down earlier in the same reattach, so keeping the replacements would have
  meant live subscriptions with no handle anywhere.

## Mutation pipeline

All three bulk operations share `run_bulk_pipeline`. `mutation/campaign.rs`
owns the private `Campaign` state: cohort execution identities, per-object
outcomes and effects, retry allowance, first failure, caller conflicts and
forwarded directives. Its synchronous transitions select ready actions, reroute
unsent targets, finalize abort and engine-block lanes, consume read-back reports,
and settle submissions. `Submission` owns one round's submitted and answered
sets, retry advice and deferred directives. This keeps every selected target in
final accounting across cancellation and cleanup, as a mail user expects.
`engine/bulk.rs` retains the public entry points and async driving: provider
streams, readiness waits, DriveStart admission, activity lifetimes and directive
delivery after those resources are released. The existing `CohortPhase` enum
and shared admission primitive remain in use.

Every bulk entry point returns `MutationReport`. Its `targets` field holds one
`MutationTargetReport` row per distinct selected target in first-occurrence
selection order. Each row carries its id, outcome, and the classified
`AccountError` for a terminal failure or engine block. Targets stopped before
submission carry the engine error that stopped further writes. The report
counts (`applied()`, `downgraded()`, `skipped()`, `failed_terminal()`,
`blocked_by_engine()`, `pending()`) are derived from those rows. A user who moved forty messages and saw three fail expects to be
told which three, and a client offering "retry the failed ones" needs their
ids; that settled the per-target shape.

`TargetOutcome` reports evidence, not scheduling state. The internal
`MutationBucket` map is converted once in `Campaign::finalize`:

- `Applied`, `Skipped` and `FailedTerminal` map directly; `Downgraded`
  carries the provider-reported `MutationEffect` (`effects()` iterates them).
- `Mismatched` and a never-resubmitted `ReadyReassert` -> `ObservedUnsatisfied`.
- `Unresolved` -> `Unconfirmed`.
- `Unsent` represents input the provider never took or a per-target
  `StoppedBeforeDispatch` verdict proving this attempt did not dispatch.
  Either preserves any earlier established result or uncertainty.
- Never-submitted targets: `BlockedByEngine` stays `BlockedByEngine`; a
  `PendingRetry` or absent bucket is `Unsent`.
- A submitted target in `BlockedByEngine` is reported `BlockedByEngine` only
  when its latest answer was an explicit `ItemOutcome::Failed` and no
  submission round ever ended with it unanswered. The `Failed` lane is the
  provider contract for a refused primary, so the engine stopped work on a
  refused target; an unanswered target swept into the block may have landed,
  so it is `Unconfirmed`. Any other surviving bucket on a submitted target is
  a finalize defect (debug assertion) reported `Unconfirmed`.

`pending()` is `Unsent + ObservedUnsatisfied + Unconfirmed`: a reporting
subtotal, not permission to replay. Retry exhaustion is a stop reason, not a
final outcome: the campaign reads back an exhausted retry candidate that may
have dispatched and reports `Skipped`, `ObservedUnsatisfied` or `Unconfirmed`.
A candidate the provider never took can remain `Unsent`.
`BulkPipelineOp` selects `SetFlags`, `Move`, or `Destroy`, which determines the
wire method and final read-back guard. Campaign flow:

1. Deduplicate targets and group them by the canonical set of throttle keys
   declared for each singleton target. Moves include the source and
   destination membership declarations. Every target belongs to exactly one
   cohort.

2. Allocate each cohort's idempotency key once through `IdempotencyVendor`.
   Retain that key across all retries. Re-declare the actual submitted set
   before every submission. A never-submitted target whose singleton
   declaration changes is re-routed; submitted and uncertain targets retain
   their cohort and execution identity.
   The post-admission check requires every unsent target to retain that
   declaration on the replacement account. A single unchanged sibling cannot
   authorize sending a rerouted target under the old cohort's identity.
   `declaration_matches_requires_every_unsent_target_on_the_replacement` pins
   this mixed-target case, rerouting and submitted-identity retention.

3. Schedule one ready action at a time: a submission, retry, read-back, or
   reassertion for one cohort. Save its state after the action and return to the
   scheduler. Readiness combines the current declared-key holds, retry
   deadline, and local reconcile deadline. When every action is held,
   sleep until the earliest readiness, selecting on shutdown. A replacement
   account wakes the scheduler to re-evaluate declarations.

   Admission remains mandatory. Scheduler refusal uses the shared drive-start
   retry of one second, without spending a submission or retry slot and with
   neither activity nor budget retained during that delay.
   Re-check declarations and holds against
   the account snapshot used after admission; release admission and return
   to the scheduler if readiness changed. Hold waits consume no attempts.

   `mutation_max_retries` counts resubmissions independently for each cohort,
   excluding its initial submission (zero allows only the initial write).
   `MutationConfig::retry_queue_cap` is one campaign-wide retry-target
   allowance. A target reserves a slot on its first scheduled retry and
   retains it for later retries. Excess targets remain `PendingRetry`
   and enter read-back rather than disappearing from accounting. Slots
   are reserved when retries are scheduled, before readiness waits, so a
   held cohort can consume slots before another cohort retries.

   Each round sets the cohort's next write no earlier than the latest of
   `HINTLESS_RETRY_WAIT` and every server deadline the round carried (the
   stream termination's and the per-item answers', resolved from one clock
   sample). It is a floor, not a fallback: a zero or elapsed hint, or none,
   still waits it, because net does not sleep after its terminal attempt and
   an enterprise user expects a retried send or move paced, not hammered.
   A reassertion authorized by read-back keeps the same deadline, so an early
   read leaves the rest of the wait and a late one adds none.

4. Read back unresolved submitted objects per cohort. Satisfied observations
   become `Skipped`; failed, missing or indeterminate observations become
   `Unresolved`. A valid unsatisfied observation may schedule `ReadyReassert`
   only for an unversioned flag or destroy target on an account declaring
   that door in `MutationReassertion`, with reassertable origin, no campaign
   error or engine block, and remaining attempt and retry-target allowance.
   Reserve the retry slot in original target order. `ReadyReassert` consumes
   its observation and is never read back before resubmission. Revalidate the
   declaration on the account loaded after admission. Ineligible mismatches
   become final `Mismatched`, reported `ObservedUnsatisfied` (pending) rather
   than as a terminal failure.

   Each submission tracks targets handed off through its input stream. A
   taken target with no verdict can require read-back. A target the provider
   never took can be retried after a retryable stream failure without
   read-back for that attempt. Retries and reassertions share the
   cohort's attempt count and the campaign's distinct-target retry slots.
   A cohort makes at most `mutation_max_retries + 1` mutation-door calls and
   at most that many read-back `get_stream` calls. This bounds Account calls,
   not provider-internal chunks, state probes, or multi-command sequences.
   Partial observations survive termination, but the termination is recorded
   before eligibility is judged and prevents further reassertion.
   The final report derives from the per-object map.

5. Preserve the first error and stop further mutation submissions.
   Submitted cohorts with unresolved work receive at most one read-back
   attempt while the account remains running and attached. Shutdown,
   detach, pause, or observation failure leaves submitted work explicitly
   unresolved without an observation retry loop. Never-submitted targets
   become known-unsent `PendingRetry` and are excluded from read-back.
   Return the report after cleanup, with the first error in
   `MutationReport::error`. Only preflight failures, such as an unattached
   account, return `Err`; once a campaign starts, partial accounting survives
   every exit. The error is shared through `Arc<Error>`, so the report remains
   cloneable.

An engine directive also stops further submissions. Remaining retry work
becomes `BlockedByEngine`, while `PendingReadback` remains protected:
uncertain writes are observed rather than replayed or guessed at. A scheduled
`ReadyReassert` is finalized as `Mismatched` before another round can start,
without being observed twice, whether the campaign aborts or an engine block
stops it: the block prevents the reassertion, it does not erase the
observation.
Forwarded directives are deduplicated across the campaign by directive
variant and target scope.

`ItemOutcome::Succeeded` buckets by its `MutationSuccess` payload:
`Applied` and `Moved { replacement }` count as applied. `Skipped` counts as
skipped, and `Downgraded { actual }` counts as downgraded. The report retains
acknowledged moves as `TargetOutcome::Moved` under the submitted source id,
including the optional replacement. Each downgraded object's effect is retained in its
`TargetOutcome::Downgraded`. Like an applied success, the weaker
successful effect is taken from the provider report. It does not assert that
the original request was satisfied. Downgrades are neither replayed nor
hydrated against the original request: trash membership cannot satisfy object
absence, and unsupported flags cannot satisfy the original flag operation.
Unknown future success variants remain protected in the read-back lane.

`Campaign` buckets `ItemOutcome::Failed` outcomes via
`crate::recovery::plan_recovery`:
- `Retry { SameRequest | AfterAuthRefresh }` -> the retry queue; a target
  left there when retries end is read back.
- `Retry { AfterStateRefresh }` and `Reconcile { CheckTarget }` enter
  read-back with reassertable origin. A valid unsatisfied target can be
  reasserted under the declaration and shared bounds above. Any reconcile
  action other than CheckTarget makes the origin protected, observed only.
  A protected stream termination protects every read-back id of its round,
  including items already answered into reassertable read-back, and it
  overrides same-round per-item blind retry candidates
  (`Retry { SameRequest | AfterAuthRefresh }`): they enter protected
  read-back instead of being resubmitted, and their own retry hints still
  gate the read. Observing first is what a user who must not see a
  duplicate expects; the server may already hold the write the stream
  could not account for.
- A per-item `Reconcile { DedupeByClientId }` increments
  `dedupe_by_client_id`. A stream termination with this guidance increments
  the counter once and broadcasts
  `WarningKind::Engine(EngineNotice::DedupeByClientId)`. The consumer owns
  dedupe because it owns the client IDs.
- `Engine(_)` -> `BlockedByEngine` AND the directive is
  forwarded through `ReopenRequest::Recovery` so the engine's
  recovery dispatch performs the restart / downgrade / schema
  clear. `BlockedByEngine` is distinct from `FailedTerminal`:
  the campaign was halted by the engine, not by per-item
  terminal classification. Forwarding is deduped per campaign by
  directive identity - the variant plus its target scope - not by the
  target alone: a 500-item batch whose items all name one directive
  costs one reopen request, while a mixed batch still delivers each
  distinct directive. Keying on the target alone would collapse every
  account-wide directive onto `None` (the first `RestartAccount`
  swallowing a later `OperatorOverrideRequired` or schema reset) and
  every same-folder directive onto that folder (a `RestartScope`
  swallowing a later `DisableScope`).
- terminal recovery -> `failed_terminal`.

A narrowed absolute write (request unreplayable, operation idempotent) arrives
with CheckTarget-only reconciliation and is reassertable.

`ItemOutcome::Uncertain` always queues for read-back. Retry advice with a
known disposition or CheckTarget-only reconcile advice permits bounded
reassertion after observation; dedupe guidance, engine, terminal, or unknown
recovery protects the target from reassertion. An uncertain item whose
recovery is explicitly `Engine(_)` also forwards its directive (deduped by
identity like any other) and stops further submissions, exactly as a
read-back engine failure does; the item itself stays in protected read-back
and its final bucket comes from observation or cleanup. An engine directive
is evidence the engine's state is stale, and observing without acting would
leave the user looking at that stale state. Unknown recovery on an uncertain
item forwards nothing. Failed engine and terminal items retain their
existing blocked and terminal lanes without read-back.

A stream AfterStateRefresh termination routes unanswered unguarded ids to
read-back. Guarded ids retain the safe retry through the versioned door with
their frozen versions. Per-item read-back delays honor reconcile advice,
state-refresh retry advice (including its fallback), and other retry advice
when it carries a hint, including operation-local hints that do not enter
the shared throttle bucket. Read-back engine failures block reassertion.

Every campaign directive, read-back, per-item and stream-termination alike,
is classified the moment it is observed (`BlockedByEngine` accounting is
immediate) but delivered on the reopen channel only once its action has
dropped the provider stream, the activity guard and the admission permit
(a shutdown or closed channel the campaign itself observes during the
hand-off records `ShuttingDown`; a spilled directive still pending in the
forwarder at shutdown is dropped without touching the report, whether the
campaign is still running or has returned). The channel is
bounded and the listener serial; a listener parked in `wait_until_running`
under a pause or `checkpoint_now` stops draining, and a send awaited under
activity would keep that pause from ever completing. An item directive
therefore reaches the listener when its action ends, not mid-stream. How the
hand-off avoids waiting on a full channel is below (`DirectiveForwarder`).

Reassertion is desired-state enforcement: it may overwrite a concurrent
writer's later change and supplies no lost-update guarantee. Destroy
reachability depends on the original recovery evidence:

| Destroy outcome | Read-back origin |
|---|---|
| Graph missing permanentDelete subresponse, unreadable EWS delete verdict or JMAP unanswered destroy id, Protocol PartialResponse | Reassertable: CheckTarget only |
| In-flight transport drop, throttle, quota, unavailable, or internal failure with CheckTarget-only advice | Reassertable |
| Bare omission without a termination | Reassertable |
| Engine, terminal or unknown recovery | Protected |

A destroy creates nothing a client id could find twice, so the error model
derives no `DedupeByClientId` for the destroy family
(`AccountOperation::reconcile_dedupes_by_client_id`). Graph and JMAP's usual
ambiguous destroy answer is therefore read back and, where the object is
still present, deleted again; an absent object is `Skipped`. A message
`NotFound` with explicit `Unsent` evidence, such as a public-folder route
missing after discovery, leaves destroy read-back unresolved, as does a
not-found whose reply may mean denied access (EWS `ErrorItemNotFound`). That is
what an enterprise user who deleted a message expects: it leaves the view, and
an unanswered delete is never reported landed on an answer that cannot tell
a missing message from a hidden one.

`SyncEngine::bulk_move` and `SyncEngine::bulk_move_from` use the move
arm, which submits through
`Account::bulk_move_from(targets, destination, source)` and
`bulk_move` is exactly `source: None`. `source` exists for request
count, not semantics: the folder-model providers vacate the source as
part of the move itself, so the trait's default impl forwards to
`bulk_move` and drops it, while Gmail folds it into the same
`batchModify` and thereby removes the O(n) `remove_from_container`
workaround. The read-back guard is unchanged either way - it
reconciles membership of `destination`, the property that says the
move landed, and does not separately re-verify absence from `source`.
Uncertain EWS bulk moves remain `Unconfirmed` without source-id read-back.
The original EWS id cannot correlate the resulting destination item. Moves
never reassert: source membership cannot authorize another COPY after partial
completion.

`bifrost_sync::mutation::IdempotencyKey` is
`{ run_id, sequence, protocol_salt }` and stays inside the engine. `run_id`
is consumer-minted and consumer-persisted across process restarts
so retries from a previous process correlate. `IdempotencyVendor` does not
persist it; the consumer supplies the durable value.

The campaign's explicit `ProtocolKind` selects the consumer's salt namespace;
it does not override error identity or cursor provenance. `Account::protocol()`
names the primary account protocol and is not a replacement for that policy on
a composed account. `ProtocolSalt` is that `ProtocolKind`, stamped by
`IdempotencyVendor`, plus a payload from the consumer's `SaltPayloadFactory`;
the factory returns only the payload and cannot substitute another protocol.
The default factory returns an empty payload. With no per-protocol salt enum
there is no conversion from the non-exhaustive `ProtocolKind`, so a new cursor
protocol cannot fall through to another protocol's salt. `ProtocolSalt` lives
beside the key under `mutation::idempotency`; both are re-exported by
`mutation`. No Account bulk method receives a key. Consumers retain access to
allocated cohort identities through `MutationReport::cohort_keys`, including
custom salt payloads, in allocation order. Retries and reassertions reuse a
cohort identity; rerouting unsent targets may allocate a new one. These keys
provide bookkeeping correlation, never wire deduplication or replay authority.
Uncertain writes still require read-back
and the declared reassertion policy: an enterprise user expects reconciliation
before another potentially duplicate write.

Before every wire action, including read-back, the scheduler waits through
`SyncControl::wait_until_running` and registers an activity guard.
A pause that wins registration parks normal campaign work without
changing its attempt count or frozen key. In-flight mutation accounting
finishes under its activity guard. During cleanup - after a campaign error OR
an engine block - a pause or checkpoint boundary leaves remaining submitted
work unresolved (`Unconfirmed`) instead of parking cleanup, with never-sent
work bucketed exactly as cleanup would (`BlockedByEngine` after a block). An
engine block's forwarded `OperatorOverrideRequired` pauses this very account,
and parking would wait for a consumer resume before returning anything; an
Outlook user expects the operation to finish and name what it could not
confirm. A read-back already admitted completes, since the pause waits for its
activity. Pinned by
`tests/readback_guard.rs::a_campaign_paused_by_its_own_directive_returns_without_a_resume`.
The directive hand-off never waits on the reopen channel either
(`DirectiveForwarder` in `engine/bulk.rs`): a directive is enqueued with
`try_send` while the channel has room, keeping the acceptance point a direct
send had, and from the first `Full` on, that directive and every later one of
the campaign go in order to one spawned forwarder that waits on the channel in
the campaign's place, so a listener parked under a pause with a saturated
channel cannot keep the partial report from returning. A cancelled send would
have silently lost the directive. The spill is bounded by the directives the
campaign computed, gives up at shutdown, and does not hold the directives'
order against other producers, which a blocked send did not hold either.
Pinned by `a_paused_saturated_listener_does_not_hold_a_campaign_hand_off`.
The deferred-attach worker can wait for capacity to send `EstablishIfAbsent`.
That wait selects shutdown and holds no admission, activity or lease.
Lifecycle transitions use the account slot's FIFO, which retains
deletion marks across pause, reader exit and connection replacement. The
supervisor takes a lifecycle entry once it can dispatch it, alternating
with the bounded worker route when both have work. Detach closes the inbox
with the supervisor. Material folder transitions can accumulate during a
stall so a delete and subsequent create still reach the supervisor in order.
Pinned by `lifecycle_ingress_retires_later_deletions_with_a_saturated_listener`.
Detach cancellation interrupts admission, readiness waits, mutation
streams, and read-back and records `Error::ShuttingDown` in
`MutationReport::error` unless an earlier error is already being preserved.

Consumers must still bound campaign input when retaining every target and
outcome is too costly. `retry_queue_cap` bounds the campaign-wide retry
target allowance, not initial input or unresolved outcome retention.

`mutation::fanout::partition_by_account` is a cross-account
fanout helper: given an input stream of `(AccountId, T)` and a
prebuilt `HashMap<AccountId, mpsc::Sender<T>>`, it spawns a task
that routes each item to the matching sender, dropping items
addressed to unattached accounts.

`MutationConfig` (`fanout_buffer = 256`, `retry_queue_cap =
4096`) lives on `EngineConfig::mutation`. `PushConfig` holds
push-only knobs (the per-account pending invalidation capacity lives
on `MultiplexerConfig::watch_capacity`): today
`orphan_teardown_retry_interval`, default 15 minutes, `None` to
disable. Each attached account runs an `OrphanTeardownRetrier`
worker that, on that interval, retries `push_unsubscribe` for
every pure orphan in the subscription registry
(`teardown_unconfirmed` and not `desired`) and drops the record on
success. It does not take the slot's reopen lock: it never takes
records out of the registry, so racing a reopen or
`unsubscribe_push` costs at most one redundant, idempotent retry,
whereas holding the lock let a stalled provider call block every
reattach and consumer push call on the account. A paused account
skips its passes until resumed. A `desired` record is never
touched, even when its teardown is unconfirmed: that is an
aborted reopen's live handle. Without the timer, an orphan on an
account that never reopens waited for the consumer's next
`unsubscribe_push` or the provider's expiry.

## Hydration passthrough

A live `Change` carries ids and kinds (object changes, membership
edges, and engine-announced identity generations). A walk page (`InventoryFusion` or
`BackfillRunner`) carries each listed `InventoryEntry` whole as
`Change::Inventory` (see "Inventory entries" below), so memberships,
fingerprint, blob id, thread id and threading headers reach the consumer
without a second metadata fetch. Message content never rides the
broadcast. A consumer that needs more than the entry, or that must
reconcile an entry against state it already holds, calls `get_stream`,
normally with `Projection::Metadata` first and then a fuller projection
as needed.

### Inventory entries

`PagePublisher::publish_inventory` projects each entry a walk page kept
(after `filter_inventory_supersedes`) to `Change::Inventory(entry)`, in
provider order, ahead of the page's projected removals, in the page's one
batch (with its checkpoint, when the page carries one). The caller doors
(`publish_page`, `publish_backfill`, `publish_acknowledgeable`,
`publish_unacked`) refuse a caller-built batch carrying one, as they
refuse a caller-built retirement. Repair alone keeps the id-only
`ObjectChange::Created` (see the repair section). A live
`changes_stream` batch carrying `Change::Inventory` is refused at ingress
as a contract violation, like a provider-authored `MembershipGeneration`:
an entry outside a walk would be a baseline observation no walk vouches
for. A live `Change::Observed` is not refused: it is a comparison hint for
ids the consumer already holds and confers no row, edge or sweep authority
(`reference/types.md`, "Stream vocabulary"), so the live driver forwards it
under the cycle's own fences like an `ObjectChange`.

The entry is an observation at walk time, and the engine makes no
freshness claim about it. This was argued and rejected: a publication
journal under the delivery lock can prove that no batch naming an id was
published between a walk's open and its page's send, but it orders
envelopes, not reads. A consumer that hydrates an id from an earlier
`Updated` after the walk read the same id holds state newer than the
entry, and nothing the engine sees records that; a resumed provider
traversal (Graph `nextLink`) carries no freshness at all. So the contract
is the consumer's:

- For existence the entry means what `Created` means: the id existed when
  the walk read it, and a known id must be tolerated.
- Seeding rows and membership edges directly from entries is sound only
  where the consumer itself tracks the writes that can conflict on those
  keys while the baseline is built - live changes, hydrations, and
  removals that met no row. "The store holds nothing for this scope" is
  not that condition: a live `Destroyed` applied to an absent row leaves
  the store empty, and a later stale entry would then insert a ghost.
- Otherwise the entry is a hydration hint. Where
  `InventoryEntry::differs_from` finds the consumer's stored projection
  equal, the read this hint alone would trigger can be skipped; equality
  proves only that the observations match, not freshness, and never
  clears an invalidation from elsewhere. `fingerprint.flags_hash` is a comparison value, not flag
  state.
- Every edge written from `memberships` honours the membership's
  installed identity generation, like every other edge write.
- Fields a provider leaves empty are absent observations, never a
  clearing of a known value (IMAP inventory, for example, fetches no
  `References`). Which fields are immutable for a given id is a provider
  property, not a property of this type.
- An id named both as an entry and as a removal on one page carries no
  ordering between the two: the layout (entries first) is not evidence
  that the removal is newer.
The `Account` handle that can do so lives behind `slot.current`
(`ArcSwap<Arc<dyn Account>>`) and is otherwise private, so `SyncEngine`
exposes a read-only passthrough cluster as the consumer's single door
to hydration:

- `get_stream(account, ids, projection)` -> `Account::get_stream`. The
  primary entry: streams `ItemOutcome<HydratedObject>` for a stream of
  ids at a chosen `Projection`.
- `message_hydrate(account, id, projection)` -> `Account::message_hydrate`.
  One parsed `Message` at a `HydrationProjection`.
- `thread_hydrate(account, thread)` -> `Account::thread_hydrate`.
- `open_raw_rfc822(account, id)` -> `Account::open_raw_rfc822`. Verbatim
  server-assembled MIME octets.
- `open_blob(account, handle)` / `open_blob_range(account, handle, range)`
  -> the matching `Account` blob openers.

Forwarding has these properties:

- **Always-live handle.** Every method resolves through the private
  `live_account` helper, i.e. `ArcSwap::load_full`, so a hydrate issued
  after a `RestartAccount` reopen runs against the freshly-installed
  connection, never a stale snapshot the consumer cached. This is the
  same discipline the spawned workers follow on their hot paths. The
  forwarded methods return `'static` streams / futures that capture
  their own internal `Arc` clones, so they outlive the short-lived
  handle resolved per call; an unattached account yields
  `Error::AccountNotAttached` up front.
- **Explicit forwarded surface.** The hydration cluster is read-only,
  but sibling direct passthroughs also expose writes, including
  `send_message`, `container_delete`, `contact_delete`, `filter_create`,
  `set_starred`, `move_thread` and `delete_thread`. Forwarding individual
  methods keeps handle resolution engine-owned; it does not make the
  mutation pipeline a chokepoint for every write. Cursor and push
  driving stay engine-owned.

These consumer-driven calls, including the direct write passthroughs
below, do not pass through the `Scheduler` / `BudgetGate`, honour engine
pause, or consult or record engine throttle holds. A rate-limit error
returned by a direct call therefore does not install a hold for engine
polling. These calls use the live protocol client and its own transport
controls; those controls do not provide engine admission or coordinate
the engine's throttle state. A directly returned `RestartScope` also queues
best-effort recovery against the scope observed on receipt. The caller
still receives its original error, and a cursor replaced before dispatch
keeps its own position.

Alongside the read-only hydration cluster, the engine forwards sibling
**direct passthrough** clusters that resolve through the same
`live_account` discipline and forward 1:1 to the matching `Account`
method, inventing no new semantics: object-level mutation conveniences,
compose / draft, container read + CRUD, the **contact** cluster
(`address_books_list`, `contacts_list`, `contact_get`, `contact_create`,
`contact_update`, `contact_delete`, `directory_search`,
`directory_groups_list`, `directory_group_expand`), the
**server-filter** cluster (`filters_list`, `filter_create`,
`filter_update`, `filter_delete`, `filter_validate`) - whose supported
model a consumer reads off `capabilities().filter_rule_shape` and
`capabilities().pim_methods` before dispatching - and the **settings**
cluster (`identities_list`, `identity_update`, `vacation_get`,
`vacation_set`, `quota_get`), whose per-method support a consumer reads
off `capabilities().pim_methods`. Each mirrors the
`Account` trait's argument shapes but takes `account_id: &AccountId` and
returns the engine `Error` (the trait's `AccountError` folds in through
`?`); an unattached account yields `Error::AccountNotAttached` up front.
These are single-op conveniences and reads, so - like the container /
compose clusters - they deliberately bypass the idempotency / read-back /
recovery pipeline that guards the volume mutations.

## Scheduler + budget

**`Scheduler`, `ConcurrencyBudget`, `SchedulerConfig`, `MutationConfig`,
`LiveSupersedes`, `BackfillCheckpointWriter` and `mutation::fanout` stay. Do not
delete them.** All seven were removed in one commit on the reasoning that nothing
in this workspace wired them, and restored at the repository owner's instruction.
This is a library crate: its consumers are outside the workspace by definition,
so a workspace-wide grep establishes nothing about who uses a published item, and
"documented as deliberately unwired, with no dated plan" describes somebody's
plan rather than evidence of abandonment. Where one of these reads as unfinished,
the fix is to finish it rather than drop the published surface. Removing or
renaming any published item here is the
owner's call; the standing lessons in `AGENTS.md` carry the full account.

`Scheduler` is a strict-priority gate (not an executor) with four
lanes: `Foreground` / `Normal` / `Background` / `Bulk`. Starvation
guard forces a lower-lane pull after a configurable threshold of
consecutive higher-lane pulls (`SchedulerConfig::starvation_floor`,
default 64). A configured value of zero is floored to one, so lower lanes do
not leapfrog higher-priority work on every pull. `scheduler::priority::PriorityLanes<T>`
owns priority indexing, bounded FIFO lanes, visit order and starvation accounting
for both submitted work and admission. Each path has its own queue and grant
history; sharing the mechanics does not let consumer work spend engine admission's
floor. After the floor, Bulk precedes Background; if neither is eligible, the
next higher-lane grant starts a fresh count. Inspections and empty selections
never spend a grant. This keeps starvation relief tied to actual service, as a
user waiting for background work expects.

Lane selection combines account priority and work kind for both admission
and submitted work items. Live polls, push reconciliation and mutations retain
the account lane. Backfill partitions, backfill barrier walks and deferred
inventory use `WorkKind::Backfill`: Foreground and Normal accounts run this
work in Background; Background and Bulk accounts run it in Bulk. Live sync
and backfill share the sync budget class, so an older backfill waiter cannot
reserve its own acquisition ahead of a later live poll. The starvation guard
still applies, and running work is not interrupted. A stream that releases
its permit under queue pressure readmits as the kind it was first admitted
as (`StreamAdmission::kind`), so a deferred inventory walk does not come back
in the live lane.

The mapping is `bifrost_types::WorkClass::priority` (`WorkKind::class`), the
same rule `bifrost-net` ranks HTTP requests by, so the engine's lane and the
transport's queue position agree. The engine opens every account through
`ClassedAccount`, whose operations run as the class installed when the engine
constructs them, else `Live`. Backfill partitions and deferred inventory walks
install `Backfill` around the walk; the passthrough doors (`message_hydrate`,
`open_blob`, the direct mutations and the rest) construct their operation as
`Interactive`, which ranks ahead of all engine work in net admission and may
use its reserved unit. Mutations submitted through the bulk pipeline run as
`Live`, at the account lane.

`LaneQueue` is bounded (default 1024 items, configurable via
`EngineConfig::lane_capacity`). Standalone queues can select either
`LaneShedPolicy`: `DropOldest` evicts the head and `DropNewest` rejects the
incoming item. Both increment the queue-local counter and emit a `warn!`.
Production scheduler work-item queues use the same bounded lane primitive with
`ShedOldest`; `EngineConfig` does not expose a selector. The scheduler keeps
those queues private and exposes their depths. The same capacity bounds the separate
admission queues used by engine work; admission overflow refuses the incoming
request and does not increment a shed counter.

`BudgetGate` exposes two semaphores per account (sync + mutation)
plus global caps. Acquisition takes the per-account permit first and
the global permit second, so a waiter parked on a busy account cannot
consume global capacity needed by another account. The account pools,
registration state and forgotten-account tombstones share one mutex. This
keeps lazy creation, registration and forgetting ordered: registering an
active account preserves its pools, forgetting retires them and cancels pending
acquisitions, and a later attach explicitly creates fresh pools. A tombstone
prevents a stray acquire after detach from lazily recreating the account's
semaphores. `ConcurrencyBudget::validate` requires `per_account >= 2`
and a mutation share that leaves at least one real sync permit; the
gate no longer masks a zero split by granting an extra permit. Its public
constructor still floors the global semaphore at one permit, because direct
construction bypasses builder validation and must not create a permanently
blocked gate from `global: 0`.

`Scheduler::pull` stays synchronous and non-blocking, returning
`Option<WorkItem>`, so a consumer can ask whether work is available without
committing to a wait; `pull_next().await` is the waiting form and wakes
directly from `submit`, and `try_pull` is a name-symmetric alias of `pull`.

**Admission is a separate path from `submit`/`pull`.** `Scheduler::admit`
queues the request in its own four priority lanes and a single dispatcher task
grants it a `BudgetPermit`, held for the complete protocol operation. The
ordering constraint is the whole point: a request is dequeued only when its
budget can actually be granted, so nothing ever parks on the semaphore itself.
Two properties follow, and neither survives an implementation that hands the
waiter to `BudgetGate::acquire` directly:

- A blocked request counts against `lane_capacity` for its entire wait.
  Requests parked in the semaphore's queue are invisible to the lane bound,
  which makes the bound vacuous.
- A `Foreground` request that arrives after a queued `Background` one still
  runs first. The semaphore's own order is arrival order, so preemption is
  lost the moment a request reaches it.

The dispatcher races one acquisition per distinct `(account, kind)` class
present in the lanes rather than only the head class. A single-head dispatcher
blocks the whole engine behind one account whose per-account sub-pool is
exhausted, which is exactly the cross-account starvation the per-account layer
exists to prevent. It re-plans when a strictly more preferred lane gains work
or when a class appears that it is not already racing; an arrival that changes
neither does not restart the in-flight acquisitions. `admission_snapshot`
reports the waiting depths.

Every wire path is admitted: poll and push change drives, backfill partitions,
the backfill operator-barrier writer query (admitted separately, so a large
scope never holds one sync permit across its whole multi-partition walk),
mutation attempts, the mutation READ-BACK guard (which runs after the attempt
loop released the campaign's permit and would otherwise hydrate unbudgeted),
and deferred inventory fusion. A change drive enters
`CursorRegistry::with_drive` before requesting admission: the scope lease owner
may queue for budget, while the other producer waits for the lease without a
scheduler permit. This keeps duplicate poll and push work from occupying scarce
permits while unrelated scopes need to sync. The permit and lease are released
before recovery handoff and cadence sleeps.

`admit` returns `Error::Admission(AdmissionFailure::LaneFull { .. })` when its lane is at capacity - the incoming
request is refused rather than displacing an older waiter. Repeating work paths
use `engine/drive_start.rs::DriveStart` to retry that refusal internally after
`ADMISSION_RETRY` (one second), releasing activity while waiting and observing
shutdown and boundary changes. This engine pressure consumes no provider retry
budget and does not use poll cadence or skip the push scope.

`Scheduler`, `BudgetGate`, and their configuration are publicly re-exported now
that the engine uses them, and `SyncEngine::scheduler()` hands out the live
handle.

## Control

`SyncControl` carries the priority hint, bandwidth-observed
counter, pause/resume token, and the boundary channel.
`pause().await` and `checkpoint_now().await` return
`Result<DurableCheckpointSet, AccountError>`. The set contains one latest
durable checkpoint per change scope and per backfill partition, and is empty
when an idle account has never produced one. A lane's snapshot is its latest
COMMITTED acknowledgement write in writer order, with no comparison of
publication tokens: the writer is serial and the store overwrites a lane's row
on every committed write, so an older publication whose acknowledgement really
wrote (a superseded publication's folded boundary) is what the store holds. A
prior attachment's receipt never writes a position, so it never reaches the
snapshot.
An acknowledgement answered `AlreadyPersisted` wrote nothing and releases its
broadcast without touching the snapshot. The snapshot moves before the
broadcast is released, and quiescence publication writes only the generation
and flag (never moving the generation back), so a waiter never reads an older
copy of the checkpoints. What `pause` promises is a subset of the rows the
store still holds: never a row that is gone, possibly not every row that
survives. A consumer handed progress that no longer exists trusts mail it never
got; one handed less resynchronises more. So only acknowledgement writes ADD
to the snapshot, and the writer paths that delete or replace rows outside the
acknowledgement path REMOVE the lanes they touch, before their store await,
since a pause can find the account quiescent while that write is in flight: a
lineage begin (the scope's backfill lanes, and its change lane when it deletes
the change cursor, `SyncControl::forget_scope_durable`); a scope reset (the
change lane, plus the backfill lanes on a deletion or when it carries a loss);
an account clear (everything, `forget_all_durable`); the orchestrator's
discard (backfill lanes, after its stamp check so a stale one leaves the
replacement alone); a backfill read that settles an owed purge; and a
consumer's own `persist_backfill`, which replaces a partition and may compact
its siblings and was never broadcast, so its lanes are dropped rather than
announced (`forget_lanes_durable`). A removal whose write then fails leaves a
surviving row omitted until the lane's next committed acknowledgement. Not yet
instrumented, so the snapshot can still name a row they removed: the
acknowledgement path's own discard and purge settles, sibling compaction by an
acknowledged write, establishment, reattach provisional writes and rollbacks,
and the deletes made when the ledger cannot load. `DurableCheckpointSet::new`
normalizes to one entry per lane, keeping the last, so a repeated lane is not
representable; equality is order-insensitive and symmetric, which a one-way
containment check over a duplicate-bearing vector is not. `SyncControl` tracks active stream
operations plus every broadcast
checkpoint awaiting a consumer ack. A boundary waiter resolves only
when activity reaches zero and that pending set is empty. This gives an
idle account a completion source without claiming safety while a batch
is still in flight. `pause` and `checkpoint_now` put their boundary request
in force BEFORE opening the generation their waiter accepts, so every idle
observation in that generation was made against a boundary that already
refuses new work: a publisher that read the new generation checks activity
after the install, and any registration that saw `Run` was counted before it.
Opening the generation first let an idle observation made while the boundary
still read `Run` certify the request while work admitted by that `Run` ran.

Every producer registers its checkpoint and its coverage claim as ONE
publication BEFORE broadcasting the batch, and retracts it with
`retire_publication` when the send reached no numbered receiver. Three
registration doors exist, all fence-checked against the scope:
`SyncControl::publish_checkpoint_if_fence` (an inventory page's checkpoint
with its claim), `publish_walk_marker_if_fence` (a completion marker, which
also stamps the walk's undelivered watermark into the receipt so the writer
can ask at acknowledgement time whether the walk is still whole), and
`publish_live_checkpoint` (a report-less live change checkpoint, admitted
only while the drive's lineage holds). Registering after the send would let
a consumer that acks in that window strand an entry no ack can match,
and registering the two halves separately would let a publication exist
with only one of them.

An entry leaves the pending set by one of these, and every broadcast hits
one of them:

- After `persist_ack_request` answers `Committed`, the writer settles the
  replay watermark and announces the checkpoint under the lane retirement
  registry lock before releasing the publication. A retirement registered
  before bookkeeping suppresses the snapshot, watermark, completion evidence
  and provisional promotion. The writer still releases the publication and
  answers `AckOutcome::Durable`. That answer certifies the store commit and
  the lane can already have retired by the time the answer arrives.
  `record_checkpoint(checkpoint, lane_generation)` is a value-identified
  form for callers that hold only a checkpoint, and answers whether it
  announced. A standalone control (never bound to a store) announces
  unchecked. On a control an attachment owns it needs the lane authority a
  writer announcement has: `None` is refused, and it announces only while
  the retirement registry admits the lane and the store reports that lane
  generation, under the registry lock. A retired or retiring lane, a store
  that cannot answer and an ended attachment all refuse. Not closed, and
  not closable by a value: a current-generation checkpoint older than one
  committed since still announces over it, and the value release can match
  another outstanding broadcast with an equal checkpoint; an attached
  consumer holding the token acknowledges instead.
- `release_acknowledged`, when `persist_ack_request` answers
  `AlreadyPersisted`: the lane's watermark already covers this
  publication under the same lane generation. An earlier acknowledgement
  wrote it or acknowledged a later publication that superseded it. The
  writer checks that the generation is still current and has no owed
  retirement. It releases the entry without writing a row or changing
  the snapshot. The same answer covers a change acknowledgement with a
  chain position whose stored row, read before the claim lookup, is that
  position (an earlier attempt landed with its reply lost: nothing of the
  receipt is ingested again) or a deeper one of the same chain (a retry of
  an older acknowledgement after a newer one committed: no row is written,
  which would rewind the scope, and the receipt's evidence is committed
  with the ledger alone). The row counts only when nothing can still remove
  it (no provisional row, no owed change-lane purge or retirement). A row of
  another chain counts as deeper only when this attachment's drive restarted
  onto that chain, directly or through further restarts, from the receipt's
  chain in the same lane generation: a live drive stepping past changes no
  numbered receiver took records the new rootless chain as the old one's
  successor (`PendingCoverage::record_chain_successor`) before the new
  chain's first receipt is minted, so a retry from before the restart is
  answered durable and writes nothing. The edge orders resume positions
  only; it is not descent (a successor's saved receipt is still not adopted
  across the gap) and not evidence that the stepped-past page was
  delivered. Any other chain (a prior attachment's row, a seed, an external
  replacement, a fusion terminal) orders nothing and is written as before.
  An End splice superseded this way keeps its existing answer: the chain
  change invalidates its continuation key, so it is `RebaselineStale` and
  the demand waits for a fresh sweep.
  The consumer sees `AckOutcome::Durable` for both this and
  `Committed`.
- `retire_publication`, fired when the ack was processed but produced
  nothing durable (store write failed, the writer could not load its
  ledger to attempt one, or `persist_ack_request` answered `Withheld`
  for a completion sentinel over open debt - that arm may still have
  written the ledger, never the sentinel row; in every case only after
  the request passed its request-only validation, so a receipt naming
  a sibling retires nothing) or when no numbered receiver
  received the batch. The entry stops gating waiters - it is no
  longer in flight - but the durable snapshot is NOT advanced, and
  the consumer learns of a failed write from `ack`'s own
  `Result`. Leaving it pending instead would wedge every later
  `pause` / `checkpoint_now` on the account for the process lifetime.
- Receiver departure (`ChangeDelivery::depart`) retires published backfill
  batches no remaining receiver can reach, releasing their boundary waits.
  It also disturbs open establishment windows and voids their change
  publications. Ordinary live change publications outside those windows
  are outside the departure sweep.
- Supersession: a newer broadcast on the same LANE replaces the older
  one, folding its coverage claim in. A lane is one scope's changes
  stream, or one backfill partition of one scope. The shared per-scope
  drive lease makes polling and push reconciliation one sequential
  producer, while `ScopeToken` generation matching prevents duplicate
  poll tasks, so acking the newest checkpoint proves the earlier ones
  from that producer are durable too. Sibling backfill partitions are
  deliberately NOT one lane: they run concurrently and neither subsumes
  the other. This bounds the set by the account's scope and partition
  count instead of by how many batches a consumer left unacked, and lets
  a consumer that acks coarsely (persist N batches, ack the last
  checkpoint) still reach a boundary. The writer releases by
  publication identity rather than by lane or by checkpoint value, so
  acking an OLD checkpoint never retires a newer outstanding one.

The mutation pipeline records counters, not checkpoints; it does
not call `record_checkpoint`.

`bandwidth_observed` is fed by the optional bandwidth-feed task
spawned in `attach` when `SyncEngineBuilder::with_bandwidth_meter`
was set; the task polls `BandwidthMeter::account(id).observed_bps()`
once per second and calls `control.observe_bandwidth(bps)`.

`Control` itself (the trait defined in `consumer.rs` and exported by
`bifrost-sync`) is dyn-safe; `SyncControl` is the engine's concrete implementation.
Boundary, priority, bandwidth-cap, and checkpoint watch senders use
`send_replace`, so their canonical snapshots update even when no
receiver is alive.

Boundary writes from `SyncControl` are compare-and-set, not blind
writes:

- `checkpoint_now` installs OR JOINS the `CheckpointNow` latch in one
  atomic step (`Boundary::request_checkpoint`, which hands back a
  `CheckpointLatch` hold), before opening its generation. The first
  request installs it and records the request it displaced; a request
  overlapping one already in force joins that installation instead.
  The latch stays in force until its last holder leaves, and only that
  holder restores the displaced request, so the first waiter to finish
  cannot reopen admission under a second one still waiting for its
  quiescence. Every other boundary write (`set`, `set_unless_stopped`,
  so pause, resume, stop and auto-pause) takes the value away from the
  installation under the same lock, and a hold whose installation was
  taken away restores nothing: an interleaved pause, stop, or resume
  wins, and an old hold cannot clear a later request's latch. A resume
  still overrides a waiting checkpoint, as it overrides a pause. A plain
  write of `CheckpointNow` itself is unowned and stays until another
  write moves it. The hold is released on every exit from the wait: the
  checkpoint landing, the watch channel closing under the waiter, and
  the caller dropping the future mid-await. A latch left installed is
  not cosmetic - `wait_until_running` reads `CheckpointNow` as
  not-running, so backfill, deferred inventory, and `restart_account`
  would park until some unrelated write moved the boundary. Every write
  goes through `Boundary`; it hands out no raw `watch::Sender`, since a
  write that bypassed the latch's lock would break the ownership it
  tracks.
- `Stop` is terminal for consumer-driven writes and engine auto-pause
  (`Boundary::set_unless_stopped`, used by `pause` / `resume`,
  `SyncEngine::resume_account`, and recovery's auto-pause, and
  refused outright by `request_checkpoint`). A pause written over a
  detach's `Stop` parks the workers instead of letting them drain,
  and `detach` then waits out its whole timeout. `Boundary::set` is
  still the unconditional primitive the engine's own teardown uses.

## Inventory coverage

Inventory answers a question no other stream does: what did the enumeration
PROVE about the objects it walked past? The rule is

> Any accepted inventory progress checkpoint must certify that every provider
> result before that checkpoint was either materialized as an `InventoryEntry`
> or proved irrelevant to the inventory snapshot.

A checkpoint advances a cursor past everything behind it, and the changes
stream only reports SUBSEQUENT changes, so an object a walk skipped without
recording becomes permanently invisible to that account. Making the failure
visible to a consumer does not fix that; the checkpoint has to carry the
unresolved obligations with it, atomically, or not advance.

Inventory therefore has its own envelope (`InventoryEvent`, not `SyncEvent<T>`)
in which every checkpoint-bearing `InventoryBatch` and the terminal
`InventoryCompletion` carry an `InventoryCoverageReport`. Coverage rides
checkpoint-bearing BATCHES, not only the terminal completion, because Graph and
`BackfillRunner` both advance per page - waiting for `Done` would let a page
checkpoint become durable across a gap it never declared.

### Report and ledger are different things

`InventoryCoverageReport` (in `bifrost-types`) is one account's observation about
one enumeration of one region. `DebtLedger` (in `bifrost-sync`) is what the
engine has concluded after folding every ACCEPTED report, every operator
decision, and eventually every repair result together. Calling both "coverage"
hid the seam, and the seam is where the mistakes live: the account reports
evidence, the engine owns retry and acceptable-loss policy, and no protocol crate
constructs ledger state. `DebtLedger::ingest` is the single exhaustive path in.

### A report names its extent

A completeness claim is only meaningful about a stated region, so every report
carries a `CoverageDomain`: scope, a semantic `CoverageCoordinate`, and a
`SnapshotIdentity`. The coordinate is deliberately NOT the durable `Partition`
key - that key names an execution unit and indexes resume state, and says nothing
about what range of objects the unit covered. Repartitioning makes the difference
concrete: debt raised under a `30d..90d` window is covered by the union of
`7d..60d` and `60d..180d` and by neither alone, and an opaque key comparison sees
three unrelated strings.

`CoverageDomain::covers` answers conservatively, because a wrong `true`
discharges debt nothing re-read (silent loss with a proof record attached) while
a wrong `false` only leaves a scope degraded until something wider covers it. Two
rules with teeth: a UID range does not cross a UIDVALIDITY change, and PAGE
RANGES ARE INCOMPARABLE ACROSS SNAPSHOTS - page 500..1000 of a later walk may
hold entirely different objects, so repeating the coordinate proves nothing
unless both reports observed the same snapshot. Two walks that cannot name their
snapshot are never the same snapshot, which is why `SnapshotIdentity` comparison
is `same_snapshot_as` rather than `==`.

Discharge needs BOTH a generation not older than the debt's AND a covering
domain or union of domains. Generation alone stops a stale report overwriting
newer state; it proves nothing on its own, because a newer partial walk is still
partial. The ledger retains only proofs that can still contribute to an open
obligation or barrier, as judged each time `record_proof` runs: it reconsiders
every retained proof and drops those with no eligible open target. Proofs
older than newly-raised debt cannot discharge it, and proofs whose
load-bearing debt has closed are dropped by that pass, bounding the durable
hot-path history without forgetting a partial union still in progress.
Between passes a dead proof can stay retained; see Ledger compaction for why
repair does not prune.

### Proof and policy are separate axes

`ProofStatus` is what the system knows (`Unresolved` / `Discharged`).
`EntryPolicy` is what it will do (`Automatic` / `OperatorBlocked` / `Waived`).
Barriers have `BarrierPolicy` (`Undecided` / `OperatorBlocked` / `Waived`):
they have no automatic repair attempt counter or lineage budget. Both waiver
variants retain an `OperatorId` and signed `UnixSeconds`; all historical
identity strings and i64 timestamps remain representable. `DebtLedger::waive`
converts the operator input once at the ledger boundary.

Collapsing them is the mistake the split exists to prevent. A waiver is accepted
loss, NOT proof that anything was materialized or proved irrelevant, so a waived
obligation stays `Unresolved` forever - what changes is that it stops blocking
automatic completion. Otherwise no audit, and no later walk, can tell proved
coverage from loss somebody agreed to live with.

**No local counter may produce `Waived` or `Discharged`.** A retry budget
expiring is evidence that automatic work is not helping, which is
`OperatorBlocked`: still visible, still blocking, still manually retryable. Only
an operator waives, through `SyncEngine::waive_obligation`, because only an
operator can decide what loss is acceptable. Waiver targets ONE occurrence by
`ObligationKey`; waiving a failure CLASS would authorize every future instance
sight unseen.

### `Object`, `Region`, and the barrier

`InventoryObligation` splits `Object` from `Region`. An id-less provider result
must not become an `Object` with a synthetic id: an absent id may mean one
malformed object, a schema mismatch affecting many, a truncated page, or a
response that cannot be correlated with pagination at all, so naming it a
single-object loss claims knowledge the walk does not have.

A `Region` declares its `RegionRecovery`: `DurableReplay { token }` or
`CheckpointBarrier`. Two variants, not three. A finite-horizon token - "this page
link works for another thirty minutes" - is not durable coverage, because the
engine cannot guarantee repair before a deadline across crashes, offline periods
or operator blocking; at the moment the checkpoint is considered it has exactly
the same safe disposition as no token at all. Converting a perishable
continuation into a durable artifact is the ACCOUNT's job, done before it hands
the obligation over. `CheckpointBarrier::transient_replay` is diagnostics only,
deliberately a field rather than a variant so no scheduler can read "not expired
yet" as permission to advance.

**A barrier taints the walk.** Refusing one checkpoint is not enough - the next
page's checkpoint or the terminal delta link would leap the same region. So the
batch's items are still delivered, its `PageCheckpoint::Withheld` position is
not taken, and the walk stops. A front end takes a position only through
`PageCheckpoint::accepted(crossed)`, where `crossed` is the writer's answer to
whether an operator waived every barrier, and it terminates a page or
completion whose variant disagrees with its coverage as an `Account` contract
violation. Checkpoints accepted EARLIER in that walk stand: each certifies a prefix
ending before the barrier region begins. Barriers do not become ledger debt (no
cursor advanced past them, so there is nothing durable to hang debt off); they
are recorded as `BarrierIncident`, which is what gives a restart its memory and
an operator something to waive or block. `InventoryFusion` and
`BackfillRunner` both make this decision through the shared `InventoryWalk`
state, including a barrier carried by terminal `Done`. `InventoryWalk::judge`
orders waived-barrier crossing and incident recording through the writer, tracks
whether the walk is degraded, and returns `PageVerdict`. A store refusal is
logged in this shared path and fails either front end before forwarding or
announcing the barrier. The incident's `resume_from` records the last
checkpoint the walk accepted before the barrier, if any; a resumed fusion
walk starts with the acknowledged position it was admitted from, so a barrier
on its first page names that prefix (the seed grants no completion proof,
which stays withheld from resumed walks). It is an observed
position that may precede consumer acknowledgement. Later walks resume from
durable checkpoint rows. The backfill front end therefore never mints or publishes a positional checkpoint
for a refused page.

**A barrier's identity is its key; everything else is the latest observation.**
`DebtLedger::record_barrier` is idempotent per `ObligationKey`: a re-hit wall
never adds a second incident and never touches `policy`, the operator's decision
about that key. Every other field - `generation`, `domain`, `failure_label`,
`evidence`, `resume_from` - is refreshed together from the newest incident,
because readers pair them. `record_proof` clears a barrier when a proof at least
as new as its `generation` covers its `domain`, and `completion_permitted` /
`scope_has_blocked_barrier` gate on `domain.scope`; an earlier revision refreshed
the generation but kept the first domain and label, so a proof over the old
ground at the new generation could clear a wall that had moved, and an operator
saw one observation's label beside another's evidence. Pinned by
`re_recording_a_barrier_refreshes_domain_and_label_with_generation`.

**A barrier stops the SCOPE walk, not only the partition that hit it.** Every
later partition or page window would carry a checkpoint certifying a prefix that
crosses the blocked region, so stopping the partition alone reproduces the loss
one layer up. The backfill orchestrator therefore does not sequence partitions
itself: `ScopeWalkDriver` (`backfill/scope_walk.rs`) hands out the next partition
and folds each `BackfillPartitionOutcome` back in, and a walk whose outcome
carried `ScopeWalkStep::StopScopeWalk` produces no further partition. Both plan
shapes - the fixed partition set and the open-ended page walk - go through it,
and the completion sentinel is withheld for the scope.

**An incident the store refused is not an incident.** `record_barriers` returns
the writer's inner result, and BOTH front ends refuse to announce a barrier they
could not persist: the backfill partition fails (the scope stays `Pending` and
the walk is retried), and the fusion walk returns the error instead of
`NoCursor`, so establishment retries under its ordinary error contract.
The writer commits the staged incident only after the ledger write succeeds,
so a refusal also leaves scope blocking and later ledger writes unaffected.
Accepting the failure would announce a barrier that a restart forgets, leaving
an operator with no durable object to block or waive. A writer that is GONE
(detach, shutdown) is a different case and is not a failure - there is nothing to
persist to and nothing to retry against.

At a barrier hit, both inventory front ends ask the account writer whether
EVERY barrier in that report is waived. The writer decides against its current
ledger, so a waiver or block racing the walk is ordered by the single writer.
The live incident owns crossing permission and supplies the waiver's operator
and timestamp. A retained entry supplies permission only after the incident is
gone, which allows cumulative reports to repeat an already accepted crossing.
An all-waived report is atomically converted into unresolved waived ledger
entries and persisted before the writer authorizes the crossing. One unknown or
unwaived key stops the whole report. A crossed barrier is accepted loss, never
proof, and the scope may then reach its completion sentinel. Blocking preserves
waivers on both records because an operator's accepted loss is terminal.

**A replaced walk records and crosses nothing.** `RecordBarrier` and
`CrossWaivedBarriers` ride no publication, so they carry the walk's own
`WalkStamp` (its scope and the scope fence it snapshotted at entry), and the
writer refuses either with `Error::Superseded`, ledger untouched, once a scope
or account reset has moved that fence. Accepting a stale barrier would park the
replacement walk at an incident about rows the reset deleted and ask an
operator to rule on it; an Outlook user who reset an account expects the reset
to stick. The backfill runner returns the `Superseded`, and fusion ends as
`Invalidated`, the way a fence-refused publication ends each. A report whose
domain names a different scope from the walk's is a producer contract breach
and fails the walk with `Error::Other`. A backfill walk's stamp also carries
its `backfill_floor`, the publication mint position when its attempt began. A
lost-page discard moves only the backfill receipt fence, so the floor is what
refuses a barrier from an attempt a discard replaced. That is reachable at
detach, which aborts the worker without joining it and then drains outstanding
discards. The comparison is by order, not equality. An unbounded discard burns
a fence above every id minted before it, while a ceilinged ack-path discard
fences one past an older walk's marker and leaves a later attempt current. A
retry takes its floor from its own discard's writer reply, so that discard
does not fence the retry. Fusion carries no floor.

An incident admitted before an account schema reset stays in the ledger the
reset keeps, as debt does. Writer order cannot tell "just before the reset"
from "long before it". The operator's block or waiver is a decision about the
account's mail that an engine-internal recovery does not revoke: a retained
`OperatorBlocked` incident keeps parking the scope's orchestrated backfill
until the operator waives it, the operator releases it, or a covering proof
removes it. The clear's staged ledger drops each incident's observed
`resume_from` position together with every owed deletion purge of either lane.

`SyncEngine::release_barrier` (`OperatorDecision::Release`,
`DebtLedger::release_barrier`) is the third operator door: it returns an
`OperatorBlocked` incident to `Undecided` without accepting any loss. A block
on a region that has since vanished (deleted mail, ids a schema reset
re-minted) otherwise had only the waiver as its way out, which declares loss
nobody has seen; an enterprise operator expects "look again" instead. The
release changes only the incident's policy, staged and persisted like the
other decisions. The incident stays and keeps withholding completion until a
covering proof removes it or a waiver accepts it; a walk that hits the wall
again re-records it under the same key and keeps `Undecided`. It answers
`false` with no write for an unknown key, an `Undecided` or `Waived` incident
(a waiver is never revoked) and a key naming only a debt entry: an entry's
block may be the automatic one an exhausted lineage budget sets, and re-arming
it is a budget decision, not a re-observation.

An `OperatorBlocked` barrier parks the scope's backfill BEFORE any wire work:
the orchestrator asks the writer (`WriterRequest::ScopeBarrierBlocked`) once
per scan candidate and, when blocked, records the park through
`BackfillScan::record_barrier_wait`, which sets the operator-blocked state
and advances the same retry schedule as a failed walk. A re-hit also requires
the writer to confirm the block before the orchestrator projects
`OperatorBlocked`. Users should see a retry for an undecided barrier and
an operator block only when one is in effect. The check runs on the single
account writer that
also owns every durable mutation, and the rescan tick is one second: without
recording the park, a blocked scope's retry deadline stays in the past and it
re-asks the writer every second for as long as the block stands. Recording it
puts the query on the same 5s-doubling-to-5min ramp, and a later waiver or
release lets the scope walk on the next elapsed tick.

Deferred fusion keeps a cursorless scope with a recorded barrier queued on its
own retry backoff. An operator-blocked incident parks provider work. Release
or waiver makes the scope eligible on its next attempt, with no detach
required. After rereading the durable lane, a walk that owes re-observation
starts from the beginning so its acknowledged terminal coverage can prove the
region. A resumed suffix alone cannot prove the missing prefix.

`bifrost-graph` reports its id-less-value case as `CheckpointBarrier`. The only
token at page granularity is a continuation of that delta session, dead as soon
as the walk takes its `deltaLink`, so recording it as repairable would create
debt nothing could ever discharge - silent permanent loss wearing a declared-debt
costume.

**Elsewhere, the scope converges DEGRADED rather than never converging.** A walk
that hits an unreadable but re-readable object records it and keeps going, so the
cursor establishes and the account enters its change stream. The alternative
considered and rejected was refusing every checkpoint after the first failure,
which is safe but never converges: one permanently-broken object would cost the
mailbox its entire backfill, forever. Declared loss beats permanent
non-convergence; SILENT loss beats neither. For a barrier there is no third
option that preserves both progress and coverage, which is exactly why the
operator waiver is load-bearing rather than a nicety.

### Publication identity

Coverage reaches the durable record through the per-account `PendingCoverage`
ledger, keyed by an
engine-issued `AckToken`. It cannot ride `Checkpoint`, which is a published
type crossing the broadcast channel and back through `ack`.

Keying by scope is unsound: two backfill partitions of one scope are in flight
together, and the second's report overwrites the first's. Keying by `Checkpoint`
VALUE is also unsound, because `Checkpoint: Eq` is value equality and never
promised to identify a publication:

- `BackfillRunner` counts materialized entries and explicit removals, so a page whose
  content was entirely unrepresentable increments nothing, and with no progress
  marker the next `BackfillCheckpoint` is byte-identical to its predecessor while
  describing a different boundary and a different report;
- inventory fusion publishes its final checkpoint twice, on the final batch and
  again on `Done`;
- a later walk can produce the same cursor bytes as an earlier one while proving
  different coverage.

`MultiplexerEvent::ack_token()` therefore exposes a restart-safe token to the consumer.
The token contains the immutable checkpoint lane and coverage receipt as well as
its compact numeric identity. A consumer persists the whole token beside the
batch. If the writer restarts before the acknowledgement of a change
publication, the new writer ingests the original claim's debt from the receipt
unless a fence refuses it, so degraded coverage is not silently discarded, but
it writes no position from it (the prior-attachment rule in the writer
section). A prior attachment's backfill receipt imports nothing.
`SyncEngine::ack(account, token)` accepts both checkpoint and repair tokens;
repair tokens intentionally carry no checkpoint because they advance no cursor.
The token's receipt and claim fields,
and all receipt-minting methods, are crate-private. `number()` exposes only
compact identity; `checkpoint()` exposes the immutable checkpoint for inspection.
The event's public scope and checkpoint remain diagnostic views; acknowledging
never takes them as input. Account writers bind the receipt to their account id
before any publication. A caller must supply that same account when
acknowledging; a foreign account token is refused before live claim lookup or
receipt replay, including after process restart. A position issued by a prior
attachment, change cursor or backfill row, is withheld by `SyncEngine::ack`;
a change position handed to the next attach can be adopted there (see "Saved
acknowledgements at attach").

`encode_ack_token(token, keys)` and `decode_ack_token(bytes, keys)` live beside
`encode_envelope` and `encode_ledger`. The application supplies an `AckKeyring`
of persistent 32-byte secrets, each with a one-byte id, and retains it
separately from batch storage for the whole token retention period. Tokens are
issued under the keyring's current key and name it by id; decoding selects the
key the token names. Rotation keeps the previous key in the keyring while any
batch signed under it may still need acknowledgement, so a secret rotation
does not force a resync. Ids are unique within a keyring and are not reused for
a different secret while tokens under the old one are retained. HMAC-SHA-256
authenticates the versioned framing before decoding; this protects stored
bytes, not against the application holding the key. The payload is not
encrypted. A token naming a key the keyring lacks is
`Error::AckToken(AckTokenFault::KeyUnknown)` (the id is an unauthenticated
selector, so this is "key unavailable", not proof of rotation, and is no reason
to discard the batch); a failed tag or malformed framing is
`AckTokenFault::Corrupt`; authenticated contents in a schema this engine cannot
read are `Error::SchemaIncompatible`.
The publication freezes its receipt after absorbing carried and superseded claims.
The standalone `PendingCoverage::supersede` operation updates only live claims,
not receipts already handed out, so it does not preserve that later fold across
a writer restart. Production publication uses the inline registration fold.
The token codec preserves report order and serializes each report's ingested debt
and proof through the ledger codec, including its error digest and repair target.
It does not reconstruct an operational `AccountError`: acknowledgement stores
diagnostics, not recovery advice. Barriers remain the walk's responsibility and
are not ingested by acknowledgement. Restored debt preserves existing operator
policy and retry history; restored proof stays on the staged ledger until the
checkpoint store succeeds, and a replay from a prior attachment never reaches
that write: at most its change debt is kept. Encoding does not grant permission to resume beyond an unreceived page. A repeated acknowledgement of the same
publication this attachment minted and settled is idempotent (one withheld or
whose write failed is re-evaluated); a prior attachment's change
token re-imports its debt each time it is replayed. A token whose receipt names the wrong lane is refused
without consuming any live claim. It is never defaulted to complete coverage.

Idempotency is carried by a per-lane watermark of the highest PERSISTED
publication, not by a record per acknowledgement. Within a lane publications are
sequential and supersession folds older claims into newer ones, so a persisted id
at or above the one being retried means everything it proved is durable. That is
one entry per lane - bounded by the account's scope count - where a tombstone per
acknowledgement grew for the life of the attachment, and unlike a fixed-size ring
it never forgets: a delayed consumer retry answers correctly however many
acknowledgements have landed since.

The watermark moves AFTER the store write lands, never before. A retried
acknowledgement of a write that failed replays from its receipt; it is never
reported already persisted for a checkpoint no store accepted.

Checkpoint registration, its coverage claim, boundary gating, supersession,
retirement and claim consumption are owned by that one
ledger, under one lock. The whole registration transition - carry-forward,
supersession lookup, removal, folding, and insertion of the survivor and its
boundary - is atomic, because two backfill partitions of one scope are in flight
together by design and any gap lets both leave a live entry for one key.

A publication's LANE is its supersession key and its acknowledgement key. Lanes
are one changes stream per scope, one backfill PARTITION per scope, and one
repair lane. The partition belongs in the backfill key: sibling partitions of a
scope neither subsume nor release each other. The public acknowledgement derives that lane from the token, so a checkpoint
publication cannot be consumed through the repair path. Internal claim lookup
also checks the exact checkpoint before consuming its live claim.

`retire`, `retire_publication` and batch `abandon` share one retirement
transition: remove the publication's boundary (including a subsumed registration),
carry its debt without clean proof, remove its claim and wake capacity waiters.
Lost delivery must not erase an outstanding obligation. Acknowledgement and
claim folding remain separate operations because neither capacity release nor
folding proves a durable checkpoint. Generation-specific quiescence publication
still belongs to `SyncControl`; a ledger-only retirement does not publish that
control notification.

Boundary release and retirement identify the publication, never the checkpoint
VALUE, for the same reason the claim does: equal values are routinely different
publications, and a value search reaches into a sibling that is still in flight.

Supersession FOLDS. When a newer publication
supersedes an older outstanding one for acknowledgement purposes, the survivor
absorbs the superseded claim; dropping it would stop the control path waiting for
the older checkpoint while quietly discarding its obligations. A consumer may
still acknowledge the superseded batch - it received it, and producers run ahead
of consumers - and that acknowledgement persists its checkpoint and admits only
the DEBT of the prefix it certifies (`ClaimLookup::Folded`), never its proof,
which rides the survivor. The debt cannot ride the survivor alone: the survivor
may never be acknowledged (a crash or detach right after this acknowledgement,
or a survivor whose send lost a race with delivery close and was retired), and
a position committed without the debt of its own prefix resumes the next
attachment past an object nobody recorded as missing. The debt comes from the
superseded token's own receipt, frozen after its registration's fold, in
either representation (a live claim or a decoded replay).
Every absorbed report keeps the generation of the walk that produced it, and
acknowledgement, replay, and debt carried by invalidation or a lineage change
use those per-report stamps. A claim-wide stamp let an older proof discharge
debt a newer walk observed, or made older debt require a newer proof than its
original observation warranted. `absorb` collapses adjacent equal
proofs only at equal stamps.
`DebtLedger::admit_folded_debt` admits the receipt's reports like any other
admission: every sighting they carry joins its key's entry (see "One entry,
many sightings" below), an absent key is inserted, and a discharged one reopens
whatever the stamps, because a generation is not an observation order (walks
overlap, and an imported receipt can stamp an entry above walks already issued)
and ignoring a real re-observation lets this acknowledgement commit a position
past an unrecorded gap. No sighting displaces another, so there is no
generation gate to get wrong: an older sighting in another domain stays owed
beside a newer one. The survivor's acknowledgement later ingests the same
reports through the ordinary path, so one observation can reopen an entry
repaired between the two acknowledgements, or refresh a revision a repair in
flight was bound to: a redundant repair, accepted over loss. Closing that
needs an identity for each admission (its origin publication) carried through
absorb, carry-forward and the token codec; a walk generation cannot serve,
because a later attachment can reissue a generation the durable ledger never
saw. Across partitions this is the only thing keeping partition A's debt alive
when B supersedes it.

#### One entry, many sightings

A `LedgerEntry` is keyed by `ObligationKey`, which owns identity, policy and
the lineage; what is owed is its list of `Observation`s, each one sighting of
the gap (domain, walk generation, repair target, error, revision). An entry
holding one domain could not owe a key seen missing in disjoint domains A and
B: the later sighting replaced the earlier, so a proof of B closed the key
with A never covered, and on the replay path an older sighting's domain
replaced a newer one's. Every single-domain rule loses somewhere: keeping the
old domain is the mirror loss, widening to `Full(scope)` lets an `ExactReplay`
of one region close the rest, and raising only the generation gives a repair's
proofs the new stamp over the old domain.

- Every admission (ingest, acknowledgement replay, folded admission, a crossed
  barrier) merges into the list. A sighting with an equal domain AND an equal
  repair target is the same evidence and coalesces, keeping the newer stamp;
  anything else is held beside it. Value-equal domains with different targets
  stay apart, because two unnamed snapshots compare equal while denoting
  different pages. Every admission stamps a fresh revision, even when it
  coalesces at the same stamp: neither a generation nor a target names one
  sighting, and a negative result read before a re-sighting must not close it.
  A provider that rotates its repair token per walk grows the list until a
  proof or the repairs drain it.
- A covering proof closes each sighting it covers at that sighting's own
  generation; the entry discharges when none is left.
- A crossed barrier merges the removed incident's sighting as well as the
  crossing's, so a delayed crossing stamped older than the wall cannot let a
  proof the wall could never have cleared close the debt.
- The entry's `generation` is a high-water of every sighting merged since,
  kept across partial closes and reopens. It gates nothing; it keeps
  `latest_generation`, which seeds proof ordering after a restart, and the
  compaction audit from losing a stamp the ledger once held.

### One atomic transition

`CheckpointStore::apply_transition` advances the checkpoint and writes the
resulting ledger together under the attachment fence. They cannot be two calls: checkpoint
first loses the debt, ledger first records debt for progress that never
committed. `put_change_cursor` / `put_backfill` remain as conveniences for writes
that carry NO coverage report, and they read the ledger and write it back
unchanged - "this write says nothing about coverage" means the debt survives, and
emphatically not that coverage is complete. An earlier revision had a convenience
of exactly that shape stamping `Complete` on every write, which is how a durable
record ends up certifying coverage nothing proved.

Two mutations have no cursor to ride: a barrier incident (nothing advanced, by
definition) and an operator decision. Both go through the account writer and
persist the writer-owned ledger without a checkpoint transition.

The writer loads its authoritative ledger before dispatching its first request.
A failed load refuses ledger-dependent requests with a store error and retries
on the next request; it never substitutes an empty ledger. Cursor-only reads
remain available, and an unavailable barrier-policy query conservatively parks
work. No publication claim is consumed while the ledger is unavailable.
Operator waive and block decisions mutate a candidate ledger and adopt it only
after persistence succeeds, so a failed decision cannot leak into a later write.

Claims are applied when the CONSUMER acknowledges, never when the account emits.
An unacknowledged report may describe entries the consumer never persisted, so it
cannot prove anything. The one exception is `ingest_debt_only`, used for a
backfill partition's terminal summary, which has no checkpoint of its own: it
records obligations but never proof, because over-reporting debt costs a degraded
scope while under-reporting it costs objects nobody sees again.

### Sentinel eligibility is decided by the writer

`BackfillRunner` reports `complete` per partition, but that flag is NOT
authoritative for the durable sentinel. Debt from a sibling partition can be
acknowledged after the runner decides and before the sentinel reaches the writer,
and the sentinel makes the next attach skip the walk entirely - so writing it
over an open obligation converts a declared gap into a permanent one. The writer
therefore evaluates `DebtLedger::completion_permitted` against the ledger AS IT
STANDS at the moment it processes the sentinel acknowledgement, and withholds the
marker if the scope owes anything unwaived. The consumer's acknowledgement still
succeeds; the marker simply does not become durable, so the next attach re-walks.

A withheld sentinel is NOT reported as a durable checkpoint. `persist_ack_request`
answers `Committed`, `AlreadyPersisted` or `Withheld`, and the withheld arm skips both
`PendingCoverage::settle_checkpoint` and durable snapshot publication,
RETIRING the publication instead - the same treatment a failed store write gets.
Settling would let a retried acknowledgement answer `AlreadyPersisted` for a row
the store never accepted, and announcing would put the backfill-complete boundary
into the `DurableCheckpointSet` every later `pause` / `checkpoint_now` reports,
while the next attach re-walks the scope. Retiring still releases boundary
waiters, so nothing wedges. Nothing durable is invented; the snapshot is not
advanced. Pinned by
`a_withheld_completion_sentinel_is_not_announced_durable`.

Note `seen` counts materialized entries and explicit removals, so an object that never
became an entry is not in that total - the count cannot be used to detect any of
this.

Degraded coverage is surfaced to the consumer as a
`WarningKind::Engine(EngineNotice::DegradedCoverage { .. })`, and open debt is
enumerable through `SyncEngine::debt`. Durable debt that nothing reports, or
that nothing can list, is only half a fix. Both front ends use
`InventoryWalk::warn_coverage` to announce replayable incomplete coverage on the
FIRST incomplete page of each walk and on the terminal summary; later
incomplete pages of the same walk add no warning (their obligations still reach
the debt ledger). Enterprise mail users must see that a live folder is
incomplete even when automatic replay can repair it, and a stream that ends
before its summary must not hide the page's degraded coverage - but one warning
per page of a large degraded folder is noise they cannot act on. Barrier warnings
remain distinct and follow durable barrier recording. Crossing a waived barrier
does not announce a stop.

### Repair

`SyncEngine::repair_debt` runs one pass: it reads the ledger back, asks the
account to re-read what it could not represent, publishes what came back, and
discharges only what the consumer acknowledged. Caller-driven rather than
scheduled, because repair is remote work against an account that may be
throttled or degraded and the consumer knows better than the engine when to
spend that budget. Caller-driven repair still uses the account's sync scheduler
admission, checks provider-declared scope throttle keys and account holds after
admission, and retains an activity guard through the pass. Under a Pause or
CheckpointNow boundary it waits for `Run`, exactly as a bulk mutation campaign
does (`SyncControl::wait_until_running`), then re-reads the ledger before
planning: an enterprise user who asked for a repair expects it to run once the
barrier lifts, not a transient `Error::Paused`. `Stop` refuses with
`Error::Paused`; shutdown cancels the wait and the pass. The orphan-teardown
timer uses the same gate in refusing mode and retries on its next tick.
The refreshed ledger is another wait boundary: repair rechecks the scopes it
actually plans, the current incarnation and holds after that read, releasing
admission and activity before waiting or replanning on refusal.
A dropped queued admission frees its scheduler lane slot at once: `admit`
prunes cancelled waiters before its capacity check, and the dispatcher never
hands a permit to a cancelled waiter.
Provider deferrals and stream termination record all throttle observations.
The public low-level `repair::run_repair_pass` remains available for callers
that own their own admission; `SyncEngine::repair_debt` supplies these gates.
Both return how many requested sightings the pass's writer turns closed or
replaced, counted from the writer's verdicts once each turn is durable, never
from the account's answers: a refused split, a stale binding, a non-covering
proof and a deferred attempt count nothing, so a failed attempt is never
reported as progress. An accepted split counts though its residue stays owed:
the sighting was answered and its debt moved onto the children. A scope whose
recovered ids were published parks its resolutions until the consumer
acknowledges the batch; they apply then, if their bindings still hold, and are
not in the count.
It takes no coverage ledger: the writer publishes the recovered ids against
its own ledger, so the delivery gate passed in must be bound to that same
ledger. It takes no debt ledger either: it plans from the writer's own,
read through the handle.

**A repair result answers only the sighting it was planned against.** A pass
plans one request per open sighting with a repair target
(`DebtLedger::repairable` yields a `RepairCandidate` each), so a key seen
missing in two domains is repaired once per sighting. Every evidence write to
a sighting (insert, rediscovery, a replayed or imported receipt, a split's
children, a crossed barrier) stamps a fresh `EntryRevision`, and every
`RepairResolution` carries the `RepairBinding` (revision plus the walk
generation a split stamps its proofs with) of the sighting it was planned
from. The writer applies a result - discharge, split or attempt charge - only
while the entry is open and still holds a sighting at that revision
(`DebtLedger::binds`), and `discharge_repaired` and `replace_obligation` take
the binding, not a generation; anything else is refused and the next pass
plans against what the entry now holds. A result closes ONLY its own sighting,
for an object target too: an `OutOfScope` answer for scope A says nothing
about the same object missing in scope B, and a recovery was published to the
scope that owed it. `CoveredBy` is checked against the bound sighting's
domain; a split consumes the bound sighting, its children take that sighting's
domain, and the parent stays open on any other. A split's proved domains still
enter the global proof sweep at the binding generation, as any coverage proof
does, but only inside the answered sighting's scope: a split proving a domain
in another scope is refused whole (`ProofOutsideScope`), since its proofs
would discharge debt the request never named while its recovered ids were
published under the scope that did. The walk generation cannot decide binding: a prior attachment's receipt
can carry a generation this attachment's walks have not reached so a fresh
observation lands under it unseen, and a replay is indistinguishable from a
new observation. Revisions are process-unique and never encoded, so a decoded
entry is a fresh incarnation and a result planned against another writer's
ledger matches nothing.

`Account::repair_inventory` takes a stream of `InventoryRepairRequest` and
yields correlated outcomes. Not `get_stream`, which hydrates known ids at a
projection and cannot express region replay, completeness proof, or
authoritative absence. The default implementation refuses PER REQUEST rather
than terminating the stream, so every attempt gets its answer and unsupported
repair classifies straight to `OperatorBlocked` instead of burning a transient
budget on a capability that will never exist.

Correlation is by engine-issued `RepairAttemptId`, not by `ObligationKey`. The
key identifies durable debt, not one execution: an attempt may be retried after
a stream terminates, a stale event may arrive from an abandoned stream, and the
same key may be reopened at a newer generation - so key-only correlation risks
applying an old result to a newly reopened instance. Exactly one terminal
outcome per accepted request; a duplicate or an unknown attempt is dropped. An
outcome is paired with its request's target, and a region proof with the
planned domain, BEFORE any recovered id is collected, by the same rules the
writer applies again at apply time (`check_region_proof` in
`cursor/ledger.rs`): a region is answered only by `RegionRecovered` or
`Replaced`, an object only by `ObjectRecovered` or `DefinitivelyIrrelevant`
(whose evidence speaks for one object), and a proof naming another scope, a
`CoveredBy` that does not cover, a split with a barrier child, a child reusing
the request's key or lineage root, or an uncovered empty residual, or an
unknown proof shape is provably invalid. Such
an answer publishes nothing and becomes `RepairResolution::Refused`, charged
as a deferral is, only while the entry is still `Automatic`
(`DebtLedger::charge_result`). `Terminated` explains why a
stream stopped and does NOT answer for outstanding requests: those become LOCAL
deferrals, because recording a conclusion nobody reached is the same invented
certainty the coverage model exists to prevent.

`DefinitiveIrrelevance::detail()` supplies the account's support detail for
irrelevant-object resolutions. Its exhaustive match in `bifrost-types` requires
every new evidence variant to state its detail; the engine retains that text
rather than substituting an empty fallback.

Ledger entries retain the account-minted `InventoryRepairTarget`. Without it the
executor cannot reconstruct a request at all - key, domain and error are engine
or diagnostic facts, and the error in particular must never serve as a repair
descriptor because classifications change between revisions.

**Repair publishes ids, never object state, and that is what removes the race it
looks like it should have.** Walk pages deliver entries as `Change::Inventory`
observations a consumer may seed a baseline from; repair runs outside any
baseline walk and guarantees only that its event carries an id, so it keeps the id, discards the entry and publishes
`ObjectChange::Created`. A repair publication therefore carries no payload that could overwrite a newer
representation and nothing to insert after a tombstone; a stale repair `Created`
is resolved, like a stale walk entry a consumer treats as a hint, by hydration
returning not-found. So there is no conditional application, no tombstone
requirement, no version-relation hook, and no lease held against polling. This
matters because `ServerVersion` could not have arbitrated it anyway - `ETag` and
`StateAt` are equality tokens, `ModSeq` orders only within a UIDVALIDITY epoch,
and the type derives `Eq` and not `Ord` for exactly that reason.

The entry still crosses the ACCOUNT boundary on `ObjectRecovered`, because
building it is the proof that the representation failure which raised the
obligation has healed; an id alone would only prove the object still exists. The
engine validates it (one entry, matching id, right request kind), keeps the id,
and drops the rest.

**One publication, and one writer request, PER SCOPE.** A pass plans across
every repairable obligation in the ledger, which can span scopes, so the
recovered ids are grouped by the scope they were recovered from and each group
is broadcast as its own `MultiplexerEvent` with `EventScope::Cursor(scope)`.
`MultiplexerEvent::scope` is the routing key a consumer files or filters on, so one batch stamped with whichever
scope happened to be recovered first delivers scope B's ids as scope A's, or
drops them. The RESOLUTIONS are grouped the same way, which is what keeps
discharge honest after the split: an obligation discharges only on an
acknowledgement of the batch that actually carried its id, never on a sibling
scope's batch. Within a scope the pass is still all-or-nothing. Pinned by
`recovered_ids_are_published_under_their_own_scope`.

Discharge happens on the consumer's explicit `ack` acknowledgement
of the repair publication,
and both halves are recorded as `DischargeEvidence::RepairedAndPublished`.
Neither alone suffices: an account recovery nobody was told about leaves the
consumer unaware, and a published id with no successful account result merely
repeats an id. An unacknowledged recovery costs an attempt and stays owed. The
bar is deliberately no higher than the successful path's: a durably acknowledged
announcement of the object is the most any walk ever achieves for it, so demanding proof
of successful hydration would fuse two failure domains - coverage asks whether
enumeration announced the object, hydration asks whether a projection can be
fetched now, and a later hydration failure belongs to the hydration lane and its
`ItemOutcome`.

`DefinitivelyIrrelevant` discharges and publishes NOTHING: absence from an old
inventory snapshot is not a deletion to apply against current state. It is a
typed account conclusion, never a status code - a 404 may mean deleted, moved
out of scope, permission lost, wrongly routed, or not yet replicated. Google's
variant is `AbsentUnderCursorBridge`, and it rests on the Gmail cursor being
anchored at the historyId sampled BEFORE the walk that raised the obligation, so
any deletion since is carried by the change stream. Under a different cursor
model the same `NotFound` would not be dischargeable.

Region discharge needs proof, never just entries. `RegionRepairProof` is
`ExactReplay` (identity-checked: the account consumed the exact region its own
token named), `CoveredBy` (checked with `CoverageDomain::covers` against the
bound sighting; one that does not cover is a refusal charged to an
`Automatic` entry, or an account answering every pass with it would keep the
sighting planned for ever), or
`Partitioned` (the account asserts the split where the extent is opaque and the
lattice cannot do set algebra over it). A split's residual children each take
the answered sighting's whole domain, so a non-empty residual conserves the
extent by construction. An empty residual claims its proofs accounted for
everything, and is refused (`ResidueUnaccounted`) unless the union of the
split's own proofs, retained proofs excluded, covers the answered domain; an
account that consumed an opaque region whole answers `ExactReplay`. A residual
holding a barrier is refused whole (`BarrierResidual`): a repair has no walk
position to record an incident against, and a target-less entry would be debt
nothing retries, so the parent stays owed and the charged refusals bound the
loop into an operator-visible block. A `RegionRecovered` with entries has a
proof that counts those entries as accounted for, so its
`RepairResolution::Replaced` carries `needs_delivery` and waits for the
acknowledged publication exactly as an object recovery does: without it, the
region stays owed and the pass costs an attempt. A proof-only `Replaced`, or a
recovery with no entries, applies at once. Pinned by
`an_undelivered_region_recovery_does_not_discharge`.

Retry budgets accrue per LINEAGE, counting completed outcomes only. A crash
after provider work but before acknowledgement must cost a repeated attempt, not
a consumed budget. Per-key budgets would be evaded by re-minting an equivalent
obligation each pass, so `replace_obligation` is an atomic parent-to-children
swap - appending would double-count the extent and replay the parent forever -
and children inherit the lineage. A child already open under a different
lineage, or whose key is another live lineage's id, is refused outright
(`ChildCollidesWithForeignLineage`) rather than silently given two lineages; a
child reusing its parent's or its lineage's own key is refused
(`ChildReusesLineageKey`); and a split arriving for a parent that is no longer
`Automatic` - an operator blocked or waived it, or its budget ran out, while the
result was in flight - is refused (`PolicyNoLongerRetrying`) and charges
nothing, because accepting it would discharge the only entry carrying that
decision and hand the debt to fresh `Automatic` children.

**Where the budget lives.** A lineage's identity is its root key: an entry with
`parent: None` is its own lineage, and a child's `parent` names the root
directly - lineages are flat by construction, and the codec refuses a row that
is not. The count lives in the ledger's own `lineages` table (a
`LineageBudget { attempts, exhausted }` per lineage id), NOT on any entry. It
used to live on the root entry's `Retrying { attempts }`, and because a
replacement always discharges its parent that put the one cap on a key-rotating
loop onto a discharged entry: compaction had to pin discharged roots, and
expiry wrote `OperatorBlocked` onto the discharged root while every open child
kept its own `Retrying` policy, so `repairable` went on planning the children and
the cap never bound after the first split.

One private `settle_lineages` pass runs at the end of every public mutator. It
keeps a row exactly while the ledger RETAINS a member of its lineage, open or
discharged, whatever that member's policy. A discharged member counts because
`upsert` reopens a rediscovered entry with its history intact, so dropping the
row at discharge would let a provider alternating a covering walk with a
rediscovery reset the budget every cycle; the row goes when compaction folds
the last member, which keeps the table bounded by the entry map. It blocks
every open `Automatic` member when the row is exhausted. Entries carry no
attempt count: `DebtLedger::lineage_budget(key)` returns the retained member's
`LineageBudget { attempts, exhausted }` by reference, or none for a folded or
unknown key. Waived and `OperatorBlocked` members are never written, and
discharged entries are never touched. Exhaustion is sticky - a later charge with a larger budget does not
reopen a lineage - so a member that joins a spent lineage later (a closed
sibling rediscovered, say) comes back blocked.

Charging: `record_attempt(key)` charges `key`'s lineage only while `key` has an
OPEN entry. A result for an obligation discharged while its attempt was in
flight charges nothing, folded or not; that cannot let a loop escape the cap,
because a key with no open entry is never planned again. A result for a key
re-raised as a fresh occurrence meanwhile charges nothing: the writer checks
the binding before it charges, and the re-raised sighting carries a fresh
revision. Every repair result that closes nothing - a refusal (a malformed or
colliding split, a non-covering `CoveredBy`, an unknown proof, an outcome
refused before publishing), a deferral (the account's own, or one the pass
made for an unanswered request, an unusable recovery or an unknown outcome),
and a recovery or region proof never delivered - is charged through
`charge_result`, which charges only an entry still `Automatic`: one an
operator waived or blocked while the result was in flight is no longer
retried, so no result for it, a provider deferral included, says whether
automatic retry of the lineage works, and charging it would spend the budget
its automatic siblings share. The writer calls `record_attempt` for no
repair result. A `Stalled` replacement is charged through
`charge_lineage` with a lineage the writer's repair handler
(`engine/writer/repair.rs`) resolved via `open_lineage` BEFORE the swap, since
the swap closes the answered sighting, and with it the key when that was its
last open one.
Progress is judged across closure, granularity and repair authority, not
extent equality: turning one opaque region into three addressable objects is
progress at identical extent, while repartitioning into equally opaque children
is not, and only the multi-dimensional test gets both right. A proof is
progress only when it leaves no residue (the split's own proofs were checked to
cover the sighting): every residual child takes the answered sighting's whole
domain, so the ledger cannot see a partial proof shrink what is owed, and
crediting one let an account repeat the same partial proof with a fresh child
key every pass and never be charged. Remembering what a lineage proved was
refused: it measures novelty but bounds nothing, since an account can prove a
new sliver of an unbounded window forever. The cost is that a provider making
real partial progress over more passes than the budget blocks the lineage for
an operator.

**Still not built:** region repair has no provider implementing it (Graph's
region is a barrier by construction), so `ExactReplay`, `Partitioned` and
lineage splitting are exercised by tests rather than by a live provider.

### Ledger compaction

`entries` used to grow monotonically - discharged entries were retained forever
for audit - while its two neighbours were already bounded: `proved` drops any
proof that can no longer contribute to an open obligation or barrier, and
`record_proof` removes every barrier a retained proof or union now covers. Repair churns entries faster
than that retention rule was written for, so the entry map is now bounded too.

**Only `Discharged` entries compact, into a per-scope count plus an audit root.
Every `Unresolved` entry stays a live entry, waived ones included.** The line
falls out of `ProofStatus`. `Discharged` is TERMINAL: something proved the
coverage and nothing transitions it again, so a count plus a root loses nothing
anyone could act on. `Unresolved` is not terminal even when waived - a waiver is
a policy decision that stops the entry blocking completion and leaves the proof
`Unresolved` forever by design, and a later walk with a covering domain can
still discharge it. Compacting a waived entry would destroy an `ObligationKey`
an operator may still need and a proof may still land on. That is also what
preserves the proved-versus-waived distinction BY CONSTRUCTION rather than by
bookkeeping: only the proved side folds, so the waived entries are exactly the
ones left in the table in full.

`DischargeAudit` is `{ count, root: [u8; 32], latest_generation }` per
`CursorScope`. The root is a DETECTION root: the 256-bit wrapping SUM of
per-entry SHA-256 fingerprints over (key, generation, evidence discriminant).
Folding a candidate history and comparing detects a divergence - a discharge
that quietly vanished, a corrupted durable row - and that is the whole claim.
It is NOT proof of exact history: a sum of digests is weaker than its summands,
two histories can in principle fold alike, and nothing here defends against an
adversary who picks obligation keys. Addition rather than XOR because a key
discharged, folded, rediscovered and folded again must count twice, and XOR
would cancel it. `DischargeAudit::fold` and `discharge_fingerprint` are public
so an audit can rebuild a root without reimplementing the framing.

The fingerprint is SHA-256 (`sha2`, already a pinned workspace dependency for
bifrost-sasl) and not the 128-bit FNV-1a it started as. The additive fold made
the summands' collision resistance load-bearing, and FNV was not up to it: the
histories `{"00", "05"}` and `{"01", "04"}` at generation 3, all
`ProvedIrrelevant`, folded to identical count, generation and root out of
ordinary two-byte keys. `the_short_key_collision_that_sank_the_additive_fnv_root_is_gone`
keeps that pair as a regression.

**The audited history is narrower than the word suggests.** Only
`(key, generation, evidence KIND)` enters the fold. Repair attempt ids, covering
domains, `ReplacedByChildren` child lists and `ProvedIrrelevant` reason text are
INVISIBLE to the root at any hash strength - they are diagnostic payloads that
legitimately change between revisions, and hashing them would make the root
disagree with itself across a refactor. An audit comparing roots is comparing
which obligations closed at which generation by which kind of proof, and nothing
else.

It deliberately cannot answer "was key K discharged" on its own. Open debt is
the actionable state and is retained in full; an exact index means retaining the
keys, which is the growth this removes; and a probabilistic index errs by
reporting DISCHARGED for something that never was, which is the silent-loss
shape the whole coverage model exists to prevent.

Compaction runs at the END of `ingest` / `ingest_debt_only`, in the single
writer, once the entry map crosses `COMPACTION_THRESHOLD` (512);
`compact_discharged` is public for a consumer that knows a repair burst just
closed. Running only at a fold boundary is what makes it safe against a
concurrent transition rather than merely unlucky to race one, and the removal
itself is inert by construction: `discharge_repaired` and `replace_obligation`
already bail on `!is_open()`, and the foreign-lineage check only fires on an
open entry, so a removed terminal entry and a present one give the same answer.

That includes the lineage, which used to be the exception. While the retry
budget lived on the discharged root entry, compaction had to retain every
discharged ancestor a live child charged against, and keep process-local parent
links for folded keys so a late repair result could still find its root. The
budget now lives in the ledger's `lineages` table and a child's `parent` is an
identity rather than a link anything dereferences, so every discharged entry
folds and nothing is pinned. `DischargeEvidence::ReplacedByChildren` also names
entries, and no reader dereferences that list for a decision either - it is
evidence, not a link.

Accepted cost: a compacted key rediscovered later is raised as a NEW entry, with
`first_seen_unix_seconds` at now and - unless its key is still a live lineage
id - the budget at zero, where an uncompacted discharged entry would have kept
both. The exception is a compacted lineage ROOT re-raised while members of its
lineage are still retained: its lineage id is its own key, it finds that row,
and it rejoins the lineage's budget. That is the conservative direction, and it
is what happened before the root could fold at all. The entry was proved covered before it
was folded, so a re-raise after proof is a fresh gap rather than a continuing
one. `DebtLedger::is_empty` counts the audit table for the same reason: a caller
that skips writing an "empty" ledger must not erase the only surviving record
that those obligations existed. Its contract is "every durable part is empty" -
entries, barriers, audit table, retained proofs and lineage rows - so an empty
ledger encodes the same as `DebtLedger::default()`, which is what
`get_ledger` returns for an absent row, and a backend may treat the two
interchangeably. Retained proofs count because proof pruning happens only in
`record_proof`: `discharge_repaired` and the parent discharge in
`replace_obligation` can close a proof's last open target without pruning it,
an acknowledgement token's per-report evidence ledger holds a proof and nothing
else by design, and proofs feed `latest_generation`, which seeds proof ordering
on restart. Pinned by `a_ledger_holding_only_a_proof_is_not_empty`.

Pruning stays in `record_proof` alone by decision, not oversight. A dead proof
left by repair, or by a rediscovery at a newer generation, costs durable bytes
until the next `record_proof` reconsiders it. Pruning in those mutators as
well can remove the sole holder of the `latest_generation` maximum, which
seeds restart ordering, and in `replace_obligation` a prune moved after the
swap would count the residual children (which take the parent's domain) as
targets and keep the split's own proofs alive for nothing. `record_proof`,
called before the swap, is the prune point.

A split's residual children are stamped with a generation the writer issues
from the coverage allocator when it applies the result, strictly above the
binding generation the split's proofs carry. A child is the repair's own
observation, not the planning walk's: stamped at the binding generation it was
dischargeable by the split's own proofs joined with any retained proof that
filled the gap (another open target in the scope keeps both alive), or by a
walk issued after the binding that proved the parent's extent before the
repair saw the child. The fresh stamp admits only walks issued after the
residue was recorded; a walk already in flight costs a redundant repair.
Pinned by `a_split_residue_is_not_discharged_by_its_own_proofs` and
`a_split_residue_outlives_a_walk_issued_before_it`.

A proof discharges an entry at an EQUAL generation, by decision, in either
order. A walk's completion is cumulative, so a later clean report of the same
walk that omits a gap says the walk resolved it; and an earlier same-walk
proof of a domain that meets debt the walk raised there afterwards (kept
alive by another target, then swept on another proof) can only arise if the
proof claimed ground the walk had not yet enumerated. Strict ordering was refused: it does not close
the hazard the question points at, a `Complete` domain that claims more than
the acknowledged enumeration walked (a prefix, or a resumed suffix, reported
over the whole scope), which discharges debt it never reached at a newer
generation as easily as at an equal one, and it would strand a barrier that a
split proof at the binding generation clears. Soundness rests on what may
prove, and that is settled once, in the engine, rather than per producer:

- **A page never proves.** A page has walked a prefix of the domain its report
  names, and no provider coordinate lets it name that prefix (Gmail and Graph
  delta have none), so `PagePublisher::publish_inventory` records an ordinary
  page's report as debt only (`PageClaim::Debt`, the report through
  `CoverageClaim::debt_only`).
- **Only a walk's completion proves**, and only for a walk that began at the
  domain's start. The producer contract is that the completion report is
  cumulative over the whole walk (`InventoryBatch` coverage doc). Fusion
  publishes it on the terminal `Done`, recording debt only when the walk was
  resumed from an acknowledged position, which walked a suffix while naming the
  whole scope. The backfill runner HOLDS each page until the next stream event
  and publishes the last data page with the completion's report
  (`PageClaim::Terminal`), so the proof reaches only a receiver that also got
  the walk's last data page; a separate proof-only publication after it would
  let a receiver that never saw that page acknowledge the proof. A clean empty
  partition sends an acknowledgement-bearing empty batch with the verified
  extent. A folder that emptied can then discharge its released barrier
  before the completion sentinel makes the walk durable. A completion holding
  a barrier flushes the held page debt-only before it is judged, because the
  barrier records the last accepted checkpoint as its resume point.
- **Incomparable barrier regions get a fresh whole-scope retry.** A positional
  or provider-defined region, or a UID range from a retired UIDVALIDITY,
  cannot be proved by overlapping successor coordinates. Once the barrier is
  eligible for retry, request full inventory from the beginning. An
  acknowledged complete full-scope report can supersede the old region at the
  normal proof generation. This lets a recreated folder finish syncing
  without asking the operator to accept loss.
- **A partition's completion proves only the partition it walked.** The
  runner holds the completion's domain to `CoverageDomain::for_partition` of
  the request (`backfill::extent::terminal_extent`; page bounds compared
  without the snapshot rule, since a report is compared with its own request).
  Within the request, the last page carries the proof (`PageClaim::Terminal`).
  Same scope and wider (a `Full` report over a window) closes the window but
  proves nothing (`PageClaim::TerminalDebt`): beyond the request the report is
  not evidence, and narrowing it would rebind its debt. Another scope, epoch or
  unrelated coordinate is a contract violation: the held page is flushed as
  debt and the partition terminates, since the completion may describe another
  enumeration and its `end` cannot stand for the window either.

Pinned by `only_a_terminal_page_claim_carries_proof`,
`only_the_completion_decides_whether_a_backfill_walk_proves`,
`a_resumed_walk_proves_nothing` and the `backfill::extent` tests.

An acknowledgement proves only that the acknowledging receiver committed the
publication it names, not the walk's earlier pages: a receiver that joined
mid-walk could otherwise acknowledge a completion over pages another receiver
lost. For backfill this is closed by the walk's undelivered watermark. Every
runner-minted page carries the scope's reading from the start of the WALK
(`run_partition`'s `undelivered_before`, one reading for every partition of the
walk) in its receipt, as the completion marker does. When the writer
acknowledges a page whose reading no longer matches, it writes no row and admits
no proof; the claim's debt is kept, and the consumer is answered
`Withheld(WalkNotWhole)`. This covers every lookup arm, the receipt replay
included. Registration folding on the backfill lane keeps a predecessor's
proof only when its receipt carries the survivor's reading. A page evicted at
the registration cap is counted as lost, because the departure sweep can no
longer see it. `BackfillScan::begin_walk` re-checks the previous attempt's
baseline, so a loss landing between selection and the next walk restarts that
walk from scratch rather than becoming its baseline. A loss recorded while the
writer awaits the store, after its check, is handled by the completion
marker discard: the walk's discard removes the row, but
the proof stands. Pinned by `a_walk_that_lost_a_page_neither_writes_its_row_nor_proves`,
`a_fold_across_walk_watermarks_keeps_debt_and_drops_proof`,
`an_evicted_backfill_page_counts_as_lost`,
`every_page_carries_the_walks_starting_watermark` and
`a_loss_before_the_next_attempt_begins_restarts_it_from_scratch`.

Fusion cannot use a loss count: its checkpoint-free pages are never registered,
so their loss is recorded nowhere, and its terminal `Done` installs the change
cursor, which a proof check alone would not withhold. It runs inside an
ESTABLISHMENT WINDOW instead (`cursor::establishment`, held with the fences on
`PendingCoverage`). The walk opens it after its lineage decision and before its
first send; opening over an undisturbed, unconfirmed window extends it back
over the previous attempt. Any numbered receiver's departure while a window is open
DISTURBS it, in one ledger transition: every change publication of the scope
from the window's opening up to then becomes void, and its outstanding change
registrations are retired with their debt carried, so none can fold into a
later token. Joining leaves the receiver holding the prefix in place. Then:

- a change registration of a disturbed scope is refused before the mint: the
  walk answers `FusionOutcome::Undelivered` (the owner retries), and an
  installed live drive's next publication is refused, which terminates it with
  the scope-restart error, so the scope is walked again;
- a controlled live drive does not wait for that publication: it asks the
  window at its start and again on every disturbance while it waits on the
  provider (`PendingCoverage::disturbances`, an account-wide wake the drive
  answers by re-asking for its own scope), and a disturbed scope gets the same
  fenced scope-restart termination. A closed delivery ends it quietly instead,
  and a pause or stop already in force wins. The start check is also what
  catches a voided cursor a reattach staged and cut over: its first drive
  restarts the scope before publishing;
- the cursor install checks the window too (best effort at that instant: a
  later disturbance is caught by the rules around it);
- the ack writer answers a void publication `Withheld(WalkNotWhole)` BEFORE any
  claim, fence or watermark is consulted, in the same ledger transition as the
  claim lookup (`claim_checkpoint_unless_void`), so neither a later row's
  watermark nor a disturbance landing mid-lookup can answer it durable: no row,
  no proof, the receipt's debt re-imported. "Void" is judged when the consumer
  SUBMITS the acknowledgement (`WriterHandle::ack`, under the coverage guard,
  carried as `AckRequest::admitted_whole`), not when the writer reaches it: an
  acknowledgement submitted before the disturbance is not refused for it, so a
  sole consumer that acknowledges `Done` and then drops its receiver during a
  detach still receives a durable acknowledgement if its write lands.
  Its retired claim is answered from the receipt or the folded watermark.
  Admission carries no receiver identity.
  Overlapping numbered receivers that acknowledge certify the prefix in one
  shared consumer state. Each retry is judged at its own submission. An admitted acknowledgement
  answered `AlreadyPersisted` (a later row landed first, its own exact cursor
  possibly never) is remembered as landed, so its retry gets the same answer;
  a void publication can therefore now be written or answered durable when the
  disturbance landed between submission and dispatch, not only during the
  store write. A handle built without the coverage (test
  doubles) leaves the judgment at dispatch. Pinned by
  `an_acknowledgement_submitted_before_a_departure_commits`,
  `an_acknowledgement_submitted_after_a_departure_is_still_void` and
  `an_admitted_replay_answered_durable_stays_durable_on_retry`;
- the window closes only when a change row numbered at or above the walk's
  terminal `Done` is durably written undisturbed. An intermediate page's row
  certifies only its own prefix. A void publication whose write landed anyway
  (the disturbance landed while the write was pending) is remembered, so a retry is answered durable as
  before;
- a change acknowledgement of an unconfirmed window writes a restart intent
  atomically with its row. The acknowledgement clears its own intent only
  when the terminal window is confirmed undisturbed. If a receiver departs
  during the store call and the process exits before the live drive's restart
  is durable, attach uses the intent to retire the row and record the scope's
  rebaseline before resuming or adopting any saved receipt. A crash before
  confirmation is saved can also cause an extra walk. Enterprise users expect missing mail
  to be offered again after a crash. Pinned by
  `a_local_restart_survives_a_crash_behind_an_in_store_ack`;
- a reset, lineage begin or account reset clears the scope's state.

The restart rides the scope's first admitted, undeferred drive.
Acknowledgements submitted after the disturbance write no row, and any row
from an earlier submission carries the restart intent. A turn deferred by
`defer_changes` returns before the check. On IMAP, the only provider that
defers, a deferred changes turn means establishment is deferred too for the
same capacity state, so asking there
would broadcast `Terminated` and raise a declined recovery on every poll
without restarting any sooner. A downstream provider that defers changes while
establishment could proceed also waits for its next undeferred turn. A
terminally parked poll task does not restart a voided scope: a receiver
departure is no reason to retry a provider failure already classified
terminal, and a reattach clears the park. A reattach's cutover admission does
not consult the window either, so a voided staged cursor is installed and its
first admitted drive restarts it before opening the provider stream. Refusing
it at admission would leave the scope cursorless unless recovery then owned and
re-offered the missing establishment. Keeping it keeps the existing retry path,
and the void window still blocks its acknowledgements. Pinned by
`a_quiet_drive_restarts_its_scope_when_the_window_is_voided`,
`a_drive_starting_on_a_voided_window_restarts_without_polling`,
`another_scopes_disturbance_leaves_the_drive_running`,
`a_receiver_departing_mid_walk_voids_the_establishment`,
`a_departure_after_done_voids_its_acknowledgement`,
`an_undisturbed_walk_commits_and_is_then_confirmed`,
`a_void_write_that_landed_is_not_void_on_retry` and the
`cursor::establishment` tests. An ordinary live change batch has the same
replacement hole (A departs with a batch unacknowledged, B acknowledges a
successor) outside any establishment, and so does a live batch sent while no
numbered receiver is live (its registration is retired, its cursor still
installed); this window does not cover it. The window's scope restart is NOT a
recovery for it: a provider whose fresh establishment is `Ready` samples a
server head past the lost batch and past anything that arrived since, and a
same-lineage re-walk keeps rows the lost batch deleted, so applying this
window to the live lane would lose mail the engine delivers today. Replaying
from the last durable row is not one either (a snapshot-diff cursor cannot
replay a deletion, and provisional reattach rows are not a certified floor).
It is a live delivery gap instead, answered by a rebaseline sweep of the
scope: see "Live delivery gaps" under the rebaseline demands.

Restart seeds the allocator from durable rows only, so a receipt the previous
attachment minted can carry a generation this attachment issues again. No
durable high-water mark is needed while no such receipt's proof can persist:
every pre-restart receipt fails `minted_here`, a foreign backfill receipt is
withheld before lookup, and a foreign change receipt contributes debt only,
its proof staged on the candidate the foreign withhold drops.

The proof-retention sweep that ends every `record_proof` indexes the
open targets by scope once per sweep rather than scanning every target per
proof. Each scope stores the oldest target overall and by time, UIDVALIDITY,
stable page snapshot, or exact provider region. Unstable page snapshots
cannot join. The mixed-workload retention test compares against the scan.

The discharge pass builds one `ProofIndex` per `record_proof`. Per scope, a
full proof and exact provider-region proofs need only their newest generation.
Time, UID and stable page intervals use a balanced index ordered by interval
start, with UIDVALIDITY and snapshot identity selecting their buckets. The
index skips subtrees outside the coverage frontier or generation cut and
takes an entirely eligible subtree's furthest endpoint in one step. This
keeps acknowledged inventory moving without relaxing the requirement that
every part of a discharged target have sufficiently recent evidence. The
mixed-workload discharge test compares against the original union scan.

## Cursor envelope

`OpaqueChangeState` carries `protocol`, `envelope_version`, and
`bytes`. `decode_envelope` returns:

- `Error::SchemaIncompatible` for a header version outside
  `[MIN_MIGRATABLE, ENGINE_VERSION]`, in either direction.
- Otherwise decoded `Checkpoint::Change` / `Checkpoint::Backfill`.

Both out-of-range directions are the same classification on purpose:
both describe a durable row this revision cannot read, and
`SchemaIncompatible` is the only signal the two healing paths key on.
An over-version row classified as `Error::Other` instead would
propagate as an ordinary establish failure - three burnt reopen
attempts, a broadcast `Terminated`, and the undecodable row still on
disk for the next attach to trip over identically.

The cursor envelope implementation lives in `bifrost_types::wire::cursor`,
including checkpoint dispatch, scope and tag codecs, and migration. Sync
re-exports the encoding API and maps shared decode errors to its existing
`Error` contract. Every shared enum encoder matches exhaustively in its owning
crate, so new checkpoint or scope variants require an explicit representation
at compile time. Decoding the reserved tag `0xFF`, written by an older engine
revision, still yields `Error::SchemaIncompatible` so those rows heal.

Every encoded length is checked against `u32::MAX`. An impossible
larger in-memory field panics at the encoding boundary instead of
writing a false truncated prefix and silently corrupting the envelope.

An unreadable row is classified where it is found. Attach first inspects the
raw row of every discovered scope for its schema verdict alone, before any
classified read can settle a purge that deletes it, then pre-reads every
scope before establishing any. An unreadable envelope or failed
outer validation clears every checkpoint row of that account, including
undiscovered scopes, and atomically records an account rebaseline demand
alongside the existing coverage debt. Every scope then establishes fresh.
Corruption and downgrade conservatively take the same path because this signal
cannot prove the provenance of retained ids. A per-scope reset is refused for
the same reason: an unreadable row carries no evidence of its blast radius, and
with no compatibility owed across builds a full re-sync is an accepted cost.

Before the cursor pre-read, attach loads the ledger. A row the store read but
cannot decode (`Error::LedgerUnreadable`: `TooOld`, `TooNew` or `Corrupt`) is
discarded: attach clears every checkpoint row of the account with a ledger
containing only the account rebaseline demand. Sync starts from empty
checkpoints. Refusing it failed every attach of the account forever. Open debt,
operator waivers and blocks, discharge audits and retry budgets are lost
(logged at error level). A prior
attachment's change receipt acknowledged afterwards (through `attach_resuming`,
which adopts nothing from the cleared rows, or `SyncEngine::ack`) on a
lineage-free scope still imports its debt as `Automatic` and unresolved: the
decision went with the ledger, and the re-walk reopens the same key anyway.
The import is kept because the receipt can be the only record of a gap the
re-walk cannot reconstruct; its cost is debt the re-walk never raises (an
object deleted since), which a clean walk stamped below it cannot discharge,
so it costs a repair. Pinned at the ledger by
`a_replayed_receipt_keeps_a_recorded_decision_and_reopens_only_what_a_discard_forgot`. The rebaseline
demand tracks the consumer projection owed after the clear. A downgrade takes
the same path. Any other ledger load error, or a failed clear, fails attach
and closes the opened
account; ordinary store errors propagate.
`run_establish` also translates an unreadable row into a typed
`AccountError` with `Engine(SchemaIncompatible)`. Live per-scope recovery routes
that classification to the account clear immediately, instead of retrying the
same unreadable row. A lifecycle Created restart reads and classifies a
preexisting row before deleting it, including a scope absent from discovery at
attach. Enterprise users expect all ids affected by the schema change to be
reminted, rather than losing just one folder's evidence. A fresh establishment
that still reports schema incompatibility after the clear terminates visibly;
it cannot recursively reset the account forever.

The serial supervisor receives directives while an active dispatch awaits and
stamps each receipt with the current completed-reset count. A staging queue
bounded by the reopen channel's capacity preserves FIFO order; the channel
retains its own bound. A failure received after a clear commits gets the new
count even while that dispatch is still re-establishing scopes. The lifecycle
reader captures the count when it observes a termination. Its slot inbox
coalesces pending notices with the same directive, account generation and
observed reset count. A clear that commits before dequeue still covers earlier
notices, and another fault after a clear can request fresh recovery. This lets
a user keep their newly rebuilt view when a queued fault predates it. Schema
directives already covered by a committed account clear only establish their
still-owed, still-absent scopes. They do not clear the account again. Generation and
lifecycle checks still reject requests for replaced accounts or deleted scopes.
Per-scope reset fences also refuse change receipts minted by other attachments,
including foreign ids above this process's numeric watermark. Other scopes and
fresh publications remain eligible.

An account clear moves every scope's fence, so each earlier backfill discard
request would be stale and refused by its stamp; teardown cannot use an old
request to delete the new walk's rows, whether the clear committed or failed.
It takes the requests outstanding after each pass instead. Those taken after
pass 1 become backfill purge marks on the live ledger before the clear's
staged ledger: a committed clear forgets them with the rows, a failed one
keeps them and its failure-path write makes them durable, so the rows past
each lost page that a failed clear left are never resumed. Those taken after
pass 2 are dropped after a committed clear (their rows are gone and nothing
could have recreated them in that writer turn) and owe a mark after a failed
one. A request recorded after the takes is current and stays outstanding.

Replacement attach still rejects an unreadable row and leaves it untouched:
the candidate can abort while the installed account remains live, and rollback
cannot restore acknowledgements persisted meanwhile. Only rows created by that
replacement attempt may be deleted by its rollback. A consumer-driven reattach
returns the failure; automatic account restart applies its reopen retry budget.

(These are engine `Error` enum variants, not `RecoveryClass`
variants.)

`ChangeCursor` carries its own `envelope_version` separately from
`OpaqueChangeState.envelope_version` (outer vs inner versioning). The outer
version is owned by `bifrost-types` through
`CHANGE_CURSOR_ENVELOPE_VERSION`; every producer stamps that shared constant,
the persisted change envelope carries it, and the engine calls
`ChangeCursor::validate_envelope` before protocol dispatch. The inner version
remains protocol-owned and rides inside the payload, where a bump invalidates
only that protocol's bytes.

`validate_envelope` is a STRICT EQUALITY gate, and the decoder is the single
migration boundary that makes that safe. `decode_envelope` accepts the whole
`[MIN_MIGRATABLE, ENGINE_VERSION]` window, but a `Checkpoint::Change` it
returns has already been run through `migrate_change_cursor` and stamped
current - so every cursor in the engine's hands is at the current layout, and
the codec is the only code in the workspace that knows a historical one.

The alternative - widening `validate_envelope` to accept the migration window -
was considered and rejected. It spreads knowledge of every past layout across
every consumer, and it hands a protocol crate a cursor in a shape that crate
has no code to interpret. Leaving the window and the gate disagreeing was the
live defect: a version-1 row would decode successfully and then fail
validation, so the engine would classify a migratable durable checkpoint as
`SchemaIncompatible` and discard it - a full resync per account, arriving the
moment `ENGINE_VERSION` is first bumped.

Pinned by
`tests/envelope_roundtrip.rs::every_accepted_envelope_version_decodes_into_a_cursor_that_validates`,
which loops the window constants rather than a literal so it widens on its own
at the next bump, and by
`an_unknown_change_cursor_outer_version_is_detectable`. Bumping
`ENGINE_VERSION` means adding the per-version fixup in `migrate_change_cursor`
AND a real byte fixture for the outgoing layout; the window loop patches the
header over current-layout bytes and so cannot prove a fixup reads an old
payload correctly.

Validation is applied at every seam where an account-authored cursor enters the
engine - the attach path, `run_establish`, `persist_ack_request`,
`drive_changes_stream`, the inventory fusion checkpoints, and
`fuse_inventory_done` - and a mismatch maps to classified schema recovery
(`Error::SchemaIncompatible` or `recovery::cursor_decode_failure`), never to a
silent drop. `CursorRegistry::put` carries only a `debug_assert!`: by then the
condition is unreachable, and aborting on a value a third-party `Account` impl
authored would trade a recoverable resync for an outage. `encode_envelope` does
panic on an unsupported outer version, consistent with the rest of that codec,
which refuses to write any row its own decoder would reject.

### Persistence by a direct Account consumer

Use `bifrost_types::wire::cursor::encode_envelope` with
`Checkpoint::Change(cursor)` and store the complete byte envelope under the
owning account and cursor scope. Persist the new cursor atomically with the
changes it acknowledges so a restart cannot skip changes the application did
not apply. On resume, call `decode_envelope`, check that it returned
`Checkpoint::Change` for the expected scope, and pass the cursor to
`Account::changes_stream` on the same account.

Decode migrates supported historical outer layouts to the current
`TraitEnvelopeVersion`. Re-encode that decoded cursor on the next durable
write. The account still owns the opaque protocol payload version and
validates it when opening the cursor. If the envelope is malformed or
schema-incompatible, or the account rejects the saved state as unusable,
re-establish that scope and rebuild its baseline before saving a replacement.
Use `establish_initial_cursor` and, when it returns
`EstablishViaInventory`, take the cursor from the terminal inventory
checkpoint. Restoring a saved cursor should either resume the applied
baseline or recover it explicitly, so a user never loses updates after a
restart or an upgrade.

## Ledger envelope

The checkpoint half of `apply_transition` has always been serializable; the
ledger half was not, so a persistent backend could store only one of the two
things the atomicity contract is about. `encode_ledger` / `decode_ledger` in
`cursor/ledger_envelope.rs` close that, and are maintained together with the
cursor envelope: same header shape, same little-endian length-prefixed
primitives, a readable window
`[MIN_MIGRATABLE_LEDGER, LEDGER_ENVELOPE_VERSION]`, same
rule that a panic belongs to encode and never to decode. `decode_ledger` is
likewise the single migration boundary: a version inside the window is migrated
through `migrate_ledger`, not merely accepted, so what comes out is
current-shaped ledger state. Every refusal of the public `decode_ledger` is
`Error::LedgerUnreadable(LedgerFault)`: `TooOld` / `TooNew` outside the window,
`Corrupt` for framing, tags and validation, including a walk generation past
the issuable range (half of `u64`), which would otherwise panic the first walk
after the proof order is restored. A store returns it from `get_ledger` only for
a row it read completely; attach discards on it (see the attach preflight
above). An acknowledgement token's nested reports decode through the codec's
own split, so a token never answers `LedgerUnreadable`.

The version history below names the codec's internal classifications:
`Error::SchemaIncompatible` for a version outside the window and `Error::Other`
for a corrupt row. The public `decode_ledger`, and so `get_ledger`, reports
them as `LedgerUnreadable(TooOld | TooNew)` and `LedgerUnreadable(Corrupt)`.

The discharge audit table and the lineage budget table are appended to the
PAYLOAD rather than widening the header, so the header keeps one shape. The
lineage table's version moved the retry budget off the discharged root entry;
the repository owner ruled that no consumer had persisted a ledger when it
landed, so it raised
`MIN_MIGRATABLE_LEDGER` to itself instead of synthesizing budgets from the old
per-entry counters, which for a split lineage disagreed with each other. An
older row therefore decodes to `LedgerUnreadable(TooOld)`, which attach answers
by discarding the row rather than reading it as a store failure.

A new tag in a vocabulary the error digest encodes is a version bump too,
because an older decoder would refuse it: the version that added the
`Internal` account error kind changed nothing else, so the version before it
stays in the window and is read as is, while a row of that older version
carrying the new tag is corrupt (`Error::Other`), since no writer of it could
have produced one. Version 5 adds the Event error resource and scope for typed
public-calendar reads. Versions 3 and 4 still decode, but reject the new Event
tags as corruption; existing tags and layouts are unchanged. Version 6 adds
`DirectoryGateway { url }` scope (tag 10), preserving versions 3 through 5
without that tag and rejecting the tag in older-version rows. Version 7 adds
Submission, CloudFile and UploadSession scopes (tags 11, 12 and 13), rejected
by older readers. Version 8 adds the `ControlWaitEnded` account error kind
(kind tag 11), rejected in older-version rows. Version 9 adds Google provider
(tag 6) and GoogleCalendar, GooglePeople and GoogleDrive protocols (tags 10-12).
Versions 3 through 8 remain readable, but reject these new tags as corruption.
Version 10 adds `AccountClosed` (kind tag 12), rejected in older-version rows.
Versions 3 through 9 remain readable without that tag. Version 11 adds the
`Namespace { prefix }` error scope (tag 14, carrying the IMAP namespace
prefix), rejected in older-version rows; versions 3 through 10 remain readable
without it. The cursor envelope needed no bump for qualified DAV collections:
its existing `FolderType` encoding already represents them.
Version 12 removes the mirrored u32 attempt counter after policy tag 0.
Entries now encode `Automatic` there; barriers encode `Undecided`. Policy tags
1 and 2 and the waiver string and signed Unix seconds bytes are unchanged.
The readable window is 3 through 12. Versions 3 through 11 consume their old
policy counters: an open automatic entry's count must equal its lineage row
or decoding returns `Error::Other`; discharged entries' historical counters
remain unchecked, and inert barrier counters are discarded. The lineage table
is retained verbatim, so migration cannot reset the budget. Versions outside
3 through 12 return `Error::SchemaIncompatible`.

Decode VALIDATES, never heals: a duplicated entry, barrier or lineage key,
trailing bytes, a lineage that is not flat (a parent naming itself or an entry
that has a parent, which covers every chain and cycle), an entry whose lineage
has no budget row, a row with no retained member, an open `Automatic` entry
in an exhausted lineage, or a legacy open retry counter disagreeing with its
row is `Error::Other`. Repairing any of these would mean choosing which half
of a contradiction to believe, and a guessed budget is the silent reset budgets
exist to stop. A parent naming an ABSENT key is legal - its root was compacted.

The encoded form covers everything a restart must not forget: the entry map, the
barrier map, the retained proof set, the per-scope discharge audit (scope,
`count`, a fixed 32-byte `root`, `latest_generation`) - dropping which would
silently reset an account's discharged count to zero and make its root
uncheckable forever after - and the lineage budgets, without which a restart
would reset every retry budget. Proof retention is easy to mistake for
a cache - it is not. Coverage discharges by UNION, so a proof dropped on restart
turns debt that two later windows jointly cover into debt neither covers alone.
A `BarrierIncident::resume_from` nests a whole cursor envelope through
`encode_envelope` rather than re-deriving the layout, so the two codecs compose
instead of drifting.

`LedgerEntry::last_error` and `BarrierIncident::evidence` hold the public
`cursor::ErrorDigest`, also reachable through `SyncEngine::debt`. It retains
kind, optional `UnsupportedReason`, scope, operation, provider, protocol and the complete `DiagnosticInfo`
in durable storage, including text visibility. `SyncEngine::debt` returns an
inspection snapshot with support-only text removed from both entries and
barriers. `DischargeEvidence::ProvedIrrelevant { detail }` is also support-only:
inspection clears that free-form string while retaining the discharge kind.
Durable storage and the consented snapshot retain the original detail.
`debt_support_consented` returns the full historical evidence and
requires the caller to obtain user consent before calling or exporting it.
The classification and debt identity remain inspectable without support consent. These fields are historical operator evidence; the
engine does not reconstruct a cause or expose invented recovery advice or
message keys. Enterprise users inspecting incomplete synchronization need the
observed classification and diagnostics. Recovery, secondary causes, original
error sources, idempotency and throttle overrides and partial-commit records
are not persisted. Repair uses the independently retained target.

The move to `ErrorDigest` left the error record's byte layout unchanged and
took no version bump. Every version in the readable window decodes through the
existing migration chain; versions outside the readable window return `Error::SchemaIncompatible`. Invalid tags,
malformed diagnostic tokens and contradictory ledger state return `Error::Other`.
No cursor scope is invented while decoding an error digest. Store codecs retain
full evidence and are persistence interfaces, not unconditional telemetry
exports. The default debt snapshot is for user inspection, not telemetry:
telemetry must still exclude all free-form text, including user-safe text.

`bifrost_types::wire::ledger` owns the shared vocabulary codecs: error kinds
and scopes, operations, providers, protocols, resources, diagnostics, coverage
domains and repair targets. Its enum encoders, including nested kinds and text
visibility, are exhaustive in the defining crate. Its decoders retain all
historical minimum-version checks. Sync composes these with ledger-owned
entries, barriers, proofs, policy, audit and budget sections through the shared
`wire::Reader`; no shared enum encoder has a fallback panic. Version 13 adds
Owner error scope tag 15 (PrincipalId), keeping tags and layouts of older rows
readable in the window 3 through 13. Historical Mailbox tag 2 remains a container;
ambiguous old ids are never guessed into owners. Future shared
tag additions advance `wire::ledger::VOCABULARY_VERSION` beyond the enclosing
ledger version; a compile-time assertion requires sync to adopt that version.
Shared malformed-input and schema errors preserve sync's existing classifications.
Version 14 appends PayloadTooLarge and PreconditionFailed request subkind tags
2 and 3 under kind tag 6. Versions 3 through 13 remain readable with their old
vocabulary and reject the new tags as malformed historical rows. The current
readable window was 3 through 14; that revision did not change the layout.
Version 15 adds an optional trailing table of `UnsupportedReason` values keyed
by entry or barrier identity. Writers omit the table when every reason is
unknown. Versions 3 through 14 still decode with unknown reasons and preserve
their existing migration checks; that window was 3 through 15.
Version 16 appends protocol tag 13, `Protocol::ManageSieve`
(`wire::ledger::MANAGE_SIEVE_PROTOCOL_VERSION`); older versions reject it, and
that window was 3 through 16. Version 17 appends error scope tag 16,
`ErrorScope::Recipient` (`wire::ledger::RECIPIENT_SCOPE_VERSION`); older
versions reject it, and that window was 3 through 17. Version 20 appends the
table of scopes owed a backfill-lane deletion purge after the lineage budgets,
and version 21 the change-lane table after it; a version-20 row reads its
backfill marks as owing the change lane too (see the provider-deletion
paragraph under "Lifecycle"). Version 22 gives every entry its list of
sightings and a separate generation high-water (see "One entry, many
sightings"), and keys entry refusal reasons by entry and sighting position; an
older row decodes as one sighting at its stored stamp, and sightings an older
binary had already rebound over are not in the row to recover. Version 23
appends unsupported-reason tag 19, `IdentityListingTooLarge`; the decoder
accepts a reason tag only from the version that introduced it, so a row
claiming an older version that carries it is rejected rather than read.
Version 24 adds a separate retirement-op table for each lane before the
optional reasons. Each entry carries the scope and the original attachment
epoch and operation sequence. Older ledger rows have empty op tables.
A bare purge settlement, lineage begin or account clear does not discharge
these entries. Only a successful replay of the same or a later op for that
lane discharges them. The direct backfill writer replays owed ops before
accepting a write, then returns `Superseded` so the caller reads fresh
authority. A replay that already landed leaves the replacement's progress
intact. Version 25 adds a counted rebaseline demand table before optional reasons.
Each demand has a random identity, an account or scope target, a reason, and
for a child of the account demand the `NamespaceId` its discovery bound the
scope to. A counted table of repaired children (scope and binding) follows the
demands. A repeated identity or target, or a repaired child that is also an
outstanding demand, is corrupt. Versions 3 through 24 decode with
no demands. Version 26 appends the counted staged rebaseline undo table after
the repaired children. Each record carries the attempt UUID, scope, staged
demand UUID and a prior of no demand, a complete demand, or a repaired child's
namespace. Versions through 25 have no undo records. Version 28 changes no
layout: it adopts shared vocabulary version 28, which advertises operation tag
83, `ScheduledSendsList`. That tag shipped before any bump, while the ledger
was at version 23, and the public ledger API could already write it, so it
decodes from version 23 (`wire::ledger::SCHEDULED_SENDS_LIST_OPERATION_VERSION`)
rather than from 28: a stricter floor would read such a row as corrupt, and
attach clears a corrupt ledger with every checkpoint of the account.
Version 29 adds a counted table of previously listed topology scope keys
before the optional reasons. Older rows start with an empty listing history.
Version 30 adds the counted live exposure scope table after the topology
listings and before the optional reasons. Versions through 29 start with no
armed scopes. Duplicate exposure scopes are rejected.
Version 31 adds the inventory sighting reason to scope rebaseline demands.
Version 32 adds the counted directive restart intent table after live exposure
and before optional reasons. Each row is a length-prefixed scope. Duplicate
scopes are corrupt, and versions 3 through 31 restore an empty intent table.
The codec lists the versions beside `LEDGER_ENVELOPE_VERSION`
in `cursor/ledger_envelope.rs`. The readable window runs from
`MIN_MIGRATABLE_LEDGER` through
`LEDGER_ENVELOPE_VERSION`. Unknown tags, duplicate reason records, missing referenced records and reasons
attached to non-Unsupported kinds are rejected. Live telemetry and every support
export tier also carry the optional structured reason.

`DebtLedger::from_parts` and the demand-table insertion used by the codec
are crate-private. A consumer restores ledger state by decoding the bytes
the engine wrote.

## Consumer rebaseline demands

`SyncEngine::rebaseline_demands` reads the obligations for an attached or
detached account. The writer records a scope demand before it installs a
fresh Ready cursor or publishes establishment inventory from an absent row
or an untrusted resume row. IMAP resumes from the original MODSEQ, which
covers changes to the acknowledged prefix. Graph's nextLink gives no such
guarantee. An outstanding scope demand keeps its identity through
establishment retries and reattach. A scope restart records a fresh identity
in the ledger write that handles the retirement. An account clear replaces
the previous demands with a fresh account demand in the same store operation
that clears checkpoints. Consumers can keep items across a short interruption
and need a way to reconcile items that vanished or arrived while sync had no
trusted continuation.

The account demand settles on three separate proofs, all for the current
discovery evidence (`cursor/ledger/rebaseline.rs`). Discovery: the provider's
positive per-namespace evidence (`TopologyEvidence::discovery_complete`);
nothing is certified absent by stream exhaustion or by comparing scope lists.
Projection: the consumer's `TopologyVerdict` on that evidence's Topology
marker, because after a clear only the consumer knows which scopes it holds.
Children: a scope demand for every discovered scope, each repaired under a
continuation the current incarnation validated, or resolved as absent. A
repaired child is kept in the ledger beside the demands; a reset of its scope
reopens it with its binding. An absent child (`TopologyEvidence::presence`:
listed under no namespace, and its recorded namespace complete or omitted from
an authoritative family) leaves both lists and owes both purge lanes, so the
same key's return establishes fresh and owes a new child.

### Topology markers

`Change::Rebaseline(Rebaseline::Topology { demand, discovery, issuance,
topology })` is the stream's statement of which discovery its data belongs
to. The issuance state lives in the delivery gate under its own lock
(`delivery/topology.rs`), so a marker, a receiver's numbering and its
departure are ordered with every data send. The marker carries two
identities. `discovery` is minted only when an attach or cutover installs a
discovery. `issuance` is minted again on every reissue of that discovery.
A consumer discards a staged rebaseline attempt only on a marker whose
`discovery` differs from the one the stage began under; a reissue leaves the
stage open (the engine does not abandon the attempt either). The attempt's own
lifecycle rules (an incomplete End, a restart) are unchanged. Discovery ids
are compared along one receiver's stream, in stream order: a projection fed
by several receivers cannot order markers across streams by id.

A marker sent to every receiver also goes to the observer ring, always as
the provenance snapshot: same `discovery`, `issuance` and evidence, `demand`
`None`, so no ring event yields a `TopologyToken` (`Marker::observed`;
`SubscriberState::broadcast` debug-asserts it). An acknowledged destructive
marker is the consumer's proof that it committed the removals the demand
authorized, and an observer is a lossy tap that certifies nothing; a ring copy
carrying the demand let an observer settle a marker that, sent while no
numbered receiver was attached, no consumer had ever held (ruling 2026-12-07).
The ring copy records no holder, so the destructive marker stays owed and the
next numbered receiver gets it under a fresh issuance. A subscriber's own
bootstrap marker never goes to the ring. Pinned by
`an_observer_gets_no_topology_token`.

- **Attach** installs the discovery on the gate before the slot is published,
  binding the gate to the ledger first so the writer can reach it, and
  activates its children durably. Every numbered receiver's first item,
  enqueued inside the lock that numbers it, is the current marker:
  destructive (with the account demand) if a demand is outstanding,
  unacknowledged, and no live receiver holds it; otherwise a provenance
  snapshot with no demand. A gate no attach installed issues no marker.
  The writer durably remembers namespace-bound scope keys before exposing
  an attach, cutover or cut marker that lists them. A fresh attachment bars
  any historical key its discovery does not bind, including a key sighted
  only as unclassified. A later listing marker lifts the bar before the
  scope can publish. This keeps a removed folder from returning unlisted
  even if the consumer committed its removal and exited before acknowledging
  the destructive marker. An aborted topology change may conservatively add
  keys to the history.
- **Cutover** swaps the account handle, bumps the drive generation, raises the
  scope fence of every scope the retiring incarnation may still produce for
  that the new discovery does not list, and enqueues the marker to every live
  receiver, in one critical section under the registry write lock
  (`CursorRegistry::replace_topology_committing`, registry then delivery). A
  send for an omitted scope that loses the delivery lock to the marker sees
  the raised fence and is refused, so nothing the retiring incarnation
  produces for a scope the marker may remove follows it; a new drive needs the
  bumped generation and publishes after it. Old data for a scope the new
  discovery still lists may follow the marker: a scope key is server identity
  and the binding is per scope, so the observation is true of the scope under
  its new binding. The install is `ChangeDelivery::cutover_topology`, the
  cut below minus its refusals (the swap has happened): every once-bound
  scope the new evidence makes `Absent` has its lifecycle epoch bumped and
  fence raised (cursorless ones too, revoking deferred work), its both-lane
  retirement registered, and is barred and stamped like a cut's; open
  rebaseline attempts are voided, so an attempt's late incomplete End never
  follows the marker. This holds with or without an account demand: a later
  demand reissues this same discovery's marker destructively. If retirement
  admission is sealed (the writer is exiting and accepts no new topology
  acknowledgement) the scope is barred unstamped and keeps the disable
  reset. A barred scope the discovery sees only unclassified is neither
  established nor admitted at the swap. Pinned by the tests in
  `engine/reattach/cutover_bar_tests.rs`.
- **Cut** (`ChangeDelivery::cut_topology`). A provider deletion is not by
  itself proof the consumer dropped the deleted scope: a lifecycle `Deleted`
  retires cursors and purges lanes but delivers no removal, so only a
  destructive marker on evidence that makes the scope `Absent`, acknowledged
  with any verdict, certifies the consumer committed the removal. When a
  deletion is owed while an account demand is outstanding, the supervisor's
  topology recheck rereads discovery and, if the read proves a once-bound
  scope absent, installs the new evidence in place on the SAME incarnation: no
  registry generation bump, no account swap. One critical section (registry
  write lock, delivery lock, held deletions) retires every absent scope,
  voids every open rebaseline attempt (their pages and both Ends are refused
  from the marker on, since the consumer discards its stage at the new
  discovery), stamps the current live-data position, and sends the marker.
  Each absent scope is then BARRED: nothing may establish it
  (`AccountSlot::establishment_blocked`) until a later install lists it, since
  a consumer ignores every edge into a scope a marker made absent. A creation
  of a barred scope owes a return, and a listing install lifts the bar. A
  return whose read does not list the scope in a namespace (`Unknown`, or
  only unclassified) stays owed. Discovery retries start at 60 seconds and
  double up to five minutes so a recreated folder can still return without
  repeated discovery reads on every capacity recheck. The verdict landing
  on a marker stamping an absence PROVES it
  (`Issuance::absences`): see "Live delivery gaps". A rebaseline page is
  refused once its attempt's terminal is no longer open
  (`admit_rebaseline_page`). Pinned by
  `a_cut_proves_its_absences_and_bars_them_until_listed` and
  `a_cut_voids_open_rebaseline_attempts`. A standalone `DeliveryGap` demand
  for a deleted scope with no account demand has no marker to commit its
  removal and stays owed.
- **Reattach defers walking establishments** (`WalkPolicy::DeferToCutover`):
  a staged inventory walk would publish numbered pages ahead of the marker,
  and an abort could not take them back. The decision and its rebaseline
  demand are made in staging; the walk runs on a deferred-inventory worker
  the reattach starts after its commit, each item rereading its lane under
  its owner. A walked scope is cursorless when reattach returns, and a walk's
  failure is the worker's retry, not a failed replacement. The attach worker
  rereads its lane whenever its admitted handle is not the incarnation its
  item was read under.
- **Reissue.** A destructive issuance is kept while a live receiver that took
  it holds it and the latest verdict recorded for it is not `Reconciled`.
  When the last holder departs, the same discovery is reissued under a fresh
  issuance id at the current stream position to the receivers still live (or
  to the next subscriber); when the writer's account demand changes (a
  runtime schema clear), every live receiver gets it. While a verdict on the
  current issuance waits for its ledger write, no reissue is decided: a
  departure only drops its holder and a new subscriber gets the provenance
  snapshot. Once the write answers, the gate records the verdict and, if no
  live receiver holds an issuance still owed, reissues it to every live
  receiver at once.
  Marker copies take a forced advisory permit and never wait for queue space:
  a reader that has stopped reading accumulates one per issuance.
- **Transitions.** A reattach opens a topology transition in a writer turn
  right after discovery: an acknowledgement already queued to the writer lands
  before staging reads any lane, and every later one answers stale until the
  cutover installs the new discovery or the attempt ends. The transition id is
  minted and its abort armed before the request is sent, so a cancelled
  attempt cannot leave one open; an aborted transition reissues an
  unacknowledged destructive marker under a fresh id.
- **`SyncEngine::ack_topology(account, token, verdict)`**, with
  `MultiplexerEvent::topology_token`. The consumer first commits, at the
  marker's stream position, every removal the evidence authorizes
  (`TopologyEvidence::presence` is `Absent` for a scope bound to a complete
  namespace, or to an omitted namespace of an authoritative family), and
  ignores any later edge into a scope the marker made absent until a later
  marker lists it. It answers `Reconciled` if nothing it holds is `Unknown`,
  else `Unresolved`; a later verdict for the same issuance may follow in
  either direction. The verdict that counts is the last one the writer
  recorded, in arrival order: an `Unresolved` after a `Reconciled` forgets
  the reconciliation proof and makes the issuance reissuable again, so a
  consumer retries only its latest decision, never an older one.
  The writer refuses a token of any other issuance, demand or a transition in
  progress as `TopologyAckOutcome::Stale`. Otherwise one ledger write
  activates the discovery's children, resolves every Absent child (both purge
  lanes owed), and clears the account demand when all three proofs hold. One
  logical projection per account: any receiver's acknowledgement answers for
  all.

### Rebaseline sweeps

The repair drive (`engine/rebaseline.rs`, one worker per attachment) settles
scope demands. An attempt REBASES: the provider's complete enumeration ends
with a rebased cursor R whose baseline equals the enumeration (sighting
closure, `Account::rebaseline_stream`), and the End installs R. A sweep
certified by a later poll of the old cursor would keep a sighting deleted
before that poll forever: the old baseline never held it, so the old
continuation never reports it (IMAP and DAV snapshot diffs, CalDAV tombstone
suppression, JMAP's created-and-destroyed omission).

The provider can list membership at one state and replay stale content from
R. It can also use a paged read that covers items that stay in the domain
throughout the walk, with the staged sightings (minus removals) as R's
baseline. The first poll from R starts reconciliation against the domain.
Reconciliation reports missed members even below a listing watermark,
retracts sightings that have left the domain, and refreshes stale content.
Incomplete polls preserve outstanding reconciliation for retry. This lets an
Outlook user repair a public folder that spans multiple EWS responses.
A walk that cannot prove coverage with either form must report degraded
coverage or omit the checkpoint, leaving the repair demand owed.

Ordinary backfill on a scope with authoritative repair persists a scope
demand before exposing inventory entries. An item created after the live
baseline and deleted before the first live observation can be absent from
both ends of a live diff. The sweep removes that sighting if it has vanished,
as an Outlook user expects. If a sweep begins before the inventory is sent,
the observation fence refuses the page. An already-issued End cannot settle
the demand for a later sighting. Backfill persists the sighting demand before
reserving numbered delivery capacity, so a stalled store leaves that capacity
available to other folders. A page refused after the write may leave a
conservative sweep owed for the provider observation. The demand certifies
no delivery, and the reservation and publication still check the walk fence.
The repair lets an active backfill continue while it makes progress, and runs
after it finishes, parks, or stalls.
Continuity losses and live delivery gaps still get their own repair without
that delay. Graph calendar backfill enumerates the installed calendar window
so the same repair covers all its sightings.

A provider can use a stable scope key for a slot whose native selection
can change. Reattach asks the replacement's local
`Account::cursor_selection_changed` classifier before retaining such a
cursor. A proven change makes a new scope demand durable before the
swap, with an undo record in the same ledger write. Each record names the
reattach attempt, scope and staged demand id and preserves what the demand
replaced. An abort restores those priors newest first while the staged id
still owns the scope. The writer reconciles uncertain staging replies first,
so a write that landed despite its error still belongs to its attempt. A
refused reconciliation leaves the abort unanswered. The writer retains it
and retries after reconciliation, and the caller can repost it.

The registry cut drops the old cursor and fences the old scope before
publishing the topology marker. The commit removes its undo records in a
ledger write even when it has no provisional row to pardon. If confirmation
fails, the writer retains the demand verdict, reapplies it against the
reconciled ledger on subsequent requests, and makes a final attempt during
detach drain. A completed reconnect's repair therefore survives a transient
store failure even when no subsequent change row is written. An acknowledgement
or live establishment can also confirm a demand in the same atomic write
that makes its change row resumable, using the attempt's replacement scope
fence. An old-selection row or a born-condemned reattach insert cannot supply
that evidence. Saved receipt adoption runs after orphan recovery and follows
stored row ancestry, so a receipt from a prior attachment cannot confirm a live
cutover.

A staged demand is not swept until its attempt's cutover commits. The
attempt is marked cut in the same registry critical section as the account
swap. Before that mark, the only cursor a sweep could walk is the retiring
view's: the attempt's error path releases its establishment owners before its
abort is served, and a scope-local establishment failure releases one while
the attempt goes on. An End settled there would consume the staged id, and the
abort could no longer restore the prior. The writer's outstanding-demand test
refuses such a demand for issuance, settlement and lapse alike, and the repair
worker skips it so no enumeration is spent. After the mark, any End is the
replacement's, because a key sampled before the swap no longer matches at the
splice. Settlement drops the settled id's undo record in its own write.
Every staging write also drops the undo records of attempts already cut in
this attachment before it builds its own undo. Otherwise, a cut attempt whose
confirming write was refused would hand its pre-cutover prior to a later
attempt, and that attempt's abort would erase the installed view's demand. An
Outlook user expects a failed reconnect to keep the existing repair owed, and
a completed one to keep the repair its new view asked for. A cut whose
confirmation never reaches disk before detach is still unwound by the next
attachment's recovery.

An abort applies undo to the live ledger first. A refused write is carried
by the next ledger write or the drain at detach. On the first ledger load
the writer applies the same undo to all leftover records from earlier
attachments, newest first. An Outlook user expects a failed reconnect to
leave the existing baseline obligations intact and a later attach to recover
staging abandoned by detach or process exit. Detached reads through
`SyncEngine::rebaseline_demands` show the raw durable snapshot, including
staged demands pending that recovery. The new generation owns the
scope restart. Attach also checks stored cursors so it can restart from
a crash that left the previous selection's checkpoint on disk.
Hydration issued under the retired selection receives a cancellation
because these reads can carry memberships attributed to the previous
primary. New hydration still routes by the object id through the
replacement, including when the old primary is now a share.

- **Exclusion.** The attempt holds the scope's establishment owner and drive
  lease (taken before scheduler admission) and its activity guard from before
  Begin through the End or abandonment: no poll, push, fusion or
  establishment publishes in the scope meanwhile. A pause, stop or
  `checkpoint_now` abandons it.
- **Observation gate** (`ObservationGate` in `cursor/coverage.rs`). Begin
  closes the scope's gate and moves its epoch; the End or abandonment reopens
  it under a fresh epoch; a reset reopens it. A backfill page or marker and a
  repair hint carry the epoch of the fence their walk read, and are refused
  while the gate is closed or once the epoch moved: nothing observed before
  the splice is applied after it.
- **Cohort and staging.** Begin goes to every live numbered receiver (the
  cohort); tagged pages and the End go to the cohort only. The consumer
  stages tagged entries and removals and applies them only at a complete End.
- **Splice** (`CursorRegistry::splice_rebaseline`, in a writer turn). Under
  the lease, in one registry cut: the key, the leased entry, the domain of
  both the installed cursor and R are rechecked; the End carries R as its
  checkpoint at the entry's next chain position, with a token that is that
  change publication plus the settlement; R is installed only if a cohort
  member took it; the scope's certificates are dropped. Acknowledging the
  End writes row R and settles the demand in the same acknowledgement.

- **Continuation certificates** (`cursor/continuation.rs`). A live drive
  (poll or push) whose provider ends with `SyncEvent::CaughtUp`, whose
  terminal reached a numbered receiver with no delivery gap in that drive,
  records the certificate against the exact entry it installed, under its
  drive generation and the fence it published under. The record's key is the
  registry generation, scope fence, scope incarnation, lane generation and
  chain epoch; a cutover, reset, reinstall, chain restart or splice makes it
  stale. Certificates prove the account demand's children only. The proof
  uses the provider's reconciliation from the child's anchored baseline
  through its certified frontier and gap-free delivery of that drive. For
  Graph EWS public folders this covers differences observed by the scan
  against its cursor baseline. For example, a read flag hydrated between
  scans can revert under the same ChangeKey before the next scan, leaving
  no difference to report. The engine has no proof of the consumer's
  independently fetched state or what it applied.
  `Account::cursor_continuity_lost` (default `false`; Graph answers it for a
  public-folder cursor whose `continuous` bit cleared) classifies a cursor
  that cannot carry a proof. The verdict is made by the account that admitted
  the cursor (the drive that published it, with its own handle, and the
  establishment, fusion or attach that installed it) and is part of the
  registry entry (`RegisteredCursor::continuity_lost`), so it travels with
  the entry through a cutover's overlay of the live cursor, a rechain and
  every whole-entry check. A drive install of a lost entry drops the scope's
  certificates in the same registry cut, and `record_validation` refuses on
  a lost entry whatever the provider claimed. Later live advances retain
  the loss until a fresh baseline replaces it. A rebaseline attempt whose
  rebased cursor its account classifies lost is not complete (an incomplete
  End, the demand kept), so a splice only installs an entry without the
  loss.
- **Delivery: the attempt.** Per scope demand whose scope has an installed
  entry with a lane generation and a chain, while a numbered receiver is
  live. The planner samples the continuation key (and with it the fence)
  before loading the account handle and requires it unchanged after: the
  cutover swaps the handle and bumps the generation in one critical section,
  so a handle and a key of different incarnations are never paired. The
  committed topology is the registry under that generation. The handle's
  `rebaseline_domain` classifies the installed cursor; a refusal publishes
  `EngineNotice::RebaselineUnsupported` once per demand and retries rarely,
  the demand kept. `Rebaseline::Begin` goes to every live numbered receiver
  and the observer ring with a forced advisory permit; the numbered receivers
  it reached are the attempt's cohort. The provider's `rebaseline_stream`
  pages follow as checkpoint-free batches led by `Rebaseline::Entries {
  demand, attempt }`, through ordinary reservations, enqueued to the cohort
  only. Begin and every page are published in the registry cut that rechecks
  the key and the domain (`CursorRegistry::with_continuation`, registry then
  delivery then coverage), so a view change voids the attempt rather than
  letting it speak for a view it did not walk. Complete means every page and
  the completion report `Complete`, the completion's domain the full scope,
  `Exhausted`, the selection identity the installed cursor's, no inventory
  warning, and a rebased `Checkpoint::Change` taken without crossing a
  barrier.
- **The End** is the writer's splice (above), to the cohort members still
  live, carrying the rebased checkpoint and a change-publication `AckToken`
  whose receipt also names the demand and attempt (codec version 8).
  Observers and receivers that missed Begin get no complete End.
  An attempt that cannot complete sends a tokenless incomplete End to its
  cohort and backs off (2 s doubling to 5 min) under a fresh attempt id.
  That holds however it ends, a panic or a cancellation included: an
  `AttemptGuard` armed before the Begin sends it on drop, then releases the
  gate, then the activity guard. Exactly one End follows a Begin that went
  out: which one is decided under the delivery and coverage locks
  (`PendingCoverage::with_rebaseline_unit`), so the writer's complete End is
  refused once the incomplete one went out and the incomplete one once the
  complete End reached a receiver; a complete End that reached nobody leaves
  the incomplete one owed. A reset reopens the gate but does not cancel the
  owed End. A completing End keeps the gate closed until the writer has
  installed R, whatever became of the attempt. A detach closes delivery
  before it stops the worker, so a detached attempt sends no End. While
  a delivered End's cohort is live, no new attempt starts for that demand.
  One settleable End per scope demand: a newer one retires the older token.
- **Settlement through `SyncEngine::ack`.** The End's acknowledgement settles
  only against the issuance this incarnation recorded for that exact token,
  while the demand id is still outstanding and the key and domain still hold;
  otherwise `AckOutcome::RebaselineStale` (a replayed receipt after a restart
  always is, and the scope is swept again; its row R is still made durable).
  Durability: the acknowledgement first writes row R through the ordinary
  change acknowledgement; the stored row must be on the End's chain at or
  deeper than its position, else `RebaselinePending`, retried
  level-triggered (a failed ledger write too). Settling is one ledger write: the
  scope demand, the child's anchor (pinned in memory), and the account demand
  if every proof now holds. A cutover's Topology marker abandons every open
  attempt.
- **The account demand is re-evaluated** at a topology acknowledgement, an End
  settlement, and on every certificate and worker tick while it is
  outstanding (`ReevaluateRebaseline`, level-triggered). It clears only with
  no topology transition open, a `Reconciled` verdict remembered (after its
  write landed) for this demand and the installed evidence, complete
  discovery, and every discovered child repaired on a continuation whose
  current certificate carries the anchor its sweep was pinned to. A repaired
  child with no pin in this incarnation (repaired before a restart), whose
  installed anchor moved, or whose installed entry lost continuity is
  reopened once, reason `UnprovenContinuation`, and swept again. A folder
  that cannot be repaired (a Graph public folder over its item cap) keeps
  that scope demand owed and retried: visible, not held with nothing
  scheduled. The clear's proof is read at one registry cut
  (`Writer::parent_settles`), before the ledger write that records it: the
  certificates current at that cut proved provider reconciliation coverage
  through their own frontiers. A loss a drive installs while the write is in
  flight lands after the clear, exactly as one installed just after the
  write would.
  Once the account demand clears, a later loss starts its own scope repair.
  An Outlook user expects deleted mail to disappear even if the account
  sweep has already finished.

Consumer contract. Between a Begin and its End nothing else publishes data
into the domain (the lease and the gate exclude it). The attempt's tagged
entries and removals are staged under the attempt, not applied. At a
complete End, apply the stage, delete the domain's edges the stage does not
hold, commit with the End's checkpoint, then acknowledge the End's token. An
incomplete End, a Topology marker from a cutover, the end of the stream (a
detach), or a restart discards the stage. A hydration result never creates an object or edge, and one for a
domain object from a request issued before an applied complete End is
discarded and re-requested.

### Live delivery gaps

Live change data no committing consumer can hold any more, while the scope's
installed cursor and a later acknowledgement step past it, is a LIVE DELIVERY
GAP (`cursor/delivery_gap.rs`). Two doors: a numbered receiver departs holding
live data it never committed and every receiver still live subscribed after
that data was sent; or a live batch carrying changes is sent while no numbered
receiver is live. A user who deleted a message elsewhere expects it gone, so
the gap becomes a scope rebaseline demand, reason `DeliveryGap`, and the sweep
above shows the consumer what it missed (its complete End deletes every edge
the enumeration lacks).

- **Exposure.** Every admitted live-drive send (poll or push,
  `DeliveryAdmission::publish_live_if_fence`) is recorded under the delivery
  lock with the receiver count at the send and its certifier: the number of
  the first change publication of the scope at or after it. Fusion is not:
  its pages stay under the establishment window. A checkpoint-only `Done`
  adds nothing but certifies the data before it. Bounded per scope: past the
  cap the two oldest entries fold into one (older readers, later certifier),
  which can only cost a spurious sweep.
- **Certification** is judged when the consumer submits an acknowledgement
  (`WriterHandle::ack`), as the establishment window is: a change publication
  of this ledger numbered `n` certifies the scope's exposure through `n`,
  because an acknowledgement certifies the shared consumer store holds the
  prefix through it. That is a dependency on the contract, not a check: an
  acknowledgement of a later position while the receiver holding earlier data
  has not committed it erases the evidence before the departure can see it.
  A complete rebaseline End, when minted, certifies every live send before it
  (the attempt's lease kept live sends out of it).
- **Gaps** are raised at a departure (front exposure beyond every live
  receiver) and at a readerless send of changes. A departure during detach
  teardown raises none, for the same ruling that makes the departure sweep
  inert. Exposure and gaps survive scope and account fences: a fence revokes a
  producer's authority, it does not relieve the obligation to the consumer.
  A readiness retry for a missing or moving continuation backs off from two
  seconds to five minutes. A new demand id or installed continuation clears
  that delay when observed, so a restored folder can catch up promptly.
- **Durability.** A change row written by an acknowledgement while its scope
  has a pending gap carries the demand in the same store operation, so no row
  past a gap is durable without its repair. The repair worker also wakes on
  every gap and has the writer record pending gaps (`reevaluate_rebaseline`
  records them first, even with no account demand); detach records the rest
  on the writer's budget. An outstanding scope demand whose sweep has not
  issued a complete End absorbs the gap; one whose End is issued is replaced
  under a fresh id (that End's enumeration may predate the lost data). While
  a replacement being staged owns the scope's demand, nothing can be made
  durable (its abort would take it back), so a change row of that scope is
  withheld, `CompletionRefusal::DeliveryGapPending`, until the cutover or
  abort. The account demand does not clear while any gap is pending
  (`Writer::parent_settles`, read after its registry cut), except a gap an
  absence proof retires.
- **Absence proofs.** Exposure entries carry a monotonic sequence and a gap
  the newest sequence it covers. When a verdict lands on a marker whose
  cut stamped a scope absent, the exposure and any gap of that scope covering
  only data before the stamp are retired
  (`PendingCoverage::absence_proved`): the consumer committed the removal,
  so nothing there is owed. Data at or past the stamp still holds. The
  account demand's clear ignores gaps its own verdict's landing retires.
  Pinned by `an_absence_proof_retires_only_what_preceded_its_stamp` and
  `an_empty_discovery_does_not_settle_over_an_unrecorded_gap`.

- **Attachment epoch.** Before a poll or push drive sends its first batch
  carrying live changes for a scope, the writer persists that scope's exposure
  marker. Later batches and drives reuse it for the attachment, including
  across cursor resets and reattach cutovers. A refused write holds back the
  batch and its cursor advance. On clean detach the writer drops markers for
  scopes with neither uncertified live data nor an unrecorded gap after
  delivery closes and queued acknowledgements drain. The next attachment
  atomically replaces remaining markers with fresh `DeliveryGap` demands
  before resuming scopes or processing saved acknowledgements. A crash can
  trigger an extra scope sweep even if consumers committed all its batches.
  This favors replay over leaving an externally deleted message visible
  because a snapshot-diff provider has no deletion left to report.

A demand for a scope with no installed cursor waits until the scope returns or a topology absence
proof retires it, which needs an account demand to supply the destructive
marker; a standalone gap for a deleted scope, or a quarantined folder's gap,
keeps waiting.

## Checkpoint store

```rust
pub trait CheckpointStore: Send + Sync {
    fn claim_attachment<'a>(
        &'a self,
        account: &'a AccountId,
    ) -> Pin<Box<dyn Future<Output = Result<AttachmentFence, Error>> + Send + 'a>>;
    fn apply_transition<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        transition: CheckpointTransition,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
    fn invalidate_scope<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        op: RetirementOp,
        scopes: &'a [CursorScope],
        lanes: &'a [PurgeLane],
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
    fn read_change_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<ChangeLaneRead, Error>> + Send + 'a>>;
    fn read_backfill_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<LaneRead<BackfillCheckpoint>, Error>> + Send + 'a>>;
    fn get_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ChangeCursor>, Error>> + Send + 'a>>;
    fn get_backfill<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<Option<BackfillCheckpoint>, Error>> + Send + 'a>>;
    fn put_ledger<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
    fn get_ledger<'a>(
        &'a self,
        account: &'a AccountId,
    ) -> Pin<Box<dyn Future<Output = Result<DebtLedger, Error>> + Send + 'a>>;
    fn put_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        cursor: ChangeCursor,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
    fn put_backfill<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        checkpoint: BackfillCheckpoint,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
    fn read_change_metadata<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<ChangeRowMetadata, Error>> + Send + 'a>>;
    fn retire_lane<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        scope: &'a CursorScope,
        lane: PurgeLane,
        expect: RetireExpect,
    ) -> Pin<Box<dyn Future<Output = Result<bool, Error>> + Send + 'a>>;
    fn get_scope_lineage<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ScopeLineage>, Error>> + Send + 'a>>;
    fn begin_scope_lineage<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        begin: LineageBegin,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<ScopeGenerations, Error>> + Send + 'a>>;
}
```

Each account has a durable, strictly increasing attachment epoch.
`claim_attachment` advances it atomically and returns an `AttachmentFence`.
Use `AttachmentFence::new` to wrap the persisted epoch and `epoch()` to
compare it at the backend. Every write checks ownership in the same
transaction or lock as its effect. A fence older than the latest claim for
that account returns `Error::AttachmentFenced` without changing any row.
Keep the epoch across `clear_account_checkpoints`. Reads are unfenced.

A mutation is terminal when its future returns. A backend may report an error
after commit if it lost the reply. It must ensure no part of that invocation,
including internal retries, can take effect after returning. A dropped future
can still leave work in progress under its original attachment fence. After an
ambiguous ledger write, the writer blocks further account-wide ledger
replacements until it reconciles with the store. When the durable ledger
encodes equal to the one submitted, and the submitted one differs from the
ledger last known durable (so the equality proves the write landed), that
ledger is the account's, with the
proof and discharges it carried: the writer adopts it and replays, in order,
the sticky mutations (debt admission and purge marks) it journaled since the
write went unanswered. Every such mutation of the writer's ledger goes through
`FencedStore::accrue`, which journals while a write is pending; anything else
reaches the ledger only by committing a staged copy after a successful write.
Otherwise it reconciles the changed purge and retirement marks. It also checks row tags for provisional ownership and the lineage id for
a failed lineage begin. An unresolved write blocks the detach flush too.

Attach claims before restoring proof order. An in-slot reattach keeps the
existing writer and its fence. A standalone writer claims before its first
request. When the store fences a writer, that writer permanently stops
serving requests and skips the drain and purge flush. Later callers receive
`Error::ShuttingDown`. Uncommitted work is left for the successor to rediscover,
as after a crash. Consumers should arrange one active owner per account and
store.

Within one process, claims of one account on one store allocation are
admitted one at a time, in admission order (`FencedStore::claim`): an admitted
claim runs in a detached task to the store's terminal reply even if its caller
is dropped, and the next claim waits for it. So a standalone writer aborted
mid-claim cannot land its claim after a successor's and fence the successor
out, and a caller dropped while still queued issues no claim. Not covered: two
handles reaching one backend through distinct store allocations, a runtime
shut down with a claim in flight, and claims from other processes; those stay
the one-active-owner rule above.

A lane's identity is the pair of account reset generation and scope lane
generation. Read both counters and the optional row in the same backend
snapshot. The engine compares generations for equality only, so the binding
rule is uniqueness, not arithmetic: a pair never recurs for the same
`(account, scope, lane)`. Every successful retirement gives each affected lane
a generation unequal to every one previously exposed for it, and an account
clear advances the reset identity so every generation the account exposed is
invalid; lane counters may restart under the new reset. A clear that deleted
generation records without advancing the reset, or advanced only lanes holding
rows, would let a writer holding the still-current fence write under a token
read before the clear. `invalidate_scope` advances each named lane once, even
when empty, and makes its old rows unreadable in a single transaction across
all named scopes. The in-memory store deletes those rows in that transaction.
Each call names its retirement with a `RetirementOp` (the attachment epoch it
was registered under, then a per-attachment sequence; totally ordered per
account). The store keeps the highest op applied per lane, durably and across
`clear_account_checkpoints`, and in the same transaction skips every lane whose
recorded op is equal or higher; the call still succeeds. One retirement can
then be submitted by more than one party, or land late, and take effect once:
a delayed submission never retires a lane re-established after it. The fence
is the caller's current authority; the op may have been born under an earlier
attachment, which is how a successor settles a durable mark.

Ingress reserves an invalidation attempt for each affected scope and lane
under the retirement lock before notifying the writer. One attempt can cover
the entire op. Timed retries and authority reads reuse the same op and join
any tracked attempt for their lane. The writer never awaits invalidation.
An attempt whose store call has not answered within two minutes is
abandoned by its own task, which frees its lanes for the next retry or
authority read to replay the same op: a store that committed and lost its
reply must not block the lane until detach. The abandoned attempt confirms
nothing, and replay is idempotent per the store contract above. Each attempt
clears only the entries that carry its own id.
Its drain retires publication boundaries, carries debt and revokes locally
earned authority. For a lane whose invalidation is unconfirmed, it durably
records the op before removing the pending registration. Reads and
acknowledgements still receive `LaneRetirementPending` while the mark awaits
confirmation, except a foreign change receipt, whose debt is imported with
its position withheld (see "Saved acknowledgements at attach"). After settlement a receipt of the retired generation follows
the ordinary generation check.

A successful attempt records the highest confirmed op per lane and wakes
the writer even if the pending registration is gone. The writer settles
confirmed marks in a ledger write. Pending registrations and ledger marks
(including marks loaded from a prior attachment) keep a retry timer armed
with backoff from one second to one minute. A lost ledger-write reply is
reconciled before further ledger writes. Account clear retains owed op
marks because an older op's first landing still needs to be fenced from
fresh rows.

At detach the writer seals attempt admission, drains confirmations already
available and persists owed marks for the rest. It awaits the ledger writes.
Writer exit or cancellation aborts tracked attempts. A stale attachment
fence received by an attempt also wakes the writer so it stands down.

Folding and replay watermarks use both publication stream and lane generation.
A ceilinged backfill discard also limits its retirement and fence to the
receipt's generation. A delayed marker can therefore release its old
boundaries without displacing a replacement that already published on the
same scope and partition.

`retire_lane` advances one lane and removes its rows without decoding them.
`RetireExpect::Current` retires the current lane, including an empty lane.
`Generation` compares lane authority and `Row` compares a change row's tag
across generations. A mismatch returns `Ok(false)` without changing the lane.
This operation preserves the ledger and carries no retirement op.
`clear_account_checkpoints` advances the reset generation and may drop the
individual counters. Legacy rows start at generation zero.

A transition with an expected generation compares it at the point of effect.
On mismatch the store returns `Error::Superseded` and leaves checkpoint and
ledger untouched. Success preserves the generation, so two ordered advances
from one walk can both commit. Consumer backfill writes carry this expectation.
A fresh live establishment also compares the generation from its original
change-lane read, including an empty read. Initial attach reads the new lane
generation after a schema clear and before asking the provider to establish.
A folder retired while the provider prepares a fresh cursor must establish again
under its replacement generation.

The writer has an attachment-local lane retirement gate. Lifecycle deletion
and classified restart register into it. A classified restart of a live drive
takes the registry write lock, checks the failed drive's fence and holds lane
admission across the coverage fence, registry deletion and retirement
registration. Announce the restart and start its ingress attempt only after
that cut. New classified restart ingress must raise the coverage fence before
posting the retirement and complete both before starting store work.
A classified change read needs both lane revisions
because it supplies both generations to a possible lineage begin. Backfill
reads and permits need only the backfill revision. The writer checks those
revisions again before adopting the result of a store call. Even a store
read that observes the replacement generation must be retried if the
operation began before retirement. The writer answers
`Error::LaneRetirementPending`. Classified change reads route a change-lane
refusal through the scope's purge retry path and a backfill-only refusal
through a non-condemning `BackfillDeferred` retry. A lineage begin,
a Ready bootstrap's non-deleting one or a fusion walk's deleting one,
answers any lane refusal as a stale read (`BeginFailure::reread`), retried
by a fresh classified read without condemning the row.

Deferred inventory keeps both lane generations from attach's classified read,
including when the row is absent. Scoped establishment passes the generations
from its own classified read into fusion. A deleting lineage begin compares
both before retiring either and hands the walk its replacement authority; a
mismatch defers the walk (`FusionOutcome::Deferred`) to a fresh read.
Fusion's page and terminal receipts carry that change generation, or the
original read's generation when no begin was needed. A deferred retry after
a deleting begin starts at the beginning under the returned generations.
The begin retired its old resume row. Replaying the prefix protects users
from skipping mail after an interrupted inventory.

Ready establishment and fusion install the cursor with its change lane
generation. Live drives carry that generation on their receipts and preserve
it as they advance the in-memory cursor. Reattach cutover copies the position
and its generation together. When cutover retains a live cursor over a staged
cursor, it retains the live cursor's generation as well. The store can
therefore refuse a live receipt after its lane is retired, even while the
attachment still owns the writer.

Every writer requires a position acknowledgement to carry its lane generation.
An unversioned receipt that otherwise passes admission persists admissible debt
and answers `Withheld(Unvouchable)`. It cannot advance a position, apply proof,
confirm an establishment, or reuse a persisted-position reply. Checkpoint-free
repair acknowledgements follow their existing rules.

Custom change producers read the cursor and generation together via
`SyncEngine::read_change_lane` or `WriterHandle::read_change_lane`. The writer
settles owed purges and checks retirement admission before returning authority,
including for an empty lane. Install that generation with
`CursorRegistry::put_with_generation`, `Multiplexer::register_cursor`, or
`Multiplexer::fuse_inventory_done` as appropriate. These doors, value-only
`CursorRegistry::put` and `publish_if_generation(Some(cursor), ..)` are public
replacements. They advance the per-scope drive fence and hold retirement
admission through the install. A pending or durably owed change retirement
refuses the install. The registry puts return false, the multiplexer returns
`LaneRetirementPending`, and `publish_if_generation` returns `None` before
calling its callback. A writer read can settle an owed mark before returning
new lane authority. Engine drive advancement and internal establishment
installs keep their drive fence.
There is no public one-shot
change driver any more: the public `drive_changes_stream` was removed by owner
ruling (2026-12-06), so a producer whose changes should flow through the
engine's delivery and checkpoint machinery does so as an `Account`, polled by
the engine or by a `Multiplexer` it runs. `CursorRegistry::with_drive` stays a
registry primitive for caller-managed work, with
`publish_if_drive_generation` for caller-managed publication; that install
writes no lane generation and no row ancestry.

Custom backfill producers obtain the resume row and permit through
`backfill_checkpoint_writer`. Stamp the permit's `lane_generation()` on the
`PagePublisher` with `with_lane_generation` and pass its `loss_baseline()` as
`undelivered_before` for the whole `BackfillRunner::run_partition` walk.
A custom producer must capture authority before starting the work that
creates the position. A later read can belong to a replacement lane.

A writer-minted `RowTag` identifies a change write by attachment epoch and
sequence. A live acknowledgement whose position has a place in its row
ancestry writes it under a chain tag instead (high bit of `epoch` set, chain id
and depth; see "Saved acknowledgements at attach"). A store treats every tag
as opaque identity. Store it atomically with the row and clear it on an
untagged write.
`read_change_metadata` reports presence, tag and generation without decoding
the cursor. A provisional rollback retires only the row with its birth tag.
This lets a live establishment keep its progress even when it writes the same
cursor bytes and its commit reply is lost.

The two lineage methods are required. `begin_scope_lineage` atomically compares
supplied authorities, installs the lineage and ledger, advances both lane
generations, and deletes the backfill rows. It deletes the change cursor when
requested, or adopts it under the returned change generation and preserves its
tag. When a retaining begin supplies a row identity, compare it before
adoption. For a legacy row the comparison is an absent tag and equal cursor.
A begin settles the scope's backfill purge mark in the same transaction
that retires the backfill lane. The next resume read keeps the generation
returned by the begin, so fresh backfill progress remains usable.
A crash between
the lineage write and the deletes would leave a cursor of the old generation
beside a lineage of the new one. `clear_account_checkpoints` deletes lineages
with the account's other rows. A wrapping store can delegate the claim,
invalidation, change-lane read and metadata, and lineage methods with
`bifrost_sync::delegate_store_bookkeeping!(field)`.

`get_backfill` implementations MUST select rows with
`backfill_checkpoint_is_later`, including when maintaining a latest-row index.
Selecting the greatest `items_done` violates the contract: those are honest
counts, and completion can tie or have fewer items than a partial row. A proven
completion outranks partial rows independently of counts. The writer remembers
completion rows it has read or successfully written in this attachment, keyed
by the lane generation. A later resume read within that generation that hides
its completion fails with `CheckpointStore`. A replacement generation can
start a fresh walk even when retirement has reached the store ahead of writer
cleanup. A completion acknowledgement supplies the generation captured by its
walk. Writer cleanup drops the evidence when it successfully retires the lane.
Rejected or withheld acknowledgements
that leave those rows intact, stale discard requests, and bounded discards that
protect a newer walk retain the evidence. A cold attachment cannot detect an unobserved
hidden row: the trait offers selection, not row enumeration.

`put_change_cursor` and `put_backfill` are provided convenience methods and
must not be overridden. They read the ledger and write it back with the row,
so a ledger write landing between the two calls is undone. The engine never
calls them (its single writer uses `apply_transition`); they exist for seeding
and tests, and a caller must not race them with another write of the same
account. Their stale-fence refusal comes from the `apply_transition` they
call, so an unreadable ledger can answer first. `apply_transition` atomically advances a checkpoint
with its ledger. Required `clear_account_checkpoints` atomically deletes all
change and backfill rows for one account and persists the supplied ledger;
backends need a transaction over all three row families and account-wide row
addressing. Other accounts remain untouched. A reset proves no coverage: old
repair target ids, operator decisions, retry history and audits survive. Later
coverage discharges debt only when generation and domain comparison allow it;
an incomparable re-walk can leave debt open and completion blocked. An unreadable
ledger, including nested barrier checkpoints, fails every reader rather than
becoming empty; the one exception is attach's bootstrap read, which clears the
account and writes a ledger containing only the account rebaseline demand.
The implementation replaces the stored ledger without decoding it.
A scope restart retires the change lane so the next establishment starts
fresh. Provider deletion retires both lanes. A backfill discard retires
the backfill lane, including any completion row. Ordinary restart and disable
preserve backfill state so a cursor invalidation does not rehydrate the scope. A store that no-ops
`clear_account_checkpoints` strands the account on rows it cannot read and
pins the consumer to ids the protocol has disowned.

A store that decodes durable bytes must surface a schema it cannot
read as `Error::SchemaIncompatible` from `read_change_lane`; that is
the signal both establish paths key on. A wrapping store that changes the
versioned read can use
`bifrost_sync::delegate_store_bookkeeping!(field, custom_change_read)` and
supply its own atomic change-lane read. Any other error is treated as a store
failure and propagates.

The same applies to the ledger. `get_ledger` returns a `DebtLedger` by value and
`apply_transition` / `put_ledger` take one, so a durable backend needs a
serialized form for it, and `encode_ledger` / `decode_ledger` are it - a backend
is not expected to invent one, and must not, because ledger state is
engine-owned. A backend that keeps ledgers only in memory is running a
DEGRADED store, not a simpler one: a restart forgets accepted debt, and a
degraded scope comes back looking clean until something re-enumerates it. That
is a legitimate choice for a test double, which is what
`InMemoryCheckpointStore` is, and not one for a persistent backend.

`InMemoryCheckpointStore` is the test backend (HashMap-backed). No
sled / sqlite default; storage is consumer-owned.

### Store conformance suite

`bifrost_sync::store_conformance` checks a consumer's store against this
contract through the trait. The consumer implements `StoreHarness`: `store()`
is required, and five optional hooks reach below the trait - `reopen` (a new
handle over the same durable state, after the harness released the old one),
`write_raw_ledger`, `fail_next_ledger_read`, `corrupt_change_row` and
`corrupt_backfill_rows` (replace payload bytes at the codec boundary, keeping
key, tag and generation). `run` executes every entry of `CHECKS` and returns a
`Report` of per-check `Outcome`s: `Passed`, `Failed` with every violation
observed, `Skipped` for a missing hook, or `Inconclusive` when a setup
operation failed (the trait permits a refused claim) or an operation under test
returned a plain `Error::CheckpointStore`, which the contract permits even
after a commit. Inconclusive is not a pass; a typed answer where success was
owed (`Superseded`, `AttachmentFenced`, a decode classification) is a failure. `run_check` runs one check by its
stable id. `Report::assert_conforms` accepts skips; a consumer wanting full
coverage also asserts `skipped()` is empty. Every check mints fresh
`bifrost-conformance-<uuid>` accounts and leaves its rows, epochs and op
history behind, so the suite belongs on a disposable namespace.

The checks cover attachment epochs and stale-fence refusal on every mutator
(including that a refused invalidation did not record its op), transition
round trips with opaque chain tags, generation authority as equality tokens
(stale tokens from before a retirement, a lineage begin or either of two
clears), backfill selection against a model of `backfill_checkpoint_is_later`
over the rows `backfill_checkpoint_compacts` and same-partition replacement
leave, written in every order, per-lane retirement-op history across
`retire_lane`, lineage begins, clears and attachments, `retire_lane`
semantics, lineage begin comparison and adoption, ledger round trips,
`LedgerUnreadable` faults that match `decode_ledger`, historical ledger rows
inside the readable window, retrieval faults that must be `CheckpointStore`
errors, decode-free metadata, retirement and clear over unreadable rows, and
durability across a reopen. What a green run cannot show is stated in the
module doc: crash atomicity, terminality after return, a raw-byte calendar
tag 3 versus 6 index, and compaction hidden behind a completion marker.

`crates/sync/tests/store_conformance.rs` runs the suite against the in-memory
store, against a wrapper implementing every hook, and against wrappers with
one defect each (fence ignored, selection by `items_done`, account-wide op
high-water, dropped row tags, a lineage begin ignoring its generations or its
row identity, retrieval fault
reported as unreadable, decoding before retirement, lineages kept across a
clear, a reopen that forgets), each asserting its check fails.

### Backfill row selection and compaction

`get_backfill` uses `cursor::store::backfill_checkpoint_is_later`, the public
engine-owned comparison helper. It compares one lexicographic sort key, so the
order is total and a store reducing its rows in any order picks the same row:
proven completion first; then a page row over any other row; then, between
page rows, the position an open-ended walk would resume from (a closed window's
end, an open window's start, 0 for an unmarked row, the mapping
`open_pages_resume` applies); then `items_done`, parsed page upper bound and raw
bytes. `items_done` is a per-partition count, so ordering by it first kept a
dense earlier window over a sparse later one and re-walked the gap. Only an
open-ended page walk reads a page row back, and a non-page row resumes it from
0, so promoting page rows loses nothing; rows past a known hole are discarded
with the walk that lost the page, so the furthest surviving position is the
consumer's furthest persisted one. `backfill::marker::BackfillKey` (re-exported by `partitioner`)
owns versioned and legacy completion keys and their proof rules. It delegates full, time, UID
and page key encoding and decoding to
`bifrost_types::wire::partition::InventoryKey`, retaining unknown bytes as
opaque keys. Existing `complete`, `complete:v2` and `page:F:T` rows remain readable; legacy empty-plan markers retain their one-time recheck.
`InventoryPartition::durable_key` in `bifrost-types` owns generation of partition
keys with an exhaustive match; the engine has no shared unknown-variant key.
Consumer stores must apply `cursor::store::backfill_checkpoint_compacts` within
the checkpoint-and-ledger transaction. Proven completion removes every older
row of the scope. A time-window checkpoint removes other time-window rows in
that scope, bounding unfinished absolute-time history to one row across
attaches. Fixed plans replay every partition after interruption, so those rows
cannot provide positional resume evidence. Time compaction preserves completion,
page, UID and unknown rows, other scopes and accounts, and the supplied ledger.
The in-memory backend implements both rules. The trait specifies these storage
semantics, just as it specifies atomicity; external backends remain responsible
for honoring them and the public resume comparison helper.
Because a proven completion outranks every partition row, every path that must
re-walk a scope deletes the marker first. A provider-deleted scope does this
through `reset_scope_for_deletion`, and schema recovery
through `clear_account_checkpoints`. A routine restart and a disable keep the
marker deliberately, so an ordinary cursor invalidation never costs a full
historical walk.

Page checkpoint
`items_done` counts entries and explicit removals observed before
`LiveSupersedes` filtering;
filtering therefore cannot make a full inventory window look short and
falsely signal exhaustion.

`Partition` is `Hash + Eq` (additive change to `bifrost-types`)
because the in-memory store keys on it.

## Read-back guard

The campaign's internal read-back report preserves requested ids and partial
progress through a stream termination. A termination carrying engine recovery
is stamped as it arrives and forwarded with item directives after admission
is released. A user whose mailbox became stale during verification gets
scope recovery even if the provider never reported an individual verdict.
The public flag, move, and destroy
read-back guards return a stream termination as an error. A successful guard
returns one `MutationTargetReport` per distinct requested id in first-occurrence
order. Satisfied, unsatisfied and unresolved observations yield `Skipped`,
`ObservedUnsatisfied` and `Unconfirmed` rows respectively, with the existing
counts summarized from the rows. The engine checks envelope and hydrated
identity, then requires FlagsOnly for flags and Metadata for moves. The account's pure
`flag_target` judges flag state in its own write vocabulary. Move observations
check destination membership with `MembershipScope::same_container`, including
the explicit Folder/Mailbox bridge and excluding Owner tags. Destroy treats
presence as unsatisfied and
explicit `NotFound(Message)` as satisfied: bulk destroy targets mail messages.
A missing mailbox, account, or any other resource kind does not prove the
message absent and remains unresolved. So does a message not-found the
producer qualified (`AccountError::permits_absence_inference` is false: the
reply may mask denied access, as Exchange's `ErrorItemNotFound` does, or no
server answered), and one with an `Unsent` attempt anywhere in its chain. Missing, failed, incomplete, wrong-projection,
and indeterminate observations remain unresolved. Equal duplicates agree;
disagreeing duplicates remain unresolved even if later observations agree.
Per-item engine failures are retained alongside the observations.

## Structured degradation and acknowledgement outcomes

An enterprise consumer must distinguish an unavailable share from lost grants,
barrier debt from push downtime, and an accepted acknowledgement from an actual
checkpoint advance. Human diagnostic text is not a discriminator.

`SyncEngine::ack` returns `AckOutcome::Durable` or
`AckOutcome::Withheld(CompletionRefusal::{OpenDebt, WalkNotWhole, Unvouchable})`.
`AckOutcome` is `#[must_use]`: callers must inspect whether an ack became
durable or completion was withheld before promising durability.
Prior-attachment backfill rows are `Unvouchable`. A checkpoint-free repair ack
is `RepairAccepted`: it acknowledges repair delivery without promising a
checkpoint write. The writer mints a repair batch's token, broadcasts the
batch and parks the pass's resolutions under the token in one turn, so the
acknowledgement always arrives after its resolutions are parked and an
acknowledgement that finds nothing parked is never remembered. At most 64
passes stay parked; the oldest (smallest token, which is mint order, since
every parked token is this ledger's own) is evicted together with its coverage
claim, and its obligations stay owed for a later pass. Resolutions parked
under the exact token are applied on acknowledgement even when the shared
repair watermark already covers it (another pass settled in between), and a
failed ledger write parks them again, so a retried acknowledgement re-applies
rather than answering `Ok` with the discharge left to a later pass, unless
the cap evicted them first. Withholding preserves the existing
retirement and ledger rules; it does not announce a durable checkpoint.
`Error::AckRejected(AckRejection)` identifies unknown publications, routing
mismatches, invalid envelopes and publications of a retired scope lineage
(`RetiredLineage`, see "Identity generations") before writing. `Error::AckStore`
preserves the store's original error after a valid ack, distinct from caller
rejection.

Scheduler pressure is `AdmissionFailure::LaneFull { priority, capacity }`.
Forgotten account budgets, poisoned budget locks and closed pools retain distinct
variants through the scheduler's response channel. The wire-start gate retries
only full lanes; permanent admission failures stop the drive. Conflicting caller
versions retain their target id, and an inventory `Done` for the wrong scope
retains expected and actual scopes.

Engine advisories use `WarningKind::Engine(EngineNotice)` and preserve the
originating `AccountError` where one exists. `ChangeDelivery::publish_warning`
fills an absent warning scope from its `EventScope`, preserving a producer's
more specific scope. IMAP strategy warnings retain `StrategyDowngrade`.
`BackfillRegistry` distinguishes never-started `Pending`, `Retrying`,
`Throttled`, `OperatorBlocked`, `RestartingAfterLoss`, `Running` and `Completed`.
These are live scheduling observations; durable resume remains store-owned.
A failed writer barrier query stops the walk as a retryable observation failure;
it cannot claim `OperatorBlocked` without an observed operator barrier.

## Error / Terminated / Warning

Engine-authored account errors use `AccountErrorBuilder::new(PrimaryCause)`.
Scope-directed state causes contain their required `CursorScope`; throttle
evidence lives in the primary rate or quota cause and survives decoration and
partial-commit records. See `reference/error-model.md`.

Engine-side `Error` (distinct from `bifrost-types::AccountError`):

- `AccountNotAttached(AccountId)`
- `AccountAlreadyAttached(AccountId)`
- `OpenFailed(#[source] bifrost_types::AccountError)`
- `EstablishCursorFailed(EstablishFailure)`
- `EstablishCursorTerminated(#[source] bifrost_types::AccountError)`
- `CheckpointStore(String)`
- `AttachmentFenced(AccountId)`
- `SchemaIncompatible`
- `ShuttingDown`
- `Paused`
- `Account(#[from] bifrost_types::AccountError)`
- `Other(String)`

Stream termination is the `SyncEvent::Terminated(AccountError)`
variant; the engine dispatches every termination through
`crate::recovery::plan_recovery(error)`, which collapses
`AccountError::recovery()` into the closed
`RecoveryPlan { Retry, Reconcile, Engine, Terminal(Fatal) }` enum.
`RecoveryClass` is non-exhaustive, so this boundary cannot enforce
compile-time exhaustiveness. It matches the three actionable advice variants
directly, validates terminal errors with `Fatal::try_from`, and routes unknown
nonterminal advice to operator override rather than panicking or replaying.
The operator warning retains the bounded `UnsupportedRecoveryClassification`
reason and the original error. Its support-only message and protocol detail
include the rejected recovery classification's debug representation, so an
operator can identify which advice the engine could not handle. Classification
text remains diagnostic evidence, never a new dispatch input. Operator
override is IT configuration, so the warning stays in support diagnostics.
`Engine(EngineDirective::*)` directives drive
`restart-scope` / `restart-account` / `downgrade-strategy` /
`downgrade-capability` / `schema-clear` / `operator-override` /
`disable-scope` flows. `DisableScope` quarantines a single cursor scope,
for example after a shared IMAP folder becomes inaccessible. The engine
retires the scope as a provider deletion does (lifecycle epoch, fence, then
registry), which revokes every obligation recorded for it before the
quarantine, drops its parked repairs, deletes its durable cursor, drops it
from the membership index, calls `Account::push_withdraw_scope` on the current
instance, and broadcasts a scoped `WarningKind::Engine(EngineNotice::ScopeDisabled)`
warning with neutral text and the original error attached. The poll loop
self-drains on the next iteration and siblings keep syncing without an
account pause or an auth-lost state. Push
withdrawal is the enterprise expectation that a revoked folder stops being
watched and resumes when access returns: the subscription registry row is
left alone, and so is the consumer's push intent that reattach recreation
reads, and a scope re-establishment that commits a live cursor calls
`Account::push_restore_scope`. Withdrawal is instance-local and unpersisted;
a reopened account starts with nothing withdrawn. Providers may keep
coverage at the granularity they support; those that take the no-op default
keep watching the scope. `Terminal(Fatal)` is the type-system collapse point
that enforces "the engine has nothing left to try"; both the terminal arms
(multiplexer and engine) emit a structured `TelemetryView` `warn!` rather
than writing to any built-in queue or dashboard. Any operator-notification
queue is the consumer's to build off the broadcast
`SyncEvent::Terminated`, plus the `EngineNotice::PushDegraded` warning for
push failures, which never terminate anything.

### Producer-emitted inventory warnings are forwarded, not absorbed

Both inventory front ends - `InventoryFusion::run_stream` and
`BackfillRunner::run_partition` - forward `InventoryEvent::Warning` onto
the account change stream as a `SyncEvent::Warning`, the same way they
forward `Terminated`. Only `Progress` is absorbed.

This matters because for two live producers the warning is the ONLY
announcement of a degrade the consumer would otherwise have to infer.
Graph's public-folder walk emits one when a folder passes
`PUBLIC_FOLDER_LIVE_IDS_CAP` and drops to additions-only, at which point
deletions stop propagating for that folder; `reference/graph.md` describes
that degrade as announced. IMAP emits one for a QRESYNC -> CONDSTORE
strategy downgrade.

The IMAP case is why absorbing these was worse than dropping an ordinary
message: `take_qresync_negotiation_warning` is a ONE-SHOT guarded by an
`AtomicBool` shared with the changes path. Backfill and deferred inventory
both reach it at attach, racing the multiplexer, so whichever lane arrived
first consumed the flag - and if that lane discarded the warning, the
changes path could never re-emit it. The consumer never learned the
account was running on a downgraded sync strategy.

Note this is distinct from the warnings the engine SYNTHESIZES
(`InventoryWalk::warn_coverage` for incomplete coverage, `announce_page_loss` for page
lanes). Those describe what the engine concluded; these carry what the
protocol crate observed.

The reopen listener never sleeps for a bare `RecoveryPlan::Retry`.
The originating poll, push, or mutation path owns an actionable retry;
the listener only records shared throttle deadlines and stays
available for engine directives. Sleeping there would serialize
restart and schema recovery behind a delay after which no operation was
actually retried.

Reopens use `ReconnectBackoff` with the shared `BackoffPolicy` jitter rule:
a uniform addition from zero through one quarter of the base delay, seeded by
UUID entropy rather than wall-clock resolution. The base starts at 1s and caps
at 5min; jitter may extend that cap by one quarter. The attempt budget is three.
The three reopen loops, lifecycle reconnects and backfill retries all use this
same pacing implementation. Named engine policies are constants built with
`BackoffPolicy::new`; provider push policies remain provider supplied.
Lifecycle (30s to 480s) and backfill (5s to 300s) disable
jitter. Backfill reaches its 300s cap rather than stopping at 160s.
`AttemptBudget` and `CumulativeWaitBudget` distinguish the reopen count from
the independent 300s repair hold budget. Per-scope re-establishment
dispatches each failure through `plan_recovery` rather than
blind-retrying every class: a `DisableScope` establish failure
quarantines the scope immediately (same rule attach applies), and a
terminal class skips the remaining budget straight into the
exhaustion tail - another attempt cannot repair it. Two exceptions keep a
cursorless scope owned. An attempt whose own committed reset handed back a
restart of the scope (a condemned lineage, a resumed walk's `RestartScope`)
before any fresh walk ran grants one extra attempt, once: on the last attempt
it otherwise served the restart and never walked. And a per-scope budget that
ends on `Error::CheckpointStore` parks the repair its continuation would
re-offer on the capacity recheck (a `Restart` condemns under the scope's owner
first) instead of terminating, while the scope is still cursorless at its
entry epoch and fence: a local store failure says nothing about the provider,
and an enterprise user expects the folder back once the disk recovers, not
an empty folder until restart. Pinned by
`a_repair_spent_on_the_checkpoint_store_parks_instead_of_terminating`. After
the budget is spent (or short-circuited terminal) the engine
broadcasts `SyncEvent::Terminated(last_error)` for the affected
scope (per-scope re-establishment) or for the account
(`RestartAccount`). When the last failure is engine-internal and has no
account error, the synthetic error derives
`Engine(OperatorOverrideRequired)` and retains the affected cursor scope;
it does not request another automatic scope restart. A provider retry,
reconciliation, or other engine-action error is also replaced with this scoped
operator-attention error at per-scope exhaustion; an already terminal error or
an existing operator-attention error keeps its classification. The
account-wide `RestartAccount` exhaustion tail applies the same rule to its last
error: terminal and existing operator-attention errors stay intact, while retry,
reconciliation, and other engine-action errors become account-scope operator
attention because no automatic action remains. That attention names the step
that kept failing. A failed or timed-out `AccountFactory::open` exhausts as
`Discover` with `AccountOpenRetryBudgetExhausted`, so the operator can
investigate the account connection. After open, reattach returns its failed
step with its error. Failed topology discovery or membership reads exhaust as
`Discover` with `AccountDiscoveryRetryBudgetExhausted`, directing the operator
to the provider's folder and membership listings. A restart exhausted on a
checkpoint-store error reports `CheckpointStoreRetryBudgetExhausted` on the
account, with no provider operation. This directs the operator to local sync
storage. An attempt aborted by the old account's push teardown (a refused or unanswered delete of a live
handle) exhausts as `PushUnsubscribe` with
`OperatorOverrideReason::PushTeardownRetryBudgetExhausted`, one aborted by the
RECREATE ask (a fault or no answer; a held ask slot degrades instead) as `PushSubscribe` with
`PushRecreateRetryBudgetExhausted`, and every other failure as
`EstablishCursor` with `EstablishRetryBudgetExhausted`. Pinned by
`account_restart_exhaustion_names_failed_open`,
`account_restart_exhaustion_names_failed_topology_discovery`,
`account_restart_exhaustion_names_failed_membership_read`,
`account_restart_exhaustion_names_the_stalled_checkpoint_store` and
`a_restart_exhausted_on_an_old_push_teardown_refusal_names_the_teardown`. The
tail then pauses with
`PauseReason::RetryBudgetExhausted`. Before it publishes anything it takes the
reopen lock and rechecks the request (stamp, scope attribution, and for an
unstamped request the generation installed when the restart began), as the
wait-allowance give-up does: a request whose account another replacement took
over meanwhile is satisfied, not failed, so it neither terminates nor pauses
the replacement. A push fault on the final attempt's
recreate ask does not reach this tail: that attempt commits with push polled
(see the reopen asks under push subscriptions).
When the restart came from a deferred walk, the walked scope is cursorless and
no poll would raise anything for it after resume, so under the same lock and
before the pause (`retain_walked_scope`, also run by the wait-allowance
give-ups and by an operator-override pause a walk raised) it is parked as a
`Resume` bound to the walk's incarnation, unless something already owns it
(a parked obligation, a pending clear it then joins, a cursor, a deletion) or
its fence moved. `Resume`, not `Restart`: a failed restart is no evidence
against the walk's acknowledged progress. An enterprise user who resumes the
account expects the interrupted folder to fill in. Pinned by
`a_walk_restart_that_exhausts_its_budget_keeps_the_scope_for_resume`.
Account exhaustion then publishes
`AccountControl::Pause(PauseReason::RetryBudgetExhausted)` and
flips the boundary to `Pause` so workers park, unless detach has already
published `Stop`. Auto-pause and `resume_account` preserve `Stop` atomically,
including when a watcher has not yet consumed it; a checkpoint waiter must
still see teardown rather than wait indefinitely for an acknowledgement.
Consumers subscribe
to the per-account `AccountControl` broadcast via
`SyncEngine::account_control_stream` and flip back via
`SyncEngine::resume_account`. The account-wide shape is pinned
end-to-end by
`tests/supervisor_restart_budget.rs::three_failed_reopens_terminate_and_pause_the_account`,
which runs under paused time so the recorded per-attempt open instants
exercise the bounded reopen schedule under the shared jitter envelope.

`EngineDirective::OperatorOverrideRequired { reason }` auto-pauses
the account with `PauseReason::OperatorOverrideRequired` and emits
`WarningKind::Engine(EngineNotice::OperatorOverrideRequired(reason))`.
The notice carries the typed reason and the warning carries support-only
detail.

`crate::throttle::ThrottleBucket` is engine-wide (one per
`SyncEngine`, shared by every slot): deadlines keyed by
`ThrottleKey::{Owner, Folder, Account, Budget}`. `Budget` is the only key that
crosses accounts. `ThrottleScope::CurrentOperation` is a per-call hint and
never enters the bucket.

Each attachment receives a view of the shared deadlines fenced by its shutdown
token. Detach preserves deadlines already observed: an enterprise user who
reattaches after a 429 must still honor that server wait. After retirement, the
old view cannot add or extend `Account`, `Owner` or `Folder` deadlines, since
the account id can now belong to a successor attachment. This applies even to
a provider response completing late. Such a response still returns its local
pacing deadline to cleanup. `Budget` observations remain shared even when late:
an explicitly named provider limit describes server capacity independently of
the slot, and reattaching must not bypass it. Providers needing a late hold to
cross attachment boundaries must stamp that stable budget identity. The new
attachment has its own live recording fence and consults the existing shared
deadlines.

Retry ownership is split by wait length (`reference/net.md`, "Who owns a
retry"): `bifrost-net` sleeps only short server waits (5 s by default) and
returns every longer one at once with the server's uncapped hint, so every long
wait reaches the engine. A 429 retried entirely inside `bifrost-net` - a short
one - does not reach this bucket: the
engine records returned `AccountError` evidence, not individual HTTP responses.
Protocol error observers can record the response in net's shared hold registry;
requests using the matching `hold_gate` then encounter that hold before dispatch,
including net-internal retries. Another work item declaring the same engine
budget is not parked by the engine for an absorbed response. It encounters the
hold only if its transport uses that shared net gate; work on other transports
or gates gets no engine-wide protection from that response. A surfaced ordinary
server throttle can populate the engine bucket, while a net `LocalHold` remains
operation-only pacing to avoid recording net's deadline again. This boundary
keeps successful transport retries transparent to the user; it is not a promise
that every observed HTTP throttle pauses all work sharing an engine budget.

**Scope pacing.** A server hint that names no throttle key - a
`503 Retry-After`, a hinted plain 5xx, a throttle lifted to no key - records
nothing in this bucket. Because net now hands such waits up instead of sleeping
them, a failed scope drive records the hint on the scope itself
(`CursorRegistry::pace_scope_for_drive`, from `recovery::scope_retry_deadline`)
while it still holds the scope's drive lease, fenced by the drive's generation
so a late result cannot pace a re-established scope. Both producers check it
(`scope_retry_not_before`) inside the lease before admission and treat it as a
scope-local `Held`: the poll loop sleeps it out, the push reconciler defers the
scope and its timer and readiness scan include it, so a fresh push hint a second
later re-defers rather than driving before the server asked. Scope deletion
drops the pace; a topology replacement that retains the scope keeps it. A
retryable or reconcilable failure with no hint, or a zero or elapsed one, paces
the scope for `HINTLESS_RETRY_WAIT`, so neither producer re-drives it hot.

Keys reach the work they hold two ways. A key LIFTED from a
`ThrottleScope` (see below) is the account's own `Account` key or one of its
`Owner` or `Folder` keys. A key DECLARED by `Account::throttle_keys` for
the work about to be driven is looked up literally by
`recovery::throttle_wait`, so an account that has
never failed still sees the first deadline a sibling recorded under it.
Every wait site asks the account what its work consumes, through
`recovery::declared_keys`: the poll loop and the reconciler for the scope
(`ThrottleWork::Scope`), the backfill orchestrator and partition runner and
the deferred-inventory worker for the scope, the mutation campaign for its
unresolved targets plus a move's destination and supplied source
(`ThrottleWork::Objects`, `ThrottleWork::Membership`), and the read-back for
every id in `unresolved_readback_ids`. Recovery-driven establishment
(`run_establish` in `engine/establish.rs`, for scope recovery and replacement
accounts) honours account-wide holds and the current account's declarations
for `ThrottleWork::Scope`. Before every attempt, including the first, it
waits for both those holds and the previous failure's local deadline.
Failures record shareable Retry or Reconcile holds before rollback or close,
and throttled failures pace on their holds instead of the jittered backoff.
Hold waits do not consume attempts, but share a cumulative
`REPAIR_WAIT_BUDGET` allowance per scope repair or account restart; expiry
never authorizes a provider call and ends recovery with the distinct warning
`recovery wait budget exhausted`. The promise is bounded additional throttle
delay, not bounded transaction occupancy. A scope establishment that runs out
its allowance leaves a cursorless scope nothing polls, so it parks the repair
its continuation would re-offer (`DeferredScopeRepairs::park_hold`) until the
observed hold for the pinned account and scope ends, and at least the capacity
recheck: an enterprise user whose server throttled the client expects the
folder to fill in once the throttle lifts, not to stay empty until the next
restart. An unserved `Restart` already parked at that epoch is kept, with its
wake moved behind the hold, since a restart purges before it paces. Pinned by
`a_wait_allowance_spent_on_a_hold_parks_the_scope_until_it_ends` and
`a_hold_park_moves_a_pending_restart_behind_the_hold`. Restart retries keep the failed
scope's declared keys and local deadline and wait before opening another
replacement; replacement establishment asks the replacement account for its
declarations. Recovery repairs resolve an absolute hint once
(`record_repair_throttle`), keep a local monotonic deadline, and pass an
equivalent duration hint to the shared recorder. Recovery establishment
rechecks holds after the checkpoint writer responds, before driving the
provider. Restart rechecks after acquiring the reopen lock and releases both
lock and activity before waiting on a newly discovered hold. Every teardown
refusal records its holds immediately; the first refusal remains the returned
error, while local pacing keeps the longest deadline. Recovery also records
holds from replacement-subscription unwind failures, both account-close
failure paths, and best-effort membership refresh failures; cleanup keeps the
original result and the longest local deadline, and membership refresh stays
best-effort. The wait is the longest pending
deadline across the account-wide keys and the declared ones. `Owner`, `Folder` and
`Budget` keys are never part of the account-wide wait: they hold one
mailbox's work, and reach it only by declaration. IMAP declares its
`ThrottleKey::Folder` for a folder scope, a folder's objects and a folder
membership; Graph declares the Outlook mailbox `ThrottleKey::Budget` each
scope, object and destination folder is routed to, plus the primary
mailbox's budget for an EWS push registration (its id translation); Google
declares its Gmail project budget for the work routed to Gmail, `users.watch`
included; every other crate declares nothing and waits on account-wide holds
only. Push registration has two wait sites, both reading
`ThrottleWork::PushRegistration` and both refusing rather than waiting:
`subscribe_push`, on the installed account, and a reopen's RECREATE and RETRY
asks, on the replacement.

`engine/drive_start.rs::DriveStart` owns new wire admission. The slot exposes
it through `AccountSlot::drive_start`; worker contexts borrow the same services.
It registers activity only under `Run`, sleeps account holds before consulting
scope keys, and checks the current account's declaration before and after
scheduler admission. Every internal wake repeats registration and reloads the
account. Boundary changes cancel queued admission so a pause cannot wait on an
activity stranded in that queue. Refusal releases both permit and activity.
Scheduler overflow uses one second across new-drive callers: it is transient
engine pressure, so it consumes no provider retry budget and must not spin or
inherit a scope's adaptive poll cadence.

Poll and push claim the registry drive lease before asking this gate for
budget, then recheck the registry generation after admission and before the
wire. They therefore retain no scheduler permit while waiting for that lease.
The lease owner can wait for budget, account holds or scheduler overflow pacing;
the competing producer waits behind it. This is deliberate serialization of
interchangeable poll and push work, preserving permits for unrelated scopes
rather than prioritizing a second drive of the same cursor.
Backfill partitions, deferred inventory, mutation submissions and read-back,
orphan teardown and operator repair use the same gate. Their reactions to a
scope-local hold remain local: park the walk, requeue the scope, defer the hint
or schedule the cohort's next readiness.

Recovery uses the same admission implementation with two explicit differences.
`RepairPacing` owns its cumulative hold allowance, so the gate returns holds
instead of sleeping them. Recovery pins the account owned by its reopen
transaction, which may be a replacement not yet installed in `current`; it
must never substitute the live account for that replacement. The outer admitted
activity and reopen lock span delete-then-establish and provisional-row work,
including pacing, so a pause cannot report a half-finished recovery as idle.
Only per-attempt budget and inner activity are released for holds. Both scope
recovery and replacement open order the reopen lock before scheduler budget;
the opposite order can deadlock a restart against a scope repair waiting for
the same one-permit budget. Restart releases the lock and activity when a hold
lands in either wait, and charges the next hold wait to `RepairPacing`.
Establishment rechecks the original scope fence after writer and admission
waits, before provider establishment and inventory fusion.

The guarantee is drive-start granularity. Each site checks immediately
before driving, and checks again after every wait that precedes the drive
(a retry-advice sleep, a pause park, scheduler or lane admission, and - for
the poll loop and the reconciler - the drive lease, checked inside the
lease-protected closure before `changes_stream` is called), asking the
declaration of the very account snapshot the work then runs against (a reopen
during the waits can install an account that declares different keys), because a
deadline recorded during those waits existed before the drive started; on a
hold the permit is released rather than carried across the throttle wait. A
deadline recorded mid-drive is honoured at the next drive or attempt; pacing
inside one drive is the protocol's own retry hint.

A wait that holds one scope must not stall the others behind it, and three
callers walk scopes one after another. The push reconciler keeps scopes held
by a SCOPE-LOCAL key in a deferred set owned by its run loop, re-driven by a
timer once the earliest hold lifts; only the scope is kept (no cursor, lease,
permit or activity guard), parking and deletion are re-checked at dispatch,
and a hint that arrives during a drive is read after it and re-marks the
scope, so no invalidation is lost. A throttled hinted drive is deferred only
when a hold actually covers it, else it is skipped as before and its poll loop
catches up. The backfill orchestrator defers a scope-locally held scope on the
scan (`BackfillScan::defer_until`, kept apart from the failure ramp) and walks
the next one. The deferred-inventory worker requeues a held scope behind the
others and sleeps only once every queued scope is held. An ACCOUNT-WIDE hold
blocks every scope equally and is slept out inline at all three - BEFORE the
scope-local decision, so a short account hold overlapping a long mailbox hold
cannot leave the held scope in an inline wait with the others behind it.
Scope-local holds between backfill partitions park the walk (see Backfill);
account-wide holds still sleep inline. A mutation campaign schedules throttle
cohorts independently. A held mailbox cohort does not delay a free cohort's
ready submission, retry, or read-back. Each action honours the account-wide
holds and its current declared keys, with a second check after admission. No
admission permit or activity guard spans a hold wait, and waits never consume
mutation attempts. Account-wide holds still cover every cohort.

Both sides are wired. Recording: the reopen listener, the poll loop's
and push reconciler's per-drive Retry and Reconcile arms, the sink's
synchronous `WatchEvent::Terminated` handler,
and the mutation campaigns (per-item outcomes and stream-level
terminations) and their read-back (every per-item hydration failure the
guard absorbs as uncertain, through the crate-internal
run_object_readback path, plus a returned stream-level termination) funnel through
`recovery::dispatch_stream_failure` (classified failures) or
`recovery::observe_failure_throttles` (observation only), which record every
primary, sibling and cleanup leg via `ThrottleBucket::observe`, and the local sleep those arms
observe comes from `recovery::retry_delay` /
`recovery::reconcile_delay`, which wait the carried `RetryHint` when it is
longer than the caller's floor (one second here) and the floor otherwise: a
zero or elapsed hint never shortens it, since net does not sleep after its
terminal attempt and an enterprise user expects a failing folder paced, not
hammered. A failed drive also paces its own scope for at least that floor
(`recovery::scope_retry_deadline`, recorded under the drive lease), so the
other producer cannot re-drive it hot on the next push while the poll loop
sleeps; the pace is scope-local, never a shared throttle. An error that stamps throttle budgets
(`AccountError::throttle_budgets`) is recorded on exactly those
`ThrottleKey::Budget` keys and nothing is lifted from its `ThrottleScope`:
recording the account key as well would pause every sibling mailbox the
budget exists to keep running. A stamped budget with no hint is held for the
same one-second fallback the observer sleeps, so a sibling declaring it is
paced alike. An unstamped hintless error records nothing, except on a
lifted narrow key, which receives the same fallback: IMAP's folder-scoped
`[LIMIT]` carries no hint, so it records `ThrottleKey::Folder` with the original
FolderId. `ErrorScope::Mailbox` uses the explicit FolderId conversion and
`ErrorScope::Owner` records a PrincipalId owner key. `AccountError::throttle_holds`
owns this projection, and both recorder paths consume it. Principal and container key
spaces remain distinct even for equal strings; `FolderType` errors preserve
their FolderId just like `Folder` errors.
A mailbox throttle carrying no mailbox identity at all remains local to the
current operation: degrading it to the account key would widen a per-mailbox 429
into an account-wide stall. There is no tenant- or provider-wide scope: a
provider whose throttle genuinely spans accounts stamps and declares a
budget, which needs no identity on the error. Reading happens at
every wait site listed above, re-checked after waking since a longer
deadline can land mid-sleep; cold-start hydration (the backfill runner and
the deferred-inventory worker) is the heaviest request lane the engine
drives, so it consults the same keys at the same boundary as its pause
checks rather than barrelling through a Retry-After that paused the
polls. An account's own `Account` deadline is deliberately retained until expiry: it describes the
stable account identity, not the connection incarnation, and prevents detach
plus immediate reattach from bypassing a provider wait. Expired waits are
pruned opportunistically, so retained entries are time-bounded.

Bucket deadlines are `tokio::time::Instant`, not `SystemTime`. Every wait
site parks the returned duration as a `tokio::time::sleep`, so a deadline
read on the wall clock is retired by a timer on a different clock; the two
agree only where tokio's clock IS the system clock. Under paused time they do
not, and the re-check loop then re-derives the full wait after every sleep and
spins without progress - which is why the deferral had no hermetic test until
the bucket moved. `tokio::time::Instant::now()` falls back to the system clock
when no tokio clock is in force, so production behaviour is unchanged. Nothing
persists a throttle deadline (the bucket is one in-memory `Arc<ThrottleBucket>` per
engine, never serialized), so a monotonic instant never has to survive a
process. The wall-clock-to-monotonic conversion happens at exactly one
boundary, `ThrottleBucket::observe`: it samples `SystemTime::now()` and
`Instant::now()` once and resolves every hold through `RetryHint::deadline`.
A relative server hint arrives already anchored at its response's receipt
(`Until`, a tokio instant) and keeps that deadline, so an error the engine
observes late waits only what is left of the server's ask; an absolute HTTP
date (`At`) is converted against the wall sample, and a caller-relative
`After` (the hintless fallback) anchors at the monotonic sample.
`account_throttle_wait` takes no `now` for the same reason: there is one
correct clock for a wait site, and a caller-supplied instant is how the wrong
one got read. Deadlines and the timers that retire them must use the same
clock domain.

`tests/throttle_defers_changes.rs` pins the engine-level fact the unit
tests cannot reach: that a recorded deadline actually defers `changes_stream`
(a scope that never failed - so it holds no retry advice and takes no local
`retry_delay` sleep - stops polling on its fixed cadence and resumes when the
`Retry-After` elapses). It asserts a poll COUNT flat
across a window many cadences wide and then RESUMING, not a total elapsed
time another timer could satisfy. `tests/throttle_budget_isolation.rs` pins
the declared-key half the same way: a stamped budget holds the scopes that
declare it, on this account and on a second attached account that never
failed (first-deadline reach), while a sibling scope on
another budget keeps polling (recording precedence). In
`tests/readback_guard.rs`, `a_campaign_waits_for_a_budget_its_targets_declare`
pins the campaign side across two accounts.

Cursor envelope schema mismatches at `get_change_cursor` are
translated through `crate::recovery::cursor_decode_failure` into an
`AccountError` whose derived recovery is
`Engine(SchemaIncompatible)`; the reopen listener then clears every
in-memory cursor and every durable checkpoint row of the account, including
untracked scopes and completion markers, and re-establishes each scope under
the same backoff/budget contract above. Per-scope failures
escalate per-scope (account continues for sibling scopes);
`RestartAccount` failure escalates per-account (every scope pauses).

`Warning` is a re-export of `bifrost_types::Warning` and is
outside the error model (advisory only, never aborts streams).

## Output and writer ownership

`delivery` owns the consumer output port independently of polling. Backfill,
repair, live changes and push publish through the same gate. Its receiver
numbering, admission, publication stamps and departure sweeps share one
lock and one publication ledger. `multiplexer::lifecycle::LifecycleWorker`
owns lifecycle observation; the multiplexer holds its abort-on-drop guard so
extracting the worker does not let a blocked reopen send survive teardown.
Membership projection lives in `cursor::membership`, beside the remembered
creation model and deletion reach it reads.

`engine::writer` owns the serial durable-state protocol and its typed
`WriterHandle`. `Writer` loads the authoritative ledger and dispatches to one
method per operation. `ProvisionalRows` owns reattach row marks;
`RepairPairing` owns resolutions parked for their batch's acknowledgement. Acknowledgement,
reset and operator handlers preserve their existing store and publication
ordering. Unavailable-ledger replies live with `WriterRequest`, including the
retention of offered debt and the cursor-only reads that can still proceed.
Inventory and repair lanes ask the handle for operations rather than building
request variants and reply channels. Handle replies preserve channel loss
separately from a store refusal where inventory uses those answers differently.
Worker drain deadlines and writer-last ordering live in `engine::teardown`.

## Spans and metrics

`crate::telemetry` owns both. Each attachment gets a root `info` span
`bifrost.sync.account` (target the same) with `account_id` and `attachment` (a
process-wide counter, so a detach and re-attach of one id are two
attachments), made with no parent: never a child of the consumer's attach
call. Opening, establishment and the failed-attach cleanup owner run under it;
it is stored on the slot (`AccountSlot::span`) and survives in-place reopen.
Every worker spawned at attach runs under a `bifrost.sync.worker` child naming
its `role`. Per-scope poll tasks run under `bifrost.sync.changes` (field
`scope`) and backfill partitions under `bifrost.sync.backfill` (`scope`).
Detach teardown, push deletes and explicit `SyncEngine::reattach` take the span
from the slot they act on, never by looking the id up, so a successor
attachment's span is never borrowed; reattach's detached retirements inherit
it. Provider and `bifrost-net` work polled under these spans nests in them,
which is how a `bifrost.net.request` event names its account. No provider
generation is recorded on any span: a late result of an old handle cannot be
attributed to the wrong incarnation.

Direct passthrough provider work runs in an info span named
`bifrost.sync.call` (target the same), with `account_id`, the serving slot's
numeric `attachment`, and the public method name as `operation`. The
consumer's current span is its parent. A `follows_from` link points to the
serving attachment's account span, so support can correlate user calls with
background work on the same attachment. The engine enters the span when
constructing the provider future or stream and on every poll. Returned streams
and hosted-attachment futures hold only a weak slot reference for recovery.
For `subscribe_push`, the same call span covers the consumer's wait and
reports the wait outcome. The provider ask runs in its own
`bifrost.sync.push.operation` span under the attachment, linked to the call.
A compensating delete of an unadopted handle has its own operation span under
the attachment, linked to the ask for a late answer or to the call for a
handle returned while the registry was sealing. This lets support see a
consumer timeout, the later provider result, and the engine's delete separately.

Tracing spans carry local attribution. W3C header propagation comes from an
explicit `TraceContext` scope. The engine captures the initiating context
for unsubscribe deletes, both detach tasks, failed-attach close, consumer
reattach retirements and push registration. Provider legs still owned by the
operation, including a deferred factory forget on removal, keep that context.
An unadopted late answer carries the ask's saved context into its compensating
delete, whichever side relinquishes the answer. Worker joins do not transfer
context into the workers. Coalesced push reconciliation stays under the
attachment without consumer header propagation. Bulk campaign provider work
is polled inline at the engine boundary.

Public Scheduler `WorkItem` submit and pull carry no ambient trace context.
The consumer owns the thunk and decides how to scope any future it starts.

The fields are local diagnostics. Span ancestry carries `account_id` and
`scope` onto every descendant event, net's included; an exporter that must
honour the diagnostics consent tiers (`reference/error-model.md`) redacts them
at its export boundary.

The optional `metrics` feature enables engine counters and
`bifrost-net-core/metrics` for token-refresh counters. Enable
`bifrost-net/metrics` separately for HTTP request metrics. Engine counters
use the `metrics` facade with bounded labels that carry no account IDs:

| Name | Labels | Counted |
|---|---|---|
| `bifrost_sync_push_intake_total` | outcome (accepted, refused, not_attached, superseded) | per `InvalidationSink::push` and `push_attributed` |
| `bifrost_sync_push_dropped_total` | - | per coarsening into full intent |
| `bifrost_sync_stream_failures_total` | recovery (the error's recovery class) | once per failed stream, at `dispatch_stream_failure` |
| `bifrost_sync_reopens_total` | outcome (installed, not_installed) | per account restart request run |
| `bifrost_sync_mutation_outcomes_total` | outcome (one per `TargetOutcome`) | per target, when a campaign finalizes |
| `bifrost_sync_publications_total` | kind, token (present, absent) | once per logical send reaching at least one numbered receiver |
| `bifrost_sync_checkpoint_decisions_total` | outcome | once per checkpoint acknowledgement decided by the writer |
| `bifrost_sync_backfill_pages_acknowledged_total` | - | backfill data pages newly vouched for by a fresh backfill commit |

Publication kinds are `batch`, `progress`, `warning`, `terminated`, `done`,
`caught_up`, `backfill_complete`, `rebaseline_begin`, `rebaseline_end`,
`rebaseline_page`, `topology`, and `other` for future event variants. A
synthetic lead shares the principal event's count. A backfill completion
marker counts as a publication in its own kind. A topology snapshot sent at
subscribe is its own send, and a destructive topology marker carries a token.

Checkpoint decisions are `committed`, `already_persisted`, `rejected`,
`store_failure`, and `withheld_open_debt`, `withheld_walk_not_whole`,
`withheld_unvouchable` or `withheld_delivery_gap_pending`. These count
checkpoint positions. Repair acknowledgements, topology verdicts and rebaseline
settlement after the checkpoint decision are separate writer operations.

Acknowledged backfill pages are counted from a delivery rank, ruled
2026-12-07. A backfill publication minted while a numbered receiver is live
carries `PublicationReceipt::page_rank`: the attachment-wide count of backfill
data pages that reached numbered fan-out, through this one (a completion marker
carries the count and adds none). The counter advances in the numbered enqueue,
under the delivery lock, before observers or telemetry see the event, so two
data pages a receiver can hold never share a rank; a page minted for an
observer-only send is unranked. The writer freezes `rank - frontier` before the
store write and adds it, raising the frontier, only on a fresh `committed`
decision, even if the lane was retired before the reply. Because an
acknowledgement certifies every data publication before it in numbered-stream
order, that commit vouches for every ranked page through its rank, whatever
walk, scope or partition published it, and an older saved receipt committing
later adds nothing. The state is one counter and one frontier per attachment,
with no reset or discard handling: a fence limits which rows may be written,
not what a certificate covered. Rejected alternatives: a per-walk ordinal with
a per-walk watermark (a late older-walk commit needs its walk's basis, and
keeping every walk is unbounded), persisting the basis in checkpoint metadata
(a store contract for a metric), per-partition counting (misses the
cross-partition prefix and the completion marker), and subtracting the loss
ledger (it counts disturbances, not pages). The rank rides the ack token codec
(version 9). A rankless token forwarded through `ChangeDelivery::publish_backfill`
adds nothing when committed.

## File map

Recovery has two ownership layers. `recovery/plan.rs` projects provider advice
and records stream-failure effects; `engine/recovery/` applies the resulting
engine directives. `engine/supervisor.rs` owns the serial listener and its
queue. The queue item is the crate-private `SupervisorRequest`: a public
worker's `ReopenRequest` (`Recovery` with its `Stamp`, `ScopeCreated`,
`ScopeDeleted`), or one of the engine's parked obligations
(`EstablishIfAbsent` at a recorded lifecycle epoch, a `ParkedRepair` wake
naming the revision it claims, a `SchemaReset` wake that claims the parked
schema obligation, a deferred walk's `SupersededWalk` handoff),
which no public worker raises and whose epochs and reset counts mean nothing
outside the engine. All of them share one channel so the listener drives them
in a single FIFO. Public workers (multiplexer, push reconciler, push sink
target) hold a `ReopenSender`: built from a plain `mpsc::Sender<ReopenRequest>`
by a consumer assembling a worker outside the engine, or wrapping the engine
queue inside an attached account, where it reserves capacity before wrapping
so `Full` and `Closed` hand the original request back. The multiplexer and
push lanes only produce these requests. Shared engine-authored
account errors live in `engine_errors.rs`, including the control wait error;
throttle deadlines and declarations live in `throttle.rs`.

Replacement open and cutover live in `engine/reattach/transaction.rs`. Its guard
owns provisional writer compensation, replacement subscriptions and outstanding
close obligations in `engine/reattach/guard.rs`. `engine/establish.rs` is shared
by attach, scoped recovery and replacement establishment. These module boundaries
preserve the existing request order, reopen-lock spans, captured fences and
construction-time cleanup ownership.

```
crates/sync/src/
  lib.rs                  // public re-exports; AccountId/Priority/etc.
                          // from bifrost-types
  engine/
    mod.rs                // SyncEngine, SyncEngineBuilder, Drop;
                          // detach / reattach / shutdown;
                          // ack, ack, debt,
                          // repair_debt, waive/block_obligation,
                          // release_barrier;
                          // account_changes_stream,
                          // account_control_stream, invalidation_sink,
                          // subscribe/unsubscribe_push,
                          // open_skipped_scopes (open-time skip lane),
                          // account_capabilities. Every path that
                          // resolved through `crate::engine` before the
                          // split still resolves here.
    drive_start.rs        // new wire admission, holds and scheduler refusal pacing
    context.rs            // AccountSlot, WorkerTask, WorkerRole, SlotRegistrations;
                          // SlotContext = Arc<AccountSlot>, shared by workers;
                          // recovery() borrows the slot and writer;
                          // backfill_bound() builds a capacity handle
    backfill_bound.rs     // BackfillBound + BackfillAdmission + WaitFailed.
                          // The backfill bound itself lives on the
                          // publication records in PendingCoverage, so
                          // this module keeps no ledger: it is the wait
                          // (`wait_for_capacity`, and the variant that
                          // gives up scheduler admission while parked)
                          // plus by-value partition admission owners
    attach.rs             // attach / attach_inner / attach_opened,
                          // discover_scopes(_from), establish_one,
                          // persist_cursor, link_discovered_memberships,
                          // wait_for_real_subscriber,
                          // run_deferred_inventory_establishment
    backfill.rs           // run_backfill_orchestrator + BackfillWiring;
                          // async loop, admission and engine wiring
    parking_tests.rs      // orchestrator throttle parking and SlotContext tests
    writer/
      mod.rs              // Writer state owner, initial ledger load and serial dispatch
      protocol.rs         // private WriterRequest / AckRequest / OperatorDecision;
                          // request-owned replies when the ledger is unavailable
      handle.rs           // typed WriterHandle; standalone spawn and lane operations
      acknowledge.rs      // acknowledgement persistence and completion judgement
      adopt.rs            // attach-time adoption of a consumer's saved change receipts
      provisional.rs      // ProvisionalRows: reattach attempt ownership and live reads
      repair.rs           // RepairPairing: recovered proofs paired with consumer acks
      ledger_ops.rs       // debt, barriers, operator policy and ledger-only writes
      reset.rs            // scope/account reset and backfill progress discard
      tests.rs            // existing writer contract tests
    teardown.rs           // take_ack_writer / await_worker_until / await_ack_writer_until
                          // (detach's writer-last ordering)
    supervisor.rs         // ReopenRequest, ReopenSender, the private queue item + the serial account listener;
                          // lifecycle and parked-repair request dispatch
    recovery/
      mod.rs              // RecoveryContext, RecoveryFollowUp, recovery notices
      dispatch.rs         // plan projection and engine-directive arms
      parked.rs           // DeferredScopeRepairs, DeferredSchemaReset, ResetCount
      pacing.rs           // RepairPacing, retry and cumulative wait budgets
      schema.rs           // account schema reset and owed establishment
      scoped.rs           // scope restart, establish-if-absent and disable
    reattach/
      mod.rs              // staged replacement module boundary
      transaction.rs      // replacement open, cutover and account restart
      guard.rs            // ReattachGuard, ReattachAttempt, provisional rows
                          // and cancellation cleanup obligations
    establish.rs          // common stored/fresh cursor decision and run_establish
    bulk.rs               // bulk entry points + async run_bulk_pipeline driver;
                          // provider streams, admission, cancellation and
                          // directive delivery after resources are released
    passthrough.rs        // live_account + the read-only hydration and
                          // PIM forwarders (get_stream,
                          // message_hydrate, open_blob, contacts_*,
                          // filters_*, identities_*, ...);
                          // announce_page_loss
    tests.rs              // the module's unit tests
  control.rs              // SyncControl + record_checkpoint hook
  error.rs                // engine Error wrapping AccountError + Warning
  inventory_walk.rs       // shared barrier judgement, resume and warning state
  types.rs                // EngineConfig, MultiplexerConfig,
                          // BackfillConfig, MutationConfig, PushConfig,
                          // SchedulerConfig, Incarnation, AccountGeneration
  recovery/
    mod.rs                // shared recovery dispatch entry points
    plan.rs               // plan_recovery + RecoveryPlan, failure effects,
                          // retry/reconcile delay and shared timing constants
    plan_tests.rs         // existing plan and dispatch contract tests
  throttle.rs             // ThrottleBucket, monotonic deadlines and declarations
  throttle_tests.rs       // existing bucket and declaration tests
  engine_errors.rs        // every shared engine-authored AccountError constructor;
                          // stored/fresh envelope classification, control wait end
  engine_errors_tests.rs  // existing error and envelope classification tests
  delivery/
    mod.rs                // ChangeDelivery, ChangesReceiver, PagePublisher,
                          // EventScope and MultiplexerEvent; atomic send/stamp,
                          // subscribe/number and departure/sweep under one mutex
    tests.rs              // receiver membership, lag and backfill delivery contracts
  multiplexer/
    mod.rs                // Multiplexer::run, per-scope polling and scope tokens
    lifecycle.rs          // LifecycleWorker, reconnect policy and ordered transitions
    lifecycle_tests.rs    // lifecycle and topology projection contract tests
    tests.rs              // polling, cadence and token ownership contract tests
    changes.rs            // drive_changes_stream_admitted + ChangesEvent (crate-private)
    drive_tests.rs        // live drive poll-arm and checkpoint contract tests
    fusion.rs             // InventoryFusion::run_admitted (crate-private)
    poll.rs               // adaptive cadence helper
  backfill/
    mod.rs                // account-keyed read-only BackfillRegistry projection
    runner.rs             // BackfillRunner::run_partition,
                          // LiveSupersedes (ring-evicting, default
                          // cap LIVE_SUPERSEDES_DEFAULT_CAP)
    partitioner.rs        // time_windows / uid_windows / page_windows,
                          // durable partition key helpers
    checkpoint.rs         // BackfillCheckpointWriter wrapper
    plan.rs               // partitioning -> BackfillPlan -> ScopeResume;
                          // durable completion and open-page resume decisions
    marker.rs             // completion marker construction and guarded publication
    scan.rs               // BackfillScan: incarnation scheduling, retained walks,
                          // retry ramp and BackfillRegistry projection
    scope_walk.rs         // ScopeWalkDriver: partition sequencing;
                          // a barrier stops the whole scope walk
  push/
    mod.rs                // InvalidationSinkInner, synchronous controls
    ingress.rs            // Bounded pending invalidation intent
    supervisor.rs         // Session supervision, pacing, generation drain
    health.rs             // Retained per-lane coverage state
    reconciler.rs         // Retained work set -> changes_stream
    subscription.rs       // SubscriptionRegistry (per-attachment vector)
    teardown.rs           // Shared push deletion, throttle observation and settlement
  mutation/
    mod.rs                // MutationReport,
                          // fanout::partition_by_account
    campaign.rs           // Campaign state and synchronous transitions; round accounting
    idempotency.rs        // IdempotencyKey vending
    readback.rs           // per-object read-back report, flags judged
                          // through Account::flag_target
  cursor/
    mod.rs                // CursorRegistry + membership index
    chain.rs              // ChainPosition: live row ancestry for attach-time adoption
    membership.rs         // membership projection through remembered cursor models
    coverage.rs           // PendingCoverage: the publication ledger -
                          // claims, boundary registrations, supersession,
                          // fences, watermarks - and, on those same
                          // boundary entries, the backfill lane's
                          // capacity (`backfill_in_flight`,
                          // `await_backfill_capacity`,
                          // `receiver_departed`)
    delivery_gap.rs       // live exposure and delivery gaps (DeliveryGap demands)
    envelope.rs           // types-owned cursor codec + engine error translation
    ledger.rs             // DebtLedger: entries, barriers, retained proofs,
                          // compacted discharge audit, folded parent links
    ledger_envelope.rs    // encode_ledger / decode_ledger + error digest
    store.rs              // CheckpointStore trait +
                          // InMemoryCheckpointStore
  store_conformance.rs    // exported CheckpointStore conformance suite:
                          // StoreHarness, CHECKS, run / run_check, Report
  scheduler/
    mod.rs                // four-lane Scheduler + admission dispatcher
    lanes.rs              // public LaneQueue + LaneShedPolicy
                          // (DropOldest default / DropNewest)
    priority.rs           // shared bounded PriorityLanes + starvation rule
    backoff.rs            // Consecutive-failure pacing, carried across replacement
    budget.rs             // BudgetGate (account-pool lifecycle and cancellation)
  cancel/
    mod.rs boundary.rs    // safe-boundary mechanism

crates/sync/tests/
  cross_crate_conformance.rs  // cross-crate trait/contract checks
  store_conformance.rs        // the suite against in-memory, hooked and broken stores
  envelope_roundtrip.rs       // cursor envelope encode/decode tests
  ledger_envelope_roundtrip.rs // durable DebtLedger encode/decode tests
  partition_planner.rs        // backfill partitioner unit tests
  readback_guard.rs           // mutation readback reconciliation
  scheduler_priority.rs       // lane ordering, starvation guard, pull shape
  scheduler_admission.rs      // admission queueing, preemption, cross-account
                              // liveness, single-permit engine end-to-end
  backfill_lane_flow_control.rs // the bounded backfill lane end to end: stall
                              // at the bound, live lane unaffected on a
                              // one-sync-permit budget, no loss or duplication
                              // through an undersized ring, a completed walk
                              // not stranding admission, and the teardown
                              // cases (detach while parked, receiver replaced
                              // while parked)
```

### Published backfill flow-control surface

`engine::backfill_bound` is public because the public
`BackfillRunner::run_partition` accepts an optional `BackfillBound`. The module
also exposes `BackfillAdmission`, `WaitFailed` and `DEFAULT_BACKFILL_CAPACITY`.
These names describe producer flow control separately from scheduler priority
lanes and protocol push lanes. `BackfillBound::wake` has
no in-engine caller - teardown pulses the slot's
`PendingCoverage::wake_capacity` directly, having the coverage and no gate - and
is kept as published surface rather than removed, the same standing as
`SyncControl::record_checkpoint`. `ChangeDelivery` is public from `delivery`
(`with_ring_capacity`, `with_capacities`, `reserve`, `observe`, `publish_backfill`,
`subscribe`, `min_live`).
`PendingCoverage` is the sole name for the publication ledger; the `Publications`
alias is removed. Its guarded state separates `Claims` (pending claims,
carry-forward and persisted/folded watermarks), `RingCharge` (boundary entries
and numbered readers) and `Fences`, plus `PublicationMint` for identities and
reset bounds. Transitions spanning them still use one primary mutex.
`LossLedger` groups the loss-watermark, discard-request and teardown state
behind their own locks, which writers take only after the primary ledger lock;
delivery locks come before both. Publication ids still mint under the primary
guard, atomically with registration or fencing.

The ledger is deliberately not wrapped in a facade of named transitions
(register page, register marker, acknowledge, retire, invalidate scope,
receiver read, receiver departed). Each such name maps onto one existing
method, except acknowledgement, whose claim, durable write and settlement are
phases the writer already orchestrates around an await; a facade of renames
would add a hop without consolidating any rule. The one transition that was
split across calls, departure plus the undeliverable sweep, is a single method
judged against the ledger's own live set. Walk-generation issuance stays here
too (see "Counter ownership").

Delivery stamping, receipt recording, receiver membership, teardown, departure
sweeping, loss recording and discard drains are crate-private, as are the
writer's stream-specific claim and settlement operations. Consumers reach them
through `ChangeDelivery`, `PagePublisher` and `WriterHandle::ack`. Ledger
inspection, capacity waits, walk-generation issuance and the deliberately
published standalone `claim`, `supersede` and `retire` operations remain.
Those standalone operations do not replace the writer's durable acknowledgement
path. `PublicationReceipt::walk_watermark` remains crate-private; consumers
retain the opaque token through its codec rather than constructing receipts.
`BackfillConfig::lane_capacity` bounds unread pages; the private writer protocol
carries `DiscardBackfillProgress`.
`engine::writer::WriterHandle` is the public opaque endpoint passed to
`PagePublisher` and `run_repair_pass`. Standalone producers can start the same
single writer with `WriterHandle::spawn`; engine attachments own its worker
and hand typed endpoints to their lanes. The writer's first successful
ledger load raises the shared generation allocator above restored debt.
Standalone producers should await a successful `get_ledger` before issuing
walk generations against a restored store. Standalone consumers acknowledge
through `WriterHandle::ack`, inspect authoritative debt through `get_ledger`,
and preserve debt on their own backfill writes through the helper
`WriterHandle::backfill_checkpoint_writer` returns (the same permit-bound
`BackfillCheckpointWriter` the engine hands out).
The raw request protocol is
crate-private, including acknowledgement and operator messages.

## Caller versions on PIM mutations

Contact and event update patches forward optional `expected_version` intact to
the account. `MutationConcurrency::ExpectedVersion` identifies the individual
update and conditional delete doors that enforce it.
`contact_delete_if_version` and `event_delete_if_version` forward the optional
caller version unchanged, as does `event_rsvp_if_version`. `SyncEngine`
forwards every calendar `Account` primitive (`calendars_list`,
`events_in_range`, `event_get`, `event_create`, `event_update`, `event_rsvp`,
`event_search`, `event_delete` and the two version doors), as it does for contacts, so the
engine is the consumer's single door for calendar too. Each resolves the
current account handle and forwards directly; the two paged reads announce
page-lane loss like `contacts_list`. The account defaults of the version doors
refuse a supplied version before I/O and delegate an absent version to the
ordinary door.
Bulk mail mutations carry caller versions only through the campaigns below.

## Caller-version mutation campaigns

`bulk_set_flags_if_version`, `bulk_move_if_version`,
`bulk_move_from_if_version` and `bulk_destroy_if_version` accept
`Vec<MailMutationTarget>` with the same operation arguments, vendor and
protocol as the ordinary campaigns. Caller versions stay frozen across
cohorts, reopen/routing changes and retries. Conflicting versions for duplicate
target IDs are refused before submission. A cohort without any versions uses
the existing bulk path; a guarded cohort forwards each target's version to the
Account versioned door.

An explicit per-target `ConcurrencyConflict` for a caller-guarded target is
counted as failed, retained in `MutationReport::error`, and never replayed or
converted to read-back success. Observing the requested state does not prove
that the rejected caller precondition held. Other targets remain independent;
a recorded caller conflict does not abort their admission. Ordinary campaigns
retain their existing conflict/read-back policy.

Read-back also cannot prove an uncertain guarded write passed its precondition.
Guarded targets that exhaust safe retries or require read-back remain pending
instead of being promoted to observed success; unversioned targets retain the
ordinary read-back path.

Caller-guarded targets are never reasserted. An explicit conflict in this
contract means refusal of the caller's expected version; provider-observed
conflicts on unversioned targets may refresh through read-back and reassert.

## Partial-write observations in campaigns

ObserveOnly reconcile guidance protects read-back from reassertion, even when
the requested state is unsatisfied. Campaigns retain every item error carrying
a partial-commit record in `MutationReport::partial_commit_observations`,
with its target id; stream terminations carry no target. These are append-only
observations, not unique effects. Requested-state satisfaction never discharges
residual side effects, and a later plain failure never removes earlier records.
Per-leg throttle observation records primary, sibling and cleanup holds under
each source's scope and budgets even when the operation recovery is terminal.
The primary Failed-item hold can be recorded by classification and again by
the batch observer; deadlines take the maximum, so this is harmless.
Direct PIM writes forward the error: recovery() describes the operation,
leg_recovery() the failing leg, and partial_commit() the historical effects.

## Authoritative reads and retained control state

While an account is attached, `SyncEngine::debt` and `repair_debt` read the
account writer's authoritative ledger through `WriterRequest::GetLedger`.
This includes obligations retained after a failed store write: an enterprise
mail user inspecting incomplete synchronization must see that debt immediately.
Detached debt inspection reads the durable store snapshot. Backfill resume reads
use `GetBackfill` on the same writer queue as resets and progress discards.
A ledger load failure refuses ledger reads rather than inventing empty debt.
These snapshots order with earlier writer requests; they do not reserve state
against subsequent requests.

`SyncControl::engine_state()` returns a retained watch of
`control::EngineState::{Running, Paused(PauseReason), Stopping}`. A subscriber
joining after a pause can learn why synchronization stopped. Consumer pauses
use `ConsumerRequested`; automatic pauses retain their recovery reason.
`Control::resume` and `SyncEngine::resume_account` share one transition and emit
one `AccountControl::Resume` when the boundary changes. Repeated resume is a
no-op. Pause, resume and detach's stop serialize their retained state and
broadcast updates; stop is terminal and produces no false resume notification.
Checkpoint requests remain transient boundary requests, not run-state changes.

Each priority or bandwidth watch borrow stays held through its setter,
preventing a concurrent update from being overwritten by a stale snapshot.
The applier updates the optional slot bandwidth budget under the same cap
borrow and then samples the installed handle for provider forwarding.
Pre-open budget application uses the same cap borrow and attachment authority.
Detach revokes that authority before another attach of the id can proceed.
The two controls are independent.

Directive scope and campaign deduplication use `EngineDirective::target_scope`
and `identity` from bifrost-types. Distinct directive kinds on the same scope
remain distinct actions. Strategy details and operator reasons do not split
one kind into multiple campaign actions.

## Writer availability and receiver membership

A writer request that cannot be sent, or whose reply channel closes, returns
`Error::ShuttingDown` from checkpoint/publication acknowledgement, operator
choices, repair application, the attached backfill checkpoint helper and
`WriterHandle` operations. Store errors remain the inner reply and retain their
original classification. The account lookup can still return
`AccountNotAttached` before a request is sent. Channel loss after lookup is
attachment shutdown, rather than an opaque persistence failure.

Barrier eligibility fails closed when the writer disappears: a backfill walk
cannot cross debt whose policy it could not read. Barrier recording may still
quietly tolerate a departed writer, since there is no remaining persistence
owner; waived-barrier crossing refuses permission and discarded-progress
requests remain outstanding. Terminal inventory debt store refusals are logged;
writer departure during that diagnostic wait is ordinary teardown.

`PendingCoverage` owns the single live numbered-receiver set. `ChangeDelivery`
queries it for subscriber admission and departure sweeps. The delivery lock
keeps the numbered queue handles in step with that membership. `subscribe`
takes a control and derives its ledger. The first numbered subscription binds
the ledger if no producer has bound it yet, and later subscriptions must
use the same Arc. The ledger supplies the departure wake for every control
waiting on it. Unnumbered observers remain available through `observe`. The
delivery lock orders subscribe, send/stamp and departure while the gate
lives, with delivery-to-coverage lock order. The ledger retains the gate's
weak identity after the gate departs, so no second gate can reuse its receiver
numbers.


## Resume ownership and explicit internal phases

A dropped reattach can release the reopen lock while its rollback send waits
for writer queue capacity. A scoped recovery can then read the row before the
old abort arrives. Such a row was minted by a replacement that never became
live, and no acknowledgement confirmed it, because any durable change
acknowledgement would already have promoted it. Resuming the live scope from it
could skip an inventory baseline the consumer never durably received. So an
ordinary `GetChangeCursor` read (only the live incarnation's scope recovery
issues one) is answered as absent while the row is still provisional, and the
live scope establishes fresh. Its successful `PersistEstablished` releases the
provisional mark, so the late abort cannot delete the live row. If no persist
lands first, the abort deletes the unconfirmed row as intended. A reattach read
(`claim_for`) still transfers ownership to its own attempt when the row's
lifecycle epoch is the claim's. Failed reads and
absent rows change no ownership. The cost is one re-inventory in that window,
which an enterprise user prefers to silently missing mail.

Coverage membership mutation is crate-private. A coverage ledger also binds
permanently to one delivery gate's weak identity on its first numbered
subscription. Sharing it with a second gate is rejected before subscription,
since independently issued receiver numbers cannot describe one live set.
The weak identity keeps no sender alive; delivery-to-coverage lock order remains.

Mutation cohorts use `CohortPhase` for unsubmitted, submitted, readback and
completed work. Completion retains whether submission happened, because final
outcome construction distinguishes known-unsent targets from uncertain writes.
Retry and reconciliation deadlines remain independent scheduling data.
Recovery wait allowance exhaustion returns `Error::WaitBudgetExhausted` through
the result instead of a pacing side flag. The pacing `observed` flag remains
independent evidence about recording the returned failure, separate from cleanup
holds and the cumulative wait allowance.

## Event scope and mutation answer validation

`MultiplexerEvent::scope` and `MultiplexerEvent::unacked` use the published
`EventScope::{Account, Cursor(CursorScope)}`, also re-exported at the crate root.
`Account` means attachment-wide status: lifecycle termination, account restart
exhaustion, campaign and passthrough diagnostics, push status, observer lag and
retirement. `Cursor(scope)` names an actual cursor for changes, inventory,
backfill, repair and scoped recovery. In particular,
`Cursor(CursorScope::Account)` is a real account cursor and is distinct from
`Account`. A mail user must be able to distinguish a stopped account from a
single cursor's failure. Checkpoint acknowledgement derives its scope from the token;
`EventScope::cursor` extracts it and returns `None` for attachment-wide events.

Every mutation submission round validates answers against its submitted target
set and accepts each target once across all batches, before processing conflicts,
effects, throttle evidence or counters. An unknown, out-of-round or duplicate ID
stops the round and retains an `Internal(AccountContract)` campaign error; a
normal completion or stream end with unanswered targets does the same. Provider
termination and the shutdown drain may leave targets unanswered. The campaign
records handoffs as the provider polls the input, so only taken targets lacking
a verdict retain uncertainty. During shutdown an unanswered handoff is
`Unconfirmed`. A `StoppedBeforeDispatch` verdict counts as one answer and
bypasses refusal, retry and recovery. Retries create a fresh answered set, since a
new submission legitimately answers the same target again. Enterprise users must
never see unrelated messages counted or repeated answers overwrite a prior result.

The answer key has type `ObjectId`: streaming `ItemOutcome<T>` defaults its
key parameter to `ObjectId`, and the campaign and read-back consume it directly
without string coercion. It is the submitted identity, byte for byte: every provider
echoes the id it was handed rather than re-minting it (IMAP carries the
submitted spelling in `DecodedObjectId::id`, Graph, Google and JMAP key outcomes
on the input id). Duplicate caller targets are dropped at campaign intake, first
occurrence wins, so a message selected twice is changed once and answered once;
a provider that still answers one target twice is the contract violation above.


Repair pass counts come from the writer's verdicts (see "Repair"): deferred,
unanswered, refused and stale results count nothing, and resolutions parked for
a consumer acknowledgement are not counted. An operator must not see a failed
repair attempt as progress.

`engine::maintenance::MaintenanceGate` holds a read-only `BoundaryView`: it
observes control requests without authority to overwrite a concurrent pause,
checkpoint request or Stop.
Maintenance admission releases its scheduler permit before waiting on the
control boundary after activity registration refuses. It also watches shutdown
and its own boundary while waiting, so a separate Stop cannot strand that wait.


## Counter ownership

Engine ordering values have distinct opaque types with private representations.
There are no primitive conversions or mixed-type comparisons. Production code
obtains them from the owner; test-only fixture constructors are not published.
In particular a scope fence, a walk's loss watermark, a publication number,
a lifecycle epoch and an account generation cannot be substituted at a call.

| Value | Owner and operations |
|---|---|
| `cursor::ScopeFence` | `PendingCoverage` burns exclusive bounds under its ledger lock, compares producer snapshots and tests whether a publication is excluded. Scope, account and backfill fences use the same bound semantics. `initial_fence` supplies the attach-time baseline. |
| `cursor::PublicationNumber` | `PendingCoverage` mints the compact identity carried by `AckToken`; display and ordering remain available, with segment extraction confined to coverage. |
| `cursor::UndeliveredMark` | `PendingCoverage` records scope-local losses and supplies walk snapshots; a walk compares those snapshots for completion. `PublicationReceipt::walk_watermark` carries this type. |
| `cursor::WalkGeneration` | `PendingCoverage::next_generation` issues coverage proof order. Claims, barriers, retained proofs, repair resolutions and discharge audits carry it throughout the writer path. Empty claims use the owner's initial baseline. |
| `cursor::LifecycleEpoch` | `CursorRegistry` advances it on provider deletion or quarantine; owed establishment maps retain the epoch they observed. |
| `cursor::TopologyGeneration` and `cursor::ScopeDriveGeneration` | `CursorRegistry` owns topology replacement and per-scope drive fencing independently. The two fields of `DriveGeneration` are typed separately. |
| `cursor::ScopeIncarnation` | `CursorRegistry` mints membership identity on insertion; backfill scan keys pair the scope with this typed identity. Cursor advancement preserves it. |
| `types::AccountGeneration` | `Incarnation` supplies initial and replacement identities. Recovery requests, push health, lifecycle watches and reconciler holds retain the installed connection's identity. |
| `engine::ReattachAttempt` | `ReattachGuard` issues process-wide provisional-row ownership ids; writer claims, commit and abort carry them unchanged. |
| `engine::ResetCount` | `DeferredSchemaReset` counts committed clears and snapshots that count when parking an owed reset or recording an unfinished clear. |
| `delivery::ReceiverSequence` | `ChangeDelivery` numbers admitted subscribers. Coverage records delivery and readership against those numbers without issuing them. |
| `backfill::scope_walk::WalkTotal` | `ScopeWalkDriver` folds observed partition counts; the total supplies exact completion progress and exposes `count` for reporting. |

Internal `ScopeTokenGeneration`, `PushTopologyGeneration` and
`CheckpointGeneration` separately represent poll-task ownership, push topology
notifications and control-boundary observations. Repair request correlation uses
its own process-wide counter in `repair`, returning the existing protocol
`RepairAttemptId`; it no longer consumes coverage proof generations. The
counter restarts with the process, and that is deliberate: an attempt id is
matched only inside the one repair pass that minted it (its `outstanding` map).
The ledger persists it solely as audit detail inside
`DischargeEvidence::RepairedAndPublished`, and neither the discharge fingerprint
(evidence KIND only) nor any reader compares it across passes or restarts. A
reused value after a restart therefore cannot pair with a stale attempt. If a
durable reader ever keys on it, give it an identity that survives a restart the
way publication receipts carry a random issuer; a process-local instance
segment does not, since it restarts at zero too.

These are representation wrappers, not a storage migration. Ledger generation
fields and discharge fingerprints still use the same eight little-endian bytes;
they did not bump the ledger envelope version. Backfill completion progress writes
`items_done = observed` and `items_estimated = observed`; completion is selected
by its typed key rather than an inflated count.
Publication segments and counters retain their existing packed representation.
A mint whose per-segment counter is exhausted takes a fresh segment from the
same process allocator new ledgers use, instead of carrying into the segment
bits a later ledger mints in; the allocator refuses rather than wraps and
reserves the final segment, so no id is `u64::MAX`.
Before exposing registrations or starting producers, attach loads the durable
ledger and seeds the coverage counter strictly above every retained entry,
barrier, proof and compacted discharge audit generation. A failed load refuses
attach and closes the opened account; it never starts an unseeded producer.
The lifecycle guard excludes the preceding attachment's writer during this
handoff. The writer still owns ledger mutations, while PendingCoverage issues
walk numbers from that restored baseline. Issuance remains synchronous for the
shared coverage owner: forwarding every walk number through the writer would
add an asynchronous round trip without changing this restored ordering.
Delayed rediscovery cannot lower a
debt or barrier generation. Exhaustion refuses to wrap the counter. The first
covering walk after restart can therefore settle old debt, as a mail user
expects, without waiting for an attachment-local counter to catch up.
Publication numbers retain their separate instance identity.

### Shared stream failure dispatch

`recovery::dispatch_stream_failure` owns classification, structured recovery
telemetry and throttle observation for primary/sibling/cleanup legs. It returns
the closed `RecoveryPlan` with provider advice unchanged, including absent hints.
Retrying lanes resolve their own one-second hintless fallback, so campaigns
retain disposition, read-back guidance and the source of timing advice.
Per-item mutation failures observe shared holds and classify without emitting
one stream-failure log per item. `observe_failure_throttles` also serves uncertain items and
read-back failures without authorizing replay. Item classification observes the
error once; its caller does not record it again.

Transport reconnect backoff and lifecycle's 30-second minimum remain local:
opening a failed long-poll proves no progress, and retrying at poll cadence can
hammer the provider. An injected watch has no owned connection to reconnect;
its retry becomes a warning after shared throttle observation. A reconciler
without a shared hold leaves the next attempt to the ordinary poll cadence;
with a hold it defers the scope without delaying unrelated scopes.

`recovery::REOPEN_WAIT` is the shared 30-second bound for replacement handoff
in poll drives, lifecycle, push supervision and reconciliation. Poll drives
wait after account-wide directives instead of continuing on their old cadence.
Scope repair retains cancellation through the scope token.

Publication and incarnation stamping remain at the producer that owns delivery.
Drive/fusion publishes termination before returning its recovery outcome;
terminal poll recovery parks without publishing again. Deferred inventory also
uses that published fusion outcome, so the reopen handler logs terminal advice
without a second event. Engine-owned push and lifecycle publish their own
terminal event. Injected watches remain unstamped because sampling the current
connection could label an old event as belonging to its replacement. Terminal
campaign items retain their accounting instead of stopping unrelated items.
These differences preserve one notification and the actual failure's ownership,
while shared dispatch prevents timing and throttle policy from drifting.

## Cursor version axes

`OpaqueChangeState::envelope_version` uses `PayloadVersion` while
`ChangeCursor::envelope_version` and `BackfillCheckpoint::envelope_version` use
`TraitEnvelopeVersion`. Change and backfill share the outer storage envelope,
so those two deliberately share a type; neither can accept a payload version.
The storage codec explicitly extracts and reconstructs numeric values without
changing their little-endian wire representation. Protocol-owned payload opening
and decode-fault recovery belong to bifrost-types (`OpaqueChangeState::open`
and `CursorDecodeFault::builder`), rather than provider-specific recovery tables.

`ThrottleBucket` owns its mutex. `observe(account, error)` is the single
observation implementation: it consumes `AccountError::throttle_holds()`,
records shareable targets and returns the longest local deadline, including
operation-only holds. Repair uses that same deadline; retrying lanes own their
one-second hintless retry and reconcile pacing. Existing recorder functions
are forwarding entry points for their callers.

Net local-gate refusals retain `AccountError::is_local_hold()` provenance and
project to operation-only pacing, even with a stamped provider budget. Net
continues enforcing its original deadline; observation never installs or extends
a second engine hold for that leg. Other primary, sibling and cleanup failures
still record their own shareable targets.


Ledger mutations in the account writer have two persistence disciplines.
`DebtLedger::accrue` exposes debt ingestion. Accrued debt remains in memory
after a failed store write so later requests cannot forget unresolved work.
`DebtLedger::stage` creates a `StagedLedger` for new barrier incidents, proof,
operator policy and repair outcomes; the writer commits it only after the
corresponding store operation succeeds. A failed acknowledgement therefore
retains its debt but cannot discharge debt through a later unrelated write.
Completion eligibility reads the candidate. A refusal that discards an
incomplete walk uses the live debt ledger, withholding the rejected walk's
proof throughout the discard's intermediate writes. Reset and discard fences
and their second debt collection passes remain in effect.

Committed reattach computes `CapabilityDelta::between` from the retained and
replacement capabilities before replacing the retained snapshot. Nonempty
changes are published as `AccountControl::CapabilitiesChanged`, so consumers
can update account affordances after negotiation. Pre-open capability errors
may carry no delta because the replacement snapshot is not available yet.
Bandwidth control watches and snapshots carry `Option<BandwidthCap>` throughout;
only application to the shared net budget extracts the positive numeric rate.

Delivery owns the observer broadcast sender and numbered queue handles in the
subscriber mutex. `ChangeDelivery::close` drops those senders and closes the
capacity gate, waking parked producers. Existing receivers drain buffered
events before observing closure;
subscriptions after close are immediately closed and sends reach nobody.
Detach calls it exactly once, in `DetachingAccount::begin`, after
`begin_teardown` makes the departure sweep inert and before `SyncControl::stop`
closes the control and engine-state channels and worker shutdown is tripped.
So change receivers see the end of stream first, then the control streams. No
teardown step after that point publishes to consumers: a page or marker a
draining worker sends is refused, its publication retired and its backfill
loss noted, which with the sweep already inert is the same forfeiture as a
receiver dropped at detach. This includes a page racing delivery close before
control stop: closing delivery does not fence acknowledgements of already
sent pages or prove retained resume rows stop before that unsent page.
Retiring only its receipt cannot establish that proof. The discard deliberately favors
replaying the scope over silently missing messages. A retired page may have
folded an older page the consumer already holds; that older page's
acknowledgement still persists its checkpoint together with its own prefix's
debt (see "Supersession FOLDS"), so the retirement loses only proof, which costs
a re-walk. The guarded send reports a closed gate as `FencedSend::Closed`,
distinct from `Sent(false)` (an open gate with no numbered receiver): a live
drive then retires its registration, installs no cursor for the batch it never
broadcast and ends with a quiet `Done` rather than a restart. Warnings raised during
teardown go to tracing only. A user who detached an account expects its feed
to end, not to keep receiving events from a mailbox they removed.

Checkpoint-bearing inventory pages and completion markers recheck ownership
through the same `PendingCoverage::with_scope_fence` send operation as
checkpoint-free inventory. For backfill pages and markers the guard also verifies
that the publication remains registered and is not excluded by a backfill
discard fence. This matters because a bounded discard leaves the producer's
scope fence unchanged. Change-lane pages are not rechecked for registration: a
concurrent live publication on the same stream may supersede the entry between
registration and send, folding its claim into the survivor, and suppressing the
page then would let that survivor's acknowledgement certify items never sent. Delivery
membership is locked before coverage; the synchronous guarded callback only
sends, with no writer access or cancellation point. Backfill delivery stamping
runs after the coverage guard releases and before delivery membership unlocks.
A reset after the send may retire its registration, making that stamp a no-op.
A refused send retires the publication and records backfill loss so the user
gets a retry rather than a completed folder with missing messages.

Fusion establishment stops without installing a terminal cursor when any page,
including a checkpoint-free page or Done, reaches no numbered receiver. Retiring
an unreachable publication does not certify its prefix. `FusionOutcome::Undelivered`
keeps deferred inventory in its own queue; before each scope walk the worker
waits for a numbered subscriber without spending retries or polling the provider.
A subscriber joining after attach returns can therefore establish the scope,
and no consumer means no inventory churn. A reset or deletion still supersedes
the queued item through its fence and lifecycle epoch. Invalidated walks go to
establishment-if-absent; supervisor and reattach walks park for a reader instead
(see "Undelivered establishment waits for a reader"). It is distinct from a successfully completed `NoCursor`
walk. A subsequent walk must replay that prefix. PagePublisher refuses missing or unsupported checkpoints;
unregistered checkpoint events are refused with a diagnostic. A mismatched
backfill lane ledger returns a runner error or withholds the completion marker,
rather than panicking a worker.

Attach and reattach recovery ownership:

- The reopen listener projects an already dispatched error with `plan_recovery`;
  it does not record throttle holds or dispatch telemetry a second time. Deferred
  inventory records those effects before forwarding its fusion termination, as
  the other stream owners do. Fusion retains termination publication ownership.
- Re-establishment reads and classifies a stored row before provider pacing.
  Admission owns the wait before provider work and consumes the preceding local
  hold only after honoring it. Inventory fusion has its own subsequent admission,
  so a hold learned during establishment still applies before opening inventory. Fusion
  releases that admission before reading or beginning lineage with the local
  writer, before judging a page that reports a barrier (waiver check, barrier
  record), and before recording a refused publication's debt, and reacquires
  it before its next provider poll. A backfill partition pass does the same
  before its barrier judgement, its refused and terminal debt writes and its
  sighting-repair demand. A stalled local checkpoint store must leave
  provider capacity available to other sync work.

Cursor and backfill inspection contracts:

- `DebtLedger::latest_generation` includes all terminal rows and per-scope
  discharge audits. Audits currently have no eviction path: `audit_for` adds
  scopes and `fold_discharged` merges generations. A bounded audit cache would
  require a separately persisted generation high-water mark before eviction.
- `ScopeWalkDriver::completed` requires source exhaustion and folded outcomes,
  not merely eligibility to complete. Only one partition can await its outcome
  at a time. Open-page chunks are at least one page; `MoreBeyond` at
  `u32::MAX` ends the pass with the scope pending because no representable
  next window proves exhaustion.
- A newly recorded barrier inherits a retained entry's operator decision.
  If a snapshot contains both forms of the key, crossing uses the
  incident's decision and preserves its waiver in the resulting entry.
- `BackfillBound::clone` shares account capacity and warning state. It stores
  no admission. Each `admit` returns an independent `BackfillAdmission` owner,
  consumed by `BackfillRunner::run_partition`; its permit follows the future
  through waits and drops on completion, refusal or cancellation.
- Account writers bind every issued acknowledgement receipt to their account
  id and check that binding before resolving live claims or restart replay.
  Acknowledgement token format version 2 authenticates this account id,
  version 3 adds the signing key's id, and version 4 adds the scope lineage the
  publication was admitted under, and version 5 adds the random issuer
  identity of the ledger that minted it. Version 6 authenticates the
  optional durable lane generation captured by the walk. Version 7 authenticates
  the optional row-ancestry position of a live change publication (see "Saved
  acknowledgements at attach"); a version 2 to 6 token decodes with none and is
  never adopted at attach. The decode window
  is versions 2 to 7: a version 2 token names no key and is tried against every keyring key, a
  version 2 or 3 token decodes with no lineage, which the writer refuses for a
  scope that has one (`RetiredLineage`), and a version 2 to 4 token decodes
  with no issuer, which makes it foreign to every live ledger.
  Version 1 cannot be migrated safely because it contains no account identity. Standalone unbound coverage registries remain
  usable together, but their receipts are refused by account-bound writers.
- Standalone `PendingCoverage::supersede` changes live claims only. It cannot
  update token bytes already stored by a consumer. Restart-safe supersession
  uses registration's fold before the survivor is published. It records no
  folded watermark either, so the engine's acknowledgement of the superseded id
  falls back to that id's own receipt and re-applies its claim (redundant, not
  lossy), while `PendingCoverage::claim` reports it unknown. Each token retains
  its cumulative evidence so any saved page can still be acknowledged after
  restart, less the adjacent duplicate proofs `absorb` collapses; replacing that evidence with a compact reference requires a durable
  evidence owner and a separately defined acknowledgement contract.

### Change delivery ledger identity

`ChangeDelivery::subscribe` binds its first coverage ledger. A later subscription
with a different ledger is refused with an immediately closed, unnumbered
receiver and an error log. It cannot receive publications, open the subscriber
gate, retire registrations or route acknowledgements against a substitute
ledger. Existing subscriptions and their bound ledger remain intact.

Conversely, a ledger already bound to another delivery gate refuses binding,
including after that gate has departed. `subscribe` logs the refusal and returns
the same closed, unnumbered receiver before installing the ledger or issuing a
receiver number. The original gate's receiver numbers and outstanding
publications cannot be attributed to the new gate; users get a refused stream
rather than misrouted acknowledgement accounting. The refused gate remains free
to subscribe with its own ledger.

The publish side holds the same line for repair batches. The writer mints a
repair token on its own ledger, and a standalone `run_repair_pass` caller can
hand it any gate, so the writer's send (`ChangeDelivery::publish_acknowledgeable_on`)
refuses under the delivery lock when the gate is bound to another ledger: it
sends nothing, retires the token on the ledger that minted it, and fails that
scope's writer turn with `Error::DeliveryLedgerMismatch` without applying its
resolutions or charging a repair attempt. Charging would spend the
obligations' budget on a wiring fault and leave them beyond automatic repair
once the wiring is fixed. A pass spanning several scopes runs one writer turn
per scope, so scopes handled before the refused one keep what they applied.

Every other door that counts a gate's numbered receivers for a token holds the
same line, because `PagePublisher::new` and `drive_changes_stream` take the
gate and the control separately and the gate binds lazily, at its first
subscription or first producer claim. Publishing a token minted on ledger A
through a gate bound to B would report it delivered on B's receivers, so departure sweeps B while A's
entry waits for an acknowledgement nobody can send, and `checkpoint_now` on A
never returns. The page and marker doors (`PagePublisher::publish_page`, the
inventory walks, fusion) and a live drive with a control claim the pairing
before they register (`ChangeDelivery::claim_ledger`), since a registration can
supersede an entry already outstanding on A and retiring the new token
afterwards does not restore it. A gate bound to A admits; one bound elsewhere
refuses; an unbound gate is bound to A on the spot, exactly as a first
subscriber would bind it, and refuses when A already belongs to another gate.
Supplying the gate and the control together is the pairing declaration, so the
claim holds whatever the fence, receiver presence, open or closed delivery,
or send outcome: a later subscriber with another ledger, or another gate on A,
is refused like any second pairing. Only checking that a gate was unbound let a
receiverless second gate on A supersede a page A had outstanding through its
real gate, and let a foreign first subscriber bind the gate between the check
and the send. The guarded send still checks the binding under the delivery
lock, for the doors that do not claim first. A refused page is not sent and
its claim is handed back (the public
`publish_page` answers `Err(claim)`); the partition runner and fusion record
that debt, send no invalidation warning through the foreign gate, and fail the
walk with `Error::DeliveryLedgerMismatch`. A live drive returns the same error,
installs no cursor and sends no `Terminated`. `ChangeDelivery::publish_backfill`
sends nothing and answers `false` when the gate is bound elsewhere or the token
the event itself carries was not minted by the ledger passed with it (judging a
token supplied beside the event let a replayed event forward a foreign token);
its caller retires the token on the ledger that minted it.

`ChangeDelivery::publish_acknowledgeable` is the one door that names no ledger,
and it holds the line by refusing (sending nothing, answering `false`) any
event that carries a token. A token is the only thing a ledger is charged or
answered through: the writer acknowledges nothing without one, and receipt
marking reads it. A token-free send through a gate bound to another ledger
misattributes nothing. Its in-crate caller, a live drive without a control,
never mints one; a token reaches an outside caller only on an event it
received, and replaying that through another gate is what is refused.

### Close and publication outcomes

`engine::close_within` owns the timeout mapping for attach cleanup and detach.
Its internal `CloseOutcome` distinguishes completion, provider refusal (with the
original `AccountError`), timeout, and panic: the close runs under
`within_caught`, which contains a panic raised building, polling or dropping
the provider future. Each caller retains its log target and continues its own
cleanup after any of them. The helper neither spawns
cleanup nor releases lifecycle reservations; the existing owned cleanup tasks
retain those responsibilities through writer drain and registry cleanup.

Reattach's `close_owed` does not use this helper, because it never abandons the
close: it hands the obligation to a spawned task in the same synchronous step
that clears the guard's debt, then waits for that task up to `detach_timeout`.
A wedged provider close therefore cannot hold the reattach, or the reopen lock
that detach waits on, forever; on timeout the close carries on detached. The
task records the close failure's throttle evidence in the shared bucket and
logs it once; the reattach folds the returned hold deadline into its pacing
when the task finishes in time. A reattach future dropped before `close_owed`
first runs still owes the close, and its guard's cleanup task
(`retire_stranded`) bounds each subscription delete by the same timeout (an
unanswered delete is retained as an orphan), then starts the owed close in its
own task before waiting on the reopen lock (or the registry's seal) for the
orphan write. The close
itself is unbounded there: its task is the owner. The push retirement wait is
bounded separately.

Unfinished inventory establishment that reaches no numbered receiver returns
`Error::InventoryUndelivered`, rather than a string-valued `Other`. It is not an
account recovery classification and the walk is not complete. The supervisor's
scoped establishment parks the scope for a reader instead of retrying (see
"Undelivered establishment waits for a reader"), and reattach stages that park
for after its cutover. Other error variants retain
their existing shapes.

Push lane failures return `LaneDisposition`, pairing a named delay with an
exclusive retry, terminal or restart action. Reconciler account holds use
`GenerationHold` with named generation and deadline fields.

Push lane retry and reconcile delays explicitly use `recovery::HINTLESS_RETRY_WAIT`
as their floor, with no hint or with a zero or elapsed one. The lane takes the maximum of this delay and its
consecutive-failure reconnect backoff, rather than sleeping twice. Users expect
a disconnected transport to retry with pacing even without a provider hint.

`ChangeDelivery::publish_unacked` accepts advisory events. It returns
`Refused` for data or acknowledgement evidence, `NoReceivers` if neither
transport accepted the event, or `Published(count)` for advisory acceptance
across both transports, including the broadcast sentinel. Warning,
termination and push status callers can discard the count. Checkpoint-free
barrier pages use reserved data delivery.

## Direct-call scope recovery and inventory warning ordering

Direct hydration and PIM calls dispatch `RestartScope` errors to the account
supervisor with the generation of the incarnation that actually ran the call.
They still return the original error, without replaying the operation. Streaming
hydration dispatches item failures and terminations before yielding them; raw
content streams dispatch terminations. Opening mail in an enterprise client
should refresh a stale folder immediately, without waiting for its poll lane.
Advice uses a non-blocking send and is omitted when the bounded reopen channel
is full: the sync lane observes the same stale scope and can request recovery.
Consumer calls and stream items therefore return their errors without waiting
for supervisor capacity. Shutdown suppresses advice; replacement generations
reject stale advice. Direct streams retain only a weak slot handle for this
advice. Each item upgrades it for synchronous dispatch, so a consumer retaining
an unpolled or completed stream after detach does not retain the attachment's
channels or delivery resources.

Waiving a barrier suppresses only its barrier warning. Non-barrier obligations
on that same page still produce the ordinary incomplete-coverage warning and
count only those remaining obligations. Operator acceptance of one region must
not hide unrelated missing mail. Backfill and inventory fusion validate removal
projection before judging a page's barriers, including crossing waived barriers:
a page the engine cannot project must neither install a blocking incident nor
cross an accepted incident for removals it could never deliver. Completion
reports carry no removals and require no removal projection.

IMAP replacement opens retire the factory's previous IMAP pool before acquiring
shared physical-session capacity. This prevents reconnect at a one-session cap
from waiting forever on its own parked connection. If the replacement fails,
the previous IMAP pool remains closed; recovery must open again. Shared session
leases continue counting failed-open and closing transport tails until driver
exit. Enterprise reconnect must respect the provider's cap across incarnations.

Backfill loss attribution shares the coverage lock with publication retirement
and reset fences. A refused send records loss only if its publication was minted
by this coverage owner and remains above the account, scope and backfill discard
fences. Receiver retirement records loss before releasing that same lock.
A delayed report from a pre-reset publication therefore cannot request deletion
of the replacement walk's resume rows. Resets do not settle outstanding discard
requests: moving the fence makes every earlier request stale, and the writer
refuses it by its stamp wherever it is delivered. Users expect
a refreshed folder's new progress to survive stale delivery notifications.

The ledger reason extension omits unsupported reasons without a known encoding
tag, preserving the entry or barrier with absent reason detail, as historical
ledgers do. A diagnostic vocabulary addition must not panic checkpoint writing
or discard the underlying recovery obligation.

Historical reason tag 8 represented a label-kind refusal. Label operations
now declare their shape, so the decoder retains the associated entry or barrier
with absent reason detail. The retired tag stays reserved.

The v15 ledger reason table is canonical only when nonempty. Writers omit it
when no encodable reason is present; decoders refuse an explicit zero count.
Versions 3 through 14 had no reason table, so this restriction does not reject
any historical encoder output.

A successful unbounded backfill discard settles its outstanding loss request
after the second publication retirement pass, before awaiting the final debt
write. A publication lost during that write retains a replay request: enterprise
users expect every missing page to be replayed, including losses during cleanup.
Failed deletes and ceilinged discards leave requests outstanding.

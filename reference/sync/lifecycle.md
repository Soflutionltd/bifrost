# Attaching, controlling and detaching an account

How the engine attaches an account, applies consumer controls, replaces a
connection, and tears an attachment down. Scheduling is in
[scheduling.md](scheduling.md); delivery close is in [stream.md](stream.md).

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
   page-level lanes see "Page loss lanes" in [page-loss.md](page-loss.md).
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
     this is the same rule at attach. Propagating it would let one
     dead share fail the whole account, primary mail included.
     Any other error fails the attach.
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
by its spawn position, so reordering the spawn block cannot silently break
teardown order.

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
for that one budget. Without the lock, a reattach outlasting that budget races
the close: detach closes the old account while the reattach swaps in a
replacement nobody would ever close, and the reattach then closes the old
account a second time. Reattach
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
scope discovery and membership read end on the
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
attachment purges it rather than resuming it (see "Provisional state is attempt-scoped" in [page-loss.md](page-loss.md)).

The per-phase budget is not a nicety. A shared deadline silently zeroes whichever
phase runs last, so a provider stream that neither yields nor ends - on any
worker poll without a shutdown arm, such as the deferred-inventory worker's
membership refresh - would burn the whole budget in the worker phase and leave
the writer to be aborted at once, with no drain at all. That is the "writer
aborted with unpersisted work" outcome the two-phase ordering and
`take_ack_writer` exist to prevent. Pinned by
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

`Account::close()` is clamped too, as is every await in the teardown. Its
budget is a fresh `detach_timeout` rather than the remainder of the worker
deadline: sharing the deadline would take the close budget away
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
Without the guard an attach landing in that window would see no slot and no
in-flight entry, succeed, and then have its new registrations
unregistered by the detach's tail - leaving an account that reports
itself attached while silently dropping every out-of-process push
(`push` returns early on a missing sender), with nothing logged. A
racing attach gets `AccountAlreadyAttached`, which is literally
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
lifetime: if the task unwound before reaching the release, every later attach
of the id would be refused until the app restarted. An enterprise user removing and re-adding an account expects that to work, so
the release is made unwind-proof in two layers. Provider calls are contained
where they are made: a panicking `close` (raised building its future, polling
it, or dropping it at the timeout) is handled like a refused one, a panicking
push delete like an unconfirmed one, and a panicking factory forget hook is
caught; `run` and `take_writer` do not `expect` on poisoned locks. Behind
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
incarnation the revision names (see "Push" in [push.md](push.md)). The decline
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

### Attachment teardown ownership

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

Committed reattach computes `CapabilityDelta::between` from the retained and
replacement capabilities before replacing the retained snapshot. Nonempty
changes are published as `AccountControl::CapabilitiesChanged`, so consumers
can update account affordances after negotiation. Pre-open capability errors
may carry no delta because the replacement snapshot is not available yet.
Bandwidth control watches and snapshots carry `Option<BandwidthCap>` throughout;
only application to the shared net budget extracts the positive numeric rate.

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

### Attach and reattach recovery ownership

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

IMAP replacement opens retire the factory's previous IMAP pool before acquiring
shared physical-session capacity. This prevents reconnect at a one-session cap
from waiting forever on its own parked connection. If the replacement fails,
the previous IMAP pool remains closed; recovery must open again. Shared session
leases continue counting failed-open and closing transport tails until driver
exit. Enterprise reconnect must respect the provider's cap across incarnations.

### Supervisor queue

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

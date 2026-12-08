# How backfill walks a scope

Partitioned backfill, its flow control, completion integrity, and the
published flow-control surface. Loss replay is in
[page-loss.md](page-loss.md).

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
crate in this workspace advertises `PageCount`: JMAP Email reports `Full`,
because its inventory pages `Email/query` by
`anchor` rather than by integer position and an engine partition
boundary would discard that anchor (see
[Email inventory](../jmap/sync.md#email-inventory)). The
`PageCount` strategy and the `OpenPages` plan it drives stay published
for a protocol whose paging really is positionally stable.

Every range partition in this workspace is HALF-OPEN, `[from, to)`, with no
exceptions. `InventoryPartition::Time`, `InventoryPartition::Page` and
`CoverageCoordinate::PageRange`, `InventoryPartition::Uid` and
`CoverageCoordinate::UidRange` alike. The UID endpoints are `u64` rather than `u32` for exactly that reason: a walk covering the whole UID space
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
terminal change cursor rather than early `Ready` (see `reference/imap/sync.md`,
"Inventory partition planning and redemption"). UID partitioning retains the
existing `LiveSupersedes` ordering limitation described below.
`CoverageDomain::covers` tests containment
(`self_from <= other_from && self_to >= other_to`).

A UID window's epoch is the pair (IMAP message view, UIDVALIDITY), not
UIDVALIDITY alone: RFC 6855 Section 7 lets a session without `UTF8=ACCEPT`
see a different message set under the same UIDVALIDITY, so a walk in one view
proves nothing about a range observed in another. `UidWindow` therefore
carries a mandatory `ImapMessageView` (published by `bifrost-types`;
`bifrost-imap` re-exports it), `InventoryPartitioning::UidRange` names the
view its hint was taken in, and `UidWindow::same_epoch` is the one comparison
`CoverageDomain::covers`, the ledger's proof and retention indexes and
`needs_whole_scope_retry` share. IMAP refuses a window of another view than
its pool's with the same folder-scoped `CursorInvalid` restart as an epoch
mismatch, before any wire command.

UID partition keys include the epoch as `uid:v{view code}:{uid_validity}:{from}:{to}`.
Older keys, without an epoch or with UIDVALIDITY but no view, decode as
opaque and cannot resume a current UID window; the chunk re-walks once. This is
re-work rather than loss: a missing matching checkpoint starts the chunk over.
The planner carries the advertised view and UIDVALIDITY into each UID
partition, and coverage conversion copies them without a sentinel argument.

The ledger writes a UID coverage coordinate under tag 5 with the view code
(ledger and vocabulary version 33). Tag 2, which every older row used, still
reads, as `CoverageCoordinate::LegacyUidRange`: coverage of unknown view,
never inferred from the current lineage. It is inert: it proves nothing and is
proved only by a full walk, so an undecided barrier or an open entry observed
on it makes `needs_whole_scope_retry` plan one full walk for the scope; without
that, upgraded object debt would hold a folder's completion marker back
forever. Its bounds are a validated `LegacyUidWindow`, so whatever the ledger
writes decodes again. Legacy proofs are retained beside legacy targets of their
UIDVALIDITY exactly as before, so loading an older ledger changes no
retention. Shared `TimeWindow`, `UidWindow` and `PageWindow` constructors
enforce ordered, half-open endpoints. The ledger codec rejects reversed or
out-of-range decoded windows and unknown view codes instead of panicking.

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

Completion markers use the `complete:v2` partition key. A legacy `complete`
key with `items_done` zero or one could come from an empty fixed plan without
inventory, so it does not suppress inventory, for fixed and open-page plans
alike. Larger legacy markers prove a nonempty walk and remain valid.
Ambiguous scopes re-walk once and earn the `complete:v2` marker through consumer
acknowledgement. This conservative replay makes missing history visible, as an
enterprise mail user expects; it requires no checkpoint-store schema change.
The `complete:v2` key sorts after the legacy key when progress is equal, including a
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
UID ranges) writes no completion sentinel over it, and the scope stays eligible for retry. Both
inventory front ends surface the silent end as a typed `SyncEvent::Warning`
of kind `WarningKind::InventoryEndedUnannounced`
(`inventory_walk::unannounced_end_warning`); the fusion walk establishes no
cursor. A silent end is a producer breaking the `InventoryEvent` contract,
and the user sees a scope that never finishes, so the reason travels on the
change stream rather than in a log. Producers that emit `SyncEvent`
streams get the declaration from `lift_complete_walk`, the one place that
still infers it (see
[Inventory ranges and completeness](../types/sync-vocabulary.md#inventory-ranges-and-completeness)).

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
(see "Only a walk's completion proves" in [coverage.md](coverage.md)). A read error falls back to a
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

An observer counts for nothing: each place that needs a receiver count asks
the gate for numbered receivers. The subscriber gate
(`wait_for_real_subscriber`) asks `ChangeDelivery::has_numbered_subscriber`,
so an observer that arrives first does not open it and take delivery of
pages the acknowledger - joining with an empty queue - can never see. The
acknowledger therefore does not have to subscribe first. A publication that expects an acknowledgement is sent
through `ChangeDelivery::publish_backfill` or the crate's fenced send
(`PagePublisher` pages, markers, a live drive with a control) or the repair
send, all of which answer "did a NUMBERED
receiver take delivery" from the live set under the gate's own lock - a page
that reached only observers reached nobody, and is retired at once rather than
staying registered for an acknowledgement that can never come. And an observer
carries no control handle, so its lag is reported to it alone
(`ChangeStreamLagged`, "observer stream lagged") without abandoning any
registration; abandoning on an observer's lag would void every in-flight walk
on the account because a UI reader was slow. Its reads free no capacity
(`note_receipt` is keyed on the numbering), and it may be held unpolled
for ever at no cost. An observer cannot acknowledge: every copy written to the
ring has its `AckToken` stripped (`SubscriberState::broadcast`, the one ring
write), keeping its checkpoint as inert progress. A token there would let an
observer that lost an announcement lead to overflow resolve a retired,
unreached publication through the writer's receipt fallback and persist the
checkpoint; only numbered delivery hands out receipts. Nor can it answer
a Topology marker: the ring gets each marker as the demand-free provenance
snapshot of the same issuance, which yields no `TopologyToken` (see "Topology
markers" in [rebaseline.md](rebaseline.md)). The two are separate methods
rather than a flag on one, because the roles differ and a flag would let a call
site flip one into the other.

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
promise about the CONSUMER's durability - would deadlock a consumer that
batches acknowledgements against the parked producer, since nothing would break
the wait but an acknowledgement the consumer was holding. What the receipt
bound gives up is that the lane does not limit the consumer's unpersisted backlog, which is the
ordinary trade on any channel, and with it the bound on how many superseded
pages one partition's surviving entry retains (see `BoundaryEntry::subsumed`).
That retained history is unbounded PER PARTITION, and for the `Full` plan -
which is what JMAP Email uses - there is one partition per scope, so it is
unbounded over the whole scope's backfill: one `AckToken`, its
`PublicationReceipt` and its coverage claim per page the consumer read and did
not acknowledge. Each such claim is cumulative, but the claims share storage:
a claim's reports are a `ReportList`, and a fold makes the survivor's list a new
segment over the folded live list, so each retained receipt costs only the
reports its own publication added. Retained evidence is therefore linear in the
partition's pages whatever the reports are. Debt-only projections (the
watermark-mismatch fold, the departure sweep's demotion) share the longest
proof-free prefix, so repeated demotions do not copy the chain again.
`CoverageClaim::absorb` also collapses every maximal run of adjacent `Complete`
reports over an identical domain and generation to one, an invariant every
`ReportList` construction keeps.

Only memory is shared. Each ENCODED token is standalone and cumulative, so a
consumer that saves every page's token without acknowledging stores bytes that
grow with the square of the pages carrying debt. That is the price of the
restart contract - any saved page token acknowledges alone after a crash - and a
hard bound was refused. A durable evidence row referenced by tokens needs a
store write before each page is handed out, a lifetime for rows that saved
tokens may name indefinitely, and a missing-row outcome that cannot certify a
position past unknown debt; a token encoding only its delta ends "acknowledge
only the last page". A consumer-side evidence journal that reconstructs a
standalone token on demand is the candidate if the byte cost ever matters.
Marking is keyed on the numbering: a reader the delivery gate never handed out
is not the acknowledger, and letting its read free the producer would let a walk
run a whole ring ahead of whoever answers for the pages.

The completion guarantee deliberately does not consult the receipt: a receiver that departs holding pages it read but never acknowledged
still strands them, and the departure sweep still records the loss.

Backfill does not use a bounded `mpsc`, for the same contract: it is
single-consumer, so pages would reach one receiver and vanish
for the rest, while a bound on the producer leaves the stream byte-for-byte
unchanged.

**The capacity is the publication ledger itself.** An account's backfill
in-flight count is the sum over its live backfill `BoundaryEntry`s in
`PendingCoverage`, each charging one for itself and one per page it superseded,
counting only the pages some live numbered receiver could still be holding in
the ring. `engine/backfill_bound.rs` holds no
ledger: `BackfillBound` is the wait plus the
account's scheduler admission. A permit map kept beside the ledger would be a
second structure that can disagree with it about what is in flight. There is
no separate release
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

`run_partition` holds the control's activity guard for a whole pass, so a
`pause()` that returns has proved the producer is parked at the top of the
next partition with no page in hand. The single-lock ordering in
`ChangeDelivery` is structural and cannot be staged in a test, since any hook
between a send and its stamp would deadlock on the same lock rather than race.

### Completion integrity across consumer replacement

The engine guarantees that a consumer replaced mid-walk must not leave a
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
The ordering that puts the flag there (`begin_teardown` above the boundary
`Stop`, the shutdown cancel and the worker awaits, with no await between the
slot removal and it) is pinned only by
`a_departure_inside_a_live_detach_records_no_loss`, which drives the real
`detach`; the unit test beside the sweep calls `begin_teardown` directly and
does not pin the ordering.

Parking a CHANGES stream does not hold `detach` at all. The multiplexer spawns its per-scope poll tasks itself, holds
no handles to them and stops them through their per-scope tokens; the workers `detach` joins are the ones `attach` stored, so the
straggler has to be one of those - the deferred-inventory worker, the backfill
orchestrator, the multiplexer task itself. A test that stages a window must
assert it is really in one (`JoinHandle::is_finished`), because a detach that
has already returned passes every such test. Its positive control is
`a_loss_with_no_walk_running_is_settled_by_detach`, the identical setup with the
drop one step earlier, which does destroy the completion marker.

The attachment boundary closes the guarantee by contract rather than with a
durable "scope lost pages" row: that row would need a new `CheckpointStore`
method every downstream store implements, bought for a consumer already
outside the persist-then-acknowledge contract.
Detach still sends copies of the discard requests outstanding once the workers
are awaited, and the writer takes one last snapshot of its own after its
request channel closes and posted verdicts are served, dispatching each
request through the ordinary currency check. That snapshot catches a loss
recorded after the copies: a worker aborted inside the synchronous send that
records a refused publication (every engine publisher holds a writer sender
through that send, so the channel cannot close before it), or a queued writer
turn importing debt. The copies stay as the fallback for a writer a consumer
call keeps open until it is aborted. Detach's copies have both
its writer awaits clamped to the writer phase's own fresh `detach_timeout`
deadline, so a store that hangs in `retire_lane` or `put_ledger`
cannot hang `detach`. A `pause` or `checkpoint_now` waiter parked on a
registration that detach has made unacknowledgeable (the public ack sender
goes at the top of `detach`) ends with an error when the boundary reads
`Stop`: the consumer's own control clone keeps the checkpoint watch open, so
the boundary is the only channel that can carry the verdict, and the
departure sweep is inert by then.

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
(see "Repair" in [coverage.md](coverage.md)). When a prior attachment's change receipt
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
acknowledgements at attach" in [stream.md](stream.md)), where nothing rests on the stored row yet and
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
A recorded request carries a revision as well: the scope's loss watermark the
loss raised (`LossStamp`). Two losses under one fence are therefore two
requests, and a copy of the first is refused once the second replaced it, or
once the first was settled and a later loss recorded an otherwise equal entry.
Every orchestrator discard is bound to the request map: loss noticed when
resuming a parked walk, cleanup before a from-scratch retry, and loss detected
at walk completion each ask `PendingCoverage::backfill_loss_authority` with the
walk's saved scope fence. It answers `Replaced` when that fence is no longer
current (the walk replans), `Clear` when no request stands for the scope at all
(nothing is deleted), and otherwise a delete stamped with the walk's fence and
the coverage segment that the writer accepts only while the map still holds
exactly the entry observed. No orchestrator delete is accepted on the fence
alone any more, so a request settled while the orchestrator waited, and the
progress earned since, cannot be undone by an older decision. At new walk
entry the fence is read before revalidating the registry incarnation, closing
the gap where an old scan entry could borrow a replacement's fence. Queue
admission never adopts a replacement fence.
The writer settles a request two ways: when a CURRENT request's unbounded
delete succeeds (`discard_backfill`), and when it freshly commits the proven
completion marker of a replay that began with the request standing
(`settle_backfill_discard_by_proof`, see "Loss attribution and discard
settlement" in [page-loss.md](page-loss.md)). The orchestrator never settles. A reset moves the fence, turning every earlier
request stale, and removes the scope's request in its own writer turn: a
restart, disable or account clear takes it and owes a backfill purge mark in
its place (the account clear only while its clear failed, and only the
requests its raise outdated: it takes them under the lock that raises the
account fence, so a request recorded after either pass's raise stays current),
and a scope deletion, which owes its own backfill purge, settles it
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
(see "Lifecycle" ([lifecycle.md](lifecycle.md))). A request a reset outdated does not count, because a reset does not leave one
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
delete that succeeded or a replay that committed.** `note_undelivered` records the scope in a request
set, because every trigger that ran at walk end lived in the attachment that
saw the loss and the orchestrator returns on shutdown from inside its
partition loop. The writer settles only the walk's OWN scope at walk end or
before its retry because that delete is the whole repair asked for; `detach` sends
copies of what is left while the writer is still alive. A failed delete leaves the
request outstanding, and so does the writer's `WalkNotWhole` discard, which is
ceilinged at the refused marker and therefore not the whole repair; the
rescan's reopen and its pre-retry discard are what settle that one.

**The subscriber gate services discards while it waits.** The walk waits for a
numbered subscriber, because pages published to nobody are lost; a discard
publishes nothing and need not wait. `wait_for_subscriber_servicing_discards`
sends a copy of each CURRENT request (`current_backfill_discards`) on that
request's own authority while no subscriber exists, one awaited writer turn at
a time, so a consumer driving only the backfill checkpoint helper is not
answered `Superseded` until a stream subscriber returns. While the orchestrator
is in the gate it runs no walk and holds no marker of its own, so the
unbounded delete has nothing newer to protect. A delete that fails backs off
per scope on the backfill retry ramp; losses recorded during the wait are seen
on the next poll. Fusion-owned scopes are left to the fusion path. An
enterprise user whose client keeps its own backfill going expects it to carry
on, not to stall on bookkeeping for a stream nobody is reading.

**The rescan reopens a settled incarnation whose reading moved.** The marker
is published and the incarnation settled in one step, and the loss that voids
both can land afterwards, so `BackfillScan::settled` records the walk's
baseline and `select` compares it on every rescan: a moved reading unsettles
the incarnation as `lost_pages`. That note says a loss happened; whether the
retry restarts from scratch is the request map's answer
(`backfill_loss_authority`). With no request standing at all the rows are
trustworthy - a successful unbounded delete removed the rows past the hole, a
committed replay compacted them, a row-preserving reset that took the request
owes a purge every lane read settles first, and the account clear takes it with
its rows or owes the mark - so the retry resumes, and progress a consumer earned
after the gate settled the loss survives. A request of any fence still
standing condemns the rows even for an incarnation with no note of its own: a
lineage begin the store refused raises the fence without deleting them. One
the store committed retired them, and settles every request recorded before
its fence (`settle_backfill_discard_by_lineage`), so a leftover cannot later
delete the new lineage's progress. A retry that restarts from scratch discards BEFORE it walks, since a loss landing after the marker's acknowledgement
leaves a durable marker that nothing else removes. The writer says whether it
deleted (`DiscardReply`). A stale reply (a reset replaced the walk the
request was stamped for, so every page it published would be fenced) abandons
the attempt without recording it, and the next rescan plans again under the
current fence. A delete that failed still lets the retry walk from scratch:
holding the walk until a delete succeeds would withhold the scope's inventory
for as long as the store keeps refusing, and an enterprise user expects the
mail delivered. That retry is a replay, so its committed completion marker
settles the request (`settle_backfill_discard_by_proof`). A retry whose marker
never commits - withheld for open debt, never acknowledged, or refused by the
store - leaves the request outstanding after the retry settles, with consumer
permits answering `Superseded` until the subscriber gate's service or detach's
copy deletes, or the attachment ends. While a subscriber stays, nothing in the
attachment owns that residue; reopening the incarnation
for it was weighed and not built, because a reopen decided at `select` can
race the marker's own acknowledgement and delete the completion it commits. `select` prunes the entire state record, including settled state, of any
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
freshness claim in any case ("Inventory entries" ([stream.md](stream.md))).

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
backfill attempt on one scope (see "Lifecycle" ([lifecycle.md](lifecycle.md)) for the permit). The runner no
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
rather than only the partition that hit it. See "A barrier taints the walk" ([coverage.md](coverage.md)).

Before recording a batch barrier, the runner checks that its domain fits the
requested partition, including the UID message view and UIDVALIDITY where
applicable. An out-of-partition barrier terminates the walk with
`Internal(AccountContract)`. A user should only be blocked on inventory loss
within the requested partition. The runner also refuses a degraded batch
whose domain is unrelated to the requested partition before forwarding it.
This keeps repair debt attributable to the inventory the user can re-walk.

Contract-violation terminations from live changes drives use the same account
and scope generation fence as ordinary publications. A malformed batch or
checkpoint returned by an obsolete handle produces neither a termination
broadcast nor a recovery outcome for the replacement.

### Scope walk completion and admission owners

- `ScopeWalkDriver::completed` requires source exhaustion and folded outcomes,
  not merely eligibility to complete. Only one partition can await its outcome
  at a time. Open-page chunks are at least one page; `MoreBeyond` at
  `u32::MAX` ends the pass with the scope pending because no representable
  next window proves exhaustion.
- `BackfillBound::clone` shares account capacity and warning state. It stores
  no admission. Each `admit` returns an independent `BackfillAdmission` owner,
  consumed by `BackfillRunner::run_partition`; its permit follows the future
  through waits and drops on completion, refusal or cancellation.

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
`PendingCoverage` is the sole name for the publication ledger. Its guarded state separates `Claims` (pending claims,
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
too (see "Counter ownership" ([sync.md](../sync.md))).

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

# How the engine schedules work

The four-lane scheduler, the concurrency budget, and maintenance admission.

## Scheduler + budget

**`Scheduler`, `ConcurrencyBudget`, `SchedulerConfig`, `MutationConfig`,
`LiveSupersedes`, `BackfillCheckpointWriter` and `mutation::fanout` stay. Do not
delete them.** This is a library crate: its consumers are outside the workspace
by definition, so a workspace-wide grep establishes nothing about who uses a
published item. Where one of these reads as unfinished, the fix is to finish it
rather than drop the published surface. Removing a capability is the
repository owner's call; see the standing lessons in `AGENTS.md`.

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
gate does not mask a zero split by granting an extra permit. Its public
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

### Maintenance admission

`engine::maintenance::MaintenanceGate` holds a read-only `BoundaryView`: it
observes control requests without authority to overwrite a concurrent pause,
checkpoint request or Stop.
Maintenance admission releases its scheduler permit before waiting on the
control boundary after activity registration refuses. It also watches shutdown
and its own boundary while waiting, so a separate Stop cannot strand that wait.

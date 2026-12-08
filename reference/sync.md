# bifrost-sync reference

`bifrost-sync` is the sync engine: it attaches accounts, drives their change
and inventory streams, delivers batches to consumers, persists checkpoints,
and runs mutation campaigns. The engine uses `bifrost-types` for account
contracts and `bifrost-net-core` for shared bandwidth controls, and its normal
dependency graph is HTTP-free. Consumers wire one `Arc<dyn AccountFactory>`
per account. This page holds what every subsystem shares; each subsystem has
its own page under `reference/sync/`.

## Pages

The subsystem pages, one line each:

- [lifecycle.md](sync/lifecycle.md): attach, consumer controls, connection
  replacement, close and detach teardown
- [scheduling.md](sync/scheduling.md): the four-lane scheduler, concurrency
  budget and maintenance admission
- [stream.md](sync/stream.md): the change stream, acknowledgement outcomes,
  receiver membership, delivery close, the multiplexer and hydration
  passthrough
- [page-loss.md](sync/page-loss.md): page loss lanes, loss attribution and
  replay
- [backfill.md](sync/backfill.md): partitioned backfill, flow control and
  completion integrity
- [push.md](sync/push.md): push sessions, injected invalidations, the
  reconciler and push subscriptions
- [mutation.md](sync/mutation.md): the mutation pipeline, read-back guard and
  caller-version campaigns
- [coverage.md](sync/coverage.md): inventory coverage, the debt ledger,
  repair and compaction
- [rebaseline.md](sync/rebaseline.md): consumer rebaseline demands, topology
  markers and live delivery gaps
- [formats.md](sync/formats.md): cursor, ledger and acknowledgement token wire
  formats
- [checkpoint-store.md](sync/checkpoint-store.md): the `CheckpointStore`
  contract, authoritative reads and debt persistence
- [errors.md](sync/errors.md): engine errors, termination and warning
  dispatch, throttle observation
- [observability.md](sync/observability.md): spans, metrics and the file map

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
The full control contract is "Control" in
[lifecycle.md](sync/lifecycle.md).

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
act on the replacement (see "Push" in [push.md](sync/push.md)).
`SinkPush::Refused` returns the event for resubmission after pause or
saturation. Invalidations are retained as bounded intent and may widen into a
full reconcile; controls are handled synchronously and may overtake pending
invalidations. `AccountControl` reports capability changes, pause reasons, and
resume signals to the consumer. `PauseReason::TenantThrottle` is reserved and
has no producer. The engine honors tenant throttles through throttle holds.

A webhook receiver can call the sink inside its local tracing span. The
coalesced reconcile runs under the attachment's worker span and records
`follows_from` links to up to eight distinct contributing spans. The cap
applies even when hints widen to a full sweep or wait across merges. The
reconciler spends the links on the first dispatch attempt. Links use the local
tracing subscriber and do not depend on W3C propagation or affect delivery.

## Architecture

The engine owns one slot per attached account, with its workers, and a few
shared services, laid out as follows:

```text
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
configuration and connection identity remain in `types.rs`. How detach
retires the slot's writer, registrations, throttle handle and control channel
is "Attachment teardown ownership" in [lifecycle.md](sync/lifecycle.md).

The engine uses distinct names for three independent mechanisms:
`cursor::coverage::PublicationStream` keys publication supersession and
acknowledgement, `engine::backfill_bound::BackfillBound` waits for unread-page
capacity and manages scheduler admission, and `push::supervisor::PushSupervisor`
owns push sessions and their recovery. `control::DurableStream` keys durable
checkpoint snapshots by scope and partition. Scheduler lanes remain priority
queues; `bifrost_types::PushLane` and `PushLaneKind` identify protocol push
sessions. The backfill setting `BackfillConfig::lane_capacity` limits unread
pages, while `EngineConfig::lane_capacity` bounds each scheduler queue.

## Construction

`SyncEngine::builder(store)` and `SyncEngineBuilder::new(store)` require an
`Arc<DynCheckpointStore>`. Use durable storage to preserve sync progress across
restarts, as users expect. Pass `Arc::new(InMemoryCheckpointStore::new())`
explicitly when sync progress only needs to live in the current process.

The builder methods:

- `budget(ConcurrencyBudget)`: sets `EngineConfig::budget`.
- `config(EngineConfig)`: replaces the whole config.
- `with_bandwidth_registry(Arc<bifrost_net_core::BandwidthRegistry>)`, on the
  builder or engine, configures slot-owned payload budgets. Configure it before
  attaching accounts, using one registry across every Net and the IMAP factory.
  Each account has independent inbound and outbound budgets shared across its
  protocol legs. Without a registry, the engine only forwards caps to the
  account. The payload smoothing bound is defined in `reference/net.md`.
- `with_bandwidth_meter(Arc<bifrost_net_core::BandwidthMeter>)`: accepts
  `net.meter()` to share the HTTP counters with the engine and the IMAP
  factory. When unset, `Control::bandwidth_observed` returns 0 for every
  account.
- `build()`: validates the budget, constructs the scheduler with the
  configured lane capacity, and returns `SyncEngine`.

## Counter ownership

Engine ordering values have distinct opaque types with private representations.
There are no primitive conversions or mixed-type comparisons. Production code
obtains them from the owner; test-only fixture constructors are not published.
In particular a scope fence, a walk's loss watermark, a publication number,
a lifecycle epoch and an account generation cannot be substituted at a call.
How they are encoded on the wire is "Counter representation" in
[formats.md](sync/formats.md).

| Value | Owner and operations |
|---|---|
| `cursor::ScopeFence` | `PendingCoverage` burns exclusive bounds under its ledger lock, compares producer snapshots and tests whether a publication is excluded. Scope, account and backfill fences use the same bound semantics. `initial_fence` supplies the attach-time baseline. |
| `cursor::PublicationNumber` | `PendingCoverage` mints the compact identity carried by `AckToken`; display and ordering remain available, with segment extraction confined to coverage. |
| `cursor::UndeliveredMark` | `PendingCoverage` records scope-local losses and supplies walk snapshots; a walk compares those snapshots for completion. `PublicationReceipt::walk_watermark` carries this type. |
| `cursor::WalkGeneration` | `PendingCoverage::next_generation` issues coverage proof order. Claims, barriers, retained proofs, repair resolutions and discharge audits carry it throughout the writer path. Empty claims use the owner's initial baseline. The restored baseline is "Restored generation baseline" in [coverage.md](sync/coverage.md). |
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
notifications and control-boundary observations. Repair request correlation
uses its own process-wide counter in `repair`, returning the protocol
`RepairAttemptId`, separate from coverage proof generations. The counter
restarts with the process, and that is deliberate: an attempt id is matched
only inside the one repair pass that minted it (its `outstanding` map). The
ledger persists it solely as audit detail inside
`DischargeEvidence::RepairedAndPublished`, and neither the discharge
fingerprint (evidence kind only) nor any reader compares it across passes or
restarts. A reused value after a restart therefore cannot pair with a stale
attempt. If a durable reader ever keys on it, give it an identity that
survives a restart the way publication receipts carry a random issuer; a
process-local instance segment does not, since it restarts at zero too.

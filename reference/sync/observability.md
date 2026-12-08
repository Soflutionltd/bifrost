# Spans, metrics and the source layout

The engine's tracing spans, metric names, and the crate's file map.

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

Acknowledged backfill pages are counted from a delivery rank. A backfill publication minted while a numbered receiver is live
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
not what a certificate covered. The other candidate shapes each fail: a
per-walk ordinal with
a per-walk watermark (a late older-walk commit needs its walk's basis, and
keeping every walk is unbounded), persisting the basis in checkpoint metadata
(a store contract for a metric), per-partition counting (misses the
cross-partition prefix and the completion marker), and subtracting the loss
ledger (it counts disturbances, not pages). The rank is encoded in the ack
token (version 9). A rankless token forwarded through `ChangeDelivery::publish_backfill`
adds nothing when committed.

## File map

The crate's source layout, one line per module:

```text
crates/sync/src/
  lib.rs                  // public re-exports; AccountId/Priority/etc.
                          // from bifrost-types
  engine/
    mod.rs                // SyncEngine, SyncEngineBuilder, Drop;
                          // detach / reattach / shutdown;
                          // ack, debt,
                          // repair_debt, waive/block_obligation,
                          // release_barrier;
                          // account_changes_stream,
                          // account_control_stream, invalidation_sink,
                          // subscribe/unsubscribe_push,
                          // open_skipped_scopes (open-time skip lane),
                          // account_capabilities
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

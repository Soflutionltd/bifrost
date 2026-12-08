//! `SyncEngine` lifecycle.
//!
//! Holds an `Arc<dyn AccountFactory>` per attached account, drives one
//! multiplexer / backfill / push reconciler / mutation pipeline per
//! slot, and exposes the engine's public surface: `attach`, `detach`,
//! `account_changes_stream`, `bulk_*` campaign entry points, the
//! read-only hydration passthrough (`get_stream`, `message_hydrate`,
//! `open_blob`, `open_raw_rfc822`, ...), `invalidation_sink`.
//!
//! `SyncEngine` itself lives here, along with the builder, the slot
//! lifecycle (`detach`, `reattach`, `shutdown`), the consumer-facing ack
//! and debt surface, and `Drop`. Its remaining methods are split by
//! concern across sibling modules, each of which adds its own
//! `impl SyncEngine` block:
//!
//! - `attach` - scope discovery, cursor establishment, the worker spawn
//!   block, and the deferred-inventory worker.
//! - `backfill` - the backfill orchestrator: rescan, resume planning,
//!   and the per-partition walk.
//! - `writer` - the account's single durable writer and typed protocol handle.
//! - `teardown` - writer-last drains and bounded worker awaits.
//! - `supervisor` - the serial recovery and scope-lifecycle listener.
//! - `recovery` - directive dispatch, parked obligations and repair pacing.
//! - `reattach` - replacement open, staged cutover and cancellation guard.
//! - `establish` - shared cursor establishment and inventory fusion.
//! - `bulk` - the bulk mutation pipeline and its campaign entry points.
//! - `passthrough` - the read-only hydration and PIM forwarders.
//! - `context` - the account slot and its owned resources, which workers
//!   share.
//! - `lane` - the bounded backfill lane: producer-side flow control so a
//!   cold start has a separate budget within numbered delivery.
//!
//! Public entry points stay on `SyncEngine`; worker implementations own
//! their protocols and state beneath this module.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use crate::{AccountControl, InvalidationSink, PauseReason};
use arc_swap::ArcSwap;
use bifrost_types::{
    Account, AccountCapabilities, AccountError, AccountFactory, AccountFuture, AccountId,
    AccountStream, ChangeCursor, CursorEstablishment, CursorScope, DiagnosticText, EngineDirective,
    ErrorScope, InventoryPartition, ItemOutcome, MembershipScope, OpenedAccount, Priority,
    ReconcileAction, ReconcileAdvice, RecoveryClass, SkippedScope, SyncEvent,
};
#[cfg(test)]
use bifrost_types::{Checkpoint, PageBoundary};
use dashmap::DashMap;
use futures::stream::StreamExt;
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard, broadcast, mpsc, watch};
use tokio_util::sync::CancellationToken;

use crate::backfill::{BackfillRegistry, BackfillRunner, LiveSupersedes};
use crate::cancel::{Boundary, BoundaryRequest};
use crate::control::{SyncActivityGuard, SyncControl};
use crate::cursor::CursorRegistry;
use crate::cursor::PendingCoverage;
#[cfg(test)]
use crate::cursor::store::CheckpointTransition;
use crate::cursor::store::DynCheckpointStore;
use crate::delivery::{ChangeDelivery, EventScope};
use crate::error::Error;
use crate::multiplexer::{Multiplexer, MultiplexerHandle};
use crate::push::{InvalidationSinkInner, RegisteredSubscription, SubscriptionRegistry};
use crate::scheduler::{BudgetGate, ConcurrencyBudget, Scheduler};
use crate::types::{BackfillConfig, EngineConfig};
#[cfg(test)]
use tokio::sync::oneshot;
use writer::OperatorDecision;

/// Result of a bounded best-effort close. Callers own logging and lifecycle
/// cleanup; timing out drops only this close future, not their cleanup task.
enum CloseOutcome {
    Closed,
    Refused(AccountError),
    TimedOut,
    /// The provider's `close` panicked, while building its future, polling
    /// it, or being dropped at the timeout. Treated like a refusal: the
    /// handle is abandoned and the teardown carries on, so a provider bug
    /// cannot skip registry cleanup or strand the id's lifecycle reservation.
    Panicked,
}

async fn close_within(account: &dyn Account, timeout: Duration) -> CloseOutcome {
    match within_caught(timeout, || account.close()).await {
        Caught::Answered(Ok(())) => CloseOutcome::Closed,
        Caught::Answered(Err(error)) => CloseOutcome::Refused(error),
        Caught::TimedOut => CloseOutcome::TimedOut,
        Caught::Panicked => CloseOutcome::Panicked,
    }
}

/// A provider call run under a timeout with every panic it can raise
/// contained.
enum Caught<T> {
    Answered(T),
    TimedOut,
    Panicked,
}

/// Run `call` under `timeout`, catching a panic raised building its future,
/// polling it, or dropping it when the timeout fires. The timeout sits INSIDE
/// the caught block, because a provider future whose destructor panics would
/// otherwise unwind from the timeout's drop, outside any boundary.
async fn within_caught<F, Fut, T>(timeout: Duration, call: F) -> Caught<T>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = T>,
{
    use futures::FutureExt as _;
    let guarded =
        std::panic::AssertUnwindSafe(async move { tokio::time::timeout(timeout, call()).await })
            .catch_unwind();
    match guarded.await {
        Ok(Ok(answer)) => Caught::Answered(answer),
        Ok(Err(_)) => Caught::TimedOut,
        Err(_) => Caught::Panicked,
    }
}

mod attach;
mod backfill;
pub mod backfill_bound;
mod bulk;
mod context;
pub(crate) mod drive_start;
mod establish;
mod maintenance;
mod orphan_teardown;
mod passthrough;
mod reattach;
mod rebaseline;
mod recovery;
pub(crate) mod supervisor;
mod teardown;
pub mod writer;
pub use reattach::ReattachAttempt;
pub(crate) use recovery::DeferredSchemaReset;
pub(crate) use recovery::ResetCount;
use supervisor::{ReopenRequest, ReopenSender, Stamp, SupervisorRequest};
#[cfg(test)]
mod parking_tests;
#[cfg(test)]
mod rebaseline_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod topology_tests;

// Re-imported at the parent so every sibling module reaches them through
// its own `use super::*`, exactly as they reached each other while this
// was one file.
use attach::{discover_topology_from, link_discovered_memberships, wait_for_real_subscriber};
use backfill::{BackfillWiring, run_backfill_orchestrator};
use backfill_bound::BackfillBound;
use context::{AccountSlot, SlotContext, WorkerTask};
use reattach::{ReplacementOpen, accepted_push_scopes, open_replacement, reattach_account};
use teardown::{WriterWitness, await_ack_writer_until, await_worker_until, take_ack_writer};
use writer::{WriterHandle, WriterRequest, ack_writer};

use recovery::{
    DeferredScopeRepairs, RecoveryContext, RecoveryFollowUp, handle_account_error, log_open_skips,
};

#[cfg(test)]
mod reattach_tests;

/// Top-level engine.
pub struct SyncEngine {
    config: EngineConfig,
    checkpoints: Arc<DynCheckpointStore>,
    accounts: DashMap<AccountId, Arc<AccountSlot>>,
    backfill_registry: Arc<BackfillRegistry>,
    sink: Arc<InvalidationSinkInner>,
    scheduler: Scheduler,
    root_cancel: CancellationToken,
    /// Optional bandwidth meter wired through `bifrost-net-core`. When
    /// present, `attach` spawns a periodic bandwidth-feed task per
    /// account so `Control::bandwidth_observed` returns a real reading.
    bandwidth_meter: Option<Arc<bifrost_net_core::BandwidthMeter>>,
    bandwidth_registry: Option<Arc<bifrost_net_core::BandwidthRegistry>>,
    /// Per-account in-flight lifecycle guard, held for the whole of
    /// `attach` AND the whole of `detach`.
    ///
    /// Attach needs it because the existence check, `factory.open`, and
    /// the final slot insert span several awaits, so two concurrent
    /// attaches would otherwise both spawn workers. Detach needs it for
    /// the mirror-image reason: it removes the slot first but does its
    /// registry cleanup last, after three separately-clamped
    /// `detach_timeout` phases (worker awaits, ack-writer drain,
    /// `Account::close()`). An attach landing in
    /// that window sees no slot and no in-flight entry, installs fresh
    /// registrations, and then the still-running detach unregisters the
    /// NEW incarnation from the invalidation sink, the budget gate, the
    /// backfill registry, and the bandwidth
    /// meter. The result is an account that looks attached but silently
    /// drops every out-of-process push. Serializing the two is what
    /// makes the teardown's identity assumption true.
    lifecycle_inflight: Arc<AsyncMutex<std::collections::HashSet<AccountId>>>,
    /// Engine-wide throttle bucket, shared by every attached account
    /// so a `Budget` deadline recorded by one account pauses every
    /// sibling that declares the same budget. Recovery paths record; the per-scope poll
    /// loop and the push reconciler consult it before driving work.
    throttles: Arc<crate::throttle::ThrottleBucket>,
    /// Push-ask admission per account id, outliving attachments: an ask is
    /// never cancelled and can outlive the detach that abandoned it, so the
    /// next attachment of the same id must find its slot still held. One
    /// small entry per id ever attached, never removed: removing it on
    /// detach would hand a successor a fresh slot beside a live ask.
    push_admissions: DashMap<AccountId, Arc<crate::push::subscription::PushAskAdmission>>,
}

impl std::fmt::Debug for SyncEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncEngine")
            .field("attached_accounts", &self.accounts.len())
            .finish_non_exhaustive()
    }
}

/// Builder for `SyncEngine`. Lets the consumer pre-configure the
/// concurrency budget, checkpoint store, and tuning knobs before any
/// account is attached.
pub struct SyncEngineBuilder {
    config: EngineConfig,
    checkpoints: Arc<DynCheckpointStore>,
    bandwidth_meter: Option<Arc<bifrost_net_core::BandwidthMeter>>,
    bandwidth_registry: Option<Arc<bifrost_net_core::BandwidthRegistry>>,
}

impl SyncEngineBuilder {
    #[must_use]
    pub fn new(checkpoints: Arc<DynCheckpointStore>) -> Self {
        Self {
            config: EngineConfig::default(),
            checkpoints,
            bandwidth_meter: None,
            bandwidth_registry: None,
        }
    }

    #[must_use]
    pub fn budget(mut self, budget: ConcurrencyBudget) -> Self {
        self.config.budget = budget;
        self
    }

    #[must_use]
    pub fn config(mut self, config: EngineConfig) -> Self {
        self.config = config;
        self
    }

    /// Wire a `bifrost-net-core` `BandwidthMeter` so the engine can feed
    /// `Control::bandwidth_observed`. When this is unset,
    /// `bandwidth_observed` returns 0 for every account.
    #[must_use]
    pub fn with_bandwidth_meter(mut self, meter: Arc<bifrost_net_core::BandwidthMeter>) -> Self {
        self.bandwidth_meter = Some(meter);
        self
    }

    /// Share account payload budgets with every Net and protocol factory.
    #[must_use]
    pub fn with_bandwidth_registry(
        mut self,
        registry: Arc<bifrost_net_core::BandwidthRegistry>,
    ) -> Self {
        self.bandwidth_registry = Some(registry);
        self
    }

    pub fn build(self) -> Result<SyncEngine, Error> {
        self.config.budget.validate()?;
        let budget_gate = BudgetGate::new(self.config.budget);
        let scheduler = Scheduler::with_lane_capacity(
            self.config.scheduler,
            budget_gate,
            self.config.lane_capacity,
        );
        Ok(SyncEngine {
            config: self.config,
            checkpoints: self.checkpoints,
            accounts: DashMap::new(),
            backfill_registry: Arc::new(BackfillRegistry::new()),
            sink: Arc::new(InvalidationSinkInner::new()),
            scheduler,
            root_cancel: CancellationToken::new(),
            bandwidth_meter: self.bandwidth_meter,
            bandwidth_registry: self.bandwidth_registry,
            lifecycle_inflight: Arc::new(AsyncMutex::new(std::collections::HashSet::new())),
            throttles: Arc::new(crate::throttle::ThrottleBucket::new()),
            push_admissions: DashMap::new(),
        })
    }
}

enum InitialScope {
    Ready,
    DeferredInventory(DeferredInventory),
}

struct DeferredInventory {
    lane_generations: crate::ScopeGenerations,
    kind: DeferredKind,
    fence: crate::cursor::ScopeFence,
    epoch: crate::cursor::LifecycleEpoch,
}

enum DeferredKind {
    Start(CursorScope),
    Resume(ChangeCursor),
}

impl DeferredInventory {
    fn scope(&self) -> &CursorScope {
        match &self.kind {
            DeferredKind::Start(scope) => scope,
            DeferredKind::Resume(cursor) => &cursor.scope,
        }
    }
}

/// Whether an `establish_initial_cursor` failure is contained to the scope
/// that produced it, rather than a reason to fail the whole account attach.
///
/// The signal is the account layer's own derived `RecoveryClass`: a protocol
/// crate that classifies a failure as `DisableScope(_)` has already said the
/// scope is independently quarantinable (a revoked shared mailbox, an
/// unreadable public folder). The running path honors that through
/// `disable_scope`; this is the same rule applied at attach, where the loop
/// previously propagated every error and let one dead share take the primary
/// mailbox down with it.
///
/// Deliberately narrow: anything else (auth loss, transport failure, a
/// schema-incompatible cursor) still fails the attach, because those are not
/// scope-local facts.
///
/// Pure so the containment rule is unit-pinnable without an engine.
fn scope_local_establish_failure(error: &AccountError) -> bool {
    matches!(
        error.recovery(),
        RecoveryClass::Engine(EngineDirective::DisableScope(_))
    )
}

/// What a detach does beyond ending the attachment.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Departure {
    /// End the attachment; server-side push subscriptions are left alone.
    Detach,
    /// End the attachment and delete its server-side push subscriptions,
    /// inside the same slot-owned teardown (`detach_with_teardown`).
    DetachWithTeardown,
    /// End the attachment, delete its server-side push subscriptions exactly
    /// as `DetachWithTeardown` does, and tell the factory to forget what it
    /// retains for the id (`remove_account`). A user deleting an account
    /// expects nothing of it to keep running against the server, so removal
    /// has no push-preserving variant.
    Remove,
}

impl Departure {
    /// Whether the slot-owned teardown deletes server-side push
    /// subscriptions before closing.
    fn tears_down_push(self) -> bool {
        matches!(self, Self::DetachWithTeardown | Self::Remove)
    }
}

/// Aborts every drained worker if teardown unwinds before awaiting them, so
/// a panic in the teardown task cannot leave an old incarnation's workers -
/// its checkpoint writer above all - running after the id is released.
/// Aborting a task that already finished is a no-op, so the guard needs no
/// disarming on the ordinary path.
struct AbortOnDrop(Vec<tokio::task::AbortHandle>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        for handle in &self.0 {
            handle.abort();
        }
    }
}

/// What the teardown task hands its owner once `run` returns.
struct Departed {
    /// The reopen guard the close phase took, or `None` when a reattach held
    /// it past the budget. `remove_account` keeps it through its forget.
    reopen_guard: Option<tokio::sync::OwnedMutexGuard<()>>,
    /// The teardown's own outcome: after a normal `run`, the push phase's
    /// result (always `Ok` for a departure that does not tear push down);
    /// after a panicked `run`, `TeardownPanicked` for every departure.
    push: Result<(), Error>,
}

/// The push controls' wait for the reopen lock, bounded by the reopen step
/// budget. A detach ends it as `AccountNotAttached`; the budget running out
/// is `Error::AccountBusy`, returned before the call reads or takes any push
/// state, so it is distinguishable from every outcome after the lock (where
/// deletes or a create may already have begun). The post-lock shutdown checks
/// at both callers stay: a detach can win between the grant and the check.
async fn push_control_lock(slot: &AccountSlot) -> Result<tokio::sync::OwnedMutexGuard<()>, Error> {
    tokio::select! {
        biased;
        () = slot.shutdown.cancelled() => Err(Error::AccountNotAttached(slot.account_id.clone())),
        guard = tokio::time::timeout(
            slot.reopen_step_wait,
            Arc::clone(&slot.reopen_lock).lock_owned(),
        ) => guard.map_err(|_| Error::AccountBusy {
            account: slot.account_id.clone(),
        }),
    }
}

/// Run a factory's forget hook. A panicking hook is reported as an error
/// rather than taking the teardown task down, which would strand the id's
/// lifecycle reservation.
fn forget(factory: &dyn AccountFactory, account_id: &AccountId) -> Result<(), Error> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        factory.forget_account(account_id);
    }))
    .map_err(|_| Error::Other("account factory forget_account panicked".to_owned()))
}

/// Owns teardown independently of the caller's future. Users cancelling a
/// detach still expect the account to stop, and a later attach must not race
/// the old incarnation's writer, close or registry cleanup.
struct DetachingAccount {
    slot: Arc<AccountSlot>,
    teardown_writer: Option<WriterHandle>,
    /// The ack writer's task, taken out of `slot.workers` by the owner before
    /// `run` was spawned; see `WriterWitness`.
    ack_writer: Option<WriterWitness>,
    timeout: Duration,
    /// Delete the server-side push subscriptions before closing.
    teardown_push: bool,
    /// The push ingress whose sink route `detach` retired before removing
    /// the slot; closed by `begin` once the reconciler is told to stop.
    retired_ingress: Option<Arc<crate::push::PushIngress>>,
}

impl DetachingAccount {
    /// Synchronous teardown signals. `detach` calls this before spawning
    /// `run`, with no await after removing the slot, so a slot absent from
    /// the account map always has its departure sweep already inert.
    fn begin(&self) {
        let slot = &self.slot;
        // From here the departure sweep is inert: a consumer receiver dropped
        // anywhere in the teardown window behaves as one dropped after `detach`
        // returns. See `PendingCoverage::release_undelivered` for the ruling.
        // Through the delivery gate, so a sweep already running finishes -
        // discard request included - before the flag is observed.
        slot.delivery.begin_teardown(&slot.coverage);
        // Close consumer delivery independently of retained slot ownership.
        slot.delivery.close();
        // Ask running workers to checkpoint cleanly, then stop.
        slot.control.stop();
        // Seal the cutover before anything below can load `current`: a
        // reattach swaps only under this lock while it is unset, so whatever
        // `run` later loads is the account nobody else will close. The token
        // is cancelled after the seal is released, keeping its wakeups out of
        // the critical section. See `AccountSlot::cutover_sealed`.
        *slot
            .cutover_sealed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
        // Trip shutdown before awaiting workers. Some account-level
        // workers park on the shutdown token rather than the boundary
        // watch, so waiting first would always run to detach_timeout.
        slot.shutdown.cancel();
        // The ingress the retired sink route fed: closed only now, so its
        // wake reaches a reconciler that already sees the stop.
        if let Some(ingress) = &self.retired_ingress {
            ingress.close();
        }
        // And pulse the capacity wake, so a producer parked on the backfill
        // bound leaves through its shutdown arm at once. The cancel alone is
        // enough - the wait selects on the token - but a cold start parked at the
        // bound behind a consumer that stopped acknowledging is exactly the case
        // that would otherwise be awaited for the whole `detach_timeout` and then
        // aborted mid-partition, so it is worth being explicit about.
        slot.coverage.wake_capacity();
    }

    /// Returns the reopen guard the close phase took (`None` when a reattach
    /// held it past the budget; `remove_account` keeps it through its factory
    /// forget, so no reopen can slip between the two) and the push teardown's
    /// outcome.
    async fn run(self, account_id: &AccountId) -> Departed {
        let slot = &self.slot;
        let teardown_writer = self.teardown_writer;

        // Await spawned workers up to the configured timeout. Each
        // stored worker owns both its join and abort handles so a
        // timeout cannot detach a task and let it run forever.
        let timeout = self.timeout;
        let drained: Vec<WorkerTask> = {
            let mut workers = slot
                .workers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            workers.drain(..).collect()
        };
        // Held to the end of `run`, covering the worker being awaited and
        // the ack writer as well as the untried tail. The writer was taken out
        // of the list by the owner (by role, not spawn order), which observes
        // its exit after an abort.
        let _abort_on_unwind = AbortOnDrop(
            drained
                .iter()
                .map(|w| w.abort.clone())
                .chain(self.ack_writer.iter().map(|w| w.abort.clone()))
                .collect(),
        );
        // Wait for stream workers before the writer so final worker-held ack
        // sender clones can close naturally and the writer can drain
        // everything it received.
        let ack_worker = self.ack_writer.as_ref();
        let deadline = tokio::time::Instant::now() + timeout;
        for worker in drained {
            await_worker_until(deadline, worker, account_id).await;
        }
        // Every loss recorded during this attachment asked for that scope's
        // backfill rows to be dropped, and the walk drains those requests at its
        // own end - but the orchestrator returns on shutdown from INSIDE its
        // partition loop, so a detach between a loss and the end of the walk
        // never reaches that drain. The rows left behind point past the hole and
        // carry no marker above them: harmless for a `Fixed` plan, which re-walks
        // everything, and a permanent hole for `OpenPages`, which resumes from
        // them. This is the last moment the writer is still alive, so it is where
        // the outstanding requests are settled.
        //
        // What this drain settles is every loss recorded BEFORE teardown began.
        // A consumer receiver dropped after this point - during the drain, after
        // it, or after `detach` returns - records nothing: the departure sweep
        // went inert at `begin_teardown` above, because a loss it would record
        // here is one the writer can no longer act on, and the pages it would
        // be about are the consumer's by contract (delivered but unacknowledged
        // at detach is the consumer's to have persisted or to forfeit, exactly
        // as at a crash). Ruled 2026-09-06; the full reasoning and the cost of
        // the alternative are at `PendingCoverage::release_undelivered`.
        //
        // The writer phase - this drain and the writer await below - gets a FRESH
        // `detach_timeout` rather than the remainder of the worker deadline, for
        // the same reason `Account::close()` does. Detach is documented as "up to
        // `detach_timeout` of worker awaits PLUS the trailing phases", and a
        // single shared deadline silently zeroes whichever phase runs last: a
        // provider stream that neither yields nor ends parks a worker until the
        // deadline wherever its poll has no shutdown arm (the deferred-inventory
        // worker's membership refresh is one such poll), and the writer then reached `await_worker_until` with `remaining == 0`
        // and was aborted IMMEDIATELY, without draining. That is precisely the
        // "writer aborted with unpersisted work" outcome the two-phase ordering
        // and `take_ack_writer` exist to prevent, reached by a different route.
        // A straggler worker must not be able to spend the drain's budget.
        //
        // Four waits have separate budgets: workers, writer, reopen lock
        // and provider close. Repair cancellation also joins its children
        // before closing the provider, even if the worker deadline elapsed.
        //
        // Both awaits are clamped, like every other teardown step. A store whose
        // `delete_backfill` or `put_ledger` hangs must not hang `detach` with it;
        // the rows it leaves behind are the same rows an aborted writer would
        // have left.
        let writer_deadline = tokio::time::Instant::now() + timeout;
        if let Some(writer) = teardown_writer {
            // Copies, not a drain: the map keeps each request until the writer
            // settles it, so a reset queued ahead of a copy still carries the
            // loss, and the copy then arrives refused. A user whose folder
            // restarted after a page was lost expects the missing mail
            // replayed, whichever reached the writer first. A loss recorded
            // after this copy (an aborted worker mid-send, a queued writer
            // turn importing debt) is the writer's own last look to act on,
            // once its channel closes (`Writer::settle_final_discards`); these
            // copies remain the fallback when a consumer call holds that
            // channel open until the writer is aborted.
            for request in slot.coverage.outstanding_backfill_discards() {
                let scope = request.scope.clone();
                let recv =
                    match tokio::time::timeout_at(writer_deadline, writer.enqueue_discard(request))
                        .await
                    {
                        Ok(Ok(recv)) => recv,
                        // The writer is already gone: nothing left to settle to.
                        Ok(Err(_)) => break,
                        Err(_) => {
                            tracing::warn!(
                                target: "bifrost.sync.backfill",
                                account = ?account_id,
                                scope = ?scope,
                                "detach timeout reached before the writer accepted the discard \
                                 of a walk that lost pages; a later attach may resume past them"
                            );
                            break;
                        }
                    };
                match tokio::time::timeout_at(writer_deadline, recv).await {
                    Ok(Ok(Err(error))) => {
                        tracing::warn!(
                            target: "bifrost.sync.backfill",
                            account = ?account_id,
                            scope = ?scope,
                            error = %error,
                            "could not drop the backfill rows of a walk that lost pages before \
                             detaching; a later attach may resume past them"
                        );
                    }
                    Ok(_) => {}
                    Err(_) => {
                        tracing::warn!(
                            target: "bifrost.sync.backfill",
                            account = ?account_id,
                            scope = ?scope,
                            "detach timeout reached while the store dropped the backfill rows \
                             of a walk that lost pages; a later attach may resume past them"
                        );
                        break;
                    }
                }
            }
            // A live delivery gap detected before teardown whose demand the
            // repair worker (already stopped) never wrote: one level-triggered
            // writer turn records it, on the same budget. Departures during
            // teardown raise none (`PendingCoverage::receiver_departed`).
            if slot.coverage.has_delivery_gaps()
                && !matches!(
                    tokio::time::timeout_at(writer_deadline, writer.reevaluate_rebaseline()).await,
                    Ok(Ok(()))
                )
            {
                tracing::warn!(
                    target: "bifrost.sync.changes",
                    account = ?account_id,
                    "could not record the rebaseline owed for live data lost before \
                     detaching; the next attach recovers the durable live exposure markers"
                );
            }
        }
        // The writer drains on its OWN budget, and a writer that exhausts it is
        // answered explicitly rather than by falling through the generic
        // straggler path. The two situations differ: a worker aborted at the
        // worker deadline was asked to stop and would not, while a writer that
        // cannot finish draining inside a full fresh `detach_timeout` is either
        // blocked in the durable store or still waiting on its request channel.
        // The ENGINE's senders are all gone by then - every stream worker has
        // exited and the teardown sender was dropped above - and the published
        // `BackfillCheckpointWriter` holds the writer only weakly, so a helper the
        // consumer retains does not keep the channel open; only a consumer call
        // in flight at that moment does, for that call. Either way the
        // treatment is to abort (nothing else is available: the account is
        // gone, no caller can reach the writer for a retry, and holding the
        // teardown open longer only lengthens the bound above), but the LOG says
        // which requests are being forfeited, because the acknowledged work it
        // was carrying is exactly what the drain exists to persist, and an
        // operator seeing this line needs to know the account resumes from an
        // older checkpoint on the next attach. Redelivery, not loss - a
        // consumer's acknowledgement is durable only once the writer says so.
        if let Some(writer) = ack_worker {
            await_ack_writer_until(writer_deadline, writer, account_id).await;
        }

        // Serialize against a consumer-driven `reattach` and any committed
        // tail. The cutover seal already stopped further reset admission.
        // The writer drain above gave admitted resets its full budget, and
        // the task drops its sender before waiting for each reset reply.
        // Reattach holds this lock from its
        // open through the swap and the close of the account it replaced, so
        // taken here, around the load and the close, the two orderings are
        // both whole. A reattach already in flight finishes first, closing the
        // old account itself, and `current` is then its replacement, which this
        // closes. One that has not opened yet waits on the lock and then sees
        // the cancelled shutdown token and opens nothing. Loading `current`
        // without the lock let detach close the old account while a reattach
        // swapped in a replacement nobody would ever close, and then the
        // reattach closed the old account a second time.
        //
        // Clamped like every other await here, on a FRESH `detach_timeout`: a
        // reattach parked inside a provider open or establish must not hang
        // detach. On expiry the close proceeds without the lock, and the log
        // says so. Which account it closes is still exact: `begin` sealed the
        // cutover, so an overrunning reattach either swapped before the seal
        // (this loads its replacement, and it closes the old account) or is
        // refused and closes its own replacement. What the lock still orders
        // is push teardown, which is skipped and reported unconfirmed here.
        let reopen_guard =
            match tokio::time::timeout(self.timeout, Arc::clone(&slot.reopen_lock).lock_owned())
                .await
            {
                Ok(guard) => Some(guard),
                Err(_) => {
                    tracing::warn!(
                        target: "bifrost.sync.reopen",
                        account = ?account_id,
                        timeout = ?self.timeout,
                        "a reattach held the reopen lock past the detach timeout; closing the \
                         current account without waiting for it"
                    );
                    None
                }
            };
        let current = slot.current.load_full();
        let push = if self.teardown_push {
            teardown_push_subscriptions(
                slot,
                account_id,
                current.as_ref().as_ref(),
                reopen_guard.is_some(),
                timeout,
            )
            .await
        } else {
            Ok(())
        };
        // Clamped, like every other await in this teardown: a provider whose
        // `close()` never returns must not hang `detach` itself, which is the
        // one call a consumer has for getting rid of an account.
        //
        // The budget is a FRESH `detach_timeout` rather than the `deadline` the
        // worker awaits and the discard drain share, and that is deliberate.
        // Detach has always been "up to `detach_timeout` of worker awaits PLUS
        // `close()`", so sharing the deadline would silently take the close
        // budget away whenever a straggler worker had already spent it: a
        // perfectly healthy close needing one wire round trip would be reported
        // as hung and its connection abandoned, on a path where nothing was
        // wrong. The clamp exists to bound a hang, not to starve a slow close.
        //
        // What a timed-out close MEANS here is exactly what a FAILED close
        // already means, and that is the reason it is treated identically:
        // warn, and carry on to the registry cleanup with the handle dropped
        // alongside the slot. There is no third option available to it. The
        // slot left the engine account map before this task was spawned, so no caller
        // can reach the handle for a retry; `detach`'s contract does not report
        // close failure to its caller, since the account is gone either way;
        // and retaining the handle for a later attempt would mean keeping a
        // dead incarnation's connection reachable under an id a fresh `attach`
        // may already have claimed. Provider-side resources that a hung close
        // did not release are in the same position as those a failed close did
        // not release: the drop of the last `Arc<dyn Account>` is what is left,
        // and the log line is what tells an operator it happened. The two get
        // DISTINCT messages, because "the provider refused" and "the provider
        // never answered" want different follow-up.
        match close_within(current.as_ref().as_ref(), self.timeout).await {
            CloseOutcome::Closed => {}
            CloseOutcome::Refused(e) => {
                crate::recovery::observe_failure_throttles(&slot.throttles, account_id, &e);
                tracing::warn!(target: "bifrost.sync.changes", error=?e, "account close failed");
            }
            CloseOutcome::TimedOut => {
                tracing::warn!(
                    target: "bifrost.sync.changes",
                    account = ?account_id,
                    timeout = ?self.timeout,
                    "account close exceeded the detach timeout; abandoning the handle. \
                     Provider-side resources it holds are released only when the \
                     connection itself drops"
                );
            }
            CloseOutcome::Panicked => {
                tracing::error!(
                    target: "bifrost.sync.changes",
                    account = ?account_id,
                    "account close panicked; abandoning the handle and continuing teardown"
                );
            }
        }
        // Drop the push registry records for this incarnation.
        //
        // Nothing can reach them after this point - `unsubscribe_push`
        // rejects with `AccountNotAttached` and reattach only runs on an
        // attached slot - so leaving them behind does not preserve a
        // teardown opportunity. This registry belongs only to this attachment;
        // a later attach creates an independent registry. Drop unreachable
        // connection-local handles rather than retaining dead resources.
        //
        // This does NOT delete the server-side subscriptions. On a plain
        // `detach` that is the ruled contract (push may be left to queue for
        // a later start); a consumer that wants them gone says so with
        // `detach_with_teardown` or `remove_account`, which delete them in the
        // push phase above, or with `unsubscribe_push` before detaching.
        // Records still present after a plain detach mean none of those ran,
        // so the provider may hold live subscriptions until it expires them
        // on its own schedule (a provider's close can release some itself,
        // Graph's webhook rows among them, so "may"). It is reported rather
        // than silently absorbed, because it may be a consumer bug.
        //
        // On a departure that tears push down, the push phase took every
        // record it could act on, so anything here was left by a skipped
        // phase (a reattach held the reopen lock past the budget), which has
        // already warned and answered `PushTeardownUnconfirmed`; the
        // consumer-bug advice would be false there.
        let stranded = slot.subscriptions.take();
        if !stranded.is_empty() && !self.teardown_push {
            tracing::warn!(
                target: "bifrost.sync.push",
                account = ?account_id,
                count = stranded.len(),
                "detached with live push subscriptions still registered; the \
                 provider may keep delivering until they expire. Use \
                 SyncEngine::detach_with_teardown or remove_account, or call \
                 unsubscribe_push before detach, to delete them",
            );
        }
        // Workers were stopped at begin(), but provider teardown can still
        // return a 429 while we drain or close. An enterprise user reattaching
        // must honor that wait. Retire recording only now, before releasing
        // the reservation; later responses cannot extend a successor's holds.
        slot.throttles.retire();
        // Release while this attachment still holds the lifecycle reservation,
        // even when callers retain an Arc to the retired slot.
        drop(
            slot.registrations
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take(),
        );
        Departed { reopen_guard, push }
    }
}

/// Wait for the witness to observe the aborted writer's exit. The witness
/// only awaits the writer's join and publishes, so it can end without
/// observing the exit only when the runtime itself is shutting down, which
/// drops the writer's task too; there is then no successor to protect.
async fn await_writer_exit(witness: tokio::task::JoinHandle<()>) {
    if let Err(join) = witness.await {
        tracing::warn!(
            target: "bifrost.sync.changes",
            error = %join,
            "the ack writer's exit witness ended without observing the exit"
        );
    }
}

/// Answer a departure's caller and release its id, in the order the writer's
/// state allows. With the writer's exit already observed, the id is released
/// BEFORE answering, so a caller retrying at once does not race this tail.
/// With an aborted writer still to exit, the caller is answered first (the
/// detach bound is about the answer) and the id is released only after the
/// witness has seen the writer's future dropped; a same-id attach in between
/// gets `AccountAlreadyAttached`, which is true while the old writer drains.
///
/// The writer's state is read HERE, at the release, not when it was aborted:
/// a writer that exited during the forget or the lock wait in between needs
/// no join and must not cost an immediate retry a spurious refusal.
async fn answer_and_release(
    reply: tokio::sync::oneshot::Sender<Result<(), Error>>,
    result: Result<(), Error>,
    writer_pending: Option<(WriterWitness, tokio::task::JoinHandle<()>)>,
    lifecycle: &AsyncMutex<std::collections::HashSet<AccountId>>,
    account_id: &AccountId,
) {
    match writer_pending.filter(|(writer, _)| !writer.has_exited()) {
        None => {
            lifecycle.lock().await.remove(account_id);
            let _ = reply.send(result);
        }
        Some((_, witness)) => {
            let _ = reply.send(result);
            await_writer_exit(witness).await;
            lifecycle.lock().await.remove(account_id);
        }
    }
}

/// What the teardown owner still does when `run` panicked, before releasing
/// the id: the steps `run` ends with, all synchronous and all idempotent, so
/// repeating one `run` already reached is harmless. Workers `run` had drained
/// were aborted by its unwind guard; any still listed are aborted here.
fn salvage_after_panic(slot: &AccountSlot) {
    for worker in slot
        .workers
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .drain(..)
    {
        worker.abort.abort();
    }
    let stranded = slot.subscriptions.take();
    if !stranded.is_empty() {
        tracing::warn!(
            target: "bifrost.sync.push",
            count = stranded.len(),
            "panicked detach dropped live push subscription records; the provider \
             keeps delivering until they expire",
        );
    }
    slot.throttles.retire();
    drop(
        slot.registrations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take(),
    );
}

/// The push phase of `detach_with_teardown` and `remove_account`, run inside the slot-owned
/// teardown after `begin` sealed the registry and the close phase took the
/// reopen lock, and before the account is closed.
///
/// Running here rather than as an `unsubscribe_push` before `detach` is the
/// point. Composed as two calls, each looked the id up separately: a plain
/// detach could retire this slot while the unsubscribe was parked, a same-id
/// attach could install a successor, and the trailing detach then removed
/// the successor; and even alone, the unsubscribe released the reopen lock
/// before detach claimed the slot, so a subscribe or reattach could install
/// coverage in between that detach then stranded. Here the slot is already
/// claimed, `subscribe_push` and `unsubscribe_push` refuse once they see the
/// cancelled shutdown under the reopen lock, and every registry write is
/// sealed, so what the take below finds is everything this attachment still
/// owns. A racing reattach or subscribe that had to compensate for the seal
/// and could not confirm its delete counts its handle in the registry's
/// stranded tally, which is reported here rather than answered with `Ok`. A
/// dropped reattach's cleanup, which deletes outside the lock, is waited on
/// through the registry's pending push debt before the tally is read.
///
/// A reattach that held the reopen lock past the budget means the registry
/// and `current` may straddle its swap, so no delete is attempted: pairing a
/// handle with the wrong connection is a successful no-op on IMAP and JMAP.
/// Those records are dropped by the stranded-record take after close, and
/// the caller is told the teardown is unconfirmed - ALWAYS, even when the
/// registry looks empty, because whatever holds the lock may be a
/// `subscribe_push` still inside the provider call, whose handle has no row
/// yet and whose compensating delete may fail after this answers. The count
/// is then only what is known.
///
/// One fresh `detach_timeout` bounds the whole phase, a fifth budget on this
/// path only. A refusal does not stop the loop; the first provider refusal
/// is returned, and otherwise any delete that timed out, panicked or never
/// started is reported as `PushTeardownUnconfirmed`.
async fn teardown_push_subscriptions(
    slot: &AccountSlot,
    account_id: &AccountId,
    account: &dyn Account,
    holds_reopen_lock: bool,
    timeout: Duration,
) -> Result<(), Error> {
    if !holds_reopen_lock {
        let live = slot
            .subscriptions
            .snapshot()
            .iter()
            .filter(|record| !record.torn_down())
            .count();
        // Pending replacement debt is deliberately left out: without the lock
        // a live reattach may be between its `replace` and its `disarm`, so
        // the same handle would be both a row and a pending unit, and `known`
        // is promised as a lower bound.
        let unconfirmed = live + slot.subscriptions.debt().stranded;
        tracing::warn!(
            target: "bifrost.sync.push",
            account = ?account_id,
            unconfirmed,
            "a reattach held the reopen lock past the detach timeout; push \
             subscriptions are not torn down and the provider keeps them until \
             they expire"
        );
        return Err(Error::PushTeardownUnconfirmed {
            account: account_id.clone(),
            known: unconfirmed,
        });
    }
    let records = slot.subscriptions.take();
    let teardown = slot.subscriptions.teardown(account_id, &slot.throttles);
    let deadline = tokio::time::Instant::now() + timeout;
    let mut first_refusal = None;
    let mut unconfirmed = 0_usize;
    for record in &records {
        if tokio::time::Instant::now() >= deadline {
            unconfirmed += 1;
            continue;
        }
        let _topology = TopologyBump(&slot.push_topology_tx);
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        match within_caught(remaining, || teardown.delete(account, &record.handle)).await {
            Caught::Answered(Ok(())) => {}
            Caught::Answered(Err(refusal)) => {
                first_refusal.get_or_insert(refusal.error);
            }
            Caught::Panicked => {
                tracing::error!(
                    target: "bifrost.sync.push",
                    account = ?account_id,
                    "push unsubscribe panicked during detach; continuing teardown"
                );
                unconfirmed += 1;
            }
            Caught::TimedOut => unconfirmed += 1,
        }
    }
    // A dropped reattach's cleanup deletes its replacement handles without the
    // reopen lock, so it can still be settling them now that this phase holds
    // it. Wait for that debt within the phase's own budget: with the lock held
    // and the registry sealed no live reattach can add to it, so the set is
    // closed. One snapshot then counts both what the seal refused and what
    // is still unsettled at the deadline, which is unconfirmed by definition.
    // An ask still in flight, and one whose outcome is lost, are not handles
    // and are not counted in `known`, but the teardown cannot be certified
    // while either exists.
    let debt = slot.subscriptions.debt_settled_by(deadline).await;
    unconfirmed += debt.stranded + debt.pending;
    let uncertain_asks = debt.asks + debt.lost > 0;
    if unconfirmed > 0 || uncertain_asks {
        tracing::warn!(
            target: "bifrost.sync.push",
            account = ?account_id,
            unconfirmed,
            "detached with push subscription teardowns unconfirmed; the provider \
             keeps them until they expire"
        );
    }
    match first_refusal {
        Some(error) => Err(Error::Account(error)),
        None if unconfirmed > 0 || uncertain_asks => Err(Error::PushTeardownUnconfirmed {
            account: account_id.clone(),
            known: unconfirmed,
        }),
        None => Ok(()),
    }
}

/// What a batch of consumer-path push deletes settled to.
#[derive(Default)]
struct PushDeletes {
    /// The first provider refusal.
    first_refusal: Option<AccountError>,
    /// Deletes that timed out, panicked, or were never attempted before the
    /// deadline.
    unconfirmed: usize,
}

/// Delete push subscriptions taken out of the registry, on a task that owns
/// them AND the reopen guard their caller took, so the caller dropping its
/// future cannot lose a record mid-loop or release the lock while a delete
/// is still running.
///
/// Records leave the registry before their delete instead of being marked in
/// place, because the orphan retrier (which does not take the reopen lock)
/// and detach's own take would otherwise see, and race, records whose delete
/// is in flight. Ownership by the task is what replaces the registry's.
///
/// Every record is settled before the task ends: a confirmed delete retires
/// it; a refusal, a timeout, a panic, or a record the deadline left
/// unattempted is retained as an orphan, which the retrier retries, or - if a
/// detach has sealed the registry meanwhile - counted in its stranded tally,
/// which a `detach_with_teardown` reports. Holding the reopen lock is what
/// makes that tally complete before detach reads it.
///
/// `deadline` is absolute and computed by the caller before spawning, from
/// `close_wait` (which is `detach_timeout`): it bounds how long the task holds
/// the reopen lock, so a wedged provider delete does not hold off a reattach,
/// a subscribe, or a detach waiting on the lock, beyond one budget. The
/// provider may still complete a delete the engine stopped waiting for; the
/// retrier's redundant retry is the accepted cost.
fn spawn_push_deletes(
    slot: &AccountSlot,
    reopen_guard: tokio::sync::OwnedMutexGuard<()>,
    account: Arc<crate::types::Incarnation>,
    records: Vec<RegisteredSubscription>,
    deadline: tokio::time::Instant,
    span: tracing::Span,
) -> tokio::task::JoinHandle<PushDeletes> {
    let subscriptions = Arc::clone(&slot.subscriptions);
    let throttles = Arc::clone(&slot.throttles);
    let account_id = slot.account_id.clone();
    let topology = slot.push_topology_tx.clone();
    tokio::spawn(tracing::Instrument::instrument(
        bifrost_types::TraceContext::capture(async move {
            let _reopen_guard = reopen_guard;
            let teardown = subscriptions.teardown(&account_id, &throttles);
            let mut settled = PushDeletes::default();
            for record in records {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    settled.unconfirmed += 1;
                    teardown.retain_orphans(vec![record], 0);
                    continue;
                }
                let _topology = TopologyBump(&topology);
                let deleted = within_caught(remaining, || {
                    teardown.delete(account.as_ref().as_ref(), &record.handle)
                })
                .await;
                match deleted {
                    Caught::Answered(Ok(())) => subscriptions.remove_orphan(&record.handle),
                    Caught::Answered(Err(refusal)) => {
                        settled.first_refusal.get_or_insert(refusal.error);
                        teardown.retain_orphans(vec![record], 0);
                    }
                    Caught::TimedOut => {
                        settled.unconfirmed += 1;
                        teardown.retain_orphans(vec![record], 0);
                    }
                    Caught::Panicked => {
                        tracing::error!(
                            target: "bifrost.sync.push",
                            account = ?account_id,
                            "push unsubscribe panicked; retaining the handle for retry"
                        );
                        settled.unconfirmed += 1;
                        teardown.retain_orphans(vec![record], 0);
                    }
                }
            }
            tracing::Span::current().record(
                "outcome",
                if settled.first_refusal.is_some() || settled.unconfirmed != 0 {
                    "unconfirmed"
                } else {
                    "deleted"
                },
            );
            settled
        }),
        span,
    ))
}

fn call_span(slot: &AccountSlot, operation: &'static str) -> tracing::Span {
    let span = tracing::info_span!(
        target: "bifrost.sync.call",
        "bifrost.sync.call",
        account_id = %slot.account_id.0,
        attachment = slot.attachment,
        operation,
        wait_outcome = tracing::field::Empty,
    );
    // Support can correlate the user call with background work on the serving slot.
    span.follows_from(&slot.span);
    span
}

impl SyncEngine {
    /// Share account payload budgets with every Net and protocol factory.
    #[must_use]
    pub fn with_bandwidth_registry(
        mut self,
        registry: Arc<bifrost_net_core::BandwidthRegistry>,
    ) -> Self {
        self.bandwidth_registry = Some(registry);
        self
    }

    /// Select the store that will hold sync progress. Users expect that
    /// progress to survive restarts, so in-memory storage is an explicit choice.
    #[must_use]
    pub fn builder(checkpoints: Arc<DynCheckpointStore>) -> SyncEngineBuilder {
        SyncEngineBuilder::new(checkpoints)
    }

    fn slot(&self, account_id: &AccountId) -> Result<Arc<AccountSlot>, Error> {
        self.accounts
            .get(account_id)
            .map(|entry| Arc::clone(entry.value()))
            .ok_or_else(|| Error::AccountNotAttached(account_id.clone()))
    }

    /// Replace the scopes the user is viewing on the installed account.
    /// Pass an empty slice to clear the view. Newly viewed scopes with live
    /// poll tasks are offered an early turn under their usual admission and
    /// capacity checks. The call records interest synchronously and needs no
    /// Tokio runtime.
    ///
    /// `revision` is the topology the view was decided against
    /// ([`Self::topology`]). A replacement clears the view and publishes
    /// `AccountControl::Replaced`; a view naming an older revision, or one of
    /// an earlier attachment, is refused with [`Error::StaleTopology`] and
    /// changes nothing, because a folder name alone cannot establish
    /// continuity across replacement. An Outlook user whose folder stays open
    /// through a reconnect expects it to keep refreshing, so the consumer
    /// re-asserts the view on `Replaced`; a stale handler must not pin a
    /// reused scope id to a different folder.
    pub fn set_viewed_scopes(
        &self,
        account_id: &AccountId,
        revision: crate::TopologyRevision,
        scopes: &[CursorScope],
    ) -> Result<(), Error> {
        let slot = self.slot(account_id)?;
        let mut state = slot
            .viewed_scopes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.topology.revision != revision {
            return Err(Error::StaleTopology(account_id.clone()));
        }
        let viewed = &mut state.scopes;
        let current = slot.current.load_full();
        let mut next = HashMap::with_capacity(scopes.len());
        let mut wakes = Vec::new();
        for scope in scopes {
            let wake =
                crate::multiplexer::ScopeWake::capture(&slot.cursors, scope, current.generation());
            if next.insert(scope.clone(), wake.epoch).is_none()
                && viewed.get(scope) != Some(&wake.epoch)
            {
                wakes.push((scope, wake));
            }
        }
        current.as_ref().as_ref().set_viewed_scopes(scopes);
        *viewed = next;
        for (scope, wake) in wakes {
            wake.enqueue(&slot.scope_tokens, scope);
        }
        Ok(())
    }

    /// The scope topology of the installed incarnation as of its latest
    /// attach or replacement cutover, with the revision
    /// [`Self::set_viewed_scopes`] takes.
    pub fn topology(&self, account_id: &AccountId) -> Result<crate::AccountTopology, Error> {
        let slot = self.slot(account_id)?;
        let state = slot
            .viewed_scopes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(state.topology.clone())
    }

    /// Acknowledge a publication after committing its items to the consumer store.
    ///
    /// Acknowledging a token certifies that the account's shared consumer
    /// store durably reflects every data-bearing publication through and
    /// including the one that supplied the token, applied in numbered-stream
    /// order: additions, updates, removals, and the earlier pages that carried
    /// no checkpoint. A walk's `Done` token certifies the walk's preceding
    /// pages even when `Done` itself carries no rows. Committing several
    /// publications and acknowledging only the last checkpoint is supported;
    /// earlier pages need no acknowledgement of their own. The engine keeps no
    /// record of which checkpoint-free pages a consumer committed, so it
    /// cannot refuse an acknowledgement across a gap the consumer left: a
    /// consumer missing any part of that prefix must not acknowledge past it.
    /// Settlement is lane-specific: a token does not settle a sibling lane's
    /// checkpoint. Observer events are for observation only and certify
    /// nothing.
    ///
    /// Persist the token with that transaction using `encode_ack_token` when
    /// acknowledgement may need to replay after a writer restart.
    /// A checkpoint token from a prior attachment of the current lineage writes
    /// no position (a change token still contributes its debt, behind a reset
    /// or discard fence too): it answers `Withheld(Unvouchable)`, and the store keeps
    /// whatever position the current attachment holds.
    /// An unversioned position is also withheld with its admissible debt
    /// persisted.
    /// The result distinguishes a durable checkpoint, a withheld checkpoint
    /// with its refusal reason, and a checkpoint-free repair acceptance.
    /// Rejected tokens and failed persistence have distinct error variants.
    pub async fn ack(
        &self,
        account_id: &AccountId,
        token: crate::cursor::AckToken,
    ) -> Result<crate::AckOutcome, Error> {
        let tx = self.slot(account_id)?.writer();
        tx.ack(token).await
    }

    /// Acknowledge a destructive Topology marker (`Change::Rebaseline(
    /// Rebaseline::Topology { demand: Some(_), .. })`) once the consumer has
    /// committed, at the marker's stream position, every removal its
    /// evidence authorizes, with `TopologyVerdict::Reconciled` if it holds no
    /// scope the evidence leaves `Unknown`, else `Unresolved`. The token is
    /// [`crate::delivery::MultiplexerEvent::topology_token`]. One logical projection per
    /// account: an acknowledgement from any receiver answers for all.
    ///
    /// A token for an issuance that is no longer current settles nothing and
    /// answers [`crate::TopologyAckOutcome::Stale`]; the stream carries the
    /// current marker. A later `Reconciled` for the same issuance may follow
    /// an `Unresolved`.
    pub async fn ack_topology(
        &self,
        account_id: &AccountId,
        token: crate::TopologyToken,
        verdict: bifrost_types::TopologyVerdict,
    ) -> Result<crate::TopologyAckOutcome, Error> {
        self.slot(account_id)?
            .writer()
            .ack_topology(token, verdict)
            .await
    }

    /// Read the attached writer's change cursor and its lane generation
    /// together before starting a custom change producer.
    pub async fn read_change_lane(
        &self,
        account_id: &AccountId,
        scope: CursorScope,
    ) -> Result<crate::ChangeLaneRead, Error> {
        self.slot(account_id)?
            .writer()
            .read_change_lane(scope)
            .await
    }

    /// Build the published backfill checkpoint helper for ONE backfill attempt
    /// on `scope`, on this account's single durable writer, together with the
    /// scope's resume position. The helper cannot race the acknowledgement
    /// ledger.
    ///
    /// Build it before reading or starting the work whose positions it will
    /// record, and start from the position returned here: both come from one
    /// writer turn, so the helper is never newer than the rows the attempt
    /// extends. A reset that deletes those rows afterwards revokes the helper
    /// the moment the reset is admitted, even if its delete then fails, and
    /// its writes then answer `Error::Superseded`. A helper built AFTER
    /// such a reset for work begun before it cannot be told apart from fresh
    /// work; that ordering is the caller's to keep.
    ///
    /// The helper does not keep the account's writer alive. Once `detach` or
    /// `remove_account` claims the account its writes answer
    /// `Error::ShuttingDown`, and retaining one costs the detach nothing.
    pub async fn backfill_checkpoint_writer(
        &self,
        account_id: &AccountId,
        scope: CursorScope,
    ) -> Result<
        (
            crate::backfill::BackfillCheckpointWriter,
            Option<bifrost_types::BackfillCheckpoint>,
        ),
        Error,
    > {
        let slot = self.slot(account_id)?;
        slot.writer()
            .backfill_checkpoint_writer_until(scope, Some(slot.shutdown.clone()))
            .await
    }

    /// Everything this account still owes: obligations no walk has resolved and
    /// regions its cursor cannot cross.
    /// Error evidence is retained as `crate::cursor::ErrorDigest`: classification,
    /// scope, operation, provider, protocol and user-safe diagnostics, without live recovery advice.
    /// Support-only text requires `debt_support_consented`.
    ///
    /// The enumeration surface. `get_backfill` cannot serve it - that returns
    /// one selected row, so it could never list what a scope owes across all
    /// its partitions - and durable debt nothing can list is only half a fix.
    pub async fn debt(&self, account_id: &AccountId) -> Result<crate::cursor::DebtLedger, Error> {
        self.debt_support_consented(account_id)
            .await
            .map(crate::cursor::DebtLedger::without_support_text)
    }

    /// List outstanding consumer rebaseline obligations for this account.
    /// Detached accounts expose their last durable ledger, including staged
    /// demands pending recovery when the next attachment loads it.
    pub async fn rebaseline_demands(
        &self,
        account_id: &AccountId,
    ) -> Result<Vec<crate::RebaselineDemand>, Error> {
        self.debt_support_consented(account_id)
            .await
            .map(|ledger| ledger.rebaseline_demands().to_vec())
    }

    /// Full historical debt diagnostics, including support-only free text.
    /// Call only after obtaining the user's consent to a support export.
    /// No cause chain or live recovery advice is reconstructed.
    pub async fn debt_support_consented(
        &self,
        account_id: &AccountId,
    ) -> Result<crate::cursor::DebtLedger, Error> {
        // A user inspecting debt must see obligations even when persistence failed.
        // Detached accounts have no writer and expose their durable snapshot.
        let tx = self.accounts.get(account_id).map(|slot| slot.writer());
        if let Some(tx) = tx {
            tx.get_ledger().await
        } else {
            self.checkpoints.get_ledger(account_id).await
        }
    }

    /// Run one repair pass over this account's open coverage debt.
    ///
    /// Asks the account to re-read what an enumeration could not represent,
    /// publishes recovered ids as ordinary `Created` signals, and discharges a
    /// recovery only once the consumer durably acknowledges the batch that
    /// carried it. Returns how many requested sightings the pass closed or
    /// replaced, from the writer's verdicts: refused and stale results count
    /// nothing, and resolutions waiting for the consumer's acknowledgement
    /// apply then, if still bound, and are not counted (see
    /// [`crate::run_repair_pass`]).
    ///
    /// Skips anything waived, operator-blocked, or lacking a repair
    /// descriptor. That last case is every barrier, by construction: no
    /// checkpoint advanced past a barrier, so it is blocked progress rather
    /// than debt, and its only terminal state is [`Self::waive_obligation`].
    ///
    /// Deliberately caller-driven rather than scheduled. Repair is remote work
    /// against an account that may be throttled, paused, or degraded, and the
    /// consumer is better placed than the engine to decide when to spend that
    /// budget. The cost: a consumer that never calls this keeps its debt
    /// forever. Ruled 2026-10-03 to stay caller-driven until a consumer wires
    /// it. This door still respects pause/checkpoint boundaries (it waits for
    /// them to lift, as a bulk campaign does, refusing only on `Stop` or
    /// shutdown), scheduler admission and provider throttle holds. A scheduled lane must also respect
    /// `OperatorBlocked` without re-arming it on a timer.
    pub async fn repair_debt(
        &self,
        account_id: &AccountId,
        max_requests: usize,
    ) -> Result<usize, Error> {
        let slot = self
            .accounts
            .get(account_id)
            .map(|slot| Arc::clone(slot.value()))
            .ok_or_else(|| Error::AccountNotAttached(account_id.clone()))?;
        let writer_tx = slot.writer();
        let gate = maintenance::MaintenanceGate {
            control: &slot.control,
            scheduler: &slot.scheduler,
            current: &slot.current,
            throttles: &slot.throttles,
            account_id,
            shutdown: &slot.shutdown,
            boundary: slot.boundary.subscribe(),
            // Caller-driven: wait out a pause or checkpoint barrier.
            wait_for_run: true,
        };
        let (account, _activity, admission, ledger) = loop {
            let ledger = writer_tx.get_ledger().await?;
            if max_requests == 0 || ledger.repairable().next().is_none() {
                return Ok(0);
            }
            let scopes = ledger
                .repairable()
                .take(max_requests)
                .map(|entry| entry.domain.scope.clone())
                .collect::<Vec<_>>();
            let (_account, activity, admission) = gate.acquire(&scopes).await?;
            // The writer read is another internal wait. Its answer may name
            // different scopes, and a reopen or hold may have landed meanwhile.
            let ledger = writer_tx.get_ledger().await?;
            let scopes = ledger
                .repairable()
                .take(max_requests)
                .map(|entry| entry.domain.scope.clone())
                .collect::<Vec<_>>();
            let checked = slot.drive_start(account_id).recheck(|account| {
                scopes
                    .iter()
                    .flat_map(|scope| {
                        crate::throttle::declared_keys(
                            account,
                            account_id,
                            bifrost_types::ThrottleWork::Scope(scope),
                        )
                    })
                    .collect()
            });
            match checked {
                Ok(account) => break (account, activity, admission, ledger),
                Err(drive_start::StartRefused::ShuttingDown) => return Err(Error::ShuttingDown),
                Err(drive_start::StartRefused::Paused) => {
                    drop(admission);
                    drop(activity);
                    continue;
                }
                Err(drive_start::StartRefused::Held { until, .. }) => {
                    drop(admission);
                    drop(activity);
                    tokio::select! {
                        () = slot.shutdown.cancelled() => return Err(Error::ShuttingDown),
                        () = tokio::time::sleep_until(until) => {}
                    }
                }
            }
        };
        let observe = |error: &AccountError| {
            crate::recovery::observe_failure_throttles(&slot.throttles, account_id, error);
        };
        let writer = writer_tx.clone();
        tokio::select! {
            biased;
            () = slot.shutdown.cancelled() => Err(Error::ShuttingDown),
            result = crate::repair::run_repair_pass_observed(
                account.as_ref().as_ref(), account_id, &ledger,
                Some(&slot.delivery), &writer, max_requests,
                Some(&observe),
                Some((admission, &slot.control)),
            ) => result,
        }
    }

    /// Accept the loss at `key`, permanently and on the record.
    ///
    /// The ONLY route to abandonment, and it is deliberately reachable only
    /// from an operator. A retry budget running out is evidence that automatic
    /// work is not helping, which is `OperatorBlocked` - it is not a decision
    /// about what loss is acceptable, and the account layer classifies
    /// evidence rather than choosing the user's policy.
    ///
    /// Changes POLICY only. The obligation stays `Unresolved` forever, because
    /// nothing was ever proved about it; what changes is that it stops blocking
    /// automatic backfill completion. An audit can therefore always tell proved
    /// coverage from loss somebody agreed to live with.
    ///
    /// Targets ONE occurrence, by the key from [`Self::debt`]. Waiving a
    /// failure CLASS - "this scope has id-less values" - would authorize every
    /// future instance sight unseen, which is a far larger decision than
    /// accepting a gap you can see.
    ///
    /// Returns whether anything matched `key`.
    pub async fn waive_obligation(
        &self,
        account_id: &AccountId,
        key: bifrost_types::ObligationKey,
        operator: String,
    ) -> Result<bool, Error> {
        self.operator_decision(
            account_id,
            key,
            OperatorDecision::Waive {
                by: operator,
                at_unix_seconds: jiff::Timestamp::now().as_second(),
            },
        )
        .await
    }

    /// Stop retrying `key` automatically WITHOUT accepting the loss.
    ///
    /// Stays visible, stays blocking, stays manually retryable. The honest
    /// state for "this is not working and someone needs to look at it".
    pub async fn block_obligation(
        &self,
        account_id: &AccountId,
        key: bifrost_types::ObligationKey,
    ) -> Result<bool, Error> {
        self.operator_decision(account_id, key, OperatorDecision::Block)
            .await
    }

    /// Lift a [`Self::block_obligation`] on the barrier at `key` WITHOUT
    /// accepting the loss: the incident returns to undecided, so the scope's
    /// orchestrated backfill stops parking on it and may walk again.
    ///
    /// For a wall whose region may have vanished since the block (deleted
    /// mail, ids re-minted by a schema reset), where waiving would declare a
    /// loss nobody has seen. The incident still withholds completion until a
    /// covering proof removes it or an operator waives it; a walk that hits
    /// the same wall again records it as undecided, and the operator may block
    /// or waive again. A waiver is never revoked, and a same-key debt entry is
    /// untouched.
    ///
    /// Returns `true` only when a blocked barrier incident durably changed;
    /// an unknown key, an undecided or waived incident, or a key naming only a
    /// debt entry answer `false` with no write.
    pub async fn release_barrier(
        &self,
        account_id: &AccountId,
        key: bifrost_types::ObligationKey,
    ) -> Result<bool, Error> {
        self.operator_decision(account_id, key, OperatorDecision::Release)
            .await
    }

    async fn operator_decision(
        &self,
        account_id: &AccountId,
        key: bifrost_types::ObligationKey,
        decision: OperatorDecision,
    ) -> Result<bool, Error> {
        // Through the account's single writer like every other durable
        // mutation: an operator decision races acknowledged checkpoints for the
        // same ledger, and serializing them is what makes a compare-and-swap on
        // the store unnecessary.
        let tx = self.slot(account_id)?.writer();
        tx.operator_decision(key, decision).await
    }

    /// Explicitly shutdown the engine. Cancels the engine root token FIRST,
    /// then detaches every attached account in turn, each on its own per-phase
    /// `EngineConfig::detach_timeout` budgets (see [`Self::detach`]). Strongly
    /// preferred over relying on `Drop`, which can only fire a best-effort
    /// cancel.
    ///
    /// Cancel-first REQUESTS cancellation for every account before any cleanup
    /// begins. It does not establish quiescence, and must not be read as one:
    /// see the comment on the cancel below for what does and does not respond
    /// promptly. The bound is `N` worst-case detaches plus overhead for `N`
    /// accounts.
    pub async fn shutdown(self) -> Result<(), Error> {
        // Cancel the engine root BEFORE the sequential cleanup, not after it.
        //
        // Every slot's shutdown token is a child of this one (`engine/attach.rs`),
        // so this trips the same token `DetachingAccount::begin` cancels per account - only
        // earlier, and for all accounts at once. Cancelling afterwards meant the
        // LAST account of N was still fully operational (polling, publishing,
        // writing) for up to `N - 1` worst-case detaches after the consumer
        // called `shutdown`: a caller that believes it has stopped the engine
        // has in fact only started a queue whose tail is still working.
        //
        // What this DOES claim: cancellation is requested for every account
        // before cleanup begins. It does NOT claim publication has stopped.
        //
        // Respond promptly: the control applier, the bandwidth feed, the push
        // lane supervisor (which then drains its sessions within its
        // `drain_bound`), the multiplexer main loop, the push reconciler, and
        // backfill and deferred inventory while in their subscriber / pause /
        // throttle / capacity / admission waits.
        //
        // Two of the three provider-stream reads now stop at their next poll
        // boundary, and they answer DIFFERENT signals, which matters here.
        // `BackfillRunner::run_partition` selects this token directly (through
        // its `BackfillBound`) and returns `Error::ShuttingDown`, which withholds
        // both the partition outcome and the scope completion marker.
        // `drive_changes_stream` selects the account BOUNDARY, not this token,
        // so it stops when that account's own `detach` publishes `Stop` - which
        // for a later account in this loop is some time after this cancel. Its
        // poll task additionally selects this token around the whole drive. In
        // both cases cancellation declines to read ANOTHER event; it never
        // interrupts the processing or publication of an event the stream has
        // already returned.
        //
        // Do NOT: `InventoryFusion::run_stream` still does not select on
        // cancellation while reading its provider stream, so a wedged fusion
        // stream keeps its worker alive until teardown aborts it at the
        // deadline. And the push reconciler holds no per-scope token, so a
        // scope deleted while one of its drives is stalled waits for the
        // boundary rather than for the deletion.
        //
        // The reopen listener is BOTH, depending on what it is doing. Idle, its
        // select covers the wait for the next request and it exits at once. Once
        // it has entered `handle_account_error` it does not: the recovery
        // backoffs and the replacement-open boundaries check the token, but the
        // provider calls, writer requests, scope re-establishment and membership
        // discovery it awaits do not, so a wedged provider operation keeps that
        // worker alive until its own account reaches its worker deadline.
        //
        // One consumer-visible asymmetry worth stating, because it is the one a
        // caller can actually observe: a bulk mutation campaign selects on this
        // token and fails with `Error::ShuttingDown` the moment it fires, even
        // for an account whose detach is several budgets away - while during that
        // same window the account is still discoverable, still hands out change
        // receivers, and still accepts acknowledgements through its writer. So
        // shutdown closes the mutation surface first and the read surfaces last.
        //
        // A strict publication cutoff is a separate, deliberate change and is
        // not what this is.
        //
        // Detach stays SEQUENTIAL. Cancel-first already lets the cooperative
        // workers across all accounts wind down concurrently; sequential cleanup
        // then limits the overlap of discard processing and provider closes
        // without changing failure attribution, and a dying process is the wrong
        // place to introduce fan-out.
        self.root_cancel.cancel();
        let ids: Vec<AccountId> = self.accounts.iter().map(|r| r.key().clone()).collect();
        for id in ids {
            // Best-effort: any detach error is logged but does not
            // prevent shutting the remaining accounts down.
            if let Err(e) = self.detach(&id).await {
                tracing::warn!(
                    target: "bifrost.sync.changes",
                    account = ?id,
                    error = %e,
                    "detach during shutdown failed"
                );
            }
        }
        Ok(())
    }

    /// Detach an account. Publishes `Stop`, cancels the slot and gives each
    /// phase its own `detach_timeout`: worker exit, ack writer drain, reopen
    /// lock wait and provider close. Repair attempts are cancelled and joined
    /// before provider close, even if their worker's deadline has elapsed.
    /// Detach removes engine registrations. It does not wait for a
    /// consumer-acked safe boundary and does not destroy server-side
    /// push subscriptions; call [`Self::unsubscribe_push`] first for that,
    /// or [`Self::detach_with_teardown`] to do both in one step
    /// ([`Self::remove_account`] does too, for an account deleted for good).
    ///
    /// Cancellation leaves teardown running in an owned task, retaining the
    /// lifecycle reservation until registry cleanup completes. This requires
    /// the Tokio runtime to remain alive.
    ///
    /// Detach is the LAST point at which that call is possible: it drops
    /// this incarnation's push registry records, and afterwards
    /// `unsubscribe_push` rejects with `AccountNotAttached`. Records still
    /// present at detach are logged as stranded rather than torn down,
    /// because the contract places the teardown decision with the
    /// consumer. Push delivers to a consumer-owned endpoint, so an app
    /// that wants events to queue while it is down is a legitimate
    /// pattern that unconditional teardown would break silently.
    pub async fn detach(&self, account_id: &AccountId) -> Result<(), Error> {
        self.detach_as(account_id, Departure::Detach).await
    }

    /// Remove an account for good: detach it, then tell its factory to
    /// release what it retains for the id across opens
    /// ([`AccountFactory::forget_account`]; JMAP's refusal history is the
    /// case that motivated it).
    ///
    /// This is the door for a user deleting the account. Plain [`Self::detach`]
    /// and [`Self::reattach`] keep that state on purpose, because a user who
    /// reconnects expects the client to remember what it learned about the
    /// server, and a user who removes the account expects nothing of it to
    /// survive into a later account under the same id.
    ///
    /// Unlike `detach`, removal deletes the account's server-side push
    /// subscriptions, in the same slot-owned push phase as
    /// [`Self::detach_with_teardown`] (under the reopen lock, before the
    /// close), and with the same outcomes: the first provider refusal is
    /// `Error::Account`, an unconfirmed teardown is
    /// `Error::PushTeardownUnconfirmed`. The account is removed, and the
    /// factory forgets it, whatever the push phase answered; a push error
    /// wins over a forget failure, which is then logged. A reattach holding
    /// the reopen lock past the close phase's budget skips the deletes and
    /// always reports `PushTeardownUnconfirmed`: the further lock wait below
    /// serves only the forget, since the account is closed by then. The path
    /// is bounded like `detach_with_teardown`, plus that further wait.
    ///
    /// The forget runs inside the owned teardown task, before the id's
    /// lifecycle reservation is released, holding the reopen lock the close
    /// phase took, so neither a stale reattach nor a same-id attach can see
    /// the old state, and dropping this future cannot lose it. Ordinarily it
    /// completes before this returns. Only when a reattach still holds the
    /// reopen lock after a further `detach_timeout` does this return the
    /// detach result early: the forget then runs when that reopen yields,
    /// with the id still reserved (a same-id attach is refused as for an
    /// in-flight detach), and only if the runtime is alive by then.
    ///
    /// `AccountNotAttached` forgets nothing, because the engine no longer
    /// holds a factory for the id. After a plain detach or a failed attach,
    /// call `forget_account` on the factory the consumer retains.
    pub async fn remove_account(&self, account_id: &AccountId) -> Result<(), Error> {
        self.detach_as(account_id, Departure::Remove).await
    }

    async fn detach_as(&self, account_id: &AccountId, departure: Departure) -> Result<(), Error> {
        // Claim the lifecycle guard and remove the slot under the same
        // lock, so an `attach` cannot slip into the teardown window
        // below and have its brand-new registrations unregistered by
        // this call's tail. A concurrent attach or detach already owns
        // the transition: for an in-flight attach the slot is not
        // installed yet, and for an in-flight detach it is already
        // gone, so `AccountNotAttached` is the honest answer either way.
        let slot = {
            let mut guard = self.lifecycle_inflight.lock().await;
            if guard.contains(account_id) || !self.accounts.contains_key(account_id) {
                return Err(Error::AccountNotAttached(account_id.clone()));
            }
            // Consumer push admission ends BEFORE the slot leaves the map:
            // an account no longer listed as attached must not answer a push
            // `Accepted` for an invalidation its stopping reconciler never
            // acts on, or queue a directive its listener never reads. The
            // reservation held here means the route is this attachment's,
            // never a successor's. Its ingress is closed by `begin`, after
            // the reconciler has been told to stop.
            let retired_ingress = self.sink.retire_route(account_id);
            let Some((_, slot)) = self.accounts.remove(account_id) else {
                return Err(Error::AccountNotAttached(account_id.clone()));
            };
            guard.insert(account_id.clone());
            (slot, retired_ingress)
        };
        let (slot, retired_ingress) = slot;
        // No await between claiming the reservation and spawning its owner:
        // even a caller dropped before the task's first poll cannot strand it.
        let timeout = self.config.detach_timeout;
        let factory = Arc::clone(&slot.factory);
        let reopen_lock = Arc::clone(&slot.reopen_lock);
        let salvage_slot = Arc::clone(&slot);
        let owned_writer = take_ack_writer(
            &mut slot
                .workers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
        .map(WriterWitness::spawn);
        // The departing attachment's own span, taken from the removed slot.
        let span = slot.span.clone();
        let teardown = DetachingAccount {
            teardown_writer: slot.take_writer(),
            ack_writer: owned_writer.as_ref().map(|(writer, _)| writer.clone()),
            slot,
            timeout,
            teardown_push: departure.tears_down_push(),
            retired_ingress,
        };
        teardown.begin();
        let lifecycle = Arc::clone(&self.lifecycle_inflight);
        let account_id = account_id.clone();
        let (reply, answer) = tokio::sync::oneshot::channel();
        // Dropping the answer only detaches the task. The reservation is
        // released after ALL teardown, including when this final wait is cancelled.
        // The task owns only the factory and the reopen lock past `run`, so a
        // deferred forget does not pin the retired slot.
        tokio::spawn(tracing::Instrument::instrument(
            bifrost_types::TraceContext::capture(async move {
                // `run` executes on its own task so that a panic in it ends that
                // task rather than this one: this owner then still releases the
                // reservation. Provider calls inside `run` are already contained
                // where they are made, so what reaches here is an engine bug; a
                // user who can never re-add the account until the app restarts is
                // the worse outcome than the residue salvage cannot reach.
                let run_account_id = account_id.clone();
                let departed = match tokio::spawn(tracing::Instrument::in_current_span(
                    bifrost_types::TraceContext::capture(async move {
                        teardown.run(&run_account_id).await
                    }),
                ))
                .await
                {
                    Ok(departed) => {
                        drop(salvage_slot);
                        departed
                    }
                    Err(join) => {
                        tracing::error!(
                            target: "bifrost.sync.changes",
                            account = ?account_id,
                            error = %join,
                            "detach teardown panicked; salvaging the slot and releasing the id"
                        );
                        salvage_after_panic(&salvage_slot);
                        drop(salvage_slot);
                        Departed {
                            reopen_guard: None,
                            push: Err(Error::TeardownPanicked(account_id.clone())),
                        }
                    }
                };
                let Departed {
                    reopen_guard: guard,
                    push,
                } = departed;
                // An ack writer whose exit has not been observed - aborted on its
                // budget, or still running because `run` unwound before its phase -
                // is aborted here (a no-op for one that already finished) and its
                // exit awaited before the id is released; `answer_and_release`
                // reads whether that is still owed at the release itself. The
                // caller is answered first on that path, so the detach bound holds;
                // the id stays reserved until the old writer's future, and any
                // store call it was parked in, has been dropped.
                let writer_pending = owned_writer.inspect(|(writer, _)| writer.abort.abort());
                if departure == Departure::Remove {
                    // `push` carries the push phase's outcome (or the run's
                    // panic); it wins over the forget's own result on both
                    // branches below, and the forget runs regardless.
                    let guard = match guard {
                        Some(guard) => Some(guard),
                        // The close phase timed out on the lock. Give it one more
                        // budget; beyond that, answer the caller now and keep the
                        // reservation until the reopen lets go.
                        None => {
                            tokio::time::timeout(timeout, Arc::clone(&reopen_lock).lock_owned())
                                .await
                                .ok()
                        }
                    };
                    let guard = match guard {
                        Some(guard) => guard,
                        None => {
                            tracing::warn!(
                                target: "bifrost.sync.reopen",
                                account = ?account_id,
                                "account removed but a reopen still holds its lock; the factory \
                                 forgets the account, and the id becomes reusable, once it yields"
                            );
                            let _ = reply.send(push);
                            let guard = reopen_lock.lock_owned().await;
                            if let Err(error) = forget(&*factory, &account_id) {
                                tracing::warn!(
                                    target: "bifrost.sync.changes",
                                    account = ?account_id,
                                    error = %error,
                                    "deferred factory forget failed"
                                );
                            }
                            drop(guard);
                            if let Some((_, witness)) = writer_pending {
                                await_writer_exit(witness).await;
                            }
                            lifecycle.lock().await.remove(&account_id);
                            return;
                        }
                    };
                    let forgotten = forget(&*factory, &account_id);
                    if push.is_err()
                        && let Err(error) = &forgotten
                    {
                        tracing::warn!(
                            target: "bifrost.sync.changes",
                            account = ?account_id,
                            error = %error,
                            "factory forget failed after a push teardown error; reporting the push error"
                        );
                    }
                    let result = push.and(forgotten);
                    drop(guard);
                    answer_and_release(reply, result, writer_pending, &lifecycle, &account_id)
                        .await;
                    return;
                }
                drop(guard);
                answer_and_release(reply, push, writer_pending, &lifecycle, &account_id).await;
            }),
            span,
        ));
        answer
            .await
            .map_err(|_| Error::Other("detach task failed before answering".to_owned()))?
    }

    /// Tear down the account's server-side push subscriptions, then detach
    /// it.
    ///
    /// The explicit opt-in the push contract needed (xc-2, ruled 2026-09-07,
    /// option C). Plain [`Self::detach`] deliberately leaves server-side
    /// subscriptions alive, because push delivers to a consumer-owned endpoint
    /// and an app that wants events to queue for its next start is a
    /// legitimate shape; but the window in which a consumer CAN tear them down
    /// closes silently at detach, after which `unsubscribe_push` answers
    /// `AccountNotAttached` for handles the engine still holds. This method
    /// is the other shape stated as intent: a consumer that is done with the
    /// account says so once, and neither pattern is penalised. Unconditional
    /// teardown in `detach` was rejected because it breaks the queue-for-later
    /// pattern silently, and a warning alone still left the consumer with no
    /// way to act on it.
    ///
    /// One slot-owned transition, not `unsubscribe_push` followed by
    /// `detach`: the slot is claimed and its push registry sealed first, and
    /// the subscriptions are deleted inside the owned teardown, under the
    /// reopen lock and before the account is closed. Composing the two calls
    /// looked the id up twice, so the teardown could hit one attachment and
    /// the detach a successor, and coverage installed between them was
    /// stranded. Dropping this future leaves the teardown running, and the
    /// path is bounded by five `detach_timeout` budgets rather than four.
    ///
    /// The account is detached whether or not the teardown succeeded.
    /// `AccountNotAttached` means nothing was claimed. Otherwise the first
    /// provider refusal is returned as `Error::Account`, so the caller learns
    /// the provider still holds a subscription; a teardown that could not be
    /// confirmed for another reason (budget spent, a reattach holding the
    /// reopen lock past the budget, a racing reattach or subscribe that could
    /// not hand a handle back) is `Error::PushTeardownUnconfirmed`; and a
    /// panicked teardown is `Error::TeardownPanicked`.
    pub async fn detach_with_teardown(&self, account_id: &AccountId) -> Result<(), Error> {
        self.detach_as(account_id, Departure::DetachWithTeardown)
            .await
    }

    /// Reopen and fully reattach an account slot. Scope and membership
    /// discovery, cursor topology, push subscriptions, capabilities,
    /// and the live protocol handle all refresh before the old handle
    /// is closed. After the swap, the engine owns retirement and the
    /// remaining vanished-scope resets, even if this future is dropped.
    /// Success waits for the bounded retirement and deferred-walk handoffs.
    ///
    /// A paused account is quiescent by contract, so this call waits for
    /// `resume_account` (or `Control::resume`) before opening a replacement.
    /// Shutdown while waiting returns `Error::ShuttingDown`.
    ///
    /// The wait for the account's reopen lock is bounded by
    /// `EngineConfig::reopen_step_timeout`, per uninterrupted wait (a pause
    /// or a provider hold that releases the lock starts a fresh one): past
    /// it the call returns `Error::AccountBusy` with nothing opened, since a
    /// repair holding the lock across a stalled checkpoint store may hold it
    /// indefinitely.
    ///
    /// This is also the entry a consumer drives to pick up shares granted
    /// after the last open, paired with
    /// `capabilities().discovers_foreign_namespaces_on_rediscovery`. The CADENCE is
    /// consumer policy and the engine will never schedule speculative
    /// reattaches; see `reference/sync/lifecycle.md`, the `reattach` paragraph, for
    /// the ruling and the alternatives that were rejected.
    pub async fn reattach(&self, account_id: &AccountId) -> Result<(), Error> {
        let slot = self
            .accounts
            .get(account_id)
            .map(|r| Arc::clone(r.value()))
            .ok_or_else(|| Error::AccountNotAttached(account_id.clone()))?;
        // Runs under the attachment's span, not the caller's: what the swap
        // spawns (retirement of the old handle's push work) outlives this
        // call and belongs to the account.
        let span = slot.span.clone();
        tracing::Instrument::instrument(self.reattach_slot(&slot, account_id), span).await
    }

    async fn reattach_slot(
        &self,
        slot: &Arc<AccountSlot>,
        account_id: &AccountId,
    ) -> Result<(), Error> {
        let writer_tx = slot.writer();
        let writer = writer_tx;
        let ctx = slot.recovery(&writer);
        loop {
            if !slot.control.wait_until_running(&slot.shutdown).await {
                return Err(Error::ShuttingDown);
            }
            match open_replacement(&ctx).await {
                Ok((reopen_guard, activity, next)) => {
                    let committed = reattach_account(&ctx, reopen_guard, activity, next).await?;
                    drop(writer);
                    return committed.answer().await;
                }
                // A pause won the race between the wait above and the activity
                // registration, and nothing was opened. Keep this public
                // request queued until the account runs again.
                Err(ReplacementOpen::Paused) => continue,
                // The slot is going away under us. Report it as what it is
                // rather than looping into another open.
                Err(ReplacementOpen::Detached) => {
                    return Err(Error::AccountNotAttached(account_id.clone()));
                }
                Err(ReplacementOpen::Busy) => {
                    return Err(Error::AccountBusy {
                        account: account_id.clone(),
                    });
                }
                // `reattach` is the post-attach swap path. Per the engine error
                // policy, failures in this path use `Account` (not
                // `OpenFailed`) so callers know the account was running and
                // the engine is reporting an in-flight failure.
                Err(ReplacementOpen::Failed(error)) => return Err(Error::Account(error)),
            }
        }
    }

    /// The `OpenedAccount::skipped_scopes` lane from the account's most
    /// recent successful open (initial attach or reattach swap): parts of
    /// the account surface - typically foreign / shared namespaces -
    /// the protocol crate discovered but could not bring up, each with
    /// its classified `AccountError`. Empty when the whole discovered
    /// surface is live. A skip whose error is retryable heals on a
    /// later `reattach`; a terminal one (revoked grant) will keep
    /// reappearing until the grant returns or goes away.
    pub fn open_skipped_scopes(&self, account_id: &AccountId) -> Result<Vec<SkippedScope>, Error> {
        let slot = self
            .accounts
            .get(account_id)
            .ok_or_else(|| Error::AccountNotAttached(account_id.clone()))?;
        let skips = slot
            .open_skips
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(skips.clone())
    }

    /// Subscribe to the per-account unified change stream with a numbered queue.
    ///
    /// Poll or drop each numbered receiver. Unread data holds queue capacity
    /// until all eligible numbered readers dequeue it or depart. A reader that
    /// only watches can use [`Self::account_changes_observer`].
    pub fn account_changes_stream(
        &self,
        account_id: &AccountId,
    ) -> Result<crate::delivery::ChangesReceiver, Error> {
        let slot = self
            .accounts
            .get(account_id)
            .ok_or_else(|| Error::AccountNotAttached(account_id.clone()))?;
        // Subscribing and numbering share the publication cut. A new queue
        // starts empty, so its number identifies the first send it can receive.
        let receiver = slot.delivery.subscribe(slot.control.clone());
        // Wake any deferred-inventory workers parked on the Notify so
        // they observe the new subscriber without hot-polling.
        slot.subscriber_notify.notify_waiters();
        Ok(receiver)
    }

    /// Observe the per-account unified change stream without ever
    /// acknowledging on it.
    ///
    /// The observer reads from a best-effort ring, and the engine never waits
    /// on it: it does not open the subscriber gate, a page
    /// delivered to it alone counts as delivered to nobody, its reads neither
    /// hold nor release the backfill bound, its departure sweeps nothing, and
    /// its lag is reported to the observer alone without abandoning any
    /// registration. It may be held unpolled indefinitely at no cost to the
    /// account. An observer that lags still receives the `ChangeStreamLagged`
    /// warning, describing its own gap.
    ///
    /// Observer copies carry no acknowledgement token and no topology token,
    /// so an observer certifies nothing: there is nothing on its events to
    /// hand to `ack` or `ack_topology`. A Topology marker reaches it as the
    /// provenance snapshot of the same issuance, without the demand. A
    /// separate method rather than a flag on `account_changes_stream`, because
    /// the two are different roles and a flag would let a call site flip one
    /// into the other.
    ///
    /// Subscribing an observer BEFORE the acknowledger is safe, which is the
    /// point: before this existed, an early observer satisfied the subscriber
    /// gate by receiver count, cold start ran its pages into the observer, and
    /// the acknowledger, joining at the ring's tail, could never see them.
    pub fn account_changes_observer(
        &self,
        account_id: &AccountId,
    ) -> Result<crate::delivery::ChangesReceiver, Error> {
        let slot = self
            .accounts
            .get(account_id)
            .ok_or_else(|| Error::AccountNotAttached(account_id.clone()))?;
        // No `subscriber_notify` here, deliberately: the gate counts numbered
        // receivers, and an observer is not one, so there is nothing for a
        // parked producer to wake up for.
        Ok(slot.delivery.observe())
    }

    /// Subscribe to the per-account control stream. Engine publishes
    /// `AccountControl::Pause(reason)` on this channel when it
    /// auto-pauses the account (operator override, retry budget
    /// exhausted). Consumers respond by acting on the bounded
    /// `PauseReason` and, once resolved, calling
    /// [`SyncEngine::resume_account`].
    pub fn account_control_stream(
        &self,
        account_id: &AccountId,
    ) -> Result<broadcast::Receiver<AccountControl>, Error> {
        let slot = self
            .accounts
            .get(account_id)
            .ok_or_else(|| Error::AccountNotAttached(account_id.clone()))?;
        Ok(slot.control.control_events())
    }

    /// Consumer-driven resume. Flips the boundary back to `Run` and
    /// publishes `AccountControl::Resume` so other subscribers observe
    /// the transition. Idempotent. A teardown's `Stop` remains terminal.
    pub fn resume_account(&self, account_id: &AccountId) -> Result<(), Error> {
        let slot = self
            .accounts
            .get(account_id)
            .ok_or_else(|| Error::AccountNotAttached(account_id.clone()))?;
        crate::Control::resume(&slot.control);
        Ok(())
    }

    /// Hand the consumer a clone of the engine's `InvalidationSink`
    /// so out-of-process push receivers (Gmail Pub/Sub listener,
    /// Graph webhook server) can feed events directly.
    #[must_use]
    pub fn invalidation_sink(&self) -> Arc<dyn InvalidationSink> {
        Arc::<InvalidationSinkInner>::clone(&self.sink)
    }

    /// Currently-known accounts. Useful for tests / observability.
    #[must_use]
    pub fn attached_account_ids(&self) -> Vec<AccountId> {
        self.accounts.iter().map(|r| r.key().clone()).collect()
    }

    /// Observe current push coverage, including from a late subscriber.
    pub fn push_health(
        &self,
        account_id: &AccountId,
    ) -> Result<watch::Receiver<crate::push::health::PushHealth>, Error> {
        self.accounts
            .get(account_id)
            .map(|s| s.push_health_tx.subscribe())
            .ok_or_else(|| Error::AccountNotAttached(account_id.clone()))
    }

    /// Server-side subscription teardown. Clears the account's push intent
    /// too, so no later reopen asks for any of it again.
    ///
    /// Cancellation-safe: the deletes run on a task that owns the taken
    /// records and the reopen lock, so dropping this future leaves them
    /// running and every record is either deleted or retained for retry.
    /// The deletes are bounded by one `detach_timeout`. The wait for the
    /// reopen lock before them, which queues behind an in-flight reattach or
    /// subscribe, is bounded by `reopen_step_timeout` and answers
    /// `Error::AccountBusy` with nothing taken. The first provider refusal is `Error::Account`;
    /// otherwise a delete that timed out, panicked or was not reached in the
    /// budget is `Error::PushTeardownUnconfirmed`. Either way the unconfirmed
    /// handles are retained and a later call (or the orphan retrier) tries
    /// again - unless a detach sealed the registry meanwhile, in which case
    /// they join the stranded tally a `detach_with_teardown` reports.
    pub async fn unsubscribe_push(&self, account_id: &AccountId) -> Result<(), Error> {
        let slot = self
            .accounts
            .get(account_id)
            .map(|r| Arc::clone(r.value()))
            .ok_or_else(|| Error::AccountNotAttached(account_id.clone()))?;
        // Serialize against a concurrent reopen. Reattach snapshots the
        // registry, tears old handles down, and installs a replacement set;
        // a take/restore interleaved with that window would either resurrect
        // records the consumer just tore down or race the handle swap.
        let reopen_guard = push_control_lock(&slot).await?;
        // A detach that won while this call queued on the lock owns the
        // registry now; taking it here would hand a `detach_with_teardown`
        // an empty registry and a false `Ok`.
        if slot.shutdown.is_cancelled() {
            return Err(Error::AccountNotAttached(account_id.clone()));
        }
        // An earlier push ask the engine stopped waiting for, or the late
        // handle it is still deleting, may yet leave a subscription this call
        // cannot reach. Read in one snapshot under the lock, with the take:
        // anything that settles later was either retained before the take
        // (and taken) or is still counted here. Not waited for: the cleanup
        // that settles it may itself need this lock.
        // A lost ask (its provider call panicked, or its task died inside it)
        // may have created a subscription nobody can name, and a stranded
        // handle on a live attachment is one whose cleanup task was dropped:
        // neither is ever released, so every later unsubscribe on this
        // attachment says so.
        let debt = slot.subscriptions.debt();
        let outstanding = debt.asks + debt.pending + debt.lost + debt.stranded;
        let records = slot.subscriptions.take();
        let unsettled = |known: usize| {
            if known + outstanding > 0 {
                Err(Error::PushTeardownUnconfirmed {
                    account: account_id.clone(),
                    known: known + debt.pending + debt.stranded,
                })
            } else {
                Ok(())
            }
        };
        if records.is_empty() {
            return unsettled(0);
        }
        let deadline = tokio::time::Instant::now() + slot.close_wait;
        let account = slot.current.load_full();
        let settled = spawn_push_deletes(
            &slot,
            reopen_guard,
            account,
            records,
            deadline,
            slot.span.clone(),
        )
        .await
        .map_err(|join| Error::Other(format!("push unsubscribe task failed: {join}")))?;
        // A provider refusal takes precedence over an unsettled earlier ask,
        // as it does over an unanswered delete: it is the more specific news.
        match settled {
            PushDeletes {
                first_refusal: Some(error),
                ..
            } => Err(Error::Account(error)),
            PushDeletes { unconfirmed, .. } => unsettled(unconfirmed),
        }
    }

    /// Engine-side push subscription request. The engine stashes the
    /// returned handle in its registry so a later `unsubscribe_push`
    /// can find it. When the provider answers `Ok`, every requested scope
    /// becomes push intent, accepted or refused, even with no handle: a
    /// reopen recreates the accepted coverage and asks again for the rest,
    /// until `unsubscribe_push` clears it. An `Err` records nothing, including
    /// a provider that reports an all-refused request as `Err`, and
    /// `Error::PushSubscribeStalled` for a request that was not answered in
    /// time or was never sent (an earlier request on the account id still
    /// unsettled, or a pending provider hold). `Error::AccountBusy` means the
    /// call never got the account's reopen lock within `reopen_step_timeout`
    /// and sent nothing.
    pub async fn subscribe_push(
        &self,
        account_id: &AccountId,
        scopes: &[CursorScope],
    ) -> Result<bifrost_types::PushSubscription, Error> {
        let slot = self
            .accounts
            .get(account_id)
            .map(|r| Arc::clone(r.value()))
            .ok_or_else(|| Error::AccountNotAttached(account_id.clone()))?;
        let span = call_span(&slot, "subscribe_push");
        tracing::Instrument::instrument(Self::subscribe_push_on_slot(&slot, scopes), span).await
    }

    async fn subscribe_push_on_slot(
        slot: &AccountSlot,
        scopes: &[CursorScope],
    ) -> Result<bifrost_types::PushSubscription, Error> {
        let account_id = &slot.account_id;
        // Serialize against a concurrent reopen. Reattach replaces the
        // registry rows wholesale from a snapshot; a registration landing
        // between that snapshot and the swap would be silently erased while
        // its server-side subscription - created on a handle about to be
        // closed - kept delivering with nothing left able to tear it down.
        let reopen_guard = push_control_lock(slot).await?;
        // A detach that won while this call queued on the lock: creating a
        // subscription now would only have to be torn down again below.
        if slot.shutdown.is_cancelled() {
            return Err(Error::AccountNotAttached(account_id.clone()));
        }
        let account = slot.current.load_full();
        // Match reattach's recreation gate. A user must not receive a live
        // subscription handle that the next incarnation silently drops because
        // the account has no effective push coverage; polling remains active.
        if bifrost_types::effective_push_lanes(account.as_ref().as_ref()).is_empty() {
            return Err(Error::Account(AccountError::unsupported(
                bifrost_types::AccountOperation::PushSubscribe,
                account.protocol(),
            )));
        }
        // The provider call runs on its own task and is never cancelled: a
        // dropped call may have created a subscription it never returned.
        // This call only waits for it, within the close budget, because it
        // holds the reopen lock that every reopen, unsubscribe and detach
        // queues on. An ask that does not answer in time, or whose caller
        // drops this future, deletes whatever it later creates on the account
        // it asked; the caller is told push was not enabled and no intent is
        // recorded. See `reattach::ask`.
        //
        // A pending hold refuses the call before the provider is asked: the
        // account-wide throttle deadline, a budget hold on a key the account
        // declares for this registration, or the account-wide deadline the
        // last push subscribe refusal on this account id named (in time or
        // late, on this attachment or an earlier one). An enterprise user asking for
        // live updates while the server has said "not yet" expects to be
        // told when to try again with mail still syncing, not to be blocked
        // for the server's chosen wait, which would also hold the reopen lock
        // every reconnect and detach queues on.
        //
        // Budget holds are read from the throttle bucket through the keys
        // the account declares for this registration, so a budget a sibling
        // account (or this account's polling) exhausted refuses the ask only
        // when the registration itself would spend it.
        let ask_ctx = reattach::ask::AskContext::of_slot(slot);
        let declared = crate::throttle::declared_keys(
            account.account().as_ref(),
            account_id,
            bifrost_types::ThrottleWork::PushRegistration(scopes),
        );
        let requested: Vec<_> = scopes
            .iter()
            .filter_map(|scope| Some((scope.clone(), slot.cursors.push_incarnation(scope)?)))
            .collect();
        let mut ask = match reattach::ask::PushAsk::spawn_unless_held(
            &ask_ctx,
            Arc::clone(account.account()),
            scopes.to_vec(),
            || crate::throttle::throttle_wait(&slot.throttles, account_id, &declared),
        ) {
            Ok(ask) => ask,
            Err(crate::push::subscription::NotAdmitted::Busy) => {
                return Err(Error::PushSubscribeStalled {
                    account: account_id.clone(),
                    stall: crate::PushAskStall::Backpressure,
                });
            }
            Err(crate::push::subscription::NotAdmitted::Held(wait)) => {
                return Err(Error::PushSubscribeStalled {
                    account: account_id.clone(),
                    stall: crate::PushAskStall::Held { wait },
                });
            }
        };
        // No detach arm: a detach queues on the reopen lock within its own
        // budget, so an ask that answers in time still meets the registry's
        // seal below and its handle is registered or torn down here, with the
        // consumer told which.
        let call_span = tracing::Span::current();
        let answer = match ask.wait(slot.close_wait, &CancellationToken::new()).await {
            reattach::ask::Waited::Answered(answer) => {
                call_span.record("wait_outcome", "answered");
                answer
            }
            // The account began detaching while the ask was unanswered: the
            // answer the caller needs is that the account is gone. The late
            // subscription is deleted all the same, and a teardown departure
            // counts it while it is unsettled.
            // An ask that ended unanswered because detach sealed the registry
            // before it reached the provider is the same news.
            reattach::ask::Waited::Unanswered | reattach::ask::Waited::Lost
                if slot.shutdown.is_cancelled() =>
            {
                call_span.record("wait_outcome", "detached");
                return Err(Error::AccountNotAttached(account_id.clone()));
            }
            reattach::ask::Waited::Unanswered => {
                call_span.record("wait_outcome", "timed_out");
                return Err(Error::PushSubscribeStalled {
                    account: account_id.clone(),
                    stall: crate::PushAskStall::TimedOut,
                });
            }
            reattach::ask::Waited::Lost => {
                call_span.record("wait_outcome", "lost");
                return Err(Error::PushSubscribeStalled {
                    account: account_id.clone(),
                    stall: crate::PushAskStall::Panicked,
                });
            }
        };
        // From here to the registry write there is no await: a handle in the
        // result carries one pending debt unit, settled once it is recorded
        // or handed to the compensating delete below.
        let result = answer.take()?;
        let covered = accepted_push_scopes(&result);
        // The whole request is recorded as intent, accepted or not, so a
        // reopen asks again for what was refused or missing; only `Err` above
        // (a whole-request fault the caller is told about) records nothing.
        let recorded = slot
            .subscriptions
            .record(scopes, result.handle().cloned(), covered.clone());
        if recorded {
            let refused: HashSet<_> =
                reattach::readmit::suppressed_scopes(scopes, &result).collect();
            slot.subscriptions.note_push_refusals(
                requested
                    .into_iter()
                    .filter(|(scope, _)| refused.contains(scope)),
            );
            reattach::readmit::arm(slot, account.generation(), Vec::new());
            slot.cursors.wake_push_eligibility();
        }
        if result.handle().is_some() {
            // Registered, or about to be owned by the compensating delete's
            // task, which settles its own record: either way the ask's unit
            // is released here.
            slot.subscriptions.settle(1);
        }
        // Logged only after the handle has an owner.
        for failure in result.outcomes().failed() {
            tracing::warn!(
                target: "bifrost.sync.reconcile",
                error = ?failure.error,
                "push scope rejected; retaining polling coverage"
            );
        }
        if !recorded && result.handle().is_none() {
            // Detach sealed the slot meanwhile: there is no handle to clean
            // up, and no intent was kept.
            return Err(Error::AccountNotAttached(account_id.clone()));
        }
        if !recorded && let Some(handle) = result.handle() {
            // Detach cancelled the slot while `push_subscribe` was in flight and
            // may already have taken the registry, so the subscription just made
            // cannot be registered: nothing could reach it afterwards, the id may
            // already belong to a new incarnation, and the consumer is about to
            // be told the call failed and so will not hold its handle. Tearing it
            // down is the only owner-less outcome that leaks nothing, and it is
            // not the queue-for-later pattern plain `detach` preserves - that is
            // a consumer's deliberate keep of a subscription it knowingly made.
            //
            // Detached onto its own task, which takes this call's reopen guard
            // with it, and then awaited: a caller that drops this future while
            // the delete is parked can neither strand the handle nor release
            // the lock early, so a `detach_with_teardown` waiting on the lock
            // reads the stranded tally only after this delete has settled.
            //
            // A delete that did not confirm is reported as
            // `PushTeardownUnconfirmed`, not as the provider's error: the
            // provider accepted the subscribe, the engine could not register
            // it, and the caller - who never received the handle - needs to
            // know a subscription may still be delivering, not that the last
            // call in the sequence failed. The refusal itself was recorded as
            // throttle evidence and is logged here.
            let record = RegisteredSubscription {
                handle: handle.clone(),
                scopes: covered,
                state: crate::push::subscription::SubscriptionState::Orphan,
            };
            let deadline = tokio::time::Instant::now() + slot.close_wait;
            let span = crate::telemetry::push_operation_span(
                &slot.span,
                &tracing::Span::current(),
                "retire_unadopted",
            );
            let settled =
                spawn_push_deletes(slot, reopen_guard, account, vec![record], deadline, span)
                    .await
                    .ok();
            return match settled {
                Some(PushDeletes {
                    first_refusal: None,
                    unconfirmed: 0,
                }) => Err(Error::AccountNotAttached(account_id.clone())),
                settled => {
                    let refusal = settled.and_then(|settled| settled.first_refusal);
                    tracing::warn!(
                        target: "bifrost.sync.push",
                        account = ?account_id,
                        error = ?refusal,
                        "a subscription created as the account detached could not be \
                         deleted; the provider may deliver to it until it expires"
                    );
                    Err(Error::PushTeardownUnconfirmed {
                        account: account_id.clone(),
                        known: 1,
                    })
                }
            };
        }
        drop(reopen_guard);
        Ok(result)
    }

    /// Read the attached account's capabilities snapshot, as stashed at
    /// attach time.
    ///
    /// Non-async: the engine clones `capabilities()` onto the slot during
    /// `attach`, so this is an in-memory read, not a wire call. Lets a
    /// consumer branch on `pim_methods.{scheduled_send, send_as}` (and the
    /// rest) declaratively before dispatching a compose op, rather than
    /// firing the call and translating an `Unsupported` back into a
    /// disabled affordance. Errors with `AccountNotAttached` when no slot
    /// exists for `account_id`.
    pub fn account_capabilities(
        &self,
        account_id: &AccountId,
    ) -> Result<AccountCapabilities, Error> {
        let slot = self
            .accounts
            .get(account_id)
            .ok_or_else(|| Error::AccountNotAttached(account_id.clone()))?;
        slot.capabilities
            .read()
            .map(|capabilities| capabilities.clone())
            .map_err(|_| Error::Other("capabilities lock poisoned".into()))
    }

    /// Scheduler handle for advanced consumers (tests, instrumentation).
    #[must_use]
    pub fn scheduler(&self) -> Scheduler {
        self.scheduler.clone()
    }

    /// Backfill registry handle.
    #[must_use]
    pub fn backfill_registry(&self) -> Arc<BackfillRegistry> {
        Arc::clone(&self.backfill_registry)
    }
}

impl Drop for SyncEngine {
    fn drop(&mut self) {
        // Best-effort cancel only. Drop CANNOT await spawned workers
        // because the destructor is sync and we cannot reach the
        // tokio runtime from here. Workers hold `Arc` clones of
        // engine-internal state and may run for a few more seconds
        // before they observe the cancellation - that is the price of
        // forgoing `shutdown`.
        //
        // The contract documented on `SyncEngine::shutdown` is:
        //
        //     Call `engine.shutdown().await` before dropping the
        //     engine. Otherwise workers may keep running briefly,
        //     and any unacknowledged cursor advances are lost.
        self.root_cancel.cancel();
    }
}

/// Notification order for push subscription topology, owned by topology edits.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PushTopologyGeneration(u64);

impl PushTopologyGeneration {
    pub(crate) fn changed(&mut self) {
        self.0 = self.0.saturating_add(1);
    }

    #[cfg(test)]
    pub(crate) const fn for_test(value: u64) -> Self {
        Self(value)
    }

    #[cfg(test)]
    pub(crate) const fn plus_for_test(self, bumps: u64) -> Self {
        Self(self.0 + bumps)
    }
}

struct TopologyBump<'a>(&'a watch::Sender<PushTopologyGeneration>);
impl Drop for TopologyBump<'_> {
    fn drop(&mut self) {
        self.0.send_modify(PushTopologyGeneration::changed);
    }
}

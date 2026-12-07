//! One account attachment and its owned worker and registration lifetimes.

use super::*;

/// Workers share the installed slot; they do not rebuild its handles.
pub(crate) type SlotContext = Arc<AccountSlot>;

/// Engine-side per-account state. Held inside the engine's
/// `DashMap<AccountId, Arc<AccountSlot>>`.
///
/// `current` is an `ArcSwap<crate::types::Incarnation>` so a reopen swap
/// becomes visible to spawned workers (reconciler, multiplexer,
/// backfill, mutation) at their next iteration without re-spawning.
/// Workers load with `current.load_full()`.
pub(crate) struct AccountSlot {
    /// This slot, for work a borrowed slot context must spawn as a tracked
    /// worker (a reattach's deferred walks). Weak, so it pins nothing.
    pub self_ref: std::sync::Weak<AccountSlot>,
    pub account_id: AccountId,
    /// The account's single durable writer, taken by detach.
    ///
    /// Reattach persists and rolls back replacement cursors through this
    /// channel rather than touching the store directly, so both are ordered
    /// against consumer acknowledgements. A replacement's inventory pass
    /// broadcasts checkpoint-bearing batches before the cutover: a direct
    /// write racing the ack writer let an aborted reattach delete a cursor a
    /// consumer had already acknowledged.
    pub writer: std::sync::Mutex<Option<WriterHandle>>,
    pub subscriptions: Arc<SubscriptionRegistry>,
    pub deferred_repairs: Arc<DeferredScopeRepairs>,
    /// Provider deletions the lifecycle reader raised that the reopen listener
    /// has not handled yet; every fresh establishment of such a scope declines.
    pub pending_deletions: Arc<crate::multiplexer::PendingDeletions>,
    pub lifecycle_inbox: Arc<supervisor::LifecycleInbox>,
    pub scope_tokens: crate::multiplexer::ScopeTokens,
    pub backfill_capacity: usize,
    pub push_drain_wait: Duration,
    /// How long a reattach waits for an owed account close before carrying on
    /// while the close finishes in its own task.
    pub close_wait: Duration,
    /// `EngineConfig::reopen_step_timeout`: how long one provider step of a
    /// reopen, or a push control's wait for the reopen lock, may run.
    pub reopen_step_wait: Duration,
    pub registrations: std::sync::Mutex<Option<SlotRegistrations>>,
    pub deferred_schema_reset: Arc<crate::engine::DeferredSchemaReset>,
    /// Strong owner across replacement opens, released with the slot.
    pub bandwidth_budget: Option<bifrost_net_core::BandwidthBudget>,
    pub scheduler: Scheduler,
    pub factory: Arc<dyn AccountFactory>,
    pub current: Arc<ArcSwap<crate::types::Incarnation>>,
    /// Orders view updates with each other and with the synchronous cutover.
    /// Epochs let a fresh assertion of a recreated scope wake its new poll.
    /// The topology the view is asserted against lives under the same lock,
    /// so a view decided against a replaced topology is refused.
    pub viewed_scopes: std::sync::Mutex<crate::consumer::ViewState>,
    /// The cutover seal. Detach sets it (in `DetachingAccount::begin`) and a
    /// reattach swaps `current` only while holding it unset, so every swap
    /// either lands before detach seals the slot - detach then loads and
    /// closes the replacement - or is refused and its guard closes the
    /// replacement. Without it a reattach that outlasted detach's reopen-lock
    /// wait swapped into a slot whose account detach had already closed: the
    /// replacement had no close owner and the old account was closed twice.
    /// Never held across an await or provider code; `viewed_scopes` is taken
    /// first when both are held.
    pub cutover_sealed: std::sync::Mutex<bool>,
    /// Monotonic signal bumped after a successful handle swap, carrying the
    /// generation of the incarnation just installed. Long-lived push and
    /// lifecycle streams select on it so they drop the old stream even when
    /// that stream never terminates itself. A wake signal only: a stale
    /// recovery request is judged against `current`, never against this.
    pub account_generation_tx: watch::Sender<crate::types::AccountGeneration>,
    pub push_health_tx: watch::Sender<crate::push::health::PushHealth>,
    pub push_topology_tx: watch::Sender<crate::engine::PushTopologyGeneration>,
    pub push_retired_tx: watch::Sender<crate::types::AccountGeneration>,
    pub reopen_lock: Arc<tokio::sync::Mutex<()>>,
    pub capabilities: Arc<std::sync::RwLock<AccountCapabilities>>,
    /// Held for the slot's lifetime so the handle's owned resources are
    /// released with the slot; engine code reaches the multiplexer through
    /// `ChangeDelivery` and `PagePublisher`, not through this field.
    #[allow(dead_code)]
    pub multiplexer: MultiplexerHandle,
    pub cursors: Arc<CursorRegistry>,
    /// What each scope's latest enumeration proved, pending the
    /// acknowledgement that makes it durable. Shared with the account's single
    /// writer, which reads it back to build one atomic checkpoint record.
    pub coverage: Arc<crate::cursor::PendingCoverage>,
    pub boundary: Boundary,
    pub shutdown: CancellationToken,
    pub control: SyncControl,
    /// Sentinel observer from `delivery.observe()`, taken at attach before
    /// any producer can publish, so the observer ring has a receiver across
    /// periods with no subscribers. Never read; unnumbered, so it certifies
    /// nothing and no delivery decision counts it.
    #[allow(dead_code)]
    pub _sentinel_rx: crate::delivery::ChangesReceiver,
    /// Spawned workers paired with their abort handles. `detach`
    /// aborts each worker on timeout so tasks do not leak past the
    /// configured deadline.
    pub workers: std::sync::Mutex<Vec<WorkerTask>>,
    /// Sentinel receiver permits control publication with no consumer.
    /// Sender ownership lives only in the closable SyncControl handle.
    #[allow(dead_code)]
    pub _account_control_sentinel: broadcast::Receiver<AccountControl>,
    /// Process-local attachment number, stable across in-place reopen.
    pub attachment: u64,
    /// The attachment's `bifrost.sync.account` span. Work the slot starts
    /// after attach (teardown, reopen retirement, parked retries) runs under
    /// it, cloned from here, never looked up by account id: a successor
    /// attachment of the same id has its own.
    pub span: tracing::Span,
    /// Notify fired when a new real subscriber arrives on
    /// `changes_tx`. Lets deferred-inventory workers park on `notified`
    /// instead of hot-polling `receiver_count`.
    pub subscriber_notify: Arc<Notify>,
    /// Per-account reopen queue, carrying the public workers' requests and
    /// the engine's parked obligations in one FIFO. The bulk-mutation
    /// campaign routes `EngineDirective::*` raised mid-stream through here
    /// so the reopen listener dispatches via `handle_engine_directive`.
    pub reopen_tx: mpsc::Sender<SupervisorRequest>,
    /// Slot-fenced view of engine-wide deadlines (shared so tenant /
    /// provider budgets cross accounts). Retirement refuses new account and
    /// resource holds without erasing existing waits or late provider-budget
    /// evidence. Recovery paths record waits
    /// keyed by `ThrottleKey`; the per-scope poll loop and the push
    /// reconciler consult it before driving work.
    pub throttles: Arc<crate::throttle::ThrottleBucket>,
    /// The `OpenedAccount::skipped_scopes` lane from the most recent
    /// successful `factory.open` (attach or reopen swap): the parts of
    /// the account surface the protocol crate discovered but could not
    /// bring up, with their classified errors. Exposed via
    /// `SyncEngine::open_skipped_scopes` so a consumer can tell a
    /// degraded shared namespace apart from one that does not exist.
    pub open_skips: Arc<std::sync::Mutex<Vec<bifrost_types::SkippedScope>>>,
    /// The account's change broadcast plus the numbering of the receivers it has
    /// handed out.
    ///
    /// The engine numbers them because `tokio::broadcast` cannot say whether a
    /// given receiver can still take delivery of a given batch, and a subscriber
    /// COUNT answers that question wrongly the moment one consumer is replaced by
    /// an overlapping successor. One mutex orders send-and-stamp,
    /// subscribe-and-number, and unregister-and-sweep, so the answer is exact
    /// rather than approximate.
    pub delivery: Arc<crate::delivery::ChangeDelivery>,
}

pub(crate) struct WorkerTask {
    pub role: WorkerRole,
    pub join: tokio::task::JoinHandle<()>,
    pub abort: tokio::task::AbortHandle,
}

/// Which spawned slot worker a [`WorkerTask`] is.
///
/// One variant per spawn site in `engine/attach.rs`, so the `role` field on the
/// detach worker phase's warn lines (rendered with `Debug`, which prints the
/// variant name) names the worker that wedged or panicked. Only `AckWriter` has
/// behavior attached (it is torn down in its own phase, last); every other
/// variant is a stream-phase worker and exists purely for attribution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WorkerRole {
    /// Durably persists cursors as they are acked; drained in its own phase.
    AckWriter,
    /// Forwards priority and bandwidth-cap changes to the open handle.
    ControlApplier,
    /// Push reconciler: turns watch events into driven scopes.
    PushReconciler,
    /// Supervises push sessions and their bounded cleanup.
    PushSupervisor,
    /// The per-scope poll multiplexer.
    Multiplexer,
    /// Walks registered scopes and runs their backfill partitions.
    BackfillOrchestrator,
    /// Establishes cold-start inventory once the slot has a subscriber.
    DeferredInventory,
    /// Serves reopen and scope-deleted requests.
    ReopenListener,
    /// Polls the bandwidth meter into the control's observed-bps atomic.
    BandwidthFeed,
    /// Retries the teardown of orphaned push subscriptions on a timer.
    OrphanTeardownRetrier,
    /// Runs rebaseline repair attempts and re-evaluates the account demand.
    Rebaseline,
}

impl AccountSlot {
    /// Dispatch an unstamped classified error through recovery, acting on
    /// whichever incarnation is current, and park its follow-up.
    #[cfg(test)]
    pub(super) async fn recover(
        &self,
        scope: Option<CursorScope>,
        error: AccountError,
        expected_generation: Option<crate::types::AccountGeneration>,
        attributed: Option<(CursorScope, crate::cursor::LifecycleEpoch)>,
    ) {
        let writer = self.writer();
        let mut recovery = self.recovery(&writer);
        recovery.expected_generation = expected_generation;
        recovery.attributed = attributed;
        recovery.observed_schema_reset = Some(self.deferred_schema_reset.completed());
        let followup = handle_account_error(&recovery, scope, error).await;
        self.park_followup(followup);
    }

    /// Dispatch a classified error through recovery, and park whatever the
    /// dispatch declined because the account was paused (or, for an account
    /// reset, could not complete), when nothing else would raise it again. See
    /// [`DeferredScopeRepairs`] and [`DeferredSchemaReset`], for a deferred
    /// inventory walk, one of several that may run at once.
    ///
    /// `walked_generation` is the generation of the incarnation the walk ran
    /// against: every engine-directive arm declines the request as stale,
    /// under the reopen lock and before any effect, once that incarnation has
    /// been replaced. `attributed` includes the walk's scope identity,
    /// sampled before releasing its establishment owner. The schema-reset
    /// count and the scope fence are the ones the walk acted under: a sibling walk
    /// can have cleared the account, or a repair superseded this scope, while
    /// this walk waited on its provider, and its failure must not be read as
    /// an observation of the newer state.
    ///
    /// The walk dropped its scope's establishment owner before this dispatch
    /// takes the reopen lock, and a reset or repair can move the scope's fence
    /// in that gap without owing the scope (an account schema clear owes only
    /// registered, parked and triggering scopes; this one is none of them). A
    /// dispatch declined for that fence alone therefore hands the scope on as
    /// [`SupervisorRequest::SupersededWalk`], exactly as the walk would have
    /// had the fence moved a moment earlier, before it returned.
    pub(super) async fn recover_walk(
        &self,
        error: AccountError,
        walked_generation: crate::types::AccountGeneration,
        attributed: (CursorScope, crate::cursor::LifecycleEpoch, Stamp),
        fence: crate::cursor::ScopeFence,
        observed_schema_reset: super::recovery::ResetCount,
    ) {
        let (scope, epoch, stamp) = attributed;
        // A scoped directive naming another scope is not the walk's to act on:
        // its epoch says nothing about that scope, which may be quarantined or
        // deleted, so the directive is dropped. It does say the walk failed,
        // and nothing about the walked scope's stored position, so the scope
        // is handed on with its fence to resume from its acknowledged
        // progress, under the same ownership checks as a superseded walk. An
        // enterprise user whose folder listing failed expects the folder to
        // fill in, not to stay empty because the server blamed another one.
        if let crate::recovery::RecoveryPlan::Engine(directive) =
            crate::recovery::plan_recovery(error.clone())
            && let Some(target) = directive.target_scope()
            && target != scope
        {
            tracing::warn!(
                target: "bifrost.sync.recovery",
                account = ?&self.account_id,
                scope = ?scope,
                directive = ?directive,
                "deferred walk failed with a directive naming another scope; \
                 dropping it and handing the walked scope on"
            );
            let request = SupervisorRequest::SupersededWalk {
                scope,
                epoch,
                generation: walked_generation,
                walked_fence: Some(fence),
            };
            tokio::select! {
                () = self.shutdown.cancelled() => {}
                _ = self.reopen_tx.send(request) => {},
            }
            return;
        }
        let superseded = std::sync::atomic::AtomicBool::new(false);
        {
            let writer = self.writer();
            let mut recovery = self.recovery(&writer);
            stamp.apply(&mut recovery, Some(&scope));
            recovery.attributed_fence = Some(fence);
            recovery.observed_schema_reset = Some(observed_schema_reset);
            recovery.superseded = Some(&superseded);
            // Erase the nested repair future before it becomes part of the
            // inventory task's type. Recovery can run another establishment.
            let followup = futures::FutureExt::boxed(handle_account_error(
                &recovery,
                Some(scope.clone()),
                error,
            ))
            .await;
            self.park_followup(followup);
        }
        if superseded.load(std::sync::atomic::Ordering::Relaxed) {
            let request = SupervisorRequest::SupersededWalk {
                scope,
                epoch,
                generation: walked_generation,
                walked_fence: None,
            };
            tokio::select! {
                () = self.shutdown.cancelled() => {}
                _ = self.reopen_tx.send(request) => {},
            }
        }
    }

    /// Hand a recovery follow-up to the parked state that owns it.
    pub(super) fn park_followup(&self, followup: RecoveryFollowUp) {
        match followup {
            RecoveryFollowUp::None => {}
            RecoveryFollowUp::ParkScope { scope, epoch } => {
                self.deferred_repairs.park(scope, epoch, self);
            }
            RecoveryFollowUp::ParkScopes(scopes) => {
                let generation = self.current.load().generation();
                for (scope, epoch) in scopes {
                    self.deferred_repairs
                        .park_after_schema_reset(scope, epoch, generation, self);
                }
            }
            RecoveryFollowUp::ParkSchemaReset {
                scopes,
                generation,
                started,
            } => self.deferred_schema_reset.park(
                scopes,
                generation,
                started,
                self.control.clone(),
                self.shutdown.clone(),
                self.reopen_tx.clone(),
            ),
        }
    }

    /// The producer-side door onto the backfill bound, already carrying this
    /// slot's shutdown token so a parked producer always has a way out.
    ///
    /// The gate holds no ledger of its own - capacity is a property of the
    /// publication records in `coverage`. It bundles the bound, the token and
    /// admission configuration. Each admitted partition owns its permit by
    /// value, independently of this cloneable bound.
    pub(super) fn backfill_bound(&self) -> BackfillBound {
        BackfillBound::new(
            Arc::clone(&self.coverage),
            self.backfill_capacity,
            self.shutdown.clone(),
            self.scheduler.clone(),
            self.account_id.clone(),
            self.control.clone(),
        )
    }
}

impl AccountSlot {
    /// Whether nothing may establish `scope` now: a provider deletion of it
    /// is raised and unhandled, or a topology cut proved it absent and no
    /// marker has listed it since, so a consumer would ignore every edge
    /// its establishment published (an Outlook user who saw the folder go
    /// expects it back only once the account says it exists again). The cut
    /// bars the scope and moves its lifecycle epoch in one delivery critical
    /// section, so an establishment that sampled the epoch before it fails
    /// its own epoch recheck, and one that sampled it after sees the bar.
    pub(in crate::engine) fn establishment_blocked(&self, scope: &CursorScope) -> bool {
        self.pending_deletions.pending(scope) || self.delivery.publication_barred(scope)
    }

    /// Whether a deferred walk's scope, walked at `epoch` on the `generation`
    /// incarnation, is still cursorless with nobody else owing it, so the
    /// walk's handoff must establish it. Called under the reopen lock. False
    /// for a replaced incarnation (the replacement's discovery owns the
    /// scope), a moved lifecycle, a registered cursor, a pending deletion, or
    /// a parked obligation that owns the scope at `epoch`; and false, having
    /// joined it, when an account clear is pending, which would undo an
    /// establishment run before it.
    pub(in crate::engine) fn walk_scope_unowned(
        &self,
        scope: &CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        generation: crate::types::AccountGeneration,
    ) -> bool {
        generation == self.current.load().generation()
            && self.cursors.lifecycle_epoch(scope) == epoch
            && self.cursors.snapshot(scope).is_none()
            && !self.establishment_blocked(scope)
            && !self.deferred_repairs.owns(scope, epoch, generation)
            && !self
                .deferred_schema_reset
                .adopt(scope.clone(), epoch, generation)
    }

    /// Clone the writer while this slot still owns it. Once detach begins, old slot holders get a closed endpoint rather than a replacement
    /// attachment's writer.
    pub(super) fn writer(&self) -> WriterHandle {
        self.writer
            .lock()
            .expect("slot writer lock poisoned")
            .clone()
            .unwrap_or_else(WriterHandle::closed)
    }

    pub(super) fn take_writer(&self) -> Option<WriterHandle> {
        self.writer
            .lock()
            // Runs in `detach_as` after the id is reserved and before the
            // teardown task that releases it exists; a panic here would
            // strand the reservation.
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    pub(super) fn recovery<'a>(&'a self, writer: &'a WriterHandle) -> RecoveryContext<'a> {
        RecoveryContext {
            observed_schema_reset: None,
            slot: self,
            writer,
            unbound_establishment: None,
            expected_generation: None,
            attributed: None,
            scope_presence: None,
            failed_drive: None,
            attributed_fence: None,
            superseded: None,
        }
    }
}

/// Owns the engine-wide indexes for one attachment. Detach takes this guard
/// after close, before releasing the lifecycle reservation. Retained slot Arcs
/// must never unregister a later attachment when they eventually drop.
pub(super) struct SlotRegistrations {
    pub account_id: AccountId,
    pub sink: Arc<InvalidationSinkInner>,
    pub budget: BudgetGate,
    pub backfill_registry: Arc<BackfillRegistry>,
    pub bandwidth_meter: Option<Arc<bifrost_net_core::BandwidthMeter>>,
}

impl Drop for SlotRegistrations {
    fn drop(&mut self) {
        self.sink.unregister(&self.account_id);
        self.budget.forget(&self.account_id);
        self.backfill_registry.forget_account(&self.account_id);
        if let Some(meter) = &self.bandwidth_meter {
            meter.forget_account(&self.account_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::WorkKind;
    use crate::test_common::{StubAccount, StubFactory};

    /// A factory recording its forget calls, so the tests can pin when (and
    /// whether) the engine reaches the hook.
    struct ForgetRecorder {
        inner: StubFactory,
        forgotten: std::sync::Mutex<Vec<AccountId>>,
    }

    impl AccountFactory for ForgetRecorder {
        fn open(
            &self,
            account_id: AccountId,
        ) -> bifrost_types::AccountFuture<
            Result<bifrost_types::OpenedAccount, bifrost_types::AccountError>,
        > {
            self.inner.open(account_id)
        }

        fn forget_account(&self, account_id: &AccountId) {
            self.forgotten.lock().unwrap().push(account_id.clone());
        }
    }

    fn recorder(opens: usize) -> Arc<ForgetRecorder> {
        Arc::new(ForgetRecorder {
            inner: StubFactory::queue(
                (0..opens)
                    .map(|_| Arc::new(StubAccount::new(Vec::new())))
                    .collect(),
            ),
            forgotten: std::sync::Mutex::new(Vec::new()),
        })
    }

    #[tokio::test(start_paused = true)]
    async fn detach_keeps_factory_state_and_removal_forgets_it_once() {
        let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine");
        let account_id = AccountId("removed".into());
        let factory = recorder(2);
        let dyn_factory: Arc<dyn AccountFactory> = Arc::<ForgetRecorder>::clone(&factory);
        engine
            .attach(account_id.clone(), Arc::clone(&dyn_factory))
            .await
            .expect("attach");
        engine.detach(&account_id).await.expect("detach");
        assert!(
            factory.forgotten.lock().unwrap().is_empty(),
            "a plain detach keeps what the factory learned"
        );
        engine
            .attach(account_id.clone(), dyn_factory)
            .await
            .expect("reattach");
        engine.remove_account(&account_id).await.expect("remove");
        assert_eq!(*factory.forgotten.lock().unwrap(), vec![account_id.clone()]);
        assert!(matches!(
            engine.remove_account(&account_id).await,
            Err(Error::AccountNotAttached(_))
        ));
        assert_eq!(factory.forgotten.lock().unwrap().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn removal_forgets_only_after_a_held_reopen_lock_yields() {
        let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine");
        let account_id = AccountId("removed-mid-reopen".into());
        let factory = recorder(2);
        let dyn_factory: Arc<dyn AccountFactory> = Arc::<ForgetRecorder>::clone(&factory);
        engine
            .attach(account_id.clone(), Arc::clone(&dyn_factory))
            .await
            .expect("attach");
        // Stands in for a reattach that is inside its open: it holds the
        // reopen lock past both of the removal's lock budgets.
        let held = Arc::clone(&engine.slot(&account_id).expect("slot").reopen_lock)
            .lock_owned()
            .await;
        // Removal tears push down, and a reopen lock held past the close
        // phase's budget skips the deletes and always reports them
        // unconfirmed, even with nothing registered.
        assert!(
            matches!(
                engine.remove_account(&account_id).await,
                Err(Error::PushTeardownUnconfirmed { known: 0, .. })
            ),
            "removal answers once the lock budgets are spent, with push unconfirmed"
        );
        assert!(
            factory.forgotten.lock().unwrap().is_empty(),
            "a forget while an open may still run would be repopulated by it"
        );
        assert!(
            engine
                .attach(account_id.clone(), Arc::clone(&dyn_factory))
                .await
                .is_err(),
            "the id stays reserved until the forget lands"
        );
        drop(held);
        for _ in 0..100 {
            if !factory.forgotten.lock().unwrap().is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(*factory.forgotten.lock().unwrap(), vec![account_id.clone()]);
        for _ in 0..100 {
            if !engine.lifecycle_inflight.lock().await.contains(&account_id) {
                break;
            }
            tokio::task::yield_now().await;
        }
        engine
            .attach(account_id, dyn_factory)
            .await
            .expect("the id is reusable once the forget landed");
    }

    #[tokio::test(start_paused = true)]
    async fn retained_slot_neither_pins_writer_drain_nor_retires_a_later_attach() {
        let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine");
        let account_id = AccountId("retained-slot".into());
        let factory: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![
            Arc::new(StubAccount::new(Vec::new())),
            Arc::new(StubAccount::new(Vec::new())),
        ]));
        engine
            .attach(account_id.clone(), Arc::clone(&factory))
            .await
            .expect("attach");
        let retired = engine.slot(&account_id).expect("slot");
        let hold = bifrost_types::ThrottleKey::Account(account_id.clone());
        let known_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        retired.throttles.record(hold.clone(), known_deadline);
        tokio::time::timeout(Duration::from_millis(100), engine.detach(&account_id))
            .await
            .expect("retaining the slot must not spend the writer timeout")
            .expect("detach");
        assert!(matches!(
            retired.writer().get_ledger().await,
            Err(Error::ShuttingDown)
        ));

        engine
            .attach(account_id.clone(), factory)
            .await
            .expect("fresh attach");
        let fresh = engine.slot(&account_id).expect("fresh slot");
        // Removing attach's per-slot view makes this late write extend the
        // successor's hold. Erasing holds on detach instead loses the known
        // deadline below. Both outcomes violate reconnect pacing.
        retired.throttles.record(
            hold.clone(),
            tokio::time::Instant::now() + Duration::from_secs(120),
        );
        let now = tokio::time::Instant::now();
        assert!(
            known_deadline > now,
            "the carryover assertion needs a live hold"
        );
        assert_eq!(
            fresh.throttles.wait_for(&hold, now),
            known_deadline.checked_duration_since(now)
        );
        let handle = bifrost_types::SubscriptionHandle("fresh-handle".into());
        assert!(
            fresh
                .subscriptions
                .record(&[], Some(handle.clone()), Vec::new())
        );
        assert!(!retired.subscriptions.record(
            &[],
            Some(bifrost_types::SubscriptionHandle("late-old-handle".into())),
            Vec::new()
        ));
        drop(retired);
        assert_eq!(fresh.subscriptions.snapshot()[0].handle, handle);
        let permit = engine
            .scheduler
            .budget()
            .acquire(&account_id, WorkKind::Sync)
            .await
            .expect("retired slot cannot forget the replacement's budget");
        drop(permit);
        engine.detach(&account_id).await.expect("final detach");
    }
}

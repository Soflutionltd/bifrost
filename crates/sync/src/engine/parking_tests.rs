use super::*;

use crate::backfill::BackfillState;
use crate::test_common as common;

use bifrost_types::{
    CoverageDomain, InventoryCompletion, InventoryEvent, InventoryPartitioning, PartitionEnd,
    ThrottleKey,
};
use std::sync::Mutex;

struct Harness {
    ctx: SlotContext,
    registry: Arc<BackfillRegistry>,
    walked: Arc<Mutex<Vec<(CursorScope, InventoryPartition)>>>,
    task: tokio::task::JoinHandle<()>,
    receiver: Option<crate::delivery::ChangesReceiver>,
    /// The writer double answers every discard stale while set.
    discard_stale: Arc<std::sync::atomic::AtomicBool>,
    /// How many discards the writer double was asked for.
    discards: Arc<std::sync::atomic::AtomicUsize>,
}

fn scope() -> CursorScope {
    CursorScope::Account
}

async fn drain() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

impl Harness {
    async fn new() -> Self {
        let account_id = AccountId("parking".into());
        let throttles = Arc::new(crate::throttle::ThrottleBucket::new());
        let held = ThrottleKey::Budget(bifrost_types::ThrottleBudget::new("parking-budget"));
        let bucket = Arc::clone(&throttles);
        let key = held.clone();
        let once = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut stub = common::StubAccount::new(vec![scope()]);
        stub.partitioning = InventoryPartitioning::PageCount {
            total: Some(3),
            page_size: Some(1),
        };
        stub.scope_keys = Some(Arc::new(move |s| {
            if *s == scope() {
                vec![key.clone()]
            } else {
                vec![]
            }
        }));
        stub.partition_hook = Some(Arc::new(move |s, p| {
            if *s == scope()
                && *p
                    == (InventoryPartition::Page(
                        bifrost_types::PageWindow::new(0, 1).expect("ordered window"),
                    ))
                && !once.swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                bucket.record(
                    held.clone(),
                    tokio::time::Instant::now() + Duration::from_secs(60),
                );
            }
            vec![
                InventoryEvent::Batch(
                    bifrost_types::InventoryBatch::try_new(
                        vec![],
                        PageBoundary::Final,
                        Duration::ZERO,
                        0,
                        None,
                        bifrost_types::InventoryCoverageReport::complete(CoverageDomain::full(
                            s.clone(),
                        )),
                    )
                    .unwrap(),
                ),
                InventoryEvent::Done(InventoryCompletion::complete(
                    CoverageDomain::full(s.clone()),
                    None,
                    PartitionEnd::MoreBeyond,
                )),
            ]
        }));
        let walked = Arc::<Mutex<Vec<(CursorScope, InventoryPartition)>>>::clone(&stub.walked);
        let caps = stub.caps.clone();
        let account: Arc<dyn Account> = Arc::new(stub);
        let factory = Arc::new(common::StubFactory::queue(vec![]));
        let cursors = Arc::new(CursorRegistry::new());
        cursors.put(common::cursor_for(&scope(), b"initial"));
        let coverage = Arc::new(PendingCoverage::new());
        let (boundary, _) = crate::cancel::Boundary::new();
        let (priority, _) = watch::channel(bifrost_types::Priority::Normal);
        let (bandwidth, _) = watch::channel(None);
        let control = SyncControl::new_with_publications(
            account_id.clone(),
            boundary.clone(),
            priority,
            bandwidth,
            Arc::<PendingCoverage>::clone(&coverage),
        );
        let delivery = Arc::new(ChangeDelivery::with_ring_capacity(64));
        let sentinel_rx = delivery.observe();
        let gate =
            crate::scheduler::BudgetGate::new(crate::scheduler::ConcurrencyBudget::default());
        gate.register(account_id.clone());
        let scheduler = Scheduler::new(crate::SchedulerConfig::default(), gate);
        let (writer_tx, mut writer_rx) = mpsc::channel(16);
        let discard_stale = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let discards = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (stale_handle, discards_handle) = (Arc::clone(&discard_stale), Arc::clone(&discards));
        tokio::spawn(async move {
            while let Some(request) = writer_rx.recv().await {
                match request {
                    WriterRequest::GetLedger { done } => {
                        let _ = done.send(Ok(crate::cursor::DebtLedger::new()));
                    }
                    WriterRequest::GetBackfill { done, .. } => {
                        let _ = done.send(Ok(crate::LaneRead {
                            checkpoint: None,
                            generation: crate::LaneGeneration::default(),
                        }));
                    }
                    WriterRequest::ScopeBarrierBlocked { done, .. } => {
                        let _ = done.send(Ok(false));
                    }
                    WriterRequest::DiscardBackfillProgress { done, .. } => {
                        discards.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let floor = crate::cursor::ScopeFence::for_test(0);
                        let _ = done.send(Ok(
                            if discard_stale.load(std::sync::atomic::Ordering::SeqCst) {
                                crate::engine::writer::DiscardReply::Stale(floor)
                            } else {
                                crate::engine::writer::DiscardReply::Deleted(floor)
                            },
                        ));
                    }
                    _ => panic!("unexpected writer request"),
                }
            }
        });
        let deferred_schema_reset = Arc::new(DeferredSchemaReset::default());
        let ctx = Arc::new_cyclic(|self_ref| crate::engine::context::AccountSlot {
            self_ref: std::sync::Weak::clone(self_ref),
            attachment: 0,
            viewed_scopes: Default::default(),
            cutover_sealed: Default::default(),
            lifecycle_inbox: Arc::new(supervisor::LifecycleInbox::new(Arc::clone(
                &deferred_schema_reset,
            ))),
            deferred_schema_reset,
            bandwidth_budget: None,
            factory,
            current: Arc::new(ArcSwap::from_pointee(crate::types::Incarnation::new(
                account,
                crate::types::Incarnation::initial_generation(),
            ))),
            cursors,
            account_id,
            control,
            throttles,
            boundary: boundary.clone(),
            capabilities: Arc::new(std::sync::RwLock::new(caps)),
            subscriptions: Arc::new(SubscriptionRegistry::new(CancellationToken::new())),
            account_generation_tx: watch::channel(crate::types::AccountGeneration::for_test(0)).0,
            push_retired_tx: watch::channel(crate::types::AccountGeneration::for_test(0)).0,
            push_topology_tx: watch::channel(crate::engine::PushTopologyGeneration::for_test(0)).0,
            push_drain_wait: Duration::from_secs(5),
            close_wait: Duration::from_secs(5),
            reopen_step_wait: Duration::from_secs(120),
            reopen_lock: Arc::new(AsyncMutex::new(())),
            open_skips: Arc::new(Mutex::new(vec![])),
            shutdown: CancellationToken::new(),
            writer: Mutex::new(Some(WriterHandle::new(writer_tx))),
            coverage,
            subscriber_notify: Arc::new(Notify::new()),
            scheduler,
            delivery,
            backfill_capacity: 64,
            reopen_tx: mpsc::channel(8).0,
            deferred_repairs: Arc::new(DeferredScopeRepairs::new()),
            pending_deletions: Arc::default(),
            scope_tokens: Arc::new(Mutex::new(HashMap::new())),
            push_health_tx: watch::channel(crate::push::health::PushHealth {
                generation: crate::types::Incarnation::initial_generation(),
                lanes: Vec::new(),
            })
            .0,
            multiplexer: MultiplexerHandle {
                cancel: CancellationToken::new(),
            },
            _sentinel_rx: sentinel_rx,
            _account_control_sentinel: broadcast::channel(1).1,
            span: tracing::Span::none(),
            workers: Mutex::new(Vec::new()),
            registrations: Mutex::new(None),
        });
        let receiver = Some(ctx.delivery.subscribe(ctx.control.clone()));
        let registry = Arc::new(BackfillRegistry::new());
        let task = tokio::spawn(run_backfill_orchestrator(
            Arc::clone(&ctx),
            BackfillWiring {
                live: Arc::new(LiveSupersedes::new()),
                registry: Arc::clone(&registry),
                config: BackfillConfig::default(),
                fusion_owned_scopes: HashSet::new(),
            },
        ));
        drain().await;
        Self {
            ctx,
            registry,
            walked,
            task,
            receiver,
            discard_stale: stale_handle,
            discards: discards_handle,
        }
    }

    fn partitions(&self) -> Vec<InventoryPartition> {
        self.walked
            .lock()
            .unwrap()
            .iter()
            .filter(|(s, _)| *s == scope())
            .map(|(_, p)| p.clone())
            .collect()
    }

    fn state(&self) -> Option<BackfillState> {
        self.registry.snapshot(&self.ctx.account_id, &scope())
    }

    async fn advance(&self, seconds: u64) {
        tokio::time::advance(Duration::from_secs(seconds)).await;
        drain().await;
    }

    async fn stop(self) {
        self.ctx.shutdown.cancel();
        self.task.await.unwrap();
    }
}

/// The push controls' lock wait ends: busy once the reopen step budget runs
/// out (a reopen, or one stuck behind a stalled store, holds the lock), and
/// not-attached as soon as a detach cancels the slot.
#[tokio::test(start_paused = true)]
async fn a_push_control_lock_wait_is_bounded_and_ends_on_detach() {
    let h = Harness::new().await;
    let held = Arc::clone(&h.ctx.reopen_lock).lock_owned().await;
    let started = tokio::time::Instant::now();
    let busy = super::push_control_lock(&h.ctx).await;
    assert!(matches!(busy, Err(Error::AccountBusy { .. })), "{busy:?}");
    assert_eq!(started.elapsed(), h.ctx.reopen_step_wait);
    let ctx = Arc::clone(&h.ctx);
    let waiting = tokio::spawn(async move { super::push_control_lock(&ctx).await.map(drop) });
    drain().await;
    h.ctx.shutdown.cancel();
    let ended = waiting.await.unwrap();
    assert!(
        matches!(ended, Err(Error::AccountNotAttached(_))),
        "{ended:?}"
    );
    drop(held);
    h.task.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn parking_later_partition_allows_another_scope() {
    let h = Harness::new().await;
    let other = CursorScope::Type(bifrost_types::ObjectType::Email);
    h.ctx.cursors.put(common::cursor_for(&other, b"other"));
    h.advance(1).await;
    assert!(h.walked.lock().unwrap().iter().any(|(s, _)| *s == other));
    assert_eq!(h.partitions().len(), 1);
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn parking_fixed_plan_retries_the_pending_partition() {
    let h = Harness::new().await;
    assert_eq!(h.state(), Some(BackfillState::Throttled));
    h.advance(60).await;
    assert_eq!(
        h.partitions(),
        vec![
            InventoryPartition::Page(bifrost_types::PageWindow::new(0, 1).expect("ordered window")),
            InventoryPartition::Page(bifrost_types::PageWindow::new(1, 2).expect("ordered window")),
            InventoryPartition::Page(bifrost_types::PageWindow::new(2, 3).expect("ordered window"))
        ]
    );
    assert_eq!(h.state(), Some(BackfillState::Completed));
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn parking_page_loss_restarts_without_completion() {
    let mut h = Harness::new().await;
    assert_eq!(
        h.ctx.coverage.undelivered_watermark(&scope()),
        crate::cursor::UndeliveredMark::for_test(0)
    );
    drop(h.receiver.take());
    assert_eq!(
        h.ctx.coverage.undelivered_watermark(&scope()),
        crate::cursor::UndeliveredMark::for_test(1)
    );
    h.receiver = Some(h.ctx.delivery.subscribe(h.ctx.control.clone()));
    h.advance(60).await;
    assert_eq!(h.partitions().len(), 1, "the holed walk must be abandoned");
    assert_eq!(h.state(), Some(BackfillState::RestartingAfterLoss));
    h.advance(5).await;
    assert_eq!(
        h.partitions()[1],
        InventoryPartition::Page(bifrost_types::PageWindow::new(0, 1).expect("ordered window"))
    );
    h.stop().await;
}

/// A retry whose pre-retry discard comes back stale does not walk: a reset
/// replaced the walk the request was stamped for, so every page it published
/// would be fenced. Nor is it an attempt - no backoff - and the next rescan
/// plans it again under the current fence and walks.
#[tokio::test(start_paused = true)]
async fn a_retry_whose_discard_was_stale_replans_without_walking() {
    let mut h = Harness::new().await;
    drop(h.receiver.take());
    h.receiver = Some(h.ctx.delivery.subscribe(h.ctx.control.clone()));
    h.discard_stale
        .store(true, std::sync::atomic::Ordering::SeqCst);
    h.advance(60).await;
    assert_eq!(h.partitions().len(), 1, "the holed walk is abandoned");
    let asked = h.discards.load(std::sync::atomic::Ordering::SeqCst);
    h.advance(5).await;
    assert!(
        h.discards.load(std::sync::atomic::Ordering::SeqCst) > asked,
        "the retry asked for its pre-retry discard"
    );
    assert_eq!(
        h.partitions().len(),
        1,
        "a retry whose discard was stale must not walk under the replaced fence"
    );
    assert_ne!(
        h.state(),
        Some(BackfillState::Retrying),
        "a stale discard is not a failed attempt"
    );

    h.discard_stale
        .store(false, std::sync::atomic::Ordering::SeqCst);
    h.advance(2).await;
    assert_eq!(
        h.partitions().get(1),
        Some(&InventoryPartition::Page(
            bifrost_types::PageWindow::new(0, 1).expect("ordered window")
        )),
        "the next rescan replans it at once, with no backoff, and walks from the beginning"
    );
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn parking_incarnation_change_discards_the_old_walk() {
    let h = Harness::new().await;
    h.ctx.cursors.delete(&scope());
    h.ctx
        .cursors
        .put(common::cursor_for(&scope(), b"replacement"));
    h.advance(60).await;
    assert_eq!(
        h.partitions()[1],
        InventoryPartition::Page(bifrost_types::PageWindow::new(0, 1).expect("ordered window"))
    );
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn parking_resume_preserves_the_original_fence() {
    let h = Harness::new().await;
    assert_eq!(
        h.state(),
        Some(BackfillState::Throttled),
        "the walk must park before the reset"
    );
    h.ctx.coverage.invalidate_scope(&scope());
    h.advance(60).await;
    assert_eq!(
        h.partitions().len(),
        1,
        "reset must reject the pending partition before its provider call"
    );
    assert_eq!(h.state(), Some(BackfillState::Retrying));
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn parking_resume_rechecks_a_longer_hold() {
    let h = Harness::new().await;
    h.ctx.throttles.record(
        ThrottleKey::Budget(bifrost_types::ThrottleBudget::new("parking-budget")),
        tokio::time::Instant::now() + Duration::from_secs(120),
    );
    h.advance(60).await;
    assert_eq!(h.partitions().len(), 1);
    assert_eq!(h.state(), Some(BackfillState::Throttled));
    h.advance(60).await;
    assert_eq!(h.partitions().len(), 3);
    assert_eq!(h.state(), Some(BackfillState::Completed));
    h.stop().await;
}

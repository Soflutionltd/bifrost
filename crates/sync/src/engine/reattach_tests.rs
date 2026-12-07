//! Recovery pacing tests use the engine's own writer and in-process accounts.
use super::establish::{EstablishOrigin, run_establish};
use super::reattach::{
    ReattachScopeStep, RecreateFault, reattach_account_paced, reattach_scope_step,
    reattach_watching, restart_account,
};
use super::recovery::{
    engine_pause, establish_if_absent, handle_schema_incompatible, pacing::RepairPacing,
    re_establish_scope_with_backoff, run_parked_schema_reset,
};
use super::*;
use crate::Control;
use crate::test_common as common;
use bifrost_types::{
    AccountFuture, AttemptCause, Cause, ObjectType, PrimaryCause, ServerCause, ThrottleBudget,
    ThrottleKey, ThrottleScope, TransmissionState,
};
use std::sync::atomic::{AtomicUsize, Ordering};

const SCOPE: CursorScope = CursorScope::Type(ObjectType::Email);

#[tokio::test]
async fn reattach_publishes_capabilities_changed_once_per_nonempty_delta() {
    use tokio::sync::broadcast::error::TryRecvError;

    let initial = common::StubAccount::new(vec![SCOPE]);
    let replacement = || {
        let mut account = common::StubAccount::new(vec![SCOPE]);
        account.caps.blob_digest_pre_download = !initial.caps.blob_digest_pre_download;
        account
    };
    let changed = replacement();
    let unchanged = replacement();
    let expected = bifrost_types::CapabilityDelta::between(&initial.caps, &changed.caps);
    assert!(!expected.is_empty());
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(initial),
        Arc::new(changed),
        Arc::new(unchanged),
    ])))
    .await;
    let mut controls = fixture
        .engine
        .account_control_stream(&fixture.id)
        .expect("control stream");

    for expected in [vec![expected], vec![]] {
        fixture.engine.reattach(&fixture.id).await.expect("cutover");
        // Reattach publishes controls synchronously during cutover.
        let mut changes = Vec::new();
        loop {
            match controls.try_recv() {
                Ok(crate::AccountControl::CapabilitiesChanged(delta)) => changes.push(delta),
                Ok(_) => {}
                Err(TryRecvError::Empty) => break,
                Err(error) => panic!("control stream lost events: {error}"),
            }
        }
        assert_eq!(changes, expected);
    }
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

/// A plain resumed establishment of [`SCOPE`] at its current epoch.
fn resume(ctx: &RecoveryContext<'_>) -> super::recovery::Continuation {
    super::recovery::Continuation {
        epoch: ctx.cursors.lifecycle_epoch(&SCOPE),
        origin: super::recovery::Origin::Resume,
    }
}
fn key() -> ThrottleKey {
    ThrottleKey::Budget(ThrottleBudget::new("repair-test"))
}
fn throttle(seconds: u64) -> AccountError {
    bifrost_types::AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::RateLimited {
        throttle: Default::default(),
        retry_hint: Some(bifrost_types::RetryHint::After(Duration::from_secs(
            seconds,
        ))),
    }))
    .push_cause(Cause::Attempt(AttemptCause::new(TransmissionState::Unsent)))
    .operation(bifrost_types::AccountOperation::EstablishCursor)
    .with_throttle(|throttle| throttle.scope = Some(ThrottleScope::Account))
    .with_throttle(|throttle| throttle.add_budget(ThrottleBudget::new("repair-test")))
    .try_build()
    .expect("valid throttle")
}

struct Fixture {
    engine: SyncEngine,
    slot: Arc<AccountSlot>,
    id: AccountId,
}
impl Fixture {
    async fn new(factory: Arc<dyn AccountFactory>) -> Self {
        Self::with_config(factory, crate::EngineConfig::default()).await
    }
    /// A fixture whose detach phases each get an hour. A test that expects
    /// detach to finish on its own uses this with [`Self::detach_promptly`]:
    /// a teardown phase that waits out its budget then fails the test at once
    /// instead of passing five seconds late.
    async fn with_long_detach(factory: Arc<dyn AccountFactory>) -> Self {
        Self::with_config(
            factory,
            crate::EngineConfig {
                detach_timeout: Duration::from_secs(3600),
                ..crate::EngineConfig::default()
            },
        )
        .await
    }
    async fn with_config(factory: Arc<dyn AccountFactory>, config: crate::EngineConfig) -> Self {
        Self::with_seed(factory, config, []).await
    }
    async fn with_seed(
        factory: Arc<dyn AccountFactory>,
        config: crate::EngineConfig,
        cursors: impl IntoIterator<Item = bifrost_types::ChangeCursor>,
    ) -> Self {
        let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
            .config(config)
            .build()
            .expect("engine");
        let id = AccountId("repair".into());
        let mut cursors = cursors.into_iter().peekable();
        if cursors.peek().is_some() {
            let fence = engine
                .checkpoints
                .claim_attachment(&id)
                .await
                .expect("seed ownership");
            for cursor in cursors {
                engine
                    .checkpoints
                    .put_change_cursor(&id, fence, cursor)
                    .await
                    .expect("seed cursor");
            }
        }
        engine.attach(id.clone(), factory).await.expect("attach");
        let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
        Self { engine, slot, id }
    }
    fn writer(&self) -> WriterHandle {
        self.slot.writer()
    }
    fn ctx<'a>(&'a self, writer: &'a WriterHandle) -> RecoveryContext<'a> {
        self.slot.recovery(writer)
    }
    /// Detach, failing if any teardown phase has to wait out its budget. The
    /// caller must have dropped every `WriterHandle` it took: a live handle
    /// keeps the ack writer's request channel open, so the writer phase cannot
    /// finish until its budget aborts it.
    async fn detach_promptly(&self) {
        tokio::time::timeout(Duration::from_secs(10), self.engine.detach(&self.id))
            .await
            .expect("detach waited out a teardown budget")
            .expect("detach");
    }
    fn hold(&self, seconds: u64) {
        self.slot.throttles.record(
            key(),
            tokio::time::Instant::now() + Duration::from_secs(seconds),
        );
    }
}
fn account() -> common::StubAccount {
    let mut account = common::StubAccount::new(vec![]);
    account.scope_keys = Some(Arc::new(|_| vec![key()]));
    account
}

#[tokio::test]
async fn engine_auto_pause_preserves_stop_before_a_waiter_observes_it() {
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::new(
        account(),
    )])))
    .await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let mut boundary = fixture.slot.boundary.clone().subscribe();

    engine_pause(&ctx, PauseReason::RetryBudgetExhausted);
    assert_eq!(boundary.peek(), BoundaryRequest::Pause);
    fixture.slot.boundary.set(BoundaryRequest::Stop);
    // Recovery finishes after detach, before the watcher consumes Stop.
    // Watch updates coalesce, so a blind Pause would erase its only exit signal.
    engine_pause(&ctx, PauseReason::OperatorOverrideRequired);
    assert_eq!(boundary.changed().await, Some(BoundaryRequest::Stop));
    assert_eq!(boundary.peek(), BoundaryRequest::Stop);
}

#[tokio::test]
async fn engine_resume_preserves_stop_before_slot_removal() {
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::new(
        account(),
    )])))
    .await;
    // Exercise the write itself while the slot is still reachable. Detach
    // normally removes it first, but Stop must not depend on that lookup order.
    fixture.slot.boundary.set(BoundaryRequest::Stop);
    fixture.engine.resume_account(&fixture.id).expect("resume");
    assert_eq!(fixture.slot.boundary.snapshot(), BoundaryRequest::Stop);
}

async fn turns() {
    for _ in 0..30 {
        tokio::task::yield_now().await;
    }
}
async fn step(seconds: u64) {
    tokio::time::advance(Duration::from_secs(seconds)).await;
    turns().await;
}
fn calls(account: &common::StubAccount) -> usize {
    account.established.lock().expect("calls").len()
}

/// A quarantined scope leaves push coverage and rejoins on the next committed
/// live cursor, both on the account instance the recovery ran against.
#[tokio::test]
async fn a_disabled_scope_is_withdrawn_from_push_and_restored_by_re_establishment() {
    let account = Arc::new(common::StubAccount::new(vec![]));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::<
        common::StubAccount,
    >::clone(
        &account
    )])))
    .await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let revoked = bifrost_types::AccountErrorBuilder::new(PrimaryCause::State(
        bifrost_types::StateCause::ScopeRevoked {
            scope: SCOPE.clone(),
        },
    ))
    .operation(bifrost_types::AccountOperation::SyncChanges)
    .try_build()
    .expect("valid revocation");
    super::recovery::disable_scope(&ctx, SCOPE.clone(), revoked).await;
    let eligibility = || account.push_log.eligibility.lock().expect("log").clone();
    assert_eq!(eligibility(), vec![(SCOPE.clone(), true)]);
    re_establish_scope_with_backoff(
        &ctx,
        SCOPE,
        &ctx.control,
        fixture.slot.coverage.scope_fence(&SCOPE),
        resume(&ctx),
    )
    .await;
    assert!(fixture.slot.cursors.snapshot(&SCOPE).is_some());
    assert_eq!(
        eligibility(),
        vec![(SCOPE.clone(), true), (SCOPE.clone(), false)]
    );
}

#[tokio::test(start_paused = true)]
async fn repair_declared_hold_blocks_first_attempt_and_clears() {
    let account = Arc::new(account());
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::<
        common::StubAccount,
    >::clone(
        &account
    )])))
    .await;
    fixture.hold(20);
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let repair = re_establish_scope_with_backoff(
        &ctx,
        SCOPE,
        &ctx.control,
        crate::cursor::ScopeFence::for_test(0),
        resume(&ctx),
    );
    tokio::pin!(repair);
    tokio::select! { biased; () = &mut repair => panic!("repair ignored hold"), () = turns() => {} }
    assert_eq!(calls(&account), 0);
    step(19).await;
    tokio::select! { biased; () = &mut repair => panic!("repair ran early"), () = turns() => {} }
    assert_eq!(calls(&account), 0);
    step(1).await;
    repair.await;
    assert_eq!(calls(&account), 1);
}

fn failing_inventory(seconds: u64, failures: usize) -> Arc<common::StubAccount> {
    let mut account = account();
    account.establishment = |_| CursorEstablishment::EstablishViaInventory;
    let count = AtomicUsize::new(0);
    account.inventory_hook = Some(Arc::new(move |scope| {
        if count.fetch_add(1, Ordering::SeqCst) < failures {
            vec![bifrost_types::InventoryEvent::Terminated(throttle(seconds))]
        } else {
            common::establishing_inventory()(scope)
        }
    }));
    Arc::new(account)
}

#[tokio::test(start_paused = true)]
async fn repair_429_is_recorded_for_another_lane() {
    let account = failing_inventory(20, 1);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::<
        common::StubAccount,
    >::clone(
        &account
    )])))
    .await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let repair = re_establish_scope_with_backoff(
        &ctx,
        SCOPE,
        &ctx.control,
        crate::cursor::ScopeFence::for_test(0),
        resume(&ctx),
    );
    tokio::pin!(repair);
    tokio::select! { biased; () = &mut repair => panic!("repair finished"), () = turns() => {} }
    assert_eq!(calls(&account), 1);
    assert_eq!(
        crate::throttle::throttle_wait(&ctx.throttles, &AccountId("peer".into()), &[key()]),
        Some(Duration::from_secs(20))
    );
}

#[tokio::test(start_paused = true)]
async fn repair_throttle_wait_replaces_jitter_without_spending_attempts() {
    let account = failing_inventory(20, 2);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::<
        common::StubAccount,
    >::clone(
        &account
    )])))
    .await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let repair = re_establish_scope_with_backoff(
        &ctx,
        SCOPE,
        &ctx.control,
        crate::cursor::ScopeFence::for_test(0),
        resume(&ctx),
    );
    tokio::pin!(repair);
    for expected in 1..=2 {
        tokio::select! { biased; () = &mut repair => panic!("repair finished early"), () = turns() => {} }
        assert_eq!(calls(&account), expected);
        step(19).await;
        tokio::select! { biased; () = &mut repair => panic!("repair ignored hold"), () = turns() => {} }
        assert_eq!(calls(&account), expected);
        step(1).await;
    }
    // Exactly the two holds, with no jitter delay appended to either.
    tokio::select! { biased; () = &mut repair => {}, () = turns() => panic!("extra retry delay") }
    assert_eq!(calls(&account), 3);
}

#[tokio::test(start_paused = true)]
async fn repair_wait_allowance_expires_without_provider_call() {
    let account = Arc::new(account());
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::<
        common::StubAccount,
    >::clone(
        &account
    )])))
    .await;
    fixture.hold(600);
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let mut events = ctx.delivery.observe();
    let repair = re_establish_scope_with_backoff(
        &ctx,
        SCOPE,
        &ctx.control,
        crate::cursor::ScopeFence::for_test(0),
        resume(&ctx),
    );
    tokio::pin!(repair);
    tokio::select! { biased; () = &mut repair => panic!("ignored hold"), () = turns() => {} }
    // Poll only after BOTH timers are ready: expiry must still win.
    step(600).await;
    repair.await;
    assert_eq!(calls(&account), 0);
    let event = events.try_recv().expect("wait exhaustion warning");
    assert!(format!("{:?}", event.event).contains("recovery wait budget exhausted"));
}

struct RetryFactory {
    initial: Arc<common::StubAccount>,
    replacement: Arc<common::StubAccount>,
    opens: AtomicUsize,
}
impl AccountFactory for RetryFactory {
    fn open(
        &self,
        _: AccountId,
    ) -> AccountFuture<Result<bifrost_types::OpenedAccount, AccountError>> {
        let count = self.opens.fetch_add(1, Ordering::SeqCst);
        let result = match count {
            0 => Ok(bifrost_types::OpenedAccount {
                account: Arc::<common::StubAccount>::clone(&self.initial),
                skipped_scopes: vec![],
            }),
            1 => Err(throttle(20)),
            _ => Ok(bifrost_types::OpenedAccount {
                account: Arc::<common::StubAccount>::clone(&self.replacement),
                skipped_scopes: vec![],
            }),
        };
        Box::pin(async move { result })
    }
}
#[tokio::test(start_paused = true)]
async fn repair_restart_waits_before_opening_next_replacement() {
    let factory = Arc::new(RetryFactory {
        initial: Arc::new(account()),
        replacement: Arc::new(account()),
        opens: AtomicUsize::new(0),
    });
    let fixture = Fixture::new(Arc::<RetryFactory>::clone(&factory)).await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let restart = restart_account(&ctx);
    tokio::pin!(restart);
    tokio::select! { biased; _ = &mut restart => panic!("restart finished"), () = turns() => {} }
    step(19).await;
    tokio::select! { biased; _ = &mut restart => panic!("restart ignored hold"), () = turns() => {} }
    assert_eq!(factory.opens.load(Ordering::SeqCst), 2);
    step(1).await;
    assert!(restart.await.is_some());
    assert_eq!(factory.opens.load(Ordering::SeqCst), 3);
}

struct ExhaustingRetryFactory {
    initial: Arc<common::StubAccount>,
    opens: AtomicUsize,
    retry_error: AccountError,
}
impl AccountFactory for ExhaustingRetryFactory {
    fn open(
        &self,
        _: AccountId,
    ) -> AccountFuture<Result<bifrost_types::OpenedAccount, AccountError>> {
        let count = self.opens.fetch_add(1, Ordering::SeqCst);
        let result = if count == 0 {
            Ok(bifrost_types::OpenedAccount {
                account: Arc::<common::StubAccount>::clone(&self.initial),
                skipped_scopes: vec![],
            })
        } else {
            Err(self.retry_error.clone())
        };
        Box::pin(async move { result })
    }
}

#[tokio::test(start_paused = true)]
async fn account_restart_exhaustion_names_failed_open() {
    let retry_error = throttle(0);
    let factory = Arc::new(ExhaustingRetryFactory {
        initial: Arc::new(account()),
        opens: AtomicUsize::new(0),
        retry_error: retry_error.clone(),
    });
    let concrete_factory: Arc<ExhaustingRetryFactory> = Arc::clone(&factory);
    let factory_trait: Arc<dyn AccountFactory> = concrete_factory;
    let fixture = Fixture::new(factory_trait).await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let mut changes = ctx.delivery.observe();

    assert!(restart_account(&ctx).await.is_none());

    assert_eq!(factory.opens.load(Ordering::SeqCst), 4);
    let event = changes.try_recv().expect("account exhaustion event");
    assert_eq!(event.scope, EventScope::Account);
    let SyncEvent::Terminated(error) = event.event.as_ref() else {
        panic!("exhaustion publishes a termination")
    };
    assert_ne!(error.message_key(), retry_error.message_key());
    assert_eq!(
        error.operation(),
        Some(bifrost_types::AccountOperation::Discover)
    );
    assert_eq!(
        error.recovery(),
        &bifrost_types::RecoveryClass::Engine(
            bifrost_types::EngineDirective::OperatorOverrideRequired {
                reason: bifrost_types::OperatorOverrideReason::AccountOpenRetryBudgetExhausted,
            }
        )
    );
    assert_eq!(
        error.scope(),
        Some(&bifrost_types::ErrorScope::Cursor(CursorScope::Account))
    );
}

#[tokio::test(start_paused = true)]
async fn account_restart_exhaustion_names_failed_topology_discovery() {
    assert_account_discovery_exhaustion(|| {
        let replacement = account();
        replacement.discover_fail.store(true, Ordering::SeqCst);
        replacement
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn account_restart_exhaustion_names_failed_membership_read() {
    assert_account_discovery_exhaustion(|| {
        let mut replacement = account();
        *replacement
            .memberships_error
            .get_mut()
            .expect("membership error") = Some(common::close_refused());
        replacement
    })
    .await;
}

async fn assert_account_discovery_exhaustion(replacement: impl Fn() -> common::StubAccount) {
    let replacements: Vec<_> = (0..3).map(|_| Arc::new(replacement())).collect();
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(
        std::iter::once(Arc::new(account()))
            .chain(replacements.iter().cloned())
            .collect(),
    )))
    .await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let mut changes = ctx.delivery.observe();

    assert!(restart_account(&ctx).await.is_none());
    for replacement in replacements {
        assert_eq!(replacement.discover_calls.load(Ordering::SeqCst), 1);
    }

    let event = changes.try_recv().expect("account exhaustion event");
    assert_eq!(event.scope, EventScope::Account);
    let SyncEvent::Terminated(error) = event.event.as_ref() else {
        panic!("exhaustion publishes a termination")
    };
    assert_eq!(
        error.operation(),
        Some(bifrost_types::AccountOperation::Discover)
    );
    assert_eq!(
        error.recovery(),
        &bifrost_types::RecoveryClass::Engine(
            bifrost_types::EngineDirective::OperatorOverrideRequired {
                reason: bifrost_types::OperatorOverrideReason::AccountDiscoveryRetryBudgetExhausted,
            }
        )
    );
}

#[tokio::test(start_paused = true)]
async fn repair_replacement_uses_its_own_declared_keys() {
    let initial = Arc::new(common::StubAccount::new(vec![]));
    let mut replacement = account();
    replacement.scopes = vec![SCOPE];
    let replacement = Arc::new(replacement);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        initial,
        Arc::<common::StubAccount>::clone(&replacement),
    ])))
    .await;
    fixture.hold(20);
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let restart = restart_account(&ctx);
    tokio::pin!(restart);
    tokio::select! { biased; _ = &mut restart => panic!("replacement ignored declaration"), () = turns() => {} }
    assert_eq!(calls(&replacement), 0);
    step(20).await;
    assert!(restart.await.is_some());
    assert_eq!(calls(&replacement), 1);
}

#[tokio::test(start_paused = true)]
async fn repair_first_attempt_honours_hold_recorded_by_another_lane() {
    let account = Arc::new(account());
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::<
        common::StubAccount,
    >::clone(
        &account
    )])))
    .await;
    let error = throttle(20);
    let crate::recovery::RecoveryPlan::Retry(advice) =
        crate::recovery::plan_recovery(error.clone())
    else {
        panic!("retry")
    };
    crate::throttle::record_throttle(
        &fixture.slot.throttles,
        &AccountId("other-lane".into()),
        &advice,
        &error,
    );
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let repair = re_establish_scope_with_backoff(
        &ctx,
        SCOPE,
        &ctx.control,
        crate::cursor::ScopeFence::for_test(0),
        resume(&ctx),
    );
    tokio::pin!(repair);
    tokio::select! { biased; () = &mut repair => panic!("first attempt ignored existing hold"), () = turns() => {} }
    assert_eq!(calls(&account), 0);
    step(20).await;
    repair.await;
    assert_eq!(calls(&account), 1);
}

#[tokio::test(start_paused = true)]
async fn repair_wait_allowance_is_cumulative_across_hold_extensions() {
    let account = Arc::new(account());
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::<
        common::StubAccount,
    >::clone(
        &account
    )])))
    .await;
    fixture.hold(200);
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let repair = re_establish_scope_with_backoff(
        &ctx,
        SCOPE,
        &ctx.control,
        crate::cursor::ScopeFence::for_test(0),
        resume(&ctx),
    );
    tokio::pin!(repair);
    tokio::select! { biased; () = &mut repair => panic!("ignored hold"), () = turns() => {} }
    step(100).await;
    fixture.hold(300);
    step(100).await;
    tokio::select! { biased; () = &mut repair => panic!("repair finished before allowance"), () = turns() => {} }
    step(100).await;
    repair.await;
    assert_eq!(calls(&account), 0);
}

struct CountingQueue {
    inner: common::StubFactory,
    opens: AtomicUsize,
}
impl AccountFactory for CountingQueue {
    fn open(
        &self,
        id: AccountId,
    ) -> AccountFuture<Result<bifrost_types::OpenedAccount, AccountError>> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        self.inner.open(id)
    }
}

#[tokio::test(start_paused = true)]
async fn repair_restart_carries_failed_scope_keys_across_replacement_close() {
    let initial = Arc::new(common::StubAccount::new(vec![]));
    let mut failed = account();
    failed.scopes = vec![SCOPE];
    // A walk's failure no longer fails the replacement: reattach defers its
    // inventory walks behind the cutover (`WalkPolicy`). The establishment
    // call itself still runs in staging.
    failed.establish_error = Some(|| throttle(20));
    let failed = Arc::new(failed);
    let factory = Arc::new(CountingQueue {
        inner: common::StubFactory::queue(vec![
            initial,
            Arc::<common::StubAccount>::clone(&failed),
            Arc::new(account()),
        ]),
        opens: AtomicUsize::new(0),
    });
    let fixture = Fixture::new(Arc::<CountingQueue>::clone(&factory)).await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let restart = restart_account(&ctx);
    tokio::pin!(restart);
    tokio::select! { biased; _ = &mut restart => panic!("replacement unexpectedly succeeded"), () = turns() => {} }
    assert_eq!(calls(&failed), 1);
    assert_eq!(failed.closed.load(Ordering::SeqCst), 1);
    // This extends only the failed scope's declared key, beyond its local hint.
    fixture.hold(40);
    step(20).await;
    tokio::select! { biased; _ = &mut restart => panic!("lost failed replacement declaration"), () = turns() => {} }
    assert_eq!(factory.opens.load(Ordering::SeqCst), 2);
    step(20).await;
    assert!(restart.await.is_some());
    assert_eq!(factory.opens.load(Ordering::SeqCst), 3);
}

async fn writer_boundary_case(stored_inventory: bool, exhaust: bool) {
    let mut account = account();
    account.resume_inventory = stored_inventory;
    let account = Arc::new(account);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::clone(
        &account,
    )])))
    .await;
    let (writer_tx, mut writer_rx) = mpsc::channel(8);
    let writer = WriterHandle::new(writer_tx);
    let ctx = fixture.ctx(&writer);
    let mut pacing = RepairPacing::default();
    let mut walk_fence = PendingCoverage::initial_fence();
    let mut purge = crate::engine::establish::PurgeEvidence::None;
    if exhaust {
        fixture.hold(100);
    }
    let establish = run_establish(
        &fixture.id,
        account.as_ref(),
        SCOPE,
        Arc::clone(&ctx.cursors),
        &writer,
        Arc::clone(&ctx.delivery),
        &ctx.control,
        Arc::clone(&ctx.coverage),
        false,
        &ctx.shutdown,
        None,
        &ctx,
        &mut pacing,
        &mut walk_fence,
        ctx.cursors.lifecycle_epoch(&SCOPE),
        &mut purge,
        crate::engine::establish::WalkPolicy::Walk,
        None,
    );
    tokio::pin!(establish);
    if exhaust {
        tokio::select! { biased; _ = &mut establish => panic!("ignored initial hold"), () = turns() => {} }
        step(100).await;
    }
    let request = tokio::select! {
        biased;
        _ = &mut establish => panic!("establishment must await writer response"),
        request = writer_rx.recv() => request.expect("cursor read"),
    };
    let WriterRequest::GetChangeCursorClassified { done, .. } = request else {
        panic!("cursor read")
    };
    // Admission now follows the stored-cursor read, so a hold that elapsed
    // while the engine awaited the writer is not charged to the allowance.
    // Only the hold observed after the response is, and it must exceed the
    // whole 300s allowance on its own to exhaust it.
    fixture.hold(if exhaust { 350 } else { 20 });
    let stored = stored_inventory.then(|| common::cursor_for(&SCOPE, b"inventory"));
    done.send(Ok(crate::ChangeLaneRead {
        backfill_generation: crate::LaneGeneration::default(),
        row_tag: None,
        generation: crate::LaneGeneration::default(),
        checkpoint: stored,
    }))
    .expect("answer cursor read");
    tokio::select! { biased; _ = &mut establish => panic!("writer response bypassed new hold"), () = turns() => {} }
    assert_eq!(calls(&account), 0);
    assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 0);
    if exhaust {
        step(200).await;
        let result = establish.await;
        assert!(matches!(result, Err(Error::WaitBudgetExhausted)));
        assert_eq!(calls(&account), 0);
        assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 0);
    } else {
        step(19).await;
        tokio::select! { biased; _ = &mut establish => panic!("hold ended early"), () = turns() => {} }
        assert_eq!(calls(&account), 0);
        assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 0);
        step(1).await;
        let request = tokio::select! {
            biased;
            _ = &mut establish => panic!("establishment finished before recording the demand"),
            request = writer_rx.recv() => request.expect("rebaseline demand"),
        };
        let WriterRequest::EnsureRebaselineDemand { done, .. } = request else {
            panic!("expected a demand after the hold");
        };
        done.send(Ok(())).expect("confirm demand is durable");
        assert!(establish.await.is_ok());
        assert_eq!(calls(&account), usize::from(!stored_inventory));
        assert_eq!(
            account.inventory_calls.load(Ordering::SeqCst),
            usize::from(stored_inventory)
        );
    }
}

/// What `run_establish` reports for its resume read's refusals. A change
/// retirement the writer owns is waited out (a deferral, nothing condemned),
/// a refused bare purge is owed, and an unreadable row is reported as such so
/// a reattach can stage it rather than fail. Bites: before, a retirement in
/// flight was reported as a failed purge, which parked a restart over it.
#[tokio::test(start_paused = true)]
async fn the_resume_read_refusals_report_their_own_evidence() {
    use crate::engine::establish::PurgeEvidence;
    use crate::engine::writer::ChangeRead;
    let cases: [(fn() -> ChangeRead, PurgeEvidence); 3] = [
        (
            || ChangeRead::Pending(Error::LaneRetirementPending),
            PurgeEvidence::Deferred { reset: false },
        ),
        (
            || ChangeRead::PurgeBlocked(Error::CheckpointStore("refused".into())),
            PurgeEvidence::Failed(None),
        ),
        (
            || ChangeRead::Failed(Error::SchemaIncompatible),
            PurgeEvidence::Unreadable,
        ),
    ];
    for (answer, expected) in cases {
        let account = Arc::new(account());
        let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::clone(
            &account,
        )])))
        .await;
        let (writer_tx, mut writer_rx) = mpsc::channel(8);
        let writer = WriterHandle::new(writer_tx);
        let ctx = fixture.ctx(&writer);
        let answering = tokio::spawn(async move {
            let Some(WriterRequest::GetChangeCursorClassified { done, .. }) =
                writer_rx.recv().await
            else {
                panic!("establishment starts with the classified read")
            };
            done.send(Err(answer())).expect("answer the read");
            writer_rx
        });
        let mut pacing = RepairPacing::default();
        let mut walk_fence = PendingCoverage::initial_fence();
        let mut purge = PurgeEvidence::None;
        let result = run_establish(
            &fixture.id,
            account.as_ref(),
            SCOPE,
            Arc::clone(&ctx.cursors),
            &writer,
            Arc::clone(&ctx.delivery),
            &ctx.control,
            Arc::clone(&ctx.coverage),
            false,
            &ctx.shutdown,
            Some(crate::engine::writer::ReattachClaim::for_test(44)),
            &ctx,
            &mut pacing,
            &mut walk_fence,
            ctx.cursors.lifecycle_epoch(&SCOPE),
            &mut purge,
            crate::engine::establish::WalkPolicy::Walk,
            None,
        )
        .await;
        assert!(result.is_err());
        assert_eq!(purge, expected);
        let mut writer_rx = answering.await.expect("answering task");
        assert!(writer_rx.try_recv().is_err(), "nothing was reset");
    }
}

#[tokio::test(start_paused = true)]
async fn unreadable_stored_envelope_returns_error_without_reset_request() {
    let account = Arc::new(account());
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::clone(
        &account,
    )])))
    .await;
    let (writer_tx, mut writer_rx) = mpsc::channel(8);
    let writer = WriterHandle::new(writer_tx);
    let ctx = fixture.ctx(&writer);
    let mut invalid = common::cursor_for(&SCOPE, b"legacy-page");
    invalid.envelope_version = bifrost_types::TraitEnvelopeVersion::new(u32::MAX);
    let mut pacing = RepairPacing::default();
    let mut walk_fence = PendingCoverage::initial_fence();
    let mut purge = crate::engine::establish::PurgeEvidence::None;
    let establish = run_establish(
        &fixture.id,
        account.as_ref(),
        SCOPE,
        Arc::clone(&ctx.cursors),
        &writer,
        Arc::clone(&ctx.delivery),
        &ctx.control,
        Arc::clone(&ctx.coverage),
        false,
        &ctx.shutdown,
        Some(crate::engine::writer::ReattachClaim::for_test(44)),
        &ctx,
        &mut pacing,
        &mut walk_fence,
        ctx.cursors.lifecycle_epoch(&SCOPE),
        &mut purge,
        crate::engine::establish::WalkPolicy::Walk,
        None,
    );
    tokio::pin!(establish);

    let request = tokio::select! {
        request = writer_rx.recv() => request.expect("stored cursor read"),
        _result = &mut establish => panic!("establishment finished before reading the cursor"),
    };
    let WriterRequest::GetChangeCursorClassified {
        scope,
        claim_for,
        done,
    } = request
    else {
        panic!("establishment starts with the serialized cursor read")
    };
    assert_eq!(scope, SCOPE);
    assert_eq!(
        claim_for,
        Some(crate::engine::writer::ReattachClaim::for_test(44))
    );
    done.send(Ok(crate::ChangeLaneRead {
        backfill_generation: crate::LaneGeneration::default(),
        row_tag: None,
        generation: crate::LaneGeneration::default(),
        checkpoint: Some(invalid),
    }))
    .expect("answer cursor read");

    let result = establish.await;
    let Err(Error::Account(error)) = result else {
        panic!("unreadable stored envelope is returned as a classified error")
    };
    assert!(matches!(
        error.recovery(),
        bifrost_types::RecoveryClass::Engine(bifrost_types::EngineDirective::SchemaIncompatible)
    ));
    assert!(account.established.lock().expect("established").is_empty());
    assert!(writer_rx.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn round1_writer_response_rechecks_before_initial_establishment() {
    writer_boundary_case(false, false).await;
}
#[tokio::test(start_paused = true)]
async fn round1_writer_response_rechecks_before_inventory_resume() {
    writer_boundary_case(true, false).await;
}
#[tokio::test(start_paused = true)]
async fn round1_writer_response_keeps_cumulative_wait_allowance() {
    writer_boundary_case(false, true).await;
}

async fn lock_boundary_case(exhaust: bool) {
    use crate::Control;
    let factory = Arc::new(CountingQueue {
        inner: common::StubFactory::queue(vec![Arc::new(account()), Arc::new(account())]),
        opens: AtomicUsize::new(0),
    });
    let fixture = Fixture::new(Arc::<CountingQueue>::clone(&factory)).await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let lock = ctx.reopen_lock.lock().await;
    let restart = restart_account(&ctx);
    tokio::pin!(restart);
    tokio::select! { biased; _ = &mut restart => panic!("restart must queue on lock"), () = turns() => {} }
    assert_eq!(factory.opens.load(Ordering::SeqCst), 1);
    ctx.throttles.record(
        ThrottleKey::Account(fixture.id.clone()),
        tokio::time::Instant::now() + Duration::from_secs(if exhaust { 600 } else { 20 }),
    );
    drop(lock);
    tokio::select! { biased; _ = &mut restart => panic!("lock acquisition bypassed hold"), () = turns() => {} }
    assert_eq!(factory.opens.load(Ordering::SeqCst), 1);
    assert!(
        ctx.reopen_lock.try_lock().is_ok(),
        "throttle wait retained reopen lock"
    );
    // A pause must see quiescence while the restart waits, proving the
    // registration was released as well as the lock.
    tokio::select! {
        biased;
        result = ctx.control.pause() => { result.expect("pause reaches quiescence"); }
        () = turns() => panic!("throttle wait retained activity"),
    }
    ctx.control.resume();
    if exhaust {
        step(300).await;
        assert!(restart.await.is_none());
        assert_eq!(factory.opens.load(Ordering::SeqCst), 1);
    } else {
        step(19).await;
        tokio::select! { biased; _ = &mut restart => panic!("opened before hold expired"), () = turns() => {} }
        assert_eq!(factory.opens.load(Ordering::SeqCst), 1);
        step(1).await;
        assert!(restart.await.is_some());
        assert_eq!(factory.opens.load(Ordering::SeqCst), 2);
    }
}
#[tokio::test(start_paused = true)]
async fn round1_restart_rechecks_after_lock_and_releases_admission() {
    lock_boundary_case(false).await;
}
#[tokio::test(start_paused = true)]
async fn round1_restart_lock_hold_obeys_wait_allowance() {
    lock_boundary_case(true).await;
}

fn teardown_throttle(seconds: u64, budget: Option<&str>) -> AccountError {
    let builder =
        bifrost_types::AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::RateLimited {
            throttle: Default::default(),
            retry_hint: Some(bifrost_types::RetryHint::After(Duration::from_secs(
                seconds,
            ))),
        }))
        .push_cause(Cause::Attempt(AttemptCause::new(TransmissionState::Unsent)))
        .with_throttle(|throttle| throttle.scope = Some(ThrottleScope::CurrentOperation));
    let builder = if let Some(budget) = budget {
        builder.with_throttle(|throttle| throttle.add_budget(ThrottleBudget::new(budget)))
    } else {
        builder
    };
    builder.try_build().expect("teardown throttle")
}
fn subscription(handle: &str, unconfirmed: bool) -> RegisteredSubscription {
    RegisteredSubscription {
        handle: bifrost_types::SubscriptionHandle(handle.into()),
        scopes: vec![],
        state: if unconfirmed {
            crate::push::subscription::SubscriptionState::Orphan
        } else {
            crate::push::subscription::SubscriptionState::Live
        },
    }
}

#[tokio::test(start_paused = true)]
async fn round1_teardown_records_every_refusal_before_next_call() {
    let bucket = Arc::new(std::sync::Mutex::new(
        None::<Arc<crate::throttle::ThrottleBucket>>,
    ));
    let observed_bucket = Arc::clone(&bucket);
    let mut initial = account();
    initial.unsubscribe_error_hook = Some(Arc::new(move |handle| {
        if handle.0 == "third" || handle.0 == "fourth" {
            let preceding = if handle.0 == "third" {
                "second"
            } else {
                "third"
            };
            let bucket = observed_bucket.lock().expect("bucket handle");
            let wait = crate::throttle::throttle_wait(
                bucket.as_ref().expect("installed bucket"),
                &AccountId("peer".into()),
                &[ThrottleKey::Budget(ThrottleBudget::new(preceding))],
            );
            assert!(
                wait.is_some(),
                "preceding teardown failure was not recorded immediately"
            );
        }
        Some(match handle.0.as_str() {
            "first" => common::push_teardown_refused(),
            "second" => teardown_throttle(20, Some("second")),
            "third" => teardown_throttle(40, Some("third")),
            _ => teardown_throttle(5, None),
        })
    }));
    let factory = Arc::new(common::StubFactory::queue(vec![
        Arc::new(initial),
        Arc::new(account()),
    ]));
    let fixture = Fixture::new(factory).await;
    *bucket.lock().expect("install bucket") = Some(Arc::clone(&fixture.slot.throttles));
    fixture
        .slot
        .subscriptions
        .replace(
            vec![
                subscription("first", false),
                subscription("second", false),
                subscription("third", true),
                subscription("fourth", true),
            ],
            &[],
            &[],
        )
        .expect("install subscriptions");
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let (reopen, activity, next) = open_replacement(&ctx)
        .await
        .unwrap_or_else(|_| panic!("open"));
    let mut pacing = RepairPacing::default();
    let result = reattach_account_paced(
        &ctx,
        reopen,
        activity,
        next,
        &mut pacing,
        RecreateFault::Abort,
    )
    .await;
    assert!(
        matches!(result, Err(Error::Account(ref error)) if error.kind() == common::push_teardown_refused().kind()),
        "the first refusal must remain the returned error"
    );
    assert!(
        pacing.local_deadline.is_none(),
        "DELETE holds belong to their handles"
    );
}

#[tokio::test(start_paused = true)]
async fn round1_teardown_records_unconfirmed_refusal_even_when_swap_succeeds() {
    let mut initial = account();
    initial.unsubscribe_error_hook =
        Some(Arc::new(|_| Some(teardown_throttle(40, Some("orphan")))));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(initial),
        Arc::new(account()),
    ])))
    .await;
    fixture
        .slot
        .subscriptions
        .replace(vec![subscription("orphan", true)], &[], &[])
        .expect("subscriptions");
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let (reopen, activity, next) = open_replacement(&ctx)
        .await
        .unwrap_or_else(|_| panic!("open"));
    let mut pacing = RepairPacing::default();
    assert!(
        reattach_account_paced(
            &ctx,
            reopen,
            activity,
            next,
            &mut pacing,
            RecreateFault::Abort
        )
        .await
        .is_ok()
    );
    assert_eq!(
        crate::throttle::throttle_wait(
            &ctx.throttles,
            &AccountId("peer".into()),
            &[ThrottleKey::Budget(ThrottleBudget::new("orphan"))]
        ),
        Some(Duration::from_secs(40))
    );
}

#[tokio::test(start_paused = true)]
async fn round1_local_deadline_keeps_longest_across_shorter_and_unthrottled_failures() {
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::new(
        account(),
    )])))
    .await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let mut pacing = RepairPacing::default();
    pacing.observe(&ctx, &teardown_throttle(60, None));
    let longest = pacing.local_deadline;
    pacing.observe(&ctx, &teardown_throttle(10, None));
    assert_eq!(
        pacing.local_deadline, longest,
        "shorter refusal shortened local hold"
    );
    pacing.observe(&ctx, &common::push_teardown_refused());
    assert_eq!(
        pacing.local_deadline, longest,
        "unthrottled refusal cleared local hold"
    );
}

fn peer_hold(ctx: &RecoveryContext<'_>, budget: &str) -> Option<Duration> {
    crate::throttle::throttle_wait(
        &ctx.throttles,
        &AccountId("peer".into()),
        &[ThrottleKey::Budget(ThrottleBudget::new(budget))],
    )
}

#[tokio::test(start_paused = true)]
async fn round2_unwind_records_every_refusal_and_preserves_original_error() {
    type Bucket = Arc<crate::throttle::ThrottleBucket>;
    let bucket = Arc::new(std::sync::OnceLock::<Bucket>::new());
    let observed_bucket = Arc::clone(&bucket);
    let immediate = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observed_immediate = Arc::clone(&immediate);
    let mut initial = account();
    initial.unsubscribe_error_hook = Some(Arc::new(|_| Some(common::push_teardown_refused())));
    // Two replacement handles: the recreated coverage (`SCOPE`, held by the
    // old rows) and the renewed ask for intent that held no push (`OTHER`).
    const OTHER: CursorScope = CursorScope::Type(ObjectType::Contact);
    let mut next = account();
    next.scopes = vec![SCOPE, OTHER];
    next.caps.push = bifrost_types::PushCapability::InProcess;
    next.push_lane_specs = common::StubAccount::registration_lanes();
    next.push_label = "replacement".into();
    next.unsubscribe_error_hook = Some(Arc::new(move |handle| {
        if handle.0 == "replacement-2" {
            let wait = crate::throttle::throttle_wait(
                observed_bucket.get().expect("bucket installed"),
                &AccountId("peer".into()),
                &[ThrottleKey::Budget(ThrottleBudget::new("cleanup-first"))],
            );
            observed_immediate.store(wait.is_some(), Ordering::SeqCst);
        }
        Some(match handle.0.as_str() {
            "replacement" => teardown_throttle(20, Some("cleanup-first")),
            _ => teardown_throttle(60, None),
        })
    }));
    let next = Arc::new(next);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(initial),
        Arc::clone(&next),
    ])))
    .await;
    bucket
        .set(Arc::clone(&fixture.slot.throttles))
        .expect("bucket installed once");
    let records = ["old-first", "old-second", "old-third"]
        .into_iter()
        .map(|name| {
            let mut record = subscription(name, false);
            record.scopes = vec![SCOPE];
            record
        })
        .collect();
    fixture
        .slot
        .subscriptions
        .replace(records, &[], &[])
        .expect("subscriptions");
    assert!(
        fixture
            .slot
            .subscriptions
            .record(&[SCOPE, OTHER], None, Vec::new())
    );
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let (reopen, activity, replacement) = open_replacement(&ctx)
        .await
        .unwrap_or_else(|_| panic!("open"));
    let mut pacing = RepairPacing::default();
    let result = reattach_account_paced(
        &ctx,
        reopen,
        activity,
        replacement,
        &mut pacing,
        RecreateFault::Abort,
    )
    .await;
    assert!(
        matches!(result, Err(Error::Account(ref error)) if error.kind() == common::push_teardown_refused().kind()),
        "cleanup must preserve the original returned error"
    );
    assert_eq!(next.push_log.unsubscribed().len(), 2);
    assert!(
        immediate.load(Ordering::SeqCst),
        "cleanup hold must be recorded before the next unsubscribe"
    );
    assert_eq!(
        peer_hold(&ctx, "cleanup-first"),
        Some(Duration::from_secs(20))
    );
    assert_eq!(
        pacing.local_deadline,
        Some(tokio::time::Instant::now() + Duration::from_secs(60))
    );
}

#[tokio::test(start_paused = true)]
async fn round2_aborted_replacement_close_records_hold_without_replacing_error() {
    let original = teardown_throttle(120, Some("original-failure"));
    let mut next = account();
    *next.memberships_error.get_mut().expect("membership error") = Some(original.clone());
    next.close_error = Some(teardown_throttle(80, Some("replacement-close")));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(account()),
        Arc::new(next),
    ])))
    .await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let (reopen, activity, replacement) = open_replacement(&ctx)
        .await
        .unwrap_or_else(|_| panic!("open"));
    let mut pacing = RepairPacing::default();
    let result = reattach_account_paced(
        &ctx,
        reopen,
        activity,
        replacement,
        &mut pacing,
        RecreateFault::Abort,
    )
    .await;
    let Err(Error::Account(error)) = result else {
        panic!("original account error must be preserved")
    };
    assert_eq!(error.throttle_budgets(), original.throttle_budgets());
    assert_eq!(
        peer_hold(&ctx, "replacement-close"),
        Some(Duration::from_secs(80))
    );
    assert_eq!(
        pacing.local_deadline,
        Some(tokio::time::Instant::now() + Duration::from_secs(120))
    );
}

#[tokio::test(start_paused = true)]
async fn round2_old_account_close_records_hold_without_failing_committed_swap() {
    let mut initial = account();
    initial.close_error = Some(teardown_throttle(70, Some("old-close")));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(initial),
        Arc::new(account()),
    ])))
    .await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let (reopen, activity, replacement) = open_replacement(&ctx)
        .await
        .unwrap_or_else(|_| panic!("open"));
    let mut pacing = RepairPacing::default();
    assert!(
        reattach_account_paced(
            &ctx,
            reopen,
            activity,
            replacement,
            &mut pacing,
            RecreateFault::Abort
        )
        .await
        .is_ok()
    );
    assert_eq!(peer_hold(&ctx, "old-close"), Some(Duration::from_secs(70)));
    assert_eq!(
        pacing.local_deadline,
        Some(tokio::time::Instant::now() + Duration::from_secs(70))
    );
}

#[tokio::test(start_paused = true)]
async fn round2_scope_membership_refresh_records_hold_and_remains_best_effort() {
    let account = Arc::new(account());
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::clone(
        &account,
    )])))
    .await;
    *account.memberships_error.lock().expect("membership error") =
        Some(teardown_throttle(30, Some("memberships")));
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let mut events = ctx.delivery.observe();
    re_establish_scope_with_backoff(
        &ctx,
        SCOPE,
        &ctx.control,
        crate::cursor::ScopeFence::for_test(0),
        resume(&ctx),
    )
    .await;
    assert_eq!(
        calls(&account),
        1,
        "membership refresh must not retry a successful establishment"
    );
    assert!(
        ctx.cursors.snapshot(&SCOPE).is_some(),
        "successful repair must remain installed"
    );
    assert_eq!(
        peer_hold(&ctx, "memberships"),
        Some(Duration::from_secs(30))
    );
    assert!(
        events.try_recv().is_err(),
        "best-effort refresh must not terminate the scope"
    );
}

#[tokio::test(start_paused = true)]
async fn establish_if_absent_skips_a_registered_or_deleted_scope() {
    let account = Arc::new(account());
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::clone(
        &account,
    )])))
    .await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    ctx.cursors.put(common::cursor_for(&SCOPE, b"live"));
    establish_if_absent(&ctx, SCOPE, crate::cursor::LifecycleEpoch::for_test(0)).await;
    assert_eq!(calls(&account), 0);
    ctx.cursors.delete(&SCOPE);
    ctx.cursors.bump_lifecycle_epoch(&SCOPE);
    establish_if_absent(&ctx, SCOPE, crate::cursor::LifecycleEpoch::for_test(0)).await;
    assert_eq!(calls(&account), 0);
    establish_if_absent(&ctx, SCOPE, ctx.cursors.lifecycle_epoch(&SCOPE)).await;
    assert_eq!(calls(&account), 1);
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

/// The `ScopeCreated` listener arm, driven through the real listener: a
/// `Created` for a scope that already has a cursor must leave that cursor
/// alone, and one for an absent scope establishes it exactly once. The
/// multiplexer-side test pins only that the request is sent; an arm that
/// restarted a registered scope would pass it and reset healthy state.
///
/// The listener is serial, so a second `ScopeCreated` for an absent sentinel
/// scope is the barrier: its cursor appearing proves the request queued ahead
/// of it was handled. Ablation: an arm that deletes the cursor before
/// `establish_if_absent` (a restart) fails the first assertion.
#[tokio::test(start_paused = true)]
async fn a_scope_created_request_leaves_a_registered_cursor_alone() {
    const SENTINEL: CursorScope = CursorScope::Type(ObjectType::Contact);
    let account = Arc::new(account());
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::clone(
        &account,
    )])))
    .await;
    let cursors = &fixture.slot.cursors;
    cursors.put(common::cursor_for(&SCOPE, b"registered-before-created"));
    let created = |scope| SupervisorRequest::from(ReopenRequest::ScopeCreated { scope });
    let reopen = &fixture.slot.reopen_tx;
    reopen.send(created(SCOPE)).await.expect("send");
    reopen.send(created(SENTINEL)).await.expect("send");
    let established = |scope: &CursorScope| {
        account
            .established
            .lock()
            .expect("calls")
            .iter()
            .filter(|seen| *seen == scope)
            .count()
    };
    let until_present = |scope: CursorScope| async move {
        for _ in 0..1000 {
            if cursors.snapshot(&scope).is_some() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("{scope:?} was never established");
    };
    until_present(SENTINEL).await;
    assert_eq!(established(&SENTINEL), 1);
    assert_eq!(
        established(&SCOPE),
        0,
        "a registered scope must not be re-established"
    );
    assert_eq!(
        cursors
            .snapshot(&SCOPE)
            .expect("registered cursor")
            .server_state
            .bytes,
        b"registered-before-created".to_vec()
    );
    cursors.delete(&SCOPE);
    reopen.send(created(SCOPE)).await.expect("send");
    until_present(SCOPE).await;
    assert_eq!(established(&SCOPE), 1);
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

struct CountingFactory {
    inner: common::StubFactory,
    opens: AtomicUsize,
}
impl AccountFactory for CountingFactory {
    fn open(
        &self,
        id: AccountId,
    ) -> AccountFuture<Result<bifrost_types::OpenedAccount, AccountError>> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        self.inner.open(id)
    }
}

fn restart_account_error() -> AccountError {
    bifrost_types::AccountErrorBuilder::new(PrimaryCause::State(
        bifrost_types::StateCause::CapabilityChanged { delta: None },
    ))
    .try_build()
    .expect("restart error")
}

/// The deferred inventory worker stamps a terminated walk's in-task recovery
/// with the generation of the incarnation the walk ran against, read before
/// the provider call, not whichever incarnation is current when it dispatches.
///
/// The walk of the first deferred scope swaps a replacement incarnation in
/// from inside its inventory call, then terminates with `RestartAccount`. That
/// swap stands in for a reattach landing mid-walk; it does not exercise the
/// reattach transaction, only the attribution, and the listener-side decline
/// is pinned separately. The worker walks its queue serially on one task, so
/// the second scope's walk, on the replacement, proves the first scope's
/// recovery has returned. Ablation: dispatching with `None`, or resampling the
/// current generation, opens a second account.
#[tokio::test(start_paused = true)]
async fn a_deferred_walk_recovery_is_stamped_with_the_incarnation_it_walked() {
    const FIRST: CursorScope = CursorScope::Type(ObjectType::Email);
    const SECOND: CursorScope = CursorScope::Type(ObjectType::Contact);
    let slot_handle: Arc<std::sync::OnceLock<Arc<AccountSlot>>> = Arc::default();
    let second_walked = Arc::new(AtomicUsize::new(0));

    let mut replacement = common::StubAccount::new(vec![]);
    replacement.establishment = |_| CursorEstablishment::EstablishViaInventory;
    let walked = Arc::clone(&second_walked);
    replacement.inventory_hook = Some(Arc::new(move |scope| {
        if *scope == SECOND {
            walked.fetch_add(1, Ordering::SeqCst);
        }
        common::establishing_inventory()(scope)
    }));
    let replacement: Arc<dyn bifrost_types::Account> = Arc::new(replacement);

    let mut initial = common::StubAccount::new(vec![FIRST, SECOND]);
    initial.establishment = |_| CursorEstablishment::EstablishViaInventory;
    let handle = Arc::clone(&slot_handle);
    initial.inventory_hook = Some(Arc::new(move |scope| {
        if *scope != FIRST {
            return common::establishing_inventory()(scope);
        }
        let slot = handle.get().expect("slot handle set before any walk");
        slot.current.store(Arc::new(crate::types::Incarnation::new(
            Arc::clone(&replacement),
            crate::types::AccountGeneration::for_test(1),
        )));
        vec![bifrost_types::InventoryEvent::Terminated(
            restart_account_error(),
        )]
    }));
    let factory = Arc::new(CountingFactory {
        inner: common::StubFactory::queue(vec![
            Arc::new(initial),
            Arc::new(common::StubAccount::new(vec![])),
        ]),
        opens: AtomicUsize::new(0),
    });
    let fixture = Fixture::new(Arc::clone(&factory) as Arc<dyn AccountFactory>).await;
    slot_handle
        .set(Arc::clone(&fixture.slot))
        .unwrap_or_else(|_| panic!("set once"));
    // The deferred worker waits for a numbered subscriber before walking.
    let _receiver = fixture
        .engine
        .account_changes_stream(&fixture.id)
        .expect("subscribe");
    for _ in 0..1000 {
        if second_walked.load(Ordering::SeqCst) > 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(
        factory.opens.load(Ordering::SeqCst),
        1,
        "a walk's recovery must not restart the incarnation that replaced it"
    );
    assert_eq!(
        second_walked.load(Ordering::SeqCst),
        1,
        "the second scope must be walked on the replacement"
    );
    fixture.engine.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_declined_schema_reset_keeps_the_scopes_it_owes() {
    let account = Arc::new(account());
    let seeded = CursorScope::Type(ObjectType::Contact);
    let fixture = Fixture::with_seed(
        Arc::new(common::StubFactory::queue(vec![account])),
        crate::EngineConfig::default(),
        [common::cursor_for(&seeded, b"seeded")],
    )
    .await;
    fixture.slot.control.pause().await.expect("pause");
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let extra = HashMap::from([
        (SCOPE, crate::cursor::LifecycleEpoch::for_test(0)),
        (
            CursorScope::Account,
            crate::cursor::LifecycleEpoch::for_test(0),
        ),
    ]);
    let lock = ctx.reopen_lock.lock().await;
    let RecoveryFollowUp::ParkSchemaReset {
        scopes: owed,
        generation,
        started,
    } = handle_schema_incompatible(&ctx, extra.clone()).await
    else {
        panic!("must park")
    };
    assert_eq!(owed, extra);
    // A decline before any effect is an observation of the installed
    // incarnation, not an unfinished clear.
    assert_eq!(generation, ctx.current.load().generation());
    assert!(!started);
    assert_eq!(
        ctx.deferred_schema_reset.completed(),
        ResetCount::for_test(0)
    );
    assert!(
        fixture
            .engine
            .checkpoints
            .get_change_cursor(&fixture.id, &seeded)
            .await
            .expect("read")
            .is_some(),
        "a declined reset must not reach the writer"
    );
    drop(lock);
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

#[tokio::test(start_paused = true)]
async fn run_establish_judges_its_installs_against_the_fence_it_was_given() {
    for inventory in [false, true] {
        let mut account = account();
        if inventory {
            account.establishment = |_| CursorEstablishment::EstablishViaInventory;
            account.inventory_hook = Some(common::establishing_inventory());
        }
        let account = Arc::new(account);
        let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::clone(
            &account,
        )])))
        .await;
        let writer = fixture.writer();
        let ctx = fixture.ctx(&writer);
        let old = ctx.coverage.scope_fence(&SCOPE);
        ctx.coverage.raise_scope_fence(&SCOPE);
        let mut receiver = ctx.delivery.observe();
        let mut stale = old;
        let result = run_establish(
            &fixture.id,
            account.as_ref(),
            SCOPE,
            Arc::clone(&ctx.cursors),
            &writer,
            Arc::clone(&ctx.delivery),
            &ctx.control,
            Arc::clone(&ctx.coverage),
            false,
            &ctx.shutdown,
            None,
            &ctx,
            &mut RepairPacing::default(),
            &mut stale,
            ctx.cursors.lifecycle_epoch(&SCOPE),
            &mut crate::engine::establish::PurgeEvidence::None,
            crate::engine::establish::WalkPolicy::Walk,
            None,
        )
        .await;
        assert!(matches!(result, Err(Error::Superseded)));
        assert!(ctx.cursors.snapshot(&SCOPE).is_none());
        while let Ok(event) = receiver.try_recv() {
            assert!(!matches!(
                event.event.as_ref(),
                SyncEvent::Batch(_) | SyncEvent::Done(_)
            ));
        }
        fixture.engine.detach(&fixture.id).await.expect("detach");
    }
}

#[tokio::test(start_paused = true)]
async fn a_parked_schema_reset_after_a_completed_one_only_establishes() {
    let account = Arc::new(account());
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::clone(
        &account,
    )])))
    .await;
    let absent = CursorScope::Type(ObjectType::Contact);
    fixture
        .writer()
        .persist_established(common::cursor_for(&absent, b"preserve"))
        .await
        .expect("seed");
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let old = ctx.deferred_schema_reset.completed();
    ctx.deferred_schema_reset.reset_completed();
    let _lock = ctx.reopen_lock.lock().await;
    run_parked_schema_reset(
        &ctx,
        HashMap::from([(SCOPE, crate::cursor::LifecycleEpoch::for_test(0))]),
        old,
    )
    .await;
    assert_eq!(calls(&account), 1);
    assert!(
        fixture
            .engine
            .checkpoints
            .get_change_cursor(&fixture.id, &absent)
            .await
            .expect("read")
            .is_some()
    );
    drop(_lock);
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

#[test]
fn a_superseded_scope_is_skipped_by_a_reattach_not_failed() {
    assert_eq!(
        reattach_scope_step::<EstablishOrigin>(&Err(Error::Superseded)),
        ReattachScopeStep::Skip
    );
    assert_eq!(
        reattach_scope_step::<EstablishOrigin>(&Err(Error::ShuttingDown)),
        ReattachScopeStep::Fail
    );
    assert_eq!(
        reattach_scope_step(&Ok(EstablishOrigin::CreatedFresh)),
        ReattachScopeStep::Keep
    );
}

#[tokio::test(start_paused = true)]
async fn completed_reset_establishments_park_as_scope_repairs_on_a_second_pause() {
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::new(
        account(),
    )])))
    .await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    ctx.control.pause().await.expect("pause");
    ctx.deferred_schema_reset.reset_completed();
    let followup = run_parked_schema_reset(
        &ctx,
        HashMap::from([(SCOPE, crate::cursor::LifecycleEpoch::for_test(0))]),
        ResetCount::for_test(0),
    )
    .await;
    let RecoveryFollowUp::ParkScopes(scopes) = followup else {
        panic!("completed reset must only owe scope repair");
    };
    assert_eq!(
        scopes,
        HashMap::from([(SCOPE, crate::cursor::LifecycleEpoch::for_test(0))])
    );
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

/// Two push lanes, drives, a lifecycle stream or a mutation campaign failing
/// on the same connection each raise `RestartAccount` stamped with that
/// incarnation, and only the first may replace the account.
#[tokio::test(start_paused = true)]
async fn a_stale_stamped_recovery_is_declined_after_its_account_was_replaced() {
    let request = |error| {
        SupervisorRequest::from(ReopenRequest::Recovery {
            scope: None,
            error,
            stamp: Stamp::Incarnation(crate::types::Incarnation::initial_generation()),
        })
    };
    let initial = Arc::new(common::StubAccount::new(vec![]));
    let replacement = Arc::new(common::StubAccount::new(vec![]));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        initial,
        Arc::clone(&replacement),
        Arc::new(common::StubAccount::new(vec![])),
    ])))
    .await;
    let error = bifrost_types::AccountErrorBuilder::new(PrimaryCause::State(
        bifrost_types::StateCause::CapabilityChanged { delta: None },
    ))
    .try_build()
    .unwrap();
    for _ in 0..2 {
        fixture
            .slot
            .reopen_tx
            .send(request(error.clone()))
            .await
            .unwrap();
    }
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        *fixture.slot.account_generation_tx.borrow(),
        crate::types::AccountGeneration::for_test(1)
    );
    assert_eq!(
        fixture.slot.current.load().generation(),
        crate::types::AccountGeneration::for_test(1)
    );
    assert_eq!(replacement.closed.load(Ordering::SeqCst), 0);
    fixture.engine.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn consumer_teardown_records_shared_holds_and_keeps_only_orphans() {
    let mut initial = account();
    initial.unsubscribe_error_hook = Some(Arc::new(|handle| {
        Some(teardown_throttle(
            if handle.0 == "first" { 20 } else { 40 },
            Some(&handle.0),
        ))
    }));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::new(
        initial,
    )])))
    .await;
    fixture
        .slot
        .subscriptions
        .replace(
            vec![subscription("first", false), subscription("second", false)],
            &[],
            &[],
        )
        .expect("subscriptions");
    fixture
        .engine
        .unsubscribe_push(&fixture.id)
        .await
        .expect_err("provider refusal");
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    assert_eq!(peer_hold(&ctx, "first"), Some(Duration::from_secs(20)));
    assert_eq!(peer_hold(&ctx, "second"), Some(Duration::from_secs(40)));
    let records = fixture.slot.subscriptions.snapshot();
    assert_eq!(records.len(), 2);
    assert!(
        records
            .iter()
            .all(|record| !record.desired() && record.teardown_unconfirmed())
    );
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

/// The old shutdown-token fence drops both observations made after begin().
/// The final assertion also catches a retirement boundary that never closes.
#[tokio::test(start_paused = true)]
async fn detach_records_teardown_holds_then_fences_the_retained_slot() {
    let mut initial = account();
    initial.close_error = Some(
        teardown_throttle(70, None)
            .into_builder()
            .with_throttle(|throttle| throttle.scope = Some(ThrottleScope::Account))
            .try_build()
            .expect("account hold"),
    );
    let factory: Arc<dyn AccountFactory> = Arc::new(common::StubFactory::queue(vec![
        Arc::new(initial),
        Arc::new(account()),
    ]));
    let fixture = Fixture::new(Arc::clone(&factory)).await;
    let teardown = DetachingAccount {
        slot: Arc::clone(&fixture.slot),
        teardown_writer: None,
        ack_writer: None,
        timeout: fixture.engine.config.detach_timeout,
        teardown_push: false,
        retired_ingress: None,
    };
    teardown.begin();
    assert!(fixture.slot.shutdown.is_cancelled());
    let folder = ThrottleKey::Folder {
        account: fixture.id.clone(),
        folder: bifrost_types::FolderId("teardown-folder".into()),
    };
    fixture.slot.throttles.record(
        folder.clone(),
        tokio::time::Instant::now() + Duration::from_secs(40),
    );
    fixture.engine.detach(&fixture.id).await.expect("detach");
    fixture
        .engine
        .attach(fixture.id.clone(), factory)
        .await
        .expect("reattach");
    let successor = Arc::clone(
        fixture
            .engine
            .accounts
            .get(&fixture.id)
            .expect("successor")
            .value(),
    );
    assert_eq!(
        successor
            .throttles
            .wait_for_account(&fixture.id, tokio::time::Instant::now()),
        Some(Duration::from_secs(70)),
    );
    assert_eq!(
        successor
            .throttles
            .wait_for(&folder, tokio::time::Instant::now()),
        Some(Duration::from_secs(40)),
    );
    for key in [ThrottleKey::Account(fixture.id.clone()), folder.clone()] {
        fixture
            .slot
            .throttles
            .record(key, tokio::time::Instant::now() + Duration::from_secs(120));
    }
    assert_eq!(
        successor
            .throttles
            .wait_for_account(&fixture.id, tokio::time::Instant::now()),
        Some(Duration::from_secs(70)),
    );
    assert_eq!(
        successor
            .throttles
            .wait_for(&folder, tokio::time::Instant::now()),
        Some(Duration::from_secs(40)),
    );
    fixture
        .engine
        .detach(&fixture.id)
        .await
        .expect("detach successor");
}

/// Before detachable control ownership, the retained slot and clone each keep
/// consumer streams open, and a quiescent stopped control reports success.
#[tokio::test]
async fn detach_closes_control_streams_with_a_retained_slot_and_control_clone() {
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::new(
        account(),
    )])))
    .await;
    let control = fixture.slot.control.clone();
    let mut events = fixture
        .engine
        .account_control_stream(&fixture.id)
        .expect("control stream");
    let mut state = control.engine_state();
    fixture.engine.detach(&fixture.id).await.expect("detach");
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Closed)
    ));
    assert!(matches!(
        *state.borrow_and_update(),
        crate::control::EngineState::Stopping
    ));
    assert!(state.has_changed().is_err());
    let late_state = control.engine_state();
    assert!(matches!(
        *late_state.borrow(),
        crate::control::EngineState::Stopping
    ));
    assert!(late_state.has_changed().is_err());
    assert!(Control::pause(&control).await.is_err());
    assert!(Control::checkpoint_now(&control).await.is_err());
    Control::resume(&control);
    assert!(matches!(
        *state.borrow(),
        crate::control::EngineState::Stopping
    ));
    assert!(matches!(
        control.control_events().try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Closed)
    ));
}

#[tokio::test]
async fn a_created_scope_classifies_a_preexisting_row_before_deleting_it() {
    let sibling = CursorScope::Type(ObjectType::Contact);
    let mut unreadable = common::cursor_for(&SCOPE, b"unreadable");
    unreadable.envelope_version = bifrost_types::TraitEnvelopeVersion::new(u32::MAX);
    let fixture = Fixture::with_seed(
        Arc::new(common::StubFactory::queue(vec![Arc::new(account())])),
        crate::EngineConfig {
            detach_timeout: Duration::from_secs(3600),
            ..crate::EngineConfig::default()
        },
        [unreadable, common::cursor_for(&sibling, b"old sibling")],
    )
    .await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let epoch = ctx.cursors.lifecycle_epoch(&SCOPE);
    let lock = ctx.reopen_lock.lock().await;
    establish_if_absent(&ctx, SCOPE, epoch).await;
    assert_eq!(
        ctx.deferred_schema_reset.completed(),
        ResetCount::for_test(1)
    );
    assert!(
        fixture
            .engine
            .checkpoints
            .get_change_cursor(&fixture.id, &sibling)
            .await
            .expect("read sibling")
            .is_none()
    );
    assert!(ctx.cursors.snapshot(&SCOPE).is_some());
    drop(lock);
    drop(writer);
    fixture.detach_promptly().await;
}

#[tokio::test]
async fn queued_schema_directives_share_one_account_reset() {
    let fixture = Fixture::with_long_detach(Arc::new(common::StubFactory::queue(vec![Arc::new(
        account(),
    )])))
    .await;
    let writer = fixture.writer();
    let mut ctx = fixture.ctx(&writer);
    ctx.observed_schema_reset = Some(ctx.deferred_schema_reset.completed());
    let error = crate::engine_errors::cursor_decode_failure(
        bifrost_types::AccountOperation::EstablishCursor,
    );
    handle_account_error(&ctx, None, error.clone()).await;
    let sibling = CursorScope::Type(ObjectType::Contact);
    writer
        .persist_established(common::cursor_for(&sibling, b"post reset"))
        .await
        .expect("seed post-reset row");
    handle_account_error(&ctx, None, error).await;
    assert_eq!(
        ctx.deferred_schema_reset.completed(),
        ResetCount::for_test(1)
    );
    assert!(
        fixture
            .engine
            .checkpoints
            .get_change_cursor(&fixture.id, &sibling)
            .await
            .expect("read")
            .is_some()
    );
    drop(writer);
    fixture.detach_promptly().await;
}

#[tokio::test]
// The reset does not settle the old request; its pre-reset stamp is what makes
// the detach drain's delivery of it a no-op against the new walk's rows.
async fn account_reset_makes_old_discard_requests_harmless_at_detach() {
    let fixture = Fixture::with_long_detach(Arc::new(common::StubFactory::queue(vec![Arc::new(
        account(),
    )])))
    .await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    ctx.coverage.note_undelivered(&SCOPE, 1);
    let lock = ctx.reopen_lock.lock().await;
    handle_schema_incompatible(&ctx, HashMap::new()).await;
    let checkpoint = bifrost_types::BackfillCheckpoint {
        scope: SCOPE,
        partition: bifrost_types::Partition(b"page:0:10".to_vec()),
        progress_marker: None,
        progress: bifrost_types::BackfillProgress {
            items_done: 0,
            ..Default::default()
        },
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(crate::cursor::ENGINE_VERSION),
    };
    let (permit, _) = writer
        .issue_backfill_permit(SCOPE)
        .await
        .expect("fresh walk permit");
    assert_eq!(
        writer
            .persist_backfill(permit, checkpoint.clone())
            .await
            .expect("new walk"),
        crate::AckOutcome::Durable
    );
    drop(lock);
    drop(writer);
    fixture.detach_promptly().await;
    assert_eq!(
        fixture
            .engine
            .checkpoints
            .get_backfill(&fixture.id, &SCOPE)
            .await
            .expect("read"),
        Some(checkpoint)
    );
}

fn first_page() -> bifrost_types::BackfillCheckpoint {
    bifrost_types::BackfillCheckpoint {
        scope: SCOPE,
        partition: bifrost_types::Partition(b"page:0:10".to_vec()),
        progress_marker: None,
        progress: bifrost_types::BackfillProgress::default(),
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(crate::cursor::ENGINE_VERSION),
    }
}

/// A consumer that keeps the published backfill helper across `detach` must
/// not hold the account's writer open: detach finishes without waiting out
/// its writer budget, and the retained helper then answers `ShuttingDown`.
#[tokio::test]
async fn a_retained_backfill_helper_does_not_hold_detach_open() {
    let fixture = Fixture::with_long_detach(Arc::new(common::StubFactory::queue(vec![Arc::new(
        account(),
    )])))
    .await;
    let (helper, _) = fixture
        .engine
        .backfill_checkpoint_writer(&fixture.id, SCOPE)
        .await
        .expect("helper");
    assert!(matches!(
        helper.persist(first_page()).await,
        Ok(crate::AckOutcome::Durable)
    ));
    fixture.detach_promptly().await;
    assert!(matches!(
        helper.persist(first_page()).await,
        Err(Error::ShuttingDown)
    ));
}

/// The standalone door's helper is weak too: dropping the last
/// `WriterHandle` drains the writer even while the helper lives.
#[tokio::test]
async fn a_standalone_backfill_helper_does_not_keep_its_writer_alive() {
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::new(
        account(),
    )])))
    .await;
    let (handle, task) = WriterHandle::spawn(
        fixture.id.clone(),
        Arc::clone(&fixture.engine.checkpoints),
        fixture.slot.control.clone(),
        8,
    );
    let (helper, _) = handle
        .backfill_checkpoint_writer(SCOPE)
        .await
        .expect("helper");
    drop(handle);
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("the writer exits once its last handle drops")
        .expect("join");
    assert!(matches!(
        helper.persist(first_page()).await,
        Err(Error::ShuttingDown)
    ));
}

#[tokio::test(start_paused = true)]
async fn a_scoped_establishment_escalates_schema_failure_without_scope_retries() {
    let mut unreadable = common::cursor_for(&SCOPE, b"unreadable");
    unreadable.envelope_version = bifrost_types::TraitEnvelopeVersion::new(u32::MAX);
    let fixture = Fixture::with_seed(
        Arc::new(common::StubFactory::queue(vec![Arc::new(account())])),
        crate::EngineConfig::default(),
        [unreadable],
    )
    .await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let lock = ctx.reopen_lock.lock().await;
    let fence = ctx.coverage.scope_fence(&SCOPE);
    re_establish_scope_with_backoff(&ctx, SCOPE, &ctx.control, fence, resume(&ctx)).await;
    assert_eq!(
        ctx.deferred_schema_reset.completed(),
        ResetCount::for_test(1)
    );
    assert!(ctx.cursors.snapshot(&SCOPE).is_some());
    drop(lock);
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

/// A folder the first account never discovered, whose stored row is
/// unreadable, does not fail a reattach that discovers it: the replacement
/// cuts over, and the live resume staged for the folder reads the row again
/// and runs the account schema clear. Bites: answered as a failed
/// establishment, the reattach fails and the clear never runs.
#[tokio::test(start_paused = true)]
async fn an_unreadable_row_found_by_a_reattach_reaches_the_schema_clear() {
    let mut unreadable = common::cursor_for(&SCOPE, b"unreadable");
    unreadable.envelope_version = bifrost_types::TraitEnvelopeVersion::new(u32::MAX);
    let fixture = Fixture::with_seed(
        Arc::new(common::StubFactory::queue(vec![
            Arc::new(account()),
            Arc::new(common::StubAccount::new(vec![SCOPE])),
        ])),
        crate::EngineConfig::default(),
        [unreadable],
    )
    .await;
    let _consumer = fixture
        .engine
        .account_changes_stream(&fixture.id)
        .expect("subscribe");
    fixture
        .engine
        .reattach(&fixture.id)
        .await
        .expect("the replacement cuts over");
    assert_eq!(
        fixture.slot.deferred_schema_reset.completed(),
        ResetCount::for_test(0)
    );
    step(31).await;
    assert_eq!(
        fixture.slot.deferred_schema_reset.completed(),
        ResetCount::for_test(1)
    );
    assert!(fixture.slot.cursors.snapshot(&SCOPE).is_some());
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

#[tokio::test]
async fn provider_deletion_waits_for_the_topology_transaction_before_retiring() {
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::new(
        account(),
    )])))
    .await;
    let guard = fixture.slot.reopen_lock.lock().await;
    let fence = fixture.slot.coverage.scope_fence(&SCOPE);
    let mut deletion = Box::pin(super::supervisor::dispatch(
        &fixture.slot,
        ReopenRequest::ScopeDeleted { scope: SCOPE }.into(),
        fixture.slot.deferred_schema_reset.completed(),
    ));
    // A held reattach transaction must exclude both retirement and deletion.
    // Poll explicitly so this fails if ScopeDeleted skips the reopen lock.
    std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(deletion.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    assert_eq!(fixture.slot.coverage.scope_fence(&SCOPE), fence);
    drop(guard);
    deletion.await;
    assert_ne!(fixture.slot.coverage.scope_fence(&SCOPE), fence);
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

/// Two establishments of one scope never overlap: while another owns the
/// scope, an establishment neither reads the stored cursor nor admits a walk,
/// so a walk numbered first cannot select after a later one and announce an
/// older generation over a newer one. The owner is taken before admission
/// and holds none while it waits, and it preempts the deferred-attach walk
/// holding it rather than waiting on a provider stream that may never yield.
#[tokio::test(start_paused = true)]
async fn an_establishment_waits_for_the_scope_owner_before_it_reads_or_walks() {
    let account = Arc::new(account());
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::clone(
        &account,
    )])))
    .await;
    let (writer_tx, mut writer_rx) = mpsc::channel(8);
    let writer = WriterHandle::new(writer_tx);
    let ctx = fixture.ctx(&writer);
    // Held the way the deferred-attach worker holds it: preemptibly.
    let (held, walk) = ctx
        .coverage
        .establishment_owner(&SCOPE)
        .acquire_preemptible(&tokio_util::sync::CancellationToken::new())
        .await;
    let mut pacing = RepairPacing::default();
    let mut walk_fence = PendingCoverage::initial_fence();
    let mut purge = crate::engine::establish::PurgeEvidence::None;
    let establish = run_establish(
        &fixture.id,
        account.as_ref(),
        SCOPE,
        Arc::clone(&ctx.cursors),
        &writer,
        Arc::clone(&ctx.delivery),
        &ctx.control,
        Arc::clone(&ctx.coverage),
        false,
        &ctx.shutdown,
        None,
        &ctx,
        &mut pacing,
        &mut walk_fence,
        ctx.cursors.lifecycle_epoch(&SCOPE),
        &mut purge,
        crate::engine::establish::WalkPolicy::Walk,
        None,
    );
    tokio::pin!(establish);
    tokio::select! {
        biased;
        _ = &mut establish => panic!("finished while another establishment owned the scope"),
        request = writer_rx.recv() => {
            panic!("read the stored cursor while another establishment owned the scope: {request:?}")
        }
        () = turns() => {}
    }
    assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 0);
    // A recovery path does not wait out the holder's walk: it stops it.
    assert!(walk.is_cancelled(), "the preemptible walk was preempted");
    drop(held);
    let request = tokio::select! {
        biased;
        _ = &mut establish => panic!("establishment must read the stored cursor first"),
        request = writer_rx.recv() => request.expect("cursor read"),
    };
    assert!(matches!(
        request,
        WriterRequest::GetChangeCursorClassified { .. }
    ));
}

#[tokio::test(start_paused = true)]
async fn scope_wakes_resume_deferred_changes_and_follow_account_cutover() {
    use bifrost_types::{AccountErrorBuilder, AccountOperation, ErrorScope, StateCause, SyncEvent};
    use std::sync::atomic::AtomicBool;

    struct WaitingFolder {
        account: Arc<common::StubAccount>,
        hints: tokio::sync::broadcast::Sender<CursorScope>,
        grant: Arc<AtomicBool>,
        polls: Arc<AtomicUsize>,
        checks: Arc<AtomicUsize>,
    }

    fn waiting_folder(scope: &CursorScope) -> WaitingFolder {
        let mut account = common::StubAccount::new(vec![scope.clone()]);
        let (hints, _) = tokio::sync::broadcast::channel(4);
        account.lanes.lifecycle.scope_wakes = Some(hints.clone());
        account.establishment = |_| CursorEstablishment::EstablishViaInventory;
        account.inventory_hook = Some(common::establishing_inventory());
        let grant = Arc::new(AtomicBool::new(false));
        let polls = Arc::new(AtomicUsize::new(0));
        let checks = Arc::new(AtomicUsize::new(0));
        let (available, count) = (Arc::clone(&grant), Arc::clone(&checks));
        account.defer_changes_hook = Some(Arc::new(move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            !available.load(Ordering::SeqCst)
        }));
        let (available, count) = (Arc::clone(&grant), Arc::clone(&polls));
        account.changes_hook = Some(Arc::new(move |cursor| {
            count.fetch_add(1, Ordering::SeqCst);
            if available.swap(false, Ordering::SeqCst) {
                let scope = cursor.scope.clone();
                let error =
                    AccountErrorBuilder::new(PrimaryCause::State(StateCause::CursorInvalid {
                        scope: scope.clone(),
                    }))
                    .operation(AccountOperation::SyncChanges)
                    .scope(ErrorScope::Cursor(scope))
                    .try_build()
                    .expect("cursor-invalid error");
                vec![SyncEvent::Terminated(error)]
            } else {
                vec![]
            }
        }));
        WaitingFolder {
            account: Arc::new(account),
            hints,
            grant,
            polls,
            checks,
        }
    }

    async fn within_poll_interval(mut done: impl FnMut() -> bool) {
        for _ in 0..5 {
            step(1).await;
            if done() {
                return;
            }
        }
        panic!("work did not complete within five seconds of virtual time");
    }

    let scope = CursorScope::Folder(bifrost_types::FolderId("waiting".into()));
    let initial = waiting_folder(&scope);
    let replacement = waiting_folder(&scope);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::clone(&initial.account),
        Arc::clone(&replacement.account),
    ])))
    .await;
    let _consumer = fixture
        .engine
        .account_changes_stream(&fixture.id)
        .expect("subscribe");
    within_poll_interval(|| initial.checks.load(Ordering::SeqCst) == 1).await;
    assert_eq!(initial.polls.load(Ordering::SeqCst), 0);
    assert_eq!(initial.account.inventory_calls.load(Ordering::SeqCst), 1);
    let waiting_cursor = fixture
        .slot
        .cursors
        .snapshot(&scope)
        .expect("waiting cursor");
    // Physical capacity can change without a hint. A scheduled check still
    // runs, and a miss leaves the installed position and inventory intact.
    step(60).await;
    within_poll_interval(|| initial.checks.load(Ordering::SeqCst) >= 2).await;
    assert_eq!(initial.polls.load(Ordering::SeqCst), 0);
    assert_eq!(initial.account.inventory_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.slot.cursors.snapshot(&scope), Some(waiting_cursor));
    initial.grant.store(true, Ordering::SeqCst);
    initial
        .hints
        .send(scope.clone())
        .expect("initial subscription");
    within_poll_interval(|| {
        initial.account.inventory_calls.load(Ordering::SeqCst) == 2
            && fixture.slot.cursors.snapshot(&scope).is_some()
    })
    .await;

    let writer = fixture.writer();
    assert!(restart_account(&fixture.ctx(&writer)).await.is_some());
    within_poll_interval(|| replacement.checks.load(Ordering::SeqCst) == 1).await;
    let before = replacement.account.inventory_calls.load(Ordering::SeqCst);
    assert!(
        initial.hints.send(scope.clone()).is_err(),
        "retired stream is dropped"
    );
    step(1).await;
    assert_eq!(replacement.polls.load(Ordering::SeqCst), 0);

    replacement.grant.store(true, Ordering::SeqCst);
    replacement
        .hints
        .send(scope.clone())
        .expect("replacement subscription");
    within_poll_interval(|| {
        replacement.account.inventory_calls.load(Ordering::SeqCst) == before + 1
            && fixture.slot.cursors.snapshot(&scope).is_some()
    })
    .await;
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

#[tokio::test(start_paused = true)]
async fn cursorless_capacity_waits_retry_without_repair_and_respect_scope_and_account() {
    use bifrost_types::{AccountErrorBuilder, AccountOperation, ErrorScope, StateCause};
    use std::sync::atomic::AtomicBool;

    let available = Arc::new(AtomicBool::new(false));
    let checks = Arc::new(AtomicUsize::new(0));
    let mut initial = account();
    initial.defer_establishment_hook = Some({
        let available = Arc::clone(&available);
        let checks = Arc::clone(&checks);
        Arc::new(move |_| {
            checks.fetch_add(1, Ordering::SeqCst);
            !available.load(Ordering::SeqCst)
        })
    });
    let initial = Arc::new(initial);
    let replacement = Arc::new(account());
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::clone(&initial),
        Arc::clone(&replacement),
    ])))
    .await;
    let folder = |name: &str| CursorScope::Folder(bifrost_types::FolderId(name.into()));
    let waiting = folder("waiting");
    let deleted = folder("deleted");
    let replaced = folder("replaced");
    let writer = fixture.writer();

    for scope in [&waiting, &deleted] {
        let error = AccountErrorBuilder::new(PrimaryCause::State(StateCause::CursorInvalid {
            scope: scope.clone(),
        }))
        .operation(AccountOperation::Hydrate)
        .scope(ErrorScope::Cursor(scope.clone()))
        .try_build()
        .expect("cursor-invalid read");
        fixture
            .slot
            .recover(Some(scope.clone()), error, None, None)
            .await;
    }
    assert_eq!(
        calls(&initial),
        0,
        "capacity misses defer before establishment"
    );
    assert_eq!(checks.load(Ordering::SeqCst), 2);
    super::supervisor::dispatch(
        &fixture.slot,
        ReopenRequest::ScopeDeleted {
            scope: deleted.clone(),
        }
        .into(),
        fixture.slot.deferred_schema_reset.completed(),
    )
    .await;
    turns().await;

    for _ in 0..12 {
        step(30).await;
    }
    assert!(
        checks.load(Ordering::SeqCst) > 6,
        "kept rechecking beyond repair budget"
    );
    assert_eq!(calls(&initial), 0);
    assert_eq!(fixture.slot.boundary.snapshot(), BoundaryRequest::Run);

    available.store(true, Ordering::SeqCst);
    step(30).await;
    assert_eq!(calls(&initial), 1);
    assert!(fixture.slot.cursors.snapshot(&waiting).is_some());
    assert!(fixture.slot.cursors.snapshot(&deleted).is_none());

    available.store(false, Ordering::SeqCst);
    let epoch = fixture.slot.cursors.lifecycle_epoch(&replaced);
    let followup = establish_if_absent(&fixture.ctx(&writer), replaced.clone(), epoch).await;
    fixture.slot.park_followup(followup);
    turns().await;
    assert!(restart_account(&fixture.ctx(&writer)).await.is_some());
    step(30).await;
    assert_eq!(
        calls(&replacement),
        0,
        "the retired account's retry was discarded"
    );
    assert!(fixture.slot.cursors.snapshot(&replaced).is_none());
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

fn inventory_account() -> Arc<common::StubAccount> {
    let mut account = common::StubAccount::new(vec![]);
    account.establishment = |_| CursorEstablishment::EstablishViaInventory;
    account.inventory_hook = Some(common::establishing_inventory());
    account.resume_inventory = true;
    Arc::new(account)
}

/// A created folder whose inventory walk reaches no numbered receiver waits
/// for a reader instead of spending its establishment retries and being
/// terminated: no consumer had subscribed yet, which is not the folder's fault.
#[tokio::test(start_paused = true)]
async fn an_undelivered_establishment_waits_for_a_reader_without_spending_retries() {
    let account = inventory_account();
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::clone(
        &account,
    )])))
    .await;
    let created = CursorScope::Folder(bifrost_types::FolderId("created".into()));
    let mut events = fixture.slot.delivery.observe();
    super::supervisor::dispatch(
        &fixture.slot,
        ReopenRequest::ScopeCreated {
            scope: created.clone(),
        }
        .into(),
        fixture.slot.deferred_schema_reset.completed(),
    )
    .await;
    for _ in 0..10 {
        step(60).await;
    }
    assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 1);
    assert!(fixture.slot.cursors.snapshot(&created).is_none());
    while let Ok(event) = events.try_recv() {
        assert!(
            !matches!(
                event.event.as_ref(),
                SyncEvent::Terminated(_) | SyncEvent::Warning(_)
            ),
            "a walk nobody could read is neither terminated nor warned about: {event:?}"
        );
    }

    let _consumer = fixture
        .engine
        .account_changes_stream(&fixture.id)
        .expect("subscribe");
    turns().await;
    assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 2);
    assert!(fixture.slot.cursors.snapshot(&created).is_some());
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

/// A quarantine revokes the reader-gated obligation it supersedes, including a
/// wake already queued.
#[tokio::test(start_paused = true)]
async fn a_quarantine_revokes_a_reader_wait_and_its_queued_wake() {
    let account = inventory_account();
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::clone(
        &account,
    )])))
    .await;
    let folder = |name: &str| CursorScope::Folder(bifrost_types::FolderId(name.into()));
    let (waiting, queued) = (folder("waiting"), folder("queued"));
    for scope in [&waiting, &queued] {
        super::supervisor::dispatch(
            &fixture.slot,
            ReopenRequest::ScopeCreated {
                scope: scope.clone(),
            }
            .into(),
            fixture.slot.deferred_schema_reset.completed(),
        )
        .await;
    }
    assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 2);
    let writer = fixture.writer();
    let quarantine = |scope: &CursorScope| {
        bifrost_types::AccountErrorBuilder::new(PrimaryCause::State(
            bifrost_types::StateCause::CursorInvalid {
                scope: scope.clone(),
            },
        ))
        .operation(bifrost_types::AccountOperation::SyncChanges)
        .scope(bifrost_types::ErrorScope::Cursor(scope.clone()))
        .try_build()
        .expect("error")
    };
    super::recovery::disable_scope(&fixture.ctx(&writer), waiting.clone(), quarantine(&waiting))
        .await;
    // Hold the reopen lock so the reader's wake for `queued` is sent but not
    // dispatched, then quarantine it while it sits in the queue.
    let lock = fixture.slot.reopen_lock.lock().await;
    let _consumer = fixture
        .engine
        .account_changes_stream(&fixture.id)
        .expect("subscribe");
    turns().await;
    super::recovery::disable_scope(&fixture.ctx(&writer), queued.clone(), quarantine(&queued))
        .await;
    drop(lock);
    turns().await;
    assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 2);
    assert!(fixture.slot.cursors.snapshot(&waiting).is_none());
    assert!(fixture.slot.cursors.snapshot(&queued).is_none());
    drop(writer);
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

#[tokio::test(start_paused = true)]
async fn deferred_attach_capacity_wait_preserves_resume_and_serves_its_sibling() {
    use std::sync::atomic::AtomicBool;

    let waiting = CursorScope::Folder(bifrost_types::FolderId("waiting".into()));
    let sibling = CursorScope::Folder(bifrost_types::FolderId("sibling".into()));
    let available = Arc::new(AtomicBool::new(false));
    let mut account = common::StubAccount::new(vec![waiting.clone(), sibling.clone()]);
    account.establishment = |_| CursorEstablishment::EstablishViaInventory;
    account.inventory_hook = Some(common::establishing_inventory());
    account.resume_inventory = true;
    account.defer_establishment_hook = Some({
        let available = Arc::clone(&available);
        let waiting = waiting.clone();
        Arc::new(move |scope| scope == &waiting && !available.load(Ordering::SeqCst))
    });
    let account = Arc::new(account);
    let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
        .build()
        .expect("engine");
    let id = AccountId("capacity-resume".into());
    let saved = common::cursor_for(&waiting, b"saved");
    let fence = engine
        .checkpoints
        .claim_attachment(&id)
        .await
        .expect("claim seed ownership");
    engine
        .checkpoints
        .put_change_cursor(&id, fence, saved.clone())
        .await
        .expect("seed resume");
    engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![Arc::clone(&account)])),
        )
        .await
        .expect("attach");
    let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
    let fence = slot.coverage.scope_fence(&waiting);
    let _consumer = engine.account_changes_stream(&id).expect("subscribe");
    turns().await;
    assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 1);
    assert!(slot.cursors.snapshot(&sibling).is_some());
    assert!(slot.cursors.snapshot(&waiting).is_none());
    step(30).await;
    assert_eq!(account.inventory_resume_calls.load(Ordering::SeqCst), 0);
    assert_eq!(slot.coverage.scope_fence(&waiting), fence);
    assert_eq!(
        engine
            .checkpoints
            .get_change_cursor(&id, &waiting)
            .await
            .expect("read resume"),
        Some(saved),
    );

    available.store(true, Ordering::SeqCst);
    step(30).await;
    assert_eq!(account.inventory_resume_calls.load(Ordering::SeqCst), 1);
    assert!(slot.cursors.snapshot(&waiting).is_some());
    engine.detach(&id).await.expect("detach");
}

#[tokio::test(start_paused = true)]
async fn schema_clear_capacity_wait_preserves_the_committed_clear_and_serves_its_sibling() {
    use std::sync::atomic::AtomicBool;

    let waiting = CursorScope::Folder(bifrost_types::FolderId("waiting".into()));
    let sibling = CursorScope::Folder(bifrost_types::FolderId("sibling".into()));
    let available = Arc::new(AtomicBool::new(false));
    let mut account = account();
    account.defer_establishment_hook = Some({
        let available = Arc::clone(&available);
        let waiting = waiting.clone();
        Arc::new(move |scope| scope == &waiting && !available.load(Ordering::SeqCst))
    });
    let account = Arc::new(account);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::clone(
        &account,
    )])))
    .await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let epoch = ctx.cursors.lifecycle_epoch(&waiting);
    let before = ctx.deferred_schema_reset.completed();
    {
        let _lock = ctx.reopen_lock.lock().await;
        let followup = handle_schema_incompatible(
            &ctx,
            HashMap::from([
                (waiting.clone(), epoch),
                (sibling.clone(), ctx.cursors.lifecycle_epoch(&sibling)),
            ]),
        )
        .await;
        ctx.park_followup(followup);
    }
    let completed = ctx.deferred_schema_reset.completed();
    assert!(completed > before);
    assert!(ctx.cursors.snapshot(&sibling).is_some());
    assert!(ctx.cursors.snapshot(&waiting).is_none());
    assert_eq!(calls(&account), 1);
    let fence = ctx.coverage.scope_fence(&waiting);
    turns().await;
    step(30).await;
    assert_eq!(calls(&account), 1);

    available.store(true, Ordering::SeqCst);
    step(30).await;
    assert!(ctx.cursors.snapshot(&waiting).is_some());
    assert_eq!(calls(&account), 2);
    assert_eq!(ctx.coverage.scope_fence(&waiting), fence);
    assert_eq!(ctx.deferred_schema_reset.completed(), completed);
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

#[tokio::test(start_paused = true)]
async fn reattach_capacity_wait_resumes_saved_position_and_retires_stale_obligations() {
    use std::sync::atomic::AtomicBool;

    let folder = |name: &str| CursorScope::Folder(bifrost_types::FolderId(name.into()));
    let retained = folder("retained");
    let sibling = folder("first-listing");
    let waiting = folder("waiting");
    let deleted = folder("deleted");
    let replaced = folder("replaced");
    let available = Arc::new(AtomicBool::new(false));

    let initial = Arc::new(common::StubAccount::new(vec![retained.clone()]));
    let mut next = common::StubAccount::new(vec![
        retained.clone(),
        sibling.clone(),
        waiting.clone(),
        deleted.clone(),
        replaced.clone(),
    ]);
    next.establishment = |_| CursorEstablishment::EstablishViaInventory;
    next.inventory_hook = Some(common::establishing_inventory());
    next.resume_inventory = true;
    next.defer_establishment_hook = Some({
        let available = Arc::clone(&available);
        let sibling = sibling.clone();
        let retained = retained.clone();
        let replaced = replaced.clone();
        Arc::new(move |scope| {
            assert_ne!(scope, &retained, "installed cursors stay installed");
            scope != &sibling && (scope == &replaced || !available.load(Ordering::SeqCst))
        })
    });
    let next = Arc::new(next);
    let last = Arc::new(account());
    let saved = common::cursor_for(&waiting, b"saved");
    let fixture = Fixture::with_seed(
        Arc::new(common::StubFactory::queue(vec![
            initial,
            Arc::clone(&next),
            Arc::clone(&last),
        ])),
        crate::EngineConfig::default(),
        [saved.clone()],
    )
    .await;
    let _consumer = fixture
        .engine
        .account_changes_stream(&fixture.id)
        .expect("subscribe");
    let retained_cursor = fixture
        .slot
        .cursors
        .snapshot(&retained)
        .expect("installed cursor");
    let fence = fixture.slot.coverage.scope_fence(&waiting);

    fixture.engine.reattach(&fixture.id).await.expect("cutover");
    // The sibling's walk runs behind the cutover on the reattach's worker.
    for _ in 0..200 {
        if fixture.slot.cursors.snapshot(&sibling).is_some() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(next.inventory_calls.load(Ordering::SeqCst), 1);
    assert!(fixture.slot.cursors.snapshot(&sibling).is_some());
    assert_eq!(
        fixture.slot.cursors.snapshot(&retained),
        Some(retained_cursor)
    );
    super::supervisor::dispatch(
        &fixture.slot,
        ReopenRequest::ScopeDeleted {
            scope: deleted.clone(),
        }
        .into(),
        fixture.slot.deferred_schema_reset.completed(),
    )
    .await;

    turns().await;
    step(30).await;
    assert_eq!(next.inventory_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.slot.coverage.scope_fence(&waiting), fence);
    assert_eq!(
        fixture
            .engine
            .checkpoints
            .get_change_cursor(&fixture.id, &waiting)
            .await
            .expect("read resume"),
        Some(saved),
    );

    available.store(true, Ordering::SeqCst);
    step(30).await;
    assert_eq!(next.inventory_resume_calls.load(Ordering::SeqCst), 1);
    assert!(fixture.slot.cursors.snapshot(&waiting).is_some());
    assert!(fixture.slot.cursors.snapshot(&deleted).is_none());

    // Leave a cursorless obligation in this incarnation, then cut over
    // before its next capacity check.
    assert!(fixture.slot.cursors.snapshot(&replaced).is_none());
    fixture
        .engine
        .reattach(&fixture.id)
        .await
        .expect("second cutover");
    step(30).await;
    assert_eq!(calls(&last), 0);
    assert!(fixture.slot.cursors.snapshot(&replaced).is_none());
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

#[tokio::test(start_paused = true)]
async fn aborted_reattach_capacity_wait_leaves_no_retry_on_the_live_account() {
    let waiting = CursorScope::Folder(bifrost_types::FolderId("waiting".into()));
    let initial = Arc::new(account());
    let mut next = common::StubAccount::new(vec![waiting.clone()]);
    next.defer_establishment_hook = Some(Arc::new(|_| true));
    *next.memberships_error.get_mut().expect("membership error") =
        Some(teardown_throttle(120, Some("abort-before-cutover")));
    let next = Arc::new(next);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::clone(&initial),
        Arc::clone(&next),
    ])))
    .await;

    assert!(fixture.engine.reattach(&fixture.id).await.is_err());
    assert_eq!(calls(&next), 0);
    assert_eq!(next.closed.load(Ordering::SeqCst), 1);
    turns().await;
    step(30).await;
    assert_eq!(calls(&initial), 0);
    assert!(fixture.slot.cursors.snapshot(&waiting).is_none());
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

#[tokio::test(start_paused = true)]
async fn viewed_scopes_wake_only_newly_viewed_live_polls() {
    let folder = |name: &str| CursorScope::Folder(bifrost_types::FolderId(name.into()));
    let scope = folder("viewed");
    let sibling = folder("sibling");
    let checks = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut account = common::StubAccount::new(vec![scope.clone(), sibling.clone()]);
    account.defer_changes_hook = Some({
        let checks = Arc::clone(&checks);
        Arc::new(move |cursor| {
            checks.lock().expect("checks").push(cursor.scope.clone());
            true
        })
    });
    account.changes_hook = Some(Arc::new(|_| panic!("deferred changes opened")));
    let account = Arc::new(account);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::clone(
        &account,
    )])))
    .await;
    step(1).await;
    assert_eq!(checks.lock().expect("checks").len(), 2);
    checks.lock().expect("checks").clear();

    let set_view = |scopes: &[CursorScope]| {
        let revision = fixture
            .engine
            .topology(&fixture.id)
            .expect("topology")
            .revision;
        fixture
            .engine
            .set_viewed_scopes(&fixture.id, revision, scopes)
            .expect("set view");
    };
    set_view(&[scope.clone(), scope.clone()]);
    step(1).await;
    assert_eq!(
        checks.lock().expect("checks").as_slice(),
        std::slice::from_ref(&scope),
    );

    set_view(std::slice::from_ref(&scope));
    step(1).await;
    assert_eq!(
        checks.lock().expect("checks").as_slice(),
        std::slice::from_ref(&scope),
    );

    set_view(&[]);
    set_view(&[scope.clone(), sibling.clone()]);
    step(1).await;
    let checks = checks.lock().expect("checks").clone();
    assert_eq!(checks.len(), 3);
    assert_eq!(
        checks.iter().filter(|checked| *checked == &scope).count(),
        2
    );
    assert_eq!(
        checks.iter().filter(|checked| *checked == &sibling).count(),
        1
    );
    assert_eq!(
        *account.lanes.lifecycle.viewed_scopes.lock().expect("views"),
        [
            vec![scope.clone(), scope.clone()],
            vec![scope.clone()],
            vec![],
            vec![scope, sibling],
        ],
    );
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

#[tokio::test(start_paused = true)]
async fn viewed_scopes_stay_on_the_installed_account_during_reattach() {
    let scope = CursorScope::Folder(bifrost_types::FolderId("same-name".into()));
    let staging = CursorScope::Folder(bifrost_types::FolderId("staging".into()));
    let initial = Arc::new(common::StubAccount::new(vec![scope.clone()]));
    let mut next = common::StubAccount::new(vec![scope.clone(), staging.clone()]);
    let staging_started = Arc::new(Notify::new());
    next.defer_establishment_hook = Some({
        let staging_started = Arc::clone(&staging_started);
        Arc::new(move |_| {
            staging_started.notify_one();
            true
        })
    });
    let next_checks = Arc::new(AtomicUsize::new(0));
    next.defer_changes_hook = Some({
        let next_checks = Arc::clone(&next_checks);
        Arc::new(move |_| {
            next_checks.fetch_add(1, Ordering::SeqCst);
            true
        })
    });
    let next = Arc::new(next);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::clone(&initial),
        Arc::clone(&next),
    ])))
    .await;
    let set_view = |scopes: &[CursorScope]| {
        let revision = fixture
            .engine
            .topology(&fixture.id)
            .expect("topology")
            .revision;
        fixture
            .engine
            .set_viewed_scopes(&fixture.id, revision, scopes)
            .expect("set view");
    };
    set_view(std::slice::from_ref(&scope));
    let before = fixture.engine.topology(&fixture.id).expect("topology");
    assert_eq!(before.discovered, vec![scope.clone()]);
    let mut controls = fixture
        .engine
        .account_control_stream(&fixture.id)
        .expect("control stream");

    let owner = fixture.slot.coverage.establishment_owner(&staging);
    let held = owner.acquire_preempting().await;
    let reattach = fixture.engine.reattach(&fixture.id);
    tokio::pin!(reattach);
    tokio::select! {
        () = staging_started.notified() => {}
        result = &mut reattach => panic!("reattach finished while staging was blocked: {result:?}"),
    }
    set_view(&[]);
    set_view(std::slice::from_ref(&scope));
    assert_eq!(
        *initial.lanes.lifecycle.viewed_scopes.lock().expect("views"),
        [vec![scope.clone()], vec![], vec![scope.clone()]],
    );
    assert!(
        next.lanes
            .lifecycle
            .viewed_scopes
            .lock()
            .expect("views")
            .is_empty()
    );

    drop(held);
    reattach.await.expect("cutover");
    step(1).await;
    assert!(
        next.lanes
            .lifecycle
            .viewed_scopes
            .lock()
            .expect("views")
            .is_empty()
    );
    assert_eq!(next_checks.load(Ordering::SeqCst), 1);

    // Every committed cutover is announced, capabilities unchanged or not,
    // and the topology already answers the announced revision.
    let after = fixture.engine.topology(&fixture.id).expect("topology");
    assert_ne!(after.revision, before.revision);
    assert_eq!(after.discovered, vec![scope.clone(), staging.clone()]);
    let announced = loop {
        if let crate::AccountControl::Replaced(revision) =
            controls.try_recv().expect("replacement announced")
        {
            break revision;
        }
    };
    assert_eq!(announced, after.revision);
    // A view decided against the replaced topology is refused and changes
    // nothing.
    assert!(matches!(
        fixture.engine.set_viewed_scopes(
            &fixture.id,
            before.revision,
            std::slice::from_ref(&scope)
        ),
        Err(Error::StaleTopology(_))
    ));
    assert!(
        next.lanes
            .lifecycle
            .viewed_scopes
            .lock()
            .expect("views")
            .is_empty()
    );

    set_view(std::slice::from_ref(&scope));
    step(1).await;
    assert_eq!(next_checks.load(Ordering::SeqCst), 2);
    assert_eq!(
        *next.lanes.lifecycle.viewed_scopes.lock().expect("views"),
        [vec![scope]],
    );
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

/// A priority set while a reopen is between its pre-discovery apply and its
/// cutover reaches only the retiring account through the control applier; the
/// cutover replays it onto the replacement, so the successor does not keep the
/// priority it was opened at until the next control event.
#[tokio::test(start_paused = true)]
async fn a_priority_set_during_a_reopen_reaches_the_replacement_at_cutover() {
    let staging = CursorScope::Folder(bifrost_types::FolderId("staging".into()));
    let initial = Arc::new(common::StubAccount::new(vec![]));
    let mut next = common::StubAccount::new(vec![staging.clone()]);
    let staging_started = Arc::new(Notify::new());
    next.defer_establishment_hook = Some({
        let staging_started = Arc::clone(&staging_started);
        Arc::new(move |_| {
            staging_started.notify_one();
            true
        })
    });
    let next = Arc::new(next);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::clone(&initial),
        Arc::clone(&next),
    ])))
    .await;
    turns().await;

    let owner = fixture.slot.coverage.establishment_owner(&staging);
    let held = owner.acquire_preempting().await;
    let reattach = fixture.engine.reattach(&fixture.id);
    tokio::pin!(reattach);
    tokio::select! {
        () = staging_started.notified() => {}
        result = &mut reattach => panic!("reattach finished while staging was blocked: {result:?}"),
    }
    let opened_at = next.priorities_set.lock().expect("priorities").clone();
    assert_eq!(opened_at, [bifrost_types::Priority::Normal]);
    fixture.slot.control.priority(bifrost_types::Priority::Bulk);
    turns().await;
    assert_eq!(
        initial.priorities_set.lock().expect("priorities").last(),
        Some(&bifrost_types::Priority::Bulk),
        "the applier serves the account that is still installed",
    );
    assert_eq!(*next.priorities_set.lock().expect("priorities"), opened_at);

    drop(held);
    reattach.await.expect("cutover");
    assert_eq!(
        next.priorities_set.lock().expect("priorities").last(),
        Some(&bifrost_types::Priority::Bulk),
    );
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

#[tokio::test(start_paused = true)]
async fn a_cap_set_during_a_reopen_reaches_the_replacement_at_cutover() {
    let staging = CursorScope::Folder(bifrost_types::FolderId("staging".into()));
    let initial = Arc::new(common::StubAccount::new(vec![]));
    let mut next = common::StubAccount::new(vec![staging.clone()]);
    let staging_started = Arc::new(Notify::new());
    next.defer_establishment_hook = Some({
        let staging_started = Arc::clone(&staging_started);
        Arc::new(move |_| {
            staging_started.notify_one();
            true
        })
    });
    let next = Arc::new(next);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::clone(&initial),
        Arc::clone(&next),
    ])))
    .await;
    turns().await;

    let owner = fixture.slot.coverage.establishment_owner(&staging);
    let held = owner.acquire_preempting().await;
    let reattach = fixture.engine.reattach(&fixture.id);
    tokio::pin!(reattach);
    tokio::select! {
        () = staging_started.notified() => {}
        result = &mut reattach => panic!("reattach finished while staging was blocked: {result:?}"),
    }
    let cap = bifrost_types::BandwidthCap::new(512);
    fixture.slot.control.bandwidth_cap(cap);
    turns().await;
    assert_eq!(
        initial.caps_set.lock().expect("bandwidth caps").last(),
        Some(&cap),
        "the applier serves the account that is still installed",
    );
    assert_eq!(*next.caps_set.lock().expect("bandwidth caps"), [None]);

    drop(held);
    reattach.await.expect("cutover");
    assert_eq!(
        next.caps_set.lock().expect("bandwidth caps").last(),
        Some(&cap),
    );
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

/// A reattach writes only a fresh `Ready` cursor itself. A cursor its inventory
/// walk concluded stays in memory until the consumer acknowledges the walk's
/// terminal page: written at the cutover, a process exit before that
/// acknowledgement would leave a stored cursor the next attach adopts as
/// `Ready`, past a baseline the consumer never committed.
#[tokio::test(start_paused = true)]
async fn a_reattach_leaves_a_walked_cursor_to_the_consumers_acknowledgement() {
    let folder = |name: &str| CursorScope::Folder(bifrost_types::FolderId(name.into()));
    let (walked, ready) = (folder("walked"), folder("ready"));
    let mut next = common::StubAccount::new(vec![walked.clone(), ready.clone()]);
    next.establishment = |scope| match scope {
        CursorScope::Folder(folder) if folder.0 == "walked" => {
            CursorEstablishment::EstablishViaInventory
        }
        _ => CursorEstablishment::Ready(common::cursor_for(scope, b"stub-ready")),
    };
    next.inventory_hook = Some(common::establishing_inventory());
    let next = Arc::new(next);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(account()),
        Arc::clone(&next),
    ])))
    .await;
    // A reader that never acknowledges.
    let _consumer = fixture
        .engine
        .account_changes_stream(&fixture.id)
        .expect("subscribe");

    fixture.engine.reattach(&fixture.id).await.expect("cutover");
    // The walk runs behind the cutover (see `WalkPolicy`), on the worker the
    // reattach started; let it run.
    for _ in 0..200 {
        if fixture.slot.cursors.snapshot(&walked).is_some() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(next.inventory_calls.load(Ordering::SeqCst), 1);
    assert!(fixture.slot.cursors.snapshot(&walked).is_some());
    assert!(fixture.slot.cursors.snapshot(&ready).is_some());
    let stored = |scope: CursorScope| {
        let store = Arc::clone(&fixture.engine.checkpoints);
        let id = fixture.id.clone();
        async move { store.get_change_cursor(&id, &scope).await.expect("read") }
    };
    assert!(
        stored(walked).await.is_none(),
        "an unacknowledged walk's cursor must not be durable"
    );
    assert!(
        stored(ready).await.is_some(),
        "a fresh Ready cursor is still the reattach's to write"
    );
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

/// A provider deletion retires a scope without the reopen lock a reattach
/// holds. A scope retired while the reattach is staging must not come back at
/// the cutover: neither a carried copy of a live cursor the retirement deleted,
/// nor a cursor the reattach established before the retirement, which must not
/// be made durable either.
#[tokio::test(start_paused = true)]
async fn a_scope_retired_during_a_reattach_is_not_installed_or_persisted() {
    use std::sync::OnceLock;
    use std::sync::atomic::AtomicBool;

    let folder = |name: &str| CursorScope::Folder(bifrost_types::FolderId(name.into()));
    let (carried, established, trigger) =
        (folder("carried"), folder("established"), folder("trigger"));
    let slot: Arc<OnceLock<Arc<AccountSlot>>> = Arc::new(OnceLock::new());
    let fired = Arc::new(AtomicBool::new(false));
    let mut next =
        common::StubAccount::new(vec![carried.clone(), established.clone(), trigger.clone()]);
    // Consulted once per cursorless scope, in discovery order: by the time
    // `trigger` is asked, `established` has its staged cursor and `carried`
    // its staged copy. Retire both there, as the lifecycle reader would.
    next.defer_establishment_hook = Some({
        let slot = Arc::clone(&slot);
        let fired = Arc::clone(&fired);
        let (carried, established, trigger) =
            (carried.clone(), established.clone(), trigger.clone());
        Arc::new(move |scope| {
            if scope == &trigger && !fired.swap(true, Ordering::SeqCst) {
                let slot = slot.get().expect("slot");
                let writer = slot.writer();
                let ctx = slot.recovery(&writer);
                for retired in [&carried, &established] {
                    crate::multiplexer::retire_deleted_scope(&ctx.cursors, &ctx.control, retired);
                }
            }
            false
        })
    });
    let next = Arc::new(next);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(common::StubAccount::new(vec![carried.clone()])),
        Arc::clone(&next),
    ])))
    .await;
    assert!(fixture.slot.cursors.snapshot(&carried).is_some());
    let _ = slot.set(Arc::clone(&fixture.slot));

    fixture.engine.reattach(&fixture.id).await.expect("cutover");
    assert!(fired.load(Ordering::SeqCst));
    assert!(fixture.slot.cursors.snapshot(&trigger).is_some());
    assert!(
        fixture.slot.cursors.snapshot(&carried).is_none(),
        "a carried copy must not resurrect a retired scope"
    );
    assert!(
        fixture.slot.cursors.snapshot(&established).is_none(),
        "a staged cursor of a retired scope must not be installed"
    );
    assert!(
        fixture
            .engine
            .checkpoints
            .get_change_cursor(&fixture.id, &established)
            .await
            .expect("read")
            .is_none(),
        "a staged cursor of a retired scope must not be made durable"
    );
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

/// Push intent that never held coverage, so a reopen asks it best effort.
const NEVER_COVERED: CursorScope = CursorScope::Type(ObjectType::Contact);

/// A push-capable account labelled `label` that discovers [`SCOPE`] and
/// [`NEVER_COVERED`] and refuses `refused` per scope, failing the whole ask with a network error
/// when nothing is accepted.
fn push_scripted(
    label: &str,
    refused: Vec<CursorScope>,
    asks: &common::PushAsks,
) -> Arc<common::StubAccount> {
    let mut account = account();
    account.scopes = vec![SCOPE, NEVER_COVERED];
    account.caps.push = bifrost_types::PushCapability::InProcess;
    account.push_lane_specs = common::StubAccount::registration_lanes();
    account.push_label = label.into();
    account.lanes.push.push_subscribe =
        Some(common::scripted_push_subscribe(label, refused, true, asks));
    Arc::new(account)
}

fn asks_of(asks: &common::PushAsks, label: &str) -> Vec<Vec<CursorScope>> {
    asks.lock()
        .expect("asks lock")
        .iter()
        .filter(|(called, _)| called == label)
        .map(|(_, scopes)| scopes.clone())
        .collect()
}

/// A cursorless intent cannot claim the healthy folder's slot during reopen.
#[tokio::test(start_paused = true)]
async fn a_cursorless_push_intent_waits_for_live_establishment() {
    let asks = common::PushAsks::default();
    let mut old = push_capable("old");
    old.lanes.push.push_subscribe = Some(common::scripted_push_subscribe(
        "old",
        vec![NEVER_COVERED],
        false,
        &asks,
    ));
    let mut next = push_capable("next");
    next.scopes = vec![NEVER_COVERED, SCOPE];
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    next.defer_establishment_hook = Some({
        let ready = Arc::clone(&ready);
        Arc::new(move |scope| scope == &NEVER_COVERED && !ready.load(Ordering::SeqCst))
    });
    let next = Arc::new(next);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(old),
        Arc::clone(&next),
    ])))
    .await;
    fixture
        .engine
        .subscribe_push(&fixture.id, &[NEVER_COVERED, SCOPE])
        .await
        .expect("record intent");
    fixture.engine.reattach(&fixture.id).await.expect("reopen");
    assert!(fixture.slot.cursors.snapshot(&NEVER_COVERED).is_none());
    assert_eq!(
        next.push_log.subscribed(),
        vec![("next".into(), vec![SCOPE])]
    );

    ready.store(true, Ordering::SeqCst);
    let writer = fixture.writer();
    let epoch = fixture.slot.cursors.lifecycle_epoch(&NEVER_COVERED);
    let _ = establish_if_absent(&fixture.ctx(&writer), NEVER_COVERED, epoch).await;
    assert!(fixture.slot.cursors.snapshot(&NEVER_COVERED).is_some());
    settle(|| {
        fixture
            .slot
            .subscriptions
            .snapshot()
            .iter()
            .any(|row| row.scopes == vec![NEVER_COVERED])
    })
    .await;
    assert_eq!(
        next.push_log.subscribed(),
        vec![
            ("next".into(), vec![SCOPE]),
            ("next".into(), vec![NEVER_COVERED]),
        ]
    );
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

/// An unsupported folder stays polled until its cursor incarnation changes.
#[tokio::test(start_paused = true)]
async fn a_definitive_push_refusal_expires_when_the_folder_returns() {
    let asks = common::PushAsks::default();
    let mut account = push_capable("steady");
    let refusing = common::scripted_push_subscribe("steady", vec![SCOPE], false, &asks);
    let accepting = common::scripted_push_subscribe("steady", vec![], false, &asks);
    let refused = Arc::new(std::sync::atomic::AtomicBool::new(true));
    account.lanes.push.push_subscribe = Some({
        let refused = Arc::clone(&refused);
        Arc::new(move |scopes| {
            if refused.load(Ordering::SeqCst) {
                refusing(scopes)
            } else {
                accepting(scopes)
            }
        })
    });
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::new(
        account,
    )])))
    .await;
    fixture
        .engine
        .subscribe_push(&fixture.id, &[SCOPE])
        .await
        .expect("record intent");
    step(60).await;
    assert_eq!(asks_of(&asks, "steady"), vec![vec![SCOPE]]);

    fixture.slot.cursors.delete(&SCOPE);
    refused.store(false, Ordering::SeqCst);
    let writer = fixture.writer();
    let epoch = fixture.slot.cursors.lifecycle_epoch(&SCOPE);
    let _ = establish_if_absent(&fixture.ctx(&writer), SCOPE, epoch).await;
    settle(|| !fixture.slot.subscriptions.is_empty()).await;
    assert_eq!(asks_of(&asks, "steady"), vec![vec![SCOPE], vec![SCOPE]]);
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

/// A hintless transport failure on RETRY keeps the folder eligible.
#[tokio::test(start_paused = true)]
async fn a_hintless_push_failure_is_retried_in_the_same_account_generation() {
    let asks = common::PushAsks::default();
    let offline = common::scripted_push_subscribe("next", vec![NEVER_COVERED], true, &asks);
    let online = common::scripted_push_subscribe("next", vec![], false, &asks);
    let mut next = push_capable("next");
    next.scopes = vec![SCOPE, NEVER_COVERED];
    let archive_attempts = AtomicUsize::new(0);
    next.lanes.push.push_subscribe = Some(Arc::new(move |scopes| {
        if scopes == [NEVER_COVERED] && archive_attempts.fetch_add(1, Ordering::SeqCst) == 0 {
            offline(scopes)
        } else {
            online(scopes)
        }
    }));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        push_scripted("old", vec![NEVER_COVERED], &asks),
        Arc::new(next),
    ])))
    .await;
    fixture
        .engine
        .subscribe_push(&fixture.id, &[SCOPE, NEVER_COVERED])
        .await
        .expect("intent");
    fixture.engine.reattach(&fixture.id).await.expect("reopen");
    let generation = fixture.slot.current.load().generation();
    assert_eq!(
        asks_of(&asks, "next"),
        vec![vec![SCOPE], vec![NEVER_COVERED]]
    );
    step(29).await;
    assert_eq!(asks_of(&asks, "next").len(), 2, "respect the backoff");
    step(2).await;
    settle(|| {
        fixture
            .slot
            .subscriptions
            .snapshot()
            .iter()
            .any(|row| row.scopes == vec![NEVER_COVERED])
    })
    .await;
    assert_eq!(
        asks_of(&asks, "next"),
        vec![vec![SCOPE], vec![NEVER_COVERED], vec![NEVER_COVERED]]
    );
    assert_eq!(fixture.slot.current.load().generation(), generation);
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

/// A push fault on the recreate ask that outlives a restart's earlier
/// attempts does not pause the account: the final attempt commits with push
/// polled, warns `PushDegraded` once the cutover committed, and owes the
/// coverage to the next reopen, whose recreate ask restores it.
#[tokio::test(start_paused = true)]
async fn a_persistent_recreate_fault_degrades_the_final_restart_attempt() {
    let asks = common::PushAsks::default();
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        push_scripted("old", vec![], &asks),
        push_scripted("first", vec![SCOPE, NEVER_COVERED], &asks),
        push_scripted("second", vec![SCOPE, NEVER_COVERED], &asks),
        push_scripted("final", vec![SCOPE, NEVER_COVERED], &asks),
        push_scripted("healed", vec![], &asks),
    ])))
    .await;
    // Intent order puts the never-covered scope first, so only the owed
    // coverage's place in the recreate ask can put `SCOPE` ahead of it.
    assert!(
        fixture
            .slot
            .subscriptions
            .record(&[NEVER_COVERED], None, vec![])
    );
    assert!(fixture.slot.subscriptions.record(
        &[SCOPE],
        Some(bifrost_types::SubscriptionHandle("old".into())),
        vec![SCOPE]
    ));
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let mut changes = ctx.delivery.observe();

    assert!(
        restart_account(&ctx).await.is_some(),
        "the final attempt commits instead of pausing the account"
    );
    // The aborting attempts stop at the recreate ask; the degraded one skips
    // the best-effort ask rather than spend the faulting provider on it.
    for label in ["first", "second", "final"] {
        assert_eq!(asks_of(&asks, label), vec![vec![SCOPE]], "{label}");
    }
    assert_eq!(fixture.slot.boundary.snapshot(), BoundaryRequest::Run);
    assert_eq!(fixture.slot.subscriptions.owed(), vec![SCOPE]);
    assert!(fixture.slot.subscriptions.is_empty());
    let mut degraded = 0;
    while let Ok(event) = changes.try_recv() {
        match event.event.as_ref() {
            SyncEvent::Terminated(error) => panic!("no termination expected: {error}"),
            SyncEvent::Warning(warning)
                if warning.kind
                    == bifrost_types::WarningKind::Engine(
                        bifrost_types::EngineNotice::PushDegraded { lane: None },
                    ) =>
            {
                assert!(warning.error.is_some(), "the warning carries the fault");
                degraded += 1;
            }
            _ => {}
        }
    }
    assert_eq!(degraded, 1, "one PushDegraded warning, after the commit");

    assert!(restart_account(&ctx).await.is_some());
    assert_eq!(
        asks_of(&asks, "healed"),
        vec![vec![SCOPE], vec![NEVER_COVERED]],
        "the owed coverage is recreated, not demoted to the best-effort ask"
    );
    assert!(fixture.slot.subscriptions.owed().is_empty());
    let rows: Vec<Vec<CursorScope>> = fixture
        .slot
        .subscriptions
        .snapshot()
        .into_iter()
        .map(|row| row.scopes)
        .collect();
    assert_eq!(rows, vec![vec![SCOPE], vec![NEVER_COVERED]]);
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

type StoreFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// An in-memory store whose change-cursor delete fails while `fail` is set.
struct RefusingDeleteStore {
    inner: Arc<crate::cursor::InMemoryCheckpointStore>,
    fail: Arc<std::sync::atomic::AtomicBool>,
}

impl crate::cursor::CheckpointStore for RefusingDeleteStore {
    crate::delegate_store_bookkeeping!(inner);

    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a AccountId,
        fence: crate::cursor::AttachmentFence,
        ledger: crate::cursor::DebtLedger,
    ) -> StoreFuture<'a, Result<(), Error>> {
        self.inner.clear_account_checkpoints(account, fence, ledger)
    }

    fn apply_transition<'a>(
        &'a self,
        account: &'a AccountId,
        fence: crate::cursor::AttachmentFence,
        transition: crate::cursor::store::CheckpointTransition,
    ) -> StoreFuture<'a, Result<(), Error>> {
        self.inner.apply_transition(account, fence, transition)
    }

    fn get_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> StoreFuture<'a, Result<Option<ChangeCursor>, Error>> {
        self.inner.get_change_cursor(account, scope)
    }

    fn read_backfill_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> StoreFuture<'a, Result<crate::LaneRead<bifrost_types::BackfillCheckpoint>, Error>> {
        self.inner.read_backfill_lane(account, scope)
    }

    fn put_ledger<'a>(
        &'a self,
        account: &'a AccountId,
        fence: crate::cursor::AttachmentFence,
        ledger: crate::cursor::DebtLedger,
    ) -> StoreFuture<'a, Result<(), Error>> {
        self.inner.put_ledger(account, fence, ledger)
    }

    fn get_ledger<'a>(
        &'a self,
        account: &'a AccountId,
    ) -> StoreFuture<'a, Result<crate::cursor::DebtLedger, Error>> {
        self.inner.get_ledger(account)
    }

    fn retire_lane<'a>(
        &'a self,
        account: &'a AccountId,
        fence: crate::cursor::AttachmentFence,
        scope: &'a CursorScope,
        lane: crate::PurgeLane,
        expect: crate::RetireExpect,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, Error>> + Send + 'a>> {
        match lane {
            crate::PurgeLane::Change => {
                if self.fail.load(Ordering::SeqCst) {
                    return Box::pin(async {
                        Err(Error::CheckpointStore("delete refused".into()))
                    });
                }
                self.inner.retire_lane(account, fence, scope, lane, expect)
            }
            crate::PurgeLane::Backfill => {
                self.inner.retire_lane(account, fence, scope, lane, expect)
            }
        }
    }
}

/// An in-memory store whose change-lane reads fail while `failures` is
/// positive, one failure per read.
struct FailingChangeReads {
    inner: Arc<crate::cursor::InMemoryCheckpointStore>,
    failures: Arc<AtomicUsize>,
}

impl crate::cursor::CheckpointStore for FailingChangeReads {
    crate::delegate_store_bookkeeping!(inner, custom_change_read);

    fn read_change_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> StoreFuture<'a, Result<crate::ChangeLaneRead, Error>> {
        if self
            .failures
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            return Box::pin(async { Err(Error::CheckpointStore("read refused".into())) });
        }
        self.inner.read_change_lane(account, scope)
    }

    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a AccountId,
        fence: crate::cursor::AttachmentFence,
        ledger: crate::cursor::DebtLedger,
    ) -> StoreFuture<'a, Result<(), Error>> {
        self.inner.clear_account_checkpoints(account, fence, ledger)
    }

    fn apply_transition<'a>(
        &'a self,
        account: &'a AccountId,
        fence: crate::cursor::AttachmentFence,
        transition: crate::cursor::store::CheckpointTransition,
    ) -> StoreFuture<'a, Result<(), Error>> {
        self.inner.apply_transition(account, fence, transition)
    }

    fn get_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> StoreFuture<'a, Result<Option<ChangeCursor>, Error>> {
        self.inner.get_change_cursor(account, scope)
    }

    fn read_backfill_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> StoreFuture<'a, Result<crate::LaneRead<bifrost_types::BackfillCheckpoint>, Error>> {
        self.inner.read_backfill_lane(account, scope)
    }

    fn put_ledger<'a>(
        &'a self,
        account: &'a AccountId,
        fence: crate::cursor::AttachmentFence,
        ledger: crate::cursor::DebtLedger,
    ) -> StoreFuture<'a, Result<(), Error>> {
        self.inner.put_ledger(account, fence, ledger)
    }

    fn get_ledger<'a>(
        &'a self,
        account: &'a AccountId,
    ) -> StoreFuture<'a, Result<crate::cursor::DebtLedger, Error>> {
        self.inner.get_ledger(account)
    }

    fn retire_lane<'a>(
        &'a self,
        account: &'a AccountId,
        fence: crate::cursor::AttachmentFence,
        scope: &'a CursorScope,
        lane: crate::PurgeLane,
        expect: crate::RetireExpect,
    ) -> StoreFuture<'a, Result<bool, Error>> {
        self.inner.retire_lane(account, fence, scope, lane, expect)
    }
}

/// A scoped repair whose every attempt fails on the checkpoint store leaves
/// the cursorless folder to a capacity-recheck wake instead of terminating
/// it: the local store recovered, and the folder establishes. Bites: without
/// the park the budget broadcasts `Terminated` and nothing ever retries.
#[tokio::test(start_paused = true)]
async fn a_repair_spent_on_the_checkpoint_store_parks_instead_of_terminating() {
    let failures = Arc::new(AtomicUsize::new(0));
    let engine = SyncEngine::builder(Arc::new(FailingChangeReads {
        inner: Arc::new(crate::cursor::InMemoryCheckpointStore::new()),
        failures: Arc::clone(&failures),
    }))
    .build()
    .expect("engine");
    let id = AccountId("repair".into());
    let account = Arc::new(common::StubAccount::new(vec![]));
    engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![
                Arc::<common::StubAccount>::clone(&account),
            ])),
        )
        .await
        .expect("attach");
    let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
    let mut events = slot.delivery.observe();
    let writer = slot.writer();
    let ctx = slot.recovery(&writer);
    failures.store(
        usize::try_from(super::recovery::pacing::REOPEN_RETRY_BUDGET.0).expect("budget"),
        Ordering::SeqCst,
    );
    re_establish_scope_with_backoff(
        &ctx,
        SCOPE,
        &ctx.control,
        slot.coverage.scope_fence(&SCOPE),
        resume(&ctx),
    )
    .await;
    assert!(slot.cursors.snapshot(&SCOPE).is_none());
    assert_eq!(
        slot.deferred_repairs.parked_repair(&SCOPE),
        Some(super::recovery::ScopeRepair::Resume)
    );
    while let Ok(event) = events.try_recv() {
        assert!(
            !matches!(event.event.as_ref(), SyncEvent::Terminated(_)),
            "a store failure does not terminate the folder: {event:?}"
        );
    }
    drop(ctx);
    drop(writer);
    for _ in 0..4 {
        step(31).await;
    }
    assert_eq!(slot.deferred_repairs.parked_repair(&SCOPE), None);
    assert!(slot.cursors.snapshot(&SCOPE).is_some());
    engine.detach(&id).await.expect("detach");
}

/// An unreadable row on a folder whose classified read a pending backfill
/// retirement refused at attach still triggers the account-wide clear before
/// anything establishes: the refused read handed out no row, so preflight
/// inspects it for its schema verdict alone. Bites: without the inspection the
/// deferred folder is skipped and its unreadable row survives the attach.
#[tokio::test(start_paused = true)]
async fn an_unreadable_row_behind_a_deferred_read_still_clears_the_account_at_attach() {
    use crate::cursor::CheckpointStore;
    let store = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let id = AccountId("repair".into());
    let fence = store.claim_attachment(&id).await.expect("seed ownership");
    let mut invalid = common::cursor_for(&SCOPE, b"legacy-page");
    invalid.envelope_version = bifrost_types::TraitEnvelopeVersion::new(u32::MAX);
    store
        .put_change_cursor(&id, fence, invalid)
        .await
        .expect("seed unreadable row");
    let mut ledger = store.get_ledger(&id).await.expect("ledger");
    ledger.owe_retirement(
        SCOPE,
        crate::PurgeLane::Backfill,
        crate::RetirementOp::new(fence, 1),
    );
    store.put_ledger(&id, fence, ledger).await.expect("seed op");
    let engine = SyncEngine::builder(Arc::clone(&store) as Arc<crate::cursor::DynCheckpointStore>)
        .build()
        .expect("engine");
    engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![Arc::new(
                common::StubAccount::new(vec![SCOPE]),
            )])),
        )
        .await
        .expect("attach");
    let row = store.get_change_cursor(&id, &SCOPE).await.expect("read");
    assert!(
        row.is_none_or(
            |cursor| cursor.envelope_version != bifrost_types::TraitEnvelopeVersion::new(u32::MAX)
        ),
        "the account clear removed the unreadable row"
    );
    engine.detach(&id).await.expect("detach");
}

/// An unreadable row condemned by an owed change-lane purge still triggers the
/// account-wide clear at attach: preflight judges the raw row before the
/// classified read settles the purge. Bites: judged only by the classified
/// read, the settle deletes the row unclassified and no clear runs.
#[tokio::test(start_paused = true)]
async fn an_unreadable_condemned_row_still_clears_the_account_at_attach() {
    use crate::cursor::CheckpointStore;
    let store = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let id = AccountId("repair".into());
    let fence = store.claim_attachment(&id).await.expect("seed ownership");
    let mut invalid = common::cursor_for(&SCOPE, b"legacy-page");
    invalid.envelope_version = bifrost_types::TraitEnvelopeVersion::new(u32::MAX);
    store
        .put_change_cursor(&id, fence, invalid)
        .await
        .expect("seed unreadable row");
    let mut ledger = store.get_ledger(&id).await.expect("ledger");
    ledger.owe_purge(&SCOPE, crate::cursor::PurgeLane::Change);
    store
        .put_ledger(&id, fence, ledger)
        .await
        .expect("seed mark");
    let engine = SyncEngine::builder(Arc::clone(&store) as Arc<crate::cursor::DynCheckpointStore>)
        .build()
        .expect("engine");
    engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![Arc::new(
                common::StubAccount::new(vec![SCOPE]),
            )])),
        )
        .await
        .expect("attach");
    let ledger = store.get_ledger(&id).await.expect("ledger");
    assert!(
        ledger
            .rebaseline_demands()
            .iter()
            .any(|demand| demand.target == crate::RebaselineTarget::Account),
        "the unreadable condemned row cleared the account"
    );
    engine.detach(&id).await.expect("detach");
}

/// A folder the first account never discovered, whose durable change-lane
/// purge mark the store refuses to settle, does not fail a reattach that
/// discovers it: the replacement cuts over with its sibling, the folder is
/// neither resumed nor walked, and the restart staged for it establishes it
/// fresh once the store lets the purge land. Bites: answering the refused
/// settle as an ordinary read failure fails the reattach.
#[tokio::test(start_paused = true)]
async fn a_refused_purge_at_a_reattach_stages_only_its_own_folder() {
    use crate::cursor::CheckpointStore;
    let folder = |name: &str| CursorScope::Folder(bifrost_types::FolderId(name.into()));
    let (blocked, sibling) = (folder("blocked"), folder("sibling"));
    let inner = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let id = AccountId("repair".into());
    let fence = inner
        .claim_attachment(&id)
        .await
        .expect("claim seed ownership");
    inner
        .put_change_cursor(&id, fence, common::cursor_for(&blocked, b"condemned"))
        .await
        .expect("seed row");
    let mut ledger = inner.get_ledger(&id).await.expect("ledger");
    ledger.owe_purge(&blocked, crate::cursor::PurgeLane::Change);
    inner
        .put_ledger(&id, fence, ledger)
        .await
        .expect("seed mark");

    let walking = |scopes: Vec<CursorScope>| {
        let mut account = common::StubAccount::new(scopes);
        account.establishment = |_| CursorEstablishment::EstablishViaInventory;
        account.inventory_hook = Some(common::establishing_inventory());
        account.resume_inventory = true;
        Arc::new(account)
    };
    let next = walking(vec![blocked.clone(), sibling.clone()]);
    let engine = SyncEngine::builder(Arc::new(RefusingDeleteStore {
        inner: Arc::clone(&inner),
        fail: Arc::clone(&fail),
    }))
    .build()
    .expect("engine");
    engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![
                walking(vec![sibling.clone()]),
                Arc::clone(&next),
            ])),
        )
        .await
        .expect("attach");
    let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
    let _consumer = engine.account_changes_stream(&id).expect("subscribe");
    step(1).await;

    engine.reattach(&id).await.expect("cutover");
    step(1).await;
    assert!(slot.cursors.snapshot(&blocked).is_none());
    assert_eq!(next.inventory_resume_calls.load(Ordering::SeqCst), 0);
    let walks = next.inventory_calls.load(Ordering::SeqCst);

    fail.store(false, Ordering::SeqCst);
    step(31).await;
    assert!(slot.cursors.snapshot(&blocked).is_some());
    assert_eq!(next.inventory_resume_calls.load(Ordering::SeqCst), 0);
    assert_eq!(next.inventory_calls.load(Ordering::SeqCst), walks + 1);
    let durable = inner.get_ledger(&id).await.expect("ledger");
    assert!(!durable.purge_owed(&blocked, crate::cursor::PurgeLane::Change));
    engine.detach(&id).await.expect("detach");
}

/// A reattach that reaches its cutover after detach sealed the slot swaps
/// nothing: the installed account stays current (detach owns its close) and
/// the reattach closes its own replacement and reports failure. The seal is
/// set here without cancelling the shutdown token, which detach does just
/// after it, so only the cutover's own check can refuse.
///
/// Ablation: dropping the sealed check swaps the replacement in and reports
/// success.
#[tokio::test(start_paused = true)]
async fn a_sealed_slot_refuses_the_cutover_and_closes_the_replacement() {
    let initial = Arc::new(account());
    let replacement = Arc::new(account());
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::clone(&initial),
        Arc::clone(&replacement),
    ])))
    .await;
    let installed = fixture.slot.current.load().generation();
    *fixture.slot.cutover_sealed.lock().expect("seal") = true;
    let outcome = fixture.engine.reattach(&fixture.id).await;
    assert!(
        matches!(outcome, Err(crate::Error::ShuttingDown)),
        "a refused cutover reported {outcome:?}"
    );
    assert_eq!(fixture.slot.current.load().generation(), installed);
    assert_eq!(replacement.closed.load(Ordering::SeqCst), 1);
    assert_eq!(initial.closed.load(Ordering::SeqCst), 0);
    fixture.engine.detach(&fixture.id).await.expect("detach");
    assert_eq!(initial.closed.load(Ordering::SeqCst), 1);
}

/// The registry refuses a replacement install once detach has cancelled the
/// slot, handing the rows back for the reattach to tear down. Since the cutover
/// seal a reattach reaches this only when detach begins between its swap and
/// its install, which no deterministic interleaving produces, so the registry
/// seal is pinned here directly.
///
/// Ablation: installing unconditionally keeps the row under the detached id.
#[tokio::test(start_paused = true)]
async fn a_detached_registry_refuses_a_replacement_install() {
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::new(
        account(),
    )])))
    .await;
    fixture.slot.shutdown.cancel();
    let row = crate::push::subscription::RegisteredSubscription {
        handle: bifrost_types::SubscriptionHandle("replacement".into()),
        scopes: vec![SCOPE],
        state: crate::push::subscription::SubscriptionState::Live,
    };
    let refused = fixture
        .slot
        .subscriptions
        .replace(vec![row], &[], &[])
        .expect_err("a detached registry refuses the install");
    assert_eq!(refused.len(), 1);
    assert!(fixture.slot.subscriptions.snapshot().is_empty());
}

/// Detach seals the cutover; the refusal above depends on it.
#[tokio::test(start_paused = true)]
async fn detach_seals_the_cutover() {
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::new(
        account(),
    )])))
    .await;
    assert!(!*fixture.slot.cutover_sealed.lock().expect("seal"));
    fixture.detach_promptly().await;
    assert!(*fixture.slot.cutover_sealed.lock().expect("seal"));
}

/// Install a replacement incarnation of the same account, as an explicit
/// reattach's cutover does, under the reopen lock the caller holds.
fn install_successor(ctx: &RecoveryContext<'_>) {
    let installed = ctx.current.load_full();
    ctx.current.store(Arc::new(crate::types::Incarnation::new(
        Arc::clone(installed.account()),
        installed.generation().successor(),
    )));
}

/// An unstamped restart waiting out a hold past its allowance gives up
/// without pausing when another replacement took the account over meanwhile:
/// the request was against the incarnation it found, and the replacement
/// owes it nothing.
///
/// Ablation: dropping the recheck from the give-up pauses the account.
#[tokio::test(start_paused = true)]
async fn a_restart_superseded_during_its_hold_gives_up_without_pausing() {
    let factory = Arc::new(CountingQueue {
        inner: common::StubFactory::queue(vec![Arc::new(account()), Arc::new(account())]),
        opens: AtomicUsize::new(0),
    });
    let fixture = Fixture::new(Arc::<CountingQueue>::clone(&factory)).await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    assert!(ctx.expected_generation.is_none());
    ctx.throttles.record(
        ThrottleKey::Account(fixture.id.clone()),
        tokio::time::Instant::now() + Duration::from_secs(600),
    );
    let restart = restart_account(&ctx);
    tokio::pin!(restart);
    tokio::select! { biased; _ = &mut restart => panic!("restart must wait out the hold"), () = turns() => {} }
    {
        let _reopen = ctx.reopen_lock.lock().await;
        install_successor(&ctx);
    }
    step(300).await;
    assert!(restart.await.is_none());
    assert_eq!(factory.opens.load(Ordering::SeqCst), 1);
    assert!(
        ctx.control.begin_activity().is_some(),
        "a superseded restart paused the account that replaced it"
    );
}

/// Install a replacement and publish its generation, as a cutover does.
fn install_and_publish_successor(ctx: &RecoveryContext<'_>) {
    install_successor(ctx);
    ctx.account_generation_tx
        .send_replace(ctx.current.load().generation());
}

/// A restart waiting out a hold declines the moment another replacement
/// publishes, instead of holding the serial listener for the rest of the hold.
///
/// Ablation: dropping the race around the pacing wait makes the restart wait
/// out the allowance.
#[tokio::test(start_paused = true)]
async fn a_restart_superseded_while_it_waits_out_a_hold_declines_at_once() {
    let factory = Arc::new(CountingQueue {
        inner: common::StubFactory::queue(vec![Arc::new(account()), Arc::new(account())]),
        opens: AtomicUsize::new(0),
    });
    let fixture = Fixture::new(Arc::<CountingQueue>::clone(&factory)).await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    ctx.throttles.record(
        ThrottleKey::Account(fixture.id.clone()),
        tokio::time::Instant::now() + Duration::from_secs(600),
    );
    let restart = restart_account(&ctx);
    tokio::pin!(restart);
    tokio::select! { biased; _ = &mut restart => panic!("restart must wait out the hold"), () = turns() => {} }
    let started = tokio::time::Instant::now();
    {
        let _reopen = ctx.reopen_lock.lock().await;
        install_and_publish_successor(&ctx);
    }
    assert!(restart.await.is_none());
    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "a stale restart paid the hold"
    );
    assert_eq!(factory.opens.load(Ordering::SeqCst), 1);
    assert!(ctx.control.begin_activity().is_some());
}

/// A restart parked on a consumer pause declines when another replacement
/// publishes during the pause, and the pause stays in force.
///
/// Ablation: dropping the race around the pause wait leaves the restart
/// parked until resume.
#[tokio::test(start_paused = true)]
async fn a_restart_superseded_while_paused_declines_and_keeps_the_pause() {
    let factory = Arc::new(CountingQueue {
        inner: common::StubFactory::queue(vec![Arc::new(account()), Arc::new(account())]),
        opens: AtomicUsize::new(0),
    });
    let fixture = Fixture::new(Arc::<CountingQueue>::clone(&factory)).await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    ctx.control
        .engine_pause(crate::PauseReason::ConsumerRequested);
    let restart = restart_account(&ctx);
    tokio::pin!(restart);
    tokio::select! { biased; _ = &mut restart => panic!("restart must wait for resume"), () = turns() => {} }
    {
        let _reopen = ctx.reopen_lock.lock().await;
        install_and_publish_successor(&ctx);
    }
    tokio::select! {
        biased;
        restarted = &mut restart => assert!(restarted.is_none()),
        () = turns() => panic!("a superseded restart stayed parked on the pause"),
    }
    assert_eq!(factory.opens.load(Ordering::SeqCst), 1);
    assert!(
        ctx.control.begin_activity().is_none(),
        "the pause was lifted"
    );
}

/// Fails every replacement open, the last one only once the test releases it.
struct LastOpenGated {
    initial: Arc<common::StubAccount>,
    opens: AtomicUsize,
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}
impl AccountFactory for LastOpenGated {
    fn open(
        &self,
        _: AccountId,
    ) -> AccountFuture<Result<bifrost_types::OpenedAccount, AccountError>> {
        let count = self.opens.fetch_add(1, Ordering::SeqCst);
        if count == 0 {
            let account = Arc::<common::StubAccount>::clone(&self.initial);
            return Box::pin(async move {
                Ok(bifrost_types::OpenedAccount {
                    account,
                    skipped_scopes: vec![],
                })
            });
        }
        let gated = (count == REOPEN_RETRY_BUDGET_FOR_TEST)
            .then(|| (Arc::clone(&self.started), Arc::clone(&self.release)));
        Box::pin(async move {
            if let Some((started, release)) = gated {
                started.notify_one();
                release.notified().await;
            }
            Err(throttle(0))
        })
    }
}
/// The account-wide reopen budget, which the gated factory's last open ends.
const REOPEN_RETRY_BUDGET_FOR_TEST: usize = 3;

/// A restart whose last budgeted open fails after another replacement has
/// queued for the reopen lock gives up without pausing, and without telling
/// the consumer the account's restart budget ran out: the lock is fair, so
/// the replacement installs before the give-up's recheck.
///
/// Ablation: dropping the recheck from the give-up publishes `Terminated` and
/// pauses the account.
#[tokio::test(start_paused = true)]
async fn a_restart_superseded_before_its_budget_runs_out_gives_up_without_pausing() {
    let factory = Arc::new(LastOpenGated {
        initial: Arc::new(account()),
        opens: AtomicUsize::new(0),
        started: Arc::new(tokio::sync::Notify::new()),
        release: Arc::new(tokio::sync::Notify::new()),
    });
    let fixture =
        Fixture::new(Arc::<LastOpenGated>::clone(&factory) as Arc<dyn AccountFactory>).await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let mut changes = ctx.delivery.observe();
    let restart = restart_account(&ctx);
    tokio::pin!(restart);
    tokio::select! {
        biased;
        _ = &mut restart => panic!("restart ended before its last open"),
        () = factory.started.notified() => {}
    }
    // The last open is in flight under the restart's reopen guard; queue
    // behind it, as another replacement would.
    let replacing = ctx.reopen_lock.lock();
    tokio::pin!(replacing);
    tokio::select! { biased; _ = &mut replacing => panic!("the restart holds the lock"), () = turns() => {} }
    factory.release.notify_one();
    let reopen = tokio::select! {
        biased;
        _ = &mut restart => panic!("the give-up must queue behind the replacement"),
        guard = &mut replacing => guard,
    };
    install_successor(&ctx);
    drop(reopen);
    assert!(restart.await.is_none());
    assert_eq!(
        factory.opens.load(Ordering::SeqCst),
        REOPEN_RETRY_BUDGET_FOR_TEST + 1
    );
    assert!(
        changes.try_recv().is_err(),
        "a superseded restart announced an exhausted budget"
    );
    assert!(
        ctx.control.begin_activity().is_some(),
        "a superseded restart paused the account that replaced it"
    );
}

/// A restart whose account was already replaced when it started declines at
/// once, rather than waiting out an account hold before its first locked
/// check notices.
///
/// Ablation: removing the generation check ahead of the pacing wait makes the
/// restart wait the full hold.
#[tokio::test(start_paused = true)]
async fn a_restart_superseded_before_it_starts_pays_no_hold() {
    let factory = Arc::new(CountingQueue {
        inner: common::StubFactory::queue(vec![Arc::new(account()), Arc::new(account())]),
        opens: AtomicUsize::new(0),
    });
    let fixture = Fixture::new(Arc::<CountingQueue>::clone(&factory)).await;
    let writer = fixture.writer();
    let mut ctx = fixture.ctx(&writer);
    ctx.expected_generation = Some(ctx.current.load().generation());
    {
        let _reopen = ctx.reopen_lock.lock().await;
        install_successor(&ctx);
    }
    ctx.throttles.record(
        ThrottleKey::Account(fixture.id.clone()),
        tokio::time::Instant::now() + Duration::from_secs(600),
    );
    let started = tokio::time::Instant::now();
    assert!(restart_account(&ctx).await.is_none());
    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "a stale restart paid the hold"
    );
    assert_eq!(factory.opens.load(Ordering::SeqCst), 1);
    assert!(ctx.control.begin_activity().is_some());
}

/// The old-handle teardown shares one close budget. A delete that never
/// answers marks its row failed, the row the budget left untried is marked
/// deferred, both keep the consumer's desire, and the pass aborts with
/// `PushTeardownUnconfirmed` instead of holding the reopen lock. The retry
/// gives the deferred row the first attempt on the old account.
///
/// Ablation: without the bound the first pass never returns; without the
/// deferred-first order the retry calls `stalled` first.
#[tokio::test(start_paused = true)]
async fn a_stalled_old_handle_delete_bounds_the_pass_and_keeps_desire() {
    let initial = Arc::new(account());
    *initial.push_unsubscribe_park.lock().expect("park lock") =
        Some(Arc::new(tokio::sync::Notify::new()));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::<common::StubAccount>::clone(&initial),
        Arc::new(account()),
        Arc::new(account()),
    ])))
    .await;
    fixture
        .slot
        .subscriptions
        .replace(
            vec![
                subscription("stalled", false),
                subscription("waiting", false),
            ],
            &[],
            &[],
        )
        .expect("install subscriptions");
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let state_of = |name: &str| {
        ctx.subscriptions
            .snapshot()
            .into_iter()
            .find(|record| record.handle.0 == name)
            .map(|record| record.state)
    };

    let (reopen, activity, next) = open_replacement(&ctx)
        .await
        .unwrap_or_else(|_| panic!("open"));
    let started = tokio::time::Instant::now();
    let mut pacing = RepairPacing::default();
    let result = reattach_account_paced(
        &ctx,
        reopen,
        activity,
        next,
        &mut pacing,
        RecreateFault::Abort,
    )
    .await;
    assert!(
        matches!(result, Err(Error::PushTeardownUnconfirmed { known: 2, .. })),
        "{result:?}"
    );
    assert!(started.elapsed() >= ctx.close_wait);
    assert_eq!(
        state_of("stalled"),
        Some(crate::push::subscription::SubscriptionState::LiveTeardownFailed)
    );
    assert_eq!(
        state_of("waiting"),
        Some(crate::push::subscription::SubscriptionState::LiveTeardownDeferred)
    );
    assert!(
        ctx.subscriptions
            .snapshot()
            .iter()
            .all(RegisteredSubscription::desired)
    );

    let (reopen, activity, next) = open_replacement(&ctx)
        .await
        .unwrap_or_else(|_| panic!("open"));
    let result = reattach_account_paced(
        &ctx,
        reopen,
        activity,
        next,
        &mut pacing,
        RecreateFault::Abort,
    )
    .await;
    assert!(result.is_ok(), "{result:?}");
    let order: Vec<String> = initial
        .push_log
        .unsubscribed()
        .into_iter()
        .map(|(_, handle)| handle.0)
        .collect();
    assert_eq!(order, ["stalled", "waiting", "stalled"]);
}

/// The cutover reports the watched scope's incarnation when it established the
/// scope's cursor or carried a live one through the swap, and nothing for a
/// scope it left without a cursor, so the strategy-downgrade tail can tell its
/// own restart's establishment from a later one.
///
/// Ablation: reporting `None` for every disposition fails the first two.
#[tokio::test(start_paused = true)]
async fn the_cutover_reports_only_a_cursor_it_established_or_carried() {
    let kept = CursorScope::Folder(bifrost_types::FolderId("kept".into()));
    let fresh = CursorScope::Folder(bifrost_types::FolderId("fresh".into()));
    let ghost = CursorScope::Folder(bifrost_types::FolderId("ghost".into()));
    let replacement = || Arc::new(common::StubAccount::new(vec![kept.clone(), fresh.clone()]));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(common::StubAccount::new(vec![kept.clone()])),
        replacement(),
        replacement(),
        replacement(),
    ])))
    .await;
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let incarnation = |scope: &CursorScope| {
        crate::engine::supervisor::current_scope_incarnation(&ctx.cursors, scope)
    };
    let before = incarnation(&kept).expect("kept registered at attach");
    assert!(incarnation(&fresh).is_none());

    for (watch, expected) in [(&fresh, None), (&kept, Some(before)), (&ghost, None)] {
        let (reopen, activity, next) = open_replacement(&ctx)
            .await
            .unwrap_or_else(|_| panic!("open"));
        let reported = reattach_watching(
            &ctx,
            reopen,
            activity,
            next,
            &mut RepairPacing::default(),
            RecreateFault::Abort,
            Some(watch),
        )
        .await
        .expect("cutover");
        if watch == &fresh {
            let established = incarnation(&fresh).expect("fresh established by the cutover");
            assert_eq!(reported, Some(established));
        } else {
            assert_eq!(reported, expected, "{watch:?}");
        }
    }
    fixture.engine.detach(&fixture.id).await.expect("detach");
}

/// A push-capable account labelled `label` that discovers [`SCOPE`] and uses
/// the stub's own `push_subscribe`, so a test can park it.
fn push_capable(label: &str) -> common::StubAccount {
    let mut account = account();
    account.scopes = vec![SCOPE];
    account.caps.push = bifrost_types::PushCapability::InProcess;
    account.push_lane_specs = common::StubAccount::registration_lanes();
    account.push_label = label.into();
    account
}

/// Yield until `done` holds, bounded by iterations so a state that never
/// arrives fails the test instead of hanging it.
async fn settle(mut done: impl FnMut() -> bool) {
    for _ in 0..10_000 {
        if done() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("condition never held");
}

fn unsubscribed(account: &common::StubAccount) -> Vec<String> {
    account
        .push_log
        .unsubscribed()
        .into_iter()
        .map(|(_, handle)| handle.0)
        .collect()
}

/// The RECREATE ask is bounded for the reopen and never cancelled. A
/// replacement whose ask does not answer aborts the attempt after one close
/// budget, with the old account and its subscription untouched, and the
/// reopen lock free. The ask keeps running, counted in the push debt; the
/// replacement is kept open until it answers, its subscription is deleted
/// there, and only then is the replacement closed.
///
/// Ablation: awaiting the ask inline never returns; dropping it on the bound
/// leaves the late subscription undeleted; closing the replacement at the
/// abort closes it while the ask is unanswered.
#[tokio::test(start_paused = true)]
async fn an_unanswered_recreate_ask_bounds_the_reopen_and_is_settled_before_the_close() {
    let gate = Arc::new(tokio::sync::Notify::new());
    let replacement = Arc::new(push_capable("replacement"));
    *replacement.push_subscribe_park.lock().expect("park lock") = Some((0, Arc::clone(&gate)));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(push_capable("old")),
        Arc::<common::StubAccount>::clone(&replacement),
    ])))
    .await;
    assert!(fixture.slot.subscriptions.record(
        &[SCOPE],
        Some(bifrost_types::SubscriptionHandle("old".into())),
        vec![SCOPE]
    ));
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);

    let (reopen, activity, next) = open_replacement(&ctx)
        .await
        .unwrap_or_else(|_| panic!("open"));
    let started = tokio::time::Instant::now();
    let mut pacing = RepairPacing::default();
    let result = reattach_account_paced(
        &ctx,
        reopen,
        activity,
        next,
        &mut pacing,
        RecreateFault::Abort,
    )
    .await;
    assert!(
        matches!(
            result,
            Err(Error::PushSubscribeStalled {
                stall: crate::PushAskStall::TimedOut,
                ..
            })
        ),
        "{result:?}"
    );
    assert_eq!(
        started.elapsed(),
        ctx.close_wait,
        "bounded by the close budget"
    );
    assert!(
        ctx.reopen_lock.try_lock().is_ok(),
        "the reopen lock is free"
    );
    let rows = ctx.subscriptions.snapshot();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].state,
        crate::push::subscription::SubscriptionState::Live,
        "the old account's subscription was never touched"
    );
    assert_eq!(ctx.subscriptions.debt().asks, 1, "the ask is still counted");
    turns().await;
    assert_eq!(
        replacement.closed.load(Ordering::SeqCst),
        0,
        "the replacement stays open while its ask is unanswered"
    );

    gate.notify_one();
    settle(|| replacement.closed.load(Ordering::SeqCst) == 1).await;
    assert_eq!(unsubscribed(&replacement), ["replacement"]);
    assert_eq!(
        ctx.subscriptions.debt(),
        crate::push::subscription::PushDebt::default()
    );
    assert!(ctx.subscriptions.try_reserve_ask(), "the ask slot is free");
    ctx.subscriptions.release_ask();
}

/// One unresolved ask per account. A restart whose first replacement's
/// RECREATE ask never answers does not start another on the next attempt:
/// the second finds the slot held, sends nothing, and degrades at once rather
/// than spending the budget, committing with push polled, owed to the next
/// reopen, and a `PushDegraded` warning that carries no provider error. The
/// third replacement is never opened. The first replacement is closed only
/// once its ask has answered and been deleted.
///
/// Ablation: without the slot every attempt asks (and abandons) its own
/// replacement; aborting on the held slot spends the second attempt and the
/// third commits instead.
#[tokio::test(start_paused = true)]
async fn a_stalled_recreate_ask_holds_the_slot_and_the_next_attempt_degrades() {
    let gate = Arc::new(tokio::sync::Notify::new());
    let first = Arc::new(push_capable("first"));
    *first.push_subscribe_park.lock().expect("park lock") = Some((0, Arc::clone(&gate)));
    let second = Arc::new(push_capable("second"));
    let last = Arc::new(push_capable("last"));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(push_capable("old")),
        Arc::<common::StubAccount>::clone(&first),
        Arc::<common::StubAccount>::clone(&second),
        Arc::<common::StubAccount>::clone(&last),
    ])))
    .await;
    assert!(fixture.slot.subscriptions.record(
        &[SCOPE],
        Some(bifrost_types::SubscriptionHandle("old".into())),
        vec![SCOPE]
    ));
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let mut changes = ctx.delivery.observe();

    assert!(
        restart_account(&ctx).await.is_some(),
        "the held slot degrades instead of pausing the account"
    );
    assert_eq!(first.push_log.subscribed().len(), 1);
    assert!(second.push_log.subscribed().is_empty(), "never sent");
    assert_eq!(
        last.inventory_calls.load(Ordering::SeqCst),
        0,
        "the second attempt committed, so no third replacement was used"
    );
    assert_eq!(second.closed.load(Ordering::SeqCst), 0, "installed");
    assert_eq!(fixture.slot.subscriptions.owed(), vec![SCOPE]);
    let mut degraded = 0;
    while let Ok(event) = changes.try_recv() {
        match event.event.as_ref() {
            SyncEvent::Terminated(error) => panic!("no termination expected: {error}"),
            SyncEvent::Warning(warning)
                if warning.kind
                    == bifrost_types::WarningKind::Engine(
                        bifrost_types::EngineNotice::PushDegraded { lane: None },
                    ) =>
            {
                assert!(warning.error.is_none(), "no provider error to carry");
                degraded += 1;
            }
            _ => {}
        }
    }
    assert_eq!(degraded, 1);
    assert_eq!(first.closed.load(Ordering::SeqCst), 0);

    gate.notify_one();
    settle(|| first.closed.load(Ordering::SeqCst) == 1).await;
    assert_eq!(unsubscribed(&first), ["first"]);
    assert_eq!(
        fixture.slot.subscriptions.debt(),
        crate::push::subscription::PushDebt::default()
    );
}

/// The one-attempt public reattach does not throw away a healthy replacement
/// because an earlier ask holds the account's ask slot: the RECREATE ask is
/// never sent, the replacement is installed with the old coverage polled and
/// owed to the next reopen, and one `PushDegraded`
/// warning carries no provider error.
///
/// Ablation: aborting on the held slot returns `PushSubscribeStalled` with
/// the old account still installed.
#[tokio::test(start_paused = true)]
async fn a_public_reattach_behind_a_held_ask_slot_commits_degraded() {
    let replacement = Arc::new(push_capable("replacement"));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(push_capable("old")),
        Arc::<common::StubAccount>::clone(&replacement),
    ])))
    .await;
    assert!(fixture.slot.subscriptions.record(
        &[SCOPE],
        Some(bifrost_types::SubscriptionHandle("old".into())),
        vec![SCOPE]
    ));
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let mut changes = ctx.delivery.observe();
    assert!(
        ctx.subscriptions.try_reserve_ask(),
        "an earlier ask holds the slot"
    );
    let installed = fixture.slot.current.load().generation();

    fixture.engine.reattach(&fixture.id).await.expect("cutover");
    assert_ne!(fixture.slot.current.load().generation(), installed);
    assert!(replacement.push_log.subscribed().is_empty(), "never sent");
    assert_eq!(replacement.closed.load(Ordering::SeqCst), 0, "installed");
    assert_eq!(fixture.slot.subscriptions.owed(), vec![SCOPE]);
    let mut degraded = 0;
    while let Ok(event) = changes.try_recv() {
        if let SyncEvent::Warning(warning) = event.event.as_ref()
            && warning.kind
                == bifrost_types::WarningKind::Engine(bifrost_types::EngineNotice::PushDegraded {
                    lane: None,
                })
        {
            assert!(warning.error.is_none(), "no provider error to carry");
            degraded += 1;
        }
    }
    assert_eq!(degraded, 1);
    ctx.subscriptions.release_ask();
}

/// A reopen does not send its RECREATE ask into a budget hold on a key the
/// replacement declares for the registration, recorded by someone else (here
/// directly in the bucket, as a sibling account sharing the budget would).
/// The replacement is installed with the old coverage polled and owed, one
/// `PushDegraded` warning carries no provider error, and no ask debt is left.
/// The old account declares nothing, so only the replacement's declaration,
/// read at the ask, can see the hold.
///
/// Ablation: admitting the reopen's ask without the hold check sends the ask,
/// and the replacement's stub accepts it.
#[tokio::test(start_paused = true)]
async fn a_reopen_does_not_send_its_recreate_ask_into_a_registration_budget_hold() {
    let budget = ThrottleKey::Budget(ThrottleBudget::new("registration"));
    let mut replacement = push_capable("replacement");
    replacement.push_keys = vec![budget.clone()];
    let replacement = Arc::new(replacement);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(push_capable("old")),
        Arc::<common::StubAccount>::clone(&replacement),
    ])))
    .await;
    assert!(fixture.slot.subscriptions.record(
        &[SCOPE],
        Some(bifrost_types::SubscriptionHandle("old".into())),
        vec![SCOPE]
    ));
    fixture.slot.throttles.record(
        budget,
        tokio::time::Instant::now() + Duration::from_secs(60),
    );
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let mut changes = ctx.delivery.observe();
    let installed = fixture.slot.current.load().generation();

    fixture.engine.reattach(&fixture.id).await.expect("cutover");
    assert_ne!(fixture.slot.current.load().generation(), installed);
    assert!(replacement.push_log.subscribed().is_empty(), "never sent");
    assert_eq!(replacement.closed.load(Ordering::SeqCst), 0, "installed");
    assert_eq!(fixture.slot.subscriptions.owed(), vec![SCOPE]);
    let mut degraded = 0;
    while let Ok(event) = changes.try_recv() {
        if let SyncEvent::Warning(warning) = event.event.as_ref()
            && warning.kind
                == bifrost_types::WarningKind::Engine(bifrost_types::EngineNotice::PushDegraded {
                    lane: None,
                })
        {
            assert!(warning.error.is_none(), "no provider error to carry");
            degraded += 1;
        }
    }
    assert_eq!(degraded, 1);
    assert_eq!(
        fixture.slot.subscriptions.debt(),
        crate::push::subscription::PushDebt::default()
    );

    // Once the hold ends the owed coverage is asked again, with no reopen.
    // Ablation: not arming `readmit` at the commit leaves it owed and unsent.
    tokio::time::sleep(Duration::from_secs(59)).await;
    assert!(
        replacement.push_log.subscribed().is_empty(),
        "not before the hold"
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    settle(|| fixture.slot.subscriptions.owed().is_empty()).await;
    assert_eq!(replacement.push_log.subscribed().len(), 1);
    assert!(
        fixture
            .slot
            .subscriptions
            .snapshot()
            .iter()
            .any(|row| row.scopes == vec![SCOPE]),
        "the re-admitted handle is registered"
    );
}

/// A RECREATE ask refused with a server wait longer than the whole repair
/// allowance degrades even on a public reattach's only attempt, instead of
/// failing the reopen into repair pacing, and the coverage is asked again
/// when the wait ends.
///
/// Ablations: dropping the hold arm in `reattach_phased` fails the reattach
/// with the provider's error; not arming `readmit` leaves the scope owed.
#[tokio::test(start_paused = true)]
async fn a_recreate_refused_with_a_long_hold_commits_degraded_and_is_re_asked_after_it() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let mut replacement = push_capable("replacement");
    replacement.lanes.push.push_subscribe = Some(Arc::new(
        move |scopes: &[CursorScope]| -> AccountFuture<_> {
            let call = counted.fetch_add(1, Ordering::SeqCst);
            let scopes = scopes.to_vec();
            Box::pin(async move {
                if call == 0 {
                    Err(throttle(600))
                } else {
                    Ok(bifrost_types::PushSubscription::all_succeeded(
                        bifrost_types::SubscriptionHandle("readmitted".into()),
                        &scopes,
                    )
                    .expect("covers every scope"))
                }
            })
        },
    ));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(push_capable("old")),
        Arc::new(replacement),
    ])))
    .await;
    assert!(fixture.slot.subscriptions.record(
        &[SCOPE],
        Some(bifrost_types::SubscriptionHandle("old".into())),
        vec![SCOPE]
    ));

    fixture
        .engine
        .reattach(&fixture.id)
        .await
        .expect("a push-only hold does not fail the reopen");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.slot.subscriptions.owed(), vec![SCOPE]);

    tokio::time::sleep(Duration::from_secs(590)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1, "not before the hold ends");
    tokio::time::sleep(Duration::from_secs(20)).await;
    settle(|| fixture.slot.subscriptions.owed().is_empty()).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(
        fixture
            .slot
            .subscriptions
            .snapshot()
            .iter()
            .any(|row| row.handle.0 == "readmitted")
    );
}

async fn late_reopen_hold(previously_covered: bool) {
    let gate = Arc::new(tokio::sync::Notify::new());
    let released = Arc::clone(&gate);
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let mut replacement = push_capable("replacement");
    replacement.lanes.push.push_subscribe = Some(Arc::new(
        move |scopes: &[CursorScope]| -> AccountFuture<_> {
            let call = counted.fetch_add(1, Ordering::SeqCst);
            let scopes = scopes.to_vec();
            let released = Arc::clone(&released);
            Box::pin(async move {
                if call == 0 {
                    released.notified().await;
                    Err(teardown_throttle(120, None))
                } else {
                    Ok(bifrost_types::PushSubscription::all_succeeded(
                        bifrost_types::SubscriptionHandle("readmitted".into()),
                        &scopes,
                    )
                    .expect("covers every scope"))
                }
            })
        },
    ));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(push_capable("old")),
        Arc::new(replacement),
    ])))
    .await;
    let handle = previously_covered.then(|| bifrost_types::SubscriptionHandle("old".into()));
    let covered = if previously_covered {
        vec![SCOPE]
    } else {
        vec![]
    };
    assert!(fixture.slot.subscriptions.record(&[SCOPE], handle, covered));
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let (reopen, activity, next) = open_replacement(&ctx)
        .await
        .unwrap_or_else(|_| panic!("open"));
    reattach_account_paced(
        &ctx,
        reopen,
        activity,
        next,
        &mut RepairPacing::default(),
        RecreateFault::Degrade,
    )
    .await
    .expect("cutover with the unanswered ask");
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    gate.notify_one();
    turns().await;
    for _ in 0..3 {
        step(30).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1, "before the late hold ends");
    }
    step(31).await;
    settle(|| {
        fixture
            .slot
            .subscriptions
            .snapshot()
            .iter()
            .any(|row| row.handle.0 == "readmitted")
    })
    .await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(fixture.slot.subscriptions.owed().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_late_reopen_hold_paces_owed_coverage() {
    late_reopen_hold(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_late_reopen_hold_paces_retry_intent() {
    late_reopen_hold(false).await;
}

/// Serves `initial`, then fails `failures` opens with a retryable error, then
/// serves `replacement`.
struct FailingOpens {
    initial: Arc<common::StubAccount>,
    replacement: Arc<common::StubAccount>,
    failures: usize,
    opens: AtomicUsize,
}
impl AccountFactory for FailingOpens {
    fn open(
        &self,
        _: AccountId,
    ) -> AccountFuture<Result<bifrost_types::OpenedAccount, AccountError>> {
        let count = self.opens.fetch_add(1, Ordering::SeqCst);
        let account = if count == 0 {
            Ok(&self.initial)
        } else if count <= self.failures {
            Err(throttle(0))
        } else {
            Ok(&self.replacement)
        };
        let result = account.map(|account| bifrost_types::OpenedAccount {
            account: Arc::<common::StubAccount>::clone(account),
            skipped_scopes: vec![],
        });
        Box::pin(async move { result })
    }
}

/// A restart whose last attempt is aborted by the old account's push teardown
/// exhausts naming that teardown, not an establishment: operation
/// `PushUnsubscribe` and `PushTeardownRetryBudgetExhausted`, for a provider
/// refusal that is itself retryable.
///
/// Ablation: dropping the phase from the refusal abort reports
/// `EstablishCursor` with `EstablishRetryBudgetExhausted`.
#[tokio::test(start_paused = true)]
async fn a_restart_exhausted_on_an_old_push_teardown_refusal_names_the_teardown() {
    let mut initial = push_capable("old");
    initial.unsubscribe_error_hook = Some(Arc::new(|_| Some(common::push_teardown_refused())));
    let factory = Arc::new(FailingOpens {
        initial: Arc::new(initial),
        replacement: Arc::new(push_capable("replacement")),
        failures: REOPEN_RETRY_BUDGET_FOR_TEST - 1,
        opens: AtomicUsize::new(0),
    });
    let fixture =
        Fixture::new(Arc::<FailingOpens>::clone(&factory) as Arc<dyn AccountFactory>).await;
    assert!(fixture.slot.subscriptions.record(
        &[SCOPE],
        Some(bifrost_types::SubscriptionHandle("old".into())),
        vec![SCOPE]
    ));
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);
    let mut changes = ctx.delivery.observe();

    assert!(restart_account(&ctx).await.is_none());
    let mut terminated = None;
    while let Ok(event) = changes.try_recv() {
        if let SyncEvent::Terminated(error) = event.event.as_ref() {
            terminated = Some(error.clone());
        }
    }
    let error = terminated.expect("exhaustion publishes a termination");
    assert_eq!(
        error.operation(),
        Some(bifrost_types::AccountOperation::PushUnsubscribe)
    );
    assert!(
        format!("{:?}", error.recovery()).contains("PushTeardownRetryBudgetExhausted"),
        "{:?}",
        error.recovery()
    );
}

/// `subscribe_push` waits for its provider call only within the close budget
/// and never cancels it. The caller is told push was not enabled, nothing is
/// recorded as intent, and the reopen lock is free; a second request is not
/// sent while the first is unresolved, and an unsubscribe cannot certify a
/// teardown while it is. Once the provider answers, the late subscription is
/// deleted, and everything settles.
///
/// Ablation: without the bound the first call never returns; without the slot
/// the second call reaches the provider; without the debt read the unsubscribe
/// answers `Ok`.
#[tokio::test(start_paused = true)]
async fn an_unanswered_subscribe_is_bounded_never_recorded_and_deleted_late() {
    let gate = Arc::new(tokio::sync::Notify::new());
    let trace = bifrost_types::TraceContext::new([7; 16], [5; 8], 1, Some("vendor=ask".into()))
        .expect("valid trace context");
    let seen = Arc::new(std::sync::Mutex::new(None));
    let mut initial = push_capable("old");
    initial.unsubscribe_error_hook = Some(Arc::new({
        let seen = Arc::clone(&seen);
        move |_| {
            *seen.lock().expect("trace lock") = bifrost_types::TraceContext::current();
            None
        }
    }));
    let initial = Arc::new(initial);
    *initial.push_subscribe_park.lock().expect("park lock") = Some((0, Arc::clone(&gate)));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::<
        common::StubAccount,
    >::clone(
        &initial
    )])))
    .await;

    let started = tokio::time::Instant::now();
    let first = trace
        .clone()
        .scope(fixture.engine.subscribe_push(&fixture.id, &[SCOPE]))
        .await;
    assert!(
        matches!(
            first,
            Err(Error::PushSubscribeStalled {
                stall: crate::PushAskStall::TimedOut,
                ..
            })
        ),
        "{first:?}"
    );
    assert_eq!(started.elapsed(), fixture.slot.close_wait);
    assert!(fixture.slot.reopen_lock.try_lock().is_ok());
    assert!(fixture.slot.subscriptions.intent().is_empty());

    let second = fixture.engine.subscribe_push(&fixture.id, &[SCOPE]).await;
    assert!(
        matches!(
            second,
            Err(Error::PushSubscribeStalled {
                stall: crate::PushAskStall::Backpressure,
                ..
            })
        ),
        "{second:?}"
    );
    assert_eq!(initial.push_log.subscribed().len(), 1, "never sent");
    let unsubscribe = fixture.engine.unsubscribe_push(&fixture.id).await;
    assert!(
        matches!(
            unsubscribe,
            Err(Error::PushTeardownUnconfirmed { known: 0, .. })
        ),
        "{unsubscribe:?}"
    );

    gate.notify_one();
    settle(|| unsubscribed(&initial) == ["old"]).await;
    settle(|| fixture.slot.subscriptions.debt() == crate::push::subscription::PushDebt::default())
        .await;
    assert_eq!(*seen.lock().expect("trace lock"), Some(trace));
    assert!(
        fixture.slot.subscriptions.is_empty(),
        "a late answer is never registered"
    );
    fixture
        .engine
        .unsubscribe_push(&fixture.id)
        .await
        .expect("nothing left to account for");
}

/// A provider subscribe that panics may have created a subscription nobody
/// can name. The caller is told so, the ask slot is free again, and from then
/// on neither an unsubscribe nor a teardown departure certifies the account's
/// push as torn down.
///
/// Ablation: leaving `lost` out of the unsubscribe's debt read answers `Ok`.
#[tokio::test(start_paused = true)]
async fn a_panicked_subscribe_leaves_every_later_teardown_unconfirmed() {
    let mut initial = push_capable("old");
    initial.lanes.push.push_subscribe = Some(Arc::new(|_| -> AccountFuture<_> {
        Box::pin(async { panic!("provider subscribe panicked") })
    }));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::new(
        initial,
    )])))
    .await;

    let first = fixture.engine.subscribe_push(&fixture.id, &[SCOPE]).await;
    assert!(
        matches!(
            first,
            Err(Error::PushSubscribeStalled {
                stall: crate::PushAskStall::Panicked,
                ..
            })
        ),
        "{first:?}"
    );
    assert_eq!(fixture.slot.subscriptions.debt().lost, 1);
    assert!(
        fixture.slot.subscriptions.try_reserve_ask(),
        "slot released"
    );
    fixture.slot.subscriptions.release_ask();
    let unsubscribe = fixture.engine.unsubscribe_push(&fixture.id).await;
    assert!(
        matches!(
            unsubscribe,
            Err(Error::PushTeardownUnconfirmed { known: 0, .. })
        ),
        "{unsubscribe:?}"
    );
    let departed = fixture.engine.detach_with_teardown(&fixture.id).await;
    assert!(
        matches!(
            departed,
            Err(Error::PushTeardownUnconfirmed { known: 0, .. })
        ),
        "{departed:?}"
    );
}

/// An aborted replacement kept open for an unanswered ask does not leave a
/// known subscription undeleted on a transient refusal: its RECREATE handle,
/// refused once, is retried on the replacement while the RETRY ask is still
/// unanswered, not only once that ask settles.
///
/// Ablation: retrying only after the asks settled leaves the handle pending
/// until the RETRY ask is released.
#[tokio::test(start_paused = true)]
async fn a_refused_known_handle_is_retried_while_an_abandoned_ask_is_unanswered() {
    let retry_ask = Arc::new(tokio::sync::Notify::new());
    let mut old = push_capable("old");
    old.scopes = vec![SCOPE, NEVER_COVERED];
    old.unsubscribe_error_hook = Some(Arc::new(|_| Some(common::push_teardown_refused())));
    let mut replacement = push_capable("replacement");
    replacement.scopes = vec![SCOPE, NEVER_COVERED];
    let refusals = Arc::new(AtomicUsize::new(0));
    let refused = Arc::clone(&refusals);
    replacement.unsubscribe_error_hook = Some(Arc::new(move |_| {
        (refused.fetch_add(1, Ordering::SeqCst) == 0).then(common::push_teardown_refused)
    }));
    *replacement.push_subscribe_park.lock().expect("park lock") = Some((1, Arc::clone(&retry_ask)));
    let replacement = Arc::new(replacement);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(old),
        Arc::<common::StubAccount>::clone(&replacement),
    ])))
    .await;
    // `SCOPE` held push (the RECREATE ask), `NEVER_COVERED` never did (RETRY).
    assert!(fixture.slot.subscriptions.record(
        &[SCOPE, NEVER_COVERED],
        Some(bifrost_types::SubscriptionHandle("old".into())),
        vec![SCOPE]
    ));
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);

    let (reopen, activity, next) = open_replacement(&ctx)
        .await
        .unwrap_or_else(|_| panic!("open"));
    let mut pacing = RepairPacing::default();
    let result = reattach_account_paced(
        &ctx,
        reopen,
        activity,
        next,
        &mut pacing,
        RecreateFault::Abort,
    )
    .await;
    assert!(
        matches!(result, Err(Error::Account(_))),
        "the old handle's refusal aborts: {result:?}"
    );
    // The retry waits a close budget of virtual time, which only passes while
    // this task sleeps.
    for _ in 0..100 {
        if refusals.load(Ordering::SeqCst) == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert_eq!(unsubscribed(&replacement), ["replacement", "replacement"]);
    assert_eq!(
        ctx.subscriptions.debt().pending,
        0,
        "the known handle settled"
    );
    assert_eq!(
        replacement.closed.load(Ordering::SeqCst),
        0,
        "RETRY still unanswered"
    );

    retry_ask.notify_one();
    settle(|| replacement.closed.load(Ordering::SeqCst) == 1).await;
    assert_eq!(
        unsubscribed(&replacement),
        ["replacement", "replacement", "replacement-2"]
    );
}

/// A late handle's delete already in flight when the paced issuer retry comes
/// due runs to its outcome before the retry is admitted, so its bounded wait is
/// not spent while it sits unpolled behind the retry's own slow delete. The
/// late delete needs two polls apart in time (as a real provider call does),
/// and fits its budget only if it is driven.
///
/// Ablation: awaiting the retry inside the timer arm while the late delete is
/// pending times it out, and the final issuer pass deletes it a second time.
#[tokio::test(start_paused = true)]
async fn a_late_delete_in_flight_is_not_starved_by_the_paced_retry() {
    let retry_ask = Arc::new(tokio::sync::Notify::new());
    let wait = Arc::new(std::sync::OnceLock::<Duration>::new());
    let known_calls = Arc::new(AtomicUsize::new(0));
    let late_calls = Arc::new(AtomicUsize::new(0));
    let mut old = push_capable("old");
    old.scopes = vec![SCOPE, NEVER_COVERED];
    old.unsubscribe_error_hook = Some(Arc::new(|_| Some(common::push_teardown_refused())));
    let mut replacement = push_capable("replacement");
    replacement.scopes = vec![SCOPE, NEVER_COVERED];
    let (budget, known, late) = (
        Arc::clone(&wait),
        Arc::clone(&known_calls),
        Arc::clone(&late_calls),
    );
    replacement.lanes.push.push_unsubscribe = Some(Arc::new(
        move |handle: bifrost_types::SubscriptionHandle| -> AccountFuture<_> {
            let w = *budget.get().expect("budget set before any delete");
            if handle.0 == "replacement" {
                // The known handle: refused at once the first time, then
                // refused after most of a budget on every retry.
                let call = known.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move {
                    if call > 0 {
                        tokio::time::sleep(w.mul_f64(0.9)).await;
                    }
                    Err(common::push_teardown_refused())
                })
            } else {
                late.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move {
                    tokio::time::sleep(w.mul_f64(0.55)).await;
                    tokio::time::sleep(w.mul_f64(0.3)).await;
                    Ok(())
                })
            }
        },
    ));
    *replacement.push_subscribe_park.lock().expect("park lock") = Some((1, Arc::clone(&retry_ask)));
    let replacement = Arc::new(replacement);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(old),
        Arc::<common::StubAccount>::clone(&replacement),
    ])))
    .await;
    let w = fixture.slot.close_wait;
    wait.set(w).expect("budget set once");
    assert!(fixture.slot.subscriptions.record(
        &[SCOPE, NEVER_COVERED],
        Some(bifrost_types::SubscriptionHandle("old".into())),
        vec![SCOPE]
    ));
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);

    let (reopen, activity, next) = open_replacement(&ctx)
        .await
        .unwrap_or_else(|_| panic!("open"));
    let mut pacing = RepairPacing::default();
    let result = reattach_account_paced(
        &ctx,
        reopen,
        activity,
        next,
        &mut pacing,
        RecreateFault::Abort,
    )
    .await;
    assert!(matches!(result, Err(Error::Account(_))), "{result:?}");
    // The retirement's first delete of the known handle was refused at once,
    // starting the pacing. Half a budget later the ask answers, so its late
    // delete is still in flight when the retry comes due.
    assert_eq!(known_calls.load(Ordering::SeqCst), 1);
    tokio::time::sleep(w / 2).await;
    retry_ask.notify_one();
    // Virtual time passes only while this task sleeps.
    for _ in 0..1000 {
        if replacement.closed.load(Ordering::SeqCst) == 1 {
            break;
        }
        tokio::time::sleep(w / 20).await;
    }
    assert_eq!(replacement.closed.load(Ordering::SeqCst), 1, "closed");
    assert_eq!(
        late_calls.load(Ordering::SeqCst),
        1,
        "the late delete confirmed on its one attempt"
    );
    assert!(
        known_calls.load(Ordering::SeqCst) >= 2,
        "the known handle was retried"
    );
}

/// A subscribe refusal that arrives after the caller stopped waiting still
/// records the provider's hold, so the next ask is paced by it.
///
/// Ablation: dropping the ask task's own `observe` leaves no hold.
#[tokio::test(start_paused = true)]
async fn a_late_subscribe_refusal_still_records_its_hold() {
    let gate = Arc::new(tokio::sync::Notify::new());
    let released = Arc::clone(&gate);
    let mut initial = push_capable("old");
    initial.lanes.push.push_subscribe = Some(Arc::new(move |_| -> AccountFuture<_> {
        let released = Arc::clone(&released);
        Box::pin(async move {
            released.notified().await;
            Err(throttle(60))
        })
    }));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![Arc::new(
        initial,
    )])))
    .await;

    let first = fixture.engine.subscribe_push(&fixture.id, &[SCOPE]).await;
    assert!(
        matches!(first, Err(Error::PushSubscribeStalled { .. })),
        "{first:?}"
    );
    let held = || {
        fixture
            .slot
            .throttles
            .wait_for(&key(), tokio::time::Instant::now())
            .is_some()
    };
    assert!(!held());
    gate.notify_one();
    settle(held).await;
}

/// A hintless old-handle refusal aborts the attempt, while another old
/// handle records an account-wide hold. Replacement cleanup still honors
/// that hold after its own hintless refusal.
///
/// Ablation: pacing by the issuer's own refusals alone retries within the
/// first half minute.
#[tokio::test(start_paused = true)]
async fn the_issuer_retry_waits_out_the_accounts_hold() {
    let account_hold =
        bifrost_types::AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::RateLimited {
            throttle: Default::default(),
            retry_hint: Some(bifrost_types::RetryHint::After(Duration::from_secs(60))),
        }))
        .with_throttle(|throttle| throttle.scope = Some(ThrottleScope::Account))
        .try_build()
        .expect("throttle");
    let retry_ask = Arc::new(tokio::sync::Notify::new());
    let mut old = push_capable("old");
    old.scopes = vec![SCOPE, NEVER_COVERED];
    old.unsubscribe_error_hook = Some(Arc::new(move |handle| {
        Some(if handle.0 == "old" {
            account_hold.clone()
        } else {
            common::push_teardown_refused()
        })
    }));
    let mut replacement = push_capable("replacement");
    replacement.scopes = vec![SCOPE, NEVER_COVERED];
    let refusals = Arc::new(AtomicUsize::new(0));
    let refused = Arc::clone(&refusals);
    replacement.unsubscribe_error_hook = Some(Arc::new(move |_| {
        (refused.fetch_add(1, Ordering::SeqCst) == 0).then(common::push_teardown_refused)
    }));
    *replacement.push_subscribe_park.lock().expect("park lock") = Some((1, Arc::clone(&retry_ask)));
    let replacement = Arc::new(replacement);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(old),
        Arc::<common::StubAccount>::clone(&replacement),
    ])))
    .await;
    assert!(fixture.slot.subscriptions.record(
        &[SCOPE, NEVER_COVERED],
        Some(bifrost_types::SubscriptionHandle("old".into())),
        vec![SCOPE]
    ));
    assert!(fixture.slot.subscriptions.record(
        &[],
        Some(bifrost_types::SubscriptionHandle("blocks-cutover".into())),
        vec![],
    ));
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);

    let (reopen, activity, next) = open_replacement(&ctx)
        .await
        .unwrap_or_else(|_| panic!("open"));
    let mut pacing = RepairPacing::default();
    let result = reattach_account_paced(
        &ctx,
        reopen,
        activity,
        next,
        &mut pacing,
        RecreateFault::Abort,
    )
    .await;
    assert!(matches!(result, Err(Error::Account(_))), "{result:?}");
    assert!(crate::throttle::account_throttle_wait(&ctx.throttles, &ctx.account_id).is_some());
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert_eq!(
        refusals.load(Ordering::SeqCst),
        1,
        "held off by the account's hold"
    );
    for _ in 0..100 {
        if refusals.load(Ordering::SeqCst) == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert_eq!(
        refusals.load(Ordering::SeqCst),
        2,
        "retried once the hold ran out"
    );

    retry_ask.notify_one();
    settle(|| replacement.closed.load(Ordering::SeqCst) == 1).await;
}

/// A push-only DELETE hold outlasts the repair allowance. Mail can
/// reconnect immediately, and the old handle remains owned for cleanup.
#[tokio::test(start_paused = true)]
async fn a_held_old_delete_is_carried_without_spending_repair_allowance() {
    let mut old = push_capable("old");
    old.unsubscribe_error_hook = Some(Arc::new(|_| Some(teardown_throttle(600, None))));
    let replacement = Arc::new(push_capable("replacement"));
    let last = Arc::new(push_capable("last"));
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(old),
        Arc::clone(&replacement),
        Arc::clone(&last),
    ])))
    .await;
    assert!(fixture.slot.subscriptions.record(
        &[SCOPE],
        Some(bifrost_types::SubscriptionHandle("old".into())),
        vec![SCOPE],
    ));
    let writer = fixture.writer();
    let started = tokio::time::Instant::now();
    assert!(restart_account(&fixture.ctx(&writer)).await.is_some());
    assert!(started.elapsed() < Duration::from_secs(600));
    let rows = fixture.slot.subscriptions.snapshot();
    let orphan = rows
        .iter()
        .find(|row| row.handle.0 == "old")
        .expect("old handle retained");
    assert!(!orphan.desired());
    let until = orphan.teardown_hold().expect("old handle retains its wait");
    assert!(
        rows.iter()
            .any(|row| row.desired() && row.scopes == [SCOPE])
    );
    assert!(fixture.slot.subscriptions.orphans().is_empty());

    fixture
        .engine
        .reattach(&fixture.id)
        .await
        .expect("second cutover");
    assert!(
        !replacement
            .push_log
            .unsubscribed()
            .iter()
            .any(|(_, handle)| handle.0 == "old")
    );
    assert!(fixture.slot.subscriptions.orphans().is_empty());
    tokio::time::sleep_until(until).await;
    assert_eq!(fixture.slot.subscriptions.orphans()[0].handle.0, "old");
}

/// The same retry honours a provider's hold: a refusal that asks for a minute
/// is not retried every close budget.
///
/// Ablation: pacing the retry by the close budget alone retries within the
/// first half minute.
#[tokio::test(start_paused = true)]
async fn the_issuer_retry_waits_out_a_refusals_hold() {
    let retry_ask = Arc::new(tokio::sync::Notify::new());
    let mut old = push_capable("old");
    old.scopes = vec![SCOPE, NEVER_COVERED];
    old.unsubscribe_error_hook = Some(Arc::new(|_| Some(common::push_teardown_refused())));
    let mut replacement = push_capable("replacement");
    replacement.scopes = vec![SCOPE, NEVER_COVERED];
    let refusals = Arc::new(AtomicUsize::new(0));
    let refused = Arc::clone(&refusals);
    replacement.unsubscribe_error_hook = Some(Arc::new(move |_| {
        (refused.fetch_add(1, Ordering::SeqCst) == 0).then(|| throttle(60))
    }));
    *replacement.push_subscribe_park.lock().expect("park lock") = Some((1, Arc::clone(&retry_ask)));
    let replacement = Arc::new(replacement);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(old),
        Arc::<common::StubAccount>::clone(&replacement),
    ])))
    .await;
    assert!(fixture.slot.subscriptions.record(
        &[SCOPE, NEVER_COVERED],
        Some(bifrost_types::SubscriptionHandle("old".into())),
        vec![SCOPE]
    ));
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);

    let (reopen, activity, next) = open_replacement(&ctx)
        .await
        .unwrap_or_else(|_| panic!("open"));
    let mut pacing = RepairPacing::default();
    let result = reattach_account_paced(
        &ctx,
        reopen,
        activity,
        next,
        &mut pacing,
        RecreateFault::Abort,
    )
    .await;
    assert!(matches!(result, Err(Error::Account(_))), "{result:?}");
    let refused_at = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert_eq!(
        refusals.load(Ordering::SeqCst),
        1,
        "held off by the refusal"
    );
    for _ in 0..100 {
        if refusals.load(Ordering::SeqCst) == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert_eq!(
        refusals.load(Ordering::SeqCst),
        2,
        "retried once the hold ran out"
    );
    assert!(refused_at.elapsed() >= Duration::from_secs(50));

    retry_ask.notify_one();
    settle(|| replacement.closed.load(Ordering::SeqCst) == 1).await;
}

/// When the abandoned ask answers while a refusal's hold is still running,
/// the replacement is not closed until the hold ran out and the refused
/// handle got its retry there: closing first would leave the handle to an
/// account that cannot name it.
///
/// Ablation: skipping the final retry under a hold closes the replacement with
/// one refusal.
#[tokio::test(start_paused = true)]
async fn the_close_waits_for_the_held_retry_when_the_ask_answers_first() {
    let retry_ask = Arc::new(tokio::sync::Notify::new());
    let mut old = push_capable("old");
    old.scopes = vec![SCOPE, NEVER_COVERED];
    old.unsubscribe_error_hook = Some(Arc::new(|_| Some(common::push_teardown_refused())));
    let mut replacement = push_capable("replacement");
    replacement.scopes = vec![SCOPE, NEVER_COVERED];
    let refusals = Arc::new(AtomicUsize::new(0));
    let refused = Arc::clone(&refusals);
    replacement.unsubscribe_error_hook = Some(Arc::new(move |handle| {
        (handle.0 == "replacement" && refused.fetch_add(1, Ordering::SeqCst) == 0)
            .then(|| throttle(60))
    }));
    *replacement.push_subscribe_park.lock().expect("park lock") = Some((1, Arc::clone(&retry_ask)));
    let replacement = Arc::new(replacement);
    let fixture = Fixture::new(Arc::new(common::StubFactory::queue(vec![
        Arc::new(old),
        Arc::<common::StubAccount>::clone(&replacement),
    ])))
    .await;
    assert!(fixture.slot.subscriptions.record(
        &[SCOPE, NEVER_COVERED],
        Some(bifrost_types::SubscriptionHandle("old".into())),
        vec![SCOPE]
    ));
    let writer = fixture.writer();
    let ctx = fixture.ctx(&writer);

    let (reopen, activity, next) = open_replacement(&ctx)
        .await
        .unwrap_or_else(|_| panic!("open"));
    let mut pacing = RepairPacing::default();
    let result = reattach_account_paced(
        &ctx,
        reopen,
        activity,
        next,
        &mut pacing,
        RecreateFault::Abort,
    )
    .await;
    assert!(matches!(result, Err(Error::Account(_))), "{result:?}");
    tokio::time::sleep(Duration::from_secs(10)).await;
    retry_ask.notify_one();
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(refusals.load(Ordering::SeqCst), 1);
    assert_eq!(
        replacement.closed.load(Ordering::SeqCst),
        0,
        "the close waits for the held retry"
    );
    for _ in 0..100 {
        if replacement.closed.load(Ordering::SeqCst) == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert_eq!(replacement.closed.load(Ordering::SeqCst), 1);
    assert_eq!(
        refusals.load(Ordering::SeqCst),
        2,
        "retried before the close"
    );
    assert!(
        ctx.subscriptions.orphans().is_empty(),
        "nothing left to retry elsewhere"
    );
}

#[tokio::test(start_paused = true)]
async fn reattach_resets_a_retargeted_primary_slot() {
    for old_primary_is_share in [false, true] {
        let old = common::cursor_for(&SCOPE, b"old primary");
        let available = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let share = CursorScope::Folder(bifrost_types::FolderId("old primary share".into()));
        let mut replacement = common::StubAccount::new(vec![SCOPE]);
        if old_primary_is_share {
            replacement.scopes.push(share.clone());
        }
        replacement.cursor_selection_changed =
            |cursor| cursor.scope == SCOPE && cursor.server_state.bytes == b"old primary";
        replacement.defer_establishment_hook = Some({
            let available = Arc::clone(&available);
            Arc::new(move |scope| scope == &SCOPE && !available.load(Ordering::SeqCst))
        });
        let fixture = Fixture::with_seed(
            Arc::new(common::StubFactory::queue(vec![
                Arc::new(common::StubAccount::new(vec![SCOPE])),
                Arc::new(replacement),
            ])),
            crate::EngineConfig::default(),
            [old.clone()],
        )
        .await;
        let fence = fixture.slot.coverage.scope_fence(&SCOPE);
        let mut hydration = fixture
            .engine
            .get_stream(
                &fixture.id,
                Box::pin(futures::stream::empty()),
                bifrost_types::Projection::Metadata,
            )
            .unwrap();
        assert_eq!(fixture.slot.cursors.snapshot(&SCOPE), Some(old.clone()));

        fixture.engine.reattach(&fixture.id).await.expect("cutover");

        assert!(fixture.slot.cursors.snapshot(&SCOPE).is_none());
        assert_ne!(fixture.slot.coverage.scope_fence(&SCOPE), fence);
        // The replacement is capacity-blocked. Its scope restart has not
        // purged the row yet, so the demand below must come from cutover.
        assert_eq!(
            fixture
                .engine
                .checkpoints
                .get_change_cursor(&fixture.id, &SCOPE)
                .await
                .unwrap(),
            Some(old),
        );
        assert!(
            matches!(hydration.next().await, Some(SyncEvent::Terminated(error))
            if error.recovery() == &bifrost_types::RecoveryClass::Cancelled)
        );
        let ledger = fixture
            .engine
            .checkpoints
            .get_ledger(&fixture.id)
            .await
            .unwrap();
        let demands = ledger.rebaseline_demands();
        assert!(demands.iter().any(|demand| {
            demand.target == crate::RebaselineTarget::Scope(SCOPE)
                && demand.reason == crate::RebaselineReason::RestartScope
        }));
        assert!(
            !demands
                .iter()
                .any(|demand| demand.target == crate::RebaselineTarget::Account)
        );
        if old_primary_is_share {
            assert!(fixture.slot.cursors.snapshot(&share).is_some());
        }
        available.store(true, Ordering::SeqCst);
        step(30).await;
        settle(|| {
            fixture.slot.cursors.snapshot(&SCOPE) == Some(common::cursor_for(&SCOPE, b"stub-ready"))
        })
        .await;
        fixture.detach_promptly().await;
    }
}

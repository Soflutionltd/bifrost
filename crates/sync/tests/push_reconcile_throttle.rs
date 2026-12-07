//! The push reconciler is ONE task for the whole account, and it is the second
//! producer on every scope's lane. Both properties have consequences: a
//! per-scope recovery delay must not be slept off inside it, and it must honor
//! the same registry-owned terminal verdicts the poll scan does.

mod common;

use std::sync::{Arc, Mutex};

use arc_swap::ArcSwap;
use bifrost_sync::SchedulerConfig;
use bifrost_sync::cancel::Boundary;
use bifrost_sync::control::SyncControl;
use bifrost_sync::cursor::CursorRegistry;
use bifrost_sync::push::Reconciler;
use bifrost_sync::scheduler::{BudgetGate, ConcurrencyBudget, Scheduler};
use bifrost_types::{
    Account, AccountErrorBuilder, AccountId, CursorScope, FolderId, PrimaryCause, RetryHint,
    ServerCause, SyncEvent,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use common::{StubAccount, cursor_for};

const HINTED_DELAY_SECS: u64 = 600;

fn scope(name: &str) -> CursorScope {
    CursorScope::Folder(FolderId(name.into()))
}

/// A rate-limit failure carrying a very long provider hint.
fn throttled() -> bifrost_types::AccountError {
    AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::RateLimited {
        throttle: Default::default(),
        retry_hint: Some(RetryHint::After(std::time::Duration::from_secs(
            HINTED_DELAY_SECS,
        ))),
    }))
    .try_build()
    .expect("valid rate-limited server error")
}

/// Run one `HintPayload::Unknown` sweep over two folder scopes, both of whose
/// drives terminate with the throttled error above, and report which scopes the
/// account was actually asked to drive.
async fn sweep(parked: bool) -> Vec<CursorScope> {
    let scopes = vec![scope("one"), scope("two")];
    let driven: Arc<Mutex<Vec<CursorScope>>> = Arc::new(Mutex::new(Vec::new()));
    let recorder = Arc::clone(&driven);
    let account = StubAccount {
        changes_hook: Some(Arc::new(move |cursor| {
            recorder
                .lock()
                .expect("driven lock")
                .push(cursor.scope.clone());
            vec![SyncEvent::Terminated(throttled())]
        })),
        ..StubAccount::new(scopes.clone())
    };
    let account: Arc<dyn Account> = Arc::new(account);

    let cursors = Arc::new(CursorRegistry::new());
    for scope in &scopes {
        cursors.put(cursor_for(scope, b"live"));
    }

    if parked {
        cursors.park_scope_for_drive(&scope("one"), cursors.drive_generation(&scope("one")));
    }

    let (boundary, boundary_view) = Boundary::new();
    let (priority, _priority_rx) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _bandwidth_rx) = tokio::sync::watch::channel(None);
    let account_id = AccountId("reconcile-sweep".into());
    let control = SyncControl::new(account_id.clone(), boundary, priority, bandwidth);
    let delivery = Arc::new(bifrost_sync::delivery::ChangeDelivery::with_ring_capacity(
        64,
    ));
    let _changes_rx = delivery.observe();
    let (reopen_tx, _reopen_rx) = mpsc::channel::<bifrost_sync::ReopenRequest>(8);
    let gate = BudgetGate::new(ConcurrencyBudget::default());
    gate.register(account_id.clone());
    let scheduler = Scheduler::new(SchedulerConfig::default(), gate);

    let reconciler = Reconciler {
        account_id,
        account: Arc::new(ArcSwap::from_pointee(bifrost_sync::Incarnation::new(
            account,
            bifrost_sync::Incarnation::initial_generation(),
        ))),
        cursors,
        delivery,
        boundary: boundary_view,
        shutdown: CancellationToken::new(),
        control,
        reopen_tx: reopen_tx.into(),
        throttles: Arc::new(bifrost_sync::throttle::ThrottleBucket::new()),
        scheduler,
        account_generation: tokio::sync::watch::channel(
            bifrost_sync::Incarnation::initial_generation(),
        )
        .1,
    };

    let ingress = Arc::new(bifrost_sync::push::PushIngress::new(4));
    ingress.request_full();
    ingress.close();
    reconciler.run(ingress).await;
    let observed = driven.lock().expect("driven lock");
    observed.clone()
}

/// A provider `Retry-After` of minutes on one scope used to freeze push
/// reconciliation for the whole account: the `Terminated -> Retry` arm slept
/// the delay out inline, inside the single reconciler task, while the watch
/// channel filled and coalesced behind it. The deadline is already recorded in
/// the shared throttle bucket that every drive path consults, so the sweep
/// skips the throttled scope and keeps going instead.
#[tokio::test(start_paused = true)]
async fn a_throttled_scope_does_not_freeze_the_account_wide_sweep() {
    let started = tokio::time::Instant::now();
    let driven = sweep(false).await;
    let elapsed = started.elapsed();

    assert_eq!(
        driven.len(),
        2,
        "both hinted scopes must be swept: {driven:?}"
    );
    assert!(
        elapsed < std::time::Duration::from_secs(HINTED_DELAY_SECS),
        "the sweep must not sleep off a per-scope provider hint inside the single \
         account-wide reconciler task (elapsed {elapsed:?})"
    );
}

/// A terminal verdict is parked in the registry, and the poll scan honors it.
/// The reconciler is the other producer on that lane: without reading the same record, a later
/// push hint re-drove a terminally failed scope, re-broadcasting `Terminated`
/// and spending a wire call that cannot succeed.
#[tokio::test(start_paused = true)]
async fn a_terminally_parked_scope_is_not_re_driven_by_a_later_hint() {
    let driven = sweep(true).await;

    assert_eq!(
        driven,
        vec![scope("two")],
        "only the live scope may be driven; the parked one stays parked"
    );
}

struct Harness {
    ingress: Arc<bifrost_sync::push::PushIngress>,
    boundary: Boundary,
    shutdown: CancellationToken,
    generation: Arc<tokio::sync::watch::Sender<bifrost_sync::types::AccountGeneration>>,
    account: Arc<ArcSwap<bifrost_sync::Incarnation>>,
    reopen: mpsc::Receiver<bifrost_sync::ReopenRequest>,
    reopen_tx: mpsc::Sender<bifrost_sync::ReopenRequest>,
    driven: Arc<Mutex<Vec<CursorScope>>>,
    task: tokio::task::JoinHandle<()>,
}

/// What an engine reattach does to the reconciler's view, in production order:
/// install the next incarnation, then publish its generation on the watch.
fn reattach(
    account: &ArcSwap<bifrost_sync::Incarnation>,
    watch: &tokio::sync::watch::Sender<bifrost_sync::types::AccountGeneration>,
) {
    let current = account.load_full();
    let next = current.replacement_generation();
    account.store(Arc::new(bifrost_sync::Incarnation::new(
        Arc::clone(current.account()),
        next,
    )));
    watch.send_replace(next);
}

impl Harness {
    fn new(error: Option<bifrost_types::AccountError>, stall: bool) -> Self {
        Self::build(error, stall, 4, false)
    }
    fn with_capacity(
        error: Option<bifrost_types::AccountError>,
        stall: bool,
        capacity: usize,
    ) -> Self {
        Self::build(error, stall, capacity, false)
    }
    /// The first drive's failure is produced while a reattach lands: the
    /// drive ran on incarnation 0, and the replacement is installed and
    /// published before the reconciler sees the outcome.
    fn reattaching_during_first_drive(error: bifrost_types::AccountError) -> Self {
        Self::build(Some(error), false, 4, true)
    }
    fn build(
        error: Option<bifrost_types::AccountError>,
        stall: bool,
        capacity: usize,
        reattach_on_first_drive: bool,
    ) -> Self {
        let scopes = vec![scope("one"), scope("two")];
        let driven = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::clone(&driven);
        let (generation, generation_rx) =
            tokio::sync::watch::channel(bifrost_sync::Incarnation::initial_generation());
        let generation = Arc::new(generation);
        let slot: Arc<std::sync::OnceLock<Arc<ArcSwap<bifrost_sync::Incarnation>>>> =
            Arc::new(std::sync::OnceLock::new());
        let hook_slot = Arc::clone(&slot);
        let hook_watch = Arc::clone(&generation);
        let mut stub = StubAccount::new(scopes.clone());
        stub.changes_hook = Some(Arc::new(move |cursor| {
            let first = {
                let mut drives = recorder.lock().expect("drives");
                drives.push(cursor.scope.clone());
                drives.len() == 1
            };
            if reattach_on_first_drive
                && first
                && let Some(account) = hook_slot.get()
            {
                reattach(account, &hook_watch);
            }
            error
                .clone()
                .map(SyncEvent::Terminated)
                .into_iter()
                .collect()
        }));
        if stall {
            stub.changes_stall = Some(Arc::new(tokio::sync::Notify::new()));
        }
        let account: Arc<dyn Account> = Arc::new(stub);
        let account = Arc::new(ArcSwap::from_pointee(bifrost_sync::Incarnation::new(
            account,
            bifrost_sync::Incarnation::initial_generation(),
        )));
        let _ = slot.set(Arc::clone(&account));
        let cursors = Arc::new(CursorRegistry::new());
        for scope in scopes {
            cursors.put(cursor_for(&scope, b"live"));
        }
        let (boundary, view) = Boundary::new();
        let (priority, _) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
        let (bandwidth, _) = tokio::sync::watch::channel(None);
        let account_id = AccountId("work-retention".into());
        let control = SyncControl::new(account_id.clone(), boundary.clone(), priority, bandwidth);
        let (reopen_tx, reopen) = mpsc::channel(8);
        let gate = BudgetGate::new(ConcurrencyBudget::default());
        gate.register(account_id.clone());
        let shutdown = CancellationToken::new();
        let ingress = Arc::new(bifrost_sync::push::PushIngress::new(capacity));
        let reconciler = Reconciler {
            account_id,
            account: Arc::clone(&account),
            cursors,
            delivery: Arc::new(bifrost_sync::delivery::ChangeDelivery::with_ring_capacity(
                8,
            )),
            boundary: view,
            shutdown: shutdown.clone(),
            control,
            reopen_tx: reopen_tx.clone().into(),
            throttles: Arc::new(bifrost_sync::ThrottleBucket::new()),
            scheduler: Scheduler::new(SchedulerConfig::default(), gate),
            account_generation: generation_rx,
        };
        let task = tokio::spawn(reconciler.run(Arc::clone(&ingress)));
        Self {
            ingress,
            boundary,
            shutdown,
            generation,
            account,
            reopen,
            reopen_tx,
            driven,
            task,
        }
    }
    fn reattach(&self) {
        reattach(&self.account, &self.generation);
    }
    async fn settle(&self) {
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
    }
    fn drives(&self) -> usize {
        self.driven.lock().expect("drives").len()
    }
    async fn close(self) {
        self.shutdown.cancel();
        self.task.await.expect("reconciler joins");
    }
}

#[tokio::test(start_paused = true)]
async fn a_paused_drive_keeps_its_scope_in_the_work_set() {
    use bifrost_sync::BoundaryRequest;
    let harness = Harness::new(None, true);
    harness
        .ingress
        .invalidate(&bifrost_types::HintPayload::SpecificCursorScope(scope(
            "one",
        )));
    harness.settle().await;
    assert_eq!(harness.drives(), 1);
    harness.boundary.set(BoundaryRequest::Pause);
    harness.settle().await;
    assert_eq!(harness.drives(), 1);
    harness.boundary.set(BoundaryRequest::Run);
    harness.settle().await;
    assert_eq!(harness.drives(), 2, "resume must not need a new hint");
    harness.close().await;
}

#[tokio::test(start_paused = true)]
async fn an_account_wide_directive_holds_the_remainder_until_the_generation_moves() {
    let error = AccountErrorBuilder::new(PrimaryCause::State(
        bifrost_types::StateCause::CapabilityChanged { delta: None },
    ))
    .try_build()
    .expect("restart");
    let mut harness = Harness::new(Some(error), false);
    harness.ingress.request_full();
    harness.settle().await;
    assert_eq!(harness.drives(), 1);
    assert!(matches!(
        harness.reopen.try_recv(),
        Ok(bifrost_sync::ReopenRequest::Recovery {
            stamp: bifrost_sync::Stamp::Incarnation(generation),
            ..
        }) if generation == bifrost_sync::Incarnation::initial_generation()
    ));
    harness.reattach();
    harness.settle().await;
    assert_eq!(
        harness.drives(),
        2,
        "undispatched sibling must survive repair"
    );
    harness.close().await;
}

/// The receiver stays alive and full, as it does while the reopen listener is
/// busy in a repair: shutdown alone must unpark the pending directive send.
#[tokio::test(start_paused = true)]
async fn shutdown_unparks_a_directive_send_against_a_full_reopen_channel() {
    let error = AccountErrorBuilder::new(PrimaryCause::State(
        bifrost_types::StateCause::CapabilityChanged { delta: None },
    ))
    .try_build()
    .expect("restart");
    let harness = Harness::new(Some(error.clone()), false);
    while harness
        .reopen_tx
        .try_send(bifrost_sync::ReopenRequest::Recovery {
            scope: None,
            error: error.clone(),
            stamp: bifrost_sync::Stamp::Unattributed,
        })
        .is_ok()
    {}
    harness.ingress.request_full();
    harness.settle().await;
    assert_eq!(
        harness.drives(),
        1,
        "the drive finished and reached the send"
    );
    assert!(!harness.task.is_finished(), "parked on the full channel");
    let Harness {
        shutdown,
        task,
        reopen,
        ..
    } = harness;
    shutdown.cancel();
    tokio::time::timeout(std::time::Duration::from_secs(60), task)
        .await
        .expect("shutdown unparks the send")
        .expect("reconciler joins");
    drop(reopen);
}

#[tokio::test(start_paused = true)]
async fn an_account_wide_hold_clears_at_its_instant_without_a_generation_change() {
    let error = AccountErrorBuilder::new(PrimaryCause::State(
        bifrost_types::StateCause::CapabilityChanged { delta: None },
    ))
    .try_build()
    .expect("restart");
    let harness = Harness::new(Some(error), false);
    harness.ingress.request_full();
    harness.settle().await;
    assert_eq!(harness.drives(), 1);
    tokio::time::advance(std::time::Duration::from_secs(29)).await;
    harness.settle().await;
    assert_eq!(harness.drives(), 1);
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    harness.settle().await;
    assert_eq!(harness.drives(), 2);
    harness.close().await;
}

#[tokio::test(start_paused = true)]
async fn a_hold_is_not_cleared_by_an_already_published_generation() {
    let error = AccountErrorBuilder::new(PrimaryCause::State(
        bifrost_types::StateCause::CapabilityChanged { delta: None },
    ))
    .try_build()
    .expect("restart");
    let harness = Harness::new(Some(error), false);
    harness.reattach();
    harness.ingress.request_full();
    harness.settle().await;
    assert_eq!(harness.drives(), 1);
    tokio::time::advance(std::time::Duration::from_secs(29)).await;
    harness.settle().await;
    assert_eq!(
        harness.drives(),
        1,
        "a stale watch notification must not clear the new hold"
    );
    harness.close().await;
}

/// The hold names the incarnation the failing drive ran on. A reattach that
/// lands while the drive's directive is being handed over is already published
/// when the hold is recorded; reading the watch at that point marked the
/// replacement as seen, so the remainder sat out the whole 30s fallback while
/// the listener declined the now-stale directive.
#[tokio::test(start_paused = true)]
async fn a_reattach_during_the_failing_drive_releases_the_hold_at_once() {
    let error = AccountErrorBuilder::new(PrimaryCause::State(
        bifrost_types::StateCause::CapabilityChanged { delta: None },
    ))
    .try_build()
    .expect("restart");
    let mut harness = Harness::reattaching_during_first_drive(error);
    harness.ingress.request_full();
    harness.settle().await;
    assert!(matches!(
        harness.reopen.try_recv(),
        Ok(bifrost_sync::ReopenRequest::Recovery {
            stamp: bifrost_sync::Stamp::Incarnation(generation),
            ..
        }) if generation == bifrost_sync::Incarnation::initial_generation()
    ));
    assert_eq!(
        harness.drives(),
        2,
        "the sibling must be driven on the replacement without waiting out the hold"
    );
    harness.close().await;
}

/// A server hint on a plain outage (`503 Retry-After`) names no throttle key,
/// so the shared bucket records nothing. The transport now hands such a wait
/// up instead of sleeping it, and a fresh push hint a second later used to
/// drive the scope again before the server asked. The failing drive paces the
/// scope itself, and the deferral fires once the wait has passed.
#[tokio::test(start_paused = true)]
async fn an_unkeyed_server_hint_holds_the_scope_against_fresh_hints() {
    let error = AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::Unavailable {
        retry_hint: Some(RetryHint::After(std::time::Duration::from_secs(30))),
    }))
    .try_build()
    .expect("unavailable");
    let harness = Harness::new(Some(error), false);
    let hint = bifrost_types::HintPayload::SpecificCursorScope(scope("one"));
    harness.ingress.invalidate(&hint);
    harness.settle().await;
    assert_eq!(harness.drives(), 1);
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    harness.ingress.invalidate(&hint);
    harness.settle().await;
    assert_eq!(
        harness.drives(),
        1,
        "a fresh hint must not drive the scope inside the server's wait"
    );
    tokio::time::advance(std::time::Duration::from_secs(30)).await;
    harness.settle().await;
    assert_eq!(
        harness.drives(),
        2,
        "the deferred hint runs once the wait passes"
    );
    harness.close().await;
}

#[tokio::test(start_paused = true)]
async fn a_full_reconcile_sweeps_a_registry_larger_than_the_hint_capacity() {
    let harness = Harness::with_capacity(None, false, 1);
    harness.ingress.request_full();
    harness.settle().await;
    assert_eq!(harness.drives(), 2);
    assert_eq!(harness.ingress.coarsened(), 0);
    harness.settle().await;
    assert_eq!(harness.drives(), 2);
    harness.close().await;
}
